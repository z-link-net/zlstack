//! v1_api.zig — zlstack v1 ABI 运行时生命周期、轮询、缓冲区与配置管理接口
//
//! 从 zig_api.zig 拆出，专职提供给 SDK 调用的 "lifecycle / poll / buffer / set_*" 4 类 API。
//! 设计原则：
//! 1. 只依赖已有的 runtime / config / af_xdp 访问点
//! 2. 不引入新的全局状态
//! 3. 错误用 Zig error!，由 SDK 层 fromZig() 翻译为 v1 ABI 错误码

const std = @import("std");
const config_mod = @import("../config.zig");
const bootstrap = @import("../runtime/core/bootstrap.zig");
const zabi = @import("zlstack_abi");
const runtime = @import("../runtime/core/init.zig");
const lifecycle = @import("../runtime/core/lifecycle.zig");
const os_compat = @import("../common/os_compat.zig");
const trace = @import("../observability/trace.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const zig_api = @import("zig_api.zig");

fn milliTimestamp() i64 {
    return os_compat.time.milliTimestamp();
}

fn sleepMs(ms: u64) void {
    os_compat.time.sleepMs(ms);
}

const AbiConfigOverride = struct {
    port: u16 = 0,
    buffer_size: u32 = 0,
    rx_batch_size: u32 = 0,
    tx_batch_size: u32 = 0,
    close_timeout_ms: u32 = 0,
};

pub fn abiConfigOverride() *AbiConfigOverride {
    const storage = struct {
        var value: AbiConfigOverride = .{};
    };
    return &storage.value;
}

// ============================================================================
// 1. 生命周期
// ============================================================================

/// v1 ABI 引擎状态（与 zstack_abi.h 中 zstack_get_state 返回值一一对应）
pub const EngineState = enum(u32) {
    uninitialized = 0,
    initializing = 1,
    ready = 2,
    failed = 3,
    shutting_down = 4,
};

/// 把内部 RuntimeState 映射到 v1 ABI 数值
pub fn mapState(internal: lifecycle.RuntimeState) EngineState {
    return switch (internal) {
        .uninitialized => .uninitialized,
        .initializing => .initializing,
        .ready => .ready,
        .failed => .failed,
        .shutting_down => .shutting_down,
    };
}

/// 创建引擎（进程内只能创建 1 个；重复创建返回 AlreadyExists）
pub fn engineCreate(config: ?*const zabi.Config) !void {
    trace.initShm();
    if (runtime.getOrNull() != null) {
        return error.AlreadyExists;
    }
    if (config) |cfg| {
        const g = bootstrap.configMut();
        config_mod.assertNotFrozen();
        g.workers = cfg.workers;
        abiConfigOverride().* = .{
            .port = cfg.port,
            .buffer_size = cfg.buffer_size,
            .rx_batch_size = cfg.rx_batch_size,
            .tx_batch_size = cfg.tx_batch_size,
            .close_timeout_ms = cfg.close_timeout_ms,
        };
        g.max_tcp_conn = cfg.max_connections;
        g.rt_max_tcp_conn = .init(cfg.max_connections);
    }
    _ = runtime.getOrInit();

    var caps: u64 = 0;
    switch (bootstrap.config().backend) {
        .af_xdp => caps |= @intFromEnum(zabi.Capability.AF_XDP),
        .dpdk => caps |= @intFromEnum(zabi.Capability.DPDK),
        .tap => {},
    }
    caps |= @intFromEnum(zabi.Capability.BATCH_SEND);
    zabi.zl_capabilities_set_override(caps);
}

/// 销毁引擎并释放资源
pub fn engineDestroy() void {
    zabi.zl_capabilities_set_override(0);
    runtime.shutdown();
}

/// 查询引擎是否已初始化
pub fn isInitialized() bool {
    return mapState(zig_api.runtimeHandle().state) != .uninitialized;
}

/// 查询事件循环是否在运行
pub fn isRunning() bool {
    return zig_api.runtimeHandle().is_event_loop_running.load(.acquire);
}

/// 查询当前生命周期状态（v1 ABI 数值）
pub fn getEngineState() EngineState {
    return mapState(zig_api.runtimeHandle().state);
}

/// 异步发送关闭信号（事件循环会在下一次迭代后优雅退出）
pub fn signalShutdown() void {
    zig_api.runtimeHandle().shutdown_requested = true;
}

/// 阻塞等待关闭信号（最多 timeout_ms 毫秒；返回是否在超时前收到）
pub fn waitShutdown(timeout_ms: i32) !bool {
    return zig_api.runtimeHandle().waitShutdownFlag(timeout_ms);
}

/// 关闭回调类型（C ABI：void(*)(void*)）
pub const ShutdownCb = *const fn (user_data: *anyopaque) callconv(.c) void;

/// 注册关闭回调
pub fn onShutdown(cb: ?ShutdownCb, user_data: ?*anyopaque) !void {
    const rt = zig_api.runtimeHandle();
    rt.shutdown_cb = cb;
    rt.shutdown_user_data = user_data;
}

// ============================================================================
// 2. 轮询
// ============================================================================

/// 单次驱动事件循环（带 timeout），返回本轮产出事件数
pub fn pollOne(timeout_ms: i32) !usize {
    return zig_api.driveOnceTimeout(timeout_ms);
}

/// 阻塞驱动事件循环直到 signalShutdown
pub fn poll(timeout_ms: i32) !isize {
    const rt = runtime.get();
    const deadline_opt: ?i64 = if (timeout_ms < 0) null else milliTimestamp() + @as(i64, timeout_ms);
    while (true) {
        if (rt.shutdown_requested) return 0;
        if (deadline_opt) |dl| {
            const now = milliTimestamp();
            if (now >= dl) return 1;
            const remaining: i32 = @intCast(dl - now);
            _ = try pollOne(remaining);
        } else {
            _ = try pollOne(100);
        }
    }
}

/// 在指定 worker 上单次驱动
pub fn pollOn(worker_id: u16) usize {
    const rt = runtime.get();
    if (worker_id >= rt.shards.len) return 0;
    _ = rt.driveAndPublishOn(worker_id) catch return 0;
    return rt.shards[worker_id].sessionTable().completionDepth();
}

/// 批量驱动：连续 N 次 poll_one（max_iters 限定）
pub fn pollBatch(max_iters: u32) usize {
    var total: usize = 0;
    var iters: u32 = 0;
    while (iters < max_iters) : (iters += 1) {
        const n = zig_api.driveOnceTimeout(0) catch break;
        total += n;
    }
    return total;
}

/// 非阻塞 drive_once（不等事件）
pub fn driveOnceNonBlocking() usize {
    return zig_api.driveOnceTimeout(0) catch 0;
}

/// 高频率处理后端完成事件
pub fn processBackendCompletions() void {
    const rt = runtime.getOrNull() orelse return;
    if (rt.backend.processCompletions) |proc| proc();
}

/// Processing worker 专用：遍历所有队列的 completion ring 并处理
pub fn processAllCompletions() void {
    const rt = runtime.getOrNull() orelse return;
    if (rt.active_backend != .af_xdp) return;
    af_xdp.processAllCompletionRings();
}

/// 驱动事件循环直到至少产出一个事件或超时
pub fn driveUntilEvent(timeout_ms: i32) usize {
    const rt = zig_api.runtimeHandle();
    const deadline_opt: ?i64 = if (timeout_ms < 0) null else milliTimestamp() + @as(i64, timeout_ms);
    var total: usize = 0;
    while (true) {
        const n = zig_api.driveOnceTimeout(0) catch return total;
        total += n;
        if (total > 0) return total;
        if (rt.shutdown_requested) return total;
        if (deadline_opt) |dl| {
            const now = milliTimestamp();
            if (now >= dl) return total;
        } else {
            sleepMs(1);
        }
    }
}

// ============================================================================
// 3. 缓冲区
// ============================================================================

/// ZC 缓冲区容量（v1: 固定 2048 字节）
pub const ZC_BUFFER_CAPACITY: u32 = 2048;

/// 释放一个 ZC 缓冲区
pub fn bufRelease(handle: *anyopaque) void {
    zig_api.releaseZcBuffer(handle);
}

/// 缓冲区池总大小（字节；为所有 shard 之和）
pub fn bufPoolSize() u64 {
    const rt = zig_api.runtimeHandle();
    var total: u64 = 0;
    for (rt.shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            const p = engine.getPool();
            total += @as(u64, p.slab_2048.mmap_size);
            total += @as(u64, p.slab_512.mmap_size);
            total += @as(u64, p.slab_256.mmap_size);
        }
    }
    return total;
}

/// 缓冲区池当前可用条目数（所有 shard 之和）
pub fn bufPoolAvailable() u64 {
    const rt = zig_api.runtimeHandle();
    var total: u64 = 0;
    for (rt.shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            total += engine.getPool().available();
        }
    }
    return total;
}

/// 单个 ZC 缓冲区容量
pub fn bufCapacity() u32 {
    return ZC_BUFFER_CAPACITY;
}

/// 批量释放 ZC 缓冲区
pub fn bufReleaseBatch(handles: []?*anyopaque) void {
    for (handles) |h_opt| {
        if (h_opt) |h| zig_api.releaseZcBuffer(h);
    }
}

// ============================================================================
// 4. Set_*
// ============================================================================

/// 日志级别（数值与 zstack_abi.h 注释一致）
pub const LogLevel = enum(u32) {
    err = 0,
    warn = 1,
    info = 2,
    debug = 3,
};

/// 设置日志级别
pub fn setLogLevel(level: u32) !void {
    switch (level) {
        0 => std.log.scoped(.zstack).warn("log level set to err", .{}),
        1 => std.log.scoped(.zstack).warn("log level set to warn", .{}),
        2 => std.log.scoped(.zstack).warn("log level set to info", .{}),
        3 => std.log.scoped(.zstack).warn("log level set to debug", .{}),
        else => return error.Invalid,
    }
    zig_api.runtimeHandle().log_level = level;
}

/// 自定义日志回调类型（C ABI：void(*)(uint32_t, const char*, void*)）
pub const LogCb = *const fn (level: u32, msg: [*:0]const u8, user_data: *anyopaque) callconv(.c) void;

/// 设置自定义日志回调
pub fn setLogger(cb: ?LogCb, user_data: ?*anyopaque) !void {
    const rt = zig_api.runtimeHandle();
    rt.log_cb = cb;
    rt.log_user_data = user_data;
}

/// 把当前工作线程绑定到指定 CPU 核心
pub fn setCpuAffinity(cpu_id: u32) !void {
    var mask: std.os.linux.cpu_set_t = .{0} ** @typeInfo(std.os.linux.cpu_set_t).array.len;
    const bits_per_word: u32 = @bitSizeOf(usize);
    const word_idx = cpu_id / bits_per_word;
    const bit_idx: std.math.Log2Int(usize) = @intCast(cpu_id % bits_per_word);
    if (word_idx < mask.len) {
        mask[word_idx] |= @as(usize, 1) << @intCast(bit_idx);
    } else {
        return error.InvalidCpu;
    }
    try std.os.linux.sched_setaffinity(std.os.linux.gettid(), &mask);
}

/// 把当前工作线程绑定到指定 NUMA 节点
pub fn setNumaNode(node_id: u32) !void {
    if (af_xdp.getNumaManager()) |nm| {
        try nm.bindToNode(node_id);
    }
}

/// 运行时调整最大连接数
pub fn setMaxConnections(max_conns: u32) u32 {
    return config_mod.rtSetMaxTcpConn(max_conns);
}

/// 运行时调整关闭超时（毫秒）
pub fn setCloseTimeout(timeout_ms: u32) u32 {
    config_mod.rtSetTcpMslMs(timeout_ms);
    return timeout_ms;
}

/// 运行时调整轮询超时默认值（毫秒）
pub fn setPollTimeout(timeout_ms: i32) i32 {
    configModGlobalPollTimeoutMs().* = timeout_ms;
    return timeout_ms;
}

fn configModGlobalPollTimeoutMs() *i32 {
    const storage = struct {
        var value: i32 = -1;
    };
    return &storage.value;
}
