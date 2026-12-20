//! 运行时追踪：流水线事件、延迟直方图、慢路径与遥测导出。
const std = @import("std");
const os_paths = @import("../common/os_paths.zig");
const builtin = @import("builtin");
const build_options = @import("build_options");
const os_compat = @import("../common/os_compat.zig");
const swallowed = @import("../common/swallowed.zig");

pub const enabled = if (@hasDecl(build_options, "enable_trace")) build_options.enable_trace else false;

pub const EventType = enum(u8) {
    rx_packet,
    dispatch,
    queue_push,
    queue_pop,
    conn_accept,
    conn_close,
    conn_error,
    http_begin,
    http_end,
    tx_push,
    tx_send,
    tx_agg_push,
    tx_agg_pop,
    wakeup,
    drop,
    poll,
    advance,
    // ============================================================================
    // 流水线中间事件（v2）
    // ============================================================================
    route_match,
    handler_begin,
    handler_end,
    response_create,
    send_attempt,
    send_wouldblock,
    send_error,
};

/// 不同事件类型的数量（用于数组定长）
pub const EVENT_TYPE_COUNT = @typeInfo(EventType).@"enum".fields.len;

pub const TraceEvent = struct {
    conn_id: u64,
    timestamp_ns: u64,
    worker_id: u16,
    cpu_id: u16,
    event_type: EventType,
    extra: u32,
};

pub const RING_SIZE = 16384;

pub const TraceRingBuffer = struct {
    write_idx: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    read_idx: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    events: [RING_SIZE]TraceEvent = undefined,

    pub fn write(self: *TraceRingBuffer, event: TraceEvent) bool {
        const w = self.write_idx.load(.monotonic);
        const r = self.read_idx.load(.acquire);
        if (w -% r >= RING_SIZE) {
            return false; // 已满，丢弃事件
        }
        self.events[w % RING_SIZE] = event;
        self.write_idx.store(w +% 1, .release);
        return true;
    }

    pub fn read(self: *TraceRingBuffer, out: *TraceEvent) bool {
        const r = self.read_idx.load(.monotonic);
        const w = self.write_idx.load(.acquire);
        if (r == w) {
            return false; // 空
        }
        out.* = self.events[r % RING_SIZE];
        self.read_idx.store(r +% 1, .release);
        return true;
    }
};

pub const TraceMetrics = struct {
    rx_packet: u64 = 0,
    dispatch: u64 = 0,
    queue_push: u64 = 0,
    queue_pop: u64 = 0,
    conn_accept: u64 = 0,
    conn_close: u64 = 0,
    conn_error: u64 = 0,
    http_begin: u64 = 0,
    http_end: u64 = 0,
    tx_push: u64 = 0,
    tx_send: u64 = 0,
    tx_agg_push: u64 = 0,
    tx_agg_pop: u64 = 0,
    wakeup: u64 = 0,
    drop: u64 = 0,
    poll: u64 = 0,
    advance: u64 = 0,
    // 流水线中间事件
    route_match: u64 = 0,
    handler_begin: u64 = 0,
    handler_end: u64 = 0,
    response_create: u64 = 0,
    send_attempt: u64 = 0,
    send_wouldblock: u64 = 0,
    send_error: u64 = 0,
};

/// 所有事件类型的每秒速率快照
pub const TraceRates = struct {
    rx_packet: u64 = 0,
    dispatch: u64 = 0,
    queue_push: u64 = 0,
    queue_pop: u64 = 0,
    conn_accept: u64 = 0,
    conn_close: u64 = 0,
    conn_error: u64 = 0,
    http_begin: u64 = 0,
    http_end: u64 = 0,
    tx_push: u64 = 0,
    tx_send: u64 = 0,
    tx_agg_push: u64 = 0,
    tx_agg_pop: u64 = 0,
    wakeup: u64 = 0,
    drop: u64 = 0,
    poll: u64 = 0,
    advance: u64 = 0,
    route_match: u64 = 0,
    handler_begin: u64 = 0,
    handler_end: u64 = 0,
    response_create: u64 = 0,
    send_attempt: u64 = 0,
    send_wouldblock: u64 = 0,
    send_error: u64 = 0,
};

fn computeRates(prev: TraceMetrics, curr: TraceMetrics, diff_ms: u64) TraceRates {
    const factor: u64 = if (diff_ms > 0) 1000 / diff_ms else 0;
    return .{
        .rx_packet = (curr.rx_packet -% prev.rx_packet) *% factor,
        .dispatch = (curr.dispatch -% prev.dispatch) *% factor,
        .queue_push = (curr.queue_push -% prev.queue_push) *% factor,
        .queue_pop = (curr.queue_pop -% prev.queue_pop) *% factor,
        .conn_accept = (curr.conn_accept -% prev.conn_accept) *% factor,
        .conn_close = (curr.conn_close -% prev.conn_close) *% factor,
        .conn_error = (curr.conn_error -% prev.conn_error) *% factor,
        .http_begin = (curr.http_begin -% prev.http_begin) *% factor,
        .http_end = (curr.http_end -% prev.http_end) *% factor,
        .tx_push = (curr.tx_push -% prev.tx_push) *% factor,
        .tx_send = (curr.tx_send -% prev.tx_send) *% factor,
        .tx_agg_push = (curr.tx_agg_push -% prev.tx_agg_push) *% factor,
        .tx_agg_pop = (curr.tx_agg_pop -% prev.tx_agg_pop) *% factor,
        .wakeup = (curr.wakeup -% prev.wakeup) *% factor,
        .drop = (curr.drop -% prev.drop) *% factor,
        .poll = (curr.poll -% prev.poll) *% factor,
        .advance = (curr.advance -% prev.advance) *% factor,
        .route_match = (curr.route_match -% prev.route_match) *% factor,
        .handler_begin = (curr.handler_begin -% prev.handler_begin) *% factor,
        .handler_end = (curr.handler_end -% prev.handler_end) *% factor,
        .response_create = (curr.response_create -% prev.response_create) *% factor,
        .send_attempt = (curr.send_attempt -% prev.send_attempt) *% factor,
        .send_wouldblock = (curr.send_wouldblock -% prev.send_wouldblock) *% factor,
        .send_error = (curr.send_error -% prev.send_error) *% factor,
    };
}

// ============================================================================
// 前向声明（TraceSharedMemory 依赖）
// ============================================================================
// 这些类型必须在 TraceSharedMemory 之前定义，因为 per_thread_latencies
// 需要跨进程共享（zlwebserver 写入，zlstackd trace reader 读取）

/// 延迟直方图桶数（混合桶设计）
/// - 区域 1 [0, 128us): 线性 2us 步进 → 64 桶 (索引 0-63)
/// - 区域 2 [128us, 1ms): 线性 16us 步进 → 56 桶 (索引 64-119)
/// - 区域 3 [1ms, 128ms+)：2 的幂 → 8 桶（索引 120-127）
const LATENCY_BUCKETS = 128;

/// 混合桶边界常量（单位: ns）
const LINEAR1_END_NS: u64 = 128_000; // 128 微秒
const LINEAR2_END_NS: u64 = 1_024_000; // 约 1ms（1024us）
const LINEAR1_STEP_NS: u64 = 2_000; // 2 微秒
const LINEAR2_STEP_NS: u64 = 16_000; // 16 微秒
const LINEAR1_COUNT: usize = 64; // 0-63
const LINEAR2_COUNT: usize = 56; // 64-119
const LOG_REGION_START: usize = 120; // 索引 120 开始

/// 将桶索引转换为下界（ns）
inline fn bucketLowerBoundNs(bucket_idx: usize) u64 {
    if (bucket_idx < LINEAR1_COUNT) {
        // 区域 1: 0-128us, 线性 2us
        return @as(u64, bucket_idx) * LINEAR1_STEP_NS;
    } else if (bucket_idx < LOG_REGION_START) {
        // 区域 2: 128us-1ms, 线性 16us
        return LINEAR1_END_NS + @as(u64, bucket_idx - LINEAR1_COUNT) * LINEAR2_STEP_NS;
    } else {
        // 区域 3：1ms+，2 的幂
        // 下界 = 1_024_000 * 2^(idx - 120)
        const shift: u6 = @intCast(bucket_idx - LOG_REGION_START);
        return LINEAR2_END_NS << shift;
    }
}

/// HTTP Request 生命周期阶段
pub const PipelineStage = enum(u8) {
    accept, // 瞬时: http_begin
    parse, // 有耗时 (预留)
    route, // 瞬时: route_match
    handler, // 有耗时: handler_begin → handler_end
    response, // 瞬时: response_create
    send, // 有耗时: send_attempt → (完成)
    complete, // 瞬时: http_end
};

/// TX Pipeline 阶段
pub const TxStage = enum(u8) {
    enqueue, // 瞬时: tx_push
    send, // 瞬时: tx_send
    flush, // 有耗时 (预留)
};

/// 统一阶段索引——所有 Stage 类型映射到此，用于 histogram 数组索引
pub const Stage = enum(u8) {
    // 流水线阶段（0-6）
    accept,
    parse,
    route,
    handler,
    response,
    send,
    complete,
    // TX 阶段（7-9）
    tx_enqueue,
    tx_send,
    tx_flush,
    // v6：IPC 与发送子阶段（10-14）
    ipc_close,
    send_prepare,
    enqueue_tx,
    runtime_flush,
    backend_send,
};

pub const STAGE_COUNT = @typeInfo(Stage).@"enum".fields.len;

/// 延迟直方图——永远只存原始数据，统计指标全部在 Reader 端算
pub const LatencyHistogram = struct {
    count: u64 = 0,
    sum_ns: u64 = 0,
    buckets: [LATENCY_BUCKETS]u64 = [_]u64{0} ** LATENCY_BUCKETS,

    pub inline fn record(self: *LatencyHistogram, duration_ns: u64) void {
        self.count +%= 1;
        self.sum_ns +%= duration_ns;
        if (duration_ns < LINEAR1_END_NS) {
            // 区域 1: 0-128us, 线性 2us
            self.buckets[duration_ns / LINEAR1_STEP_NS] += 1;
        } else if (duration_ns < LINEAR2_END_NS) {
            // 区域 2: 128us-1ms, 线性 16us
            self.buckets[LINEAR1_COUNT + (duration_ns - LINEAR1_END_NS) / LINEAR2_STEP_NS] += 1;
        } else {
            // 区域 3：1ms+，2 的幂
            // 将 duration_ns 右移 10 位 (除以 1024)，然后取 floor(log2)
            const scaled = duration_ns >> 10;
            const leading = @clz(scaled);
            const log2_scaled: u6 = if (leading >= 64) 0 else @intCast(63 - leading);
            // scaled >= 1000 > 2^9, 所以 log2_scaled >= 9
            const idx = @min(LATENCY_BUCKETS - 1, LOG_REGION_START + @as(usize, log2_scaled) - 9);
            self.buckets[idx] += 1;
        }
    }

    /// 将另一个直方图的数据合并到当前直方图（用于跨 shard 聚合）
    pub fn merge(self: *LatencyHistogram, other: *const LatencyHistogram) void {
        self.count +%= other.count;
        self.sum_ns +%= other.sum_ns;
        for (0..LATENCY_BUCKETS) |b| {
            self.buckets[b] +%= other.buckets[b];
        }
    }

    pub fn percentile(self: *const LatencyHistogram, pct: f64) u64 {
        if (self.count == 0) return 0;
        const target = @as(u64, @intFromFloat(@as(f64, @floatFromInt(self.count)) * pct));
        var cum: u64 = 0;
        for (self.buckets, 0..) |b, i| {
            cum += b;
            if (cum >= target) {
                return bucketLowerBoundNs(i);
            }
        }
        return self.maxBucketNs();
    }

    pub fn maxBucketNs(self: *const LatencyHistogram) u64 {
        var i: usize = LATENCY_BUCKETS;
        while (i > 0) {
            i -= 1;
            if (self.buckets[i] > 0) {
                return bucketLowerBoundNs(i);
            }
        }
        return 0;
    }

    pub fn avgNs(self: *const LatencyHistogram) u64 {
        if (self.count == 0) return 0;
        return self.sum_ns / self.count;
    }
};

/// RAII 风格的作用域计时器——简化 latency 埋点代码
///
/// 正确用法（start 在 defer 之外，只有 stop 在 defer 中）：
/// const t = trace.ScopeTimer.start(&hist);
/// defer t.stop();
/// doSomething();  // ← 被计时的代码
///
/// 错误用法（start 和 stop 都在 defer 中，计时近乎为零）：
/// defer trace.ScopeTimer.start(&hist).stop();  // ← BUG！
/// doSomething();
///
/// optional 模式（当直方图可能不可用时）：
/// const t = if (lat) |l| trace.ScopeTimer.start(l) else null;
/// defer if (t) |timer| timer.stop();
/// doSomething();
pub const ScopeTimer = struct {
    hist: *LatencyHistogram,
    start_ns: u64,

    /// 开始计时——记录当前单调时钟时间戳
    /// trace 禁用时（comptime enabled=false）整个（P0-CPU-OPT 2026-08-01）
    /// start/stop 编译期为 no-op，消除 forwardShmTraffic 等热路径上每个子操作
    /// 2 次 clock_gettime 的开销（KVM 下 ~28µs/次，实测 ~12K 次/s ≈ 35% core）。
    pub inline fn start(hist: *LatencyHistogram) ScopeTimer {
        if (!enabled) return .{ .hist = hist, .start_ns = 0 };
        return .{ .hist = hist, .start_ns = monotonicNowNs() };
    }

    /// 停止计时——计算耗时并 record() 到直方图
    pub inline fn stop(self: ScopeTimer) void {
        if (!enabled) return;
        self.hist.record(monotonicNowNs() -% self.start_ns);
    }
};

// ============================================================================
// 慢路径追踪
// ============================================================================
// 当某次调用耗时超过阈值时，输出一行 SLOW 日志，携带上下文信息。
// 与 Histogram 互补：Histogram 给分布，SLOW 给具体哪一次调用慢了。
//
// 设计要点：
// 1. 阈值可配置（1ms / 5ms / 10ms），默认 1ms
// 2. 上下文通过 SlowCtx 结构体传入，字段可选
// 3. stop() 时既 record 到 histogram（兼容现有统计），又检查阈值
// 4. 日志格式：SLOW: worker=X conn=Y stage=Z elapsed=Nus ...
// 5. 限流：thread-local 计数器，每 256 条 SLOW 日志后只输出 1 条，
// 防止日志风暴

/// Slow-path trace reason 枚举——用 u8 而非字符串，热路径只传一个 byte
/// 日志输出时用 @tagName 转字符串，Histogram 也能直接按 reason id 统计
pub const SlowReason = enum(u8) {
    none = 0,
    entry = 1, // 刚进入函数，还没到达任何分支
    tcp_parsed = 2, // TCP 头部解析完成
    fast_path = 3, // 快路径命中会话
    session_lookup = 4, // flow cache / 统一查找
    syn_accept = 5, // SYN → listener → accept_ready
    synack_gen = 6, // SYN-ACK 生成
    listener_cookie = 7, // listener SYN cookie 验证
    syn_matched = 8, // SYN 路径命中连接
    slow_path = 9, // 慢路径 matched conn
    ack_process = 10, // ACK 处理（预留）
    payload = 11, // payload 交付（预留）
    ooo_insert = 12, // 乱序插入（预留）
    tcp_output = 13, // TCP 输出构造（预留）
    ring_push = 14, // 事件推入队列（预留）
    batch = 15, // 批量操作（如 ingest batch）
    timer_rtx = 16, // 定时器 / 重传
};

/// Slow-path trace 上下文——携带慢调用诊断所需的信息
pub const SlowCtx = struct {
    stage: []const u8, // 阶段名称（静态字符串）
    reason: SlowReason = .none, // 子分支原因（枚举，热路径只传一个 byte）
    shard_idx: u16 = 0, // worker / shard 索引
    conn_id: u64 = 0, // 连接句柄（0 = 无连接 / 批量操作）
    tcp_state: u8 = 0, // TCP 状态枚举值（0 = unknown）
    packet_len: u16 = 0, // 数据包长度
    tcp_flags: u8 = 0, // TCP 标志位
    extra: u64 = 0, // 通用额外字段（如 dequeued count, batch size 等）
};

/// 慢路径作用域计时器——超过阈值时输出 SLOW 日志
/// 同时也 record 到 histogram（与 ScopeTimer 兼容）
///
/// 用法：
/// const ctx = trace.SlowCtx{ .stage = "ingest", .shard_idx = shard_idx, .extra = dequeued };
/// const s = trace.SlowScope.start(&hist, ctx, 1_000_000); // 1ms
/// defer s.stop();
/// doSomething();
pub const SlowScope = struct {
    hist: ?*LatencyHistogram,
    ctx: SlowCtx,
    start_ns: u64,
    threshold_ns: u64,

    /// 开始计时
    pub inline fn start(hist: ?*LatencyHistogram, ctx: SlowCtx, threshold_ns: u64) SlowScope {
        return .{
            .hist = hist,
            .ctx = ctx,
            .start_ns = monotonicNowNs(),
            .threshold_ns = threshold_ns,
        };
    }

    /// 停止计时——record 到 histogram + 检查阈值输出 SLOW 日志
    pub inline fn stop(self: SlowScope) void {
        const elapsed = monotonicNowNs() -% self.start_ns;
        if (self.hist) |h| h.record(elapsed);
        if (elapsed >= self.threshold_ns) {
            slowLog(self.ctx, elapsed);
        }
    }
};

/// SLOW 日志限流：thread-local 计数器
/// 每 SLOW_LOG_LIMIT 条只输出 1 条，防止日志风暴
const SLOW_LOG_LIMIT: u32 = 256;

threadlocal var slow_log_suppressed: u32 = 0;

/// 输出 SLOW 日志（带限流）
/// 每条日志携带：worker / conn / stage / reason / elapsed / tcp_state / payload / flags / cpu / tid / ts
/// ts 是单调时钟纳秒时间戳，用于与 sched_switch / perf / dmesg / softirq 按时间对齐
/// tid 是内核线程 ID，用于与 eBPF / perf / bpftrace 直接关联
fn slowLog(ctx: SlowCtx, elapsed_ns: u64) void {
    // 对长尾事件（>= 10ms）绕过抑制，以捕获 32ms 以上的异常
    if (elapsed_ns < 10_000_000) {
        slow_log_suppressed +%= 1;
        if (slow_log_suppressed > 1 and slow_log_suppressed < SLOW_LOG_LIMIT) return;
        if (slow_log_suppressed >= SLOW_LOG_LIMIT) slow_log_suppressed = 0;
    }

    const cpu = getCpuId();
    const tid = std.os.linux.gettid();
    const ts = monotonicNowNs();
    const elapsed_us = elapsed_ns / 1000;
    std.log.warn("SLOW: ts={d} tid={d} worker={d} conn={d} stage={s} reason={s} elapsed={d}us tcp_state={d} payload={d} flags=0x{x} cpu={d} extra={d}", .{
        ts,         tid,           ctx.shard_idx,  ctx.conn_id,   ctx.stage, @tagName(ctx.reason),
        elapsed_us, ctx.tcp_state, ctx.packet_len, ctx.tcp_flags, cpu,       ctx.extra,
    });
}

const MAX_TRACE_THREADS = 128;

pub const TraceSharedMemory = struct {
    magic: u64 = 0,
    ring_alloc_idx: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    rings: [128]TraceRingBuffer = [_]TraceRingBuffer{.{}} ** 128,
    metrics: TraceMetrics = .{},
    metrics_lock: std.atomic.Mutex = .unlocked,
    // 跨进程共享的延迟直方图：zlwebserver 写入，zlstackd trace reader 读取
    per_thread_latencies: [MAX_TRACE_THREADS][STAGE_COUNT]LatencyHistogram = [_][STAGE_COUNT]LatencyHistogram{[_]LatencyHistogram{.{}} ** STAGE_COUNT} ** MAX_TRACE_THREADS,
};

pub var g_shm: ?*TraceSharedMemory = null;
pub threadlocal var thread_ring_idx: ?u16 = null;

pub fn initShm() void {
    if (!enabled) return;
    if (g_shm != null) return;

    mapShm() catch |err| {
        std.log.err("mapShm failed: {any}", .{err});
        return;
    };

    if (g_shm) |shm| {
        // Magic number v3: LatencyHistogram 桶数从 24 改为 128（混合桶），结构体布局变更
        // Magic number v4: 新增 ipc_close / send_prepare / enqueue_tx / runtime_flush / backend_send 阶段
        if (shm.magic != 0x5452414345534847) {
            shm.ring_alloc_idx = std.atomic.Value(usize).init(0);
            for (&shm.rings) |*ring| {
                ring.write_idx = std.atomic.Value(usize).init(0);
                ring.read_idx = std.atomic.Value(usize).init(0);
            }
            shm.metrics = .{};
            shm.metrics_lock = .unlocked;
            // 初始化延迟直方图
            shm.per_thread_latencies = [_][STAGE_COUNT]LatencyHistogram{[_]LatencyHistogram{.{}} ** STAGE_COUNT} ** MAX_TRACE_THREADS;
            shm.magic = 0x5452414345534847;
        }
    }
}

fn mapShm() !void {
    var path_buf: [256:0]u8 = undefined;
    const path = os_paths.dev_shm_trace;
    @memcpy(path_buf[0..path.len], path);
    path_buf[path.len] = 0;

    const fd_val = std.os.linux.open(&path_buf, @as(std.os.linux.O, @bitCast(@as(u32, 2 | 64))), 0o666);
    const fd_err = std.os.linux.errno(fd_val);
    if (fd_err != .SUCCESS) {
        std.log.err("Failed to open /dev/shm/zlstack_trace: {any}", .{fd_err});
        return error.OpenFailed;
    }
    const fd: i32 = @intCast(fd_val);
    defer _ = std.os.linux.close(fd);

    const size = @sizeOf(TraceSharedMemory);

    // ftruncate
    const rc = std.os.linux.syscall2(std.os.linux.SYS.ftruncate, @intCast(fd), size);
    if (rc >= 0xfffffffffffff000) {
        std.log.err("ftruncate failed with error code: {d}", .{@as(isize, @bitCast(rc))});
        return error.FtruncateFailed;
    }

    // mmap
    const prot_read = 1;
    const prot_write = 2;
    const map_shared = 1;
    const addr_int = std.os.linux.syscall6(std.os.linux.SYS.mmap, 0, size, prot_read | prot_write, map_shared, @intCast(fd), 0);

    if (addr_int >= 0xfffffffffffff000) {
        std.log.err("mmap failed with error code: {d}", .{@as(isize, @bitCast(addr_int))});
        return error.MmapFailed;
    }

    g_shm = @ptrFromInt(addr_int);
}

pub fn registerThread() u16 {
    const shm = g_shm orelse return 999;
    const idx = shm.ring_alloc_idx.fetchAdd(1, .monotonic);
    if (idx >= 128) {
        return 999;
    }
    return @intCast(idx);
}

pub fn getOrRegisterThreadIdx() u16 {
    if (thread_ring_idx) |idx| return idx;
    const idx = registerThread();
    thread_ring_idx = idx;
    return idx;
}

pub fn getCpuId() u16 {
    var cpu: u32 = 0;
    _ = std.os.linux.syscall3(std.os.linux.SYS.getcpu, @intFromPtr(&cpu), 0, 0);
    return @intCast(cpu);
}

/// 获取单调时钟纳秒时间戳（内部使用 + ScopeTimer 使用）
/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全），替原来裸 syscall 路径。
pub const monotonicNowNs = @import("../common/util.zig").monotonicNowNs;

pub inline fn emit(event_type: EventType, conn_id: u64, extra: u32) void {
    if (!enabled) return;
    const shm = g_shm orelse return;

    const ring_idx = getOrRegisterThreadIdx();
    if (ring_idx >= 128) return;

    const timestamp_ns = monotonicNowNs();

    const cpu = getCpuId();

    const ev = TraceEvent{
        .conn_id = conn_id,
        .timestamp_ns = timestamp_ns,
        .worker_id = ring_idx,
        .cpu_id = cpu,
        .event_type = event_type,
        .extra = extra,
    };
    _ = shm.rings[ring_idx].write(ev);
}

fn lockMetrics(shm: *TraceSharedMemory) void {
    while (!shm.metrics_lock.tryLock()) {
        std.atomic.spinLoopHint();
    }
}

fn unlockMetrics(shm: *TraceSharedMemory) void {
    shm.metrics_lock.unlock();
}

pub fn getMetricsSnapshot() TraceMetrics {
    const shm = g_shm orelse return .{};
    lockMetrics(shm);
    defer unlockMetrics(shm);
    return shm.metrics;
}

const ConnectionTimeline = struct {
    conn_id: u64 = 0,
    events: [16]TraceEvent = undefined,
    event_count: usize = 0,
    start_time: u64 = 0,
};

var sampled_timelines: [128]ConnectionTimeline = [_]ConnectionTimeline{.{}} ** 128;
var should_stop_trace_reader = std.atomic.Value(bool).init(false);
var trace_reader_thread: ?std.Thread = null;

pub fn start() !void {
    if (!enabled) return;
    initShm();
    should_stop_trace_reader.store(false, .release);
    trace_reader_thread = try std.Thread.spawn(.{}, traceReaderLoop, .{});
}

pub fn stop() void {
    if (!enabled) return;
    should_stop_trace_reader.store(true, .release);
    if (trace_reader_thread) |t| {
        t.join();
        trace_reader_thread = null;
    }
}

fn renderAndPrintTimeline(timeline: *ConnectionTimeline) void {
    const event_count = @min(timeline.event_count, timeline.events.len);
    if (event_count == 0) return;

    const fd = os_compat.fs.openFileAbsolute(os_paths.tmp_timeline_log, .{ .write = true, .create = true, .nofollow = true, .nonblock = true }) catch return;
    defer os_compat.fs.close(fd);

    _ = std.os.linux.syscall3(std.os.linux.SYS.lseek, @intCast(fd), 0, 2);

    var buf: [4096]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buf);
    const buf_writer = fbs.writer();

    buf_writer.print("\n=== Connection {d} Timeline ===\n", .{timeline.conn_id}) catch {
        swallowed.note(.observability_best_effort);
    };

    const start_t = timeline.start_time;
    var prev_t = start_t;
    var last_t = timeline.events[event_count - 1].timestamp_ns;
    if (last_t < start_t) last_t = start_t;
    const total_duration = last_t - start_t;
    const total_us = @as(f64, @floatFromInt(total_duration)) / 1000.0;

    for (timeline.events[0..event_count]) |ev| {
        const offset_ns = ev.timestamp_ns -% start_t;
        const offset_us = @as(f64, @floatFromInt(offset_ns)) / 1000.0;
        const duration_ns = ev.timestamp_ns -% prev_t;
        const duration_us = @as(f64, @floatFromInt(duration_ns)) / 1000.0;

        var bar: [20]u8 = undefined;
        const pct = if (total_duration > 0) @as(f64, @floatFromInt(duration_ns)) / @as(f64, @floatFromInt(total_duration)) else 0.0;
        const bar_len = @min(20, @as(usize, @intFromFloat(pct * 20.0)));
        @memset(bar[0..bar_len], '#');
        @memset(bar[bar_len..20], ' ');

        const tag = if (@intFromEnum(ev.event_type) < EVENT_TYPE_COUNT) @tagName(ev.event_type) else "unknown";
        buf_writer.print("  {s:<12} (t={d:>8.3}us) : [{s}] ({d:.3}us) [W={d}, CPU={d}]\n", .{
            tag,
            offset_us,
            bar,
            duration_us,
            ev.worker_id,
            ev.cpu_id,
        }) catch {
            swallowed.note(.observability_best_effort);
        };

        prev_t = ev.timestamp_ns;
    }
    buf_writer.print("Total Latency: {d:.3}us\n", .{total_us}) catch {
        swallowed.note(.observability_best_effort);
    };

    const msg = fbs.getWritten();
    _ = os_compat.fs.writeAll(fd, msg) catch {
        swallowed.note(.observability_best_effort);
    };

    if (timeline.conn_id % 1000 == 0) {
        std.log.info("{s}", .{msg});
    }
}

fn writePrometheusMetrics(m: TraceMetrics, r: TraceRates) !void {
    const fd = os_compat.fs.openFileAbsolute(os_paths.tmp_metrics_prom, .{ .write = true, .create = true, .truncate = true, .nofollow = true, .nonblock = true }) catch return;
    defer os_compat.fs.close(fd);

    var buf: [8192]u8 = undefined;
    // 第 1 部分：累计指标（24 个参数）
    const part1 = std.fmt.bufPrint(&buf, "# ZLStack Trace Metrics (cumulative + per-second rates)\n" ++
        "zlstack_rx_packet_total {d}\n" ++
        "zlstack_dispatch_total {d}\n" ++
        "zlstack_queue_push_total {d}\n" ++
        "zlstack_queue_pop_total {d}\n" ++
        "zlstack_conn_accept_total {d}\n" ++
        "zlstack_conn_close_total {d}\n" ++
        "zlstack_conn_error_total {d}\n" ++
        "zlstack_http_begin_total {d}\n" ++
        "zlstack_http_end_total {d}\n" ++
        "zlstack_route_match_total {d}\n" ++
        "zlstack_handler_begin_total {d}\n" ++
        "zlstack_handler_end_total {d}\n" ++
        "zlstack_response_create_total {d}\n" ++
        "zlstack_send_attempt_total {d}\n" ++
        "zlstack_send_wouldblock_total {d}\n" ++
        "zlstack_send_error_total {d}\n" ++
        "zlstack_tx_push_total {d}\n" ++
        "zlstack_tx_send_total {d}\n" ++
        "zlstack_tx_agg_push_total {d}\n" ++
        "zlstack_tx_agg_pop_total {d}\n" ++
        "zlstack_wakeup_total {d}\n" ++
        "zlstack_drop_total {d}\n" ++
        "zlstack_poll_total {d}\n" ++
        "zlstack_advance_total {d}\n", .{
        m.rx_packet,       m.dispatch,     m.queue_push,      m.queue_pop,
        m.conn_accept,     m.conn_close,   m.conn_error,      m.http_begin,
        m.http_end,        m.route_match,  m.handler_begin,   m.handler_end,
        m.response_create, m.send_attempt, m.send_wouldblock, m.send_error,
        m.tx_push,         m.tx_send,      m.tx_agg_push,     m.tx_agg_pop,
        m.wakeup,          m.drop,         m.poll,            m.advance,
    }) catch return;
    os_compat.fs.writeAll(fd, part1) catch {
        swallowed.note(.observability_best_effort);
    };

    // 第 2 部分：每秒速率（20 个参数）
    var buf2: [4096]u8 = undefined;
    const part2 = std.fmt.bufPrint(&buf2, "# Per-second rates\n" ++
        "zlstack_rx_packet_rate {d}\n" ++
        "zlstack_dispatch_rate {d}\n" ++
        "zlstack_queue_push_rate {d}\n" ++
        "zlstack_queue_pop_rate {d}\n" ++
        "zlstack_conn_accept_rate {d}\n" ++
        "zlstack_conn_close_rate {d}\n" ++
        "zlstack_conn_error_rate {d}\n" ++
        "zlstack_http_begin_rate {d}\n" ++
        "zlstack_http_end_rate {d}\n" ++
        "zlstack_route_match_rate {d}\n" ++
        "zlstack_handler_begin_rate {d}\n" ++
        "zlstack_handler_end_rate {d}\n" ++
        "zlstack_response_create_rate {d}\n" ++
        "zlstack_send_attempt_rate {d}\n" ++
        "zlstack_send_wouldblock_rate {d}\n" ++
        "zlstack_send_error_rate {d}\n" ++
        "zlstack_tx_push_rate {d}\n" ++
        "zlstack_tx_send_rate {d}\n" ++
        "zlstack_drop_rate {d}\n" ++
        "zlstack_wakeup_rate {d}\n", .{
        r.rx_packet,       r.dispatch,     r.queue_push,      r.queue_pop,
        r.conn_accept,     r.conn_close,   r.conn_error,      r.http_begin,
        r.http_end,        r.route_match,  r.handler_begin,   r.handler_end,
        r.response_create, r.send_attempt, r.send_wouldblock, r.send_error,
        r.tx_push,         r.tx_send,      r.drop,            r.wakeup,
    }) catch return;
    os_compat.fs.writeAll(fd, part2) catch {
        swallowed.note(.observability_best_effort);
    };
}

fn writeJsonMetrics(m: TraceMetrics, r: TraceRates) !void {
    const fd = os_compat.fs.openFileAbsolute(os_paths.tmp_metrics_json, .{ .write = true, .create = true, .truncate = true, .nofollow = true, .nonblock = true }) catch return;
    defer os_compat.fs.close(fd);

    var buf: [8192]u8 = undefined;
    // 第 1 部分：累计指标（24 个参数）
    const part1 = std.fmt.bufPrint(&buf, "{{\n" ++
        "  \"cumulative\": {{\n" ++
        "    \"rx_packet\": {d},\n" ++
        "    \"dispatch\": {d},\n" ++
        "    \"queue_push\": {d},\n" ++
        "    \"queue_pop\": {d},\n" ++
        "    \"conn_accept\": {d},\n" ++
        "    \"conn_close\": {d},\n" ++
        "    \"conn_error\": {d},\n" ++
        "    \"http_begin\": {d},\n" ++
        "    \"http_end\": {d},\n" ++
        "    \"route_match\": {d},\n" ++
        "    \"handler_begin\": {d},\n" ++
        "    \"handler_end\": {d},\n" ++
        "    \"response_create\": {d},\n" ++
        "    \"send_attempt\": {d},\n" ++
        "    \"send_wouldblock\": {d},\n" ++
        "    \"send_error\": {d},\n" ++
        "    \"tx_push\": {d},\n" ++
        "    \"tx_send\": {d},\n" ++
        "    \"tx_agg_push\": {d},\n" ++
        "    \"tx_agg_pop\": {d},\n" ++
        "    \"wakeup\": {d},\n" ++
        "    \"drop\": {d},\n" ++
        "    \"poll\": {d},\n" ++
        "    \"advance\": {d}\n" ++
        "  }},\n", .{
        m.rx_packet,       m.dispatch,     m.queue_push,      m.queue_pop,
        m.conn_accept,     m.conn_close,   m.conn_error,      m.http_begin,
        m.http_end,        m.route_match,  m.handler_begin,   m.handler_end,
        m.response_create, m.send_attempt, m.send_wouldblock, m.send_error,
        m.tx_push,         m.tx_send,      m.tx_agg_push,     m.tx_agg_pop,
        m.wakeup,          m.drop,         m.poll,            m.advance,
    }) catch return;
    os_compat.fs.writeAll(fd, part1) catch {
        swallowed.note(.observability_best_effort);
    };

    // 第 2 部分：速率（20 个参数）
    var buf2: [4096]u8 = undefined;
    const part2 = std.fmt.bufPrint(&buf2, "  \"rates_per_sec\": {{\n" ++
        "    \"rx_packet\": {d},\n" ++
        "    \"dispatch\": {d},\n" ++
        "    \"queue_push\": {d},\n" ++
        "    \"queue_pop\": {d},\n" ++
        "    \"conn_accept\": {d},\n" ++
        "    \"conn_close\": {d},\n" ++
        "    \"conn_error\": {d},\n" ++
        "    \"http_begin\": {d},\n" ++
        "    \"http_end\": {d},\n" ++
        "    \"route_match\": {d},\n" ++
        "    \"handler_begin\": {d},\n" ++
        "    \"handler_end\": {d},\n" ++
        "    \"response_create\": {d},\n" ++
        "    \"send_attempt\": {d},\n" ++
        "    \"send_wouldblock\": {d},\n" ++
        "    \"send_error\": {d},\n" ++
        "    \"tx_push\": {d},\n" ++
        "    \"tx_send\": {d},\n" ++
        "    \"drop\": {d},\n" ++
        "    \"wakeup\": {d}\n" ++
        "  }}\n" ++
        "}}\n", .{
        r.rx_packet,       r.dispatch,     r.queue_push,      r.queue_pop,
        r.conn_accept,     r.conn_close,   r.conn_error,      r.http_begin,
        r.http_end,        r.route_match,  r.handler_begin,   r.handler_end,
        r.response_create, r.send_attempt, r.send_wouldblock, r.send_error,
        r.tx_push,         r.tx_send,      r.drop,            r.wakeup,
    }) catch return;
    os_compat.fs.writeAll(fd, part2) catch {
        swallowed.note(.observability_best_effort);
    };
}

fn traceReaderLoop() void {
    var last_print_ms = os_compat.time.milliTimestamp();
    var prev_metrics = TraceMetrics{};
    var local_metrics = TraceMetrics{};

    while (!should_stop_trace_reader.load(.acquire)) {
        const shm = g_shm orelse {
            os_compat.time.sleepMs(1);
            continue;
        };

        var event: TraceEvent = undefined;
        var got_any = false;

        for (&shm.rings) |*ring| {
            while (ring.read(&event)) {
                got_any = true;

                switch (event.event_type) {
                    .rx_packet => local_metrics.rx_packet += event.extra,
                    .dispatch => local_metrics.dispatch += event.extra,
                    .queue_push => local_metrics.queue_push += event.extra,
                    .queue_pop => local_metrics.queue_pop += event.extra,
                    .conn_accept => local_metrics.conn_accept += event.extra,
                    .conn_close => local_metrics.conn_close += 1,
                    .conn_error => local_metrics.conn_error += 1,
                    .http_begin => local_metrics.http_begin += event.extra,
                    .http_end => local_metrics.http_end += event.extra,
                    .tx_push => local_metrics.tx_push += event.extra,
                    .tx_send => local_metrics.tx_send += event.extra,
                    .tx_agg_push => local_metrics.tx_agg_push += event.extra,
                    .tx_agg_pop => local_metrics.tx_agg_pop += event.extra,
                    .wakeup => local_metrics.wakeup += event.extra,
                    .drop => local_metrics.drop += event.extra,
                    .poll => local_metrics.poll += 1,
                    .advance => local_metrics.advance += 1,
                    .route_match => local_metrics.route_match += 1,
                    .handler_begin => local_metrics.handler_begin += 1,
                    .handler_end => local_metrics.handler_end += 1,
                    .response_create => local_metrics.response_create += 1,
                    .send_attempt => local_metrics.send_attempt += 1,
                    .send_wouldblock => local_metrics.send_wouldblock += 1,
                    .send_error => local_metrics.send_error += 1,
                }

                if (event.conn_id != 0) {
                    const slot_idx = event.conn_id % 128;
                    var timeline = &sampled_timelines[slot_idx];

                    if (event.event_type == .conn_accept or event.event_type == .http_begin or timeline.conn_id != event.conn_id) {
                        timeline.conn_id = event.conn_id;
                        timeline.event_count = 0;
                        timeline.start_time = event.timestamp_ns;
                    }

                    if (timeline.event_count < 16) {
                        timeline.events[timeline.event_count] = event;
                        timeline.event_count += 1;
                    }

                    if (event.event_type == .tx_send or event.event_type == .http_end or event.event_type == .conn_close or event.event_type == .conn_error or event.event_type == .send_error) {
                        renderAndPrintTimeline(timeline);
                        timeline.conn_id = 0;
                    }
                }
            }
        }

        const now = os_compat.time.milliTimestamp();
        if (now - last_print_ms >= 1000) {
            const diff_ms: u64 = @intCast(now - last_print_ms);
            last_print_ms = now;

            const rates = computeRates(prev_metrics, local_metrics, diff_ms);
            prev_metrics = local_metrics;

            lockMetrics(shm);
            shm.metrics = local_metrics;
            unlockMetrics(shm);

            // 包含所有流水线阶段的一行摘要（拆成两次调用：32 参数上限）
            std.log.info("[TRACE] RX={d}({d}/s) Disp={d}({d}/s) Q+={d}({d}/s) Q-={d}({d}/s) Accept={d}({d}/s) Close={d}({d}/s) Err={d}({d}/s) HTTP_B={d}({d}/s) Route={d}({d}/s) Hdl_B={d}({d}/s) Hdl_E={d}({d}/s) Resp={d}({d}/s) HTTP_E={d}({d}/s)", .{
                local_metrics.rx_packet,       rates.rx_packet,
                local_metrics.dispatch,        rates.dispatch,
                local_metrics.queue_push,      rates.queue_push,
                local_metrics.queue_pop,       rates.queue_pop,
                local_metrics.conn_accept,     rates.conn_accept,
                local_metrics.conn_close,      rates.conn_close,
                local_metrics.conn_error,      rates.conn_error,
                local_metrics.http_begin,      rates.http_begin,
                local_metrics.route_match,     rates.route_match,
                local_metrics.handler_begin,   rates.handler_begin,
                local_metrics.handler_end,     rates.handler_end,
                local_metrics.response_create, rates.response_create,
                local_metrics.http_end,        rates.http_end,
            });
            std.log.info("[TRACE2] Send_Att={d}({d}/s) Send_WB={d}({d}/s) Send_Err={d}({d}/s) TX_Push={d}({d}/s) TX_Send={d}({d}/s) Drop={d}({d}/s) Wakeup={d}({d}/s)", .{
                local_metrics.send_attempt,    rates.send_attempt,
                local_metrics.send_wouldblock, rates.send_wouldblock,
                local_metrics.send_error,      rates.send_error,
                local_metrics.tx_push,         rates.tx_push,
                local_metrics.tx_send,         rates.tx_send,
                local_metrics.drop,            rates.drop,
                local_metrics.wakeup,          rates.wakeup,
            });

            // 瓶颈检测
            if (rates.rx_packet > 0) {
                if (rates.dispatch < rates.rx_packet / 2) {
                    std.log.warn("[TRACE BOTTLENECK] Dispatch rate ({d}/s) < 50% of RX rate ({d}/s) - dispatch lane may be full", .{ rates.dispatch, rates.rx_packet });
                }
                if (rates.queue_push > rates.queue_pop and (rates.queue_push - rates.queue_pop) > rates.queue_pop) {
                    std.log.warn("[TRACE BOTTLENECK] Queue push ({d}/s) >> Queue pop ({d}/s) - processing worker may be stuck", .{ rates.queue_push, rates.queue_pop });
                }
                // 流水线阶段丢弃检测
                if (rates.handler_end < rates.handler_begin / 2 and rates.handler_begin > 0) {
                    std.log.warn("[TRACE BOTTLENECK] Handler end ({d}/s) < 50% of Handler begin ({d}/s) - handler may be stuck or crashing", .{ rates.handler_end, rates.handler_begin });
                }
                if (rates.response_create < rates.handler_end / 2 and rates.handler_end > 0) {
                    std.log.warn("[TRACE BOTTLENECK] Response create ({d}/s) < 50% of Handler end ({d}/s) - response building may be failing", .{ rates.response_create, rates.handler_end });
                }
                if (rates.http_end < rates.response_create / 2 and rates.response_create > 0) {
                    std.log.warn("[TRACE BOTTLENECK] HTTP end ({d}/s) < 50% of Response create ({d}/s) - send path may be blocked", .{ rates.http_end, rates.response_create });
                }
                if (rates.send_wouldblock > rates.send_attempt / 2 and rates.send_attempt > 0) {
                    std.log.warn("[TRACE BOTTLENECK] Send WouldBlock ({d}/s) > 50% of Send attempts ({d}/s) - TX ring may be full", .{ rates.send_wouldblock, rates.send_attempt });
                }
                if (rates.send_error > 0) {
                    std.log.warn("[TRACE BOTTLENECK] Send errors ({d}/s) - socket send path is failing", .{rates.send_error});
                }
                if (rates.http_end < rates.http_begin / 2 and rates.http_begin > 0) {
                    std.log.warn("[TRACE BOTTLENECK] HTTP end ({d}/s) < 50% of HTTP begin ({d}/s) - app processing may be slow", .{ rates.http_end, rates.http_begin });
                }
                if (rates.tx_send < rates.tx_push / 2 and rates.tx_push > 0) {
                    std.log.warn("[TRACE BOTTLENECK] TX send ({d}/s) < 50% of TX push ({d}/s) - TX backend may be blocked", .{ rates.tx_send, rates.tx_push });
                }
                if (rates.conn_error > 0 or rates.conn_close > rates.conn_accept) {
                    std.log.warn("[TRACE BOTTLENECK] Conn errors={d}/s, closes={d}/s vs accepts={d}/s - connection churn detected", .{ rates.conn_error, rates.conn_close, rates.conn_accept });
                }
                if (rates.drop > 0) {
                    std.log.warn("[TRACE BOTTLENECK] Packet drops={d}/s - pool exhaustion or dispatch failure", .{rates.drop});
                }
            }

            // 后端输出
            if (active_backend.write_metrics) |f| {
                f(local_metrics, rates);
            } else {
                writePrometheusMetrics(local_metrics, rates) catch {
                    swallowed.note(.observability_best_effort);
                };
                writeJsonMetrics(local_metrics, rates) catch {
                    swallowed.note(.observability_best_effort);
                };
            }
            writeLatencyJson();
        }

        if (!got_any) {
            // P0-CPU-FIX: 1ms → 10ms 空闲睡眠。
            // 之前 1ms sleep 导致 1000 唤醒/s，traceReaderLoop 空转消耗 ~4% CPU。
            // 10ms sleep → 100 唤醒/s → ~0.5% CPU。trace 事件由 IO worker 写入 SHM ring，
            // 10ms 延迟对诊断可接受（trace 非数据面热路径）。
            os_compat.time.sleepMs(10);
        }
    }
}

// ============================================================================
// 遥测系统（v5）—— 架构收敛
// ============================================================================
// 设计原则：
// 1. Stage 按协议层拆分（PipelineStage / TxStage），不再混在一起
// 2. Event 负责离散事件（drop/dispatch/timeout），Stage 负责生命周期
// 3. Timeline 完全内化——Pipeline 不知道 Timeline 的存在
// 4. Histogram 只存 count/sum/buckets，统计指标全部在 Reader 算
// 5. Backend 与输出格式解耦——业务代码不知道输出到哪里
//
// 注意：Stage / STAGE_COUNT / LatencyHistogram / MAX_TRACE_THREADS
// 已在前方 TraceSharedMemory 之前定义（因 SHM 需要包含 per_thread_latencies）

/// Stage → EventType 映射
fn stageBeginEvent(stage: Stage) ?EventType {
    return switch (stage) {
        .handler => .handler_begin,
        .send => .send_attempt,
        // v6 sub-stages: 无独立 counter event，仅记录 latency
        else => null,
    };
}

fn stageEndEvent(stage: Stage) ?EventType {
    return switch (stage) {
        .handler => .handler_end,
        // v6 sub-stages: 无独立 counter event，仅记录 latency
        else => null,
    };
}

fn stageMarkEvent(stage: Stage) ?EventType {
    return switch (stage) {
        .accept => .http_begin,
        .route => .route_match,
        .response => .response_create,
        .complete => .http_end,
        .tx_enqueue => .tx_push,
        .tx_send => .tx_send,
        else => null,
    };
}

// LatencyHistogram 已在前方 TraceSharedMemory 之前定义

// ============================================================================
// Timeline（完全内化，Pipeline 不可见）
// ============================================================================

/// 采样数据——trace 内部管理，Pipeline 不持有
const TimelineSample = struct {
    conn_id: u64 = 0,
    begin: u64 = 0,
    route: u64 = 0,
    handler_begin: u64 = 0,
    handler_end: u64 = 0,
    response: u64 = 0,
    send: u64 = 0,
    complete: u64 = 0,
};

/// Timeline 采样槽——按 conn_id hash 分配，0.1% 采样率
const TIMELINE_SLOTS = 128;
var timeline_slots: [TIMELINE_SLOTS]TimelineSample = [_]TimelineSample{.{}} ** TIMELINE_SLOTS;

/// 0.1% 采样率：conn_id % 1000 == 0
inline fn shouldSampleConn(conn_id: u64) bool {
    return conn_id != 0 and conn_id % 1000 == 0;
}

/// 获取采样槽——如果 conn_id 未被采样返回 null
inline fn getTimeline(conn_id: u64) ?*TimelineSample {
    if (!shouldSampleConn(conn_id)) return null;
    // P2-13-fix: 避免 conn_id % 1000 与 % 128 产生公约数 8 导致仅有 16 个槽位可达。
    // 使用采样序号 (conn_id / 1000) 进行槽位映射，充分利用全部 128 个槽位。
    const sample_seq = conn_id / 1000;
    const slot = @as(usize, @intCast(sample_seq % TIMELINE_SLOTS));
    const tl = &timeline_slots[slot];
    if (tl.conn_id != conn_id) {
        tl.* = .{ .conn_id = conn_id };
    }
    return tl;
}

// per_thread_latencies 已移入 TraceSharedMemory（跨进程共享）

// ============================================================================
// Backend 抽象
// ============================================================================

/// Trace Backend 接口——输出格式与业务逻辑解耦
/// 默认 null = 使用内置文件输出（JSON + Prometheus）
/// 未来可替换为：stdout / Prometheus push / HTTP API / RingBuffer
pub const Backend = struct {
    write_metrics: ?*const fn (TraceMetrics, TraceRates) void = null,
    write_latency: ?*const fn (*const [STAGE_COUNT]LatencyHistogram) void = null,
    write_timeline: ?*const fn (u64, *const TimelineSample) void = null,
};

var active_backend: Backend = .{};

pub fn setBackend(b: Backend) void {
    active_backend = b;
}

// ============================================================================
// Scope / Mark API（业务层唯一接口）
// ============================================================================

/// Telemetry Scope：自动完成 Counter + Latency + Timeline
///
/// 用法：
/// const s = trace.scope(.handler, conn_id);
/// handler(ctx);
/// s.end();
///
/// scope() 自动：
/// 1. 发出 handler_begin（Counter）
/// 2. 记录 start 时间 (Latency)
/// 3. 更新 timeline (如果该 conn_id 被采样)
/// end() 自动：
/// 1. 发出 handler_end（Counter）
/// 2. 记录耗时到 histogram (Latency)
/// 3. 更新 timeline (如果该 conn_id 被采样)
pub const Scope = struct {
    stage: Stage,
    conn_id: u64,
    start_ns: u64,

    pub fn end(self: Scope) void {
        const now_ns = monotonicNowNs();
        // 1. Counter
        if (stageEndEvent(self.stage)) |ev| emit(ev, self.conn_id, 1);
        // 2. Latency — 写入跨进程共享内存
        if (thread_ring_idx) |idx| {
            if (idx < MAX_TRACE_THREADS) {
                if (g_shm) |shm| {
                    shm.per_thread_latencies[idx][@intFromEnum(self.stage)].record(now_ns -% self.start_ns);
                }
            }
        }
        // 3. Timeline (内部管理，Pipeline 不知道)
        if (getTimeline(self.conn_id)) |tl| {
            switch (self.stage) {
                .handler => tl.handler_end = now_ns,
                else => {},
            }
        }
    }
};

/// 开始一个有耗时的阶段 scope
pub inline fn scope(stage: Stage, conn_id: u64) Scope {
    const start_ns = monotonicNowNs();
    if (stageBeginEvent(stage)) |ev| emit(ev, conn_id, 1);
    if (getTimeline(conn_id)) |tl| {
        switch (stage) {
            .handler => tl.handler_begin = start_ns,
            .send => tl.send = start_ns,
            else => {},
        }
    }
    return Scope{ .stage = stage, .conn_id = conn_id, .start_ns = start_ns };
}

/// 标记一个瞬时阶段（无耗时）
/// complete 阶段自动触发 timeline 输出
pub inline fn mark(stage: Stage, conn_id: u64, extra: u32) void {
    if (stageMarkEvent(stage)) |ev| emit(ev, conn_id, extra);
    if (getTimeline(conn_id)) |tl| {
        const now_ns = monotonicNowNs();
        switch (stage) {
            .accept => tl.begin = now_ns,
            .route => tl.route = now_ns,
            .response => tl.response = now_ns,
            .complete => {
                tl.complete = now_ns;
                emitTimelineLog(conn_id, tl);
            },
            else => {},
        }
    }
}

/// 输出采样请求的完整时间线
fn emitTimelineLog(conn_id: u64, tl: *const TimelineSample) void {
    if (active_backend.write_timeline) |f| {
        f(conn_id, tl);
        return;
    }
    if (builtin.mode == .Debug) {
        const total_us = @as(f64, @floatFromInt(tl.complete -% tl.begin)) / 1000.0;
        const route_us = @as(f64, @floatFromInt(tl.route -% tl.begin)) / 1000.0;
        const handler_us = @as(f64, @floatFromInt(tl.handler_end -% tl.handler_begin)) / 1000.0;
        const resp_us = @as(f64, @floatFromInt(tl.response -% tl.handler_end)) / 1000.0;
        const send_us = @as(f64, @floatFromInt(tl.complete -% tl.send)) / 1000.0;
        std.log.info("[TIMELINE] req={} total={d:.1}us | route={d:.1} handler={d:.1} resp={d:.1} send={d:.1}", .{
            conn_id, total_us, route_us, handler_us, resp_us, send_us,
        });
    }
}

// ============================================================================
// Reader 端聚合
// ============================================================================

fn aggregateAllThreadLatencies() [STAGE_COUNT]LatencyHistogram {
    var result: [STAGE_COUNT]LatencyHistogram = [_]LatencyHistogram{.{}} ** STAGE_COUNT;
    const shm = g_shm orelse return result;
    for (0..MAX_TRACE_THREADS) |t| {
        for (0..STAGE_COUNT) |s| {
            const src = &shm.per_thread_latencies[t][s];
            result[s].count += src.count;
            result[s].sum_ns +%= src.sum_ns;
            for (0..LATENCY_BUCKETS) |b| {
                result[s].buckets[b] += src.buckets[b];
            }
        }
    }
    return result;
}

/// aggregateAllThreadLatencies 的公开包装（P1-4）
/// 供 mgmt_writer Prometheus 导出使用
pub fn aggregateAllThreadLatenciesPublic() [STAGE_COUNT]LatencyHistogram {
    return aggregateAllThreadLatencies();
}

/// stage_names 的公开访问器（P1-4）
pub fn stageNamesPublic() *const [STAGE_COUNT][]const u8 {
    return &stage_names;
}

/// Comptime 生成的 stage 名称数组
const stage_names = blk: {
    var names: [STAGE_COUNT][]const u8 = undefined;
    for (@typeInfo(Stage).@"enum".fields, 0..) |field, i| {
        names[i] = field.name;
    }
    break :blk names;
};

/// 输出延迟统计为 JSON（默认 backend）
pub fn writeLatencyJson() void {
    const aggregated = aggregateAllThreadLatencies();
    if (active_backend.write_latency) |f| {
        f(&aggregated);
        return;
    }
    const fd = os_compat.fs.openFileAbsolute(os_paths.tmp_latency_json, .{ .write = true, .create = true, .truncate = true, .nofollow = true, .nonblock = true }) catch return;
    defer os_compat.fs.close(fd);

    os_compat.fs.writeAll(fd, "{\n  \"latency_us\": {\n") catch {
        swallowed.note(.observability_best_effort);
    };

    for (aggregated, 0..) |h, i| {
        const is_last = (i == STAGE_COUNT - 1);
        var buf: [512]u8 = undefined;
        const line = std.fmt.bufPrint(&buf, "    \"{s}\": {{\"count\": {d}, \"avg\": {d:.1}, \"p50\": {d:.1}, \"p90\": {d:.1}, \"p99\": {d:.1}, \"p999\": {d:.1}, \"max\": {d:.1}}}{s}\n", .{
            stage_names[i],
            h.count,
            @as(f64, @floatFromInt(h.avgNs())) / 1000.0,
            @as(f64, @floatFromInt(h.percentile(0.50))) / 1000.0,
            @as(f64, @floatFromInt(h.percentile(0.90))) / 1000.0,
            @as(f64, @floatFromInt(h.percentile(0.99))) / 1000.0,
            @as(f64, @floatFromInt(h.percentile(0.999))) / 1000.0,
            @as(f64, @floatFromInt(h.maxBucketNs())) / 1000.0,
            if (is_last) "" else ",",
        }) catch continue;
        os_compat.fs.writeAll(fd, line) catch {
            swallowed.note(.observability_best_effort);
        };
    }

    os_compat.fs.writeAll(fd, "  }\n}\n") catch {
        swallowed.note(.observability_best_effort);
    };

    // v6: 输出所有有数据的阶段延迟统计
    if (aggregated[@intFromEnum(Stage.handler)].count > 0 or aggregated[@intFromEnum(Stage.send)].count > 0) {
        const h = aggregated[@intFromEnum(Stage.handler)];
        const s = aggregated[@intFromEnum(Stage.send)];
        std.log.info("[TRACE LATENCY] handler: n={d} avg={d:.1}us p99={d:.1}us | send: n={d} avg={d:.1}us p99={d:.1}us", .{
            h.count, @as(f64, @floatFromInt(h.avgNs())) / 1000.0, @as(f64, @floatFromInt(h.percentile(0.99))) / 1000.0,
            s.count, @as(f64, @floatFromInt(s.avgNs())) / 1000.0, @as(f64, @floatFromInt(s.percentile(0.99))) / 1000.0,
        });
    }
    // v6: 输出 Send 子阶段和 IPC 阶段延迟（如果有数据）
    {
        const sp = aggregated[@intFromEnum(Stage.send_prepare)];
        const eq = aggregated[@intFromEnum(Stage.enqueue_tx)];
        const rf = aggregated[@intFromEnum(Stage.runtime_flush)];
        const ic = aggregated[@intFromEnum(Stage.ipc_close)];
        if (sp.count > 0 or eq.count > 0 or rf.count > 0 or ic.count > 0) {
            std.log.info("[TRACE SEND-SUB] send_prepare: n={d} avg={d:.1}us p99={d:.1}us | enqueue_tx: n={d} avg={d:.1}us p99={d:.1}us | runtime_flush: n={d} avg={d:.1}us p99={d:.1}us | ipc_close: n={d} avg={d:.1}us p99={d:.1}us", .{
                sp.count, @as(f64, @floatFromInt(sp.avgNs())) / 1000.0, @as(f64, @floatFromInt(sp.percentile(0.99))) / 1000.0,
                eq.count, @as(f64, @floatFromInt(eq.avgNs())) / 1000.0, @as(f64, @floatFromInt(eq.percentile(0.99))) / 1000.0,
                rf.count, @as(f64, @floatFromInt(rf.avgNs())) / 1000.0, @as(f64, @floatFromInt(rf.percentile(0.99))) / 1000.0,
                ic.count, @as(f64, @floatFromInt(ic.avgNs())) / 1000.0, @as(f64, @floatFromInt(ic.percentile(0.99))) / 1000.0,
            });
        }
    }
}
