//! AF_XDP 后端主入口模块
//! 实现 trait.BackendOps 接口，提供初始化、发送、接收、轮询等核心功能
//! 支持模拟模式和真实 AF_XDP 模式，管理队列、NUMA、端口注册等子系统
const trait = @import("../trait.zig");
const std = @import("std");
const config_access = @import("../../config_access.zig");
const util = @import("../../common/util.zig");
const zlink = @import("zlink");
const config_mod = @import("../../config.zig");
const ring_mod = @import("../../common/ring.zig");
const event_flags = @import("../../core/event_flags.zig");
const stats_mod = @import("../../observability/stats.zig");

const zero_wakeup_buf = [_]u8{0};

const bpf = @import("bpf.zig");
const checksum = @import("checksum.zig");
const cfg_helpers = @import("config_helpers.zig");
const counters = @import("counters.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const lifecycle = @import("lifecycle.zig");
const numa_manager_mod = @import("numa_manager.zig");
const port_registry = @import("port_registry.zig");
const main_port = @import("main_port.zig");
const queue_manager_mod = @import("queue_manager.zig");
const real_helpers = @import("real_mode_helpers.zig");
const real_mode_init = @import("real_mode_init.zig");
const ring_init = @import("ring_init.zig");
const free_ring_manager = @import("free_ring_manager.zig");
const rx_path = @import("rx_path.zig");
// 热路径 warn 统一限流（lazy init 持续失败时会逐 poll 刷屏）。
const rate_log = @import("../../common/rate_limit_log.zig");
const ring = @import("ring.zig");
const sim = @import("sim.zig");

/// 当某个队列首次注册 XSK map 时调用的回调。
/// 允许运行时将该 shard 上的所有监听器标记为 xskmap_ready。
pub var on_xsk_map_ready_callback: ?*const fn (queue_id: u32) void = null;
const types_mod = @import("types.zig");
const CTRL_TX_SLOTS = types_mod.CTRL_TX_SLOTS;
const CTRL_TX_SLOT_SIZE = types_mod.CTRL_TX_SLOT_SIZE;
const tx_path = @import("tx_path.zig");
const debug = @import("debug.zig");
const telemetry_mod = @import("telemetry.zig");
const umem = @import("umem.zig");

// 配置层预检与运行期切分公式必须使用同一组常量，避免两边漂移后误判。
comptime {
    std.debug.assert(config_mod.AF_XDP_UMEM_CHUNK_SIZE == umem.UMEM_CHUNK_SIZE);
    std.debug.assert(config_mod.AF_XDP_TX_BATCH_SIZE == umem.TX_BATCH_SIZE);
}
const xsk_poll_driver = @import("xsk_poll_driver.zig");
const debug_accessors = @import("debug_accessors.zig");
const main_poll = @import("main_poll.zig");

extern "c" fn if_nametoindex(ifname: [*:0]const u8) c_uint;

pub var init_ok = false;

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全），
/// 替换原裸 syscall（KVM 下 µs 级）与 undefined 脏值隐患。
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;
const swallowed = @import("../../common/swallowed.zig");

pub var loopback = ring_mod.ByteRing(512 * 1024){};

pub threadlocal var wakeup_count: usize = 0;

var g_cached_pid: std.atomic.Value(i32) = std.atomic.Value(i32).init(0);

pub const MAX_QUEUES = types_mod.MAX_QUEUES;
pub const QueueTelemetry = types_mod.QueueTelemetry;
pub const TxCopyTelemetry = types_mod.TxCopyTelemetry;
pub const MirrorDesc = types_mod.MirrorDesc;
pub const MirrorRing = types_mod.MirrorRing;
pub const FreeRing = types_mod.FreeRing;
pub const RealCtx = types_mod.RealCtx;

/// RealCtx 表的全零后备存储。
/// `std.mem.zeroes(RealCtx)` 逐字段赋值后仍会留下 undef 填充字节（对齐字段），
/// LLVM 因此把 39MB 的数组放进 .data（Debug 下填 0xaa，文件与常驻内存都变大）。
/// 改用全零字节数组再转成切片：语义等价（当前初值本就是全零），且落 .bss 按需分页。
var real_contexts_bytes: [MAX_QUEUES * @sizeOf(RealCtx)]u8 align(@alignOf(RealCtx)) = std.mem.zeroes([MAX_QUEUES * @sizeOf(RealCtx)]u8);
pub var real_contexts: []RealCtx = @as([*]RealCtx, @ptrCast(&real_contexts_bytes))[0..MAX_QUEUES];

/// AF_XDP 运行时全局状态：收敛原 5 个分散的模块级全局（队列/NUMA/端口注册表/
/// XSK 健康采样），降低顶层可变状态数量；跨文件 API 通过既有访问函数读取。
const RuntimeState = struct {
    queue_manager: ?queue_manager_mod.QueueManager = null,
    numa_manager: ?numa_manager_mod.NumaManager = null,
    port_registry: ?port_registry.PortRegistry = null,
    xsk_health_last_rx: [MAX_QUEUES]u64 = [_]u64{0} ** MAX_QUEUES,
    xsk_health_zero_streak: [MAX_QUEUES]u32 = [_]u32{0} ** MAX_QUEUES,
};
var g_state = RuntimeState{};

pub fn initNumaManager(allocator: std.mem.Allocator) !void {
    g_state.numa_manager = try numa_manager_mod.NumaManager.init(allocator);
}

pub fn deinitNumaManager() void {
    if (g_state.numa_manager) |*nm| {
        nm.deinit();
        g_state.numa_manager = null;
    }
}

pub fn getNumaManager() ?*numa_manager_mod.NumaManager {
    if (g_state.numa_manager) |*nm| {
        return nm;
    }
    return null;
}

/// B5 NUMA 观测：返回 boot 期填充的拓扑记录（NIC node/probe 降级/绑定节点/UMEM 页位置）。
pub const NumaTopology = umem.NumaTopology;
pub fn numaTopology() umem.NumaTopology {
    return umem.g_numa_topology;
}

pub fn initQueueManager(allocator: std.mem.Allocator, queue_count: u32, base_queue: u32) !void {
    g_state.queue_manager = try queue_manager_mod.QueueManager.init(allocator, queue_count, base_queue);
}

pub fn deinitQueueManager() void {
    if (g_state.queue_manager) |*qm| {
        qm.deinit();
        g_state.queue_manager = null;
    }
}

pub fn getQueueManager() ?*queue_manager_mod.QueueManager {
    if (g_state.queue_manager) |*qm| {
        return qm;
    }
    return null;
}

// 端口注册 / BPF map 交互辅助已迁移至 main_port.zig；保持原有 pub 名称不变。
pub const updateXdpConfig = main_port.updateXdpConfig;

pub fn bindWorkerToQueue(
    worker_id: usize,
    owner_id: u64,
    queue_id: u32,
    numa_node: u32,
    cpu_id: u32,
) !void {
    try lifecycle.bindWorkerToQueue(real_contexts[0..], &current_ctx, worker_id, owner_id, queue_id, numa_node, cpu_id);
    // P0-FIX: 在 bindWorkerToQueue 时立即触发 XSK 初始化，而非等待首次 waitOn。
    // 延迟初始化 (lazy init) 在以下场景会失败：
    // 1. 前一次运行 bind 失败，ctx.bind_failures >= 3 触发 bind_short_circuit
    // 2. bind_short_circuit 有 30s 冷却期，导致新进程前 30s 无法接收任何包
    // 3. 即使冷却期到期，ensureLazyInit 仍可能因 bind_failures 退避而失败
    // 主动调用 ensureLazyInit 可以立即重试 bind，避免 30s 窗口。
    // 注意：ensureLazyInit 内部有 bind_failures 退避逻辑，频繁调用不会导致
    // 大量 syscall。失败时仅返回 BackendUnavailable，不会 crash。
    ensureLazyInit() catch |err| {
        std.log.warn("bindWorkerToQueue: ensureLazyInit failed for queue={} err={any} (will retry in waitOn)", .{ queue_id, err });
    };
}

pub fn unbindWorkerFromQueue(queue_id: u32) void {
    lifecycle.unbindWorkerFromQueue(real_contexts[0..], &current_ctx, queue_id);
}

pub threadlocal var current_ctx: ?*RealCtx = null;

threadlocal var tl_pinned: bool = false;

pub fn setCurrentQueue(queue_id: u32) void {
    lifecycle.setCurrentQueue(real_contexts[0..], &current_ctx, queue_id);
}

pub fn setCurrentBackendQueue(queue_id: u32, owner_id: u64) void {
    lifecycle.setCurrentBackendQueue(real_contexts[0..], &current_ctx, queue_id, owner_id);
}

pub fn getUmemFd(queue_id: u32) ?i32 {
    return lifecycle.getUmemFd(real_contexts[0..], queue_id);
}

pub fn getXskFd(queue_id: u32) ?i32 {
    return lifecycle.getXskFd(real_contexts[0..], queue_id);
}

pub fn getMirrorRing(queue_id: u32) ?*MirrorRing {
    return lifecycle.getMirrorRing(real_contexts[0..], queue_id);
}

pub fn getUmemMapPtr(queue_id: u32) ?[*]u8 {
    return lifecycle.getUmemMapPtr(real_contexts[0..], queue_id);
}

/// 返回指定队列 UMEM 中借出池的起始 chunk 序号（未被 RX/TX 占用）。
pub fn getLendChunkBase(queue_id: u32) u32 {
    if (queue_id >= MAX_QUEUES) return 0;
    return real_contexts[queue_id].lend_chunk_base;
}

pub fn getLendChunkCount(queue_id: u32) u32 {
    if (queue_id >= MAX_QUEUES) return 0;
    return real_contexts[queue_id].lend_chunk_count;
}

pub fn getLendArbiter(queue_id: u32) ?*@import("../../io/lend_arbiter.zig").LendArbiter {
    if (queue_id >= MAX_QUEUES) return null;
    if (real_contexts[queue_id].lend_arbiter) |*arb| return arb;
    return null;
}

/// 队列 UMEM 字节数（分配完成后有效）。
pub fn getUmemSize(queue_id: u32) ?usize {
    if (queue_id >= MAX_QUEUES) return null;
    const ctx = &real_contexts[queue_id];
    if (ctx.umem_map_size == 0) return null;
    return ctx.umem_map_size;
}

/// 借出 chunk 起始段（含 4KB chunk 基址），供 daemon 在构建帧时使用。
pub fn getLendUmemSlice(queue_id: u32) ?[]u8 {
    if (queue_id >= MAX_QUEUES) return null;
    const ctx = &real_contexts[queue_id];
    const ptr = ctx.umem_map_ptr orelse return null;
    if (ctx.umem_map_size == 0) return null;
    return ptr[0..ctx.umem_map_size];
}

/// 等待指定队列的 UMEM 完成惰性分配（IO worker 线程异步执行 setupXskRings）。
pub fn waitForQueueUmemReady(queue_id: u32, timeout_ms: u32) bool {
    if (queue_id >= MAX_QUEUES) return false;
    const deadline = monotonicNowNs() + @as(u64, timeout_ms) * std.time.ns_per_ms;
    while (true) {
        const ctx = &real_contexts[queue_id];
        if (ctx.umem_mem != null and ctx.umem_map_ptr != null and ctx.packet_bufs != null) return true;
        if (monotonicNowNs() >= deadline) return false;
        var req = std.os.linux.timespec{ .sec = 0, .nsec = 100_000 };
        _ = std.os.linux.nanosleep(&req, null);
    }
}

/// 队列的 packet_bufs（含借出 chunk 条目），供 owner worker 构造借出 TX packet。
pub fn getPacketBufs(queue_id: u32) ?[]zlink.buffer.PacketBuf {
    if (queue_id >= MAX_QUEUES) return null;
    return real_contexts[queue_id].packet_bufs;
}

/// 在 owner worker 上为借出 chunk 安装归还回调（完成时把 chunk 还给 App 的 SHM lend 栈）。
pub fn installLentReturnCallback(queue_id: u32, chunk_idx: u32, cb: *const fn (*zlink.buffer.PacketBuf) void, ctx: ?*anyopaque) bool {
    if (queue_id >= MAX_QUEUES) return false;
    const bufs = real_contexts[queue_id].packet_bufs orelse return false;
    const base = real_contexts[queue_id].lend_chunk_base;
    const count = real_contexts[queue_id].lend_chunk_count;
    if (chunk_idx < base or chunk_idx >= base + count) return false;
    if (chunk_idx >= bufs.len) return false;
    const pb = &bufs[chunk_idx];
    pb.free_cb = cb;
    pb.free_ctx = ctx;
    return true;
}

inline fn recordTxCopy(len: usize) void {
    counters.recordTxCopy(len);
    counters.recordTxCopyBucket(len);
}

/// 数据包释放回调，委托给 free_ring_manager 统一处理
fn initPacketBufs(
    bufs: []zlink.buffer.PacketBuf,
    umem_map_ptr: [*]u8,
    queue: u16,
    disable_checksum: bool,
) void {
    for (bufs, 0..) |*pb, i| {
        const addr = i * umem.UMEM_CHUNK_SIZE;
        pb.* = .{
            .buf_addr = umem_map_ptr + addr,
            .buf_len = @intCast(umem.UMEM_CHUNK_SIZE),
            .data_off = @intCast(umem.getUmemHeadroom()),
            .data_len = 0,
            .owner_core = @intCast(queue),
            .refcnt = 0,
            .ol_flags = (if (disable_checksum or config_access.get().offload_rx_checksum) zlink.buffer.OL_RX_CSUM_OK else 0) |
                (if (config_access.get().offload_rx_gro) zlink.buffer.OL_RX_GRO else 0),
            .next = null,
            .l2_len = 0,
            .l3_len = 0,
            .l4_len = 0,
            .seq = 0,
            .tx_time_ns = 0,
            .free_cb = af_xdp_packet_free_cb,
            .free_ctx = @ptrFromInt(addr),
        };
    }
}

fn af_xdp_packet_free_cb(pkt: *zlink.buffer.PacketBuf) void {
    pipeline_counters.incTxFree();
    if (pkt.completion_cb) |cb| {
        pkt.completion_cb = null;
        cb(pkt);
    }
    // P0-1-fix: 确保 buffer 归还 FreeRing 时 refcnt 确为 0，允许后续 RX 顺利 CAS 0->1。
    // 若来自 TX completion (releaseCompletionRef)，refcnt 已 CAS 清零，此处无操作；
    // 若来自 physical RX reclaim，refcnt 仍为 1，CAS 1->0 释放所有权。仅在 refcnt > 0 时 CAS 清零，
    // 绝不无条件覆盖，杜绝覆盖并发 RX 的 CAS 0->1。
    var old_ref = @atomicLoad(u16, &pkt.refcnt, .acquire);
    while (old_ref > 0) {
        if (@cmpxchgWeak(u16, &pkt.refcnt, old_ref, 0, .acq_rel, .acquire) == null) break;
        old_ref = @atomicLoad(u16, &pkt.refcnt, .acquire);
    }
    free_ring_manager.packetFreeCallback(pkt, real_contexts);
}

/// 借出池 UMEM chunk 的受保护释放回调。借出 chunk
/// 绝不能回收到 RX Fill Ring；FLAG_LENT 提交
/// 路径会在属主 worker 上把它替换为真实的按 App 借出归还回调。
/// 在此触发意味着借出的数据包在其归还
/// 钩子（如 teardown）之前就被回收，因此该 chunk 会被泄漏而不是损坏。
fn lentChunkGuardedFreeCb(_: *zlink.buffer.PacketBuf) void {
    // 拆链阶段可能逐 chunk 触发，限流避免 teardown 刷屏。
    rate_log.warn("lentChunkGuardedFreeCb: lend chunk reclaimed without return hook (leaked by design)", .{});
}

fn wakeupHook() void {
    const us = cfg_helpers.parseWakeupIntervalUs();
    if (us == 0) return;
    if (us < 10) {
        var i: u32 = 0;
        while (i < us * 50) : (i += 1) {
            std.atomic.spinLoopHint();
        }
    } else {
        var req = std.os.linux.timespec{
            .sec = @intCast(us / 1_000_000),
            .nsec = @intCast((us % 1_000_000) * 1000),
        };
        _ = std.os.linux.nanosleep(&req, null);
    }
    wakeup_count += 1;
}

fn allocUmem(fd: i32) ![]align(4096) u8 {
    const umem_bytes = current_ctx.?.umem_bytes;
    std.log.info("DEBUG allocUmem: fd={} umem_bytes={} ctx_queue={}", .{ fd, umem_bytes, current_ctx.?.queue });
    const fill_entries: u32 = config_access.get().af_xdp_fill_entries;
    const comp_entries: u32 = config_access.get().af_xdp_comp_entries;
    var umem_ctx = umem.UmemContext{
        .umem_fd = current_ctx.?.umem_fd,
        .umem_mem = current_ctx.?.umem_mem,
    };
    // 2026-09-09: 1GB (→2MB → plain) 巨页分配链 + NUMA mbind。
    // 巨页分配仅在 af_xdp_hugepages=true 时启用；否则走既有 plain mmap。
    const result = if (config_access.get().af_xdp_hugepages)
        try umem.allocUmemHuge(fd, umem_bytes, &umem_ctx, fill_entries, comp_entries)
    else
        try umem.allocUmem(fd, umem_bytes, &umem_ctx, fill_entries, comp_entries);

    // NUMA 亲和：网卡 NUMA 节点有效时 mbind UMEM 物理页到该节点；否则 first-touch。
    if (probeNicNumaNodeAndBind(result)) |bound_node| {
        std.log.info("allocUmem: UMEM bound to NUMA node={} size={}", .{ bound_node, umem_bytes });
    }

    current_ctx.?.umem_fd = umem_ctx.umem_fd;
    current_ctx.?.umem_mem = umem_ctx.umem_mem;
    return result;
}

/// 探测网卡直连 NUMA 节点并对 UMEM 执行 mbind。返回成功绑定的节点，
/// 无有效节点/绑定失败返回 null（回退 first-touch 策略）。
fn probeNicNumaNodeAndBind(umem_mem: []align(4096) u8) ?i32 {
    const iface = config_access.get().af_xdp_iface orelse {
        umem.g_numa_topology.probe = .no_iface;
        umem.queryUmemPageNodes(umem_mem);
        return null;
    };
    const node = umem.probeNicNumaNode(iface);
    if (node < 0) {
        // probe 降级（nic_node_unknown/sysfs_*）已由 probeNicNumaNode 记录；first-touch 回退。
        umem.queryUmemPageNodes(umem_mem);
        return null;
    }
    if (!umem.bindUmemToNuma(umem_mem, node)) {
        umem.g_numa_topology.probe = .mbind_fail;
        umem.queryUmemPageNodes(umem_mem);
        return null;
    }
    umem.g_numa_topology.probe = .bound;
    umem.g_numa_topology.bound_node = node;
    umem.queryUmemPageNodes(umem_mem);
    return node;
}

// 配置并设置 AF_XDP Socket 的各种环 (Fill, Completion, RX, TX)
// 这是 AF_XDP 的核心初始化步骤，涉及多次 mmap
fn setupXskRings() !void {
    const fd = current_ctx.?.xsk_fd orelse return error.BackendUnavailable;
    if (current_ctx.?.umem_mem != null) {
        // UMEM 已分配。为新 socket fd 重新注册：
        // 注册此 UMEM 的旧 socket 已关闭，因此新
        // socket 必须先注册同一内存区域才能 bind。
        const m = try allocUmem(fd);
        current_ctx.?.umem_mem = m;
        current_ctx.?.umem_map_ptr = m.ptr;
        current_ctx.?.umem_map_size = m.len;
        return;
    }
    if (current_ctx.?.umem_bytes == 0) {
        current_ctx.?.umem_bytes = cfg_helpers.parseUmemBytes();
        current_ctx.?.rx_entries = config_access.get().af_xdp_rx_entries;
        current_ctx.?.tx_entries = config_access.get().af_xdp_tx_entries;
        current_ctx.?.ifindex = lifecycle.resolveIfindex(config_access.get().af_xdp_iface orelse "") catch 0;
    }

    const fill_entries: u32 = config_access.get().af_xdp_fill_entries;
    const comp_entries: u32 = config_access.get().af_xdp_comp_entries;
    const rx_entries = current_ctx.?.rx_entries;
    const tx_entries = current_ctx.?.tx_entries;

    const m = try allocUmem(fd);

    // 阶段 1b：在 XDP_UMEM_REG 之后配置 UMEM 环大小（内核 6.14+）
    try ring_init.configureUmemRingSizes(fd, fill_entries, comp_entries);

    errdefer {
        std.posix.munmap(m);
        if (current_ctx.?.umem_fd) |umem_fd| {
            _ = std.os.linux.close(umem_fd);
            current_ctx.?.umem_fd = null;
        }
        if (current_ctx.?.packet_bufs) |bufs| {
            std.heap.c_allocator.free(bufs);
            current_ctx.?.packet_bufs = null;
        }
    }
    current_ctx.?.umem_mem = m;
    current_ctx.?.umem_map_ptr = m.ptr;
    current_ctx.?.umem_map_size = m.len;

    try ring_init.configureDataRingSizes(fd, rx_entries, tx_entries);

    const num_chunks = current_ctx.?.umem_bytes / umem.UMEM_CHUNK_SIZE;
    // D-4 容量不变式守卫（显式检出破坏不变式的配置，而非静默丢帧）：
    // 属主完全停滞（内核 Fill 环满 → flushFreeRing 早退 → free_ring.consumer 不推进）
    // 时，最坏需把全部 num_chunks 个 UMEM chunk 地址寄存进 ring+pending+overflow。
    // 若 num_chunks 超过该寄存池总容量，回收触底会走 packetFreeCallback 的 1024 次
    // 重试 → terminal_fail 泄漏地址（混沌 N7/R4 实测 deferred_overflow 270k→49M 雪崩链）。
    // types.zig 的 pending/overflow=8192 即按此式对齐：ring(65536)+pending(8192)+
    // overflow(8192)=81920 ≥ 256MB/4KB=65536 chunks。用软告警（非硬错）：更大的 UMEM
    // 若排空正常仍可运行，仅当聚集/停滞才触底，故提示运维而非拒绝启动。
    const free_reservoir: usize = current_ctx.?.free_ring.desc.len + current_ctx.?.free_ring.pending.len + current_ctx.?.free_ring.overflow.len;
    if (num_chunks > free_reservoir) {
        std.log.err("setupXskRings: D-4 reclaim reservoir(ring+pending+overflow={d}) < num_chunks={d} — UMEM 超过 free-ring 寄存容量，队列聚集/属主停滞下 UMEM 地址回收可能触底泄漏；请缩小 af_xdp umem_bytes 或增大 types.zig FreeRing pending/overflow", .{ free_reservoir, num_chunks });
    }
    // Phase 8 / Task 12.1: carve上限由 num_chunks/4 提升至 num_chunks/2
    const lend_chunks: u32 = @intCast(@min(@as(usize, config_access.get().af_xdp_lend_chunks), num_chunks / 2));
    const lend_base_chunk: u32 = @intCast(num_chunks - lend_chunks);
    current_ctx.?.lend_chunk_base = lend_base_chunk;
    current_ctx.?.lend_chunk_count = lend_chunks;
    // TX region 至少匹配 TX ring 容量 (tx_entries)，防止 in-flight TX 超过 TX region
    // 导致 tx_alloc_idx 环形覆盖正在被内核处理的 chunk。
    // 之前 num_chunks/4 = 16384 < tx_entries (32768)，高压下 completion 延迟 12ms
    // 导致 in-flight 堆积到 16229 (99%)，差一点覆盖 → 系统挂起。
    // TX region 必须 ≥ TX ring，因为 in-flight TX (tx_submit - cq_completion)
    // 可以远大于 TX ring 占用 (prod - cons)：内核读 TX ring 后延迟写 completion ring，
    // 期间用户态继续提交，in-flight 持续增长。
    const tx_region_chunks: u32 = blk: {
        const tx_entries_sz = @as(usize, current_ctx.?.tx_entries);
        const original = @min(@as(usize, umem.TX_BATCH_SIZE), (num_chunks - lend_chunks) / 4);
        const desired = @max(tx_entries_sz, original);
        // 不超过 (UMEM - lend pool) 的一半，确保 RX region 有空间
        const cap = (num_chunks - lend_chunks) / 2;
        break :blk @intCast(@min(desired, cap));
    };
    const rx_region_chunks: u32 = @intCast(num_chunks - lend_chunks - tx_region_chunks);
    // 启动期断言：RX region 必须满足 Fill Ring 容量，防止运行时静默降级或无缓冲可用
    if (rx_region_chunks < fill_entries) {
        std.log.err("setupXskRings: RX region ({} chunks) < fill_entries ({}), UMEM too small or lend/tx overcarved", .{ rx_region_chunks, fill_entries });
        return error.UmemTooSmallForFillRing;
    }
    current_ctx.?.tx_region_base_chunk = rx_region_chunks;
    current_ctx.?.tx_region_chunks = tx_region_chunks;
    const bufs = std.heap.c_allocator.alignedAlloc(zlink.buffer.PacketBuf, std.mem.Alignment.fromByteUnits(@alignOf(zlink.buffer.PacketBuf)), num_chunks) catch return error.OutOfMemory;
    current_ctx.?.packet_bufs = bufs;
    initPacketBufs(current_ctx.?.packet_bufs.?, current_ctx.?.umem_map_ptr.?, @intCast(current_ctx.?.queue), config_access.get().af_xdp_disable_checksum);
    // 借出 chunk 从不经 RX 回收。用受保护的
    // 空操作覆盖其默认释放回调（该回调会把缓冲归还到 Fill Ring）；
    // FLAG_LENT 提交路径会在数据包进入 TX ring 之前
    // 在属主 worker 上安装真实的借出归还回调。
    if (current_ctx.?.lend_chunk_count > 0 and current_ctx.?.lend_chunk_base > 0) {
        const lb = current_ctx.?.lend_chunk_base;
        const lc = current_ctx.?.lend_chunk_count;
        for (current_ctx.?.packet_bufs.?[lb .. lb + lc]) |*pb| {
            pb.free_cb = lentChunkGuardedFreeCb;
            pb.free_ctx = null;
        }

        // Phase 8 / Task 12.2: 初始化 LendArbiter 双水位迟滞仲裁器
        const lend_arb_mod = @import("../../io/lend_arbiter.zig");
        const is_arb_active = config_access.get().tx_zero_copy_mode == .auto;
        current_ctx.?.lend_arbiter = lend_arb_mod.LendArbiter.init(
            lend_chunks,
            config_access.get().lend_high_watermark,
            config_access.get().lend_low_watermark,
            is_arb_active,
        );

        std.log.info("setupXskRings: lend pool carved base={} count={} tx_region_base={} tx_region={} arbiter_active={}", .{
            current_ctx.?.lend_chunk_base, current_ctx.?.lend_chunk_count, current_ctx.?.tx_region_base_chunk, current_ctx.?.tx_region_chunks, is_arb_active,
        });
    }

    const offsets = try ring_init.getMmapOffsets(fd);

    var fill_map_result: ?[]align(std.heap.page_size_min) u8 = null;
    errdefer {
        if (fill_map_result) |fm| {
            std.posix.munmap(fm);
            current_ctx.?.fill_map_ptr = null;
            current_ctx.?.fill_map_size = 0;
        }
    }
    fill_map_result = try ring_init.mmapFillRing(fd, offsets, fill_entries);
    current_ctx.?.fill_map_ptr = fill_map_result.?.ptr;
    current_ctx.?.fill_map_size = fill_map_result.?.len;

    var comp_map_result: ?[]align(std.heap.page_size_min) u8 = null;
    errdefer {
        if (comp_map_result) |cm| {
            std.posix.munmap(cm);
            current_ctx.?.comp_map_ptr = null;
            current_ctx.?.comp_map_size = 0;
        }
    }
    comp_map_result = try ring_init.mmapCompletionRing(fd, offsets, comp_entries);
    current_ctx.?.comp_map_ptr = comp_map_result.?.ptr;
    current_ctx.?.comp_map_size = comp_map_result.?.len;

    try ring_init.mmapRxRing(fd, offsets, rx_entries, current_ctx.?);
    try ring_init.mmapTxRing(fd, offsets, tx_entries, current_ctx.?);

    ring_init.initializeRingStructures(current_ctx.?, fill_map_result.?, comp_map_result.?, offsets, fill_entries, comp_entries, rx_entries, tx_entries);

    ring_init.prefillFillRing(current_ctx.?, fill_entries, num_chunks);

    // 初始化控制报文预分配槽（Phase 5 优化）
    for (&current_ctx.?.ctrl_tx_slots) |*slot| {
        slot.data = [_]u8{0} ** CTRL_TX_SLOT_SIZE;
        slot.in_use.store(false, .monotonic);
    }
    current_ctx.?.ctrl_tx_next_idx = 0;

    ring_init.wakeupKernel(fd);
}

fn fdAlive(fd: i32) bool {
    const rc = std.os.linux.fcntl(fd, std.os.linux.F.GETFD, 0);
    return std.os.linux.errno(rc) == .SUCCESS;
}

const build_options = @import("build_options");
// CQ_DESC_BURST / CQ_BATCH_MAX 已迁移至 xsk_poll_driver.zig

// Completion Ring 处理已迁移至 xsk_poll_driver.zig
pub const processCompletionRingForCtx = xsk_poll_driver.processCompletionRingForCtx;

pub fn processCompletionRing() void {
    xsk_poll_driver.processCompletionRing();
}

pub fn processAllCompletionRings() void {
    xsk_poll_driver.processAllCompletionRings();
}

pub threadlocal var lazy_init_done: bool = false;

// 确保延迟初始化完成
// AF_XDP 后端在第一次发送或接收时进行真正的初始化
// 同时负责检测 PID 变化（如 fork 之后）并重新初始化 FD，防止 FD 污染
// P0-稳定性: 不再调用 std.process.exit(1) 杀死整个守护进程。
// 热路径上的瞬时失败（EAGAIN/EBUSY 等）不应导致 daemon 崩溃，
// 已完成 ctx 清理后返回错误，由调用方降级为 BackendUnavailable。
pub fn ensureLazyInit() !void {
    // 正常 RX/TX 轮询每批都会到达此函数。恢复和
    // teardown 会清除 lazy_init_done，因此已验证绑定的上下文可以在稳态热路径上
    // 绕过 real_mode_init 中的 getenv/PID/退避工作。
    if (lazy_init_done) {
        if (current_ctx) |ctx| {
            if (ctx.bind_ok and ctx.xsk_fd != null and ctx.xsk_fd.? != -1) return;
        }
    }
    real_mode_init.ensureLazyInit(
        &current_ctx,
        real_contexts[0..],
        &g_cached_pid,
        &tl_pinned,
        &lazy_init_done,
        setupXskRings,
    ) catch |err| {
        if (err == error.BackendUnavailable) return err;
        lifecycle.closeOneCtx(current_ctx.?);
        current_ctx.?.ifindex = 0;
        current_ctx.?.queue = 0;
        current_ctx.?.umem_bytes = 0;
        lazy_init_done = false;
        std.log.err("AF_XDP lazy init failed, ctx reset: {any}", .{err});
        return err;
    };
}

pub fn ensureMapRegistered() void {
    if (debug.init_stage.load(.acquire) != .real_ready) return;
    if (current_ctx == null) return;
    real_helpers.registerPinnedMapIfNeeded(&current_ctx) catch {
        swallowed.note(.backend_best_effort);
    };
    if (current_ctx) |ctx| {
        if (ctx.map_registered) {
            if (on_xsk_map_ready_callback) |cb| {
                // 回填 listener 的 xskmap_ready 状态必须可重入；
                // 这里无条件触发一次，避免 callback 安装晚于 map 注册时漏标。
                cb(ctx.queue);
            }
        }
    }
}

pub fn registerPort(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.acquireProtocol(port, .listen, .tcp);
}

pub fn registerUdpPort(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.acquireProtocol(port, .listen, .udp);
}

/// XSK map 健康检查：通过 RX 计数器判断 XSK 是否失效，而非 map lookup。
///
/// 重要发现：XSK map (BPF_MAP_TYPE_XSKMAP) 不支持 bpfMapLookupElem（返回 ENOTSUP）。
/// 之前的实现用 lookup 判断条目是否存在，结果每次都误判为"丢失"并重新注册，
/// 产生海量误报警告日志（2700+ 条）并浪费 CPU 在无效的 bpf syscalls 上。
///
/// 正确做法：通过 RX 计数器流量异常判断 XSK 是否真的失效。
/// 仅当 IO worker 长时间无 RX（且之前有流量）时才重新注册 XSK map 条目。
/// bpfMapUpdateElem 对已存在的条目是幂等的，重复写入无副作用。
///
/// 2026-09-09: 从「聚合 RX 停滞」改为「逐队列 RX 停滞」。
/// 软件 RSS（对称流哈希）把不同流均匀分发到全部 queue_count 个队列，
/// 若某个队列的 XSK 失效，其余队列仍持续收包，聚合计数器永远在增长，
/// 旧实现永远不会触发修复 → 该队列的流被 XDP_PASS 静默丢弃（间歇性丢包
/// 3/6 的根因）。现在为每个队列保存独立的 last_rx 与 zero_streak，
/// 只有停滞的队列被重新注册，健康队列不受扰动。
pub fn checkAndRestoreXskMapEntries() void {
    if (debug.init_stage.load(.acquire) != .real_ready) return;

    const queue_count = config_access.get().af_xdp_queue_count;
    const map_pin = config_access.get().af_xdp_xskmap_pin orelse return;
    if (!util.pathExists(map_pin)) return;

    const base_queue = config_access.get().af_xdp_queue;
    var restored: u32 = 0;
    for (0..queue_count) |offset| {
        const q = @as(usize, @intCast(base_queue)) + offset;
        if (q >= MAX_QUEUES) break;
        const ctx = &real_contexts[q];
        const rx_total = ctx.rx_packets.load(.acquire);

        // 该队列 RX 有增长 → 工作正常，重置本队列 streak。
        if (rx_total != g_state.xsk_health_last_rx[q]) {
            g_state.xsk_health_zero_streak[q] = 0;
            g_state.xsk_health_last_rx[q] = rx_total;
            continue;
        }

        // 该队列 RX 无增长 → 增加本队列 streak。
        g_state.xsk_health_zero_streak[q] += 1;

        // 仅在 RX 连续 0 增长超过 60 次（~30 秒，每 500ms 检查一次）时才尝试
        // 重新注册该队列。避免在正常空闲时误触发。重新注册是幂等操作。
        // NOTE 2026-08-26: 不要把阈值调低到 ~2s —— XSK socket 重置会与内核
        // socket teardown 竞争（bind EBUSY -> BackendUnavailable 循环），
        // 比冻结更糟。ixgbe 虚拟化 NAPI 停摆的恢复依赖客户端重试流量触发。
        if (g_state.xsk_health_zero_streak[q] < 60) continue;

        g_state.xsk_health_zero_streak[q] = 0;
        if (!ctx.map_registered) {
            // 从未注册成功：直接以该队列自身的 xsk_fd 注册到 XSKMAP。
            // 不能在 processing worker 上依赖 threadlocal current_ctx
            // 的 ensureLazyInit（它属于 IO worker 线程）。
            const xsk_fd = ctx.xsk_fd orelse continue;
            if (xsk_fd == -1) continue;
            std.log.warn("XSK_HEALTH: queue={} never map_registered, (re)registering XSK fd", .{q});
            bpf.putXskIntoPinnedMap(xsk_fd, @intCast(q), map_pin, &ctx.map_registered) catch |err| {
                std.log.err("XSK_HEALTH: failed to register unregistered queue={} err={any}", .{ q, err });
            };
            continue;
        }
        const xsk_fd = ctx.xsk_fd orelse continue;
        if (xsk_fd == -1) continue;

        std.log.warn("XSK_HEALTH: queue={} RX stagnated for ~30s, re-registering XSK map entry", .{q});
        bpf.putXskIntoPinnedMap(xsk_fd, @intCast(q), map_pin, &ctx.map_registered) catch |err| {
            std.log.err("XSK_HEALTH: failed to re-register queue={} err={any}", .{ q, err });
        };
        restored += 1;
    }

    if (restored > 0) {
        std.log.warn("XSK_HEALTH: re-registered {} XSK map entries", .{restored});
    }
}

pub fn registerExplicitPort(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.acquire(port, .explicit);
}

/// 无条件将端口写入 redirect BPF map，无视引用计数。
/// 用于启动/重启后的强制重新注册，确保 xdp_ports 条目存在。
pub fn ensurePortRedirectRegistered(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.ensureRedirectRegistered(port);
}

pub fn unregisterPort(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.releaseProtocol(port, .listen, .tcp);
}

pub fn unregisterUdpPort(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.releaseProtocol(port, .listen, .udp);
}

pub fn unregisterExplicitPort(port: u16) !void {
    const registry = &(g_state.port_registry orelse return error.BackendUnavailable);
    try registry.release(port, .explicit);
}

pub fn unregisterAllPorts() void {
    if (g_state.port_registry) |*registry| {
        registry.releaseAll() catch |err| {
            std.log.warn("unregisterAllPorts: releaseAll failed err={any}", .{err});
        };
    }
}

pub fn init() !void {
    std.log.info("af_xdp.init: starting...", .{});
    std.log.info("af_xdp.init: config use_need_wakeup={} bind_flags={} umem_bytes={} iface={s} tx_kick_threshold={d}", .{
        config_access.get().af_xdp_use_need_wakeup,
        config_access.get().af_xdp_bind_flags,
        config_access.get().af_xdp_umem_bytes,
        config_access.get().af_xdp_iface orelse "<none>",
        config_access.get().af_xdp_tx_kick_threshold,
    });

    // P2 阶段 A：offload_rx_gro 为真时 RX buffer 会标记 OL_RX_GRO（大段单段交付）。
    // 网卡 RSC/GRO 硬件能力须事先经 `ethtool -K <iface> rx-gro-hw on rx-checksum on` 开启，
    // 能力探测/兼容性诊断并入 scripts/diag/zlstack_doctor.sh；此处仅记录运行期提示，非致命。
    // 若驱动不支持硬件 RSC/GRO，回退阶段 B（zlink ingestBatch 栈内软聚合，同经 rx_gro 门控）。
    if (config_access.get().offload_rx_gro) {
        std.log.info("af_xdp.init: offload_rx_gro=on, RX bufs tagged OL_RX_GRO; ensure NIC rx-gro-hw via 'ethtool -K <iface> rx-gro-hw on rx-checksum on' (see zlstack_doctor.sh)", .{});
    }

    // 支持 user-direct 模式：检查 ZLSTACK_DAEMON 或 ZLSTACK_DIRECT_MODE
    // ZLSTACK_DAEMON=1 表示 daemon 进程（传统模式）
    // ZLSTACK_DIRECT_MODE=1 表示 user-direct 进程（新模式，不依赖 IPC）
    const is_daemon = if (std.c.getenv("ZLSTACK_DAEMON")) |val|
        std.mem.eql(u8, std.mem.span(val), "1")
    else
        false;

    const is_direct_mode = if (std.c.getenv("ZLSTACK_DIRECT_MODE")) |val|
        std.mem.eql(u8, std.mem.span(val), "1") or std.ascii.eqlIgnoreCase(std.mem.span(val), "true")
    else
        false;

    const sim_mode = config_access.get().af_xdp_sim or (if (std.c.getenv("ZLSTACK_AF_XDP_SIM")) |val| blk: {
        const text = std.mem.span(val);
        break :blk std.ascii.eqlIgnoreCase(text, "1") or
            std.ascii.eqlIgnoreCase(text, "true") or
            std.ascii.eqlIgnoreCase(text, "yes");
    } else false);
    if (!is_daemon and !is_direct_mode and !sim_mode) {
        std.log.info("af_xdp.init: client mode (IPC), bypassing AF_XDP hw/map init", .{});
        init_ok = true;
        debug.init_stage.store(.unavailable, .release);
        return;
    }

    if (is_direct_mode) {
        std.log.info("af_xdp.init: user-direct mode, initializing AF_XDP hw/map", .{});
    } else if (is_daemon) {
        std.log.info("af_xdp.init: daemon mode, initializing AF_XDP hw/map", .{});
    }

    if (g_state.port_registry == null) {
        g_state.port_registry = main_port.makePortRegistry();
    }
    if (g_state.port_registry) |*registry| {
        try registry.beginOwner(main_port.nextOwner());
        registry.cleanupStaleOwners() catch |err| {
            std.log.warn("af_xdp.init: cleanupStaleOwners skipped err={any}", .{err});
        };
    }

    // 初始化队列管理器
    const queue_count = config_access.get().af_xdp_queue_count;
    try initQueueManager(std.heap.c_allocator, queue_count, config_access.get().af_xdp_queue);
    std.log.info("af_xdp.init: initialized queue manager with {} queues (base={})", .{ queue_count, config_access.get().af_xdp_queue });

    // 设置所有 RealCtx 的 TX kick 阈值
    const kick_threshold = config_access.get().af_xdp_tx_kick_threshold;
    for (real_contexts[0..]) |*ctx| {
        ctx.tx_kick_threshold = kick_threshold;
    }

    // 初始化 NUMA 管理器
    try initNumaManager(std.heap.c_allocator);
    std.log.info("af_xdp.init: initialized NUMA manager", .{});

    // 检查并初始化虚拟 TAP 抓包镜像通道 (支持 tcpdump -i <dev>)
    if (std.c.getenv("ZLSTACK_TAP_MIRROR")) |val| {
        const mirror_dev = std.mem.span(val);
        if (mirror_dev.len > 0) {
            const tap_mirror = @import("../../observability/tap_mirror.zig");
            tap_mirror.global_tap_mirror.enable(mirror_dev, 1, 0) catch |err| {
                std.log.warn("af_xdp.init: tap_mirror.enable({s}) failed: {any}", .{ mirror_dev, err });
            };
            std.log.info("af_xdp.init: tap mirror enabled on {s}", .{mirror_dev});
        }
    }

    setCurrentQueue(cfg_helpers.parseQueueId() orelse 0);
    debug.init_stage.store(.env_checked, .release);
    wakeup_count = 0;
    lazy_init_done = false;
    const init_flush = free_ring_manager.flushAllPending(real_contexts);
    if (init_flush.hasRemaining() or init_flush.owner_mismatches != 0) {
        std.log.err("af_xdp.init: FreeRing residual before context reset: {any}", .{init_flush});
    }
    lifecycle.closeRealCtx(real_contexts[0..]);
    if (!config_access.get().enable_af_xdp) {
        std.log.info("af_xdp.init: disabled by config", .{});
        init_ok = false;
        debug.init_stage.store(.unavailable, .release);
        return error.BackendUnavailable;
    }

    if (!sim_mode) {
        std.log.info("af_xdp.init: probing real mode...", .{});
        init_ok = false;
        try real_mode_init.probeRealMode(&current_ctx, real_contexts[0..], &loopback);
        init_ok = true;
        return;
    }

    loopback = .{};
    init_ok = true;

    const sim_bytes = 16 * 1024 * 1024;
    const sim_mem = std.heap.c_allocator.allocWithOptions(u8, sim_bytes, @enumFromInt(std.math.log2(@as(usize, 4096))), null) catch return error.OutOfMemory;
    current_ctx.?.umem_mem = sim_mem;
    current_ctx.?.umem_map_ptr = sim_mem.ptr;
    current_ctx.?.umem_map_size = sim_bytes;
    current_ctx.?.umem_bytes = sim_bytes;

    const num_chunks = sim_bytes / umem.UMEM_CHUNK_SIZE;
    const sim_bufs = std.heap.c_allocator.alloc(zlink.buffer.PacketBuf, num_chunks) catch return error.OutOfMemory;
    current_ctx.?.packet_bufs = sim_bufs;
    initPacketBufs(current_ctx.?.packet_bufs.?, current_ctx.?.umem_map_ptr.?, @intCast(current_ctx.?.queue), config_access.get().af_xdp_disable_checksum);

    debug.init_stage.store(.sim_ready, .release);
    std.log.info("af_xdp.init: success (sim mode)", .{});
}

pub fn deinit() void {
    unregisterAllPorts();
    if (g_state.port_registry) |*registry| {
        registry.deinit();
        g_state.port_registry = null;
    }
    init_ok = false;
    lazy_init_done = false;
    sim.resetSimState();
    const deinit_flush = free_ring_manager.flushAllPending(real_contexts);
    if (deinit_flush.hasRemaining() or deinit_flush.owner_mismatches != 0) {
        std.log.err("af_xdp.deinit: FreeRing residual before context close: {any}", .{deinit_flush});
    }
    lifecycle.closeRealCtx(real_contexts[0..]);
    deinitQueueManager();
    deinitNumaManager();
    debug.init_stage.store(.idle, .release);
}

pub fn send(buf: []const u8) !usize {
    return tx_path.send(buf, &current_ctx, ensureLazyInit, processCompletionRing, &loopback);
}

pub fn recv(out: []u8) !usize {
    return rx_path.recv(out, &current_ctx, ensureLazyInit, &loopback);
}

pub fn recvBatch(out: [][]u8, out_lens: []usize) !usize {
    // 客户端模式：init_stage == unavailable，绕过 AF_XDP 操作
    if (debug.init_stage.load(.acquire) == .unavailable) return 0;
    return rx_path.recvBatch(out, out_lens, &current_ctx, ensureLazyInit, &loopback);
}

// 批量接收数据包的核心实现
// 从 RX 环读取描述符，并将其映射到 PacketBuf
inline fn doRecvBatchPkt(out: []*anyopaque) !usize {
    // 客户端模式：init_stage == unavailable，绕过 AF_XDP 操作
    if (debug.init_stage.load(.acquire) == .unavailable) return 0;
    // P1-修复: RX路径也需要调用ensureLazyInit初始化UMEM/Ring
    // 只在第一次调用时初始化，后续直接使用
    if (!lazy_init_done or current_ctx == null) {
        ensureLazyInit() catch |err| {
            // 初始化失败期间本函数每轮 poll 都会进入，必须限流。
            rate_log.warn("doRecvBatchPkt: ensureLazyInit failed: {any}", .{err});
            return 0;
        };
    }
    const ctx = current_ctx orelse return 0;
    // 数据包释放会直接发布到队列属主的 FreeRing。
    // P0-CPU-OPT 2026-08-01: 只冲刷属主队列，避免对其他队列热缓存行的
    // 跨核原子读（空闲时每迭代 ~24µs 空转，详见 free_ring_manager 注释）。
    // §12.79: FreeRing 共享行（producer/published/consumer/head/tail 同行，
    // 跨核写）的 countPending 读取占 recvBatchPkt ~18% local；用已有
    // poll_fd_calls 奇偶按轮降频（poll 每轮 +1；测试未 poll 时恒 0 照常
    // 冲刷；避免 TLS RMW 自耗 ~7% local）。每 2 轮冲刷一次，
    // pending/overflow 各 8192 容量兜底。
    if ((ctx.poll_fd_calls & 1) == 0) {
        const poll_flush = free_ring_manager.flushPendingForCtx(ctx);
        if (poll_flush.owner_mismatches != 0) {
            std.log.err("af_xdp.poll: FreeRing owner mismatches: {any}", .{poll_flush});
        }
    }
    return rx_path.doRecvBatchPkt(out, &current_ctx, flushFreeRingLocal, &loopback);
}

/// 适配回调：flushFreeRing 刷新当前队列的本地缓存
fn flushFreeRingLocal(queue_id: u32) void {
    free_ring_manager.flushLocalFreeBatch(queue_id, real_contexts);
}

pub inline fn flushFreeRing(ctx: *RealCtx) void {
    rx_path.flushFreeRing(ctx);
}

pub fn sendBatch(bufs: [][]const u8) !usize {
    // 客户端模式：init_stage == unavailable，绕过 AF_XDP 操作
    if (debug.init_stage.load(.acquire) == .unavailable) return 0;
    return tx_path.sendBatch(bufs, &current_ctx, ensureLazyInit, processCompletionRing, &loopback);
}

// 批量发送数据包的核心实现
// 优先使用零拷贝 (Zero-copy)，如果 buffer 已经在 UMEM 中则直接发送，否则拷贝到 UMEM
fn doSendBatchPkt(pkts: []*anyopaque) !usize {
    // 客户端模式：init_stage == unavailable，绕过 AF_XDP 操作
    if (debug.init_stage.load(.acquire) == .unavailable) return 0;
    return tx_path.doSendBatchPkt(pkts, &current_ctx, ensureLazyInit, processCompletionRing, &loopback);
}

// poll 主循环、阻塞 poll 辅助、XDP socket 统计诊断与空闲唤醒安全网
// 已迁移至 main_poll.zig；此处保持原有 pub 名称与调用路径不变。
pub const poll = main_poll.poll;
pub const xdp_statistics = main_poll.xdp_statistics;
pub const getGlobalRxDrops = main_poll.getGlobalRxDrops;
pub const setBlockingExtraFd = main_poll.setBlockingExtraFd;
pub const setBlockingPollTimeoutNs = main_poll.setBlockingPollTimeoutNs;
pub const setBlockingTxEfd = main_poll.setBlockingTxEfd;
pub const consumeBlockingTxEfdFired = main_poll.consumeBlockingTxEfdFired;

pub fn stats() trait.BackendStats {
    return .{
        .init_ok = init_ok,
        .rx_pkts = blk: {
            var total: u64 = 0;
            for (real_contexts) |*ctx| {
                total += ctx.rx_packets.load(.monotonic);
            }
            break :blk total;
        },
        .tx_pkts = blk: {
            var total: u64 = 0;
            for (real_contexts) |*ctx| {
                total += ctx.tx_packets.load(.monotonic);
            }
            break :blk total;
        },
        .rx_bytes = blk: {
            var total: u64 = 0;
            for (real_contexts) |*ctx| {
                total += ctx.rx_bytes.load(.monotonic);
            }
            break :blk total;
        },
        .tx_bytes = blk: {
            var total: u64 = 0;
            for (real_contexts) |*ctx| {
                total += ctx.tx_bytes.load(.monotonic);
            }
            break :blk total;
        },
    };
}

pub const debugStageName = debug_accessors.debugStageName;
pub const debugWakeupCount = debug_accessors.debugWakeupCount;
pub const debugRxSeenPackets = debug_accessors.debugRxSeenPackets;
pub const debugHasOpenXsk = debug_accessors.debugHasOpenXsk;
pub const debugQueue = debug_accessors.debugQueue;
pub const debugUmemBytes = debug_accessors.debugUmemBytes;
pub const debugUmemAllocated = debug_accessors.debugUmemAllocated;
pub const debugRxRingReady = debug_accessors.debugRxRingReady;
pub const debugTxRingReady = debug_accessors.debugTxRingReady;
pub const debugRxEntries = debug_accessors.debugRxEntries;
pub const debugTxEntries = debug_accessors.debugTxEntries;
pub const debugPollFdCalls = debug_accessors.debugPollFdCalls;
pub const debugPollFdLastErrno = debug_accessors.debugPollFdLastErrno;
pub const debugNeedWakeup = debug_accessors.debugNeedWakeup;
pub const debugTxCopyTelemetry = debug_accessors.debugTxCopyTelemetry;
pub const debugQueueTelemetry = debug_accessors.debugQueueTelemetry;
pub const debugPollCalls = debug_accessors.debugPollCalls;
pub const debugPollWakeCount = debug_accessors.debugPollWakeCount;
pub const debugEmptyWakeupCount = debug_accessors.debugEmptyWakeupCount;
pub const debugDropCount = debug_accessors.debugDropCount;
pub const BackendDebugSnapshot = debug_accessors.BackendDebugSnapshot;
pub const debugBackendSnapshot = debug_accessors.debugBackendSnapshot;
pub const AfXdpQueueSnapshot = debug_accessors.AfXdpQueueSnapshot;
pub const queueSnapshot = debug_accessors.queueSnapshot;
pub const debugFillLevel = debug_accessors.debugFillLevel;
pub const debugCompLevel = debug_accessors.debugCompLevel;
pub const debugRxDropped = debug_accessors.debugRxDropped;
pub const debugTxInvalid = debug_accessors.debugTxInvalid;
pub const debugIfindex = debug_accessors.debugIfindex;
pub const debugBindAttempted = debug_accessors.debugBindAttempted;
pub const debugBindOk = debug_accessors.debugBindOk;
pub const debugMapRegistered = debug_accessors.debugMapRegistered;
pub const debugBindLastErrno = debug_accessors.debugBindLastErrno;
pub const debugBindLastFlags = debug_accessors.debugBindLastFlags;
pub const debugBindCalls = debug_accessors.debugBindCalls;
pub const isDataPlaneReady = debug_accessors.isDataPlaneReady;
pub const waitForDataPlaneReady = debug_accessors.waitForDataPlaneReady;
pub const isProtectedFd = debug_accessors.isProtectedFd;
pub const debugXskFd = debug_accessors.debugXskFd;

pub fn ensureLazyInitForEpoll() void {
    if (debug.init_stage.load(.acquire) == .real_ready) {
        ensureLazyInit() catch {
            swallowed.note(.backend_best_effort);
        };
    }
}

pub fn packetSlice(pkt: *zlink.buffer.PacketBuf) ?[]const u8 {
    if (pkt.data_off > pkt.buf_len) return null;
    if (pkt.data_len > pkt.buf_len - pkt.data_off) return null;

    if (pkt.free_cb != null) {
        const queue_id = pkt.owner_core;
        if (queue_id >= MAX_QUEUES) return null;
        const ctx = &real_contexts[queue_id];

        if (ctx.umem_map_ptr) |umem_ptr| {
            const base = @intFromPtr(umem_ptr);
            const end = base + ctx.umem_map_size;
            const ptr = @intFromPtr(pkt.buf_addr);
            const data_start = ptr + pkt.data_off;
            const data_end = data_start + pkt.data_len;
            if (ptr >= base and ptr < end and data_end <= end) {
                return pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len];
            }
            return null;
        }
    }

    // 非 UMEM 缓冲区（slab 缓冲区）返回 null，由调用方通过 ownsPacketData 校验后
    // 直接使用 buf_addr 访问数据，避免将无效 buf_addr 误判为 UMEM 包导致 SIGSEGV。
    return null;
}

pub fn recvBatchPkt(out: []*anyopaque) !usize {
    return doRecvBatchPkt(out);
}

pub fn sendBatchPkt(pkts: []*anyopaque) !usize {
    return doSendBatchPkt(pkts);
}

pub fn flushTxKickOp() void {
    // 统一走 tx_path.flushTxKick：need_wakeup 与 busy-poll 的节流/时间戳逻辑
    // 只保留一份，避免 BackendOps 每批调用与 poll 每轮调用各自 sendto。
    tx_path.flushTxKick(&current_ctx);
}

test "main: txCopyBucketIndex classifies payload length ranges" {
    try std.testing.expectEqual(@as(u8, 0), cfg_helpers.txCopyBucketIndex(32));
    try std.testing.expectEqual(@as(u8, 1), cfg_helpers.txCopyBucketIndex(128));
    try std.testing.expectEqual(@as(u8, 2), cfg_helpers.txCopyBucketIndex(512));
    try std.testing.expectEqual(@as(u8, 3), cfg_helpers.txCopyBucketIndex(1500));
}

/// AF_XDP 只读能力描述（B3）。
/// 连续帧/外部内存（UMEM lend）构建支持且运行启用；checksum 卸载由 config.offload_tx_tcp_checksum 门控；
/// 完成语义为异步完成环。只读廉价 config bool，不调用 O(queue_count) 的 isDataPlaneReady。
pub fn capabilities() trait.BackendCapabilities {
    return .{
        .contiguous_frame = .{ .build_supported = true, .runtime_enabled = true },
        .checksum_offload = .{ .build_supported = true, .runtime_enabled = config_access.get().offload_tx_tcp_checksum or config_access.get().offload_tx_udp_checksum },
        .external_memory = .{ .build_supported = true, .runtime_enabled = true },
        .completion = .async_completion_ring,
    };
}

/// AF_XDP 后端操作实现，对接 trait.BackendOps 接口
pub const ops = trait.BackendOps{
    .init = init,
    .deinit = deinit,
    .send = send,
    .recv = recv,
    .sendBatch = sendBatch,
    .recvBatch = recvBatch,
    .recvBatchPkt = recvBatchPkt,
    .sendBatchPkt = sendBatchPkt,
    .flushTxKick = flushTxKickOp,
    .processCompletions = processCompletionRing,
    .poll = poll,
    .selectQueue = setCurrentQueue,
    .stats = stats,
    .capabilities = capabilities,
};
