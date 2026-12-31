//! App 上下文：持有每 App 的协议运行时、收发队列、分片事件与诊断计数。
const std = @import("std");
const config_access = @import("../../config_access.zig");
const app_runtime_mod = @import("app_runtime.zig");
const app_handle_mod = @import("app_handle.zig");
const ingress_router_mod = @import("../datapath/ingress_router.zig");
const MpscQueue = @import("../core/mpsc_queue.zig").MpscQueue;
const completion = @import("../../core/completion.zig");
const zlink = @import("zlink");
const PacketBuf = zlink.buffer.PacketBuf;
const App = @import("../../ipc/uds/app.zig").App;
const uds_state = @import("../../ipc/uds/state.zig");
const state_obs = @import("../../ipc/uds/state_observability.zig");
const zabi = @import("zlstack_abi");
const Mutex = @import("../../ipc/uds/app.zig").Mutex;
const rx_batch_mod = @import("../datapath/rx_batch.zig");
const runtime_debug_mod = @import("../core/runtime_debug.zig");
pub const AppStackManager = app_stack_manager_mod.AppStackManager;
pub const getAppStackManager = app_stack_manager_mod.getAppStackManager;
const app_stack_manager_mod = @import("app_stack_manager.zig");
const app_context_drain_mod = @import("app_context_drain.zig");
const shm_buffer_cache = @import("../../io/shm_buffer_cache.zig");
const app_context_rx_drain_mod = @import("app_context_rx_drain.zig");
const shard_direct_cleanup_mod = @import("shard_direct_cleanup.zig");
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;
const build_options = @import("build_options");
const pipeline = @import("../../observability/pipeline_counters.zig");
const PaddedAtomic = @import("../../common/cache_line_atomic.zig").PaddedAtomic;

/// App shard 维度诊断分桶数：覆盖 app_shard_count 上限（16）。
const APP_SHARD_DIAG_BUCKETS: usize = 16;
const UDP_PUSH_SHARD_BUCKETS = APP_SHARD_DIAG_BUCKETS;

/// 线程本地 full-barrier 字：Zig 0.16 无独立 @fence 内建，用 seq_cst
/// 原子 RMW 提供屏障且不触碰共享 cacheline（x86 编译为本地 xchg）。
threadlocal var local_wake_fence_word: std.atomic.Value(u8) = std.atomic.Value(u8).init(0);
inline fn wakeFullFence() void {
    _ = local_wake_fence_word.swap(0, .seq_cst);
}

threadlocal var test_worker_wake_calls: usize = 0;
threadlocal var test_worker_wake_result: usize = 0;

fn wakeWorkerFutex(word: *const anyopaque, is_private: bool) void {
    const result = std.os.linux.futex(word, .{ .cmd = .WAKE, .private = is_private }, 1, .{ .val2 = 0 }, null, 0);
    if (@import("builtin").is_test) {
        test_worker_wake_calls += 1;
        test_worker_wake_result = result;
    }
}

const ShmRxBatchStats = struct {
    calls: std.atomic.Value(u64) = .init(0),
    offered: std.atomic.Value(u64) = .init(0),
    committed: std.atomic.Value(u64) = .init(0),
    full: std.atomic.Value(u64) = .init(0),
    contended: std.atomic.Value(u64) = .init(0),
    deferred: std.atomic.Value(u64) = .init(0),
    dropped: std.atomic.Value(u64) = .init(0),
};

/// 测试专用 Shard-Direct 发送注入钩子（仅 test 构建编译；生产为零尺寸空结构）。
/// 返回编码：0=complete，1=retry，2=terminal，>= 0x10000 表示 partial（n = code & 0xFFFF）。
/// 用于在不依赖真实协议会话的前提下验证 partial/retry/complete 的 pending 续传路径。
pub const DirectSendHook = if (@import("builtin").is_test) struct {
    func: ?*const fn (context: ?*anyopaque, conn_id: u64, payload_len: usize) u32 = null,
    context: ?*anyopaque = null,
} else struct {};

pub const AppContext = struct {
    pub const WakeFn = *const fn (*anyopaque) void;

    const RuntimeLeaseState = enum(u8) {
        queued,
        delivering,
        release_pending,
    };

    pub const RuntimePacketLease = struct {
        runtime: app_handle_mod.AppRuntimeHandle,
        packet: *PacketBuf,
        /// 分配给 AppRuntime 所持克隆的稳定值能力凭据。
        /// 过期的延迟项不得释放被复用的 PacketBuf。
        lease_id: u64,
    };

    pub const RuntimeDataItem = struct {
        event: completion.Completion,
        lease: RuntimePacketLease,
        // 协议属主在包跨入 UDS 数据队列之前捕获的
        // 纯值溯源信息。这些字段仅用于
        // 诊断；指针仍是 App worker 属主所释放的
        // 能力凭据。
        enqueued_ns: u64 = 0,
        packet_identity: usize = 0,
        buf_identity: usize = 0,
        enqueued_refcnt: u16 = 0,
        enqueued_data_off: u16 = 0,
        enqueued_data_len: u16 = 0,
        enqueued_buf_len: u16 = 0,
    };

    pub const DEFAULT_DEFERRED_BACKLOG_CAPACITY: usize = 16384;
    pub const SHARD_PENDING_DIRECT_SHM_CAP: usize = 64;
    /// 每分片常驻的 Direct SHM RX buffer 缓存容量。跨 drain 调用复用，
    /// 避免每次小批量物化都从全局 pool 分配/归还一批 buffer。
    pub const SHARD_RX_BUF_CACHE_CAP: usize = 16;

    const ShardRxEvents = struct {
        queue: MpscQueue(?completion.Completion),
        deferred: []completion.Completion = &.{},
        head: usize = 0,
        tail: usize = 0,
        count: usize = 0,
        /// 延迟计数原子镜像(与 count 同点位更新,锁内写):深度探测/弹出快路径
        /// 免锁读取,避免 AppShard worker 每轮 srx.lock 自旋(指令画像 top 项)。
        deferred_count_atomic: std.atomic.Value(usize) = .init(0),
        lock: Mutex = .{},
        pending_direct_shm: [SHARD_PENDING_DIRECT_SHM_CAP]zabi.ipc.ShmDescriptor = undefined,
        pending_head: usize = 0,
        pending_tail: usize = 0,
        pending_count: usize = 0,
        pending_lock: Mutex = .{},
    };

    pub const ShardAcceptQueue = struct {
        queue: MpscQueue(u64),
        deferred: []u64 = &.{},
        head: usize = 0,
        tail: usize = 0,
        count: usize = 0,
        lock: Mutex = .{},
    };

    /// 每分片 completion sink 上下文。分片 i 的协议 Engine
    /// 把完成事件投递到分片 i 自己的队列，因此 recv_ready
    /// 事件由构建该连接状态的分片物化，
    /// 而非争抢共享队列。
    const ShardCompletionSink = struct {
        ctx: *AppContext,
        shard_index: u16,
    };

    app_id: u32,
    ports: std.ArrayList(u16),
    udp_ports: std.ArrayList(u16),
    /// 串行化 UDP bind/close 事务，并保护 udp_ports 的读取方。
    udp_control_lock: Mutex = .{},
    udp_delivery_gate: @import("udp_delivery_gate.zig").Gate = .{},

    // 每 App 的协议运行时。物理 AF_XDP 归属仍留在 zlstackd。
    stack_runtime: *app_runtime_mod.AppRuntime,

    // 来自 IO worker 的软件分发入向队列
    ingress_queue: *MpscQueue(?*PacketBuf),
    // 可空元素使 MpscQueue 的零初始化后备存储保持有效；
    // ABI EventType 有意没有零值。
    completion_queue: *MpscQueue(?completion.Completion),
    // recv_ready 回调可能运行在 UDS/API 线程上。将该不透明事件单独存放，
    // 使只有 App worker 才触碰 App Engine 的 RX 队列/池。
    runtime_rx_event_queue: *MpscQueue(?completion.Completion),
    /// 每分片的 recv_ready 事件队列。分片 0 复制
    /// runtime_rx_event_queue 以兼容单分片；当 app_shard_count > 1 时，
    /// 各 worker 只排空自己的队列。
    shard_rx_events: []*ShardRxEvents = &.{},
    shard_completion_ctxs: []ShardCompletionSink = &.{},
    runtime_data_queue: *MpscQueue(?RuntimeDataItem),
    runtime_release_queue: *MpscQueue(?RuntimePacketLease),
    /// AppRuntime -> UDS 交接的纯值租约状态。包指针仍由
    /// AppRuntime 池持有；该映射仅防止重复完成
    /// 把同一租约释放两次。
    runtime_lease_states: std.AutoHashMap(u64, RuntimeLeaseState),
    runtime_lease_lock: Mutex = .{},
    pending_accept_queue: *MpscQueue(u64),
    /// 每分片的无锁 accept 队列，实现零争用并行 accept
    shard_accept_queues: []*ShardAcceptQueue = &.{},
    /// 当主 MPSC 邮箱已满时，completion 与 runtime-data
    /// 溢出账本会保留记录。它们有界、FIFO，
    /// 并由对应锁保护；记录绝不会被
    /// 单槽回退静默替换。
    deferred_completion: ?completion.Completion = null,
    deferred_completion_backlog: []completion.Completion = &.{},
    deferred_completion_head: usize = 0,
    deferred_completion_tail: usize = 0,
    deferred_completion_count: usize = 0,
    deferred_completion_lock: Mutex = .{},
    deferred_runtime_data_backlog: []RuntimeDataItem = &.{},
    deferred_runtime_data_head: usize = 0,
    deferred_runtime_data_tail: usize = 0,
    deferred_runtime_data_count: usize = 0,
    deferred_runtime_data_lock: Mutex = .{},
    wake_fn: ?WakeFn = null,
    wake_user_data: ?*anyopaque = null,
    app_opaque: ?*anyopaque = null,
    /// P3 D3.1: Shard-Direct region 已 attach，AppShard 直接消费 TX lane。
    shard_direct_active: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// D3.7 Shard-Direct copy TX 观测（owner 批量累加）。
    direct_tx_consumed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_bytes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_dropped: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_retries: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_lane_age_ns_sum: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_lane_age_ns_max: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_send_ns_sum: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_send_ns_max: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_budget_yields: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    direct_tx_pending_full: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// D6.7 测试注入钩子（仅 test 构建有效；生产为空结构，零开销）。
    direct_send_hook: DirectSendHook = .{},
    /// W4: TCP 直达 SHM 批量提交开关（可回退到 W1 单条路径）。
    direct_shm_tcp_batch_enabled: bool = true,
    shm_rx_batch_stats_enabled: bool = false,
    shm_rx_batch_stats: [zabi.shm_pool.MAX_SHM_SHARDS]ShmRxBatchStats = @splat(.{}),
    rx_buf_cache: [zabi.shm_pool.MAX_SHM_SHARDS][SHARD_RX_BUF_CACHE_CAP]u32 = [_][SHARD_RX_BUF_CACHE_CAP]u32{[_]u32{0} ** SHARD_RX_BUF_CACHE_CAP} ** zabi.shm_pool.MAX_SHM_SHARDS,
    rx_buf_cache_count: [zabi.shm_pool.MAX_SHM_SHARDS]usize = [_]usize{0} ** zabi.shm_pool.MAX_SHM_SHARDS,
    /// D4.6: 每 shard RX buffer 本地缓存计数（命中/refill/远端批量归还/水位/饥饿）。
    rx_buf_cache_counters: [zabi.shm_pool.MAX_SHM_SHARDS]shm_buffer_cache.Counters = undefined,

    // 处理 worker 线程（每分片一个）
    worker_threads: []std.Thread = &.{},
    spawned_thread_count: usize = 0,
    is_running: std.atomic.Value(bool) = std.atomic.Value(bool).init(true),
    /// 每分片的单调 worker 唤醒序号。生产者在 futex 唤醒前递增它；
    /// worker 使用定时等待，使仅靠定时器的推进仍有界。
    /// 按 cache line 隔离：多个 IO worker 唤醒不同分片时的 fetchAdd
    /// 以及各 AppShard worker 的 sleeping 切换不再伪共享同一行。
    worker_wake_seq: [APP_SHARD_DIAG_BUCKETS]PaddedAtomic(u32, 0) = [_]PaddedAtomic(u32, 0){.{}} ** APP_SHARD_DIAG_BUCKETS,
    /// 跟踪每分片当前睡眠的 worker，使生产者能在活跃流量轮询轮次中
    /// 完全跳过 futex(WAKE) 系统调用。
    worker_sleeping: [APP_SHARD_DIAG_BUCKETS]PaddedAtomic(bool, false) = [_]PaddedAtomic(bool, false){.{}} ** APP_SHARD_DIAG_BUCKETS,
    sleeping_workers: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    ingress_refs: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    last_failure_reason: std.atomic.Value(u8) = std.atomic.Value(u8).init(@intFromEnum(rx_batch_mod.Reason.none)),
    // P4 每 App worker 的节拍与阶段统计。
    worker_rounds: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_busy_rounds: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_idle_rounds: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 实际调用 shardDriveBounded 的次数（区别于每轮计数的 worker_drive_calls）。
    worker_effective_drive_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 观察到 engine timer deadline 已过期时的最大延迟（单调µs/ns，仅诊断）。
    worker_timer_late_max_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_typed_items: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_raw_items: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_drive_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_rx_budget_yields: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_route_budget_yields: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_event_pressure_yields: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_rx_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_route_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_drive_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_reclaim_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_tx_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// Pull-only AppShard 轮询诊断。lane_scans 采用每轮一次所属 lane 集合扫描
    /// 的口径，items 是该轮批量消费的 envelope 数量。
    worker_pull_rounds: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_pull_empty_rounds: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_pull_nonempty_rounds: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_pull_lane_scans: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_pull_items: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_pull_wait_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    worker_pull_wake_suppressed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    // App worker 时钟节流，对应 IO worker 的 4 tick 刷新。
    // 由某 App 的所有分片 worker 共享，因此计数器是原子的。
    app_clock_tick: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    last_app_now_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    // AppRuntime 交接的纯值记账。UDS worker 会连同完整的 runtime 槽/代次
    // 身份一起采样这些计数器。
    path_completion_produced: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_completion_primary_enqueued: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_completion_deferred: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_completion_polled: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_runtime_data_enqueued: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_runtime_data_deferred: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_runtime_data_polled: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_delivery_enqueued: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_delivery_committed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_eventfd_ok: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_eventfd_retry: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_eventfd_dropped: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_wake_requests: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    // 仅诊断用的 completion 物化停滞分类。
    path_blocked_delivery_full: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_missing_eventfd: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_missing_handle: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_shm_alloc: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_shm_slice: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_invalid_runtime_packet: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_invalid_runtime_packet_sampled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    path_runtime_packet_mutated: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_runtime_packet_mutated_sampled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    path_runtime_lease_duplicates: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_runtime_lease_release_duplicates: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_recv_would_block: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_recv_bad_fd: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_recv_runtime_not_ready: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_blocked_recv_other: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_stale_consumed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    // 因同一 conn 的较早 completion 已排空其属主队列而退役的重复 recv_ready
    // 完成事件。
    path_recv_hint_retired: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_failure_sampled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    path_blocked_delivery_push: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    // accept/recv 交接的纯值计数。它们区分协议事件发布
    // 与 App worker 物化以及过期句柄消费；
    // 不参与准入或归属。
    path_accept_attempts: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_accept_success: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_event_enqueued: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_event_deferred: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_event_dropped: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_materialize_attempts: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_materialize_success: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_materialize_would_block: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_materialize_bad_fd: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_recv_materialize_other: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_event_accept_ready: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_event_connected: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_event_recv_ready: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_event_send_ready: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_event_terminal: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_event_closed_stale: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    path_diag_last_ns: u64 = 0,
    /// UDP 数据面投递的 per-shard 计数（成功/失败）。Sub-Ring 序号 == daemon app
    /// shard 序号 == App worker 序号，所以这一组计数能直接区分两种截然不同的故障：
    /// 「daemon 根本没往这些分片投」与「投了但 App worker 不消费」。
    /// 纯诊断用，不参与任何归属或准入判断。
    udp_push_shard_ok: [UDP_PUSH_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** UDP_PUSH_SHARD_BUCKETS,
    udp_push_shard_fail: [UDP_PUSH_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** UDP_PUSH_SHARD_BUCKETS,
    /// typed RX 排空因 execution owner 被另一线程占用（ExecutionOwnerBusy 等）
    /// 而整批让路的次数。该事件使本 shard 的一整轮排空被丢弃，是尾延迟的直接
    /// 成因候选；低频事件（每秒几十次），直接原子累加不必寄存器化。
    drain_busy_shard: [APP_SHARD_DIAG_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** APP_SHARD_DIAG_BUCKETS,
    /// daemon 侧 App-session 关闭连接扫描的
    /// per-shard 节流时间戳。App 分片运行在独立 worker 上；
    /// 此处共享裸时间戳曾是数据竞争，
    /// 并允许一个分片抑制另一分片的回收遍历。
    last_reclaim_ns: []u64,

    allocator: std.mem.Allocator,

    pub fn init(allocator: std.mem.Allocator, app_id: u32, stack: *app_runtime_mod.AppRuntime) !*AppContext {
        const self = try allocator.create(AppContext);
        errdefer allocator.destroy(self);
        const cfg = &stack.cfg;
        const ingress_cap = @max(@as(usize, cfg.app_ingress_queue_capacity), 1);
        const aux_cap = @max(@as(usize, cfg.app_aux_queue_capacity), 1);
        const ingress = try allocator.create(MpscQueue(?*PacketBuf));
        errdefer allocator.destroy(ingress);
        // P0-2: 131072 → 16384。131072 项 × 8B = 每队列 1MB 过大；
        // 16384 足以吸收毫秒级突发（典型入向速率每分片 < 100k pps）。
        // 每个 AppContext 约省 960KB。
        ingress.* = try MpscQueue(?*PacketBuf).init(allocator, ingress_cap);
        errdefer ingress.deinit(allocator);

        const completions = try allocator.create(MpscQueue(?completion.Completion));
        errdefer allocator.destroy(completions);
        // P0-2: 32768 → 8192。completion 事件由 UDS worker 及时消费；
        // 8192 足以支撑 5 万并发连接。
        completions.* = try MpscQueue(?completion.Completion).init(allocator, aux_cap);
        errdefer completions.deinit(allocator);

        const accepts = try allocator.create(MpscQueue(u64));
        errdefer allocator.destroy(accepts);
        // P0-2: 32768 → 8192。accept 事件受 listen backlog 约束。
        accepts.* = try MpscQueue(u64).init(allocator, aux_cap);
        errdefer accepts.deinit(allocator);
        const runtime_data = try allocator.create(MpscQueue(?RuntimeDataItem));
        errdefer allocator.destroy(runtime_data);
        // P0-2: 32768 → 8192。runtime data 项由 UDS worker 消费。
        runtime_data.* = try MpscQueue(?RuntimeDataItem).init(allocator, aux_cap);
        errdefer runtime_data.deinit(allocator);
        const runtime_rx_events = try allocator.create(MpscQueue(?completion.Completion));
        errdefer allocator.destroy(runtime_rx_events);
        // P0-2: 32768 → 8192。每分片 RX 事件队列已有自己的
        // 16384 容量 SPSC 环；全局回退队列极少填满。
        runtime_rx_events.* = try MpscQueue(?completion.Completion).init(allocator, aux_cap);
        errdefer runtime_rx_events.deinit(allocator);
        const runtime_release = try allocator.create(MpscQueue(?RuntimePacketLease));
        errdefer allocator.destroy(runtime_release);
        // P0-2: 32768 → 8192。包租约释放在每轮都会排空。
        runtime_release.* = try MpscQueue(?RuntimePacketLease).init(allocator, aux_cap);
        errdefer runtime_release.deinit(allocator);

        const worker_threads = try allocator.alloc(std.Thread, stack.shardCount());
        errdefer allocator.free(worker_threads);

        const deferred_cap: usize = if (stack.cfg.deferred_backlog_capacity > 0)
            stack.cfg.deferred_backlog_capacity
        else if (stack.cfg.rx_ingress_deferred_capacity > 0)
            stack.cfg.rx_ingress_deferred_capacity
        else
            DEFAULT_DEFERRED_BACKLOG_CAPACITY;

        const def_completions = try allocator.alloc(completion.Completion, deferred_cap);
        errdefer allocator.free(def_completions);
        const def_runtime_data = try allocator.alloc(RuntimeDataItem, deferred_cap);
        errdefer allocator.free(def_runtime_data);

        const shard_count = stack.shardCount();
        const last_reclaim_ns = try allocator.alloc(u64, shard_count);
        errdefer allocator.free(last_reclaim_ns);
        @memset(last_reclaim_ns, 0);
        const shard_rx_events = try allocator.alloc(*ShardRxEvents, shard_count);
        errdefer allocator.free(shard_rx_events);
        for (shard_rx_events) |*srp| {
            const sr = try allocator.create(ShardRxEvents);
            const sr_def = try allocator.alloc(completion.Completion, deferred_cap);
            errdefer allocator.free(sr_def);
            // P0-2: 16384 → 8192。每分片 RX 事件，带延迟溢出积压。
            sr.* = .{
                .queue = try MpscQueue(?completion.Completion).init(allocator, aux_cap),
                .deferred = sr_def,
            };
            errdefer sr.queue.deinit(allocator);
            srp.* = sr;
        }

        const shard_accept_queues = try allocator.alloc(*ShardAcceptQueue, shard_count);
        errdefer allocator.free(shard_accept_queues);
        for (shard_accept_queues) |*saqp| {
            const saq = try allocator.create(ShardAcceptQueue);
            const saq_def = try allocator.alloc(u64, deferred_cap);
            errdefer allocator.free(saq_def);
            // P0-2: 16384 → 8192。每分片 accept 队列，带延迟溢出。
            saq.* = .{
                .queue = try MpscQueue(u64).init(allocator, aux_cap),
                .deferred = saq_def,
            };
            errdefer saq.queue.deinit(allocator);
            saqp.* = saq;
        }

        const shard_ctxs = try allocator.alloc(ShardCompletionSink, shard_count);
        errdefer allocator.free(shard_ctxs);
        for (shard_ctxs, 0..) |*sc, i| {
            sc.* = .{ .ctx = @ptrCast(self), .shard_index = @intCast(i) };
        }

        self.* = .{
            .app_id = app_id,
            .ports = std.ArrayList(u16).empty,
            .udp_ports = std.ArrayList(u16).empty,
            .stack_runtime = stack,
            .ingress_queue = ingress,
            .completion_queue = completions,
            .runtime_rx_event_queue = runtime_rx_events,
            .shard_rx_events = shard_rx_events,
            .shard_accept_queues = shard_accept_queues,
            .shard_completion_ctxs = shard_ctxs,
            .runtime_data_queue = runtime_data,
            .runtime_release_queue = runtime_release,
            .runtime_lease_states = std.AutoHashMap(u64, RuntimeLeaseState).init(allocator),
            .pending_accept_queue = accepts,
            .deferred_completion_backlog = def_completions,
            .deferred_runtime_data_backlog = def_runtime_data,
            .ingress_refs = std.atomic.Value(u32).init(0),
            .last_reclaim_ns = last_reclaim_ns,
            .allocator = allocator,
            .shm_rx_batch_stats_enabled = if (std.c.getenv("ZLSTACK_SHM_RX_BATCH_STATS")) |value|
                std.mem.eql(u8, std.mem.span(value), "1")
            else
                false,
            .worker_threads = worker_threads,
            .spawned_thread_count = 0,
        };
        for (&self.rx_buf_cache_counters) |*c| c.* = .{};
        self.udp_delivery_gate.timeout_ns = @as(u64, cfg.udp_close_gate_timeout_ms) * std.time.ns_per_ms;
        // 用每分片上下文为每个分片的协议运行时设置 completion sink，
        // 使 recv_ready 事件路由到其属主分片。
        for (stack.app_shards, 0..) |*shard, i| {
            shard.protocol.setCompletionSink(onRuntimeCompletion, @ptrCast(&self.shard_completion_ctxs[i]));
            // 协议命令通道按 App shard 独立：唤醒只针对该分片对应 worker，
            // 不再每次 enqueue 把全部睡眠 worker 都唤醒（减少 futex/rq 锁争用）。
            shard.protocol.setProtocolCommandWakeFn(wakeWorkerForShardCallback, @ptrCast(&self.shard_completion_ctxs[i]));
        }
        return self;
    }

    /// 在物理运行时资源被销毁前停止所有 worker。
    /// 上下文及其映射仍可保留在隔离区中。
    pub fn stopWorkers(self: *AppContext) void {
        _ = self.stopIngress();
        self.stack_runtime.disableProtocolCommandLane();
        self.stack_runtime.setProtocolCommandWakeFn(null, null);
        self.wakeWorkers();
        for (self.worker_threads[0..self.spawned_thread_count]) |*t| {
            t.join();
        }
        self.spawned_thread_count = 0;
    }

    pub fn deinit(self: *AppContext) void {
        self.stopWorkers();
        self.allocator.free(self.worker_threads);
        self.worker_threads = &.{};
        self.allocator.free(self.last_reclaim_ns);
        self.last_reclaim_ns = &.{};
        self.waitForIngress();
        self.drainRuntimeReleases();
        while (self.popRuntimeData()) |item| {
            self.releaseRuntimeLeaseOnOwner(item.lease);
        }
        // 在首次释放排空之后，popRuntimeData() 可能仍会消费延迟项。
        // stop/join 之后已无生产者，因此在销毁 Runtime 前同步释放任何
        // 残留的属主租约。
        self.drainRuntimeReleases();
        var pending: [128]?*PacketBuf = undefined;
        while (true) {
            const count = self.ingress_queue.popBatch(&pending);
            if (count == 0) break;
            for (pending[0..count]) |maybe_packet| {
                if (maybe_packet) |packet| self.stack_runtime.releaseSourcePacket(packet);
            }
        }
        self.ports.deinit(self.allocator);
        self.udp_ports.deinit(self.allocator);
        self.ingress_queue.deinit(self.allocator);
        self.allocator.destroy(self.ingress_queue);
        self.completion_queue.deinit(self.allocator);
        self.allocator.destroy(self.completion_queue);
        self.runtime_rx_event_queue.deinit(self.allocator);
        self.allocator.destroy(self.runtime_rx_event_queue);
        self.pending_accept_queue.deinit(self.allocator);
        self.allocator.destroy(self.pending_accept_queue);
        self.runtime_data_queue.deinit(self.allocator);
        self.allocator.destroy(self.runtime_data_queue);
        self.runtime_release_queue.deinit(self.allocator);
        self.allocator.destroy(self.runtime_release_queue);
        for (self.shard_rx_events, 0..) |sr, idx| {
            if (self.app_opaque) |ptr| {
                const app: *App = @ptrCast(@alignCast(ptr));
                self.releaseShardPendingDirectShm(idx, app);
                if (!app.pool_closed) {
                    self.releaseShardRxBufCache(idx, app);
                } else if (idx < self.rx_buf_cache_count.len) {
                    self.rx_buf_cache_count[idx] = 0;
                }
            } else {
                sr.pending_head = 0;
                sr.pending_tail = 0;
                sr.pending_count = 0;
            }
            sr.queue.deinit(self.allocator);
            if (sr.deferred.len > 0) self.allocator.free(sr.deferred);
            self.allocator.destroy(sr);
        }
        self.allocator.free(self.shard_rx_events);
        self.shard_rx_events = &.{};
        for (self.shard_accept_queues) |saq| {
            saq.queue.deinit(self.allocator);
            if (saq.deferred.len > 0) self.allocator.free(saq.deferred);
            self.allocator.destroy(saq);
        }
        self.allocator.free(self.shard_accept_queues);
        self.shard_accept_queues = &.{};
        if (self.deferred_completion_backlog.len > 0) self.allocator.free(self.deferred_completion_backlog);
        self.deferred_completion_backlog = &.{};
        if (self.deferred_runtime_data_backlog.len > 0) self.allocator.free(self.deferred_runtime_data_backlog);
        self.deferred_runtime_data_backlog = &.{};
        self.allocator.free(self.shard_completion_ctxs);
        self.shard_completion_ctxs = &.{};
        self.runtime_lease_states.deinit();
        // D4.4: 停止 AppShard worker 后回收未消费的 direct TX 提交（copy buffer/lent chunk）。
        if (self.app_opaque) |ptr| {
            const app: *App = @ptrCast(@alignCast(ptr));
            const queue_count: u32 = @max(self.stack_runtime.cfg.af_xdp_queue_count, 1);
            for (self.stack_runtime.app_shards, 0..) |*shard, idx| {
                shard_direct_cleanup_mod.releaseUnconsumedForShard(
                    app,
                    @intCast(idx),
                    shard.direct_tx_pending[0..],
                    &shard.direct_tx_pending_mask,
                    queue_count,
                );
            }
        }
        self.stack_runtime.deinit();
        self.allocator.destroy(self);
    }

    /// UDP 端口辅助方法需要 udp_control_lock，发布前除外。
    pub fn addUdpPort(self: *AppContext, port: u16) !void {
        for (self.udp_ports.items) |existing| if (existing == port) return;
        try self.udp_ports.append(self.allocator, port);
    }

    pub fn hasUdpPort(self: *const AppContext, port: u16) bool {
        for (self.udp_ports.items) |existing| {
            if (existing == port) return true;
        }
        return false;
    }

    pub fn removeUdpPort(self: *AppContext, port: u16) void {
        var index: usize = 0;
        while (index < self.udp_ports.items.len) : (index += 1) {
            if (self.udp_ports.items[index] == port) {
                _ = self.udp_ports.swapRemove(index);
                return;
            }
        }
    }

    /// 分别排空，使 Router 拆除不能与活跃的 App 邮箱竞争。
    pub fn stopIngress(self: *AppContext) bool {
        return self.is_running.cmpxchgStrong(true, false, .acq_rel, .acquire) == null;
    }

    pub fn waitForIngress(self: *AppContext) void {
        while (self.ingress_refs.load(.acquire) != 0) {
            std.atomic.spinLoopHint();
        }
    }

    pub fn retainIngress(self: *AppContext) bool {
        if (!self.is_running.load(.acquire)) return false;
        _ = self.ingress_refs.fetchAdd(1, .acq_rel);
        if (self.is_running.load(.acquire)) return true;
        _ = self.ingress_refs.fetchSub(1, .acq_rel);
        return false;
    }

    pub fn releaseIngress(self: *AppContext) void {
        _ = self.ingress_refs.fetchSub(1, .acq_rel);
    }

    pub fn recordFailureReason(self: *AppContext, reason: rx_batch_mod.Reason) void {
        if (reason != .none) self.last_failure_reason.store(@intFromEnum(reason), .release);
    }

    pub fn failureReason(self: *const AppContext) rx_batch_mod.Reason {
        const raw = self.last_failure_reason.load(.acquire);
        return if (raw <= @intFromEnum(rx_batch_mod.Reason.allocation_failed)) @enumFromInt(raw) else .none;
    }

    pub fn noteWorkerTimerLateMax(self: *AppContext, late_ns: u64) void {
        var current = self.worker_timer_late_max_ns.load(.monotonic);
        while (late_ns > current) {
            current = self.worker_timer_late_max_ns.cmpxchgStrong(current, late_ns, .monotonic, .monotonic) orelse break;
        }
    }

    pub fn notePullWakeSuppressed(self: *AppContext) void {
        _ = self.worker_pull_wake_suppressed.fetchAdd(1, .monotonic);
    }

    pub const TxObservability = struct {
        tx_retry_count: u64 = 0,
        tx_retry_exhausted: u64 = 0,
        tx_retry_stall_rounds: u64 = 0,
        tx_retry_oldest_age_ns: u64 = 0,
        lent_async_pending: u64 = 0,
        lent_gate_backpressure: u64 = 0,
        lent_slot_backpressure: u64 = 0,
        lent_submitted_batches: u64 = 0,
        lent_reaped_batches: u64 = 0,
        lent_oldest_inflight_ns: u64 = 0,
        lent_inflight_bytes: u64 = 0,
    };

    /// P0 低扰动观测：读取当前 App 的 TX 背压/在途状态。`now_ns` 由调用方
    /// 采样一次，避免逐 App 重复读取时钟；App 未绑定时返回全零。
    pub fn txObservability(self: *AppContext, now_ns: u64) TxObservability {
        const opaque_ptr = self.app_opaque orelse return .{};
        const app: *App = @ptrCast(@alignCast(opaque_ptr));
        var obs = TxObservability{
            .tx_retry_count = @intCast(app.txRetryCount()),
            .tx_retry_exhausted = app.tx_retry_exhausted.load(.monotonic),
            .tx_retry_stall_rounds = app.tx_retry_stall_rounds.load(.monotonic),
            .tx_retry_oldest_age_ns = app.txRetryOldestAgeNs(now_ns),
        };
        if (app.lent_async) |la| {
            obs.lent_async_pending = la.pending_visible.load(.monotonic);
            obs.lent_gate_backpressure = la.counters.gate_backpressure.load(.monotonic);
            obs.lent_slot_backpressure = la.counters.slot_backpressure.load(.monotonic);
            obs.lent_submitted_batches = la.counters.submitted_batches.load(.monotonic);
            obs.lent_reaped_batches = la.counters.reaped_batches.load(.monotonic);
            obs.lent_oldest_inflight_ns = la.oldestPendingAgeNs(now_ns);
            obs.lent_inflight_bytes = la.inflight_bytes.load(.monotonic);
        }
        return obs;
    }

    pub fn setWakeFn(self: *AppContext, wake_fn: WakeFn, user_data: *anyopaque) void {
        self.wake_fn = wake_fn;
        self.wake_user_data = user_data;
    }

    pub fn setApp(self: *AppContext, app: *anyopaque) void {
        self.app_opaque = app;
    }

    pub fn getApp(self: *AppContext) ?*anyopaque {
        return self.app_opaque;
    }

    pub fn wake(self: *AppContext) void {
        _ = self.path_wake_requests.fetchAdd(1, .monotonic);
        if (self.wake_fn) |wake_fn| {
            if (self.wake_user_data) |user_data| wake_fn(user_data);
        }
        self.wakeWorkers();
    }

    /// Completion 回调由 AppShard 属主在已执行 worker 循环时产生。
    /// 它们必须唤醒 UDS 投递消费者，但在响应负载下
    /// 再次唤醒每个 AppShard worker 是冗余的，
    /// 并会为每次 completion 增加一次 futex 系统调用。
    fn wakeUds(self: *AppContext) void {
        _ = self.path_wake_requests.fetchAdd(1, .monotonic);
        if (self.wake_fn) |wake_fn| {
            if (self.wake_user_data) |user_data| wake_fn(user_data);
        }
    }

    fn wakeWorkerForShardCallback(user_data: *anyopaque) void {
        const sink: *ShardCompletionSink = @ptrCast(@alignCast(user_data));
        sink.ctx.wakeWorker(sink.shard_index);
    }

    /// 从 IO 平面进入 App worker 池的边沿。IO worker
    /// 把 typed RX 提交到分片 lane 而不触碰引擎，因此若无此
    /// 调用，停靠的 App worker 无法感知该 lane 变为非空并会
    /// 停留在空闲 futex 直到超时（观测为约 10k / 约 45k QPS 的
    /// 双峰平台）。逐 shard 进入发布/睡眠握手；不能在 full barrier
    /// 之前用 aggregate sleeping_workers==0 提前丢掉广播边沿。
    pub fn wakeAppWorkers(self: *AppContext) void {
        self.wakeWorkers();
    }

    /// 发布新等待模式并唤醒旧私有字；worker 登记后还须复核所选字，覆盖尚未 WAIT 的旧轮次。
    pub fn activateShardDirect(self: *AppContext) void {
        self.shard_direct_active.store(true, .release);
        for (0..@min(self.stack_runtime.app_shards.len, APP_SHARD_DIAG_BUCKETS)) |i| {
            _ = self.worker_wake_seq[i].fetchAdd(1, .release);
            wakeWorkerFutex(@ptrCast(&self.worker_wake_seq[i].inner), true);
        }
    }

    /// 睡眠登记后的最终谓词：停止或 attach 切换后不能沿用本轮缓存的等待字。
    pub fn workerWaitInvalidated(self: *AppContext, shard_index: usize, selected_word: ?*std.atomic.Value(u32)) bool {
        return !self.is_running.load(.acquire) or
            !self.stack_runtime.app_shards[shard_index].is_running.load(.acquire) or
            selected_word != self.directWakeSeq(shard_index);
    }

    /// Shard-Direct：每 shard 的跨进程唤醒字位于共享 region 的专用
    /// cacheline 保留区；App/daemon 双方对同一字做非 private futex。
    pub fn directWakeSeq(self: *AppContext, shard_index: usize) ?*std.atomic.Value(u32) {
        if (!self.shard_direct_active.load(.acquire)) return null;
        if (shard_index > std.math.maxInt(u16)) return null;
        const raw = self.getApp() orelse return null;
        const app: *App = @ptrCast(@alignCast(raw));
        if (app.shard_direct_fd < 0) return null;
        const layout = app.shard_direct_layout orelse return null;
        const region = app.shard_direct_mapping orelse return null;
        return zabi.shard_direct_shm.shardWakeSeqPtr(region, layout, @intCast(shard_index));
    }

    pub fn directWakeClaimed(self: *AppContext, shard_index: usize) ?*std.atomic.Value(u32) {
        if (!self.shard_direct_active.load(.acquire)) return null;
        if (shard_index > std.math.maxInt(u16)) return null;
        const raw = self.getApp() orelse return null;
        const app: *App = @ptrCast(@alignCast(raw));
        if (app.shard_direct_fd < 0) return null;
        const layout = app.shard_direct_layout orelse return null;
        const region = app.shard_direct_mapping orelse return null;
        return zabi.shard_direct_shm.shardWakeClaimedPtr(region, layout, @intCast(shard_index));
    }

    pub fn wakeWorker(self: *AppContext, shard_index: usize) void {
        if (shard_index >= APP_SHARD_DIAG_BUCKETS) return;
        // 与 worker 的 sleeping 发布/工作重查构成 Dekker 顺序：先发布工作（调用方），
        // 再以 full barrier 读取 sleeping；未睡眠时完全跳过唤醒字 RMW/共享 cacheline
        // 写入与 futex 系统调用，避免活跃流量下对每个事件做无谓唤醒。
        wakeFullFence();
        if (!self.worker_sleeping[shard_index].load(.acquire)) return;
        if (self.directWakeSeq(shard_index)) |seq| {
            _ = seq.fetchAdd(1, .release);
            // 独立 claimed 位无法区分睡眠周期：迟到的上一周期认领可能抑制当前
            // 已阻塞 waiter 的唯一 WAKE。保留布局字段，但不再用它做通知准入。
            wakeWorkerFutex(@ptrCast(&seq.raw), false);
            return;
        }
        _ = self.worker_wake_seq[shard_index].fetchAdd(1, .release);
        wakeWorkerFutex(@ptrCast(&self.worker_wake_seq[shard_index].inner), true);
    }

    fn wakeWorkers(self: *AppContext) void {
        for (0..@min(self.spawned_thread_count, APP_SHARD_DIAG_BUCKETS)) |i| {
            self.wakeWorker(i);
        }
    }

    /// UDP 数据面投递 per-shard 计数（仅诊断）。shard_index 直接取 Sub-Ring 序号，
    /// 超出分桶范围时按桶数取模，与 shm_pool.udpPushShard 的映射一致。
    pub fn recordUdpPushBatch(self: *AppContext, shard_index: usize, ok: bool, count: usize) void {
        if (count == 0) return;
        const bucket = shard_index & (UDP_PUSH_SHARD_BUCKETS - 1);
        const counter = if (ok) &self.udp_push_shard_ok[bucket] else &self.udp_push_shard_fail[bucket];
        _ = counter.fetchAdd(count, .monotonic);
    }

    /// 记一次 typed RX 排空让路（仅诊断，不参与归属或准入判断）。
    pub fn recordTypedRxDrainBusy(self: *AppContext, shard_index: usize) void {
        _ = self.drain_busy_shard[shard_index & (APP_SHARD_DIAG_BUCKETS - 1)].fetchAdd(1, .monotonic);
    }

    /// 使用纯值诊断对 recv 物化失败进行分类。
    /// BadFd 表示该不透明连接已从此运行时移除；重放其 recv_ready 事件
    /// 会产生过期的 FIFO 工作。
    pub fn noteRecvFailure(self: *AppContext, event: completion.Completion, err: anyerror, source: []const u8) bool {
        const stale = err == error.BadFd or err == error.NotFound or err == error.Closed or err == error.Reset;
        if (stale) {
            _ = self.path_event_closed_stale.fetchAdd(1, .monotonic);
            if (err == error.BadFd or err == error.NotFound) {
                _ = self.path_blocked_recv_bad_fd.fetchAdd(1, .monotonic);
            }
            _ = self.path_recv_stale_consumed.fetchAdd(1, .monotonic);
        } else if (err == error.RuntimeNotReady) {
            _ = self.path_blocked_recv_runtime_not_ready.fetchAdd(1, .monotonic);
        } else {
            _ = self.path_blocked_recv_other.fetchAdd(1, .monotonic);
        }
        if (self.path_recv_failure_sampled.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
            std.log.warn("APP_RUNTIME_RECV_FAILURE|app_id={}|source={s}|typ={any}|conn_id={}|err={s}|stale={}", .{
                self.app_id, source, event.typ, event.conn_id orelse 0, @errorName(err), stale,
            });
        }
        return stale;
    }

    pub fn pushPendingAcceptToShard(self: *AppContext, shard_index: usize, conn_id: u64) bool {
        if (shard_index < self.shard_accept_queues.len) {
            const saq = self.shard_accept_queues[shard_index];
            if (saq.queue.push(conn_id)) return true;
            saq.lock.lock();
            defer saq.lock.unlock();
            if (saq.count < saq.deferred.len) {
                saq.deferred[saq.tail] = conn_id;
                saq.tail = (saq.tail + 1) % saq.deferred.len;
                saq.count += 1;
                return true;
            }
        }
        return self.pending_accept_queue.push(conn_id);
    }

    pub fn popPendingAcceptFromShard(self: *AppContext, shard_index: usize) ?u64 {
        if (shard_index < self.shard_accept_queues.len) {
            const saq = self.shard_accept_queues[shard_index];
            if (saq.queue.pop()) |v| return v;
            saq.lock.lock();
            defer saq.lock.unlock();
            if (saq.count > 0) {
                const v = saq.deferred[saq.head];
                saq.head = (saq.head + 1) % saq.deferred.len;
                saq.count -= 1;
                return v;
            }
        }
        return null;
    }

    pub fn popPendingAccept(self: *AppContext) ?u64 {
        for (0..self.shard_accept_queues.len) |i| {
            if (self.popPendingAcceptFromShard(i)) |v| return v;
        }
        return self.pending_accept_queue.pop();
    }

    pub fn popCompletion(self: *AppContext) ?completion.Completion {
        return self.popDeferredCompletion() orelse self.popPrimaryCompletion();
    }

    pub fn hasDeferredCompletion(self: *const AppContext) bool {
        const mutable = @constCast(self);
        mutable.deferred_completion_lock.lock();
        defer mutable.deferred_completion_lock.unlock();
        return mutable.deferred_completion != null or mutable.deferred_completion_count != 0;
    }

    const TerminalPendingOutcome = enum {
        no_pending,
        queued,
        full,
    };

    pub fn peekShardPendingDirectShm(self: *AppContext, shard_index: usize) ?zabi.ipc.ShmDescriptor {
        if (shard_index >= self.shard_rx_events.len) return null;
        const srx = self.shard_rx_events[shard_index];
        srx.pending_lock.lock();
        defer srx.pending_lock.unlock();
        if (srx.pending_count == 0) return null;
        return srx.pending_direct_shm[srx.pending_head];
    }

    pub fn popShardPendingDirectShm(self: *AppContext, shard_index: usize) void {
        if (shard_index >= self.shard_rx_events.len) return;
        const srx = self.shard_rx_events[shard_index];
        srx.pending_lock.lock();
        defer srx.pending_lock.unlock();
        if (srx.pending_count == 0) return;
        srx.pending_head = (srx.pending_head + 1) % SHARD_PENDING_DIRECT_SHM_CAP;
        srx.pending_count -= 1;
    }

    pub fn pushShardPendingDirectShm(self: *AppContext, shard_index: usize, desc: zabi.ipc.ShmDescriptor) bool {
        if (shard_index >= self.shard_rx_events.len) return false;
        const srx = self.shard_rx_events[shard_index];
        srx.pending_lock.lock();
        defer srx.pending_lock.unlock();
        if (srx.pending_count >= SHARD_PENDING_DIRECT_SHM_CAP) return false;
        srx.pending_direct_shm[srx.pending_tail] = desc;
        srx.pending_tail = (srx.pending_tail + 1) % SHARD_PENDING_DIRECT_SHM_CAP;
        srx.pending_count += 1;
        return true;
    }

    fn enqueueTerminalIfPendingDirectShm(self: *AppContext, shard_index: usize, desc: zabi.ipc.ShmDescriptor) TerminalPendingOutcome {
        if (shard_index >= self.shard_rx_events.len) return .no_pending;
        const srx = self.shard_rx_events[shard_index];
        srx.pending_lock.lock();
        defer srx.pending_lock.unlock();
        if (srx.pending_count == 0) return .no_pending;
        if (srx.pending_count >= SHARD_PENDING_DIRECT_SHM_CAP) return .full;
        srx.pending_direct_shm[srx.pending_tail] = desc;
        srx.pending_tail = (srx.pending_tail + 1) % SHARD_PENDING_DIRECT_SHM_CAP;
        srx.pending_count += 1;
        return .queued;
    }

    pub fn releaseShardRxBufCache(self: *AppContext, shard_index: usize, app: *App) void {
        if (shard_index >= self.rx_buf_cache_count.len) return;
        const count = @min(self.rx_buf_cache_count[shard_index], SHARD_RX_BUF_CACHE_CAP);
        if (count > 0) {
            app.shm_pool.releaseBufferBatch(self.rx_buf_cache[shard_index][0..count]);
            _ = self.rx_buf_cache_counters[shard_index].remote_return_batches.fetchAdd(1, .monotonic);
            _ = self.rx_buf_cache_counters[shard_index].remote_return_buffers.fetchAdd(count, .monotonic);
        }
        self.rx_buf_cache_count[shard_index] = 0;
    }

    pub fn releaseShardPendingDirectShm(self: *AppContext, shard_index: usize, app: *App) void {
        if (shard_index >= self.shard_rx_events.len) return;
        const srx = self.shard_rx_events[shard_index];
        srx.pending_lock.lock();
        defer srx.pending_lock.unlock();
        while (srx.pending_count > 0) {
            const desc = srx.pending_direct_shm[srx.pending_head];
            srx.pending_head = (srx.pending_head + 1) % SHARD_PENDING_DIRECT_SHM_CAP;
            srx.pending_count -= 1;
            if (desc.flags == 0) {
                app.shm_pool.releaseBuffer(desc.buf_index);
            }
        }
        srx.pending_head = 0;
        srx.pending_tail = 0;
    }

    pub fn finalizeTerminalDescriptor(self: *AppContext, conn_id: u64) void {
        // P0-FIX: 补充控制面生命周期计数器。原直通路径绕过了
        // reaped_traffic.zig 和 close_conn.zig，导致
        // ctrl_close_received 和 ctrl_close_processed 始终为 0，
        // 观测盲区使高并发下的关闭速率无法被监控。
        pipeline.incCtrlCloseReceived();
        pipeline.incCtrlCloseProcessed();
        if (app_handle_mod.global().resolve(conn_id)) |binding| {
            self.stack_runtime.shardReclaimSingleConn(binding.shard_index, binding.local_id);
        }
    }

    pub fn recordDirectShmPushFailure(push_res: zabi.shm_pool.ShmPool.PushResult) void {
        switch (push_res) {
            .ok => {},
            .ring_full => _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic),
            .lock_contended => _ = state_obs.counters.delivery_flush_lock_contended.fetchAdd(1, .monotonic),
        }
    }

    pub fn noteDirectShmWakeTarget(
        app: *App,
        conn_id: u64,
        wake_app_rx: *bool,
        custom_efds: []i32,
        custom_efds_len: *usize,
    ) void {
        const custom_efd = app.runtimeRxEventFd(conn_id);
        if (custom_efd == null or custom_efd.? == app.rx_efd or custom_efd.? < 0) {
            wake_app_rx.* = true;
            return;
        }
        const efd = custom_efd.?;
        for (custom_efds[0..custom_efds_len.*]) |e| {
            if (e == efd) return;
        }
        if (custom_efds_len.* < custom_efds.len) {
            custom_efds[custom_efds_len.*] = efd;
            custom_efds_len.* += 1;
        } else {
            // custom_efds 已满：回退到全局 rx_efd 唤醒
            wake_app_rx.* = true;
        }
    }

    pub fn popRuntimeRxEvent(self: *AppContext) ?completion.Completion {
        return self.popRuntimeRxEventForShard(0);
    }

    pub fn noteAcceptAttempt(self: *AppContext) void {
        _ = self.path_accept_attempts.fetchAdd(1, .monotonic);
    }

    pub fn noteAcceptSuccess(self: *AppContext) void {
        _ = self.path_accept_success.fetchAdd(1, .monotonic);
    }

    pub fn deferRuntimeData(self: *AppContext, item: RuntimeDataItem) void {
        if (item.lease.lease_id != 0 and !self.requeueRuntimeLease(item.lease.lease_id)) return;
        if (self.enqueueRuntimeData(item)) {
            self.wake();
            return;
        }
        self.releaseRuntimeLease(item.lease);
        std.log.warn("App Runtime data backlog full app_id={} conn_id={}", .{ self.app_id, item.event.conn_id orelse 0 });
    }

    pub fn enqueueRuntimeData(self: *AppContext, item: RuntimeDataItem) bool {
        if (self.runtime_data_queue.push(item)) return true;
        self.deferred_runtime_data_lock.lock();
        defer self.deferred_runtime_data_lock.unlock();
        if (self.deferred_runtime_data_count >= self.deferred_runtime_data_backlog.len) return false;
        self.deferred_runtime_data_backlog[self.deferred_runtime_data_tail] = item;
        self.deferred_runtime_data_tail = (self.deferred_runtime_data_tail + 1) % self.deferred_runtime_data_backlog.len;
        self.deferred_runtime_data_count += 1;
        return true;
    }

    pub fn admitRuntimeLease(self: *AppContext, lease_id: u64) bool {
        if (lease_id == 0) return true;
        self.runtime_lease_lock.lock();
        defer self.runtime_lease_lock.unlock();
        if (self.runtime_lease_states.contains(lease_id)) {
            _ = self.path_runtime_lease_duplicates.fetchAdd(1, .monotonic);
            return false;
        }
        self.runtime_lease_states.put(lease_id, .queued) catch return false;
        return true;
    }

    pub fn requeueRuntimeLease(self: *AppContext, lease_id: u64) bool {
        if (lease_id == 0) return true;
        self.runtime_lease_lock.lock();
        defer self.runtime_lease_lock.unlock();
        const state = self.runtime_lease_states.getPtr(lease_id) orelse return false;
        if (state.* != .delivering) return false;
        state.* = .queued;
        return true;
    }

    pub fn noteRuntimePacketMutation(self: *AppContext, item: RuntimeDataItem, source: []const u8) void {
        const packet = item.lease.packet;
        const changed = item.packet_identity != @intFromPtr(packet) or
            item.buf_identity != @intFromPtr(packet.buf_addr) or
            item.enqueued_refcnt != packet.refcnt or
            item.enqueued_data_off != packet.data_off or
            item.enqueued_data_len != packet.data_len or
            item.enqueued_buf_len != packet.buf_len;
        if (!changed) return;
        _ = self.path_runtime_packet_mutated.fetchAdd(1, .monotonic);
        if (self.path_runtime_packet_mutated_sampled.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
            std.log.warn("APP_RUNTIME_PACKET_MUTATED|app_id={}|source={s}|packet=0x{x}|buf=0x{x}|enq_ns={}|enq_refcnt={}|enq_off={}|enq_len={}|enq_buf_len={}|now_refcnt={}|now_off={}|now_len={}|now_buf_len={}", .{
                self.app_id,
                source,
                @intFromPtr(packet),
                @intFromPtr(packet.buf_addr),
                item.enqueued_ns,
                item.enqueued_refcnt,
                item.enqueued_data_off,
                item.enqueued_data_len,
                item.enqueued_buf_len,
                packet.refcnt,
                packet.data_off,
                packet.data_len,
                packet.buf_len,
            });
        }
    }

    pub fn drainRuntimeReleases(self: *AppContext) void {
        while (self.runtime_release_queue.pop()) |maybe_lease| {
            if (maybe_lease) |lease| self.releaseRuntimeLeaseOnOwner(lease);
        }
    }

    pub fn releaseRuntimeLeaseOnOwner(self: *AppContext, lease: RuntimePacketLease) void {
        if (!lease.runtime.same(self.stack_runtime.runtimeHandle())) {
            std.log.warn("App Runtime stale packet lease app_id={} slot={} generation={}", .{
                self.app_id, lease.runtime.slot, lease.runtime.generation,
            });
            return;
        }
        if (lease.lease_id != 0) {
            self.runtime_lease_lock.lock();
            const state = self.runtime_lease_states.get(lease.lease_id);
            if (state == null or (state.? != .queued and state.? != .release_pending)) {
                self.runtime_lease_lock.unlock();
                _ = self.path_runtime_lease_release_duplicates.fetchAdd(1, .monotonic);
                return;
            }
            self.runtime_lease_lock.unlock();
        }
        if (lease.lease_id != 0 and lease.packet.lease_id != lease.lease_id) {
            std.log.warn("App Runtime stale packet lease app_id={} expected={} actual={}", .{
                self.app_id, lease.lease_id, lease.packet.lease_id,
            });
            return;
        }
        // AppRuntime 在将包归还其池之前会校验稳定的
        // 指针/租约对。在该校验成功前保持能力凭据完整；
        // 此处清除它会掩盖过期属主违规。
        if (!self.stack_runtime.releasePacketOnOwner(lease.packet, lease.lease_id)) return;
        if (lease.lease_id != 0) {
            self.runtime_lease_lock.lock();
            _ = self.runtime_lease_states.remove(lease.lease_id);
            self.runtime_lease_lock.unlock();
        }
    }

    pub fn releaseRuntimeLease(self: *AppContext, lease: RuntimePacketLease) void {
        if (lease.lease_id != 0) {
            self.runtime_lease_lock.lock();
            const state = self.runtime_lease_states.getPtr(lease.lease_id) orelse {
                self.runtime_lease_lock.unlock();
                _ = self.path_runtime_lease_release_duplicates.fetchAdd(1, .monotonic);
                return;
            };
            if (state.* == .release_pending) {
                self.runtime_lease_lock.unlock();
                _ = self.path_runtime_lease_release_duplicates.fetchAdd(1, .monotonic);
                return;
            }
            state.* = .release_pending;
            self.runtime_lease_lock.unlock();
        }
        if (!self.runtime_release_queue.push(lease)) {
            if (lease.lease_id != 0) {
                self.runtime_lease_lock.lock();
                if (self.runtime_lease_states.getPtr(lease.lease_id)) |state| state.* = .queued;
                self.runtime_lease_lock.unlock();
            }
            std.log.warn("App Runtime release queue full app_id={}", .{self.app_id});
        }
    }

    /// 仅用于 UDS 的背压槽。尚无法物化到 App SHM
    /// 投递队列的 completion 必须保持挂起，而不是在
    /// Engine 事件已被消费后被静默丢弃。
    pub fn deferCompletion(self: *AppContext, event: completion.Completion) void {
        _ = self.path_completion_deferred.fetchAdd(1, .monotonic);
        self.deferred_completion_lock.lock();
        defer self.deferred_completion_lock.unlock();
        if (self.deferred_completion == null and self.deferred_completion_count == 0) {
            self.deferred_completion = event;
            return;
        }
        if (self.deferred_completion_count < self.deferred_completion_backlog.len) {
            self.deferred_completion_backlog[self.deferred_completion_tail] = event;
            self.deferred_completion_tail = (self.deferred_completion_tail + 1) % self.deferred_completion_backlog.len;
            self.deferred_completion_count += 1;
            return;
        }
        // 积压已满。终态事件（.closed/.reset/.err）必须送达 app，
        // 否则 daemon 侧连接永远无法回收；丢弃它们会使该槽位滞留
        // （est_live 持续增长）。应淘汰最旧的非终态事件以腾出空间，
        // 而不是丢弃终态事件。
        if (event.typ == .closed or event.typ == .reset or event.typ == .err) {
            var evicted = false;
            var probe: usize = 0;
            while (probe < self.deferred_completion_count) : (probe += 1) {
                const slot_idx = (self.deferred_completion_head + probe) % self.deferred_completion_backlog.len;
                const e = self.deferred_completion_backlog[slot_idx];
                if (e.typ != .closed and e.typ != .reset and e.typ != .err) {
                    self.deferred_completion_backlog[slot_idx] = event;
                    evicted = true;
                    break;
                }
            }
            if (!evicted) {
                // 队列中全是终态事件：无法安全腾出空间。让该事件保持不可
                // 调度，但绝不覆盖终态事件——UDS worker 重试的源会在下一轮
                // 重新投递。
                std.log.warn("App Runtime completion backlog terminal-full app_id={} typ={any}", .{ self.app_id, event.typ });
            }
            return;
        }
        std.log.warn("App Runtime completion backlog full app_id={} typ={any}", .{ self.app_id, event.typ });
    }

    fn onRuntimeCompletion(user_data: *anyopaque, event: completion.Completion) void {
        const sink: *ShardCompletionSink = @ptrCast(@alignCast(user_data));
        const self = sink.ctx;
        const shard_index = sink.shard_index;
        std.log.debug("[ON_RUNTIME_COMPLETION] shard={} typ={any} conn={any}", .{ shard_index, event.typ, event.conn_id });
        // P1-1: 将事件类型计数在末尾批量合并为一次 fetchAdd，
        // 而不是每个 completion 事件做 2-3 次独立的原子 RMW。
        _ = self.path_completion_produced.fetchAdd(1, .monotonic);
        switch (event.typ) {
            .accept_ready => _ = self.path_event_accept_ready.fetchAdd(1, .monotonic),
            .connected => _ = self.path_event_connected.fetchAdd(1, .monotonic),
            .recv_ready => _ = self.path_event_recv_ready.fetchAdd(1, .monotonic),
            .send_ready => _ = self.path_event_send_ready.fetchAdd(1, .monotonic),
            .closed, .reset, .err => _ = self.path_event_terminal.fetchAdd(1, .monotonic),
            else => {},
        }
        if (event.typ == .recv_ready) {
            // 回调可能运行在 App worker 或 UDS/API 线程上。
            // 只有 App worker 才被允许对 App Engine 池执行 recv/clone。
            // 路由到属主分片的队列，使构建该连接的分片
            // 永不与另一 worker 争抢 socket 状态。
            if (self.pushShardRxEvent(shard_index, event)) {
                _ = self.path_recv_event_enqueued.fetchAdd(1, .monotonic);
            } else {
                _ = self.path_recv_event_dropped.fetchAdd(1, .monotonic);
            }
            self.wakeWorker(shard_index);
            if (self.app_opaque == null) self.wakeUds();
            return;
        }

        // P0-FASTPATH: 直通处理终端事件（.closed / .reset / .err）
        if (event.typ == .closed or event.typ == .reset or event.typ == .err) {
            if (self.app_opaque) |ptr| {
                const app: *App = @ptrCast(@alignCast(ptr));
                if (!app.stopping.load(.acquire) and !app.pool_closed) {
                    if (event.conn_id) |conn_id| {
                        const flags: u16 = if (event.typ == .closed)
                            zabi.ipc.ShmDescriptor.FLAG_FIN
                        else if (event.typ == .reset)
                            zabi.ipc.ShmDescriptor.FLAG_RST
                        else
                            zabi.ipc.ShmDescriptor.FLAG_ERR;

                        const desc = zabi.ipc.ShmDescriptor{
                            .conn_id = conn_id,
                            .buf_index = 0,
                            .offset = 0,
                            .len = 0,
                            .flags = flags,
                        };

                        // MPSC: 采用专属 Sub-Ring 并发写入 (SpinLock 有界保护)
                        switch (self.enqueueTerminalIfPendingDirectShm(shard_index, desc)) {
                            .queued => {
                                self.wakeWorker(shard_index);
                                return;
                            },
                            .no_pending => {
                                const push_res = app.shm_pool.rxPushShardDetailed(shard_index, desc);
                                if (push_res == .ok) {
                                    _ = self.path_delivery_committed.fetchAdd(1, .monotonic);
                                    var efd = app.runtimeRxEventFd(conn_id) orelse app.rx_efd;
                                    // Stage3-①: 共享通道 fd 替换为归属 worker 的 per-worker efd。
                                    if (efd == app.rx_efd) efd = app.rxEfdForShard(@as(usize, shard_index));
                                    if (efd != -1 and !uds_state.appDeliveryAwake(app, @as(usize, shard_index), efd)) {
                                        var val: u64 = 1;
                                        _ = std.os.linux.write(efd, @ptrCast(&val), @sizeOf(u64));
                                        _ = self.path_eventfd_ok.fetchAdd(1, .monotonic);
                                    }
                                    self.finalizeTerminalDescriptor(conn_id);
                                    return;
                                }
                                recordDirectShmPushFailure(push_res);
                            },
                            .full => {
                                _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
                            },
                        }
                    }
                }
            }
        }

        if (!self.completion_queue.push(event)) {
            self.deferCompletion(event);
            self.wakeUds();
            return;
        }
        _ = self.path_completion_primary_enqueued.fetchAdd(1, .monotonic);
        // UDS worker 排空 completion_queue 并针对 App listener
        // 状态合并 accept_ready。不要在此再入队
        // 第二条并行的 accept 通知。
        self.wakeUds();
    }

    pub const popPrimaryCompletion = app_context_drain_mod.popPrimaryCompletion;
    pub const popDeferredCompletion = app_context_drain_mod.popDeferredCompletion;
    pub const popRuntimeData = app_context_drain_mod.popRuntimeData;
    pub const runtimeRxEventDepth = app_context_drain_mod.runtimeRxEventDepth;
    pub const runtimeRxEventDepthForShard = app_context_drain_mod.runtimeRxEventDepthForShard;
    pub const pushShardRxEvent = app_context_drain_mod.pushShardRxEvent;
    pub const popRuntimeRxEventForShard = app_context_drain_mod.popRuntimeRxEventForShard;
    pub const beginRuntimeDataDelivery = app_context_drain_mod.beginRuntimeDataDelivery;
    pub const snapshotRuntimePacket = app_context_drain_mod.snapshotRuntimePacket;
    pub const drainRuntimeRxEventsDirectShm = app_context_rx_drain_mod.drainRuntimeRxEventsDirectShm;
    pub const drainRuntimeRxEvents = app_context_rx_drain_mod.drainRuntimeRxEvents;
};

fn initTestDirectShmApp(tmp: *std.testing.TmpDir, path_buf: []u8, ring_cap: u32) !App {
    const path = try std.fmt.bufPrint(path_buf, ".zig-cache/tmp/{s}/pool", .{tmp.sub_path});
    var app: App = undefined;
    app.rx_efd = -1;
    app.tx_efd = -1;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, ring_cap, true);
    app.has_shm_pool = true;
    app.stopping = std.atomic.Value(bool).init(false);
    app.pool_closed = false;
    app.runtime_conns_count = std.atomic.Value(usize).init(0);
    app.shard_direct_fd = -1;
    app.shard_direct_mapping = null;
    app.shard_direct_layout = null;
    return app;
}

test "app_context: shard pending direct SHM preserves bytes across ring full and orders FIN after data" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 801, 1000, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 801, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;

    // 完全填满分片 0 的子环。
    var filler_count: usize = 0;
    while (app.shm_pool.rxPushShardDetailed(0, .{
        .conn_id = 1,
        .buf_index = 0,
        .offset = 0,
        .len = 0,
        .flags = 0,
    }) == .ok) {
        filler_count += 1;
    }
    try std.testing.expect(filler_count > 0);

    // 将一个真实 TCP 载荷描述符暂存到分片 0 的 pending 队列。
    const buf_idx = app.shm_pool.allocBuffer().?;
    const payload = "hello-pending";
    const slice = app.shm_pool.getBufferSlice(buf_idx).?;
    @memcpy(slice[0..payload.len], payload);
    try std.testing.expect(ctx.pushShardPendingDirectShm(0, .{
        .conn_id = 42,
        .buf_index = buf_idx,
        .offset = 0,
        .len = payload.len,
        .flags = 0,
    }));

    // 当 pending 数据仍被阻塞时终态 FIN 到达：必须排在数据之后。
    AppContext.onRuntimeCompletion(&ctx.shard_completion_ctxs[0], .{
        .typ = .closed,
        .conn_id = 42,
    });

    // 环仍满 -> 排空进展为 0 并保留两项。
    try std.testing.expectEqual(@as(usize, 0), ctx.drainRuntimeRxEventsDirectShm(&app, 0, 8));
    try std.testing.expect(ctx.peekShardPendingDirectShm(0) != null);

    // 排空填充项使分片 0 有空间，然后排空 pending。
    for (0..filler_count) |_| {
        var filler: zabi.ipc.ShmDescriptor = undefined;
        try std.testing.expect(app.shm_pool.rxPop(&filler));
    }
    try std.testing.expectEqual(@as(usize, 2), ctx.drainRuntimeRxEventsDirectShm(&app, 0, 8));
    try std.testing.expect(ctx.peekShardPendingDirectShm(0) == null);

    var first: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(app.shm_pool.rxPop(&first));
    try std.testing.expectEqual(@as(u64, 42), first.conn_id);
    try std.testing.expectEqual(@as(u16, 0), first.flags);
    try std.testing.expectEqual(@as(u32, payload.len), first.len);
    try std.testing.expectEqualSlices(u8, payload, app.shm_pool.getBufferSlice(first.buf_index).?[0..first.len]);
    app.shm_pool.releaseBuffer(first.buf_index);

    var second: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(app.shm_pool.rxPop(&second));
    try std.testing.expectEqual(@as(u64, 42), second.conn_id);
    try std.testing.expectEqual(zabi.ipc.ShmDescriptor.FLAG_FIN, second.flags);
}

test "app_context: shard pending direct SHM counts lock contention separately and recovers" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 802, 1001, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 802, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;

    const buf_idx = app.shm_pool.allocBuffer().?;
    try std.testing.expect(ctx.pushShardPendingDirectShm(0, .{
        .conn_id = 77,
        .buf_index = buf_idx,
        .offset = 0,
        .len = 4,
        .flags = 0,
    }));

    const full_before = state_obs.counters.delivery_flush_shm_full.load(.acquire);
    const lock_before = state_obs.counters.delivery_flush_lock_contended.load(.acquire);

    // 模拟另一生产者持有分片 push 自旋锁。
    app.shm_pool.rx_sub_rings[0].push_lock.store(true, .release);
    try std.testing.expectEqual(@as(usize, 0), ctx.drainRuntimeRxEventsDirectShm(&app, 0, 8));
    app.shm_pool.rx_sub_rings[0].push_lock.store(false, .release);

    try std.testing.expectEqual(full_before, state_obs.counters.delivery_flush_shm_full.load(.acquire));
    try std.testing.expectEqual(lock_before + 1, state_obs.counters.delivery_flush_lock_contended.load(.acquire));

    // 争用清除后，保留的描述符被投递。
    try std.testing.expectEqual(@as(usize, 1), ctx.drainRuntimeRxEventsDirectShm(&app, 0, 8));
    var popped: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(app.shm_pool.rxPop(&popped));
    try std.testing.expectEqual(@as(u64, 77), popped.conn_id);
    try std.testing.expectEqual(buf_idx, popped.buf_index);
    app.shm_pool.releaseBuffer(popped.buf_index);
}

test "app_context: stopping or deinit releases shard pending direct SHM buffers" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 803, 1002, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 803, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;

    const buf_idx = app.shm_pool.allocBuffer().?;
    try std.testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[buf_idx].load(.acquire));
    try std.testing.expect(ctx.pushShardPendingDirectShm(0, .{
        .conn_id = 99,
        .buf_index = buf_idx,
        .offset = 0,
        .len = 8,
        .flags = 0,
    }));

    app.stopping.store(true, .release);
    try std.testing.expectEqual(@as(usize, 0), ctx.drainRuntimeRxEvents(0, 8));
    try std.testing.expect(ctx.peekShardPendingDirectShm(0) == null);
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_idx].load(.acquire));
}

test "app_context: shard RX buffer cache releases on stopping" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 804, 1003, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 804, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;

    const got = app.shm_pool.allocBufferBatch(ctx.rx_buf_cache[0][0..], false);
    try std.testing.expect(got > 0);
    ctx.rx_buf_cache_count[0] = got;
    var cached: [AppContext.SHARD_RX_BUF_CACHE_CAP]u32 = undefined;
    @memcpy(cached[0..got], ctx.rx_buf_cache[0][0..got]);

    app.stopping.store(true, .release);
    _ = ctx.drainRuntimeRxEvents(0, 8);
    try std.testing.expectEqual(@as(usize, 0), ctx.rx_buf_cache_count[0]);
    for (cached[0..got]) |buf_idx| {
        try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_idx].load(.acquire));
    }
}

test "app_context: deinit drains direct TX lane/pending before App unmaps region" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.shm_pool.header.lend_queue_count = 1;
    app.shm_pool.header.lend_queues[0].chunk_base = 1;
    app.shm_pool.header.lend_queues[0].chunk_count = 2;
    app.shm_pool.lendInitStack();
    const token0 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const token1 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const buf_a = app.shm_pool.allocBuffer() orelse return error.NoBuffer;
    const buf_b = app.shm_pool.allocBuffer() orelse return error.NoBuffer;

    const sd = zabi.shard_direct_shm;
    var attachment = try @import("../../ipc/uds/shard_direct_attach.zig").create(820, 7, 1, 1, 0, 4);
    const attachment_fd = attachment.fd;
    defer {
        std.posix.munmap(app.shard_direct_mapping.?);
        _ = std.os.linux.close(attachment_fd);
    }
    attachment.fd = -1; // 所有权转移给 app，避免 defer destroy 重复 munmap/close
    app.shard_direct_fd = attachment_fd;
    app.shard_direct_mapping = attachment.mapping;
    app.shard_direct_layout = attachment.layout;

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 820, 1020, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 820, runtime);
    ctx.app_opaque = &app;
    ctx.shard_direct_active.store(true, .release);
    const shard = &ctx.stack_runtime.app_shards[0];

    const lane = sd.laneControlPtr(attachment.mapping, attachment.layout, 0);
    const slot0 = sd.slotDescPtr(attachment.mapping, attachment.layout, 0, 0);
    slot0.* = .{
        .conn_id = 71,
        .buf_index = token0.chunk_idx,
        .generation = token0.generation,
        .len = 16,
        .worker_index = 0,
        .shard_index = 0,
        .flags = @intCast(zabi.ipc.ShmDescriptor.FLAG_LENT),
        .kind = @intFromEnum(sd.SubmitKind.lent_tx),
    };
    const slot1 = sd.slotDescPtr(attachment.mapping, attachment.layout, 0, 1);
    slot1.* = .{
        .conn_id = 72,
        .buf_index = buf_a,
        .len = 8,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(2, .release);
    shard.direct_tx_pending[0] = .{
        .active = true,
        .conn_id = 73,
        .buf_index = buf_b,
        .len = 8,
    };
    shard.direct_tx_pending[1] = .{
        .active = true,
        .conn_id = 74,
        .buf_index = token1.chunk_idx,
        .len = 16,
        .generation = token1.generation,
        .is_lent = true,
        .lent_queue = 0,
    };
    shard.direct_tx_pending_mask = 3;

    ctx.deinit();
    try std.testing.expectEqual(@as(u64, 2), lane.read_index.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_a].load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_b].load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    // region 仍映射且 fd 未在 AppContext.deinit 提前关闭（应由 App 生命周期解除）。
    try std.testing.expect(app.shard_direct_fd == attachment_fd);
    const header: *const sd.ShardDirectRegionHeader = @ptrCast(@alignCast(app.shard_direct_mapping.?.ptr));
    try std.testing.expectEqual(@as(u16, 820), header.app_id);
}
test "app_context: wakeWorker skips wake word while awake and signals sleeping target" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    app.app_id = 7;
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }

    var attachment = try @import("../../ipc/uds/shard_direct_attach.zig").create(830, 7, 1, 1, 0, 4);
    const attachment_fd = attachment.fd;
    defer {
        std.posix.munmap(app.shard_direct_mapping.?);
        _ = std.os.linux.close(attachment_fd);
    }
    attachment.fd = -1;
    app.shard_direct_fd = attachment_fd;
    app.shard_direct_mapping = attachment.mapping;
    app.shard_direct_layout = attachment.layout;

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 830, 1030, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 830, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;
    ctx.shard_direct_active.store(true, .release);

    const seq = ctx.directWakeSeq(0) orelse return error.TestUnexpectedResult;
    const claimed = ctx.directWakeClaimed(0) orelse return error.TestUnexpectedResult;
    ctx.wakeWorker(0);
    try std.testing.expectEqual(@as(u32, 0), seq.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), claimed.load(.acquire));

    ctx.worker_sleeping[0].store(true, .seq_cst);
    const wake_calls = test_worker_wake_calls;
    // 模拟上一睡眠周期迟到的认领；它不得抑制本周期真正的 WAKE 系统调用。
    claimed.store(1, .release);
    ctx.wakeWorker(0);
    try std.testing.expectEqual(@as(u32, 1), seq.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), claimed.load(.acquire));
    ctx.wakeWorker(0);
    try std.testing.expectEqual(@as(u32, 2), seq.load(.acquire));
    try std.testing.expectEqual(wake_calls + 2, test_worker_wake_calls);

    // 非 shard-direct 路径同样只在目标睡眠时推进私有唤醒序号。
    ctx.shard_direct_active.store(false, .release);
    ctx.worker_sleeping[0].store(false, .seq_cst);
    ctx.worker_wake_seq[0].store(0, .monotonic);
    ctx.wakeWorker(0);
    try std.testing.expectEqual(@as(u32, 0), ctx.worker_wake_seq[0].load(.acquire));
    ctx.worker_sleeping[0].store(true, .seq_cst);
    ctx.wakeWorker(0);
    try std.testing.expectEqual(@as(u32, 1), ctx.worker_wake_seq[0].load(.acquire));

    ctx.is_running.store(true, .release);
    runtime.app_shards[0].is_running.store(true, .release);
    try std.testing.expect(!ctx.workerWaitInvalidated(0, null));
    // 覆盖 worker 已选旧私有字、尚未登记或尚未 WAIT 的 attach 窗口。
    const private_observed = ctx.worker_wake_seq[0].load(.acquire);
    ctx.activateShardDirect();
    try std.testing.expect(ctx.worker_wake_seq[0].load(.acquire) != private_observed);
    try std.testing.expect(ctx.workerWaitInvalidated(0, null));
    try std.testing.expect(!ctx.workerWaitInvalidated(0, seq));
    // stop 可发生在登记/observed 之前；即使序号被吸收，level 谓词也必须阻止 WAIT。
    ctx.is_running.store(false, .release);
    try std.testing.expect(ctx.workerWaitInvalidated(0, seq));
    ctx.is_running.store(true, .release);
    runtime.app_shards[0].is_running.store(false, .release);
    try std.testing.expect(ctx.workerWaitInvalidated(0, seq));
    ctx.shard_direct_active.store(false, .release);
    try std.testing.expect(ctx.workerWaitInvalidated(0, null));
    ctx.is_running.store(false, .release);
}

test "app_context: attach and stop wake an actually blocked private or shared waiter" {
    const linux = std.os.linux;
    const Waiter = struct {
        word: *const anyopaque,
        is_private: bool,
        observed: u32,
        tid: std.atomic.Value(u32) = .init(0),
        result: usize = 0,

        fn run(self: *@This()) void {
            self.tid.store(@intCast(linux.gettid()), .release);
            const timeout = linux.timespec{ .sec = 3, .nsec = 0 };
            self.result = linux.futex(self.word, .{ .cmd = .WAIT, .private = self.is_private }, self.observed, .{ .timeout = &timeout }, null, 0);
        }

        fn nowNs() u64 {
            var ts: linux.timespec = undefined;
            if (linux.errno(linux.clock_gettime(.MONOTONIC, &ts)) != .SUCCESS) return 0;
            return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
        }

        fn waitBlocked(self: *@This()) !void {
            const start = nowNs();
            if (start == 0) return error.TestClockFailed;
            while (nowNs() -| start < 2 * std.time.ns_per_s) {
                const tid = self.tid.load(.acquire);
                if (tid != 0) {
                    var path_buf: [80]u8 = undefined;
                    const path = try std.fmt.bufPrintZ(&path_buf, "/proc/self/task/{d}/wchan", .{tid});
                    const fd = linux.open(path, .{ .ACCMODE = .RDONLY }, 0);
                    if (linux.errno(fd) == .SUCCESS) {
                        var buf: [128]u8 = undefined;
                        const n = linux.read(@intCast(fd), &buf, buf.len);
                        _ = linux.close(@intCast(fd));
                        if (linux.errno(n) == .SUCCESS and std.mem.indexOf(u8, buf[0..n], "futex") != null) return;
                    }
                }
                _ = linux.sched_yield();
            }
            return error.TestWaiterNotBlocked;
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var app = try initTestDirectShmApp(&tmp, &path_buf, 16);
    app.app_id = 7;
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    var attachment = try @import("../../ipc/uds/shard_direct_attach.zig").create(831, 7, 1, 1, 0, 4);
    const attachment_fd = attachment.fd;
    defer {
        std.posix.munmap(app.shard_direct_mapping.?);
        _ = linux.close(attachment_fd);
    }
    attachment.fd = -1;
    app.shard_direct_fd = attachment_fd;
    app.shard_direct_mapping = attachment.mapping;
    app.shard_direct_layout = attachment.layout;
    var cfg = config_access.get().*;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const runtime = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 831, 1031, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 831, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;
    ctx.spawned_thread_count = 1;
    defer ctx.spawned_thread_count = 0;

    for (0..3) |scenario| {
        ctx.is_running.store(true, .release);
        runtime.app_shards[0].is_running.store(true, .release);
        ctx.shard_direct_active.store(scenario == 2, .release);
        const selected = ctx.directWakeSeq(0);
        const word: *const anyopaque = if (selected) |seq| @ptrCast(&seq.raw) else @ptrCast(&ctx.worker_wake_seq[0].inner);
        const observed = if (selected) |seq| seq.load(.acquire) else ctx.worker_wake_seq[0].load(.acquire);
        var waiter = Waiter{ .word = word, .is_private = selected == null, .observed = observed };
        ctx.worker_sleeping[0].store(true, .seq_cst);
        const thread = try std.Thread.spawn(.{}, Waiter.run, .{&waiter});
        {
            defer thread.join();
            try waiter.waitBlocked();
            if (scenario == 0) {
                ctx.activateShardDirect();
            } else {
                if (scenario == 1) ctx.is_running.store(false, .release) else runtime.app_shards[0].is_running.store(false, .release);
                ctx.wakeAppWorkers();
            }
            // aggregate==0 仍必须唤醒；返回 1 证明不是仅序号变化或超时兜底。
            try std.testing.expectEqual(@as(usize, 1), test_worker_wake_result);
        }
        try std.testing.expectEqual(linux.E.SUCCESS, linux.errno(waiter.result));
        try std.testing.expect(ctx.workerWaitInvalidated(0, selected));
        ctx.worker_sleeping[0].store(false, .seq_cst);
    }
    ctx.is_running.store(false, .release);
}
