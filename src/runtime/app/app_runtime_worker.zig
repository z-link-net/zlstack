//! App 队列 owner 的 worker 执行与兼容适配逻辑。
const std = @import("std");
const config_mod = @import("../../config.zig");
const builtin = @import("builtin");
const types = @import("../../common/types.zig");
// 热路径 warn 统一限流（owner 入口失败在持续故障下会逐预算轮刷屏）。
const rate_log = @import("../../common/rate_limit_log.zig");
const config = @import("../../config.zig");
const config_types = @import("../../config_types.zig");
const session_mod = @import("../../core/session.zig");
const completion = @import("../../core/completion.zig");
const zabi = @import("zlstack_abi");
const stats_mod = @import("../../observability/stats.zig");
const zlink = @import("zlink");
const arp_mod = zlink.arp;
const ethernet = zlink.ethernet;
const buffer_mod = zlink.buffer;
const build_options = @import("build_options");
const flow_ctrl_mod = @import("../../backend/af_xdp/flow_ctrl.zig");
const mpsc_queue = @import("../core/mpsc_queue.zig");
const object_identity = @import("../core/object_identity.zig");
const __worker_physical_rx = @import("../worker/worker_physical_rx.zig");
const __worker_telemetry = @import("../worker/worker_telemetry.zig");
const __worker_completion = @import("../worker/worker_completion.zig");
const sched = @import("../worker/worker_sched.zig");
const dos_mapping = @import("../core/dos_mapping.zig");
const uds_state = @import("../../ipc/uds/state.zig");
const trace = @import("../../observability/trace.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const queue_runtime_mod = @import("app_io_lane.zig");
const owner_mailbox_mod = @import("../../io/owner_mailbox.zig");
const arp_preload = @import("../core/arp_preload.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const tx_owner_command = @import("../datapath/tx_owner_command.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const detached_reclaim = @import("../datapath/detached_reclaim_directory.zig");
const typed_tx_descriptor = @import("../../io/typed_tx_descriptor.zig");
const typed_tx_fair_scheduler = @import("../../io/typed_tx_fair_scheduler.zig");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const rx_batch_mod = @import("../datapath/rx_batch.zig");
const runtime_tx = @import("../core/runtime_tx.zig");
const physical_rx_reclaim = @import("../datapath/physical_rx_reclaim.zig");
const tx_egress = @import("../datapath/tx_egress.zig");
const rx_ingress = @import("../datapath/rx_ingress.zig");
const lent_tx_mod = @import("../datapath/lent_tx_queue.zig");
const lent_tx_accounting_mod = @import("../datapath/lent_tx_accounting.zig");
const worker_loop = @import("../worker/worker_loop.zig");
const lane_rx_stream = @import("../datapath/lane_rx_stream.zig");
const shard_gc_mod = @import("../core/shard_gc.zig");
const lane_tx_stream = @import("../datapath/lane_tx_stream.zig");
const adaptive_batch = @import("../core/adaptive_batch.zig");

const worker_util = @import("../worker/worker_util.zig");
const ingress_router_mod = @import("../datapath/ingress_router.zig");
const Mutex = @import("../../ipc/uds/app.zig").Mutex;

const idle_streak_threshold = worker_util.idle_streak_threshold;
pub const shouldReportPressure = rx_ingress.shouldReportPressure;
pub const boundedRxBatchLimit = rx_ingress.boundedRxBatchLimit;
pub const consumeRxBudget = rx_ingress.consumeRxBudget;

/// 回调 ABI 只收到 PacketBuf，因此 sidecar 指针从 free_ctx 加载。
/// 用终态 sidecar 销毁来串行化该加载。这是一段很短的入口临界区，
/// 而非 pool/reclaim 锁：所有物理变更仍在
/// QueueOwner 执行上下文中进行。
fn lockPhysicalRxCallbackEntry() void {
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
}

fn unlockPhysicalRxCallbackEntry() void {
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
}

const worker_stage = @import("../worker/worker_stage.zig");
pub const DrainState = worker_stage.DrainState;
pub const BUSY_THRESHOLD = worker_stage.BUSY_THRESHOLD;
pub const BUSY_DEGRADE_THRESHOLD = worker_stage.BUSY_DEGRADE_THRESHOLD;
pub const IDLE_THRESHOLD = worker_stage.IDLE_THRESHOLD;
pub const BUSY_POLL_US = worker_stage.BUSY_POLL_US;
pub const BUSY_POLL_ITERATIONS = worker_stage.BUSY_POLL_ITERATIONS;
pub const PWorkerStage = worker_stage.PWorkerStage;
pub const PW_LAT_STAGES = worker_stage.PW_LAT_STAGES;
pub const ShmFwdStage = worker_stage.ShmFwdStage;
pub const SHM_FWD_STAGES = worker_stage.SHM_FWD_STAGES;

pub const PhysicalRxReclaimState = physical_rx_reclaim.PhysicalRxReclaimState;
pub const PhysicalRxReclaim = physical_rx_reclaim.PhysicalRxReclaim;

pub const pending_conn_fifo_capacity: u32 = 4096;

pub const DrainHot = worker_stage.DrainHot;

pub const AppRuntimeWorker = struct {
    pub const TX_OWNER_COMMAND_CAPACITY: usize = 4096;
    const tx_owner_work = @import("../datapath/tx_owner_work.zig");
    pub const TxOwnerWorkKind = tx_owner_work.TxOwnerWorkKind;
    pub const TxOwnerWork = tx_owner_work.TxOwnerWork;
    queue_id: u32 align(64),
    queue_runtime: ?*queue_runtime_mod.AppIoLane = null,
    /// 借自 StackRuntime 父级。worker 绝不销毁该注册表；
    /// detached 记录必须比逻辑 lane teardown 存活更久。
    detached_tx_registry: ?*detached_tx_ledger.DetachedTxLedger = null,
    detached_reclaim_directory: ?*detached_reclaim.DetachedReclaimDirectory = null,
    worker_id: types.WorkerId,
    shard_idx: u16,
    shard_gc: shard_gc_mod.ShardGc = undefined,
    is_io_worker: bool = true,
    allocator: std.mem.Allocator = undefined,
    /// 配置注入 seam：init 时由调用方显式传入 `cfg` 快照（阶段 4 参数化），之后
    /// worker 及其叶子模块只读本字段；测试可注入自有配置，不再读进程级全局。
    cfg: config.Config = .{},
    /// 协议状态所有者。AppRuntimeWorker 仅作为现有调用方的兼容适配器，
    /// 执行正迁移到 Runtime lane。
    runtime_context: *runtime_context_mod.RuntimeContext = undefined,
    /// 供活路径测试使用的可选 router 接缝；未设置时生产环境
    /// 使用全局 StackRuntime router。
    route_router: ?*ingress_router_mod.IngressRouter = null,
    /// 队列本地 Runtime RX mailbox 的 claim 能力。
    rx_consumer_token: u64 = runtime_context_mod.RuntimeContext.RX_NO_CONSUMER,
    owns_runtime_context: bool = false,
    pending_frees: mpsc_queue.MpscQueue(?*zlink.buffer.PacketBuf) = undefined,
    /// owner 本地回收溢出，对应 physical_rx_overflow。
    /// 当 pending_frees 短暂满时（生产者也可能是正在从内联释放回调中
    /// 排空 pending_frees 的 QueueOwner 自身），缓冲区停泊在此，
    /// 而不是在它独自消费的单消费者队列上自旋。
    /// processPendingFreePacketsBudgeted 每轮都会把该环折回。
    /// 这里只保留指针型重试；owner 仍执行所有 pool/lease 变更，
    /// 并在 close 前排空。
    pending_frees_overflow: mpsc_queue.MpscQueue(?*zlink.buffer.PacketBuf) = undefined,
    /// 终态回调在物理 owner 之外被观察到的普通 RX 缓冲区。
    /// 只有 QueueOwner 会排空此队列并变更
    /// 其后备 pool。
    pending_physical_rx: mpsc_queue.MpscQueue(?*PhysicalRxReclaim) = undefined,
    /// 有界队列的紧急 owner 侧溢出。它只是
    /// 指针型重试列表；QueueOwner 仍执行所有 pool
    /// 变更，并在 teardown 前排空它。
    physical_rx_overflow: physical_rx_reclaim.PhysicalRxOverflowQueue = .{},
    /// 在 free_ctx 中携带本 worker 的 scratch RX 缓冲区的生命周期 pin。
    /// 当存在未完成的物理 reclaim 时，worker 不能被拆除。
    physical_rx_refs: std.atomic.Value(usize) = .init(0),
    /// 回调侧生命周期 pin。兼容调用方可能在 QueueOwner 认领终态
    /// 工作时已加载 sidecar，因此 worker 在其 retired sidecar
    /// 被销毁前
    /// 也要等待回调读者退出。
    physical_rx_callback_refs: std.atomic.Value(usize) = .init(0),
    /// 终态 sidecar 保留到 worker teardown。这能防止首次终态观察后
    /// QueueOwner 立刻释放的存储被迟到的重复回调解引用。
    /// witness 不匹配而被隔离的 sidecar 也保留在此，
    /// 但保持其 physical_rx_refs pin，
    /// 使 teardown 无法静默丢弃其 reclaim
    /// 义务。
    physical_rx_retired_lock: Mutex = .{},
    physical_rx_retired: ?*PhysicalRxReclaim = null,
    engine: ?*zlink.Engine = null,
    /// 仅当此物理队列观察到显式的 Pending TX 包（已从 engine 排空
    /// 但尚未发往后端）时才为 true。在下一次 flushEngineTx 调用时
    /// 重试，使 AF_XDP TX 环拥塞时包绝不会被静默丢弃。
    /// 大小匹配 GLOBAL_BATCH_SIZE 以处理最坏情况的
    /// 部分发送。
    pending_tx: [config.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined,
    pending_tx_count: usize = 0,
    /// 无法进入目标 owner mailbox 或完成部分后端发送的 typed TX
    /// envelope。在 QueueOwner 重试或显式回收之前，lease 与绑定
    /// 能力保持附着。
    pending_tx_envelopes: [config.GLOBAL_BATCH_SIZE]tx_envelope.TxEnvelope = undefined,
    pending_tx_envelope_count: usize = 0,
    /// FIFO 环形头：出队 O(1)，避免每次 pop 都 memmove 整个待重试数组。
    pending_tx_envelope_head: usize = 0,
    /// QueueOwner flush 快路径的无锁正提示。计数在
    /// pending_tx_envelope_lock 下仍是权威；该提示
    /// 仅用于在不取该锁的情况下证明队列为空。
    pending_tx_envelope_hint: std.atomic.Value(usize) = .init(0),
    pending_tx_envelope_lock: Mutex = .{},
    shared_net_cache: ?*const @import("../../shared/net_cache.zig").SharedNetCache = null,
    shared_flow_cache: ?*@import("../../shared/flow_cache.zig").SharedFlowCache = null,
    flow_lookup_ctx: ?sched.FlowLookupCtx = null,
    shared_session_table: ?*const @import("../../shared/session_table.zig").SharedSessionTable = null,
    session_lookup_ctx: ?sched.SessionLookupCtx = null,
    tx_agg_queue: owner_mailbox_mod.OwnerMailbox(tx_envelope.TxEnvelope) = undefined,
    tx_owner_commands: owner_mailbox_mod.OwnerMailbox(TxOwnerWork) = undefined,
    tx_agg_enqueued: std.atomic.Value(usize) = .init(0),
    tx_agg_dequeued: std.atomic.Value(usize) = .init(0),
    /// P7 纯值 descriptor 路径。QueueOwner 在代际校验后分配物理
    /// PacketBuf；该 mailbox 不携带指针。
    app_tx_descriptor_mailbox: typed_tx_descriptor.Mailbox = undefined,
    /// QueueOwner 本地的 per-App 字节轮转暂存。生产者仍写入上面的 MPSC
    /// mailbox，只有 owner 线程访问该调度器的待发描述符和 deficit。
    app_tx_fair_scheduler: typed_tx_fair_scheduler.Scheduler = undefined,
    app_tx_stale_drops: std.atomic.Value(u64) = .init(0),
    app_tx_alloc_drops: std.atomic.Value(u64) = .init(0),
    app_tx_ring_drops: std.atomic.Value(u64) = .init(0),
    app_tx_descriptor_drained: std.atomic.Value(u64) = .init(0),
    app_tx_descriptor_bytes: std.atomic.Value(u64) = .init(0),
    app_tx_descriptor_drops: std.atomic.Value(u64) = .init(0),
    /// 借出 TX 统计。
    app_lent_drained: std.atomic.Value(u64) = .init(0),
    app_lent_bytes: std.atomic.Value(u64) = .init(0),
    app_lent_ring_drops: std.atomic.Value(u64) = .init(0),
    app_lent_invalid_drops: std.atomic.Value(u64) = .init(0),
    /// D4.7 物理 lent TX 在途帧/字节与提交→DMA 完成延迟。
    lent_tx_accounting: lent_tx_accounting_mod.LentTxAccounting = .{},
    sessions: *session_mod.SessionTable = undefined,
    app_tx_descriptor_scratch: []typed_tx_descriptor.TypedTxDescriptor = &.{},
    rx_deferred_scratch: []descriptor.PacketDescriptor = &.{},
    /// 直接 UMEM 借出 TX 投递队列。AppShard worker（或 UDS drain）
    /// 构建好借出 chunk 帧后投递；queue-0 owner 直接把 chunk 提交到 engine TX
    /// ring（is_inside 零拷贝直提），completion 时归还 App 的 SHM lend 栈。
    app_lent_mailbox: lent_tx_mod.LentTxMailbox = undefined,
    // P0-3：65536 → 4096。每项 8B；65536 项 = 每个 worker 512KB，
    // 过大。4096 已足够，因为 pending accept FIFO 只是 SYN 到 accept
    // 之间的瞬态缓冲；5 万并发连接时 accept 速率受处理 worker 速度
    // 限制，而非 FIFO 深度。
    // 每个 worker 实例省约 504KB。
    pending_conn_fifo_ids: [pending_conn_fifo_capacity]u64 = [_]u64{0} ** pending_conn_fifo_capacity,
    pending_conn_fifo_listeners: [pending_conn_fifo_capacity]u64 = [_]u64{0} ** pending_conn_fifo_capacity,
    pending_conn_fifo_head: u32 = 0,
    pending_conn_fifo_tail: u32 = 0,
    pending_conn_fifo_count: u32 = 0,
    load: usize = 0,
    handoff_in: usize = 0,
    handoff_out: usize = 0,
    rx_scratch_bufs: [512][2048]u8 = undefined,
    rx_scratch_slices: [512][]u8 = undefined,
    rx_batch: rx_batch_mod.RxBatch = undefined,
    /// mailbox 满的回滚压力保留为计数器，使运行时快照仍具权威性，
    /// 但告警 I/O 会采样限流。
    typed_rx_rollback_pressure: usize = 0,
    rx_packets: [config.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined,
    rx_raw: [config.GLOBAL_BATCH_SIZE]*anyopaque = undefined,
    rx_out_lens: [config.GLOBAL_BATCH_SIZE]usize = undefined,
    tx_packets: [config.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined,
    tx_raw: [config.GLOBAL_BATCH_SIZE]*anyopaque = undefined,
    tx_slices: [config.GLOBAL_BATCH_SIZE][]const u8 = undefined,
    no_progress_prev: sched.NoProgressSnapshot = .{},
    no_progress_streak: u32 = 0,
    no_progress_last_log_ns: u64 = 0,
    tx_flush_poll_tick: u32 = 0,
    completion_poll_tick: u32 = 0,
    wait_on_call_count: u32 = 0,
    probe_update_tick: u32 = 0,
    stats_sample_tick: u32 = 0,
    drain_hot: DrainHot align(64) = .{},
    /// §12.65 热循环读取的 config 标量镜像（单 cache line）。
    cfg_hot: worker_stage.CfgHot align(64) = .{},
    adaptive_tuner: adaptive_batch.AdaptiveBatchTuner = adaptive_batch.AdaptiveBatchTuner.init(64, 4096, 0.2),
    last_flow_expire_ns: u64 = 0,
    /// 最近一次 XSK 健康检查时间（IO worker 1s 节流）。
    last_xsk_health_ns: u64 = 0,
    // NAPI 状态机观察指标
    drain_state_busy_count: u64 = 0,
    drain_state_idle_count: u64 = 0,
    busy_poll_loops: u64 = 0,
    /// per-shard pipeline 计数器批次。本地累积增量并周期性
    /// 冲刷到共享原子计数器，
    /// 在 5000 rps 下消除约 45 000 次/s 的 cache-bouncing 原子 RMW。
    /// §12.63: align(64)——热组/罕见组按 cache line 分块（见
    /// pipeline_counter_batch.zig），每轮 flush 只读热行。
    pc_batch: PipelineCounterBatch align(64) = .{},
    /// §12.63: align(64)——每轮 +1 的 poll_calls/backend_rx_calls/
    /// zlink_ingest_calls 同处第一条 cache line。
    shard_stage_stats: stats_mod.StageStatsPlain align(64) = .{},
    shard_batch_stats: stats_mod.BatchStatsPlain = .{},
    shard_zlink_probe: stats_mod.ZlinkProbePlain = .{},
    // Processing Worker 各阶段延迟直方图——用于定位 CPU 热点
    // 每个直方图 128 桶混合设计，约 1KB；7 个阶段约 7KB/shard
    pworker_lat: [PW_LAT_STAGES]trace.LatencyHistogram = [_]trace.LatencyHistogram{.{}} ** PW_LAT_STAGES,
    // forwardShmTraffic 内部子操作延迟直方图——拆分 IPC 热点
    // 5 个子操作各 128 桶，约 5KB/shard
    shm_fwd_lat: [SHM_FWD_STAGES]trace.LatencyHistogram = [_]trace.LatencyHistogram{.{}} ** SHM_FWD_STAGES,
    zlink_events: [config.GLOBAL_BATCH_SIZE]zlink.Event = undefined,
    stack_comps: [config.GLOBAL_BATCH_SIZE]completion.Completion = undefined,

    pub fn init(self: *AppRuntimeWorker, allocator: std.mem.Allocator, queue_id: u32, worker_id: types.WorkerId, cfg: *const config_mod.Config) !void {
        self.allocator = allocator;
        self.queue_id = queue_id;
        self.worker_id = worker_id;
        const context = try allocator.create(runtime_context_mod.RuntimeContext);
        context.* = runtime_context_mod.RuntimeContext.init(allocator, @as(u32, queue_id)) catch |err| {
            allocator.destroy(context);
            return err;
        };
        self.initWithContext(allocator, queue_id, worker_id, context, cfg) catch |err| {
            context.deinit();
            allocator.destroy(context);
            return err;
        };
        self.owns_runtime_context = true;
    }

    pub fn initWithContext(
        self: *AppRuntimeWorker,
        allocator: std.mem.Allocator,
        queue_id: u32,
        worker_id: types.WorkerId,
        context: *runtime_context_mod.RuntimeContext,
        cfg: *const config_mod.Config,
    ) !void {
        return self.initWithContextAndDetachedRegistry(
            allocator,
            queue_id,
            worker_id,
            context,
            null,
            cfg,
        );
    }

    /// 用从 StackRuntime 借来的注册表初始化该 Queue Owner。
    /// 任何 detached 记录都不存储 worker 或 lane 指针。
    pub fn initWithContextAndDetachedRegistry(
        self: *AppRuntimeWorker,
        allocator: std.mem.Allocator,
        queue_id: u32,
        worker_id: types.WorkerId,
        context: *runtime_context_mod.RuntimeContext,
        detached_registry: ?*detached_tx_ledger.DetachedTxLedger,
        cfg: *const config_mod.Config,
    ) !void {
        return self.initWithContextDetachedRegistryAndReclaimDirectory(
            allocator,
            queue_id,
            worker_id,
            context,
            detached_registry,
            null,
            cfg,
        );
    }

    pub fn initWithContextDetachedRegistryAndReclaimDirectory(
        self: *AppRuntimeWorker,
        allocator: std.mem.Allocator,
        queue_id: u32,
        worker_id: types.WorkerId,
        context: *runtime_context_mod.RuntimeContext,
        detached_registry: ?*detached_tx_ledger.DetachedTxLedger,
        reclaim_directory: ?*detached_reclaim.DetachedReclaimDirectory,
        cfg: *const config_mod.Config,
    ) !void {
        self.cfg = cfg.*;
        self.cfg_hot = worker_stage.cfgHotFrom(cfg);
        self.runtime_context = context;
        self.owns_runtime_context = false;
        self.allocator = allocator;
        self.queue_id = queue_id;
        self.worker_id = worker_id;
        self.sessions = &context.sessions;
        self.shard_gc = shard_gc_mod.ShardGc.init(@intCast(self.shard_idx));
        const queue_runtime = try allocator.create(queue_runtime_mod.AppIoLane);
        var queue_runtime_initialized = false;
        errdefer if (!queue_runtime_initialized) allocator.destroy(queue_runtime);
        try queue_runtime.initWithRuntimeDetachedRegistryAndReclaimDirectory(
            context.app_handle,
            queue_id,
            worker_id,
            detached_registry,
            reclaim_directory,
        );
        queue_runtime_initialized = true;
        queue_runtime.bindOwnerRxOwnerHot(&context.exec_hot.rx_owner_pending);
        queue_runtime.bindOwnerBindingStampHot(&context.exec_hot.binding_stamp_mirror);
        context.exec_hot.binding_stamp_mirror.store(queue_runtime.bindingCapabilityStamp(), .release);
        self.queue_runtime = queue_runtime;
        errdefer {
            self.queue_runtime = null;
            queue_runtime.deinitDistributor(allocator);
            allocator.destroy(queue_runtime);
        }
        self.detached_tx_registry = detached_registry;
        self.detached_reclaim_directory = reclaim_directory;
        self.rx_batch = try rx_batch_mod.RxBatch.init(allocator, config.GLOBAL_BATCH_SIZE);
        errdefer self.rx_batch.deinit();
        const deferred_cap = @max(self.cfg.rx_ingress_deferred_capacity, 64);
        self.rx_deferred_scratch = allocator.alloc(descriptor.PacketDescriptor, deferred_cap) catch &.{};
        errdefer if (self.rx_deferred_scratch.len > 0) allocator.free(self.rx_deferred_scratch);
        context.bindIngressLane(&queue_runtime.ingress);
        self.shard_idx = 0;
        // AppRuntimeWorker 存储在生产引导中以 alignedAlloc 分配，
        // 因此声明默认值不会被应用。
        // 此非拥有接缝必须在 worker 进入 expireIngressFlows() 前
        // 显式清零；否则毒化字节可能
        // 被误当作 IngressRouter 指针。
        self.route_router = null;
        self.engine = null;
        self.shared_net_cache = null;
        self.shared_flow_cache = null;
        self.flow_lookup_ctx = null;
        self.shared_session_table = null;
        self.session_lookup_ctx = null;
        // 生产 worker 从对齐的原始存储分配，因此声明默认值
        // 不会被应用。保持周期性 Router 与兼容投影过期从
        // 首次 drive 起即已启用。
        self.last_flow_expire_ns = 0;
        context.exec_hot.tx_binding_stamp = std.math.maxInt(u64);
        // P2-MEM 2026-09-14：TxEnvelope≈8376B、TxOwnerWork≈9470B，因此 65536 容量队列
        // 每个 AppRuntimeWorker 消耗 524MB+606MB（×4 = 4.5GB！）。4096 时为每 worker 34+38MB
        // （共 288MB），足敷任何实际 TX 突发深度。
        self.tx_agg_queue = try owner_mailbox_mod.OwnerMailbox(tx_envelope.TxEnvelope).init(allocator, queue_id, worker_id, 4096);
        errdefer self.tx_agg_queue.deinit(allocator);
        self.tx_agg_queue.setBindingCapability(queue_runtime.bindingCapability());
        self.tx_owner_commands = try owner_mailbox_mod.OwnerMailbox(TxOwnerWork).init(
            allocator,
            queue_id,
            worker_id,
            TX_OWNER_COMMAND_CAPACITY,
        );
        errdefer self.tx_owner_commands.deinit(allocator);
        self.tx_owner_commands.setBindingCapability(queue_runtime.bindingCapability());
        context.bindTxLane(&self.tx_agg_queue);
        self.app_tx_descriptor_mailbox = try typed_tx_descriptor.Mailbox.initWithCapacity(allocator, self.cfg.app_tx_mailbox_capacity);
        errdefer self.app_tx_descriptor_mailbox.deinit(allocator);
        self.app_tx_fair_scheduler = try typed_tx_fair_scheduler.Scheduler.initWithConfig(
            allocator,
            self.cfg.app_tx_mailbox_capacity,
            .{
                .quantum_bytes = self.cfg.app_tx_quantum_bytes,
                .deficit_cap_bytes = self.cfg.app_tx_deficit_cap_bytes,
                .max_burst_bytes = self.cfg.app_tx_max_burst_bytes,
                .default_weight = self.cfg.app_tx_default_weight,
            },
        );
        errdefer self.app_tx_fair_scheduler.deinit();
        self.app_tx_descriptor_scratch = try allocator.alloc(typed_tx_descriptor.TypedTxDescriptor, 128);
        errdefer allocator.free(self.app_tx_descriptor_scratch);
        self.app_lent_mailbox = try lent_tx_mod.LentTxMailbox.initWithCapacity(allocator, self.cfg.lent_tx_mailbox_capacity);
        errdefer self.app_lent_mailbox.deinit(allocator);
        self.pending_frees = try mpsc_queue.MpscQueue(?*zlink.buffer.PacketBuf).init(allocator, 16384);
        errdefer self.pending_frees.deinit(allocator);
        self.pending_frees_overflow = try mpsc_queue.MpscQueue(?*zlink.buffer.PacketBuf).init(allocator, 16384);
        errdefer self.pending_frees_overflow.deinit(allocator);
        self.pending_physical_rx = try mpsc_queue.MpscQueue(?*PhysicalRxReclaim).init(allocator, 16384);
        errdefer self.pending_physical_rx.deinit(allocator);
        self.physical_rx_overflow = .{};
        self.physical_rx_refs.store(0, .release);
        self.physical_rx_callback_refs.store(0, .release);
        self.physical_rx_retired_lock = .{};
        self.physical_rx_retired = null;
        self.pending_conn_fifo_head = 0;
        self.pending_conn_fifo_tail = 0;
        self.pending_conn_fifo_count = 0;
        // 显式零初始化 pworker_lat 直方图（alignedAlloc 返回未初始化内存）
        self.pworker_lat = [_]trace.LatencyHistogram{.{}} ** PW_LAT_STAGES;
        // 显式零初始化 shm_fwd_lat 直方图
        self.shm_fwd_lat = [_]trace.LatencyHistogram{.{}} ** SHM_FWD_STAGES;
        self.load = 0;
        self.handoff_in = 0;
        self.handoff_out = 0;
        self.no_progress_prev = .{};
        self.no_progress_streak = 0;
        self.no_progress_last_log_ns = 0;
        self.tx_flush_poll_tick = 0;
        self.completion_poll_tick = 0;
        self.probe_update_tick = 0;
        self.stats_sample_tick = 0;
        self.drain_hot.idle_streak = 0;
        self.drain_hot.drain_state = .active;
        self.drain_hot.consecutive_empty = 0;
        self.drain_hot.consecutive_nonempty = 0;
        self.drain_state_busy_count = 0;
        self.drain_state_idle_count = 0;
        self.busy_poll_loops = 0;
        self.pc_batch = .{};
        self.pending_tx_count = 0;
        self.pending_tx_envelope_count = 0;
        self.pending_tx_envelope_head = 0;
        self.pending_tx_envelope_hint = .init(0);
        context.exec_hot.pending_tx_retry.store(false, .release);
        self.pending_tx_envelope_lock = .{};
        self.tx_agg_enqueued = .init(0);
        self.tx_agg_dequeued = .init(0);
        self.app_tx_stale_drops = .init(0);
        self.app_tx_alloc_drops = .init(0);
        self.app_tx_ring_drops = .init(0);
        self.app_tx_descriptor_drained = .init(0);
        self.app_tx_descriptor_bytes = .init(0);
        self.app_tx_descriptor_drops = .init(0);
        self.app_lent_drained = .init(0);
        self.app_lent_bytes = .init(0);
        self.app_lent_ring_drops = .init(0);
        self.app_lent_invalid_drops = .init(0);
        self.lent_tx_accounting = .{};
        self.shard_stage_stats = .{};
        self.shard_batch_stats = .{};
        self.shard_zlink_probe = .{};
        self.drain_hot.idle_streak = 0;
        self.drain_hot.last_rx_count = 0;
        self.drain_hot.last_queue_depth = 0;
        self.adaptive_tuner = adaptive_batch.AdaptiveBatchTuner.init(
            self.cfg.adaptive_min_budget,
            self.cfg.adaptive_max_budget,
            self.cfg.adaptive_ewma_alpha,
        );

        for (&self.rx_scratch_slices, 0..) |*s, i| s.* = self.rx_scratch_bufs[i][0..];
        self.rx_consumer_token = try context.claimRxConsumer(self.rxConsumerId());
    }

    pub fn rxConsumerId(self: *const AppRuntimeWorker) u64 {
        return runtime_context_mod.RuntimeContext.queueRxConsumerId(self.worker_id);
    }

    pub fn rxConsumerToken(self: *const AppRuntimeWorker) u64 {
        return self.rx_consumer_token;
    }

    pub fn claimRxConsumer(self: *AppRuntimeWorker) !void {
        if (self.rx_consumer_token == runtime_context_mod.RuntimeContext.RX_NO_CONSUMER) {
            self.rx_consumer_token = try self.runtime_context.claimRxConsumer(self.rxConsumerId());
        }
    }

    pub fn releaseRxConsumer(self: *AppRuntimeWorker) !void {
        try self.runtime_context.releaseRxConsumer(self.rx_consumer_token);
        self.rx_consumer_token = runtime_context_mod.RuntimeContext.RX_NO_CONSUMER;
    }

    pub fn teardownReady(self: *AppRuntimeWorker) bool {
        if (self.detached_tx_registry) |registry| {
            if (registry.activeCount() != 0) return false;
        }
        if (self.tx_owner_commands.depth() != 0 or
            self.tx_agg_queue.depth() != 0 or
            self.runtime_context.txDepth() != 0 or
            self.pending_tx_count != 0 or
            self.pending_tx_envelope_count != 0 or
            self.pending_frees_overflow.len() != 0 or
            self.pending_physical_rx.len() != 0 or
            !self.physicalRxOverflowEmpty() or
            self.physical_rx_refs.load(.acquire) != 0 or
            self.physical_rx_callback_refs.load(.acquire) != 0)
            return false;
        if (self.queue_runtime) |queue_runtime| {
            if (!queue_runtime.teardownReady()) return false;
        }
        return true;
    }

    pub fn deinit(self: *AppRuntimeWorker) bool {
        // StackRuntime 关停会在销毁 shard 之前 join IO worker。
        // 先关闭 typed 生产者；只有越过该生产者屏障后，
        // queue worker 才能清除残留 envelope 并释放其能力。
        // 在排空任何保留 envelope 之前吊销 TX 准入。
        // 已关闭的物理 lane 不得继续接受拷贝来的旧能力。
        self.runtime_context.revokeTxBinding();
        self.runtime_context.stopRxProducers();
        var mailbox_drained = false;
        while (!mailbox_drained) {
            var discard_succeeded = true;
            var retry_mailbox = false;
            _ = self.runtime_context.discardRxMailbox(self.rx_consumer_token) catch |err| {
                discard_succeeded = false;
                if (err == error.RxMailboxResidualFull) {
                    retry_mailbox = true;
                } else {
                    std.log.warn("AppRuntimeWorker RX mailbox teardown owner mismatch queue={} err={}", .{ self.queue_id, err });
                    break;
                }
            };
            if (discard_succeeded) mailbox_drained = true;
            if (self.runtime_context.rxDiscardResidualCount() != 0) {
                if (self.queue_runtime) |queue_runtime| {
                    var residual_reclaim_failed = false;
                    while (self.runtime_context.peekRxDiscardResidual()) |envelope| {
                        // 终态回收是 owner 本地的。此处不要用 abort-and-
                        // requeue：teardown 不得在
                        // PacketBuf 已释放后仍在 ingress 留下 descriptor。
                        queue_runtime.reclaimRxHandoff(self.worker_id, &envelope) catch |err| {
                            std.log.warn("AppRuntimeWorker RX residual owner reclaim failed queue={} err={}", .{ self.queue_id, err });
                            residual_reclaim_failed = true;
                            break;
                        };
                        _ = self.runtime_context.popRxDiscardResidual();
                    }
                    if (residual_reclaim_failed) break;
                } else {
                    std.log.warn("AppRuntimeWorker RX mailbox residual has no source owner queue={}", .{self.queue_id});
                    break;
                }
            }
            if (!mailbox_drained and self.runtime_context.rxDiscardResidualCount() == 0 and !retry_mailbox) break;
        }
        if (self.queue_runtime) |queue_runtime| {
            // App teardown 残留可能在 App 对象消失后留在源 pending
            // 账本中。在销毁 AppIoLane 存储之前，于 owner 上回收这些
            // lease。恢复可能发布物理 reclaim 工作，因此要在排空
            // 陈旧 RX 命令之前执行它；后者在 teardown 期间
            // 不得重排任何 lease。
            _ = queue_runtime.recoverAfterRuntimeCrash(self.worker_id) catch |err| {
                std.log.warn("AppRuntimeWorker RX pending owner recovery failed queue={} err={}", .{ self.queue_id, err });
            };

            // 失败的 AppRuntime 可能在 QueueOwner mailbox 留下纯值 RX
            // owner 命令。在有界轮次内消费它们，使 teardown 能推进
            // 而不削弱 teardownReady 的 fail-closed 所有权检查。
            // 命令被回收时物理回调可能入队
            // sidecar，因此每一轮排空
            // 前后都要处理 owner 本地释放队列。
            var rx_owner_remaining: usize =
                queue_runtime_mod.AppIoLane.RxOwnerCommandCapacity + queue_runtime_mod.AppIoLane.RxHandoffLedger;
            while (rx_owner_remaining > 0) {
                self.processPendingFreePackets();
                const rx_owner_batch = @min(@max(@as(usize, 1), self.cfg.worker_budget), rx_owner_remaining);
                const drained = queue_runtime.drainRxOwnerCommands(self.worker_id, rx_owner_batch) catch |err| {
                    std.log.warn("AppRuntimeWorker RX owner teardown drain failed queue={} err={}", .{ self.queue_id, err });
                    break;
                };
                self.processPendingFreePackets();
                if (drained == 0) break;
                rx_owner_remaining -= @min(drained, rx_owner_remaining);
            }
        } else {
            // 即使兼容 lane 已分离，也要保持物理队列
            // owner 本地。
            self.processPendingFreePackets();
        }
        var tx_owner_remaining: usize = TX_OWNER_COMMAND_CAPACITY;
        while (tx_owner_remaining > 0) {
            const drained = self.drainTxOwnerCommands(self.cfg.worker_budget) catch |err| {
                std.log.warn("AppRuntimeWorker TX owner teardown drain failed queue={} err={}", .{ self.queue_id, err });
                break;
            };
            if (drained == 0) break;
            tx_owner_remaining -= @min(drained, tx_owner_remaining);
        }
        if (self.purgePendingEngineTx() != 0) {
            std.log.warn("AppRuntimeWorker reclaimed unsent engine TX during teardown queue={}", .{self.queue_id});
        }
        if (!self.teardownReady()) {
            std.log.err("AppRuntimeWorker teardown deferred queue={} while detached or owner state remains active", .{self.queue_id});
            return false;
        }
        _ = self.runtime_context.releaseRxConsumer(self.rx_consumer_token) catch |err| {
            std.log.warn("AppRuntimeWorker RX mailbox owner release failed queue={} err={}", .{ self.queue_id, err });
        };
        self.rx_consumer_token = runtime_context_mod.RuntimeContext.RX_NO_CONSUMER;
        self.destroyRetiredPhysicalRx();
        self.pending_frees.deinit(self.allocator);
        self.pending_frees_overflow.deinit(self.allocator);
        self.pending_physical_rx.deinit(self.allocator);
        self.tx_owner_commands.deinit(self.allocator);
        self.tx_agg_queue.deinit(self.allocator);
        while (self.app_tx_fair_scheduler.pop()) |item| {
            if (item.packet) |packet| {
                if (packet.free_cb) |cb| cb(packet);
            }
        }
        self.app_tx_fair_scheduler.deinit();
        self.app_tx_descriptor_mailbox.deinit(self.allocator);
        if (self.app_tx_descriptor_scratch.len > 0) self.allocator.free(self.app_tx_descriptor_scratch);
        if (self.rx_deferred_scratch.len > 0) self.allocator.free(self.rx_deferred_scratch);
        self.app_lent_mailbox.deinit(self.allocator);
        self.rx_batch.deinit();
        if (self.queue_runtime) |queue_runtime| {
            queue_runtime.deinitDistributor(self.allocator);
            self.allocator.destroy(queue_runtime);
        }
        if (self.owns_runtime_context) {
            self.runtime_context.deinit();
            self.allocator.destroy(self.runtime_context);
        }
        execution_paths.recordTeardown();
        return true;
    }

    /// 协议访问经由 RuntimeContext 边界路由。
    /// 遗留字段仅为与旧控制路径兼容而保留。
    pub fn protocolEngine(self: *AppRuntimeWorker) ?*zlink.Engine {
        return self.runtime_context.protocolEngine();
    }

    pub fn sessionTable(self: *AppRuntimeWorker) *session_mod.SessionTable {
        return self.runtime_context.sessionTable();
    }

    const detachedBindingCapability = @import("app_runtime_worker_detached_terminal.zig").detachedBindingCapability;

    fn setTerminalIdentity(work: *TxOwnerWork, handle: detached_tx_ledger.DetachedTxHandle, receipt: detached_tx_ledger.TerminalReceipt) void {
        tx_egress.setTerminalIdentity(work, handle, receipt);
    }

    fn handleFromWork(work: TxOwnerWork) detached_tx_ledger.DetachedTxHandle {
        return tx_egress.handleFromWork(work);
    }

    fn receiptFromWork(work: TxOwnerWork) detached_tx_ledger.TerminalReceipt {
        return tx_egress.receiptFromWork(work);
    }

    fn terminalWork(command: tx_owner_command.TxOwnerCommand, packet: ?*zlink.buffer.PacketBuf) TxOwnerWork {
        return tx_egress.terminalWork(command, packet);
    }

    pub fn enqueueTxOwnerWork(
        self: *AppRuntimeWorker,
        command: tx_owner_command.TxOwnerCommand,
        packet: *zlink.buffer.PacketBuf,
    ) bool {
        return tx_egress.enqueueTxOwnerWork(self, command, packet);
    }

    /// 无指针恢复命令。物理 QueueOwner 仅通过
    /// runtime 持有的 reclaim 目录解析其 PacketBuf。
    pub fn enqueueTxOwnerWorkOptional(
        self: *AppRuntimeWorker,
        command: tx_owner_command.TxOwnerCommand,
        packet: ?*zlink.buffer.PacketBuf,
    ) bool {
        return tx_egress.enqueueTxOwnerWorkOptional(self, command, packet);
    }

    fn requeueTxOwnerWork(self: *AppRuntimeWorker, work: TxOwnerWork) bool {
        return tx_egress.requeueTxOwnerWork(self, work);
    }

    fn releaseCallbackPin(self: *AppRuntimeWorker, work: TxOwnerWork) void {
        tx_egress.releaseCallbackPin(self, work);
    }

    pub fn enqueueSourceDetach(
        self: *AppRuntimeWorker,
        item: @import("../../dispatch/descriptor_dispatch.zig").PacketDescriptor,
        physical_queue: detached_tx_ledger.ObjectIdentity,
        packet: *zlink.buffer.PacketBuf,
    ) bool {
        return tx_egress.enqueueSourceDetach(self, item, physical_queue, packet);
    }

    pub fn enqueueSourceComplete(self: *AppRuntimeWorker, packet: *zlink.buffer.PacketBuf) bool {
        return tx_egress.enqueueSourceComplete(self, packet);
    }

    fn executeSourceComplete(self: *AppRuntimeWorker, request: TxOwnerWork) !void {
        return tx_egress.executeSourceComplete(self, request);
    }

    fn executeSourceDetach(self: *AppRuntimeWorker, request: TxOwnerWork) !void {
        return tx_egress.executeSourceDetach(self, request);
    }

    fn commandFromWork(work: TxOwnerWork) tx_owner_command.TxOwnerCommand {
        return tx_egress.commandFromWork(work);
    }

    fn executeTxOwnerWork(self: *AppRuntimeWorker, work: TxOwnerWork) !void {
        return tx_egress.executeTxOwnerWork(self, work);
    }

    fn rerouteTerminalToPhysical(self: *AppRuntimeWorker, work: TxOwnerWork) bool {
        return tx_egress.rerouteTerminalToPhysical(self, work);
    }

    /// 仅从 QueueOwner 执行循环排空终态动作。数值
    /// owner ID 不能替代此 dispatcher 上下文。
    pub fn drainTxOwnerCommands(self: *AppRuntimeWorker, budget: usize) !usize {
        return tx_egress.drainTxOwnerCommands(self, budget);
    }

    /// 把 reclaim 缓冲区交给该 owner 的单消费者释放队列，
    /// 绝不在它独自排空的队列上阻塞调用方。
    /// 被取代的无界自旋正是自引用 reclaim 死锁：
    /// QueueOwner 在队列满时从内联释放回调
    /// 重入自身 pending_frees，于是唯一消费者
    /// 向自己生产而被阻塞，计数器冻结。队列满时，
    /// 缓冲区停泊在 owner 本地溢出环，
    /// processPendingFreePacketsBudgeted 每轮将其折回。
    /// 绝不丢弃，因此 UMEM chunk 或 detached lease 永不被遗弃。
    pub fn deferPendingFree(self: *AppRuntimeWorker, packet: *zlink.buffer.PacketBuf) void {
        while (true) {
            switch (self.pending_frees.pushDetailed(packet)) {
                .ok => return,
                .full => break,
                .contended => std.atomic.spinLoopHint(),
            }
        }
        // pending_frees 已满：本线程绝不能变成阻塞
        // 生产者，其消费者可能就是自己。溢出是一个
        // 独立的单消费者环；瞬时生产者锁
        // 争用会重试，溢满（owner 停止排空）
        // 会暴露停滞并回退到 pending_frees，
        // 使缓冲区被保留而非泄漏。
        var spins: u64 = 0;
        while (true) {
            switch (self.pending_frees_overflow.pushDetailed(packet)) {
                .ok => return,
                .contended => std.atomic.spinLoopHint(),
                .full => {
                    spins +%= 1;
                    if (spins == 1 << 20) {
                        rate_log.warn("AppRuntimeWorker deferPendingFree overflow full queue={} buffer={}", .{ self.queue_id, @as(u32, @truncate(@intFromPtr(packet))) });
                    }
                    if (self.pending_frees.push(packet)) return;
                },
            }
        }
    }

    pub fn deferDetachedPhysicalPacket(self: *AppRuntimeWorker, packet: *zlink.buffer.PacketBuf) void {
        // pending_frees 会执行 free_cb。由 pool 支撑的 TX 包通常没有
        // 回调，因此在保留 sidecar 之前安装 QueueOwner 解析器；
        // 否则队列会对活跃账本记录执行 pool-free。
        packet.free_cb = crossCoreFreeCallback;
        self.deferPendingFree(packet);
    }

    fn enqueuePhysicalRxOverflow(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) void {
        physical_rx_reclaim.enqueuePhysicalRxOverflow(self, work);
    }

    fn popPhysicalRxOverflow(self: *AppRuntimeWorker) ?*PhysicalRxReclaim {
        return physical_rx_reclaim.popPhysicalRxOverflow(self);
    }

    fn physicalRxOverflowEmpty(self: *AppRuntimeWorker) bool {
        return physical_rx_reclaim.physicalRxOverflowEmpty(self);
    }

    const enterPhysicalExecution = __worker_physical_rx.enterPhysicalExecution;
    const maybeLogNoProgressWatchdog = __worker_telemetry.maybeLogNoProgressWatchdog;

    const processPendingPhysicalRx = __worker_physical_rx.processPendingPhysicalRx;
    const destroyRetiredPhysicalRx = __worker_physical_rx.destroyRetiredPhysicalRx;

    pub fn hasPendingReclaimWork(self: *AppRuntimeWorker) bool {
        return !self.pending_frees.isEmpty() or
            !self.pending_frees_overflow.isEmpty() or
            !self.pending_physical_rx.isEmpty() or
            !self.physicalRxOverflowEmpty();
    }

    pub fn processPendingFreePackets(self: *AppRuntimeWorker) void {
        self.processPendingFreePacketsBudgeted(std.math.maxInt(usize));
    }

    /// QueueOwner 回收是独立阶段。兼容 teardown
    /// 调用方仍使用上述无界辅助函数，而热事件循环
    /// 使用配置的有界预算，
    /// 使回收无法独占 RX 或协议进展。
    fn freePacket(self: *AppRuntimeWorker, pkt: *zlink.buffer.PacketBuf) void {
        if (pkt.free_cb) |cb| {
            cb(pkt);
        } else if (self.protocolEngine()) |engine| {
            engine.pool.free(pkt);
        }
    }

    /// 优先走后端注册的批量回收（同 free_cb 的连续批次），否则逐包回收。
    fn freePacketBatch(self: *AppRuntimeWorker, list: []const ?*zlink.buffer.PacketBuf) void {
        const hook = @import("packet_free_hook.zig");
        if (hook.one) |one_cb| {
            if (hook.bulk) |bulk_cb| {
                var group: [256]*zlink.buffer.PacketBuf = undefined;
                var n: usize = 0;
                for (list) |maybe_pkt| {
                    const pkt = maybe_pkt orelse continue;
                    if (pkt.free_cb) |cb| {
                        if (cb == one_cb and n < group.len) {
                            group[n] = pkt;
                            n += 1;
                            continue;
                        }
                    }
                    self.freePacket(pkt);
                }
                if (n != 0) bulk_cb(group[0..n]);
                return;
            }
        }
        for (list) |maybe_pkt| {
            if (maybe_pkt) |pkt| self.freePacket(pkt);
        }
    }

    pub fn processPendingFreePacketsBudgeted(self: *AppRuntimeWorker, budget: usize) void {
        const entered = self.enterPhysicalExecution() catch |err| {
            rate_log.warn("AppRuntimeWorker physical reclaim owner entry failed queue={} err={}", .{ self.queue_id, err });
            return;
        };
        defer if (entered) {
            self.runtime_context.leaveExecution(self.worker_id) catch |err| {
                std.log.err("AppRuntimeWorker physical reclaim owner release failed queue={} err={}", .{ self.queue_id, err });
            };
        };
        self.processPendingPhysicalRx();
        var buf: [256]?*zlink.buffer.PacketBuf = undefined;
        var processed: usize = 0;
        while (processed < budget) {
            const count = self.pending_frees.popBatch(&buf);
            if (count == 0) break;
            const take = @min(count, budget - processed);
            // P0-LEAK-FIX: free_cb == null 的 pool 缓冲区也必须归还；批量钩子内部保留
            // 该语义，仅对匹配的 DPDK mbuf 批次做 bulk free。
            self.freePacketBatch(buf[0..take]);
            processed += take;
            if (take < count) {
                for (buf[take..count]) |remaining| {
                    if (self.pending_frees.push(remaining)) continue;
                    // 重排失败（pending_frees 满）：就地回收尾部，
                    // 使预算让路永不遗弃缓冲区。对应
                    // 上面的已处理前缀处理。
                    if (remaining) |pkt| {
                        if (pkt.free_cb) |cb| {
                            cb(pkt);
                        } else if (self.protocolEngine()) |engine| {
                            engine.pool.free(pkt);
                        }
                    }
                }
                break;
            }
        }
        // 主排空后把 owner 本地回收溢出折回。
        // 这些缓冲区在 pending_frees 短暂满时
        // （可能正由此 owner 在内联回调中造成）被推迟。
        // pending_frees 队列刚排空，因此有空间
        // 重排；在剩余预算下处理它们。
        // 若某缓冲区的回调再次推迟（owner mailbox 仍拥塞），
        // 它回到溢出环等待下一轮，从而提供逐轮进展
        // 而不在此处阻塞。
        if (processed < budget) {
            var obuf: [256]?*zlink.buffer.PacketBuf = undefined;
            while (processed < budget) {
                const oc = self.pending_frees_overflow.popBatch(&obuf);
                if (oc == 0) break;
                const otake = @min(oc, budget - processed);
                self.freePacketBatch(obuf[0..otake]);
                processed += otake;
                if (otake < oc) {
                    for (obuf[otake..oc]) |remaining| {
                        if (remaining) |pkt| _ = self.pending_frees_overflow.push(pkt);
                    }
                    break;
                }
            }
        }
        if (processed >= budget) {
            self.shard_stage_stats.reclaim_budget_yields += 1;
        }
    }

    pub fn initEngine(self: *AppRuntimeWorker, allocator: std.mem.Allocator, cfg: config.Config) ?*zlink.Engine {
        var zcfg = zlink.defaultConfig();
        zcfg.debug_mode = cfg.debug;
        zcfg.iface.ip = parseIpv4(cfg.iface_ip, config_types.sample_iface_ip_u32);
        zcfg.iface.netmask = parseIpv4(cfg.iface_netmask, 0xFFFFFF00);
        zcfg.iface.mtu = cfg.iface_mtu;
        zcfg.iface.mac = parseMac(cfg.iface_mac, config_types.sample_iface_mac_bytes);
        if (cfg.iface_gateway) |gw| {
            zcfg.iface.gw = parseIpv4(gw, 0);
        } else {
            zcfg.iface.gw = null;
        }
        if (cfg.iface_ipv6) |ipv6_text| {
            if (sched.parseIpv6(ipv6_text)) |ipv6_bytes| {
                zcfg.ipv6_addr = ipv6_bytes;
            }
        }
        zcfg.tcp.ooo_mode = cfg.ooo_mode;
        zcfg.tables.max_tcp_conn = cfg.max_tcp_conn;
        zcfg.tables.max_udp_sessions = cfg.max_udp_sessions;
        zcfg.tables.max_listeners = cfg.max_listeners;
        zcfg.tables.max_pending_accepts = cfg.max_pending_accepts;
        // zlink 的 validate() 拒绝 > 32768（ConnRxQueue 的容量形参是 u16）；
        // 在映射层就钳制并告警，避免错误发生在远离配置来源的引擎初始化处（fix-plan ZL-14）
        if (cfg.max_rx_frames_per_conn > 32768) {
            std.log.warn("max_rx_frames_per_conn={d} exceeds zlink limit 32768, clamping", .{cfg.max_rx_frames_per_conn});
        }
        zcfg.tables.max_rx_frames_per_conn = @min(cfg.max_rx_frames_per_conn, 32768);
        zcfg.tables.default_ring_capacity = cfg.default_ring_capacity;
        zcfg.tables.timer_capacity = @min(cfg.timer_capacity, 65536);
        zcfg.tables.max_events = cfg.max_events;
        zcfg.tables.max_pending_tx = cfg.max_pending_tx;
        zcfg.memory.pool_size_2048 = cfg.pool_size_2048;
        zcfg.memory.pool_size_512 = cfg.pool_size_512;
        zcfg.memory.pool_size_256 = cfg.pool_size_256;
        zcfg.memory.max_buffers = cfg.pool_size_2048 + cfg.pool_size_512 + cfg.pool_size_256;
        zcfg.memory.prealloc_buffers = zcfg.memory.max_buffers;
        zcfg.memory.packet_headroom = cfg.packet_headroom;
        zcfg.tables.max_arp_entries = cfg.max_arp_entries;
        zcfg.tables.max_ndp_entries = cfg.max_ndp_entries;
        zcfg.reassembly.ipv4_max_entries = cfg.ipv4_reassembly_max;
        zcfg.reassembly.ipv4_timeout_ns = cfg.ipv4_reassembly_timeout_ms * 1_000_000;
        zcfg.reassembly.ipv6_max_entries = cfg.ipv6_reassembly_max;
        zcfg.reassembly.ipv6_timeout_ns = cfg.ipv6_reassembly_timeout_ms * 1_000_000;
        zcfg.tcp.syn_cookie_slot_seconds = cfg.tcp_syn_cookie_slot_sec;
        zcfg.tcp.syn_cookie_accepted_slots = cfg.tcp_syn_cookie_accepted_slots;
        zcfg.offload.rx_checksum = cfg.offload_rx_checksum;
        zcfg.offload.tx_ip_checksum = cfg.offload_tx_ip_checksum;
        zcfg.offload.tx_tcp_checksum = cfg.offload_tx_tcp_checksum;
        zcfg.offload.tx_udp_checksum = cfg.offload_tx_udp_checksum;
        zcfg.offload.tx_tso = cfg.offload_tx_tso;
        zcfg.offload.rx_gro = cfg.offload_rx_gro;
        zcfg.timers.tcp_msl_ms = cfg.tcp_msl_ms;
        zcfg.timers.tcp_tw_reuse = cfg.tcp_tw_reuse;
        zcfg.timers.tcp_init_rto_ms = cfg.tcp_init_rto_ms;
        zcfg.timers.arp_cache_timeout_ms = cfg.arp_cache_timeout_ms;
        zcfg.timers.ndp_cache_timeout_ms = cfg.ndp_cache_timeout_ms;
        zcfg.timers.tcp_persist_interval_ms = cfg.tcp_persist_interval_ms;
        zcfg.tcp.init_cwnd_segments = cfg.tcp_init_cwnd_segments;
        zcfg.tcp.rcv_wscale = cfg.tcp_rcv_wscale;
        zcfg.tcp.enable_sack = cfg.tcp_enable_sack;
        // zlink 未实现 Nagle：发送路径总是立即发送（等价 TCP_NODELAY）。
        // 保留直传，让 zlink validate() 以 NotSupported 硬失败，而不是静默无效
        if (cfg.tcp_enable_nagle) {
            std.log.warn("tcp_enable_nagle=true is not supported by zlink (no Nagle implementation)", .{});
        }
        zcfg.tcp.enable_nagle = cfg.tcp_enable_nagle;
        zcfg.tcp.enable_delayed_ack = cfg.tcp_enable_delayed_ack;
        zcfg.tcp.defer_pure_ack = cfg.tcp_defer_pure_ack;
        zcfg.tcp.max_retrans = cfg.tcp_max_retrans;
        zcfg.tcp.default_ctrl_window = cfg.tcp_default_ctrl_window;
        zcfg.tcp.max_rx_window_bytes = cfg.tcp_max_rx_window_bytes;
        zcfg.tcp.rx_fastpath_enabled = cfg.tcp_rx_fastpath_enabled;
        zcfg.tcp.tx_inline_payload_cap = cfg.tcp_tx_inline_payload_cap;
        zcfg.tcp.icmp_rate_window_frames = cfg.tcp_icmp_rate_window_frames;
        zcfg.tcp.icmp_rate_budget_frames = cfg.tcp_icmp_rate_budget_frames;
        zcfg.single_threaded = true;
        zcfg.zero_copy = cfg.zero_copy;
        dos_mapping.apply(&zcfg, cfg);

        const engine_ptr = allocator.create(zlink.Engine) catch {
            std.log.err("initEngine: failed to allocate Engine struct", .{});
            return null;
        };
        self.runtime_context.setCongestionControl(cfg.tcp_congestion_control);
        engine_ptr.* = zlink.Engine.initWithFull(allocator, zcfg, self.runtime_context.cc.interface(), zlink.traits.defaultPlatform()) catch |err| {
            std.log.err("initEngine: zlink.Engine.initWithFull failed: {any}", .{err});
            allocator.destroy(engine_ptr);
            return null;
        };
        self.engine = engine_ptr;
        self.runtime_context.setEngine(engine_ptr);
        arp_preload.preloadFromKernel(engine_ptr, arp_preload.boundInterface(cfg));
        engine_ptr.setFlowCtrl(&self.runtime_context.flow_ctrl.inner);
        self.refreshSharedHooks();
        return engine_ptr;
    }

    pub fn refreshSharedHooks(self: *AppRuntimeWorker) void {
        const engine = self.protocolEngine() orelse return;
        engine.shard_idx = @intCast(self.shard_idx);
        engine.pool.owner_core = @intCast(self.shard_idx);
        engine.pool.slab_2048.owner_core = @intCast(self.shard_idx);
        engine.pool.slab_512.owner_core = @intCast(self.shard_idx);
        engine.pool.slab_256.owner_core = @intCast(self.shard_idx);
        engine.shared_net_view = if (self.shared_net_cache) |net_cache|
            @as(*anyopaque, @ptrCast(@constCast(net_cache)))
        else
            null;
        engine.shared_flow_view = if (self.shared_flow_cache) |flow_cache|
            @as(*anyopaque, @ptrCast(flow_cache))
        else
            null;
        engine.shared_session_view = if (self.shared_session_table) |session_table|
            @as(*anyopaque, @ptrCast(@constCast(session_table)))
        else
            null;
        engine.shared_flow_lookup_fn = null;
        engine.shared_flow_lookup_ctx = null;
        if (self.flow_lookup_ctx != null) {
            engine.shared_flow_lookup_fn = sched.sharedFlowLookupCallback;
            engine.shared_flow_lookup_ctx = @as(*anyopaque, @ptrCast(&self.flow_lookup_ctx.?));
        }
        engine.shared_session_lookup_fn = null;
        engine.shared_session_lookup_ctx = null;
        if (self.session_lookup_ctx != null) {
            engine.shared_session_lookup_fn = sched.sharedSessionLookupCallback;
            engine.shared_session_lookup_ctx = @as(*anyopaque, @ptrCast(&self.session_lookup_ctx.?));
        }
    }

    pub fn recvBackendRxBatch(self: *AppRuntimeWorker, engine: ?*zlink.Engine, backend: *const @import("../../backend/trait.zig").BackendOps) !usize {
        return rx_ingress.recvBackendRxBatch(self, engine, backend);
    }

    fn makeRxBatch(self: *AppRuntimeWorker, count: usize, now_ns: u64) !void {
        return rx_ingress.makeRxBatch(self, count, now_ns);
    }

    fn mapAdmissionReason(err: anyerror) rx_batch_mod.Reason {
        return rx_ingress.mapAdmissionReason(err);
    }

    fn mapHandoffReason(err: anyerror) rx_batch_mod.Reason {
        return rx_ingress.mapHandoffReason(err);
    }

    fn mapRouterReason(err: anyerror) rx_batch_mod.Reason {
        return rx_ingress.mapRouterReason(err);
    }

    /// 为不会到达协议引擎的已接纳项释放队列本地 descriptor/lease。
    /// lane 头部较旧的重复入队 descriptor 可能造成不匹配，
    /// 因此在释放确切当前 lease 之前
    /// 先扫描并恢复中间 descriptor。
    fn releaseRejectedRxItem(self: *AppRuntimeWorker, item: *rx_batch_mod.Item) void {
        rx_ingress.releaseRejectedRxItem(self, item);
    }

    /// 使 owner 本地物理 reclaim 见证与
    /// PacketBuf 当前逻辑 lease 化身保持同步。RX handoff 推进
    /// 逻辑 lease ID，但不改变物理 QueueOwner 或 sidecar。
    fn syncPhysicalRxWitness(self: *AppRuntimeWorker, pkt: *zlink.buffer.PacketBuf) void {
        physical_rx_reclaim.syncPhysicalRxWitness(self, pkt);
    }

    /// 在后端持有的 UMEM PacketBuf 上安装 AppRuntime 物理 RX sidecar。
    /// 原始后端回调仍是唯一有权把该帧归还
    /// AF_XDP FreeRing 的权威；sidecar 只是在协议所有权结束后
    /// 把该回调推迟给 QueueOwner。
    fn installPhysicalRxReclaim(self: *AppRuntimeWorker, engine: *zlink.Engine, pkt: *zlink.buffer.PacketBuf) bool {
        return physical_rx_reclaim.installPhysicalRxReclaim(self, engine, pkt);
    }

    fn admitRxDescriptors(self: *AppRuntimeWorker, batch: *rx_batch_mod.RxBatch) usize {
        return rx_ingress.admitRxDescriptors(self, batch);
    }

    fn activeIngressRouter(self: *AppRuntimeWorker) ?*ingress_router_mod.IngressRouter {
        return rx_ingress.activeIngressRouter(self);
    }

    pub fn expireIngressFlows(self: *AppRuntimeWorker, now_ns: u64) void {
        rx_ingress.expireIngressFlows(self, now_ns);
    }

    fn rollbackPublishedIngressFlow(
        router: *ingress_router_mod.IngressRouter,
        key: ingress_router_mod.FlowKey,
        target: ingress_router_mod.AppRuntimeHandle,
    ) void {
        rx_ingress.rollbackPublishedIngressFlow(router, key, target);
    }

    /// 精确消费为某个包接纳的 descriptor。它会延迟到
    /// 路由分类之后，使 typed handoff 在拒绝时能把
    /// 源 descriptor 保留在其 owner 命令中。
    fn popAdmittedRxDescriptor(self: *AppRuntimeWorker, item: *const rx_batch_mod.Item) bool {
        return rx_ingress.popAdmittedRxDescriptor(self, item);
    }

    fn consumeAdmittedRxDescriptor(self: *AppRuntimeWorker, item: *rx_batch_mod.Item) bool {
        return rx_ingress.consumeAdmittedRxDescriptor(self, item);
    }

    fn freeRejectedPacket(self: *AppRuntimeWorker, engine: *zlink.Engine, packet: *zlink.buffer.PacketBuf) void {
        rx_ingress.freeRejectedPacket(self, engine, packet);
    }

    const TypedSubmitResult = rx_ingress.TypedSubmitResult;

    pub fn claimProtocolOwner(item: *rx_batch_mod.Item, path: rx_batch_mod.IngressPath, owner: rx_batch_mod.ProtocolOwner) void {
        rx_ingress.claimProtocolOwner(item, path, owner);
    }

    pub fn recordIngressPath(item: *rx_batch_mod.Item, rejected: bool) void {
        rx_ingress.recordIngressPathDirect(item, rejected);
    }

    pub fn accountTerminal(item: *rx_batch_mod.Item) void {
        rx_ingress.accountTerminal(item);
    }

    fn recordQueueOwnerTerminal(self: *AppRuntimeWorker, item: *rx_batch_mod.Item, rejected: bool) void {
        rx_ingress.recordQueueOwnerTerminal(self, item, rejected);
    }

    /// 把 Router 选中的 App 包经由 typed mailbox 路由。返回
    /// 非 `not_app` 结果意味着该项是权威 App 流量（或
    /// 显式的无 listener 兼容候选），在 Router 失败后
    /// 绝不能静默到达源 Engine。
    fn submitTypedRxItem(self: *AppRuntimeWorker, engine: *zlink.Engine, item: *rx_batch_mod.Item, now_ns: u64) TypedSubmitResult {
        return rx_ingress.submitTypedRxItem(self, engine, item, now_ns);
    }

    const ingress_parser = @import("../datapath/ingress_parser.zig");
    pub const packetData = ingress_parser.packetData;
    pub const extractDestPort = ingress_parser.extractDestPort;
    pub const extractFlowKey = ingress_parser.extractFlowKey;
    pub const extractIngressFlowKey = ingress_parser.extractIngressFlowKey;
    pub const isInitialTcpSyn = ingress_parser.isInitialTcpSyn;

    pub fn ingestPacketBatch(self: *AppRuntimeWorker, engine: *zlink.Engine, batch: *rx_batch_mod.RxBatch, now_ns: u64) void {
        rx_ingress.ingestPacketBatch(self, engine, batch, now_ns);
    }

    /// 消费从另一 Runtime 收养的 PacketBuf。Queue Owner 仍拥有物理
    /// 缓冲区，而该 shard 在正常释放回调归还它之前拥有协议执行
    /// 与逻辑 lease。
    pub fn ingestRuntimeRxPacket(self: *AppRuntimeWorker, packet: *zlink.buffer.PacketBuf, now_ns: u64) !void {
        return lane_rx_stream.ingestRuntimeRxPacket(self, packet, now_ns);
    }

    /// 排空 P7 纯值 descriptor。QueueOwner 校验 App 句柄，
    /// 从自身 pool 分配物理 PacketBuf，并拥有之后所有 TX
    /// 完成/回收。此处不跨越任何 App 指针或逻辑 lease。
    pub fn drainTypedTxDescriptors(self: *AppRuntimeWorker, engine: *zlink.Engine, budget: usize) usize {
        return tx_egress.drainTypedTxDescriptors(self, engine, budget);
    }

    /// 控制面在 App 注册或策略更新后调用。实际 deficit 状态只在 QueueOwner
    /// owner 线程修改，生产者不会直接触碰调度器内部数组。
    pub fn setTypedTxAppWeight(self: *AppRuntimeWorker, handle: object_identity.AppRuntimeHandle, weight: u16) bool {
        return self.app_tx_fair_scheduler.setWeight(handle, weight);
    }

    pub fn selectedExecutionMode(self: *const AppRuntimeWorker) runtime_context_mod.RuntimeContext.ExecutionMode {
        return worker_loop.selectedExecutionMode(self);
    }

    pub fn refreshTxBindingCapability(self: *AppRuntimeWorker) void {
        tx_egress.refreshTxBindingCapability(self);
    }

    pub fn enterExecutionLoop(self: *AppRuntimeWorker) !void {
        return worker_loop.enterExecutionLoop(self);
    }

    /// 回收已排入重试数组但从未被后端接受的 engine 包。
    /// 这些包尚无后端完成认领，因此在归还缓冲区前
    /// 清除完成回调；否则关停会把未发送的包
    /// 变成虚假完成。
    pub fn purgePendingEngineTx(self: *AppRuntimeWorker) usize {
        return tx_egress.purgePendingEngineTx(self);
    }

    pub fn pendingEngineTxCount(self: *const AppRuntimeWorker) usize {
        return tx_egress.pendingEngineTxCount(self);
    }

    /// 当 mailbox 准入或后端发送暂时不可用时保留 typed TX envelope。
    /// 这为后续 QueueOwner 重试保留该包、lease
    /// 与绑定 epoch。
    pub fn retainPendingTxEnvelope(self: *AppRuntimeWorker, envelope: *const tx_envelope.TxEnvelope) bool {
        return tx_egress.retainPendingTxEnvelope(self, envelope);
    }

    pub fn pendingTxEnvelopeHint(self: *const AppRuntimeWorker) usize {
        return tx_egress.pendingTxEnvelopeHint(self);
    }

    /// 通过同一能力感知的目标 mailbox 重试保留的 envelope。
    /// mailbox 满时保持 FIFO 原样，
    /// 留待下一次 owner 迭代。
    pub fn retryPendingTxEnvelopes(self: *AppRuntimeWorker) void {
        tx_egress.retryPendingTxEnvelopes(self);
    }

    /// 为终态关停处理移除一个保留 envelope。调用方
    /// 在此 mutex 之外执行物理 QueueOwner 回收。
    pub fn popPendingTxEnvelope(self: *AppRuntimeWorker) ?tx_envelope.TxEnvelope {
        return tx_egress.popPendingTxEnvelope(self);
    }

    pub const driveEngine = worker_loop.driveEngine;
    pub const driveEngineInExecution = worker_loop.driveEngineInExecution;

    pub fn drainEngineSignals(self: *AppRuntimeWorker, budget: usize) !usize {
        return worker_loop.drainEngineSignals(self, budget);
    }

    pub fn drainEngineSignalsBudgeted(self: *AppRuntimeWorker, budget: usize) !usize {
        return worker_loop.drainEngineSignalsBudgeted(self, budget);
    }

    fn advanceWithBudget(self: *AppRuntimeWorker, now_ns: u64) !void {
        return worker_loop.advanceWithBudget(self, now_ns);
    }

    /// ARP 快速路径：在包进入 engine.processFrame 之前直接处理 ARP request。
    /// 绕过 engine 状态机，防止 engine stall 时 ARP 超时导致 "No route to host"。
    /// 返回剩余非 ARP 包数量；PacketBuf 和 descriptor 始终从同一 batch item 移除。
    fn fastPathArpPackets(
        self: *AppRuntimeWorker,
        engine: *zlink.Engine,
        batch: *rx_batch_mod.RxBatch,
        now_ns: u64,
    ) usize {
        return rx_ingress.fastPathArpPackets(self, engine, batch, now_ns);
    }

    pub fn ingestBackendRx(self: *AppRuntimeWorker, engine: *zlink.Engine, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
        return rx_ingress.ingestBackendRx(self, engine, backend, now_ns);
    }

    fn reclaimPhysicalBuffer(buf: *zlink.buffer.Buffer, engine: ?*zlink.Engine, physical_owner_idx: usize) bool {
        return physical_rx_reclaim.reclaimPhysicalBuffer(buf, engine, physical_owner_idx);
    }

    fn freePhysicalBuffer(buf: *zlink.buffer.Buffer, engine: ?*zlink.Engine, physical_owner_idx: usize) void {
        physical_rx_reclaim.freePhysicalBuffer(buf, engine, physical_owner_idx);
    }

    /// 为一个 AppIoLane 兼容包装器获取 owner/sidecar pin。
    /// 此 pin 与回调读者 pin 分离：直接回调可能并发运行，
    /// 而包装器在 ABI 回调返回后仍需要 free_ctx 完成其
    /// 最终桥接调用。
    fn physicalRxCallbackWrapperBegin(buf: *zlink.buffer.Buffer, ctx: *anyopaque) bool {
        return physical_rx_reclaim.physicalRxCallbackWrapperBegin(buf, ctx);
    }

    /// 在包装器完成其 PacketBuf 字段访问后释放一个 AppIoLane
    /// 兼容包装器 pin。callback_wrapper_pending 非零时
    /// sidecar 不能被回收。
    fn physicalRxCallbackWrapperDone(buf: *zlink.buffer.Buffer, ctx: *anyopaque) void {
        physical_rx_reclaim.physicalRxCallbackWrapperDone(buf, ctx);
    }

    /// 在持有全局入口锁时发布一个普通 RX 回调。
    /// 辅助函数在释放锁之前先取得读者/进行中 pin，
    /// 因此 QueueOwner 无法在上下文校验与
    /// 回调发布之间销毁 sidecar。
    fn publishPhysicalRxCallbackLocked(buf: *zlink.buffer.Buffer, work: *PhysicalRxReclaim, lock_idx: usize) void {
        physical_rx_reclaim.publishPhysicalRxCallbackLocked(buf, work, lock_idx);
    }

    /// 在兼容释放路径上重新进入普通 RX 回调，此时回调条目本身
    /// 已被清除。在 QueueOwner 回收之前 free_ctx 仍是存活的
    /// sidecar 见证，因此重复释放保持一次性，
    /// 绝不下落到直接的 pool 变更。
    pub fn releasePhysicalRxPacket(self: *AppRuntimeWorker, buf: *zlink.buffer.Buffer) bool {
        return physical_rx_reclaim.releasePhysicalRxPacket(self, buf);
    }

    /// 回收由本地后端 RX scratch 路径分配的包。此回调
    /// 有意独立于 crossCoreFreeCallback：scratch
    /// 包是普通队列本地 RX 缓冲区，
    /// 没有需要解析的 detached 账本 sidecar。它只发布回收请求；
    /// 物理 QueueOwner 在 processPendingPhysicalRx 中执行 pool 变更。
    fn physicalRxFreeCallback(buf: *zlink.buffer.Buffer) void {
        physical_rx_reclaim.physicalRxFreeCallback(buf);
    }

    const deferPhysicalCallback = @import("app_runtime_worker_detached_terminal.zig").deferPhysicalCallback;
    const terminalizeDetachedPhysicalFallback = @import("app_runtime_worker_detached_terminal.zig").terminalizeDetachedPhysicalFallback;
    const claimDetachedCompletion = @import("app_runtime_worker_detached_terminal.zig").claimDetachedCompletion;
    const findDetachedHandleForPhysicalCallback = @import("app_runtime_worker_detached_terminal.zig").findDetachedHandleForPhysicalCallback;
    const enqueuePendingDetachedTerminal = @import("app_runtime_worker_detached_terminal.zig").enqueuePendingDetachedTerminal;
    const abortDetachedAndEnqueuePhysicalFallback = @import("app_runtime_worker_detached_terminal.zig").abortDetachedAndEnqueuePhysicalFallback;
    const enqueuePhysicalFallbackForReceipt = @import("app_runtime_worker_detached_terminal.zig").enqueuePhysicalFallbackForReceipt;
    const crossCoreFreeCallback = @import("app_runtime_worker_detached_terminal.zig").crossCoreFreeCallback;

    pub fn txCompletionCallback(pkt: *zlink.buffer.PacketBuf) void {
        lane_tx_stream.txCompletionCallback(pkt);
    }

    fn ingestBackendRxIntoScratch(
        self: *AppRuntimeWorker,
        maybe_engine: ?*zlink.Engine,
        backend: *const @import("../../backend/trait.zig").BackendOps,
        max_packets: usize,
    ) !usize {
        return rx_ingress.ingestBackendRxIntoScratch(self, maybe_engine, backend, max_packets);
    }

    pub fn flushEngineTx(self: *AppRuntimeWorker, engine: *zlink.Engine, backend: *const @import("../../backend/trait.zig").BackendOps) !usize {
        return tx_egress.flushEngineTx(self, engine, backend);
    }

    /// 把一批 TX 包发往后端，并释放发送成功的那些。
    /// 返回后端接受的数量。
    fn sendTxBatch(self: *AppRuntimeWorker, engine: *zlink.Engine, backend: *const @import("../../backend/trait.zig").BackendOps, packets: []const *zlink.buffer.PacketBuf, do_sample: bool) !usize {
        return tx_egress.sendTxBatch(self, engine, backend, packets, do_sample);
    }

    pub fn processSingleEvent(self: *AppRuntimeWorker, ev: zlink.Event) !?completion.Completion {
        return worker_loop.processSingleEvent(self, ev);
    }

    pub const driveCompletions = __worker_completion.driveCompletions;
    pub const driveCompletionsInExecution = __worker_completion.driveCompletionsInExecution;

    pub fn driveAndPublish(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
        return worker_loop.driveAndPublish(self, backend, now_ns);
    }

    pub fn driveOnce(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
        return worker_loop.driveOnce(self, backend, now_ns);
    }

    pub fn driveAt(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
        return worker_loop.driveAt(self, backend, now_ns);
    }
};

const PipelineCounterBatch = @import("../observability/pipeline_counter_batch.zig").PipelineCounterBatch;

const monotonicNowNs = worker_util.monotonicNowNs;

const parseIpv4 = sched.parseIpv4;
const parseMac = sched.parseMac;
const hasNoProgress = sched.hasNoProgress;
