//! StackRuntime 运行时核心：驱动、后端与生命周期聚合。
const std = @import("std");
const config_mod = @import("../../config.zig");
const worker_mod = @import("../worker/worker.zig");
const lifecycle = @import("lifecycle.zig");
const backend_trait = @import("../../backend/trait.zig");
const backend_select = @import("../../backend/select.zig");
const obs_stats = @import("../../observability/stats.zig");
const sampler_mod = @import("../../observability/sampler.zig");
const mgmt_api = @import("../../observability/mgmt_api.zig");
const common_log = @import("../../common/log.zig");
const trace = @import("../../observability/trace.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const arp_preload = @import("arp_preload.zig");
const session_mod = @import("../../core/session.zig");
const completion = @import("../../core/completion.zig");
const zabi = @import("zlstack_abi");
const tap_backend = @import("../../backend/tap.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const zlink = @import("zlink");
const os_compat = @import("../../common/os_compat.zig");
const worker_pool = @import("../worker/worker_pool.zig");
const topology_mod = @import("./topology.zig");
const runtime_registry_mod = @import("./runtime_registry.zig");
const AdaptiveMonitor = @import("./adaptive_monitor.zig").AdaptiveMonitor;
const shared_net_cache_mod = @import("../../shared/net_cache.zig");
const shared_flow_cache_mod = @import("../../shared/flow_cache.zig");
const shared_session_table_mod = @import("../../shared/session_table.zig");
const debug_mod = @import("runtime_debug.zig");
const tx_helpers = @import("runtime_tx.zig");
const uds_state = @import("../../ipc/uds/state.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const detached_reclaim = @import("../datapath/detached_reclaim_directory.zig");
const tx_owner_command = @import("../datapath/tx_owner_command.zig");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const runtime_pool_mod = @import("runtime_pool.zig");
const output_sink = @import("../datapath/output_sink.zig");
const output_sink_compat = @import("../datapath/output_sink_compat.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");
const app_io_lane = @import("../app/app_io_lane.zig");
const runtime_context_mod = @import("runtime_context.zig");
const object_identity = @import("object_identity.zig");
const typed_tx_descriptor = @import("../../io/typed_tx_descriptor.zig");
const ingress_router_mod = @import("../datapath/ingress_router.zig");
const __shard_lookup = @import("shard_lookup.zig");
const __rx_handoff = @import("../datapath/rx_handoff.zig");
const __runtime_recovery = @import("runtime_recovery.zig");
const __tx_aggregate = @import("../datapath/tx_aggregate.zig");
const __debug_exports = @import("runtime_debug_exports.zig");
const __detached_tx = @import("runtime_detached_tx.zig");
const __runtime_pressure = @import("runtime_pressure.zig");
const __runtime_stats = @import("runtime_stats.zig");
const __runtime_scheduler = @import("runtime_scheduler.zig");
const stage_scheduler_mod = @import("stage_scheduler.zig");

// 从 runtime_tx.zig 重新导出辅助函数和 TX 排队函数
pub const isArpPacket = tx_helpers.isArpPacket;
pub const txQueueIdForPacket = tx_helpers.txQueueIdForPacket;
pub const monotonicNowNs = tx_helpers.monotonicNowNs;
pub const appTxAccounting = tx_helpers.appTxAccounting;
pub const enqueueAppTxDescriptor = tx_helpers.enqueueAppTxDescriptor;
pub const enqueueAppTxDescriptorForOwner = tx_helpers.enqueueAppTxDescriptorForOwner;
pub const enqueueAppTxDescriptorForOwnerNoWake = tx_helpers.enqueueAppTxDescriptorForOwnerNoWake;

pub const DebugFrameSummary = tap_backend.DebugFrameSummary;
pub const DebugConnInfo = debug_mod.DebugConnInfo;
pub const DebugCompletionInfo = debug_mod.DebugCompletionInfo;
pub const DebugListenerInfo = debug_mod.DebugListenerInfo;
pub const DebugAfXdpInfo = debug_mod.DebugAfXdpInfo;
pub const DebugRuntimeInfo = debug_mod.DebugRuntimeInfo;
pub const DebugAppRuntimeInfo = debug_mod.DebugAppRuntimeInfo;
pub const APP_SHARD_DIAG_BUCKETS = debug_mod.APP_SHARD_DIAG_BUCKETS;
pub const LOCK_CALLER_ROLES = debug_mod.LOCK_CALLER_ROLES;
pub const DebugAppRuntimeSnapshot = debug_mod.DebugAppRuntimeSnapshot;
pub const DebugIoPlaneInfo = debug_mod.DebugIoPlaneInfo;

pub const StackRuntime = @This();

pub const AppTxAccounting = struct {
    typed_enqueued: u64 = 0,
    typed_dequeued: u64 = 0,
    typed_pending: u64 = 0,
    typed_mailbox_drops: u64 = 0,
    typed_validation_drops: u64 = 0,
    typed_drained: u64 = 0,
    typed_bytes: u64 = 0,
    // 为现有管理文本 ABI 保留的零值兼容字段；
    // 兼容复制 TX 路径已被移除。
    copy_enqueued: u64 = 0,
    copy_dequeued: u64 = 0,
    copy_pending: u64 = 0,
    copy_mailbox_drops: u64 = 0,
    copy_drained: u64 = 0,
    copy_ring_drops: u64 = 0,
};

pub const PressureAwareCapability = __runtime_pressure.PressureAwareCapability;

config: config_mod.Config,
requested_backend: config_mod.BackendKind,
active_backend: config_mod.BackendKind,
state: lifecycle.RuntimeState,
workers: []worker_mod.WorkerShard,
allocator: std.mem.Allocator,
backend: backend_trait.BackendOps,
completion_sink: output_sink.CompletionSink,
tx_output_context: output_sink_compat.DefaultContext,
tx_output_sink: output_sink.TxOutputSink,
shards: []worker_mod.AppRuntimeWorker,
worker_mode: config_mod.WorkerMode,
topology: ?topology_mod.Topology = null,
rx_workers: []worker_pool.RxWorker,
processing_workers: []worker_pool.ProcessingWorker,
adaptive_monitor: AdaptiveMonitor,
/// gate-on SPSC QueueOwner 循环的持久就绪列表游标。
/// 调度器只存储值状态；队列/通道指针绝不跨
/// 调度边界。
stage_scheduler: stage_scheduler_mod.DrrScheduler,
queue_schedule_rounds: std.atomic.Value(u64) = .init(0),
queue_schedule_ready_picks: std.atomic.Value(u64) = .init(0),
queue_schedule_fallback_picks: std.atomic.Value(u64) = .init(0),
queue_schedule_backlog_samples: std.atomic.Value(u64) = .init(0),
queue_schedule_backlog_peak: std.atomic.Value(u64) = .init(0),
total_packets: std.atomic.Value(usize),
shared_net_cache: ?*shared_net_cache_mod.SharedNetCache = null,
shared_flow_cache: ?*shared_flow_cache_mod.SharedFlowCache = null,
shared_session_table: ?*shared_session_table_mod.SharedSessionTable = null,
/// Registry 与 pool 定义 Runtime 所有权；在 Queue Owner 适配器
/// 从协议状态访问迁移出去的过程中，分片借用上下文。
runtime_registry: runtime_registry_mod.RuntimeRegistry,
runtime_pool: runtime_pool_mod.RuntimePool,
/// 一个由 StackRuntime 父级拥有、并被每个通道借用的 registry。
detached_tx_registry: ?*detached_tx_ledger.DetachedTxLedger = null,
detached_reclaim_directory: ?*detached_reclaim.DetachedReclaimDirectory = null,
ingress_router: *ingress_router_mod.IngressRouter,
/// 由 IoPlane 所有者发布。管理快照可能从
/// 不同线程读取，因此这不能是普通 bool。
is_event_loop_running: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
shutdown_requested: bool = false,
shutdown_cb: ?*const fn (user_data: *anyopaque) callconv(.c) void = null,
shutdown_user_data: ?*anyopaque = null,
log_level: u32 = 2,
log_cb: ?*const fn (level: u32, msg: [*:0]const u8, user_data: *anyopaque) callconv(.c) void = null,
log_user_data: ?*anyopaque = null,
poll_timeout_ms: i32 = -1,

app_tx_stale_drops: std.atomic.Value(u64) = .init(0),
app_tx_target_drops: std.atomic.Value(u64) = .init(0),

pub const shardForConn = __shard_lookup.shardForConn;

pub const shardForListener = __shard_lookup.shardForListener;

pub const shardForQueue = __shard_lookup.shardForQueue;

// appTxAccounting / enqueueAppTxDescriptor* 已迁移到 runtime_tx.zig（Step 1）
// 通过顶部 pub const 委托导出，调用方代码无需修改。

pub const chooseRuntimeForNewFlow = __shard_lookup.chooseRuntimeForNewFlow;

pub const setPressureAwareProductionEnabled = __runtime_pressure.setPressureAwareProductionEnabled;
pub const pressureAwareEnabled = __runtime_pressure.pressureAwareEnabled;
pub const pressureAwareCapability = __runtime_pressure.pressureAwareCapability;

pub const runtimeForQueue = __shard_lookup.runtimeForQueue;

pub const handoffRx = __rx_handoff.handoffRx;

pub const handoffRxWithMetadata = __rx_handoff.handoffRxWithMetadata;

pub const drainRuntimeRx = __rx_handoff.drainRuntimeRx;

pub const recoverRuntimeRxMailbox = __rx_handoff.recoverRuntimeRxMailbox;

pub const rebindQueue = __runtime_recovery.rebindQueue;

pub const recoverRuntime = __runtime_recovery.recoverRuntime;

pub const recoverStaleRuntimes = __runtime_recovery.recoverStaleRuntimes;

pub const primaryShard = __shard_lookup.primaryShard;

pub const refreshRuntimePressure = __runtime_pressure.refreshRuntimePressure;
pub const refreshAggregatedStats = __runtime_stats.refreshAggregatedStats;
pub const aggregateStats = __runtime_stats.aggregateStats;
pub const QueueScheduleAccounting = __runtime_scheduler.QueueScheduleAccounting;
pub const queueScheduleAccounting = __runtime_scheduler.queueScheduleAccounting;
pub const queueOwnerBacklog = __runtime_scheduler.queueOwnerBacklog;
pub const driveQueueLocal = __runtime_scheduler.driveQueueLocal;

pub fn driveCompletions(self: *StackRuntime, timeout_ms: i32) !usize {
    return switch (self.worker_mode) {
        .one_to_one => self.driveOneToOne(timeout_ms),
        .many_to_many => self.driveQueueLocal(timeout_ms),
        .adaptive => self.driveQueueLocal(timeout_ms),
    };
}

noinline fn handleRuntimeRxDrainFailure(shard: *worker_mod.AppRuntimeWorker, err: anyerror) usize {
    const runtime_context = shard.runtime_context;
    runtime_context.markRxMailboxWork();
    std.log.err("runtime RX drain {} failed: {}", .{ runtime_context.runtime_id, err });
    return 0;
}

noinline fn handleQueueLocalDriveFailure(
    self: *StackRuntime,
    shard: *worker_mod.AppRuntimeWorker,
    err: anyerror,
) usize {
    if (err == error.ExecutionOwnerBusy) return 0;
    std.log.err("queue-local Runtime {} failed: {}; entering crash recovery", .{ shard.queue_id, err });
    self.recoverRuntime(shard.runtime_context.runtime_id) catch |recovery_err| {
        std.log.err("queue-local Runtime {} recovery failed: {}; Runtime remains stopped", .{ shard.queue_id, recovery_err });
    };
    return 0;
}

noinline fn logLeaveExecutionFailure(shard: *worker_mod.AppRuntimeWorker, err: anyerror) void {
    std.log.err("queue-local Runtime {} execution release failed: {}", .{ shard.queue_id, err });
}

/// §12.71: cleanupClosedConns 在空 session 表（IO worker 常态）下仅做
/// 早退，但函数调用序言/0x188 栈帧与寄存器保存仍按 ~167k/s 执行；调用点
/// 先做与函数内一致的廉价早退判断（max==0 或 free_conn_top>=max）。
inline fn cleanupClosedConnsIfNeeded(self: *StackRuntime, shard: *worker_mod.AppRuntimeWorker) void {
    const session = shard.sessionTable();
    if (session.max_conns == 0 or session.free_conn_top >= session.max_conns) return;
    cleanupClosedConns(self, shard);
}

noinline fn driveCompletionsFallback(
    shard: *worker_mod.AppRuntimeWorker,
    backend: *const backend_trait.BackendOps,
    timeout_ms: i32,
) !usize {
    return shard.driveCompletions(backend, timeout_ms);
}

/// 精确驱动一个物理队列。每个 AF_XDP IO worker 都会调用 `waitOn(worker_id)`，
/// 因此它不得进入多队列调度器：否则会让多个 IO 线程
/// 并发进入另一个队列的 RuntimeContext，
/// 产生 ExecutionOwnerBusy，同时还浪费协议锁周期。
pub fn driveQueueLocalShard(self: *StackRuntime, worker_id: u16, timeout_ms: i32) !usize {
    if (worker_id >= self.shards.len) return 0;
    const shard = &self.shards[worker_id];
    // 本轮内 runtime_context 指针不变；缓存到局部变量避免各分支反复加载
    // shard->runtime_context 再解引用 engine/owner 字段。
    const runtime_context = shard.runtime_context;
    const runtime_entry = self.runningRuntimeEntry(runtime_context) orelse return 0;
    // 整轮 IO 驱动（driveCompletions + SHM 转发 + flushTxAgg + cleanup）共用一次
    // 执行上下文进入：内层 enterExecutionLoop/advance 走 TLS 嵌套快路径，避免
    // 每轮多次 execution_state CAS RMW；同时把 SHM 转发纳入 owner 保护。
    var execution_entered = false;
    if (shard.enterExecutionLoop()) |_| {
        execution_entered = true;
    } else |_| {}
    defer if (execution_entered) {
        runtime_context.leaveExecution(shard.worker_id) catch |err| logLeaveExecutionFailure(shard, err);
    };
    if (self.backend.selectQueue) |select_queue| select_queue(shard.queue_id);
    // rxOwnerCommands 由同轮 driveEngineInExecution 顶部以 maxInt 预算排空
    // （driveCompletions -> driveEngine 必经），此处不再重复检查/排空同一邮箱。
    if (runtime_entry.queue_id != null and runtime_context.takeRxMailboxWork()) {
        const rx_drained = self.drainRuntimeRx(@intCast(runtime_context.runtime_id), self.config.protocol_ingest_budget) catch |err| return handleRuntimeRxDrainFailure(shard, err);
        // budget 截断时保守重标，下一轮继续排空（循环到 pop 为空才小于 budget）。
        if (rx_drained >= self.config.protocol_ingest_budget) runtime_context.markRxMailboxWork();
    }
    const work = (if (execution_entered)
        shard.driveCompletionsInExecution(&self.backend, timeout_ms)
    else
        driveCompletionsFallback(shard, &self.backend, timeout_ms)) catch |err| return handleQueueLocalDriveFailure(self, shard, err);
    output_sink_compat.flushShardFast(self.completion_sink, @intCast(shard.shard_idx));
    if (runtime_context.protocolEngine()) |engine| {
        const tx_taken = runtime_context.takeTxLaneWork();
        const retry_taken = runtime_context.takePendingTxRetryWork();
        if (tx_taken or retry_taken) {
            errdefer {
                if (tx_taken) runtime_context.markTxLaneWork();
                if (retry_taken) runtime_context.markPendingTxRetryWork();
            }
            const sent = try __tx_aggregate.flushTxAggQueue(self, shard);
            // 仍有保留未提交 envelope（QueueFull 等）时重标，下一轮继续。
            if (shard.pendingTxEnvelopeHint() != 0) runtime_context.markPendingTxRetryWork();
            _ = engine;
            if ((shard.completion_poll_tick & 63) == 0) cleanupClosedConnsIfNeeded(self, shard);
            // heartbeat 复用 driveCompletions 每 16 轮刷新的 last_now_ns，省去每轮
            // 一次 clock_gettime（watchdog 为秒级窗口，µs~ms 级偏差无影响）。
            // 放在本轮最后写：缩短 EntrySlot 行在 L1 被 forwardShmTraffic/flush
            // 逐出的窗口，使下一轮 runningRuntimeEntry 的 entry.state 读取更易命中。
            const progress_now_ns = shard.drain_hot.last_now_ns;
            if (shard.drain_hot.last_heartbeat_written_ns != progress_now_ns) {
                shard.drain_hot.last_heartbeat_written_ns = progress_now_ns;
                runtime_entry.last_heartbeat_ns = progress_now_ns;
                runtime_entry.last_progress_ns = progress_now_ns;
            }
            return work + sent;
        }
    }
    // §12.75: 每 64 轮（~1.3ms @47k rounds/s）才做一次空表判断/清理；
    // 原每轮读取 SessionTable 冷字段（max_conns/free_conn_top）占
    // driveQueueLocalShard ~14% local。终态超时窗口为秒级，1ms 级延迟无影响。
    if ((shard.completion_poll_tick & 63) == 0) cleanupClosedConnsIfNeeded(self, shard);
    const progress_now_ns = shard.drain_hot.last_now_ns;
    if (shard.drain_hot.last_heartbeat_written_ns != progress_now_ns) {
        shard.drain_hot.last_heartbeat_written_ns = progress_now_ns;
        runtime_entry.last_heartbeat_ns = progress_now_ns;
        runtime_entry.last_progress_ns = progress_now_ns;
    }
    return work;
}

pub const runtimeIsRunning = __runtime_recovery.runtimeIsRunning;

noinline fn slowRunningRuntimeEntry(
    self: *StackRuntime,
    ctx: *runtime_context_mod.RuntimeContext,
) ?*runtime_registry_mod.RuntimeEntry {
    // 未链接 mirror（测试/早期初始化）走旧缓存+registry 慢路径。
    if (ctx.exec_hot.runtime_entry_cache) |entry| {
        if (entry.runtime_id == ctx.runtime_id) return if (entry.state == .running) entry else null;
    }
    const entry = self.runtime_registry.get(ctx.runtime_id) orelse return null;
    ctx.exec_hot.runtime_entry_cache = entry;
    return if (entry.state == .running) entry else null;
}

pub inline fn runningRuntimeEntry(self: *StackRuntime, ctx: *runtime_context_mod.RuntimeContext) ?*runtime_registry_mod.RuntimeEntry {
    // 热行快路径：running_state_mirror 以 mirror_unlinked(0xFF) 表示未链接，
    // running(1) 直接命中 runtime_entry_cache；稳态单次 load+cmp，未链接/非
    // running 分支均为冷路径。
    const mirror_state = ctx.exec_hot.running_state_mirror.load(.acquire);
    if (mirror_state == @intFromEnum(runtime_registry_mod.RuntimeState.running)) {
        @branchHint(.likely);
        return ctx.exec_hot.runtime_entry_cache;
    }
    if (mirror_state == runtime_context_mod.ExecHot.mirror_unlinked) {
        @branchHint(.unlikely);
        return slowRunningRuntimeEntry(self, ctx);
    }
    return null;
}

fn driveOneToOne(self: *StackRuntime, timeout_ms: i32) !usize {
    // AppRuntime 在全局数组中预留非 IO 分片槽位，但这些
    // 槽位没有 AF_XDP Queue Owner，并由其 App worker 驱动。
    // 遗留的一对一循环绝不能对它们调用 drainRuntimeRx。
    const active_shards = if (self.config.backend == .af_xdp)
        @min(self.config.af_xdp_queue_count, @as(u32, @intCast(self.shards.len)))
    else
        @as(u32, @intCast(self.shards.len));
    var has_immediate_work = false;
    for (self.shards[0..active_shards]) |*shard| {
        if (shard.sessionTable().pendingDepth() > 0) {
            has_immediate_work = true;
            break;
        }
    }
    if (timeout_ms > 0 and !has_immediate_work) {
        _ = try self.backend.poll(timeout_ms);
    } else {
        _ = try self.backend.poll(0);
    }
    var total: usize = 0;
    for (self.shards[0..active_shards]) |*shard| {
        const runtime_entry = self.runningRuntimeEntry(shard.runtime_context) orelse continue;
        if (self.backend.selectQueue) |select_queue| select_queue(shard.queue_id);
        if (shard.queue_runtime) |queue_runtime| {
            _ = queue_runtime.drainRxOwnerCommands(shard.worker_id, std.math.maxInt(usize)) catch |err| {
                std.log.err("RX owner command drain queue={} failed: {}", .{ shard.queue_id, err });
                continue;
            };
        }
        if (shard.runtime_context.rxDepth() > 0 and runtime_entry.queue_id != null) {
            _ = self.drainRuntimeRx(@intCast(shard.runtime_context.runtime_id), self.config.protocol_ingest_budget) catch |err| {
                std.log.err("runtime RX drain {} failed: {}", .{ shard.runtime_context.runtime_id, err });
                continue;
            };
        }
        total += shard.driveCompletions(&self.backend, timeout_ms) catch |err| {
            std.log.err("queue-local Runtime {} failed: {}; entering crash recovery", .{ shard.queue_id, err });
            self.recoverRuntime(shard.runtime_context.runtime_id) catch |recovery_err| {
                std.log.err("queue-local Runtime {} recovery failed: {}; Runtime remains stopped", .{ shard.queue_id, recovery_err });
            };
            continue;
        };
        const progress_now_ns = monotonicNowNs();
        runtime_entry.last_heartbeat_ns = progress_now_ns;
        runtime_entry.last_progress_ns = progress_now_ns;
        cleanupClosedConns(self, shard);
    }
    return total;
}

pub const cleanupClosedConns = __runtime_recovery.cleanupClosedConns;

pub const dispatchTxEnvelope = __tx_aggregate.dispatchTxEnvelope;

pub const aggregateEngineTx = __tx_aggregate.aggregateEngineTx;

fn findFallbackEngine(self: *StackRuntime) ?*zlink.Engine {
    for (self.shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            return engine;
        }
    }
    return null;
}

pub fn freePacket(self: *StackRuntime, pkt: *zlink.buffer.PacketBuf) void {
    // 当后端报告短发送或错误时，TX 报文可能已处于 completion 所有权下。
    // 在将物理缓冲区归还其 UMEM 所有者之前，
    // 先回收逻辑租约。
    if (pkt.completion_cb) |cb| {
        pkt.completion_cb = null;
        cb(pkt);
    }
    // AppRuntime 报文从 App 拥有的协议池分配。其
    // 物理所有者刻意位于守护进程 IO 分片数组之外。
    if (pkt.free_cb) |cb| {
        pkt.free_cb = null;
        cb(pkt);
        return;
    }
    // 交接会改变逻辑租约所有者，但绝不改变物理 UMEM
    // 所有者。先释放逻辑租约，再通过 owner_core 回收。
    const logical_owner_idx: usize = pkt.lease_queue;
    const physical_owner_idx: usize = pkt.owner_core;
    if (logical_owner_idx < self.shards.len) {
        if (self.shards[logical_owner_idx].queue_runtime) |queue_runtime| {
            queue_runtime.releaseBuffer(queue_runtime.ownerId(), @as(u32, @truncate(@intFromPtr(pkt)))) catch |err| {
                if (err != error.UnknownBuffer) {
                    std.log.err("freePacket: queue-local lease release failed queue={} buffer={}: {}", .{ self.shards[logical_owner_idx].queue_id, @as(u32, @truncate(@intFromPtr(pkt))), err });
                }
            };
        }
    }
    if (physical_owner_idx < self.shards.len) {
        if (self.shards[physical_owner_idx].protocolEngine()) |engine| {
            engine.pool.free(pkt);
            return;
        }
    }
    if (self.findFallbackEngine()) |fallback_eng| {
        fallback_eng.pool.free(pkt);
    } else {
        std.log.err("freePacket: no engine available to free packet 0x{x}", .{@intFromPtr(pkt)});
    }
}

// Detached TX 函数已迁移至 runtime_detached_tx.zig
pub const abortDetachedEnvelope = __detached_tx.abortDetachedEnvelope;
pub const purgePendingTxEnvelopes = __detached_tx.purgePendingTxEnvelopes;
pub const purgePendingTx = __detached_tx.purgePendingTx;
pub const claimDetachedFallbacks = __detached_tx.claimDetachedFallbacks;
pub const claimAllDetachedFallbacks = __detached_tx.claimAllDetachedFallbacks;
pub const purgePendingTxEnvelope = __detached_tx.purgePendingTxEnvelope;

// flushTxAggQueue 已迁移至 tx_aggregate.zig（__tx_aggregate.flushTxAggQueue）

fn getTotalPackets(self: *StackRuntime) usize {
    var total: usize = 0;
    for (self.shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            total += engine.stats.rx_frames;
        }
    }
    return total;
}

pub fn driveOnce(self: *StackRuntime) !usize {
    const now_ns = monotonicNowNs();
    var total: usize = 0;
    for (self.shards, 0..) |*shard, shard_idx| {
        total += try shard.driveAt(&self.backend, now_ns);
        output_sink_compat.flushShardFast(self.completion_sink, @intCast(shard_idx));
    }
    return total;
}

pub fn driveAndPublish(self: *StackRuntime) !usize {
    // 外层循环只读一次时钟，供本轮所有 shard 复用，避免每 shard 一次 clock_gettime。
    const now_ns = monotonicNowNs();
    var total: usize = 0;
    for (self.shards, 0..) |*shard, shard_idx| {
        total += try shard.driveAndPublish(&self.backend, now_ns);
        output_sink_compat.flushShardFast(self.completion_sink, @intCast(shard_idx));
    }
    return total;
}

pub fn driveAndPublishOn(self: *StackRuntime, worker_id: u16) !usize {
    if (worker_id >= self.shards.len) return 0;
    const result = try self.shards[worker_id].driveAndPublish(&self.backend, monotonicNowNs());
    output_sink_compat.flushShardFast(self.completion_sink, worker_id);
    return result;
}

pub fn driveAt(self: *StackRuntime, now_ns: u64) !usize {
    // 显式时钟测试钩子：保持 completion 可供 zig_api.reap() 处理。
    var total: usize = 0;
    const active_count = self.activeProtocolShardCount();
    for (self.shards[0..active_count]) |*shard| {
        total += try shard.driveAt(&self.backend, now_ns);
    }
    return total;
}

pub fn activeProtocolShardCount(self: *const StackRuntime) usize {
    const configured = if (self.config.backend == .af_xdp)
        self.config.af_xdp_queue_count
    else
        self.config.workers;
    return @min(@as(usize, @intCast(configured)), self.shards.len);
}

/// 精确驱动一个 Queue Owner。AF_XDP 使用线程本地队列上下文，
/// 因此先选择 owner 再访问后端是契约的一部分。
pub fn driveAtOnQueue(self: *StackRuntime, queue_id: u32, now_ns: u64) !usize {
    const shard = self.shardForQueue(queue_id) orelse return error.BadFd;
    if (self.active_backend == .af_xdp) {
        af_xdp_backend.setCurrentBackendQueue(queue_id, @intCast(shard.worker_id));
    }
    return shard.driveAt(&self.backend, now_ns);
}

pub fn waitShutdownFlag(self: *StackRuntime, timeout_ms: i32) !bool {
    const start_ms: i64 = @intCast(os_compat.time.milliTimestamp());
    const deadline_opt: ?i64 = if (timeout_ms < 0) null else start_ms + @as(i64, timeout_ms);
    while (!self.shutdown_requested) {
        if (deadline_opt) |dl| {
            const now: i64 = @intCast(os_compat.time.milliTimestamp());
            if (now >= dl) return false;
        }
        os_compat.time.sleepMs(1);
    }
    return true;
}

pub fn injectTestRx(self: *StackRuntime, frame: []const u8) !void {
    if (self.active_backend != .tap) return error.NotSupported;
    try tap_backend.injectRx(frame);
}

pub fn injectBatchTestRx(self: *StackRuntime, frames: [][]const u8) !void {
    if (self.active_backend != .tap) return error.NotSupported;
    try tap_backend.injectBatchTestRx(frames);
}

pub fn readTestTx(self: *StackRuntime, out: []u8) !usize {
    if (self.active_backend != .tap) return error.NotSupported;
    return tap_backend.readTx(out);
}

// 调试导出函数已迁移至 runtime_debug_exports.zig（__debug_exports）
// 通过 pub const 委托 re-export，调用方代码无需修改。
pub const debugConn = __debug_exports.debugConn;

pub const debugListener = __debug_exports.debugListener;

pub const debugRuntime = __debug_exports.debugRuntime;
pub const debugAppRuntimeSnapshot = __debug_exports.debugAppRuntimeSnapshot;
pub const debugAppRuntimes = __debug_exports.debugAppRuntimes;
pub const debugIoPlane = __debug_exports.debugIoPlane;
pub const debugRecentCompletions = __debug_exports.debugRecentCompletions;
pub const debugRecentTestRx = __debug_exports.debugRecentTestRx;
pub const debugRecentTestTx = __debug_exports.debugRecentTestTx;
pub const afXdpQueueSnapshot = __debug_exports.afXdpQueueSnapshot;
pub const debugAfXdp = __debug_exports.debugAfXdp;

// monotonicNowNs 已移至 runtime_tx.zig
