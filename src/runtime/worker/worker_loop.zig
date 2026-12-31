//! worker_loop.zig — AppRuntimeWorker 主循环（worker_loop）
//
//! 2026-09-09: 从巨石源文件 app_runtime_worker.zig 拆出的 Worker
//! 主循环关注点：
//! - selectedExecutionMode / enterExecutionLoop：执行模式与执行权进入/离开
//! - driveEngine：单轮驱动（free 回收、TX owner 命令、RX ingest、engine flush）
//! - drainEngineSignals / drainEngineSignalsBudgeted：engine 事件 → completion
//! - advanceWithBudget：协议推进预算管理
//! - processSingleEvent：engine 事件 → worker 会话状态推进 + Completion
//! - driveAndPublish / driveOnce / driveAt：不同驱动的入口
//
//! 这些函数接收 *AppRuntimeWorker 参数（与 tx_egress/physical_rx_reclaim
//! 相同的叶子模块模式），app_runtime_worker.zig 的同名方法变为薄委托。
const std = @import("std");
const config_mod = @import("../../config.zig");
const builtin = @import("builtin");
const session_mod = @import("../../core/session.zig");
const completion = @import("../../core/completion.zig");
const zlink = @import("zlink");
const build_options = @import("build_options");
const trace = @import("../../observability/trace.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const rx_batch_mod = @import("../datapath/rx_batch.zig");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;
const worker_util = @import("worker_util.zig");
const monotonicNowNs = worker_util.monotonicNowNs;
const idle_streak_threshold = worker_util.idle_streak_threshold;
const __worker_telemetry = @import("worker_telemetry.zig");
const __worker_completion = @import("worker_completion.zig");
const __worker_event_dispatch = @import("worker_event_dispatch.zig");

/// 选定的执行模式（由绑定快照 + worker 角色推导）。
pub fn selectedExecutionMode(self: *const AppRuntimeWorker) runtime_context_mod.RuntimeContext.ExecutionMode {
    if (self.queue_runtime) |queue_runtime| {
        if (queue_runtime.bindingSnapshot()) |snapshot| {
            return if (snapshot.affinity.direct())
                .colocated_queue_owner
            else
                .cross_core_app_worker;
        }
    }
    return .app_worker;
}

/// 进入执行循环：确保执行所有者并标记执行深度。失败时保持原状。
///
/// refreshTxBindingCapability 和 selectedExecutionMode 只在 depth==0（P0-PERF）
/// 时需要（首次进入），重入时 binding capability 不会变化。
pub fn enterExecutionLoop(self: *AppRuntimeWorker) !void {
    // 先查 TLS：嵌套进入无需读取共享 execution_state 原子；未持有时直接进入
    // 后续 owner/mode 校验与状态获取（跨线程占用由 enterExecution 判定 busy）。
    if (self.runtime_context.tlsExecutionDepth() > 0) {
        try self.runtime_context.enterExecutionTls(self.worker_id);
        return;
    }
    // 稳态快路径：绑定戳未变化时跳过 BindingCapability(48B) 复制与
    // selectedExecutionMode 重算（指令画像中本函数 self 5.3%）。
    if (self.queue_runtime != null) {
        // 绑定戳镜像在 ExecHot 热行（与 execution_state 同行），避免每轮读
        // AppIoLane 远端 binding_stamp_cache 冷行。
        const stamp = self.runtime_context.exec_hot.binding_stamp_mirror.load(.acquire);
        if (stamp == self.runtime_context.exec_hot.tx_binding_stamp) {
            self.runtime_context.enterExecution(self.worker_id, self.runtime_context.executionMode()) catch |err| switch (err) {
                error.ExecutionOwnerMismatch, error.ExecutionModeMismatch => {
                    const configured = self.selectedExecutionMode();
                    try self.runtime_context.ensureExecutionOwner(self.worker_id, configured);
                    try self.runtime_context.enterExecution(self.worker_id, configured);
                },
                else => return err,
            };
            return;
        }
        self.refreshTxBindingCapability();
        self.runtime_context.exec_hot.tx_binding_stamp = stamp;
    } else {
        self.refreshTxBindingCapability();
    }
    const mode = self.selectedExecutionMode();
    // 稳态下 owner/mode 已配置：直接进入，省掉 configure 的 depth/owner 原子读与
    // 每轮 mode store；仅首次或重新配置（mismatch）时走完整 ensure 路径。
    self.runtime_context.enterExecution(self.worker_id, mode) catch |err| switch (err) {
        error.ExecutionOwnerMismatch, error.ExecutionModeMismatch => {
            const configured = self.selectedExecutionMode();
            try self.runtime_context.ensureExecutionOwner(self.worker_id, configured);
            try self.runtime_context.enterExecution(self.worker_id, configured);
        },
        else => return err,
    };
}

/// 单轮驱动：回收、TX owner 命令、RX ingest、engine TX flush。
/// AppShard 只负责协议推进/事件发布；物理 TX 提交始终是 QueueOwner 职责。
pub fn driveEngine(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !void {
    try self.enterExecutionLoop();
    defer self.runtime_context.leaveExecution(self.worker_id) catch |err| {
        std.log.err("AppRuntimeWorker execution owner release failed queue={} worker={} err={}", .{ self.queue_id, self.worker_id, err });
    };
    return self.driveEngineInExecution(backend, now_ns);
}

/// STAGE3: driveEngine 的内层实现——调用方须已通过 enterExecutionLoop 持有
/// 执行上下文(owner 保护由外层承担)。供 driveCompletions 消除每轮嵌套的
/// enter/leave(TLS+原子守卫第二次进入);外部单调用方仍走 driveEngine。
pub fn driveEngineInExecution(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !void {
    if (self.hasPendingReclaimWork()) {
        self.processPendingFreePacketsBudgeted(self.cfg_hot.reclaim_budget);
    }
    if (self.tx_owner_commands.depth() != 0) {
        _ = self.drainTxOwnerCommands(self.cfg_hot.tx_submit_budget) catch |err| {
            std.log.err("AppRuntimeWorker TX owner command drain failed queue={} err={}", .{ self.queue_id, err });
        };
    }
    if (self.queue_runtime) |queue_runtime| {
        // 邮箱由生产者驱动；生产者 enqueueRxOwnerCommand(s) 置位属主
        // ExecHot 热行标志，空轮不读邮箱 static_head/tail。
        if (self.runtime_context.takeRxOwnerCommandWork()) {
            const rx_owner_budget: usize = @max(1, self.cfg_hot.rx_owner_command_budget);
            const processed = queue_runtime.drainRxOwnerCommands(self.worker_id, rx_owner_budget) catch |err| blk: {
                self.runtime_context.markRxOwnerCommandWork();
                std.log.err("AppRuntimeWorker RX owner command drain failed queue={} err={}", .{ self.queue_id, err });
                break :blk 0;
            };
            if (processed >= rx_owner_budget) self.runtime_context.markRxOwnerCommandWork();
        }
    }
    self.expireIngressFlows(now_ns);
    const engine = self.protocolEngine() orelse return;
    const tx_budget = if (self.cfg_hot.adaptive_batching)
        self.runtime_context.exec_hot.current_adaptive_budget
    else
        self.cfg_hot.tx_submit_budget;
    _ = self.drainTypedTxDescriptors(engine, tx_budget);
    // queue-0 owner 直接提交借出 chunk（零拷贝 TX）。
    if (self.app_lent_mailbox.depth() != 0) {
        _ = @import("../datapath/tx_egress.zig").drainLentTx(self, engine, tx_budget);
    }
    if (comptime build_options.enable_stage_profiling) {
        var n_rx: usize = 0;
        if (self.is_io_worker) {
            const ingest_t0 = monotonicNowNs();
            n_rx = try self.ingestBackendRx(engine, backend, now_ns);
            const ingest_ns: u64 = monotonicNowNs() - ingest_t0;
            self.shard_stage_stats.ingest_calls += 1;
            self.shard_stage_stats.ingest_ns += ingest_ns;
        }
        if (n_rx > 0) {
            self.drain_hot.idle_streak = 0;
            self.drain_hot.last_rx_ns = now_ns;
        } else {
            self.drain_hot.idle_streak +%= 1;
        }
        // AppShard 负责协议推进/事件发布。
        // 物理 TX 提交仍是 QueueOwner 的职责：
        // 类型化描述符刚刚物化到该
        // owner 的 TX 环中，不能被搁置。
        // P0-PERF: 批量化到 pc_batch 而非每轮 atomic fetchAdd。
        self.pc_batch.incAppShardProtocolDrive();
        if (self.is_io_worker and engine.tx.tx_ring.depth() > 0) {
            _ = try self.flushEngineTx(engine, backend);
        }
    } else {
        var n_rx: usize = 0;
        if (self.is_io_worker) {
            n_rx = self.ingestBackendRx(engine, backend, now_ns) catch 0;
        }
        if (n_rx > 0) {
            self.drain_hot.idle_streak = 0;
            self.drain_hot.last_rx_ns = now_ns;
        } else {
            self.drain_hot.idle_streak +%= 1;
        }
        // AppShard 负责协议推进/事件发布。
        // P0-PERF: 批量化到 pc_batch 而非每轮 atomic fetchAdd。
        self.pc_batch.incAppShardProtocolDrive();
        if (self.is_io_worker and engine.tx.tx_ring.depth() > 0) {
            _ = try self.flushEngineTx(engine, backend);
        }
    }
    // P0-PERF: flow_ctrl 采样、telemetry 和 GC 仅在非空闲时执行；
    // idle_streak >= threshold 时 worker 即将进入休眠，采样/GC 无意义。
    if (self.drain_hot.idle_streak < idle_streak_threshold) {
        // §12.85: flow_ctrl.throttle_active 仅在真实拥塞压力下为 true
        // （fill ring 按消耗量计算压力，健康基线不再误触发）；稳态
        // scale == 1.0 时每 32 轮兜底采样一次，避免每轮 config/atomic 读取；
        // 限流激活或刚关闭需复位 scale 时保持每轮采样以即时恢复。
        if (self.runtime_context.flow_ctrl.throttle_active or (self.completion_poll_tick & 31) == 0) {
            self.runtime_context.flow_ctrl.samplerSample(self.queue_id, now_ns);
        }
        self.probe_update_tick +%= 1;
        __worker_telemetry.sampleWorkerTelemetry(self, engine);
        // P3.2: Per-Worker 分片独立 GC 增量平摊回收（单轮最多 32 个，耗时 < 1.5µs）
        _ = self.shard_gc.runIncrementalGc(self.sessionTable(), 32, now_ns, config_mod.rtTimeWaitReclaimTimeoutMs());
    } else {
        self.probe_update_tick +%= 1;
    }
    // 每次 driveEngine 迭代刷新一次批量化管线计数器。
    // 这将 5000 rps 下约 45k 原子 RMW/s 降至约 240 原子 RMW/s
    //（每次事件循环自旋刷新一批，通常约 60 Hz）。
    self.pc_batch.flush();
}

/// 委托至 worker_event_dispatch.zig 独立控制面派发模块
pub const drainEngineSignals = __worker_event_dispatch.drainEngineSignals;
pub const drainEngineSignalsBudgeted = __worker_event_dispatch.drainEngineSignalsBudgeted;
pub const processSingleEvent = __worker_event_dispatch.processSingleEvent;

/// 在时间/事件预算内推进协议状态机。
pub fn advanceWithBudget(self: *AppRuntimeWorker, now_ns: u64) !void {
    const start_ns = monotonicNowNs();
    const time_budget_ns = @as(u64, self.cfg_hot.advance_time_budget_us) * std.time.ns_per_us;
    try self.runtime_context.advanceWithTimeBudget(now_ns, @max(@as(usize, self.cfg_hot.timer_budget), 1), time_budget_ns);
    const elapsed_ns = monotonicNowNs() - start_ns;
    const budget_ns = time_budget_ns;
    if (budget_ns != 0 and elapsed_ns > budget_ns) {
        self.shard_stage_stats.advance_time_budget_exceeded += 1;
        self.shard_stage_stats.advance_budget_yields += 1;
    }
}

/// 驱动引擎一轮并发布/排空 completion。now_ns 由外层循环缓存传入，避免每轮读时钟。
pub fn driveAndPublish(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
    try self.driveEngine(backend, now_ns);
    return __worker_completion.publishAndDrain(self);
}

/// 驱动引擎一轮并排空 engine 事件（事件预算内）。now_ns 由外层循环缓存传入。
pub fn driveOnce(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
    try self.driveEngine(backend, now_ns);
    try self.enterExecutionLoop();
    defer self.runtime_context.leaveExecution(self.worker_id) catch |err| {
        std.log.err("AppRuntimeWorker driveOnce execution owner release failed queue={} worker={} err={}", .{ self.queue_id, self.worker_id, err });
    };
    return self.drainEngineSignalsBudgeted(self.cfg_hot.engine_event_budget);
}

/// 在指定时刻驱动引擎一轮并发布/排空 completion。
pub fn driveAt(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
    __worker_telemetry.maybeLogNoProgressWatchdog(self);
    try self.driveEngine(backend, now_ns);
    // §12.81: 单步/测试语义：driveEngine 仅按阈值发布，单步入口立即冲刷
    // 全部批次计数（保持 execution_paths/pipeline 单轮可见性）。
    self.pc_batch.flushAll();
    return __worker_completion.publishAndDrain(self);
}
