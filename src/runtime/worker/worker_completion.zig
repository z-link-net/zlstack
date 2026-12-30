//! Engine completion 驱动（worker_completion）
//! 从 app_runtime_worker.zig 拆分：completion 队列、engine 事件发布、
//! publishAndDrain/driveCompletions。
const std = @import("std");
const zlink = @import("zlink");
const completion = @import("../../core/completion.zig");
const backend_trait = @import("../../backend/trait.zig");
const trace = @import("../../observability/trace.zig");
const monotonicNowNs = @import("worker_sched.zig").monotonicNowNs;
const AppRuntimeWorker = @import("../app/app_runtime_worker.zig").AppRuntimeWorker;
// completion 组需要调用 telemetry 的看门狗
const worker_telemetry_mod = @import("worker_telemetry.zig");

pub fn queueCompletion(self: *AppRuntimeWorker, comp: completion.Completion) !void {
    try self.sessionTable().pushCompletion(comp);
}

pub fn publishEngineEvent(self: *AppRuntimeWorker, ev: zlink.Event) !void {
    if (try self.processSingleEvent(ev)) |comp| {
        try self.queueCompletion(comp);
    }
}

pub fn publishAndDrain(self: *AppRuntimeWorker) !usize {
    try self.enterExecutionLoop();
    defer self.runtime_context.leaveExecution(self.worker_id) catch |err| {
        std.log.err("AppRuntimeWorker publish execution owner release failed queue={} worker={} err={}", .{ self.queue_id, self.worker_id, err });
    };
    return publishAndDrainInExecution(self);
}

/// STAGE3: publishAndDrain 的内层实现——调用方须已持有执行上下文。
/// §12.76: 空轮快路径内联到调用方（每轮 driveCompletionsInExecution 末尾
/// 调用）：engine 无 pending 事件且无 dirty listener 时直接返回 0，避免
/// 每轮进入原 0x218 栈帧 + 内联 drainEngineSignals 的慢函数（cycles 2.42%）。
pub inline fn publishAndDrainInExecution(self: *AppRuntimeWorker) !usize {
    if (self.protocolEngine()) |engine| {
        if (engine.eventQueueDepth() == 0 and !self.sessionTable().hasDirtyListeners()) return 0;
    } else if (!self.sessionTable().hasDirtyListeners()) {
        return 0;
    }
    return publishAndDrainSlow(self);
}

noinline fn publishAndDrainSlow(self: *AppRuntimeWorker) !usize {
    const event_budget = self.cfg_hot.engine_event_budget;
    const delivery_budget = self.cfg_hot.shm_delivery_budget;
    const drained = try self.drainEngineSignalsBudgeted(event_budget);
    const published = try self.sessionTable().publishPending(delivery_budget);
    return drained + published;
}

pub fn driveCompletions(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, timeout_ms: i32) !usize {
    try self.enterExecutionLoop();
    defer self.runtime_context.leaveExecution(self.worker_id) catch |err| {
        std.log.err("AppRuntimeWorker completion execution owner release failed queue={} worker={} err={}", .{ self.queue_id, self.worker_id, err });
    };
    return driveCompletionsInExecution(self, backend, timeout_ms);
}

/// 调用方须已持有执行上下文（owner 保护由外层承担）。供 driveQueueLocalShard
/// 在整轮 IO 驱动外层进入后直调，避免内层重复 enter/leave。
pub fn driveCompletionsInExecution(self: *AppRuntimeWorker, backend: *const @import("../../backend/trait.zig").BackendOps, timeout_ms: i32) !usize {
    const cfg = self.cfg_hot;
    // P0-CPU-OPT 2026-08-01: clock_gettime 节流。KVM 虚拟化环境下
    // clock_gettime（libc→vDSO→kvm-clock）实测 ~180ns/次，曾被每轮调用。
    // §12.72: §12.71 曾试 8→16 轮（~340µs），profile 无可测收益且放宽了
    // now_ns 最大陈旧度，保守回退为 8 轮（~170µs @ ~47k poll/s/worker）。
    self.completion_poll_tick +%= 1;
    const refresh_clock = (self.completion_poll_tick & 7) == 0;
    const now_ns: u64 = if (refresh_clock) monotonicNowNs() else self.drain_hot.last_now_ns;
    if (refresh_clock) self.drain_hot.last_now_ns = now_ns;
    if (self.is_io_worker and (cfg.completion_poll_interval == 1 or (self.completion_poll_tick % cfg.completion_poll_interval) == 1)) {
        const do_sample = self.completion_poll_tick % 64 == 0;
        const poll_t0 = if (do_sample) monotonicNowNs() else 0;
        const poll_timeout = if (timeout_ms != 0 and self.runtime_context.hasRxOwnerCommandWork()) 0 else timeout_ms;
        _ = try backend.poll(poll_timeout);
        self.shard_stage_stats.poll_calls += 1;
        trace.emit(.poll, 0, 1);
        if (do_sample) {
            const poll_ns = monotonicNowNs() - poll_t0;
            self.shard_stage_stats.poll_ns += poll_ns;
            if (poll_ns > self.shard_stage_stats.poll_max_ns) {
                self.shard_stage_stats.poll_max_ns = poll_ns;
            }
        }
    }
    // 诊断看门狗按 64 轮采样：其 4 项 stage 计数/连接数读取与快照写回在
    // 每轮调用时占 ~0.85% daemon 采样；停滞判定仍由真实时间 1s 节流兜底。
    if ((self.completion_poll_tick & 63) == 0) {
        worker_telemetry_mod.maybeLogNoProgressWatchdog(self);
    }
    // 调用方(外层 driveCompletions / driveQueueLocalShard)已持有执行上下文,
    // 内层直调同一 owner 保护下的实现，省掉每轮嵌套的 enter/leave 对。
    try self.driveEngineInExecution(backend, now_ns);
    return publishAndDrainInExecution(self);
}
