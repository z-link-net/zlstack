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
pub fn publishAndDrainInExecution(self: *AppRuntimeWorker) !usize {
    const event_budget = self.cfg.engine_event_budget;
    const delivery_budget = self.cfg.shm_delivery_budget;
    const drained = try self.drainEngineSignalsBudgeted(event_budget);
    const published = try self.sessionTable().publishPending(delivery_budget);
    return drained + published;
}

pub fn driveCompletions(self: *AppRuntimeWorker, backend: @import("../../backend/trait.zig").BackendOps, timeout_ms: i32) !usize {
    try self.enterExecutionLoop();
    defer self.runtime_context.leaveExecution(self.worker_id) catch |err| {
        std.log.err("AppRuntimeWorker completion execution owner release failed queue={} worker={} err={}", .{ self.queue_id, self.worker_id, err });
    };
    return driveCompletionsInExecution(self, backend, timeout_ms);
}

/// 调用方须已持有执行上下文（owner 保护由外层承担）。供 driveQueueLocalShard
/// 在整轮 IO 驱动外层进入后直调，避免内层重复 enter/leave。
pub fn driveCompletionsInExecution(self: *AppRuntimeWorker, backend: @import("../../backend/trait.zig").BackendOps, timeout_ms: i32) !usize {
    const cfg = self.cfg;
    // P0-CPU-OPT 2026-08-01: clock_gettime 节流。KVM 虚拟化环境下
    // clock_gettime 内核路径 ~15µs/次（pvclock/ktime 链），忙轮询每轮
    // 1 次实测占 IO worker ~15% CPU。now_ns 每 8 轮刷新（~1.4ms 精度
    // 在 5.6k Hz 轮询率下），满足协议定时器 1ms 精度需求；收到包时
    // 立即强制刷新保证时序准确。
    self.completion_poll_tick +%= 1;
    const refresh_clock = (self.completion_poll_tick & 7) == 0;
    const now_ns: u64 = if (refresh_clock) monotonicNowNs() else self.last_now_ns;
    if (refresh_clock) self.last_now_ns = now_ns;
    if (self.is_io_worker and (cfg.completion_poll_interval == 1 or (self.completion_poll_tick % cfg.completion_poll_interval) == 1)) {
        const do_sample = self.completion_poll_tick % 64 == 0;
        const poll_t0 = if (do_sample) monotonicNowNs() else 0;
        _ = try backend.poll(timeout_ms);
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
