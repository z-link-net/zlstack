//! 队列调度与工作线程轮询驱动（runtime_scheduler）
//! 从 runtime.zig 拆分：多队列 DRR 调度、队列 Backlog 统计与主调度循环。
const std = @import("std");
const worker_mod = @import("../worker/worker.zig");
const stage_scheduler_mod = @import("stage_scheduler.zig");
const tx_helpers = @import("runtime_tx.zig");
const tx_aggregate = @import("../datapath/tx_aggregate.zig");
const runtime_recovery = @import("runtime_recovery.zig");
const StackRuntime = @import("runtime.zig").StackRuntime;

pub const QueueScheduleAccounting = struct {
    rounds: u64 = 0,
    ready_picks: u64 = 0,
    fallback_picks: u64 = 0,
    backlog_samples: u64 = 0,
    backlog_peak: u64 = 0,
};

pub fn queueScheduleAccounting(self: *const StackRuntime) QueueScheduleAccounting {
    return .{
        .rounds = self.queue_schedule_rounds.load(.monotonic),
        .ready_picks = self.queue_schedule_ready_picks.load(.monotonic),
        .fallback_picks = self.queue_schedule_fallback_picks.load(.monotonic),
        .backlog_samples = self.queue_schedule_backlog_samples.load(.monotonic),
        .backlog_peak = self.queue_schedule_backlog_peak.load(.monotonic),
    };
}

pub fn queueOwnerBacklog(shard: *const worker_mod.AppRuntimeWorker) usize {
    var depth = shard.runtime_context.rxDepth();
    if (shard.queue_runtime) |queue_runtime| depth += queue_runtime.rxOwnerCommandDepth();
    depth += @constCast(&shard.app_tx_descriptor_mailbox).depth();
    if (@constCast(shard).protocolEngine()) |engine| depth += engine.tx.tx_ring.depth();
    return depth;
}

/// 活跃的多队列数据面。每个 AF_XDP 队列由其自己的
/// AppRuntimeWorker 驱动，并拥有其 Engine、协议状态、TX 邮箱与环。
pub fn driveQueueLocal(self: *StackRuntime, timeout_ms: i32) !usize {
    self.refreshRuntimePressure();
    const queue_count = @min(self.config.af_xdp_queue_count, @as(u32, @intCast(self.shards.len)));
    var total: usize = 0;
    var ready = [_]bool{false} ** stage_scheduler_mod.MaxEntries;
    var selected = [_]bool{false} ** stage_scheduler_mod.MaxEntries;
    const scheduled_count: usize = @min(@as(usize, @intCast(queue_count)), stage_scheduler_mod.MaxEntries);
    _ = self.queue_schedule_rounds.fetchAdd(1, .monotonic);
    for (0..scheduled_count) |index| {
        if (!self.runtimeIsRunning(self.shards[index].runtime_context.runtime_id)) continue;
        const backlog = queueOwnerBacklog(&self.shards[index]);
        _ = self.queue_schedule_backlog_samples.fetchAdd(1, .monotonic);
        var peak = self.queue_schedule_backlog_peak.load(.monotonic);
        while (@as(u64, @intCast(backlog)) > peak) {
            const observed = self.queue_schedule_backlog_peak.cmpxchgWeak(peak, @intCast(backlog), .monotonic, .monotonic);
            if (observed == null) break;
            peak = observed.?;
        }
        ready[index] = backlog != 0;
    }
    var visited: usize = 0;
    while (visited < scheduled_count) : (visited += 1) {
        const index = blk: {
            if (self.stage_scheduler.nextReady(ready[0..scheduled_count])) |hot| {
                _ = self.queue_schedule_ready_picks.fetchAdd(1, .monotonic);
                break :blk hot;
            }
            const cold = self.stage_scheduler.nextUnselected(selected[0..scheduled_count]) orelse break;
            _ = self.queue_schedule_fallback_picks.fetchAdd(1, .monotonic);
            break :blk cold;
        };
        ready[index] = false;
        selected[index] = true;
        const shard = &self.shards[index];
        const runtime_entry = self.runningRuntimeEntry(shard.runtime_context) orelse continue;

        const shard_timeout = if (index == 0) timeout_ms else 0;
        if (self.backend.selectQueue) |select_queue| select_queue(shard.queue_id);
        if (shard.queue_runtime) |queue_runtime| {
            if (queue_runtime.rxOwnerCommandDepth() != 0) {
                _ = queue_runtime.drainRxOwnerCommands(shard.worker_id, self.config.rx_route_budget) catch |err| {
                    std.log.err("RX owner command drain queue={} failed: {}", .{ shard.queue_id, err });
                    continue;
                };
            }
        }

        if (shard.runtime_context.rxDepth() > 0 and runtime_entry.queue_id != null) {
            _ = self.drainRuntimeRx(@intCast(shard.runtime_context.runtime_id), self.config.protocol_ingest_budget) catch |err| {
                std.log.err("runtime RX drain {} failed: {}", .{ shard.runtime_context.runtime_id, err });
                continue;
            };
        }
        total += shard.driveCompletions(&self.backend, shard_timeout) catch |err| {
            std.log.err("queue-local Runtime {} failed: {}; entering crash recovery", .{ shard.queue_id, err });
            self.recoverRuntime(shard.runtime_context.runtime_id) catch |recovery_err| {
                std.log.err("queue-local Runtime {} recovery failed: {}; Runtime remains stopped", .{ shard.queue_id, recovery_err });
            };
            continue;
        };
        const progress_now_ns = tx_helpers.monotonicNowNs();
        runtime_entry.last_heartbeat_ns = progress_now_ns;
        runtime_entry.last_progress_ns = progress_now_ns;
        self.completion_sink.flushShard(@intCast(shard.shard_idx));
        if (shard.protocolEngine() != null and
            (shard.runtime_context.txDepth() != 0 or shard.pendingTxEnvelopeHint() != 0))
        {
            total += try tx_aggregate.flushTxAggQueue(self, shard);
        }
        runtime_recovery.cleanupClosedConns(self, shard);
    }

    return total;
}
