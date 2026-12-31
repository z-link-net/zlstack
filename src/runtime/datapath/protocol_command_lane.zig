//! AppProtocolRuntime 命令通道管理（protocol_command_lane）。
//!
//! 负责跨线程向 AppProtocolRuntime 提交同步/异步协议命令（send, send_batch, recv, close, accept）：
//! - Command 入队、Futex 同步等待、状态门控
//! - Worker 端批量消费与协议分发 (drainProtocolCommands)
//! - 唤醒节流与批处理聚合

const std = @import("std");
const zlink = @import("zlink");
const completion = @import("../../core/completion.zig");
const app_protocol_runtime = @import("../app/app_protocol_runtime.zig");
const AppProtocolRuntime = app_protocol_runtime.AppProtocolRuntime;
const ProtocolCommand = app_protocol_runtime.ProtocolCommand;
const ProtocolCommandWakeFn = app_protocol_runtime.ProtocolCommandWakeFn;

pub fn enqueueProtocolCommand(self: *AppProtocolRuntime, command: *ProtocolCommand) !void {
    _ = self.command_lane.admissions.fetchAdd(1, .seq_cst);
    defer _ = self.command_lane.admissions.fetchSub(1, .seq_cst);
    if (self.command_lane.state.load(.seq_cst) != .enabled) {
        _ = self.command_lane.rejected.fetchAdd(1, .monotonic);
        return error.RuntimeNotReady;
    }
    if (!self.command_lane.queue.push(command)) {
        _ = self.command_lane.rejected.fetchAdd(1, .monotonic);
        return error.WouldBlock;
    }
    _ = self.command_lane.enqueued.fetchAdd(1, .monotonic);
    notifyProtocolCommand(self);
}

fn notifyProtocolCommand(self: *AppProtocolRuntime) void {
    // push 后消费者可能已排空该命令；独立 pending 位会被迟到生产者重新置位，
    // 从而抑制下一次真正需要的通知。每次发布都进入 worker 的 sleeping 握手。
    if (self.command_lane.wake_fn) |wake_fn| {
        if (self.command_lane.wake_user_data) |user_data| wake_fn(user_data);
    }
}

test "protocol_command_lane: late notification after drain cannot suppress the next sleeping wake" {
    const Probe = struct {
        sleeping: bool = false,
        wakes: usize = 0,
        fn wake(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.sleeping) self.wakes += 1;
        }
    };
    const cfg = @import("../../config.zig").Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try app_protocol_runtime.AppRuntimeHandle.init(0x8030, 1), 0, cfg);
    defer runtime.deinit();
    var probe = Probe{};
    runtime.setProtocolCommandWakeFn(Probe.wake, &probe);
    runtime.enableProtocolCommandLane();
    var first = ProtocolCommand{ .kind = .close, .handle = 1, .data = &.{} };
    // 截在真实生产路径 push 与 notify 之间，消费者已排空 first。
    try std.testing.expect(runtime.command_lane.queue.push(&first));
    var popped: [1]?*ProtocolCommand = undefined;
    try std.testing.expectEqual(@as(usize, 1), runtime.command_lane.queue.popBatch(&popped));
    notifyProtocolCommand(runtime);
    try std.testing.expectEqual(@as(usize, 0), probe.wakes);
    probe.sleeping = true;
    var second = ProtocolCommand{ .kind = .close, .handle = 2, .data = &.{} };
    try runtime.enqueueProtocolCommand(&second);
    try std.testing.expectEqual(@as(usize, 1), probe.wakes);
    try std.testing.expectEqual(@as(usize, 1), runtime.command_lane.queue.popBatch(&popped));
    try std.testing.expect(popped[0] == &second);
}

/// 命令等待/完成入队共用的自旋上限（超过后转 futex 睡眠或 sched_yield）。
const protocol_spin_limit: usize = 2048;

pub fn waitProtocolCommand(self: *AppProtocolRuntime, command: *ProtocolCommand) !void {
    var spins: usize = 0;
    while (!command.done.load(.acquire)) : (spins += 1) {
        if (spins < protocol_spin_limit) {
            std.atomic.spinLoopHint();
        } else {
            command.waiter_sleeping.store(true, .seq_cst);
            if (command.done.load(.seq_cst)) {
                command.waiter_sleeping.store(false, .monotonic);
                break;
            }
            const observed = command.done_seq.load(.acquire);
            var timeout = std.os.linux.timespec{ .sec = 0, .nsec = @intCast(@as(u64, self.cfg.protocol_command_wait_us) * std.time.ns_per_us) };
            _ = std.os.linux.futex(
                @ptrCast(&command.done_seq),
                .{ .cmd = .WAIT, .private = true },
                observed,
                .{ .timeout = &timeout },
                null,
                0,
            );
            command.waiter_sleeping.store(false, .monotonic);
        }
    }
    if (command.result_error) |err| return err;
}

pub fn submitProtocolCommand(self: *AppProtocolRuntime, command: *ProtocolCommand) !void {
    try enqueueProtocolCommand(self, command);
    try waitProtocolCommand(self, command);
}

/// Stage1:命令完成的两种归宿。同步命令走 futex done_seq 发布唤醒等待者;
/// 异步 LENT 命令推入 App done 队列由 IO drain 线程批量收割。
/// done 队列容量 ≥ slot 总数且 slot 未收割不会重投递,push 仅可能因 MP
/// 锁瞬时竞争失败,自旋/yield 重试直至成功——命令绝不可丢(丢失即 chunk
/// 泄漏与 pending 计数失真)。
pub fn dispatchCommandCompletion(command: *ProtocolCommand) void {
    if (command.async_done) {
        const queue = command.done_queue orelse {
            completeProtocolCommand(command);
            return;
        };
        var spins: usize = 0;
        while (!queue.push(command)) {
            spins += 1;
            if (spins < protocol_spin_limit) std.atomic.spinLoopHint() else _ = std.os.linux.sched_yield();
        }
        return;
    }
    completeProtocolCommand(command);
}

pub fn completeProtocolCommand(command: *ProtocolCommand) void {
    // 等待者拥有命令存储，一旦 done 可见即可销毁它。
    // 在发布该最终标志前完成所有 futex 访问。
    // done 之前的唤醒可能导致一次额外定时等待（至多 100 us）。
    command.done_seq.store(1, .seq_cst);
    if (command.waiter_sleeping.load(.seq_cst)) {
        _ = std.os.linux.futex(
            @ptrCast(&command.done_seq),
            .{ .cmd = .WAKE, .private = true },
            std.math.maxInt(u32),
            .{ .val2 = 0 },
            null,
            0,
        );
    }
    command.done.store(true, .seq_cst);
}

pub fn enableProtocolCommandLane(self: *AppProtocolRuntime) void {
    self.lockCommandGate();
    defer self.unlockCommandGate();
    self.command_lane.state.store(.enabled, .seq_cst);
}

pub fn setProtocolCommandWakeFn(
    self: *AppProtocolRuntime,
    wake_fn: ?ProtocolCommandWakeFn,
    user_data: ?*anyopaque,
) void {
    self.lockCommandGate();
    self.command_lane.wake_user_data = user_data;
    self.command_lane.wake_fn = wake_fn;
    self.unlockCommandGate();
}

pub fn disableProtocolCommandLane(self: *AppProtocolRuntime) void {
    self.lockCommandGate();
    self.command_lane.state.store(.draining, .seq_cst);
    while (self.command_lane.admissions.load(.seq_cst) != 0) {
        std.atomic.spinLoopHint();
    }
    self.rejectPendingProtocolCommands();
    while (self.command_lane.inflight.load(.acquire) != 0) {
        std.atomic.spinLoopHint();
    }
    self.command_lane.state.store(.disabled, .seq_cst);
    self.unlockCommandGate();
}

pub fn drainProtocolCommands(self: *AppProtocolRuntime, budget: usize) !usize {
    if (budget == 0) return 0;
    if (self.command_lane.queue.len() == 0) return 0;
    // 归因入口标注（立项 20261106 特性二）：命令通道批量执行归 control 角色，
    // 在本入口标注一次即覆盖本作用域内全部嵌套取锁点（含尾部 notifyPendingCompletions）。
    const prev_caller = app_protocol_runtime.enterLockCaller(.control);
    defer app_protocol_runtime.exitLockCaller(prev_caller);
    var command_items: [app_protocol_runtime.PROTOCOL_COMMAND_BATCH_CAPACITY]?*ProtocolCommand = undefined;
    var pop_limit: usize = @min(command_items.len, budget, app_protocol_runtime.PROTOCOL_COMMAND_LOCK_SLICE);
    if (self.close_barrier_fn) |barrier| {
        var idx: usize = 0;
        while (idx < pop_limit) : (idx += 1) {
            const maybe_command = self.command_lane.queue.peekAt(idx) orelse break;
            if (maybe_command) |command| {
                if (command.kind == .close and barrier(self.close_barrier_user_data, self.shard_index, command.handle)) {
                    pop_limit = idx;
                    break;
                }
            }
        }
    }
    if (pop_limit == 0) return 0;
    const count = blk: {
        _ = self.command_lane.admissions.fetchAdd(1, .seq_cst);
        defer _ = self.command_lane.admissions.fetchSub(1, .seq_cst);
        if (self.command_lane.state.load(.seq_cst) != .enabled) return 0;
        const popped = self.command_lane.queue.popBatch(command_items[0..pop_limit]);
        var inflight: usize = 0;
        for (command_items[0..popped]) |maybe_command| {
            if (maybe_command != null) inflight += 1;
        }
        if (inflight != 0) _ = self.command_lane.inflight.fetchAdd(inflight, .acq_rel);
        break :blk popped;
    };
    if (count == 0) return 0;

    const owner_id = self.context.enterConfiguredExecution() catch |err| {
        for (command_items[0..count]) |maybe_command| {
            if (maybe_command) |command| {
                command.result_error = err;
                _ = self.command_lane.rejected.fetchAdd(1, .monotonic);
                dispatchCommandCompletion(command);
                _ = self.command_lane.inflight.fetchSub(1, .acq_rel);
            }
        }
        return count;
    };
    defer self.context.leaveExecution(owner_id) catch |leave_err| {
        std.log.err("AppProtocolRuntime command execution owner release failed app={} shard={} owner={} err={}", .{ self.app.slot, self.shard_index, owner_id, leave_err });
    };
    // 本批命令目标为同一 AppShard Engine。为整个有界批次
    // 复用一次协议锁获取；每条命令
    // 仍按 FIFO 顺序在其生产者观察到 done 前完成。
    self.lockProtocol();
    var notify_completions = false;
    for (command_items[0..count]) |maybe_command| {
        const command = maybe_command orelse continue;
        switch (command.kind) {
            .send => {
                const result = self.sendLocked(command.handle, command.data);
                if (result) |bytes| {
                    command.result_bytes = bytes;
                } else |err| {
                    command.result_error = err;
                }
            },
            .send_lent => {
                if (command.app) |app| {
                    const result = self.sendLentLocked(app, command.handle, command.chunk_idx, command.generation, command.data);
                    if (result) |res| {
                        command.result_bytes = res.bytes;
                        command.transferred_ownership = res.transferred_ownership;
                    } else |err| {
                        command.result_error = err;
                    }
                } else {
                    command.result_error = error.BadFd;
                }
            },
            .send_batch => {
                _ = self.command_lane.send_batch_commands.fetchAdd(1, .monotonic);
                _ = self.command_lane.send_batch_items.fetchAdd(command.batch.len, .monotonic);
                for (command.batch) |*item| {
                    const result = self.sendLocked(item.handle, item.data);
                    if (result) |bytes| {
                        item.result_bytes = bytes;
                        item.result_done = true;
                        if (bytes < item.data.len) break;
                    } else |err| {
                        item.result_error = err;
                        item.result_done = true;
                        if (err == error.WouldBlock or err == error.NoMem) break;
                    }
                }
            },
            .send_lent_batch => {
                _ = self.command_lane.send_batch_commands.fetchAdd(1, .monotonic);
                _ = self.command_lane.send_batch_items.fetchAdd(command.lent_batch.len, .monotonic);
                if (command.app) |app| {
                    for (command.lent_batch) |*item| {
                        const result = self.sendLentLocked(app, item.handle, item.chunk_idx, item.generation, item.data);
                        if (result) |res| {
                            item.result_bytes = res.bytes;
                            item.transferred_ownership = res.transferred_ownership;
                            item.result_done = true;
                            if (res.bytes < item.data.len) break;
                        } else |err| {
                            item.result_error = err;
                            item.result_done = true;
                            if (err == error.WouldBlock or err == error.NoMem) break;
                        }
                    }
                } else {
                    for (command.lent_batch) |*item| {
                        item.result_error = error.BadFd;
                        item.result_done = true;
                    }
                }
            },
            .recv => {
                const result = self.recvCopyLocked(command.handle, command.output);
                if (result) |bytes| {
                    command.result_bytes = bytes;
                } else |err| {
                    command.result_error = err;
                }
            },
            .close => self.closeLocked(command.handle) catch |err| {
                command.result_error = err;
            },
            .accept => {
                notify_completions = true;
                command.result_handle = self.acceptLocked(command.handle) catch |err| blk: {
                    command.result_error = err;
                    break :blk 0;
                };
            },
        }
        _ = self.command_lane.executed.fetchAdd(1, .monotonic);
        dispatchCommandCompletion(command);
        _ = self.command_lane.inflight.fetchSub(1, .acq_rel);
    }
    self.unlockProtocol();
    if (notify_completions) self.notifyPendingCompletions();
    return count;
}

pub fn rejectPendingProtocolCommands(self: *AppProtocolRuntime) void {
    while (true) {
        var command_items: [64]?*ProtocolCommand = undefined;
        const count = self.command_lane.queue.popBatch(&command_items);
        if (count == 0) break;
        for (command_items[0..count]) |maybe_command| {
            const command = maybe_command orelse continue;
            command.result_error = error.RuntimeNotReady;
            _ = self.command_lane.rejected.fetchAdd(1, .monotonic);
            dispatchCommandCompletion(command);
        }
    }
}

pub fn notifyPendingCompletions(self: *AppProtocolRuntime) void {
    var batch: [16]completion.Completion = undefined;
    self.lockProtocol();
    var count: usize = 0;
    if (self.completion_fn != null) {
        while (count < batch.len) : (count += 1) {
            batch[count] = self.pollCompletion() orelse break;
        }
    }
    self.unlockProtocol();
    self.notifyCompletions(batch[0..count]);
}

pub fn lockCommandGate(self: *AppProtocolRuntime) void {
    while (self.command_lane.gate.cmpxchgWeak(false, true, .acquire, .monotonic) != null)
        std.atomic.spinLoopHint();
}

pub fn unlockCommandGate(self: *AppProtocolRuntime) void {
    self.command_lane.gate.store(false, .release);
}
