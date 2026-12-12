//! app_protocol_runtime 内联测试外迁（批次 1）
const std = @import("std");
const config = @import("../config.zig");
const util = @import("../common/util.zig");
const app_handle = @import("../runtime/app/app_handle.zig");
const app_protocol_runtime = @import("../runtime/app/app_protocol_runtime.zig");

const AppRuntimeHandle = app_protocol_runtime.AppRuntimeHandle;
const AppProtocolRuntime = app_protocol_runtime.AppProtocolRuntime;
const State = app_protocol_runtime.State;
const SendBatchItem = app_protocol_runtime.SendBatchItem;
test "app_protocol_runtime: AppProtocolRuntime rejects stale opaque handles after slot reuse" {
    const cfg = config.Config{ .backend = .tap };
    const first = try AppRuntimeHandle.init(0x8003, 1);
    const first_runtime = try AppProtocolRuntime.create(std.testing.allocator, first, 0, cfg);
    const stale_listener = try first_runtime.listen(18100);
    first_runtime.deinit();

    const second = try AppRuntimeHandle.init(0x8003, 2);
    const second_runtime = try AppProtocolRuntime.create(std.testing.allocator, second, 0, cfg);
    defer second_runtime.deinit();
    const current_listener = try second_runtime.listen(18101);
    try std.testing.expect(stale_listener != current_listener);
    try std.testing.expectError(error.BadFd, second_runtime.accept(stale_listener));
    try std.testing.expectError(error.BadFd, second_runtime.close(stale_listener));
    try std.testing.expectEqual(@as(?u16, 18101), second_runtime.listenerPort(current_listener));
}

test "app_protocol_runtime: AppProtocolRuntime send command lane completes synchronously" {
    const cfg = config.Config{ .backend = .tap };
    const handle = try AppRuntimeHandle.init(0x8011, 1);
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, handle, 0, cfg);
    defer runtime.deinit();
    runtime.enableProtocolCommandLane();
    const listener = try runtime.listen(18110);
    const listener_binding = app_handle.global().resolve(listener) orelse return error.TestUnexpectedResult;
    const local_id = try runtime.context.sessions.createConn(18110, @intCast(handle.slot));
    const zconn = try runtime.context.protocolEngine().?.createAcceptedTcp(18110);
    try runtime.context.sessions.bindZlinkConn(local_id, zconn);
    const conn_handle = try app_handle.global().bind(handle, .conn, 0, local_id);
    _ = listener_binding;

    const Producer = struct {
        runtime: *AppProtocolRuntime,
        conn_handle: u64,
        err: ?anyerror = null,
        bytes: usize = 0,

        fn run(self: *@This()) void {
            self.bytes = self.runtime.submitSend(self.conn_handle, "command") catch |err| {
                self.err = err;
                return;
            };
        }
    };
    var producer = Producer{ .runtime = runtime, .conn_handle = conn_handle };
    const thread = try std.Thread.spawn(.{}, Producer.run, .{&producer});
    const enqueue_deadline = util.monotonicNowNs() + 5 * std.time.ns_per_s;
    while (runtime.command_lane.enqueued.load(.acquire) == 0) {
        try std.testing.expect(util.monotonicNowNs() < enqueue_deadline);
        std.atomic.spinLoopHint();
    }
    try std.testing.expectEqual(@as(usize, 1), try runtime.drainProtocolCommands(1));
    thread.join();
    try std.testing.expect(producer.err == null);
    try std.testing.expectEqual(@as(usize, "command".len), producer.bytes);
    try std.testing.expectEqual(@as(u64, 1), runtime.command_lane.executed.load(.acquire));
}

test "app_protocol_runtime: AppProtocolRuntime send batch command preserves item order" {
    const cfg = config.Config{ .backend = .tap };
    const handle = try AppRuntimeHandle.init(0x8014, 1);
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, handle, 0, cfg);
    defer runtime.deinit();
    runtime.enableProtocolCommandLane();
    const listener = try runtime.listen(18111);
    const local_id = try runtime.context.sessions.createConn(18111, @intCast(handle.slot));
    const zconn = try runtime.context.protocolEngine().?.createAcceptedTcp(18111);
    try runtime.context.sessions.bindZlinkConn(local_id, zconn);
    const conn_handle = try app_handle.global().bind(handle, .conn, 0, local_id);
    _ = listener;

    var items = [_]SendBatchItem{
        .{ .handle = conn_handle, .data = "first" },
        .{ .handle = conn_handle, .data = "second" },
    };
    const Producer = struct {
        runtime: *AppProtocolRuntime,
        items: []SendBatchItem,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.runtime.submitSendBatch(self.items) catch |err| {
                self.err = err;
            };
        }
    };
    var producer = Producer{ .runtime = runtime, .items = items[0..] };
    const thread = try std.Thread.spawn(.{}, Producer.run, .{&producer});
    const enqueue_deadline = util.monotonicNowNs() + 5 * std.time.ns_per_s;
    while (runtime.command_lane.enqueued.load(.acquire) == 0) {
        try std.testing.expect(util.monotonicNowNs() < enqueue_deadline);
        std.atomic.spinLoopHint();
    }
    try std.testing.expectEqual(@as(usize, 1), try runtime.drainProtocolCommands(1));
    thread.join();
    try std.testing.expect(producer.err == null);
    try std.testing.expectEqual(@as(usize, "first".len), items[0].result_bytes);
    try std.testing.expectEqual(@as(usize, "second".len), items[1].result_bytes);
    try std.testing.expect(items[0].result_error == null);
    try std.testing.expect(items[1].result_error == null);
    try std.testing.expectEqual(@as(u64, 1), runtime.command_lane.executed.load(.acquire));
    try std.testing.expectEqual(@as(u64, 1), runtime.command_lane.send_batch_commands.load(.acquire));
    try std.testing.expectEqual(@as(u64, 2), runtime.command_lane.send_batch_items.load(.acquire));
}

test "app_protocol_runtime: AppProtocolRuntime command lane dispatches recv and close" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8013, 1), 0, cfg);
    defer runtime.deinit();
    runtime.enableProtocolCommandLane();

    const Producer = struct {
        const Operation = enum { recv, close };

        runtime: *AppProtocolRuntime,
        operation: Operation,
        recv_err: ?anyerror = null,
        close_err: ?anyerror = null,

        fn run(self: *@This()) void {
            switch (self.operation) {
                .recv => {
                    var out: [8]u8 = undefined;
                    _ = self.runtime.submitRecv(0, &out) catch |err| {
                        self.recv_err = err;
                    };
                },
                .close => {
                    self.runtime.submitClose(0) catch |err| {
                        self.close_err = err;
                    };
                },
            }
        }
    };
    var recv_producer = Producer{ .runtime = runtime, .operation = .recv };
    var close_producer = Producer{ .runtime = runtime, .operation = .close };
    const recv_thread = try std.Thread.spawn(.{}, Producer.run, .{&recv_producer});
    const close_thread = try std.Thread.spawn(.{}, Producer.run, .{&close_producer});
    const enqueue_deadline = util.monotonicNowNs() + 5 * std.time.ns_per_s;
    while (runtime.command_lane.enqueued.load(.acquire) < 2) {
        try std.testing.expect(util.monotonicNowNs() < enqueue_deadline);
        std.atomic.spinLoopHint();
    }
    try std.testing.expectEqual(@as(usize, 2), try runtime.drainProtocolCommands(2));
    recv_thread.join();
    close_thread.join();
    try std.testing.expectEqual(error.BadFd, recv_producer.recv_err.?);
    try std.testing.expectEqual(error.BadFd, close_producer.close_err.?);
    try std.testing.expectEqual(@as(u64, 2), runtime.command_lane.executed.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), runtime.command_lane.inflight.load(.acquire));
}

test "app_protocol_runtime: AppProtocolRuntime command lane rejects queued work during shutdown" {
    const cfg = config.Config{ .backend = .tap };
    const handle = try AppRuntimeHandle.init(0x8012, 1);
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, handle, 0, cfg);
    defer runtime.deinit();
    runtime.enableProtocolCommandLane();

    const Producer = struct {
        runtime: *AppProtocolRuntime,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            _ = self.runtime.submitSend(0, "shutdown") catch |err| {
                self.err = err;
            };
        }
    };
    var producer = Producer{ .runtime = runtime };
    const thread = try std.Thread.spawn(.{}, Producer.run, .{&producer});
    const enqueue_deadline = util.monotonicNowNs() + 5 * std.time.ns_per_s;
    while (runtime.command_lane.enqueued.load(.acquire) == 0) {
        try std.testing.expect(util.monotonicNowNs() < enqueue_deadline);
        std.atomic.spinLoopHint();
    }
    runtime.disableProtocolCommandLane();
    thread.join();
    try std.testing.expectEqual(error.RuntimeNotReady, producer.err.?);
    try std.testing.expectEqual(@as(usize, 0), runtime.command_lane.queue.len());
}

test "app_protocol_runtime: completion permits immediate caller storage release" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8016, 1), 0, cfg);
    defer runtime.deinit();
    const lane = @import("../runtime/datapath/protocol_command_lane.zig");
    const Command = app_protocol_runtime.ProtocolCommand;
    var commands: [256]*Command = undefined;
    var allocated: usize = 0;
    errdefer for (commands[0..allocated]) |command| std.heap.page_allocator.destroy(command);
    for (&commands) |*command| {
        command.* = try std.heap.page_allocator.create(Command);
        command.*.* = .{ .kind = .close, .handle = 0, .data = &.{} };
        allocated += 1;
    }
    const Worker = struct {
        commands: []const *Command,
        request: std.atomic.Value(usize) = .init(0),
        completed: std.atomic.Value(usize) = .init(0),
        fn run(self: *@This()) void {
            for (self.commands, 0..) |command, index| {
                while (self.request.load(.acquire) != index + 1) std.atomic.spinLoopHint();
                command.result_bytes = index + 1;
                lane.completeProtocolCommand(command);
                self.completed.store(index + 1, .release);
            }
        }
    };
    var worker = Worker{ .commands = &commands };
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&worker});
    var valid = true;
    for (commands, 0..) |command, index| {
        worker.request.store(index + 1, .release);
        lane.waitProtocolCommand(runtime, command) catch {
            valid = false;
        };
        if (command.result_bytes != index + 1) valid = false;
        std.heap.page_allocator.destroy(command);
        while (worker.completed.load(.acquire) != index + 1) std.atomic.spinLoopHint();
    }
    allocated = 0;
    thread.join();
    try std.testing.expect(valid);
}

test "app_protocol_runtime: shutdown waits for command admission before rejecting queue" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8015, 1), 0, cfg);
    defer runtime.deinit();
    runtime.enableProtocolCommandLane();
    _ = runtime.command_lane.admissions.fetchAdd(1, .seq_cst);
    const Stop = struct {
        runtime: *AppProtocolRuntime,
        done: std.atomic.Value(bool) = .init(false),
        fn run(self: *@This()) void {
            self.runtime.disableProtocolCommandLane();
            self.done.store(true, .release);
        }
    };
    var stop = Stop{ .runtime = runtime };
    const thread = try std.Thread.spawn(.{}, Stop.run, .{&stop});
    const deadline = util.monotonicNowNs() + 5 * std.time.ns_per_s;
    while (runtime.command_lane.state.load(.seq_cst) != .draining and util.monotonicNowNs() < deadline) std.atomic.spinLoopHint();
    const draining = runtime.command_lane.state.load(.seq_cst) == .draining;
    const returned_early = stop.done.load(.acquire);
    _ = runtime.command_lane.admissions.fetchSub(1, .seq_cst);
    thread.join();
    try std.testing.expect(draining);
    try std.testing.expect(!returned_early);
    try std.testing.expect(stop.done.load(.acquire));
    try std.testing.expectError(error.RuntimeNotReady, runtime.submitClose(0));
}

test "app_protocol_runtime: shutdown races producer and sole command consumer" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8017, 1), 0, cfg);
    defer runtime.deinit();
    const Race = struct {
        runtime: *AppProtocolRuntime,
        start: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),
        producer_error: ?anyerror = null,
        drain_error: ?anyerror = null,
        fn produce(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.runtime.submitClose(0) catch |err| {
                self.producer_error = err;
            };
            self.done.store(true, .release);
        }
        fn drain(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            while (!self.done.load(.acquire)) {
                _ = self.runtime.drainProtocolCommands(8) catch |err| {
                    self.drain_error = err;
                    return;
                };
                std.atomic.spinLoopHint();
            }
        }
    };
    for (0..64) |_| {
        runtime.enableProtocolCommandLane();
        var race = Race{ .runtime = runtime };
        const producer = try std.Thread.spawn(.{}, Race.produce, .{&race});
        const consumer = std.Thread.spawn(.{}, Race.drain, .{&race}) catch |err| {
            race.start.store(true, .release);
            runtime.disableProtocolCommandLane();
            producer.join();
            return err;
        };
        race.start.store(true, .release);
        runtime.disableProtocolCommandLane();
        producer.join();
        consumer.join();
        try std.testing.expect(race.drain_error == null);
        const failure = race.producer_error orelse return error.TestUnexpectedResult;
        try std.testing.expect(failure == error.BadFd or failure == error.RuntimeNotReady);
        try std.testing.expectEqual(@as(usize, 0), runtime.command_lane.queue.len());
        try std.testing.expectEqual(@as(usize, 0), runtime.command_lane.inflight.load(.acquire));
        try std.testing.expectEqual(@as(usize, 0), runtime.command_lane.admissions.load(.acquire));
    }
}

test "app_protocol_runtime: AppProtocolRuntime classifies stale pending recv events as closed" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8124, 1), 0, cfg);
    defer runtime.deinit();
    const listener = try runtime.listen(18103);
    try std.testing.expectError(error.Closed, runtime.recvPacketCopyForPendingEvent(listener));
    try std.testing.expectError(error.BadFd, runtime.recvPacketCopy(listener));
}

test "app_protocol_runtime: AppProtocolRuntime validates a wide generation at the ABI binding" {
    const cfg = config.Config{ .backend = .tap };
    const app = try AppRuntimeHandle.init(0x8123, 0x1_0000_0001);
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, app, 0, cfg);
    defer runtime.deinit();
    const listener = try runtime.listen(18102);
    try std.testing.expectEqual(@as(?u16, 18102), runtime.listenerPort(listener));
    try std.testing.expectError(error.BadFd, runtime.accept(listener ^ 1));
}
test "app_protocol_runtime: AppProtocolRuntime has no physical queue identity" {
    const cfg = config.Config{ .backend = .tap };
    const app = try AppRuntimeHandle.init(0x8000, 1);
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, app, 0, cfg);
    defer runtime.deinit();
    try std.testing.expect(runtime.context.protocolEngine() != null);
    try std.testing.expect(runtime.isActive());
    try std.testing.expectEqual(@as(u32, 0x8000), runtime.app.slot);
}

test "app_protocol_runtime: AppProtocolRuntime reuses multiple listeners in one protocol state" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8001, 1), 0, cfg);
    defer runtime.deinit();
    const first = try runtime.listen(18080);
    const second = try runtime.listen(18081);
    try std.testing.expect(first != second);
    try std.testing.expect(runtime.context.sessions.findListenerByPort(18080) != null);
    try std.testing.expect(runtime.context.sessions.findListenerByPort(18081) != null);
}

test "app_protocol_runtime: AppProtocolRuntime transitions to draining without changing IoPlane" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8002, 3), 0, cfg);
    defer runtime.deinit();
    runtime.beginDrain();
    try std.testing.expectEqual(State.draining, runtime.state);
    try std.testing.expectError(error.RuntimeNotReady, runtime.drive(1));
}

// 立项 20261106 特性二：按调用方角色归因。证明两件事——
//   (1) 聚合口径零行为变更：sum(by_caller[*]) 恒等于对应的 5 个聚合计数器；
//   (2) 入口标注生效：在 .mgmt 作用域内取的锁只落 mgmt 组，不污染 datapath 组。
// 采样为 1/64（PROTOCOL_LOCK_SAMPLE_MASK），threadlocal tick 相位不可预测，故只断言
// 不变量与“样本落对了组”，不断言精确次数。单线程 lock/unlock 配对 ⇒ unattributed 应为 0。
test "app_protocol_runtime: AppProtocolRuntime attributes protocol-lock samples per caller" {
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(std.testing.allocator, try AppRuntimeHandle.init(0x8031, 1), 0, cfg);
    defer runtime.deinit();

    const Caller = app_protocol_runtime.ProtocolLockCaller;
    const mgmt_idx = @intFromEnum(Caller.mgmt);
    const datapath_idx = @intFromEnum(Caller.datapath);

    const base = runtime.protocolLockDiagnostics();

    // 足够多的配对，保证至少命中若干次 1/64 采样窗口。
    const N = 1024;
    const prev = app_protocol_runtime.enterLockCaller(.mgmt);
    for (0..N) |_| {
        runtime.lockProtocol();
        runtime.unlockProtocol();
    }
    app_protocol_runtime.exitLockCaller(prev);

    const after = runtime.protocolLockDiagnostics();

    // (2) 全部样本落在 mgmt 组，datapath 组净增为 0。
    const mgmt_delta = after.by_caller[mgmt_idx].sampled_acquires - base.by_caller[mgmt_idx].sampled_acquires;
    const datapath_delta = after.by_caller[datapath_idx].sampled_acquires - base.by_caller[datapath_idx].sampled_acquires;
    try std.testing.expectEqual(@as(u64, 0), datapath_delta);
    try std.testing.expect(mgmt_delta >= N / 64);

    // (1) 求和不变量：5 个聚合口径各自等于按角色分组之和。
    var sum_sa: u64 = 0;
    var sum_c: u64 = 0;
    var sum_w: u64 = 0;
    var sum_sh: u64 = 0;
    var sum_hold: u64 = 0;
    for (after.by_caller) |bc| {
        sum_sa += bc.sampled_acquires;
        sum_c += bc.contended_acquires;
        sum_w += bc.wait_ns;
        sum_sh += bc.sampled_holds;
        sum_hold += bc.hold_ns;
    }
    try std.testing.expectEqual(after.sampled_acquires, sum_sa);
    try std.testing.expectEqual(after.contended_acquires, sum_c);
    try std.testing.expectEqual(after.wait_ns, sum_w);
    try std.testing.expectEqual(after.sampled_holds, sum_sh);
    try std.testing.expectEqual(after.hold_ns, sum_hold);

    // 同线程配对不产生不可归因持有量。
    try std.testing.expectEqual(@as(u64, 0), after.hold_unattributed);
}
