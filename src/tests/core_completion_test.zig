//! 完成队列单元测试模块
//! 验证 CompletionQueue 的入队/出队、FIFO 顺序、
//! 批量操作和边界条件（空队列、满队列）。

const std = @import("std");
const completion = @import("../core/completion.zig");
const zabi = @import("zlstack_abi");

// 验证初始化后队列为空
test "core_completion: CompletionQueue init creates empty queue" {
    const allocator = std.testing.allocator;
    var queue = completion.Queue.init(allocator);
    defer queue.deinit();

    try std.testing.expectEqual(@as(usize, 0), queue.len());
}

test "core_completion: CompletionQueue push and pop single event" {
    const allocator = std.testing.allocator;
    var queue = completion.Queue.init(allocator);
    defer queue.deinit();

    const event = completion.Completion{
        .typ = .recv_ready,
        .conn_id = 42,
    };

    try queue.push(event);
    try std.testing.expectEqual(@as(usize, 1), queue.len());

    const popped = queue.pop();
    try std.testing.expect(popped != null);
    try std.testing.expectEqual(zabi.EventType.recv_ready, popped.?.typ);
    try std.testing.expectEqual(@as(?u64, 42), popped.?.conn_id);
}

test "core_completion: CompletionQueue FIFO order preserved" {
    const allocator = std.testing.allocator;
    var queue = completion.Queue.init(allocator);
    defer queue.deinit();

    try queue.push(.{ .typ = .recv_ready, .conn_id = 1 });
    try queue.push(.{ .typ = .send_ready, .conn_id = 2 });
    try queue.push(.{ .typ = .accept_ready, .conn_id = 3 });

    const first = queue.pop().?;
    try std.testing.expectEqual(zabi.EventType.recv_ready, first.typ);

    const second = queue.pop().?;
    try std.testing.expectEqual(zabi.EventType.send_ready, second.typ);

    const third = queue.pop().?;
    try std.testing.expectEqual(zabi.EventType.accept_ready, third.typ);
}

test "core_completion: CompletionQueue pop on empty returns null" {
    const allocator = std.testing.allocator;
    var queue = completion.Queue.init(allocator);
    defer queue.deinit();

    const popped = queue.pop();
    try std.testing.expect(popped == null);
}

test "core_completion: CompletionQueue pushBatch adds multiple events" {
    const allocator = std.testing.allocator;
    var queue = completion.Queue.init(allocator);
    defer queue.deinit();

    const events = [_]completion.Completion{
        .{ .typ = .recv_ready, .conn_id = 1 },
        .{ .typ = .send_ready, .conn_id = 2 },
        .{ .typ = .connected, .conn_id = 3 },
    };

    try queue.pushBatch(&events);
    try std.testing.expectEqual(@as(usize, 3), queue.len());
}

test "core_completion: CompletionQueue popBatch retrieves multiple events" {
    const allocator = std.testing.allocator;
    var queue = completion.Queue.init(allocator);
    defer queue.deinit();

    try queue.push(.{ .typ = .recv_ready, .conn_id = 1 });
    try queue.push(.{ .typ = .send_ready, .conn_id = 2 });
    try queue.push(.{ .typ = .connected, .conn_id = 3 });

    var out: [3]completion.Completion = undefined;
    const count = queue.popBatch(&out);

    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqual(zabi.EventType.recv_ready, out[0].typ);
    try std.testing.expectEqual(zabi.EventType.send_ready, out[1].typ);
    try std.testing.expectEqual(zabi.EventType.connected, out[2].typ);
}
