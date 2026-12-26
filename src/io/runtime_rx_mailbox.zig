//! 有界 Runtime RX 交接邮箱。
//! 允许多个生产者提交信封；但只能有一个消费者弹出它们。
const std = @import("std");
const rx_envelope = @import("rx_envelope.zig");

/// 用于值转移 RX 信封的有界 MPSC 队列。
///
/// `pop` 只能由单个消费者调用。生产者可以并发调用 `tryPush`。
/// RxEnvelope 内部的 packet 指针作为信封值的一部分被复制；
/// 所指向的载荷不会被本邮箱复制。
pub const RuntimeRxMailbox = struct {
    const Self = @This();
    const Slot = struct {
        sequence: std.atomic.Value(usize),
        value: rx_envelope.RxEnvelope = undefined,
    };

    slots: []Slot,
    mask: usize,
    // 生产者/消费者位置计数器分处独立 cache line：rxDepth() 每轮 load
    // enqueue_pos（生产者 CAS），消费者 pop 每轮 store dequeue_pos，
    // 相邻会跨核 false sharing。
    enqueue_pos: std.atomic.Value(usize) align(64),
    dequeue_pos: std.atomic.Value(usize) align(64),

    pub fn init(allocator: std.mem.Allocator, capacity_hint: usize) !Self {
        if (capacity_hint == 0) return error.InvalidCapacity;

        const size = std.math.ceilPowerOfTwo(usize, capacity_hint) catch
            return error.OutOfMemory;
        const slots = try allocator.alloc(Slot, size);
        for (slots, 0..) |*slot, index| {
            slot.sequence = .init(index);
        }

        return .{
            .slots = slots,
            .mask = size - 1,
            .enqueue_pos = .init(0),
            .dequeue_pos = .init(0),
        };
    }

    pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
        allocator.free(self.slots);
    }

    /// 入队一个信封；队列满时立即返回 error.Full 而不等待。
    pub fn tryPush(self: *Self, envelope: *const rx_envelope.RxEnvelope) error{Full}!void {
        var position = self.enqueue_pos.load(.monotonic);
        while (true) {
            const slot = &self.slots[position & self.mask];
            const sequence = slot.sequence.load(.acquire);

            if (sequence == position) {
                if (self.enqueue_pos.cmpxchgWeak(
                    position,
                    position +% 1,
                    .monotonic,
                    .monotonic,
                )) |actual| {
                    position = actual;
                    continue;
                }

                slot.value = envelope.*;
                slot.sequence.store(position +% 1, .release);
                return;
            }

            if (sequence < position) return error.Full;
            position = self.enqueue_pos.load(.monotonic);
        }
    }

    /// 取出一个信封。只有单个消费者可以调用此方法。
    pub fn pop(self: *Self) ?rx_envelope.RxEnvelope {
        const position = self.dequeue_pos.load(.monotonic);
        const slot = &self.slots[position & self.mask];
        if (slot.sequence.load(.acquire) != position +% 1) return null;

        const envelope = slot.value;
        slot.sequence.store(position +% self.slots.len, .release);
        self.dequeue_pos.store(position +% 1, .release);
        return envelope;
    }

    /// 当前已预留或已发布的条目数量。
    pub fn len(self: *const Self) usize {
        const enqueued = self.enqueue_pos.load(.acquire);
        const dequeued = self.dequeue_pos.load(.acquire);
        return @min(enqueued -% dequeued, self.slots.len);
    }

    pub fn capacity(self: *const Self) usize {
        return self.slots.len;
    }

    comptime {
        // enqueue_pos（生产者 CAS）与 dequeue_pos（属主消费者写）须分处
        // 不同 64B cache line，避免 rxDepth 每轮读与 pop 写互相跨核失效。
        if (@offsetOf(Self, "enqueue_pos") / 64 == @offsetOf(Self, "dequeue_pos") / 64) {
            @compileError("RuntimeRxMailbox enqueue/dequeue_pos must occupy distinct cache lines");
        }
    }
};

fn testEnvelope(id: u32) rx_envelope.RxEnvelope {
    return .{
        .descriptor = .{
            .queue_id = id,
            .buffer_id = id,
            .offset = 0,
            .length = 0,
            .flow_hash = id,
            .timestamp_ns = id,
        },
        .packet = null,
        .source_queue_id = id,
        .target_runtime_id = 1,
        .target_generation = 1,
    };
}

test "runtime_rx_mailbox: runtime RX mailbox preserves FIFO order" {
    var mailbox = try RuntimeRxMailbox.init(std.testing.allocator, 4);
    defer mailbox.deinit(std.testing.allocator);

    for (0..4) |index| try mailbox.tryPush(&testEnvelope(@intCast(index)));
    try std.testing.expectEqual(@as(usize, 4), mailbox.len());
    try std.testing.expectEqual(@as(usize, 4), mailbox.capacity());

    for (0..4) |index| {
        const envelope = mailbox.pop() orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(u32, @intCast(index)), envelope.descriptor.queue_id);
    }
}

test "runtime_rx_mailbox: runtime RX mailbox reports full and empty" {
    var mailbox = try RuntimeRxMailbox.init(std.testing.allocator, 2);
    defer mailbox.deinit(std.testing.allocator);

    try mailbox.tryPush(&testEnvelope(1));
    try mailbox.tryPush(&testEnvelope(2));
    try std.testing.expectError(error.Full, mailbox.tryPush(&testEnvelope(3)));
    _ = mailbox.pop();
    _ = mailbox.pop();
    try std.testing.expect(mailbox.pop() == null);
}

test "runtime_rx_mailbox: runtime RX mailbox rounds capacity to a power of two" {
    var mailbox = try RuntimeRxMailbox.init(std.testing.allocator, 3);
    defer mailbox.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 4), mailbox.capacity());
}
