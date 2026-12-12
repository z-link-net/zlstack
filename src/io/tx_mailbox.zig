//! Queue Owner 本地 TX 描述符邮箱。
//! 生产者只提交元数据；Queue Owner 仍是唯一的 TX-ring 写入者。
const std = @import("std");
const descriptor = @import("../dispatch/descriptor_dispatch.zig");

pub fn TxMailbox(comptime capacity: usize) type {
    comptime if (capacity == 0 or (capacity & (capacity - 1)) != 0)
        @compileError("TX mailbox capacity must be a power of two");
    return struct {
        const Self = @This();
        entries: [capacity]descriptor.PacketDescriptor = undefined,
        producer: std.atomic.Value(usize) = .init(0),
        consumer: std.atomic.Value(usize) = .init(0),

        pub fn enqueue(self: *Self, item: descriptor.PacketDescriptor) bool {
            const prod = self.producer.load(.monotonic);
            const cons = self.consumer.load(.acquire);
            if (prod -% cons >= capacity) return false;
            self.entries[prod & (capacity - 1)] = item;
            self.producer.store(prod +% 1, .release);
            return true;
        }

        pub fn dequeue(self: *Self) ?descriptor.PacketDescriptor {
            const cons = self.consumer.load(.monotonic);
            const prod = self.producer.load(.acquire);
            if (cons == prod) return null;
            const item = self.entries[cons & (capacity - 1)];
            self.consumer.store(cons +% 1, .release);
            return item;
        }

        pub fn depth(self: *const Self) usize {
            return self.producer.load(.acquire) -% self.consumer.load(.acquire);
        }
    };
}

test "tx_mailbox: TX mailbox applies bounded backpressure" {
    var mailbox = TxMailbox(2){};
    const item = descriptor.PacketDescriptor{ .queue_id = 1, .buffer_id = 2, .offset = 0, .length = 64, .flow_hash = 9, .timestamp_ns = 1 };
    try std.testing.expect(mailbox.enqueue(item));
    try std.testing.expect(mailbox.enqueue(item));
    try std.testing.expect(!mailbox.enqueue(item));
    try std.testing.expectEqual(@as(u32, 2), mailbox.dequeue().?.buffer_id);
}
