//! UDS 线程 -> 连接所属 shard 的交付 ACK 队列。
//!
//! 从 state.zig 拆出（资源/生命周期分组）。容量由调用方以 comptime 参数给定，
//! 队列零初始化以落 .bss。

const std = @import("std");
const app_mod = @import("app.zig");

pub const DeliveryAck = struct {
    item: app_mod.DeliveryItem,
};

pub fn Queue(comptime capacity: usize) type {
    return struct {
        const Self = @This();

        entries: [capacity]DeliveryAck = std.mem.zeroes([capacity]DeliveryAck),
        head: usize = 0,
        tail: usize = 0,
        count: usize = 0,
        lock: app_mod.Mutex = .{},

        pub fn tryPush(self: *Self, ack: DeliveryAck) bool {
            self.lock.lock();
            defer self.lock.unlock();
            if (self.count == self.entries.len) return false;
            self.entries[self.head] = ack;
            self.head = (self.head + 1) % self.entries.len;
            self.count += 1;
            return true;
        }

        pub fn pop(self: *Self) ?DeliveryAck {
            self.lock.lock();
            defer self.lock.unlock();
            if (self.count == 0) return null;
            const ack = self.entries[self.tail];
            self.tail = (self.tail + 1) % self.entries.len;
            self.count -= 1;
            return ack;
        }
    };
}
