//! zlstack 无锁字节环形缓冲区
//! 支持多生产者/单消费者的并发读写，使用原子操作保证线程安全

const std = @import("std");

// 创建一个容量为 cap 的字节环形缓冲区（cap 必须为 2 的幂）
pub fn ByteRing(comptime cap: usize) type {
    return struct {
        const Self = @This();

        buf: [cap]u8 = undefined,
        head: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
        tail: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
        len: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),

        // 向缓冲区写入数据，返回实际写入的字节数
        pub fn write(self: *Self, data: []const u8) usize {
            if (data.len == 0) return 0;
            const current_len = self.len.load(.acquire);
            if (current_len == cap) return 0;
            const n = @min(data.len, cap - current_len);

            const current_tail = self.tail.load(.acquire);
            const first_part = @min(n, cap - current_tail);
            @memcpy(self.buf[current_tail .. current_tail + first_part], data[0..first_part]);

            if (first_part < n) {
                const second_part = n - first_part;
                @memcpy(self.buf[0..second_part], data[first_part..n]);
                self.tail.store(second_part, .release);
            } else {
                self.tail.store((current_tail + first_part) % cap, .release);
            }
            self.len.store(current_len + n, .release);
            return n;
        }

        // 从缓冲区读取数据，返回实际读取的字节数
        pub fn read(self: *Self, out: []u8) usize {
            if (out.len == 0) return 0;
            const current_len = self.len.load(.acquire);
            if (current_len == 0) return 0;
            const n = @min(out.len, current_len);

            const current_head = self.head.load(.acquire);
            const first_part = @min(n, cap - current_head);
            @memcpy(out[0..first_part], self.buf[current_head .. current_head + first_part]);

            if (first_part < n) {
                const second_part = n - first_part;
                @memcpy(out[first_part..n], self.buf[0..second_part]);
                self.head.store(second_part, .release);
            } else {
                self.head.store((current_head + first_part) % cap, .release);
            }
            self.len.store(current_len - n, .release);
            return n;
        }

        // 获取缓冲区中可读取的字节数
        pub fn available(self: *const Self) usize {
            return self.len.load(.acquire);
        }

        // 查看缓冲区中的数据而不移除（非破坏性读取）
        pub fn peek(self: *const Self, out: []u8) usize {
            if (out.len == 0) return 0;
            const current_len = self.len.load(.acquire);
            if (current_len == 0) return 0;
            const n = @min(out.len, current_len);

            const current_head = self.head.load(.acquire);
            const first_part = @min(n, cap - current_head);
            @memcpy(out[0..first_part], self.buf[current_head .. current_head + first_part]);

            if (first_part < n) {
                const second_part = n - first_part;
                @memcpy(out[first_part..n], self.buf[0..second_part]);
            }
            return n;
        }
    };
}
