//! 无锁多生产者单消费者环形分发队列。
const std = @import("std");

// 无锁分发队列 (MPSC - Multi-Producer Single-Consumer)
// 多个生产者并发写入，单个消费者读取
// 基于环形缓冲区实现，容量为 2 的幂
// 使用自旋锁 + 指数退避减少高并发下的锁竞争
pub fn MpscQueue(comptime T: type) type {
    return struct {
        const Self = @This();

        // 环形缓冲区
        buffer: []T,
        // 容量掩码，用于快速取模
        mask: usize,
        // 写指针，生产者写入位置。与 tail/lock 隔离到独立 cache line：
        // 属主消费者每轮写 tail，生产者每轮写 head + CAS lock，若同处
        // 一行会形成跨核 false sharing（driveEngine/len 每轮命中该行）。
        head: std.atomic.Value(usize) align(64),
        // 读指针，消费者读取位置（独立 cache line）
        tail: std.atomic.Value(usize) align(64),
        // 并发自旋锁
        lock: std.atomic.Value(bool),

        // 初始化队列，size_hint 会被向上取整为 2 的幂
        pub fn init(allocator: std.mem.Allocator, size_hint: usize) !Self {
            const size = std.math.ceilPowerOfTwo(usize, size_hint) catch return error.OutOfMemory;
            const buffer = try allocator.alloc(T, size);
            @memset(buffer, std.mem.zeroes(T));

            return .{
                .buffer = buffer,
                .mask = size - 1,
                .head = .init(0),
                .tail = .init(0),
                .lock = .init(false),
            };
        }

        // 释放队列缓冲区
        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            allocator.free(self.buffer);
        }

        // 生产者：多个线程并发写入，带自旋锁保证多生产者线程安全
        // 返回 true 表示成功，false 表示队列满
        pub const PushResult = enum {
            ok,
            full,
            contended,
        };

        // 生产者：多个线程并发写入，带自旋锁保证多生产者线程安全
        // 区分成功、队列满与高竞争超时，消除 nanosleep 系统调用
        pub fn pushDetailed(self: *Self, item: T) PushResult {
            return self.pushDetailedRef(&item);
        }

        /// 引用版本：直接把 item.* 写入环槽，避免大元素按值形参二次拷贝。
        pub fn pushDetailedRef(self: *Self, item: *const T) PushResult {
            var retries: usize = 0;
            while (self.lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
                if (retries < 32) {
                    std.atomic.spinLoopHint();
                } else if (retries < 128) {
                    _ = std.os.linux.sched_yield();
                } else {
                    return .contended;
                }
                retries += 1;
            }
            defer self.lock.store(false, .release);

            const head = self.head.load(.monotonic);
            const tail = self.tail.load(.monotonic);

            if (head < tail or head - tail >= self.buffer.len) {
                return .full;
            }

            self.buffer[head & self.mask] = item.*;
            self.head.store(head + 1, .release);
            return .ok;
        }

        pub fn push(self: *Self, item: T) bool {
            return self.pushDetailedRef(&item) == .ok;
        }

        pub fn pushRef(self: *Self, item: *const T) bool {
            return self.pushDetailedRef(item) == .ok;
        }

        // 消费者：单个线程读取
        // 返回 null 表示队列空
        pub fn pop(self: *Self) ?T {
            const tail = self.tail.load(.acquire);
            const head = self.head.load(.acquire);

            // 并发生产者/消费者的快照不可线性化；
            // tail > head 表示观察到的 head 已陈旧，并不意味着
            // 应消费 tail 之前的槽位。
            if (tail >= head) {
                return null;
            }

            const item = self.buffer[tail & self.mask];
            self.tail.store(tail + 1, .release);
            return item;
        }

        /// 窥视未消费的第 offset 个已发布条目（仅单消费者调用）。
        /// 不推进 tail；调用方可在 barrier 判定中只消费其之前的条目。
        pub fn peekAt(self: *const Self, offset: usize) ?T {
            const tail = self.tail.load(.acquire);
            const head = self.head.load(.acquire);
            if (tail >= head) return null;
            const available = head - tail;
            if (offset >= available) return null;
            return self.buffer[(tail + offset) & self.mask];
        }

        // 批量弹出多个元素到 out 切片中
        // 返回实际弹出的元素数量
        pub fn popBatch(self: *Self, out: []T) usize {
            const tail = self.tail.load(.acquire);
            const head = self.head.load(.acquire);

            // 参见 pop()：反向快照只是瞬时的空视图。
            if (tail >= head) return 0;
            const available = head - tail;
            if (available == 0) return 0;

            const count = @min(available, out.len);
            for (0..count) |i| {
                out[i] = self.buffer[(tail + i) & self.mask];
            }

            self.tail.store(tail + count, .release);
            return count;
        }

        // 返回队列中当前元素数量
        pub fn len(self: *Self) usize {
            const head = self.head.load(.acquire);
            const tail = self.tail.load(.acquire);
            // len() 是诊断/背压提示，而不是
            // 可线性化的队列操作。切勿把不一致的
            // 并发快照变成无符号整数溢出。
            return if (head > tail) head - tail else 0;
        }

        // 返回队列是否为空
        pub fn isEmpty(self: *Self) bool {
            return self.len() == 0;
        }

        // 返回队列总容量
        pub fn capacity(self: *const Self) usize {
            return self.buffer.len;
        }

        comptime {
            // 保护跨核布局：head（生产者写）与 tail（消费者写）必须分处不同
            // 64B cache line，否则属主每轮 drain 会与生产者互相失效同一行。
            if (@offsetOf(Self, "head") / 64 == @offsetOf(Self, "tail") / 64) {
                @compileError("MpscQueue head/tail must occupy distinct cache lines");
            }
        }
    };
}

test {
    _ = MpscQueue(u32);
}

test "mpsc_queue: MpscQueue - basic push and pop" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 16);
    defer queue.deinit(allocator);

    try std.testing.expect(queue.push(42));

    const item = queue.pop();
    try std.testing.expect(item != null);
    try std.testing.expectEqual(@as(u32, 42), item.?);
}

test "mpsc_queue: MpscQueue - queue full returns false" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 4);
    defer queue.deinit(allocator);

    try std.testing.expect(queue.push(1));
    try std.testing.expect(queue.push(2));
    try std.testing.expect(queue.push(3));
    try std.testing.expect(queue.push(4));

    try std.testing.expect(!queue.push(5));
}

test "mpsc_queue: MpscQueue - empty queue returns null" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 16);
    defer queue.deinit(allocator);

    try std.testing.expect(queue.pop() == null);
}

test "mpsc_queue: MpscQueue - len returns correct count" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 16);
    defer queue.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 0), queue.len());

    _ = queue.push(1);
    _ = queue.push(2);
    try std.testing.expectEqual(@as(usize, 2), queue.len());

    _ = queue.pop();
    try std.testing.expectEqual(@as(usize, 1), queue.len());
}

test "mpsc_queue: MpscQueue - inverted concurrent snapshot is fail-closed" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 16);
    defer queue.deinit(allocator);

    queue.head.store(3, .release);
    queue.tail.store(4, .release);

    try std.testing.expectEqual(@as(usize, 0), queue.len());
    try std.testing.expect(queue.pop() == null);
    var out: [2]u32 = undefined;
    try std.testing.expectEqual(@as(usize, 0), queue.popBatch(&out));
    try std.testing.expect(!queue.push(1));
}

test "mpsc_queue: MpscQueue - popBatch returns multiple items" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 16);
    defer queue.deinit(allocator);

    _ = queue.push(1);
    _ = queue.push(2);
    _ = queue.push(3);

    var out: [10]u32 = undefined;
    const count = queue.popBatch(&out);

    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqual(@as(u32, 1), out[0]);
    try std.testing.expectEqual(@as(u32, 2), out[1]);
    try std.testing.expectEqual(@as(u32, 3), out[2]);
}

test "mpsc_queue: MpscQueue - FIFO order preserved" {
    const allocator = std.testing.allocator;

    var queue = try MpscQueue(u32).init(allocator, 128);
    defer queue.deinit(allocator);

    var i: u32 = 0;
    while (i < 100) : (i += 1) {
        try std.testing.expect(queue.push(i));
    }

    i = 0;
    while (i < 100) : (i += 1) {
        const item = queue.pop();
        try std.testing.expect(item != null);
        try std.testing.expectEqual(i, item.?);
    }

    try std.testing.expect(queue.pop() == null);
}

test "mpsc_queue: peekAt exposes published entries without consuming" {
    const allocator = std.testing.allocator;
    var queue = try MpscQueue(u32).init(allocator, 4);
    defer queue.deinit(allocator);
    try std.testing.expect(queue.peekAt(0) == null);
    try std.testing.expect(queue.push(10));
    try std.testing.expect(queue.push(20));
    try std.testing.expectEqual(@as(?u32, 10), queue.peekAt(0));
    try std.testing.expectEqual(@as(?u32, 20), queue.peekAt(1));
    try std.testing.expect(queue.peekAt(2) == null);
    try std.testing.expectEqual(@as(?u32, 10), queue.pop());
    try std.testing.expectEqual(@as(?u32, 20), queue.peekAt(0));
}
