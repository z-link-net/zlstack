//! 固定容量 SPSC 分发队列。
const std = @import("std");
const cache_line = @import("cache_line.zig");

/// 固定容量 SPSC 分发队列
/// 队列满时非阻塞丢弃，由 TCP 协议层保证可靠性
pub fn BoundedDispatchQueue(comptime T: type, comptime capacity: comptime_int) type {
    // capacity 必须是 2 的幂
    if (capacity & (capacity - 1) != 0) {
        @compileError("capacity must be a power of 2");
    }

    return struct {
        /// 环形缓冲区
        buffer: [capacity]T align(cache_line.CACHE_LINE_SIZE) = undefined,
        /// 生产者写入位置 (RX 线程独占)
        write_idx: u32 align(cache_line.CACHE_LINE_SIZE) = 0,
        /// 消费者读取位置 (Processing 线程独占)
        read_idx: u32 align(cache_line.CACHE_LINE_SIZE) = 0,
        /// 丢包计数器
        dropped_count: u64 align(64) = 0,

        const Self = @This();
        const mask: u32 = capacity - 1;

        /// 尝试入队，队列满时返回 false
        pub fn tryPush(self: *Self, item: T) bool {
            const next_write = (self.write_idx + 1) & mask;
            // 读取消费者的 read_idx (需要 acquire 语义)
            if (next_write == @atomicLoad(u32, &self.read_idx, .acquire)) {
                // 队列满：不阻塞，直接丢弃
                self.dropped_count += 1;
                return false;
            }
            self.buffer[self.write_idx] = item;
            // 发布写入索引 (release 语义)
            @atomicStore(u32, &self.write_idx, next_write, .release);
            return true;
        }

        /// 尝试出队，队列空时返回 null
        pub fn tryPop(self: *Self) ?T {
            // 读取生产者的 write_idx (需要 acquire 语义)
            if (self.read_idx == @atomicLoad(u32, &self.write_idx, .acquire)) {
                return null;
            }
            const item = self.buffer[self.read_idx];
            // 发布读取索引 (release 语义)
            @atomicStore(u32, &self.read_idx, (self.read_idx + 1) & mask, .release);
            return item;
        }

        /// 获取丢包统计
        pub fn getDroppedCount(self: *const Self) u64 {
            return self.dropped_count;
        }

        /// 当前队列深度
        pub fn depth(self: *const Self) u32 {
            return (self.write_idx -% self.read_idx) & mask;
        }
    };
}

test "dispatch_queue: BoundedDispatchQueue tracks depth and dropped_count on full queue" {
    var queue = BoundedDispatchQueue(u32, 4){};

    try std.testing.expectEqual(@as(u32, 0), queue.depth());
    try std.testing.expectEqual(@as(u64, 0), queue.getDroppedCount());

    try std.testing.expect(queue.tryPush(1));
    try std.testing.expect(queue.tryPush(2));
    try std.testing.expect(queue.tryPush(3));
    try std.testing.expectEqual(@as(u32, 3), queue.depth());

    try std.testing.expect(!queue.tryPush(4));
    try std.testing.expectEqual(@as(u32, 3), queue.depth());
    try std.testing.expectEqual(@as(u64, 1), queue.getDroppedCount());

    try std.testing.expectEqual(@as(u32, 1), queue.tryPop().?);
    try std.testing.expectEqual(@as(u32, 2), queue.tryPop().?);
    try std.testing.expectEqual(@as(u32, 3), queue.tryPop().?);
    try std.testing.expect(queue.tryPop() == null);
}

/// 固定容量 MPSC 分发队列（多生产者单消费者）
/// 用于 SPMC fan-out 场景：多个 IO Worker 写入同一 Processing Worker 的 dispatch_lane
/// 基于 per-slot sequence counter（Dmitry Vyukov MPMC ring buffer 简化为 MPSC）
/// 每个槽位有一个 sequence：
/// - seq == idx (初始/可写)：生产者可 CAS 抢占
/// - seq == idx + 1 (可读)：消费者可读
/// 消费者读取后将 seq 设为 idx + capacity（下一轮可写）
pub fn BoundedMpscDispatchQueue(comptime T: type, comptime capacity: comptime_int) type {
    if (capacity & (capacity - 1) != 0) {
        @compileError("capacity must be a power of 2");
    }

    const Slot = struct {
        data: T = undefined,
        seq: std.atomic.Value(u64) align(cache_line.CACHE_LINE_SIZE) = .init(0),
    };

    return struct {
        slots: [capacity]Slot align(cache_line.CACHE_LINE_SIZE) = undefined,
        /// 消费者读取位置（单消费者独占）
        read_pos: u32 align(cache_line.CACHE_LINE_SIZE) = 0,
        /// 丢包计数器
        dropped_count: u64 align(64) = 0,

        const Self = @This();

        pub fn init(self: *Self) void {
            // 初始化每个槽位的 sequence 为其索引（表示可写）
            for (&self.slots, 0..) |*slot, i| {
                slot.data = undefined;
                slot.seq = .init(i);
            }
            self.read_pos = 0;
            self.dropped_count = 0;
        }

        /// 尝试入队，队列满时返回 false
        pub fn tryPush(self: *Self, item: T) bool {
            const mask: u64 = capacity - 1;
            // 扫描寻找可写槽位（seq & mask == pos 且 seq == pos + epoch*capacity）
            var pos = self.read_pos;
            var attempts: u32 = 0;
            while (attempts < capacity) : (attempts += 1) {
                const slot = &self.slots[pos & @as(u32, @intCast(mask))];
                const seq = slot.seq.load(.acquire);
                const expected_seq: u64 = pos;
                if (seq == expected_seq) {
                    // CAS 抢占：seq 从 pos 改为 pos + 1（可读）
                    if (slot.seq.cmpxchgWeak(expected_seq, expected_seq + 1, .acq_rel, .acquire)) |_| {
                        pos += 1;
                        continue; // CAS 失败，重试下一个位置
                    }
                    // 抢占成功，写入数据
                    slot.data = item;
                    return true;
                }
                pos += 1;
            }
            self.dropped_count += 1;
            return false;
        }

        /// 尝试出队，队列空时返回 null
        pub fn tryPop(self: *Self) ?T {
            const mask: u32 = capacity - 1;
            const slot = &self.slots[self.read_pos & mask];
            const seq = slot.seq.load(.acquire);
            const expected_seq: u64 = @as(u64, self.read_pos) + 1;
            if (seq != expected_seq) {
                return null; // 队列空（seq 仍为 read_pos，表示可写未写）
            }
            // 读取数据
            const item = slot.data;
            // 标记为下一轮可写：seq 从 read_pos+1 改为 read_pos + capacity
            slot.seq.store(@as(u64, self.read_pos) + capacity, .release);
            self.read_pos +%= 1;
            return item;
        }

        /// 批量弹出多个元素到 out 切片中
        /// 返回实际弹出的元素数量
        pub fn popBatch(self: *Self, out: []T) usize {
            var count: usize = 0;
            while (count < out.len) : (count += 1) {
                const maybe_item = self.tryPop();
                if (maybe_item) |item| {
                    out[count] = item;
                } else {
                    break;
                }
            }
            return count;
        }

        pub fn getDroppedCount(self: *const Self) u64 {
            return self.dropped_count;
        }

        pub fn depth(self: *const Self) u32 {
            // MPSC 下精确 depth 需扫描，返回近似值
            const mask: u32 = capacity - 1;
            var count: u32 = 0;
            var i: u32 = 0;
            while (i < capacity) : (i += 1) {
                const idx = (self.read_pos + i) & mask;
                const seq = self.slots[idx].seq.load(.acquire);
                const expected: u64 = @as(u64, self.read_pos + i) + 1;
                if (seq == expected) count += 1;
            }
            return count;
        }
    };
}

test "dispatch_queue: BoundedMpscDispatchQueue - single producer single consumer" {
    var queue: BoundedMpscDispatchQueue(u32, 4) = undefined;
    queue.init();
    try std.testing.expect(queue.tryPush(1));
    try std.testing.expect(queue.tryPush(2));
    try std.testing.expectEqual(@as(?u32, 1), queue.tryPop());
    try std.testing.expectEqual(@as(?u32, 2), queue.tryPop());
    try std.testing.expectEqual(@as(?u32, null), queue.tryPop());
}

test "dispatch_queue: BoundedMpscDispatchQueue - queue full" {
    var queue: BoundedMpscDispatchQueue(u32, 4) = undefined;
    queue.init();
    try std.testing.expect(queue.tryPush(1));
    try std.testing.expect(queue.tryPush(2));
    try std.testing.expect(queue.tryPush(3));
    try std.testing.expect(queue.tryPush(4));
    // capacity=4，全部填满后第 5 次应失败
    try std.testing.expect(!queue.tryPush(5));
    try std.testing.expectEqual(@as(u64, 1), queue.getDroppedCount());
}

test "dispatch_queue: BoundedMpscDispatchQueue - wrap around" {
    var queue: BoundedMpscDispatchQueue(u32, 2) = undefined;
    queue.init();
    try std.testing.expect(queue.tryPush(1));
    try std.testing.expectEqual(@as(?u32, 1), queue.tryPop());
    try std.testing.expect(queue.tryPush(2));
    try std.testing.expectEqual(@as(?u32, 2), queue.tryPop());
    try std.testing.expect(queue.tryPush(3));
    try std.testing.expectEqual(@as(?u32, 3), queue.tryPop());
}
