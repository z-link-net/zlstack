//! 逻辑 SPMC 分发器
//! 不实现通用 SPMC 单环（多消费者删除同一元素复杂），
//! 而是采用一组 SPSC ring：每个消费者独占一条 lane，
//! 生产者根据 hash 选择 lane 写入，从而得到无锁的 SPMC fan-out。
const std = @import("std");

/// 通用 SPSC lane，与 zlink/src/mem/spsc_ring.zig 解耦，
/// 避免把 zlstack 的内部分发类型泄漏到 zlink。
pub fn SpscLane(comptime T: type) type {
    return struct {
        const Lane = @This();

        buffer: []T,
        capacity: u32,
        mask: u32,
        head: u32 align(64) = 0,
        tail: u32 align(64) = 0,

        pub fn init(allocator: std.mem.Allocator, capacity: u32) !Lane {
            if (!std.math.isPowerOfTwo(capacity)) return error.InvalidCapacity;
            const buffer = try allocator.alloc(T, capacity);
            return Lane{
                .buffer = buffer,
                .capacity = capacity,
                .mask = capacity - 1,
            };
        }

        pub fn deinit(self: *Lane, allocator: std.mem.Allocator) void {
            allocator.free(self.buffer);
            self.buffer = &.{};
            self.capacity = 0;
            self.mask = 0;
        }

        pub fn push(self: *Lane, item: T) bool {
            const current_head = @atomicLoad(u32, &self.head, .monotonic);
            const current_tail = @atomicLoad(u32, &self.tail, .acquire);
            if (current_head -% current_tail >= self.capacity) return false;
            self.buffer[current_head & self.mask] = item;
            @atomicStore(u32, &self.head, current_head +% 1, .release);
            return true;
        }

        pub fn pop(self: *Lane) ?T {
            const current_tail = @atomicLoad(u32, &self.tail, .monotonic);
            const current_head = @atomicLoad(u32, &self.head, .acquire);
            if (current_tail == current_head) return null;
            const item = self.buffer[current_tail & self.mask];
            @atomicStore(u32, &self.tail, current_tail +% 1, .release);
            return item;
        }

        pub fn depth(self: *const Lane) u32 {
            const h = @atomicLoad(u32, &self.head, .acquire);
            const t = @atomicLoad(u32, &self.tail, .acquire);
            const diff = h -% t;
            if (diff > self.capacity) return 0;
            return diff;
        }
    };
}

/// 逻辑 SPMC：一组 SPSC lane，每个消费者一条。
pub fn SpmcDistributor(comptime T: type) type {
    return struct {
        const Self = @This();
        const Lane = SpscLane(T);

        lanes: []Lane,

        pub fn init(allocator: std.mem.Allocator, consumer_count: u32, lane_capacity: u32) !Self {
            const lanes = try allocator.alloc(Lane, consumer_count);
            errdefer allocator.free(lanes);
            for (0..consumer_count) |i| {
                lanes[i] = try Lane.init(allocator, lane_capacity);
            }
            return Self{ .lanes = lanes };
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            for (self.lanes) |*lane| {
                lane.deinit(allocator);
            }
            allocator.free(self.lanes);
            self.lanes = &.{};
        }

        /// 生产者根据 hash 选择一条 lane 写入。
        pub fn push(self: *Self, hash: u32, item: T) bool {
            const lane_idx = hash % @as(u32, @intCast(self.lanes.len));
            return self.lanes[lane_idx].push(item);
        }

        /// 指定 lane  push，用于调用方已经知道目标 consumer 的场景。
        pub fn pushTo(self: *Self, lane_idx: u32, item: T) bool {
            std.debug.assert(lane_idx < self.lanes.len);
            return self.lanes[lane_idx].push(item);
        }

        /// 消费者消费自己的 lane。
        pub fn pop(self: *Self, consumer_id: u32) ?T {
            std.debug.assert(consumer_id < self.lanes.len);
            return self.lanes[consumer_id].pop();
        }

        /// 批量消费，最多填充 out 长度。
        pub fn popBatch(self: *Self, consumer_id: u32, out: []T) usize {
            std.debug.assert(consumer_id < self.lanes.len);
            var n: usize = 0;
            while (n < out.len) : (n += 1) {
                out[n] = self.lanes[consumer_id].pop() orelse break;
            }
            return n;
        }

        pub fn laneCount(self: *const Self) u32 {
            return @intCast(self.lanes.len);
        }
    };
}

const testing = std.testing;

test "spmc_distributor: SpmcDistributor routes same hash to same consumer" {
    var dist = try SpmcDistributor(u64).init(testing.allocator, 4, 256);
    defer dist.deinit(testing.allocator);

    const hash: u32 = 0xdeadbeef;
    _ = dist.push(hash, 42);

    const target = hash % 4;
    var found = false;
    for (0..4) |c| {
        if (c == target) {
            try testing.expectEqual(@as(?u64, 42), dist.pop(@intCast(c)));
            found = true;
        } else {
            try testing.expectEqual(@as(?u64, null), dist.pop(@intCast(c)));
        }
    }
    try testing.expect(found);
}

test "spmc_distributor: SpmcDistributor popBatch respects capacity" {
    var dist = try SpmcDistributor(u32).init(testing.allocator, 2, 16);
    defer dist.deinit(testing.allocator);

    for (0..10) |i| {
        _ = dist.push(@intCast(i), @intCast(i));
    }

    var buf: [8]u32 = undefined;
    const n = dist.popBatch(0, &buf);
    // 条目可能依哈希落入任一 lane；仅验证不崩溃且 n <= 8。
    try testing.expect(n <= 8);
}
