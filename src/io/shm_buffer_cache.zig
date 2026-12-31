//! P4 D4.6: page_pool 式本地 SHM buffer 缓存（有界、水线、批量远端归还）。
//!
//! 缓存只保存经 App `ShmPool` 配额/租约校验分配的 buffer 索引；所有 refill 与
//! 批量归还都通过 `allocBufferBatch`/`releaseBufferBatch`，不绕过 App 总额度。

const std = @import("std");
const zabi = @import("zlstack_abi");

pub const Config = struct {
    low_watermark: usize,
    high_watermark: usize,
    return_batch: usize,
};

pub const Counters = struct {
    local_hits: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    refill_batches: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    refill_buffers: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    refill_starvation: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    remote_return_batches: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    remote_return_buffers: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    occupancy_max: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
};

pub const Cache = struct {
    slots: []u32,
    count: *usize,
    cfg: Config,
    counters: *Counters,

    pub fn init(slots: []u32, count: *usize, cfg: Config, counters: *Counters) Cache {
        std.debug.assert(cfg.low_watermark <= cfg.high_watermark);
        std.debug.assert(cfg.high_watermark <= slots.len);
        return .{ .slots = slots, .count = count, .cfg = cfg, .counters = counters };
    }

    fn noteOccupancy(self: *Cache) void {
        const occ: u64 = @intCast(self.count.*);
        var cur = self.counters.occupancy_max.load(.monotonic);
        while (occ > cur) {
            if (self.counters.occupancy_max.cmpxchgWeak(cur, occ, .monotonic, .monotonic)) |observed| {
                cur = observed;
            } else {
                break;
            }
        }
    }

    fn refill(self: *Cache, pool: *zabi.shm_pool.ShmPool) void {
        if (self.count.* > self.cfg.low_watermark) return;
        const out = self.slots[self.count.*..self.cfg.high_watermark];
        if (out.len == 0) return;
        const got = pool.allocBufferBatch(out, false);
        if (got == 0) {
            if (self.count.* == 0) _ = self.counters.refill_starvation.fetchAdd(1, .monotonic);
            return;
        }
        _ = self.counters.refill_batches.fetchAdd(1, .monotonic);
        _ = self.counters.refill_buffers.fetchAdd(got, .monotonic);
        self.count.* += got;
        self.noteOccupancy();
    }

    pub fn get(self: *Cache, pool: *zabi.shm_pool.ShmPool) ?u32 {
        const had_cached = self.count.* > 0;
        self.refill(pool);
        if (self.count.* == 0) return null;
        self.count.* -= 1;
        if (had_cached) _ = self.counters.local_hits.fetchAdd(1, .monotonic);
        return self.slots[self.count.*];
    }

    pub fn put(self: *Cache, pool: *zabi.shm_pool.ShmPool, buf_idx: u32) void {
        if (buf_idx == 0) return;
        if (self.count.* >= self.cfg.high_watermark) {
            const return_count = @min(self.cfg.return_batch, self.count.*);
            if (return_count > 0) {
                pool.releaseBufferBatch(self.slots[0..return_count]);
                _ = self.counters.remote_return_batches.fetchAdd(1, .monotonic);
                _ = self.counters.remote_return_buffers.fetchAdd(return_count, .monotonic);
                std.mem.copyForwards(u32, self.slots[0 .. self.count.* - return_count], self.slots[return_count..self.count.*]);
                self.count.* -= return_count;
            } else {
                pool.releaseBuffer(buf_idx);
                _ = self.counters.remote_return_batches.fetchAdd(1, .monotonic);
                _ = self.counters.remote_return_buffers.fetchAdd(1, .monotonic);
                return;
            }
        }
        if (self.count.* < self.cfg.high_watermark) {
            self.slots[self.count.*] = buf_idx;
            self.count.* += 1;
            self.noteOccupancy();
        } else {
            pool.releaseBuffer(buf_idx);
        }
    }

    /// 退出/停止排空：一次批量归还全部缓存 buffer。
    pub fn drain(self: *Cache, pool: *zabi.shm_pool.ShmPool) void {
        if (self.count.* == 0) return;
        const n = self.count.*;
        pool.releaseBufferBatch(self.slots[0..n]);
        _ = self.counters.remote_return_batches.fetchAdd(1, .monotonic);
        _ = self.counters.remote_return_buffers.fetchAdd(n, .monotonic);
        self.count.* = 0;
    }
};

fn initPool(tmp: *std.testing.TmpDir, path_buf: []u8, buffer_count: u32) !zabi.shm_pool.ShmPool {
    const path = try std.fmt.bufPrint(path_buf, ".zig-cache/tmp/{s}/cache_pool", .{tmp.sub_path});
    return zabi.shm_pool.ShmPool.createOrOpen(path, buffer_count, 64, 16, true);
}

test "shm_buffer_cache: high/low watermarks, local hits, batch return and drain preserve quota" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var pool = try initPool(&tmp, &path_buf, 16);
    defer {
        pool.unlink();
        pool.close();
    }
    const initial_free = pool.header.free_stack_top;
    var slots: [4]u32 = undefined;
    var count: usize = 0;
    var counters = Counters{};
    var cache = Cache.init(&slots, &count, .{ .low_watermark = 1, .high_watermark = 4, .return_batch = 2 }, &counters);

    const first = cache.get(&pool) orelse return error.NoBuffer;
    try testing.expect(first != 0);
    try testing.expectEqual(@as(usize, 3), count);
    try testing.expectEqual(@as(u64, 1), counters.refill_batches.load(.monotonic));
    try testing.expectEqual(@as(u64, 4), counters.refill_buffers.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), counters.local_hits.load(.monotonic));

    const second = cache.get(&pool) orelse return error.NoBuffer;
    try testing.expect(second != 0);
    try testing.expectEqual(@as(u64, 1), counters.local_hits.load(.monotonic));

    // 回收到高水位后继续 put 触发批量远端归还（一次归还 2）。
    cache.put(&pool, first);
    cache.put(&pool, second);
    try testing.expectEqual(@as(usize, 4), count);
    const overflow = pool.allocBuffer() orelse return error.NoBuffer;
    cache.put(&pool, overflow);
    try testing.expectEqual(@as(u64, 1), counters.remote_return_batches.load(.monotonic));
    try testing.expectEqual(@as(u64, 2), counters.remote_return_buffers.load(.monotonic));
    try testing.expectEqual(@as(usize, 3), count);
    try testing.expectEqual(@as(u64, 4), counters.occupancy_max.load(.monotonic));

    cache.drain(&pool);
    try testing.expectEqual(@as(usize, 0), count);
    try testing.expectEqual(@as(u64, 2), counters.remote_return_batches.load(.monotonic));
    try testing.expectEqual(initial_free, pool.header.free_stack_top);
}

test "shm_buffer_cache: refill starvation is counted and bounded" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    var pool = try initPool(&tmp, &path_buf, 2);
    defer {
        pool.unlink();
        pool.close();
    }
    var slots: [8]u32 = undefined;
    var count: usize = 0;
    var counters = Counters{};
    var cache = Cache.init(&slots, &count, .{ .low_watermark = 1, .high_watermark = 8, .return_batch = 2 }, &counters);
    const first = cache.get(&pool) orelse return error.NoBuffer;
    // 第一次 get 已把池中唯一 buffer 取走并弹出，此时缓存与共享池均为空。
    try testing.expectEqual(@as(usize, 0), count);
    try testing.expect(cache.get(&pool) == null);
    try testing.expect(counters.refill_starvation.load(.monotonic) >= 1);
    cache.put(&pool, first);
    try testing.expectEqual(@as(usize, 1), count);
    cache.drain(&pool);
    try testing.expectEqual(@as(usize, 0), count);
}
