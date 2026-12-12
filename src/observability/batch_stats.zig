//! 批量处理统计快照与累计器。
const std = @import("std");
const atomic = std.atomic;

pub const BatchStatsSnapshot = struct {
    rx_samples: u64,
    rx_total: u64,
    rx_max: u64,
    rx_le_1: u64,
    rx_le_4: u64,
    rx_le_8: u64,
    rx_le_16: u64,
    rx_le_32: u64,
    rx_le_64: u64,
    rx_le_128: u64,
    rx_gt_128: u64,
};

pub const BatchStats = struct {
    rx_samples: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_total: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_max: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_1: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_4: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_8: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_16: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_32: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_64: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_le_128: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_gt_128: atomic.Value(u64) = atomic.Value(u64).init(0),

    pub fn recordRx(self: *BatchStats, size: usize) void {
        const s: u64 = @intCast(size);
        _ = self.rx_samples.fetchAdd(1, .monotonic);
        _ = self.rx_total.fetchAdd(s, .monotonic);
        while (true) {
            const old = self.rx_max.load(.monotonic);
            if (s <= old) break;
            if (self.rx_max.cmpxchgWeak(old, s, .monotonic, .monotonic) == null) break;
        }
        if (size <= 1) {
            _ = self.rx_le_1.fetchAdd(1, .monotonic);
        } else if (size <= 4) {
            _ = self.rx_le_4.fetchAdd(1, .monotonic);
        } else if (size <= 8) {
            _ = self.rx_le_8.fetchAdd(1, .monotonic);
        } else if (size <= 16) {
            _ = self.rx_le_16.fetchAdd(1, .monotonic);
        } else if (size <= 32) {
            _ = self.rx_le_32.fetchAdd(1, .monotonic);
        } else if (size <= 64) {
            _ = self.rx_le_64.fetchAdd(1, .monotonic);
        } else if (size <= 128) {
            _ = self.rx_le_128.fetchAdd(1, .monotonic);
        } else {
            _ = self.rx_gt_128.fetchAdd(1, .monotonic);
        }
    }

    pub fn snapshot(self: *BatchStats) BatchStatsSnapshot {
        return .{
            .rx_samples = self.rx_samples.load(.seq_cst),
            .rx_total = self.rx_total.load(.seq_cst),
            .rx_max = self.rx_max.load(.seq_cst),
            .rx_le_1 = self.rx_le_1.load(.seq_cst),
            .rx_le_4 = self.rx_le_4.load(.seq_cst),
            .rx_le_8 = self.rx_le_8.load(.seq_cst),
            .rx_le_16 = self.rx_le_16.load(.seq_cst),
            .rx_le_32 = self.rx_le_32.load(.seq_cst),
            .rx_le_64 = self.rx_le_64.load(.seq_cst),
            .rx_le_128 = self.rx_le_128.load(.seq_cst),
            .rx_gt_128 = self.rx_gt_128.load(.seq_cst),
        };
    }

    pub fn reset(self: *BatchStats) void {
        self.rx_samples.store(0, .seq_cst);
        self.rx_total.store(0, .seq_cst);
        self.rx_max.store(0, .seq_cst);
        self.rx_le_1.store(0, .seq_cst);
        self.rx_le_4.store(0, .seq_cst);
        self.rx_le_8.store(0, .seq_cst);
        self.rx_le_16.store(0, .seq_cst);
        self.rx_le_32.store(0, .seq_cst);
        self.rx_le_64.store(0, .seq_cst);
        self.rx_le_128.store(0, .seq_cst);
        self.rx_gt_128.store(0, .seq_cst);
    }
};

pub const BatchStatsPlain = struct {
    rx_samples: u64 = 0,
    rx_total: u64 = 0,
    rx_max: u64 = 0,
    rx_le_1: u64 = 0,
    rx_le_4: u64 = 0,
    rx_le_8: u64 = 0,
    rx_le_16: u64 = 0,
    rx_le_32: u64 = 0,
    rx_le_64: u64 = 0,
    rx_le_128: u64 = 0,
    rx_gt_128: u64 = 0,

    pub fn recordRx(self: *BatchStatsPlain, size: usize) void {
        const s: u64 = @intCast(size);
        self.rx_samples += 1;
        self.rx_total += s;
        if (s > self.rx_max) self.rx_max = s;
        if (size <= 1) {
            self.rx_le_1 += 1;
        } else if (size <= 4) {
            self.rx_le_4 += 1;
        } else if (size <= 8) {
            self.rx_le_8 += 1;
        } else if (size <= 16) {
            self.rx_le_16 += 1;
        } else if (size <= 32) {
            self.rx_le_32 += 1;
        } else if (size <= 64) {
            self.rx_le_64 += 1;
        } else if (size <= 128) {
            self.rx_le_128 += 1;
        } else {
            self.rx_gt_128 += 1;
        }
    }

    pub fn snapshot(self: *const BatchStatsPlain) BatchStatsSnapshot {
        return .{
            .rx_samples = self.rx_samples,
            .rx_total = self.rx_total,
            .rx_max = self.rx_max,
            .rx_le_1 = self.rx_le_1,
            .rx_le_4 = self.rx_le_4,
            .rx_le_8 = self.rx_le_8,
            .rx_le_16 = self.rx_le_16,
            .rx_le_32 = self.rx_le_32,
            .rx_le_64 = self.rx_le_64,
            .rx_le_128 = self.rx_le_128,
            .rx_gt_128 = self.rx_gt_128,
        };
    }

    pub fn addToAtomic(self: *const BatchStatsPlain, target: *BatchStats) void {
        _ = target.rx_samples.fetchAdd(self.rx_samples, .monotonic);
        _ = target.rx_total.fetchAdd(self.rx_total, .monotonic);
        if (self.rx_max > target.rx_max.load(.monotonic))
            target.rx_max.store(self.rx_max, .monotonic);
        _ = target.rx_le_1.fetchAdd(self.rx_le_1, .monotonic);
        _ = target.rx_le_4.fetchAdd(self.rx_le_4, .monotonic);
        _ = target.rx_le_8.fetchAdd(self.rx_le_8, .monotonic);
        _ = target.rx_le_16.fetchAdd(self.rx_le_16, .monotonic);
        _ = target.rx_le_32.fetchAdd(self.rx_le_32, .monotonic);
        _ = target.rx_le_64.fetchAdd(self.rx_le_64, .monotonic);
        _ = target.rx_le_128.fetchAdd(self.rx_le_128, .monotonic);
        _ = target.rx_gt_128.fetchAdd(self.rx_gt_128, .monotonic);
    }

    pub fn reset(self: *BatchStatsPlain) void {
        @memset(std.mem.asBytes(self), 0);
    }
};

test "batch_stats: batch stats records rx histogram and max" {
    var bs = BatchStats{};
    bs.recordRx(1);
    bs.recordRx(3);
    bs.recordRx(9);
    bs.recordRx(70);
    bs.recordRx(200);
    const snap = bs.snapshot();
    try std.testing.expectEqual(@as(u64, 5), snap.rx_samples);
    try std.testing.expectEqual(@as(u64, 283), snap.rx_total);
    try std.testing.expectEqual(@as(u64, 200), snap.rx_max);
    try std.testing.expectEqual(@as(u64, 1), snap.rx_le_1);
    try std.testing.expectEqual(@as(u64, 1), snap.rx_le_4);
    try std.testing.expectEqual(@as(u64, 1), snap.rx_le_16);
    try std.testing.expectEqual(@as(u64, 1), snap.rx_le_128);
    try std.testing.expectEqual(@as(u64, 1), snap.rx_gt_128);
}
