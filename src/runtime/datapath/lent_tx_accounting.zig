//! D4.7 物理 lent TX 在途与提交到 DMA 完成延迟统计（静态观测，无动态控制器）。
const std = @import("std");

fn decSaturating(atom: *std.atomic.Value(u64), amount: u64) void {
    var cur = atom.load(.monotonic);
    while (cur != 0) {
        const next = if (amount >= cur) 0 else cur - amount;
        if (atom.cmpxchgWeak(cur, next, .monotonic, .monotonic)) |observed| {
            cur = observed;
        } else {
            return;
        }
    }
}

pub const Snapshot = struct {
    inflight_frames: u64,
    inflight_bytes: u64,
    completed_frames: u64,
    completed_bytes: u64,
    completion_samples: u64,
    completion_ns_sum: u64,
    completion_ns_max: u64,
};

pub const LentTxAccounting = struct {
    inflight_frames: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    inflight_bytes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    completed_frames: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    completed_bytes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    completion_samples: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    completion_ns_sum: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    completion_ns_max: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    /// 帧已进入物理 TX（engine tx ring 提交成功，等待 DMA/CQ completion）。
    pub fn noteSubmitted(self: *LentTxAccounting, frame_bytes: u64) void {
        _ = self.inflight_frames.fetchAdd(1, .monotonic);
        _ = self.inflight_bytes.fetchAdd(frame_bytes, .monotonic);
    }

    /// DMA 完成回收：扣减在途并记录提交->完成延迟。submitted_ns==0 时只扣减。
    pub fn noteCompleted(self: *LentTxAccounting, frame_bytes: u64, submitted_ns: u64, now_ns: u64) void {
        decSaturating(&self.inflight_frames, 1);
        decSaturating(&self.inflight_bytes, frame_bytes);
        _ = self.completed_frames.fetchAdd(1, .monotonic);
        _ = self.completed_bytes.fetchAdd(frame_bytes, .monotonic);
        if (submitted_ns == 0 or now_ns < submitted_ns) return;
        const latency = now_ns - submitted_ns;
        _ = self.completion_samples.fetchAdd(1, .monotonic);
        _ = self.completion_ns_sum.fetchAdd(latency, .monotonic);
        var cur = self.completion_ns_max.load(.monotonic);
        while (latency > cur) {
            if (self.completion_ns_max.cmpxchgWeak(cur, latency, .monotonic, .monotonic)) |observed| {
                cur = observed;
            } else {
                break;
            }
        }
    }

    pub fn snapshot(self: *const LentTxAccounting) Snapshot {
        return .{
            .inflight_frames = self.inflight_frames.load(.monotonic),
            .inflight_bytes = self.inflight_bytes.load(.monotonic),
            .completed_frames = self.completed_frames.load(.monotonic),
            .completed_bytes = self.completed_bytes.load(.monotonic),
            .completion_samples = self.completion_samples.load(.monotonic),
            .completion_ns_sum = self.completion_ns_sum.load(.monotonic),
            .completion_ns_max = self.completion_ns_max.load(.monotonic),
        };
    }
};

test "lent_tx_accounting: tracks inflight bytes across byte-credit oversubscription and delayed DMA completion" {
    var acc = LentTxAccounting{};
    // 假设静态字节额度为 4096：提交 3 帧共 6144B（帧额度仍可用时字节额度已超）。
    acc.noteSubmitted(2048);
    acc.noteSubmitted(2048);
    acc.noteSubmitted(2048);
    var snap = acc.snapshot();
    try std.testing.expectEqual(@as(u64, 3), snap.inflight_frames);
    try std.testing.expectEqual(@as(u64, 6144), snap.inflight_bytes);
    try std.testing.expect(snap.inflight_bytes > 4096);

    // 延迟完成：只完成前两帧，inflight 与 App 引用未释放场景保持非零。
    acc.noteCompleted(2048, 1_000_000, 1_250_000);
    acc.noteCompleted(2048, 1_100_000, 4_600_000);
    snap = acc.snapshot();
    try std.testing.expectEqual(@as(u64, 1), snap.inflight_frames);
    try std.testing.expectEqual(@as(u64, 2048), snap.inflight_bytes);
    try std.testing.expectEqual(@as(u64, 2), snap.completed_frames);
    try std.testing.expectEqual(@as(u64, 4096), snap.completed_bytes);
    try std.testing.expectEqual(@as(u64, 2), snap.completion_samples);
    try std.testing.expectEqual(@as(u64, 250_000 + 3_500_000), snap.completion_ns_sum);
    try std.testing.expectEqual(@as(u64, 3_500_000), snap.completion_ns_max);

    acc.noteCompleted(2048, 0, 5_000_000);
    snap = acc.snapshot();
    try std.testing.expectEqual(@as(u64, 0), snap.inflight_frames);
    try std.testing.expectEqual(@as(u64, 0), snap.inflight_bytes);
    try std.testing.expectEqual(@as(u64, 2), snap.completion_samples);

    // 重复 completion 不允许把在途计数下溢。
    acc.noteCompleted(2048, 0, 5_000_000);
    snap = acc.snapshot();
    try std.testing.expectEqual(@as(u64, 0), snap.inflight_frames);
    try std.testing.expectEqual(@as(u64, 0), snap.inflight_bytes);
}
