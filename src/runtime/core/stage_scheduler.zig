//! 面向 QueueOwner 阶段的有界就绪列表调度器。
//!
//! 调度器不拥有队列，也不存储指针。调用方提供
//! 每轮就绪快照；持久游标与赤字状态可防止
//! 位于索引 0 的热队列独占本轮。

const std = @import("std");

pub const MaxEntries: usize = 256;

pub const DrrScheduler = struct {
    cursor: usize = 0,
    deficits: [MaxEntries]u32 = [_]u32{0} ** MaxEntries,
    quantum: [MaxEntries]u32 = [_]u32{1} ** MaxEntries,

    pub fn init(entry_count: usize) DrrScheduler {
        var result = DrrScheduler{};
        result.setEntryCount(entry_count);
        return result;
    }

    pub fn setEntryCount(self: *DrrScheduler, entry_count: usize) void {
        const count = @min(entry_count, MaxEntries);
        for (0..count) |index| {
            if (self.quantum[index] == 0) self.quantum[index] = 1;
            if (self.deficits[index] > self.quantum[index] * 4) self.deficits[index] = 0;
        }
        if (self.cursor >= count and count != 0) self.cursor = 0;
    }

    pub fn nextReady(self: *DrrScheduler, ready: []const bool) ?usize {
        if (ready.len == 0) return null;
        const count = @min(ready.len, MaxEntries);
        var scanned: usize = 0;
        while (scanned < count) : (scanned += 1) {
            const index = (self.cursor + scanned) % count;
            if (!ready[index]) continue;
            if (self.deficits[index] == 0) self.deficits[index] = self.quantum[index];
            self.deficits[index] -= 1;
            self.cursor = (index + 1) % count;
            return index;
        }
        return null;
    }

    /// 选择本轮尚未被选择的下一项。这样在就绪队列
    /// 获得优先服务之后，仍能保持冷队列的物理
    /// QueueOwner 轮询存活。
    pub fn nextUnselected(self: *DrrScheduler, selected: []const bool) ?usize {
        if (selected.len == 0) return null;
        const count = @min(selected.len, MaxEntries);
        var scanned: usize = 0;
        while (scanned < count) : (scanned += 1) {
            const index = (self.cursor + scanned) % count;
            if (selected[index]) continue;
            self.cursor = (index + 1) % count;
            return index;
        }
        return null;
    }

    pub fn setQuantum(self: *DrrScheduler, index: usize, quantum: u32) void {
        if (index >= MaxEntries or quantum == 0) return;
        self.quantum[index] = quantum;
    }
};

test "stage_scheduler: stage scheduler rotates continuously ready queues" {
    var scheduler = DrrScheduler.init(3);
    const ready = [_]bool{ true, true, true };
    try std.testing.expectEqual(@as(usize, 0), scheduler.nextReady(&ready).?);
    try std.testing.expectEqual(@as(usize, 1), scheduler.nextReady(&ready).?);
    try std.testing.expectEqual(@as(usize, 2), scheduler.nextReady(&ready).?);
    try std.testing.expectEqual(@as(usize, 0), scheduler.nextReady(&ready).?);
}

test "stage_scheduler: stage scheduler skips non-ready queues without starvation" {
    var scheduler = DrrScheduler.init(3);
    const ready = [_]bool{ false, true, false };
    for (0..8) |_| try std.testing.expectEqual(@as(usize, 1), scheduler.nextReady(&ready).?);
    const empty = [_]bool{ false, false, false };
    try std.testing.expect(scheduler.nextReady(&empty) == null);
}

test "stage_scheduler: stage scheduler honors a bounded deficit quantum" {
    var scheduler = DrrScheduler.init(2);
    scheduler.setQuantum(0, 2);
    const ready = [_]bool{ true, true };
    try std.testing.expectEqual(@as(usize, 0), scheduler.nextReady(&ready).?);
    try std.testing.expectEqual(@as(usize, 1), scheduler.nextReady(&ready).?);
    try std.testing.expectEqual(@as(usize, 0), scheduler.nextReady(&ready).?);
}

test "stage_scheduler: stage scheduler falls back to each cold entry once per round" {
    var scheduler = DrrScheduler.init(3);
    const ready = [_]bool{ true, false, false };
    var selected = [_]bool{ false, false, false };
    try std.testing.expectEqual(@as(usize, 0), scheduler.nextReady(&ready).?);
    selected[0] = true;
    try std.testing.expectEqual(@as(usize, 1), scheduler.nextUnselected(&selected).?);
    selected[1] = true;
    try std.testing.expectEqual(@as(usize, 2), scheduler.nextUnselected(&selected).?);
    selected[2] = true;
    try std.testing.expect(scheduler.nextUnselected(&selected) == null);
}
