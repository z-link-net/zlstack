//! 稳定槽 UDP 读取闸门：每个端口保持一个 Slot 存活直到所有用户停止。
//! 路由 owner 与重试校验属于调用方，位于租约内部。
const std = @import("std");

pub const Slot = struct {
    const closed: u64 = 1 << 31;
    const readers: u64 = closed - 1;
    const generation_shift = 32;
    state: std.atomic.Value(u64) = .init(closed),

    pub const Lease = struct { generation: u32 };

    /// 只有生命周期属主可打开已排空的槽。generation 绝不回绕。
    pub fn open(self: *Slot) error{ Busy, GenerationExhausted }!u32 {
        const old = self.state.load(.acquire);
        if (old & (closed | readers) != closed) return error.Busy;
        const generation: u32 = @intCast(old >> generation_shift);
        if (generation == std.math.maxInt(u32)) return error.GenerationExhausted;
        const next = generation + 1;
        if (self.state.cmpxchgStrong(old, @as(u64, next) << generation_shift, .acq_rel, .acquire) != null) return error.Busy;
        return next;
    }

    /// 有界工作；区分竞争与已关闭或陈旧槽。
    pub fn acquire(self: *Slot, generation: u32) error{ Stale, Closed, Full, Contended }!Lease {
        const old = self.state.load(.acquire);
        if (old >> generation_shift != generation) return error.Stale;
        if (old & closed != 0) return error.Closed;
        if (old & readers == readers) return error.Full;
        if (self.state.cmpxchgStrong(old, old + 1, .acq_rel, .acquire) != null) return error.Contended;
        return .{ .generation = generation };
    }

    /// 每次成功获取恰好一次释放。租约副本不安全。
    pub fn release(self: *Slot, lease: Lease) error{InvalidLease}!void {
        var old = self.state.load(.acquire);
        while (true) {
            if (old >> generation_shift != lease.generation or old & readers == 0) return error.InvalidLease;
            if (self.state.cmpxchgWeak(old, old - 1, .release, .monotonic)) |actual| {
                old = actual;
            } else return;
        }
    }

    /// 单一原子转换；旧世代无法关闭重开的路由。
    pub fn beginClose(self: *Slot, generation: u32) bool {
        if (generation == 0) return false;
        var old = self.state.load(.acquire);
        while (true) {
            if (old >> generation_shift != generation) return false;
            if (old & closed != 0) return true;
            if (self.state.cmpxchgWeak(old, old | closed, .acq_rel, .acquire)) |actual| {
                old = actual;
            } else return true;
        }
    }

    /// 从控制任务轮询；超时必须使槽保持关闭且存活。
    pub fn isDrained(self: *const Slot, generation: u32) bool {
        if (generation == 0) return false;
        const value = self.state.load(.acquire);
        return value >> generation_shift == generation and value & (closed | readers) == closed;
    }
};

test "udp route gate: close drains and stale generation cannot acquire or close" {
    var slot: Slot = .{};
    try std.testing.expect(!slot.beginClose(0));
    try std.testing.expect(!slot.isDrained(0));
    const first = try slot.open();
    const lease = try slot.acquire(first);
    try std.testing.expect(slot.beginClose(first));
    try std.testing.expect(!slot.isDrained(first));
    try std.testing.expectError(error.Busy, slot.open());
    try std.testing.expectError(error.Closed, slot.acquire(first));
    try slot.release(lease);
    try std.testing.expect(slot.isDrained(first));
    try std.testing.expectError(error.InvalidLease, slot.release(lease));
    const second = try slot.open();
    try std.testing.expect(second != first);
    try std.testing.expectError(error.Stale, slot.acquire(first));
    try std.testing.expect(!slot.beginClose(first));
}

fn raceReader(slot: *Slot, generation: u32, start: *std.atomic.Value(bool)) void {
    while (!start.load(.acquire)) std.atomic.spinLoopHint();
    for (0..10000) |_| {
        if (slot.acquire(generation)) |lease| {
            slot.release(lease) catch return;
        } else |_| {}
    }
}

test "udp route gate: concurrent readers race close and drain" {
    for (0..20) |_| {
        var slot: Slot = .{};
        const generation = try slot.open();
        var start: std.atomic.Value(bool) = .init(false);
        var threads: [4]std.Thread = undefined;
        for (&threads) |*thread| thread.* = try std.Thread.spawn(.{}, raceReader, .{ &slot, generation, &start });
        start.store(true, .release);
        try std.testing.expect(slot.beginClose(generation));
        for (threads) |thread| thread.join();
        try std.testing.expect(slot.isDrained(generation));
        try std.testing.expectError(error.Closed, slot.acquire(generation));
        _ = try slot.open();
    }
}
