//! P6 D6.1: 共享 QueueOwner 的按字节计费 per-App DRR 调度原型。
//!
//! 仅提供确定性的字节公平预算与 active lane 轮转；尚未接入
//! `drainTypedTxDescriptors` 的 per-App mailbox 拆分，接入前不改变生产调度。

const std = @import("std");

pub const MAX_APPS: usize = 64;

pub const Config = struct {
    /// 每个 App 每次被访问补充的字节额度。
    quantum_bytes: u32 = 4096,
    /// deficit 上限，防止长时间受限/空闲后积累无限突发额度。
    deficit_cap_bytes: u32 = 16384,
    /// 单次访问允许服务的最大字节数（同时限制突发）。
    max_burst_bytes: u32 = 8192,
};

pub const Stats = struct {
    visits: u64 = 0,
    services: u64 = 0,
    served_bytes: u64 = 0,
    idle_removals: u64 = 0,
    max_active: u64 = 0,
};

pub const Scheduler = struct {
    cfg: Config,
    pending: [MAX_APPS]u64 = [_]u64{0} ** MAX_APPS,
    deficit: [MAX_APPS]u32 = [_]u32{0} ** MAX_APPS,
    active: [MAX_APPS]u16 = [_]u16{0} ** MAX_APPS,
    in_active: [MAX_APPS]bool = [_]bool{false} ** MAX_APPS,
    /// D6.8: 每 App 权重（>=1），单次访问补充 quantum * weight 字节额度。
    weights: [MAX_APPS]u16 = [_]u16{1} ** MAX_APPS,
    active_count: usize = 0,
    cursor: usize = 0,
    stats: Stats = .{},

    pub fn init(cfg: Config) Scheduler {
        const quantum = @max(cfg.quantum_bytes, 1);
        const cap = @max(cfg.deficit_cap_bytes, quantum);
        const burst = @max(cfg.max_burst_bytes, 1);
        return .{ .cfg = .{
            .quantum_bytes = quantum,
            .deficit_cap_bytes = cap,
            .max_burst_bytes = burst,
        } };
    }

    fn removeActiveAt(self: *Scheduler, idx: usize) void {
        const last = self.active_count - 1;
        if (idx != last) self.active[idx] = self.active[last];
        self.active_count = last;
        if (self.active_count == 0) {
            self.cursor = 0;
        } else if (idx < self.cursor) {
            self.cursor -= 1;
        } else if (self.cursor >= self.active_count) {
            self.cursor = 0;
        }
    }

    fn advanceCursor(self: *Scheduler) void {
        if (self.active_count == 0) {
            self.cursor = 0;
        } else {
            self.cursor = (self.cursor + 1) % self.active_count;
        }
    }

    pub fn setWeight(self: *Scheduler, app_slot: u16, weight: u16) bool {
        if (app_slot >= MAX_APPS or weight == 0) return false;
        self.weights[app_slot] = @min(weight, 64);
        if (self.deficit[app_slot] > self.cfg.deficit_cap_bytes) {
            self.deficit[app_slot] = self.cfg.deficit_cap_bytes;
        }
        return true;
    }

    pub fn weightOf(self: *const Scheduler, app_slot: u16) u16 {
        if (app_slot >= MAX_APPS) return 0;
        return self.weights[app_slot];
    }

    /// 记录某 App 有新待发字节；首次进入 active 列表时带当前 deficit。
    pub fn notePending(self: *Scheduler, app_slot: u16, bytes: u64) bool {
        if (app_slot >= MAX_APPS or bytes == 0) return false;
        self.pending[app_slot] +|= bytes;
        if (!self.in_active[app_slot]) {
            if (self.active_count >= MAX_APPS) return false;
            self.active[self.active_count] = app_slot;
            self.active_count += 1;
            self.in_active[app_slot] = true;
            self.stats.max_active = @max(self.stats.max_active, self.active_count);
        }
        return true;
    }

    /// 选择下一个 App 并返回本次可服务字节数；调用方按返回值实际消费。
    /// 服务后若仍有 pending 保持在 active 列表并轮转到下一个 App。
    pub fn nextService(self: *Scheduler, app_out: *u16, bytes_out: *u32) bool {
        var skipped: usize = 0;
        while (self.active_count > 0 and skipped < self.active_count) : (skipped += 1) {
            if (self.cursor >= self.active_count) self.cursor = 0;
            const app = self.active[self.cursor];
            self.stats.visits += 1;
            if (self.pending[app] == 0) {
                self.deficit[app] = 0;
                self.in_active[app] = false;
                self.stats.idle_removals += 1;
                self.removeActiveAt(self.cursor);
                continue;
            }
            const quantum_weighted: u64 = @as(u64, self.cfg.quantum_bytes) * @as(u64, self.weights[app]);
            const replenished: u64 = @as(u64, self.deficit[app]) + quantum_weighted;
            self.deficit[app] = @intCast(@min(replenished, self.cfg.deficit_cap_bytes));
            const serve_u64 = @min(
                self.pending[app],
                @min(@as(u64, self.deficit[app]), @as(u64, self.cfg.max_burst_bytes)),
            );
            const serve: u32 = @intCast(serve_u64);
            self.pending[app] -= serve;
            self.deficit[app] -= serve;
            self.stats.services += 1;
            self.stats.served_bytes +%= serve;
            app_out.* = app;
            bytes_out.* = serve;
            if (self.pending[app] == 0) {
                self.deficit[app] = 0;
                self.in_active[app] = false;
                self.removeActiveAt(self.cursor);
            } else {
                self.advanceCursor();
            }
            return true;
        }
        return false;
    }

    pub fn pendingOf(self: *const Scheduler, app_slot: u16) u64 {
        if (app_slot >= MAX_APPS) return 0;
        return self.pending[app_slot];
    }

    pub fn deficitOf(self: *const Scheduler, app_slot: u16) u32 {
        if (app_slot >= MAX_APPS) return 0;
        return self.deficit[app_slot];
    }
};

test "app_drr_scheduler: byte-based quantum bounds burst and drains small app without starvation" {
    var s = Scheduler.init(.{ .quantum_bytes = 1024, .deficit_cap_bytes = 4096, .max_burst_bytes = 1024 });
    try std.testing.expect(s.notePending(0, 10_000));
    try std.testing.expect(s.notePending(1, 4000));
    try std.testing.expect(s.notePending(2, 1000));
    try std.testing.expect(!s.notePending(MAX_APPS, 1));
    try std.testing.expect(!s.notePending(0, 0));

    var served_by: [3]u64 = .{ 0, 0, 0 };
    var order: [3]u16 = undefined;
    var order_len: usize = 0;
    var first_big_services: usize = 0;
    var app: u16 = 0;
    var bytes: u32 = 0;
    while (s.nextService(&app, &bytes)) {
        try std.testing.expect(bytes > 0 and bytes <= 1024);
        served_by[app] += bytes;
        if (order_len < order.len) {
            order[order_len] = app;
            order_len += 1;
        }
        if (app == 0) first_big_services += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), order_len);
    try std.testing.expectEqual(@as(u16, 0), order[0]);
    try std.testing.expectEqual(@as(u16, 1), order[1]);
    try std.testing.expectEqual(@as(u16, 2), order[2]);
    try std.testing.expectEqual(@as(u64, 10_000), served_by[0]);
    try std.testing.expectEqual(@as(u64, 4000), served_by[1]);
    try std.testing.expectEqual(@as(u64, 1000), served_by[2]);
    try std.testing.expect(first_big_services >= 10);
    try std.testing.expectEqual(@as(usize, 0), s.active_count);
    try std.testing.expectEqual(@as(u64, 0), s.pendingOf(0));
    try std.testing.expect(s.stats.served_bytes >= 15_000);
    try std.testing.expectEqual(@as(u64, 3), s.stats.max_active);
}

test "app_drr_scheduler: deficit cap bounds accumulated credit and idle removal resets state" {
    var s = Scheduler.init(.{ .quantum_bytes = 512, .deficit_cap_bytes = 512, .max_burst_bytes = 128 });
    try std.testing.expect(s.notePending(0, 4096));
    try std.testing.expect(s.notePending(1, 512));
    var app: u16 = 0;
    var bytes: u32 = 0;
    var steps: usize = 0;
    while (s.nextService(&app, &bytes)) : (steps += 1) {
        try std.testing.expect(bytes <= 128);
        try std.testing.expect(s.deficitOf(0) <= 512);
        try std.testing.expect(s.deficitOf(1) <= 512);
        if (steps > 100) return error.TestUnexpectedResult;
    }
    try std.testing.expectEqual(@as(usize, 0), s.active_count);
    try std.testing.expectEqual(@as(u32, 0), s.deficitOf(0));
    // 空闲重新加入应重新获得量子额度，不携带旧 deficit。
    try std.testing.expect(s.notePending(0, 2048));
    try std.testing.expect(s.nextService(&app, &bytes));
    try std.testing.expectEqual(@as(u16, 0), app);
    try std.testing.expectEqual(@as(u32, 128), bytes);

    // 无 pending 的 active 条目在下一轮被清理并计 idle_removals。
    var s2 = Scheduler.init(.{});
    try std.testing.expect(s2.notePending(3, 64));
    s2.pending[3] = 0;
    var a2: u16 = 0;
    var b2: u32 = 0;
    try std.testing.expect(!s2.nextService(&a2, &b2));
    try std.testing.expectEqual(@as(u64, 1), s2.stats.idle_removals);
    try std.testing.expectEqual(@as(usize, 0), s2.active_count);
}
