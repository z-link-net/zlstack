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
    /// 单帧超大帧例外上限；默认 1536 对应 TypedTxDescriptor 最大载荷。
    /// 设为 0 可关闭单帧例外（仅允许 base grant）。
    max_frame_bytes: u32 = 1536,
};

pub const Stats = struct {
    visits: u64 = 0,
    services: u64 = 0,
    served_bytes: u64 = 0,
    idle_removals: u64 = 0,
    max_active: u64 = 0,
    /// active 表已满导致 notePending 拒绝的次数。
    rejected_notes: u64 = 0,
    /// removeApp 清除的 App 数量。
    removed_apps: u64 = 0,
    /// settleService 未消耗的授权额度累计（用于诊断部分服务）。
    refunded_bytes: u64 = 0,
    /// 单帧例外触发次数。
    single_frame_grants: u64 = 0,
};

/// 单次授权状态；消费者必须在下一次 nextGrant 前调用 settleService。
const PendingGrant = struct {
    app_slot: u16,
    granted: u32,
};

/// 结算参数校验错误；调用方应把非法状态视为调度器不变量被破坏。
pub const SettleError = error{
    InvalidAppSlot,
    NoGrant,
    GrantMismatch,
    GrantedExceedsPending,
    ActualExceedsGranted,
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
    in_flight: ?PendingGrant = null,
    stats: Stats = .{},

    pub fn init(cfg: Config) Scheduler {
        const quantum = @max(cfg.quantum_bytes, 1);
        const cap = @max(cfg.deficit_cap_bytes, quantum);
        const burst = @max(cfg.max_burst_bytes, 1);
        return .{ .cfg = .{
            .quantum_bytes = quantum,
            .deficit_cap_bytes = cap,
            .max_burst_bytes = burst,
            .max_frame_bytes = cfg.max_frame_bytes,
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

    fn removeActiveBySlot(self: *Scheduler, app_slot: u16) bool {
        var idx: usize = 0;
        while (idx < self.active_count) : (idx += 1) {
            if (self.active[idx] == app_slot) {
                self.removeActiveAt(idx);
                return true;
            }
        }
        return false;
    }

    /// 重置单个 App 的调度状态，用于 teardown 或 handle 复用。
    /// 清除 pending/deficit/active 并把权重恢复默认 1；返回 false 表示槽位非法。
    pub fn resetApp(self: *Scheduler, app_slot: u16) bool {
        if (app_slot >= MAX_APPS) return false;
        if (self.in_flight) |grant| {
            if (grant.app_slot == app_slot) self.in_flight = null;
        }
        if (self.in_active[app_slot]) {
            _ = self.removeActiveBySlot(app_slot);
            self.in_active[app_slot] = false;
        }
        self.pending[app_slot] = 0;
        self.deficit[app_slot] = 0;
        self.weights[app_slot] = 1;
        return true;
    }

    /// 移除单个 App 并计入 removed_apps；语义与 resetApp 相同，额外用于 teardown 诊断。
    pub fn removeApp(self: *Scheduler, app_slot: u16) bool {
        if (!self.resetApp(app_slot)) return false;
        self.stats.removed_apps += 1;
        return true;
    }

    /// 设置每 App 权重；0 拒绝，超过 64 截断，已有 deficit 超 cap 时立即收敛。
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
    /// active 表满时在修改 pending 前失败，确保拒绝不会留下无法服务的字节。
    pub fn notePending(self: *Scheduler, app_slot: u16, bytes: u64) bool {
        if (app_slot >= MAX_APPS or bytes == 0) return false;
        if (!self.in_active[app_slot] and self.active_count >= MAX_APPS) {
            self.stats.rejected_notes += 1;
            return false;
        }
        self.pending[app_slot] +|= bytes;
        if (!self.in_active[app_slot]) {
            self.active[self.active_count] = app_slot;
            self.active_count += 1;
            self.in_active[app_slot] = true;
            self.stats.max_active = @max(self.stats.max_active, self.active_count);
        }
        return true;
    }

    /// 第一阶段授权：选择下一个 App 并补充 deficit，返回本次最多可服务字节数。
    /// 不扣减 pending，仅补充 deficit 并记录 in_flight；调用方必须随后调用
    /// settleService 结算实际消费字节。若上一个授权尚未结算则返回 false。
    pub fn nextGrant(self: *Scheduler, app_out: *u16, grant_out: *u32) bool {
        if (self.in_flight != null) return false;
        // 以进入循环前的 active_count 快照作为访问上限：移除空闲条目会缩小
        // active_count，若直接用实时值作边界，会在仍有 live App 时提前退出。
        // 每次移除都会永久减少一个 active 条目，因此固定上限保证终止。
        const initial_count = self.active_count;
        var visited: usize = 0;
        while (self.active_count > 0 and visited < initial_count) : (visited += 1) {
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
            self.in_flight = .{ .app_slot = app, .granted = serve };
            app_out.* = app;
            grant_out.* = serve;
            return true;
        }
        if (self.active_count == 0) self.cursor = 0;
        return false;
    }

    /// 为单个超过 quantum/max_burst 的帧提升当前授权额度，避免小 quantum 配置死锁。
    /// 仅在当前 in-flight 授权属于该 App、帧长不超过 max_frame_bytes 且完整帧已在
    /// pending 中时生效；每次访问最多提升一帧，实际消费由 settleService 计账。
    pub fn topUpGrantForSingleFrame(
        self: *Scheduler,
        app_slot: u16,
        grant_out: *u32,
        head_len: u32,
    ) bool {
        const inflight = self.in_flight orelse return false;
        if (inflight.app_slot != app_slot) return false;
        if (app_slot >= MAX_APPS or head_len == 0) return false;
        if (self.cfg.max_frame_bytes == 0 or head_len > self.cfg.max_frame_bytes) return false;
        if (!self.in_active[app_slot]) return false;
        if (head_len <= inflight.granted) return false;
        if (@as(u64, head_len) > self.pending[app_slot]) return false;
        self.in_flight = .{ .app_slot = app_slot, .granted = head_len };
        self.stats.single_frame_grants += 1;
        grant_out.* = head_len;
        return true;
    }

    fn applySettlement(self: *Scheduler, app_slot: u16, granted: u32, actual_bytes: u32) void {
        // pending 只扣真实服务字节，保证字节守恒；未用完的授权仅做诊断计数，
        // deficit 只按 actual_bytes 扣减，始终不超过 deficit_cap_bytes。
        if (actual_bytes < granted) {
            self.stats.refunded_bytes +%= @as(u64, granted - actual_bytes);
        }
        self.pending[app_slot] -= @as(u64, actual_bytes);
        self.deficit[app_slot] = if (self.deficit[app_slot] >= actual_bytes)
            self.deficit[app_slot] - actual_bytes
        else
            0;
        if (actual_bytes > 0) {
            self.stats.services += 1;
            self.stats.served_bytes +%= actual_bytes;
        }
        self.in_flight = null;
        if (self.pending[app_slot] == 0) {
            self.deficit[app_slot] = 0;
            self.in_active[app_slot] = false;
            if (self.active_count > 0 and
                self.cursor < self.active_count and
                self.active[self.cursor] == app_slot)
            {
                self.removeActiveAt(self.cursor);
            } else {
                _ = self.removeActiveBySlot(app_slot);
            }
        } else {
            self.advanceCursor();
        }
    }

    /// 第二阶段结算：按实际消费字节扣减 pending/deficit，并推进或移除 active App。
    /// actual_bytes 必须不超过 granted，且 granted 与当前 nextGrant/topUp 授权一致。
    pub fn settleService(
        self: *Scheduler,
        app_slot: u16,
        granted: u32,
        actual_bytes: u32,
    ) SettleError!void {
        if (app_slot >= MAX_APPS) return error.InvalidAppSlot;
        const inflight = self.in_flight orelse return error.NoGrant;
        if (inflight.app_slot != app_slot or inflight.granted != granted) return error.GrantMismatch;
        if (@as(u64, granted) > self.pending[app_slot]) return error.GrantedExceedsPending;
        if (actual_bytes > granted) return error.ActualExceedsGranted;
        self.applySettlement(app_slot, granted, actual_bytes);
    }

    /// 兼容接口：选择下一个 App 并按完整授权额度立即结算。
    /// 新调用方应使用 nextGrant/settleService 以按实际发送字节计账。
    pub fn nextService(self: *Scheduler, app_out: *u16, bytes_out: *u32) bool {
        if (!self.nextGrant(app_out, bytes_out)) return false;
        const granted = bytes_out.*;
        self.applySettlement(app_out.*, granted, granted);
        return true;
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

test "app_drr_scheduler: multiple idle entries do not hide remaining live app" {
    // 排列为 [idle, live, idle]：连续移除两个空闲条目时 active_count 会缩小，
    // 必须以初始快照为访问上限，否则会在检查到中间 live App 前提前返回 false。
    var s = Scheduler.init(.{ .quantum_bytes = 512, .deficit_cap_bytes = 1024, .max_burst_bytes = 512 });
    try std.testing.expect(s.notePending(0, 128));
    try std.testing.expect(s.notePending(1, 256));
    try std.testing.expect(s.notePending(2, 384));
    s.pending[0] = 0;
    s.pending[2] = 0;
    var app: u16 = 0;
    var bytes: u32 = 0;
    try std.testing.expect(s.nextService(&app, &bytes));
    try std.testing.expectEqual(@as(u16, 1), app);
    try std.testing.expectEqual(@as(u32, 256), bytes);
    try std.testing.expectEqual(@as(u64, 2), s.stats.idle_removals);
    try std.testing.expectEqual(@as(usize, 0), s.active_count);

    // 全部条目均空闲时仍能终止并清空 active 表，不会陷入死循环。
    var all_idle = Scheduler.init(.{});
    try std.testing.expect(all_idle.notePending(0, 1));
    try std.testing.expect(all_idle.notePending(1, 1));
    try std.testing.expect(all_idle.notePending(2, 1));
    all_idle.pending[0] = 0;
    all_idle.pending[1] = 0;
    all_idle.pending[2] = 0;
    try std.testing.expect(!all_idle.nextService(&app, &bytes));
    try std.testing.expectEqual(@as(u64, 3), all_idle.stats.idle_removals);
    try std.testing.expectEqual(@as(usize, 0), all_idle.active_count);
}

test "app_drr_scheduler: active-table full rejects note before mutating pending" {
    var s = Scheduler.init(.{});
    s.active_count = MAX_APPS;
    s.in_active[5] = false;
    try std.testing.expect(!s.notePending(5, 256));
    try std.testing.expectEqual(@as(u64, 0), s.pendingOf(5));
    try std.testing.expect(!s.in_active[5]);
    try std.testing.expectEqual(@as(usize, MAX_APPS), s.active_count);
    try std.testing.expectEqual(@as(u64, 1), s.stats.rejected_notes);

    // 已 active 的 App 在表满时仍可继续累加字节，不改变 active_count。
    var full = Scheduler.init(.{});
    for (0..MAX_APPS) |i| {
        try std.testing.expect(full.notePending(@intCast(i), 1));
    }
    try std.testing.expectEqual(@as(usize, MAX_APPS), full.active_count);
    try std.testing.expect(full.notePending(0, 100));
    try std.testing.expectEqual(@as(u64, 101), full.pendingOf(0));
    try std.testing.expectEqual(@as(u64, 0), full.stats.rejected_notes);
}

test "app_drr_scheduler: two-phase grant settlement refunds unused budget and conserves bytes" {
    var s = Scheduler.init(.{ .quantum_bytes = 1000, .deficit_cap_bytes = 4000, .max_burst_bytes = 2000 });
    try std.testing.expect(s.notePending(0, 1000));
    var app: u16 = 0;
    var grant: u32 = 0;
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u16, 0), app);
    try std.testing.expectEqual(@as(u32, 1000), grant);
    // 未结算前不得再次授权。
    try std.testing.expect(!s.nextGrant(&app, &grant));

    try std.testing.expectError(error.ActualExceedsGranted, s.settleService(0, grant, 1001));
    try std.testing.expectError(error.GrantMismatch, s.settleService(0, grant - 1, 500));
    try std.testing.expectError(error.GrantMismatch, s.settleService(1, grant, 500));
    try std.testing.expectError(error.InvalidAppSlot, s.settleService(MAX_APPS, grant, 0));
    try std.testing.expectEqual(@as(u64, 1000), s.pendingOf(0));

    try s.settleService(0, grant, 100);
    try std.testing.expectEqual(@as(u64, 900), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 900), s.deficitOf(0));
    try std.testing.expectEqual(@as(u64, 900), s.stats.refunded_bytes);
    try std.testing.expectEqual(@as(u64, 100), s.stats.served_bytes);
    try std.testing.expectEqual(@as(usize, 1), s.active_count);

    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u32, 900), grant);
    s.pending[0] = 100;
    try std.testing.expectError(error.GrantedExceedsPending, s.settleService(0, grant, 0));
    s.pending[0] = 900;
    try s.settleService(0, grant, grant);
    try std.testing.expectEqual(@as(u64, 0), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 0), s.deficitOf(0));
    try std.testing.expectEqual(@as(usize, 0), s.active_count);
    try std.testing.expectEqual(@as(u64, 1000), s.stats.served_bytes);
    try std.testing.expectEqual(@as(u64, 900), s.stats.refunded_bytes);
    try std.testing.expectError(error.NoGrant, s.settleService(0, grant, 0));
}

test "app_drr_scheduler: zero actual settlement refunds grant and preserves pending" {
    var s = Scheduler.init(.{ .quantum_bytes = 500, .deficit_cap_bytes = 1500, .max_burst_bytes = 700 });
    try std.testing.expect(s.notePending(0, 1200));
    var app: u16 = 0;
    var grant: u32 = 0;
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u32, 500), grant);
    try std.testing.expectEqual(@as(u32, 500), s.deficitOf(0));

    try s.settleService(0, grant, 0);
    try std.testing.expectEqual(@as(u64, 1200), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 500), s.deficitOf(0));
    try std.testing.expectEqual(@as(u64, 500), s.stats.refunded_bytes);
    try std.testing.expectEqual(@as(u64, 0), s.stats.served_bytes);
    try std.testing.expectEqual(@as(usize, 1), s.active_count);

    // 下一轮补充受 cap/burst 约束，且仍可选到同一 App。
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u16, 0), app);
    try std.testing.expectEqual(@as(u32, 1000), s.deficitOf(0));
    try std.testing.expectEqual(@as(u32, 700), grant);
    try s.settleService(0, grant, 700);
    try std.testing.expectEqual(@as(u64, 500), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 300), s.deficitOf(0));
}

test "app_drr_scheduler: weight deficit burst cap invariants hold across grants and settlement" {
    var s = Scheduler.init(.{
        .quantum_bytes = 1000,
        .deficit_cap_bytes = 2500,
        .max_burst_bytes = 1800,
        .max_frame_bytes = 0,
    });
    try std.testing.expect(s.setWeight(0, 2));
    try std.testing.expectEqual(@as(u16, 2), s.weightOf(0));
    try std.testing.expect(s.notePending(0, 10_000));

    var app: u16 = 0;
    var grant: u32 = 0;
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u16, 0), app);
    // deficit 从 0 补 quantum*weight=2000，单次授权受 max_burst=1800 限制。
    try std.testing.expectEqual(@as(u32, 2000), s.deficitOf(0));
    try std.testing.expectEqual(@as(u32, 1800), grant);

    // 部分结算只扣实际字节：pending 反映真实剩余字节，deficit 仍不超 cap。
    try s.settleService(0, grant, 500);
    try std.testing.expectEqual(@as(u64, 9500), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 1500), s.deficitOf(0));
    try std.testing.expect(s.deficitOf(0) <= s.cfg.deficit_cap_bytes);

    // 下一轮补充 2000 后为 3500，必须被 deficit_cap=2500 截断。
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u32, 2500), s.deficitOf(0));
    try std.testing.expectEqual(@as(u32, 1800), grant);
    try s.settleService(0, grant, 1800);
    try std.testing.expectEqual(@as(u64, 7700), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 700), s.deficitOf(0));
    try std.testing.expect(s.deficitOf(0) <= s.cfg.deficit_cap_bytes);
    try std.testing.expect(s.resetApp(0));
}

test "app_drr_scheduler: reset and remove clear in-flight state and reuse starts fresh" {
    var s = Scheduler.init(.{ .quantum_bytes = 256, .deficit_cap_bytes = 1024, .max_burst_bytes = 256 });
    try std.testing.expect(s.setWeight(0, 100));
    try std.testing.expectEqual(@as(u16, 64), s.weightOf(0));
    try std.testing.expect(!s.setWeight(0, 0));
    try std.testing.expect(s.notePending(0, 1024));
    var app: u16 = 0;
    var grant: u32 = 0;
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u32, 256), grant);

    try std.testing.expect(s.resetApp(0));
    try std.testing.expectEqual(@as(u64, 0), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 0), s.deficitOf(0));
    try std.testing.expectEqual(@as(u16, 1), s.weightOf(0));
    try std.testing.expectEqual(@as(usize, 0), s.active_count);
    try std.testing.expectError(error.NoGrant, s.settleService(0, grant, 10));
    try std.testing.expect(!s.resetApp(MAX_APPS));

    try std.testing.expect(s.notePending(1, 512));
    try std.testing.expect(s.notePending(2, 512));
    try std.testing.expect(s.removeApp(1));
    try std.testing.expectEqual(@as(u64, 1), s.stats.removed_apps);
    try std.testing.expect(!s.removeApp(MAX_APPS));
    try std.testing.expectEqual(@as(usize, 1), s.active_count);

    try std.testing.expect(s.notePending(0, 512));
    var served_zero: u64 = 0;
    while (s.nextService(&app, &grant)) {
        if (app == 0) served_zero += grant;
    }
    try std.testing.expectEqual(@as(u64, 512), served_zero);
    try std.testing.expectEqual(@as(usize, 0), s.active_count);
}

test "app_drr_scheduler: single oversize frame allowance avoids small-quantum deadlock" {
    var s = Scheduler.init(.{ .quantum_bytes = 256, .deficit_cap_bytes = 512, .max_burst_bytes = 256 });
    try std.testing.expect(s.notePending(0, 1536));
    var app: u16 = 0;
    var grant: u32 = 0;
    try std.testing.expect(s.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u16, 0), app);
    try std.testing.expectEqual(@as(u32, 256), grant);
    try std.testing.expect(!s.topUpGrantForSingleFrame(0, &grant, 2000));
    try std.testing.expect(!s.topUpGrantForSingleFrame(1, &grant, 512));
    try std.testing.expect(s.topUpGrantForSingleFrame(0, &grant, 1536));
    try std.testing.expectEqual(@as(u32, 1536), grant);
    try std.testing.expectEqual(@as(u64, 1), s.stats.single_frame_grants);
    try std.testing.expect(!s.topUpGrantForSingleFrame(0, &grant, 1536));
    try s.settleService(0, grant, 1536);
    try std.testing.expectEqual(@as(u64, 0), s.pendingOf(0));
    try std.testing.expectEqual(@as(u32, 0), s.deficitOf(0));
    try std.testing.expectEqual(@as(usize, 0), s.active_count);

    // max_frame_bytes=0 可关闭单帧例外。
    var dis = Scheduler.init(.{
        .quantum_bytes = 128,
        .deficit_cap_bytes = 256,
        .max_burst_bytes = 128,
        .max_frame_bytes = 0,
    });
    try std.testing.expect(dis.notePending(0, 512));
    try std.testing.expect(dis.nextGrant(&app, &grant));
    try std.testing.expectEqual(@as(u32, 128), grant);
    try std.testing.expect(!dis.topUpGrantForSingleFrame(0, &grant, 512));
    try dis.settleService(0, grant, grant);
}
