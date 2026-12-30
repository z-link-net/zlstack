//! QueueOwner 侧 Typed TX 的有界 per-App 字节轮转。
//!
//! 生产者仍使用 MPSC mailbox 完成并发准入。QueueOwner 在自己的执行上下文中
//! 把 mailbox 项暂存到本模块，再按 App 身份和字节 deficit 取出，避免单个 App
//! 持续占满一轮。每个 App 的描述符顺序保持不变。

const std = @import("std");
const object_identity = @import("../runtime/core/object_identity.zig");
const typed_tx_descriptor = @import("typed_tx_descriptor.zig");

pub const MAX_APPS = 64;
pub const DEFAULT_QUANTUM_BYTES: u32 = 4096;
pub const DEFAULT_DEFICIT_CAP_BYTES: u32 = 16384;
pub const DEFAULT_MAX_BURST_BYTES: u32 = 8192;
pub const DEFAULT_MAX_FRAME_BYTES: u32 = typed_tx_descriptor.MAX_PAYLOAD_BYTES;

pub const Config = struct {
    quantum_bytes: u32 = DEFAULT_QUANTUM_BYTES,
    deficit_cap_bytes: u32 = DEFAULT_DEFICIT_CAP_BYTES,
    max_burst_bytes: u32 = DEFAULT_MAX_BURST_BYTES,
    max_frame_bytes: u32 = DEFAULT_MAX_FRAME_BYTES,
    default_weight: u16 = 1,
};

pub const ReserveBudget = struct {
    control_packets: u32 = 0,
    control_bytes: u32 = 0,
    reclaim_packets: u32 = 0,
    reclaim_bytes: u32 = 0,
    lent_packets: u32 = 0,
    lent_bytes: u32 = 0,
};

pub const DataBudget = struct {
    packets: u32,
    bytes: u32,
};

/// 从 QueueOwner 单轮总预算中扣除 control/reclaim/lent 保留额度。
/// 饱和减法保证异常配置只会收紧数据面额度，不会下溢放大预算。
pub fn dataBudget(total_packets: u32, total_bytes: u32, reserve: ReserveBudget) DataBudget {
    return .{
        .packets = total_packets -| (reserve.control_packets +|
            reserve.reclaim_packets +|
            reserve.lent_packets),
        .bytes = total_bytes -| (reserve.control_bytes +|
            reserve.reclaim_bytes +|
            reserve.lent_bytes),
    };
}

const Entry = struct {
    used: bool = false,
    handle: object_identity.AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    deficit: u32 = 0,
    weight: u16 = 1,
};

pub const Scheduler = struct {
    allocator: std.mem.Allocator,
    pending: []typed_tx_descriptor.TypedTxDescriptor,
    count: usize = 0,
    cursor: usize = 0,
    entries: [MAX_APPS]Entry = [_]Entry{.{}} ** MAX_APPS,
    cfg: Config = .{},
    served_bytes: std.atomic.Value(u64) = .init(0),
    served_descriptors: std.atomic.Value(u64) = .init(0),
    budget_yields: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator, capacity_value: usize) !Scheduler {
        return initWithConfig(allocator, capacity_value, .{});
    }

    pub fn initWithConfig(allocator: std.mem.Allocator, capacity_value: usize, cfg: Config) !Scheduler {
        if (capacity_value == 0) return error.InvalidCapacity;
        var normalized = cfg;
        normalized.quantum_bytes = @max(normalized.quantum_bytes, 1);
        normalized.deficit_cap_bytes = @max(normalized.deficit_cap_bytes, normalized.quantum_bytes);
        normalized.max_burst_bytes = @max(normalized.max_burst_bytes, 1);
        normalized.max_frame_bytes = @min(normalized.max_frame_bytes, @as(u32, typed_tx_descriptor.MAX_PAYLOAD_BYTES));
        normalized.default_weight = @max(normalized.default_weight, 1);
        return .{
            .allocator = allocator,
            .pending = try allocator.alloc(typed_tx_descriptor.TypedTxDescriptor, capacity_value),
            .cfg = normalized,
        };
    }

    pub fn deinit(self: *Scheduler) void {
        self.allocator.free(self.pending);
        self.* = undefined;
    }

    pub fn capacity(self: *const Scheduler) usize {
        return self.pending.len;
    }

    pub fn len(self: *const Scheduler) usize {
        return self.count;
    }

    fn hasPending(self: *const Scheduler, handle: object_identity.AppRuntimeHandle) bool {
        for (self.pending[0..self.count]) |item| {
            if (item.app.same(handle)) return true;
        }
        return false;
    }

    fn entryFor(self: *Scheduler, handle: object_identity.AppRuntimeHandle) ?*Entry {
        for (&self.entries) |*entry| {
            if (entry.used and entry.handle.same(handle)) return entry;
        }
        for (&self.entries) |*entry| {
            if (entry.used and entry.handle.slot == handle.slot and !self.hasPending(entry.handle)) {
                entry.* = .{ .used = true, .handle = handle };
                entry.weight = self.cfg.default_weight;
                return entry;
            }
        }
        for (&self.entries) |*entry| {
            if (!entry.used) {
                entry.* = .{ .used = true, .handle = handle, .weight = self.cfg.default_weight };
                return entry;
            }
        }
        return null;
    }

    pub fn push(self: *Scheduler, item: typed_tx_descriptor.TypedTxDescriptor) bool {
        if (self.count == self.pending.len) return false;
        if (self.entryFor(item.app) == null) return false;
        self.pending[self.count] = item;
        self.count += 1;
        return true;
    }

    /// 设置已见到的 App 的相对字节权重。权重不会绕过 per-App 有界容量，
    /// 只改变下一轮 deficit 的补充量。
    pub fn setWeight(self: *Scheduler, handle: object_identity.AppRuntimeHandle, weight: u16) bool {
        if (weight == 0) return false;
        const entry = self.entryFor(handle) orelse return false;
        entry.weight = @min(weight, 64);
        return true;
    }

    pub fn weightOf(self: *const Scheduler, handle: object_identity.AppRuntimeHandle) u16 {
        for (self.entries) |entry| {
            if (entry.used and entry.handle.same(handle)) return entry.weight;
        }
        return 0;
    }

    fn removeAt(self: *Scheduler, index: usize) typed_tx_descriptor.TypedTxDescriptor {
        const item = self.pending[index];
        if (index + 1 < self.count) {
            std.mem.copyForwards(
                typed_tx_descriptor.TypedTxDescriptor,
                self.pending[index .. self.count - 1],
                self.pending[index + 1 .. self.count],
            );
        }
        self.count -= 1;
        return item;
    }

    fn firstIndexFor(self: *const Scheduler, handle: object_identity.AppRuntimeHandle) ?usize {
        for (self.pending[0..self.count], 0..) |item, index| {
            if (item.app.same(handle)) return index;
        }
        return null;
    }

    /// 取出一个描述符。候选 App 依次补充字节 deficit，单次最多消费 max_burst。
    /// 单帧超过当前 deficit 时允许一次提升，避免小量子配置卡住大帧。
    pub fn pop(self: *Scheduler) ?typed_tx_descriptor.TypedTxDescriptor {
        return self.popLimited(std.math.maxInt(u32));
    }

    /// 在本轮剩余字节预算内取出描述符。若队首帧超过剩余预算，保留该
    /// App 的 FIFO 项并尝试其他 App，所有候选都不适配时返回 null。
    pub fn popLimited(self: *Scheduler, max_bytes: u32) ?typed_tx_descriptor.TypedTxDescriptor {
        if (self.count == 0) return null;
        var visited: usize = 0;
        while (visited < MAX_APPS) : (visited += 1) {
            const entry_index = self.cursor;
            self.cursor = (self.cursor + 1) % MAX_APPS;
            var entry = &self.entries[entry_index];
            if (!entry.used) continue;
            const pending_index = self.firstIndexFor(entry.handle) orelse continue;
            const frame_len: u32 = self.pending[pending_index].len;
            if (frame_len > max_bytes) continue;
            const replenished = @as(u64, entry.deficit) +
                @as(u64, self.cfg.quantum_bytes) * @as(u64, entry.weight);
            entry.deficit = @intCast(@min(replenished, @as(u64, self.cfg.deficit_cap_bytes)));
            if (frame_len > entry.deficit) {
                if (frame_len > self.cfg.max_burst_bytes and frame_len > self.cfg.max_frame_bytes) continue;
                entry.deficit = frame_len;
            }
            const item = self.removeAt(pending_index);
            entry.deficit -|= frame_len;
            _ = self.served_bytes.fetchAdd(frame_len, .monotonic);
            _ = self.served_descriptors.fetchAdd(1, .monotonic);
            return item;
        }
        _ = self.budget_yields.fetchAdd(1, .monotonic);
        return null;
    }
};

test "typed_tx_fair_scheduler: preserves per-App FIFO and alternates byte lanes" {
    var scheduler = try Scheduler.init(std.testing.allocator, 8);
    defer scheduler.deinit();
    const app_a = try object_identity.AppRuntimeHandle.init(1, 1);
    const app_b = try object_identity.AppRuntimeHandle.init(2, 1);
    try std.testing.expect(scheduler.push(.{ .app = app_a, .len = 300, .seq = 1 }));
    try std.testing.expect(scheduler.push(.{ .app = app_a, .len = 300, .seq = 2 }));
    try std.testing.expect(scheduler.push(.{ .app = app_b, .len = 300, .seq = 3 }));
    const first = scheduler.pop().?;
    const second = scheduler.pop().?;
    const third = scheduler.pop().?;
    try std.testing.expect(first.app.same(app_a));
    try std.testing.expect(second.app.same(app_b));
    try std.testing.expect(third.app.same(app_a));
    try std.testing.expectEqual(@as(u32, 1), first.seq);
    try std.testing.expectEqual(@as(u32, 2), third.seq);
}

test "typed_tx_fair_scheduler: replaces an idle generation for the same slot" {
    var scheduler = try Scheduler.init(std.testing.allocator, 4);
    defer scheduler.deinit();
    const old = try object_identity.AppRuntimeHandle.init(7, 1);
    const newer = try object_identity.AppRuntimeHandle.init(7, 2);
    try std.testing.expect(scheduler.push(.{ .app = old, .len = 32 }));
    _ = scheduler.pop();
    try std.testing.expect(scheduler.push(.{ .app = newer, .len = 32 }));
    try std.testing.expect(scheduler.pop().?.app.same(newer));
}

test "typed_tx_fair_scheduler: weighted and byte-limited lanes remain bounded" {
    var scheduler = try Scheduler.initWithConfig(std.testing.allocator, 8, .{
        .quantum_bytes = 10,
        .deficit_cap_bytes = 100,
        .max_burst_bytes = 100,
    });
    defer scheduler.deinit();
    const app_a = try object_identity.AppRuntimeHandle.init(11, 1);
    const app_b = try object_identity.AppRuntimeHandle.init(12, 1);
    try std.testing.expect(scheduler.push(.{ .app = app_a, .len = 20, .seq = 1 }));
    try std.testing.expect(scheduler.push(.{ .app = app_b, .len = 20, .seq = 2 }));
    try std.testing.expect(scheduler.setWeight(app_b, 2));
    try std.testing.expectEqual(@as(u16, 2), scheduler.weightOf(app_b));
    try std.testing.expect(scheduler.popLimited(20).?.app.same(app_a));
    try std.testing.expect(scheduler.popLimited(10) == null);
    try std.testing.expectEqual(@as(usize, 1), scheduler.len());
    try std.testing.expect(scheduler.popLimited(20).?.app.same(app_b));
}

test "typed_tx_fair_scheduler: more than 64 active apps is rejected without losing existing work" {
    var scheduler = try Scheduler.init(std.testing.allocator, 65);
    defer scheduler.deinit();
    var handles: [MAX_APPS + 1]object_identity.AppRuntimeHandle = undefined;
    for (0..handles.len) |index| {
        handles[index] = try object_identity.AppRuntimeHandle.init(@intCast(index + 1), 1);
        try std.testing.expect(scheduler.push(.{ .app = handles[index], .len = 1 } ) == (index < MAX_APPS));
    }
    try std.testing.expectEqual(@as(usize, MAX_APPS), scheduler.len());
}

test "typed_tx_fair_scheduler: reserve budget never underflows into data budget" {
    const budget = dataBudget(10, 100, .{
        .control_packets = 4,
        .reclaim_packets = 4,
        .lent_packets = 4,
        .control_bytes = 40,
        .reclaim_bytes = 40,
        .lent_bytes = 40,
    });
    try std.testing.expectEqual(@as(u32, 0), budget.packets);
    try std.testing.expectEqual(@as(u32, 0), budget.bytes);
}
