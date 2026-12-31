//! 基于预留准入的单生产者/单消费者 RX 通道。
//!
//! 预留会在来源所有权分离之前占用目标槽位。
//! 因此容量失败发生在分离之前，而提交不会因普通容量原因失败。
//! 现有 MPSC 邮箱仍是兼容路径，直到后续 P3 集成步骤启用此通道。

const std = @import("std");
const build_options = @import("build_options");
const rx_envelope = @import("rx_envelope.zig");

const enable_rx_diag = if (@hasDecl(build_options, "enable_rx_diag")) build_options.enable_rx_diag else false;

pub const LaneError = error{
    InvalidCapacity,
    InvalidReservation,
    ReservationLaneMismatch,
    ReservationStateMismatch,
};

const SlotState = enum(u8) {
    free,
    reserved,
    committed,
    canceled,
};

pub const Reservation = struct {
    lane_id: u64,
    position: usize,
    slot_index: usize,
};

pub const PopResult = union(enum) {
    empty,
    canceled,
    item: rx_envelope.RxEnvelope,
};

pub const AccountingSnapshot = struct {
    reserve_ok: u64 = 0,
    reserve_fail: u64 = 0,
    commit_ok: u64 = 0,
    commit_fail: u64 = 0,
    cancel: u64 = 0,
    source_detach: u64 = 0,
    source_restore: u64 = 0,
    target_consume: u64 = 0,
    drop_udp: u64 = 0,
    recovery_required: u64 = 0,
    reserved: u64 = 0,
    committed: u64 = 0,
    canceled: u64 = 0,
    pending: u64 = 0,
};

const Counters = struct {
    reserve_ok: std.atomic.Value(u64) = .init(0),
    reserve_fail: std.atomic.Value(u64) = .init(0),
    commit_ok: std.atomic.Value(u64) = .init(0),
    commit_fail: std.atomic.Value(u64) = .init(0),
    cancel: std.atomic.Value(u64) = .init(0),
    source_detach: std.atomic.Value(u64) = .init(0),
    source_restore: std.atomic.Value(u64) = .init(0),
    target_consume: std.atomic.Value(u64) = .init(0),
    drop_udp: std.atomic.Value(u64) = .init(0),
    recovery_required: std.atomic.Value(u64) = .init(0),
    reserved: std.atomic.Value(u64) = .init(0),
    committed: std.atomic.Value(u64) = .init(0),
    canceled: std.atomic.Value(u64) = .init(0),
};

pub const RxSpscLane = struct {
    const Self = @This();

    const Slot = struct {
        state: std.atomic.Value(u8) = .init(@intFromEnum(SlotState.free)),
        position: usize = 0,
        value: rx_envelope.RxEnvelope = undefined,
    };

    allocator: std.mem.Allocator,
    lane_id: u64,
    slots: []Slot,
    mask: usize,
    // 生产者(reserve→store enqueue_pos)与消费者(pop→store dequeue_pos)分处
    // 独立 cache line：SPSC RX 热路径每包两侧都写各自计数器，相邻会跨核伪共享。
    enqueue_pos: std.atomic.Value(usize) align(64) = .init(0),
    dequeue_pos: std.atomic.Value(usize) align(64) = .init(0),
    counters: Counters = .{},

    pub fn init(allocator: std.mem.Allocator, lane_id: u64, capacity_hint: usize) !Self {
        if (capacity_hint == 0) return error.InvalidCapacity;
        const slot_count = std.math.ceilPowerOfTwo(usize, capacity_hint) catch return error.InvalidCapacity;
        const slots = try allocator.alloc(Slot, slot_count);
        for (slots) |*slot| slot.* = .{};
        return .{
            .allocator = allocator,
            .lane_id = lane_id,
            .slots = slots,
            .mask = slot_count - 1,
        };
    }

    pub fn deinit(self: *Self) void {
        self.allocator.free(self.slots);
        self.slots = &.{};
    }

    pub fn capacity(self: *const Self) usize {
        return self.slots.len;
    }

    comptime {
        // 保护跨核布局：SPSC 生产者/消费者位置计数器须各占一行。
        if (@offsetOf(Self, "enqueue_pos") / 64 == @offsetOf(Self, "dequeue_pos") / 64) {
            @compileError("RxSpscLane enqueue/dequeue_pos must occupy distinct cache lines");
        }
    }

    pub fn len(self: *const Self) usize {
        const enqueued = self.enqueue_pos.load(.acquire);
        const dequeued = self.dequeue_pos.load(.acquire);
        return @min(enqueued -% dequeued, self.slots.len);
    }

    pub fn isReady(self: *const Self) bool {
        const position = self.dequeue_pos.load(.acquire);
        const slot = &self.slots[position & self.mask];
        if (slot.position != position) return false;
        const state: SlotState = @enumFromInt(slot.state.load(.acquire));
        return state == .committed or state == .canceled;
    }

    /// 检查队列是否达到高水位百分比阈值 (如 80%)
    pub fn isHighWatermark(self: *const Self, threshold_pct: u8) bool {
        const current_len = self.len();
        return (current_len * 100) >= (@as(usize, threshold_pct) * self.slots.len);
    }

    /// 检查队列是否低于低水位百分比阈值 (如 50%)
    pub fn isLowWatermark(self: *const Self, threshold_pct: u8) bool {
        const current_len = self.len();
        return (current_len * 100) <= (@as(usize, threshold_pct) * self.slots.len);
    }

    /// 预留一个目标槽位。这是唯一可能报告普通背压的操作；
    /// 在可以提交之前，来源所有权必须保持不变。
    pub fn reserve(self: *Self) ?Reservation {
        const position = self.enqueue_pos.load(.monotonic);
        const dequeue = self.dequeue_pos.load(.acquire);
        if (position -% dequeue >= self.slots.len) {
            _ = self.counters.reserve_fail.fetchAdd(1, .monotonic);
            return null;
        }
        const slot_index = position & self.mask;
        const slot = &self.slots[slot_index];
        if (slot.state.load(.acquire) != @intFromEnum(SlotState.free)) {
            _ = self.counters.reserve_fail.fetchAdd(1, .monotonic);
            return null;
        }
        slot.position = position;
        slot.state.store(@intFromEnum(SlotState.reserved), .release);
        self.enqueue_pos.store(position +% 1, .release);
        if (comptime enable_rx_diag) {
            _ = self.counters.reserved.fetchAdd(1, .monotonic);
            _ = self.counters.reserve_ok.fetchAdd(1, .monotonic);
        }
        return .{ .lane_id = self.lane_id, .position = position, .slot_index = slot_index };
    }

    pub fn commit(self: *Self, reservation: Reservation, envelope: *const rx_envelope.RxEnvelope) LaneError!void {
        const slot = self.validateReservation(reservation) catch |err| {
            _ = self.counters.commit_fail.fetchAdd(1, .monotonic);
            return err;
        };
        slot.value = envelope.*;
        if (comptime enable_rx_diag) {
            _ = self.counters.reserved.fetchSub(1, .monotonic);
            _ = self.counters.committed.fetchAdd(1, .monotonic);
            _ = self.counters.commit_ok.fetchAdd(1, .monotonic);
        }
        slot.state.store(@intFromEnum(SlotState.committed), .release);
    }

    pub fn cancel(self: *Self, reservation: Reservation) LaneError!void {
        const slot = self.validateReservation(reservation) catch |err| {
            _ = self.counters.commit_fail.fetchAdd(1, .monotonic);
            return err;
        };
        _ = self.counters.reserved.fetchSub(1, .monotonic);
        _ = self.counters.canceled.fetchAdd(1, .monotonic);
        _ = self.counters.cancel.fetchAdd(1, .monotonic);
        slot.state.store(@intFromEnum(SlotState.canceled), .release);
    }

    pub const PopIntoResult = enum { empty, canceled, item };

    /// 与 `pop` 语义一致，但把已提交 envelope 直接写入 `out`，
    /// 避免经 `PopResult` 中间值再拷贝到调用方目标槽（每包省一次 424B 拷贝）。
    pub fn popInto(self: *Self, out: *rx_envelope.RxEnvelope) PopIntoResult {
        const position = self.dequeue_pos.load(.monotonic);
        const slot = &self.slots[position & self.mask];
        if (slot.position != position) return .empty;
        const state: SlotState = @enumFromInt(slot.state.load(.acquire));
        switch (state) {
            .free, .reserved => return .empty,
            .canceled => {
                slot.state.store(@intFromEnum(SlotState.free), .release);
                self.dequeue_pos.store(position +% 1, .release);
                _ = self.counters.canceled.fetchSub(1, .monotonic);
                return .canceled;
            },
            .committed => {
                out.* = slot.value;
                slot.state.store(@intFromEnum(SlotState.free), .release);
                self.dequeue_pos.store(position +% 1, .release);
                if (comptime enable_rx_diag) {
                    _ = self.counters.committed.fetchSub(1, .monotonic);
                    _ = self.counters.target_consume.fetchAdd(1, .monotonic);
                }
                return .item;
            },
        }
    }

    /// 消费最旧的已提交或已取消槽位。被预留的队头会阻塞消费者，
    /// 从而在生产方完成提交期间保持 FIFO。
    pub fn pop(self: *Self) PopResult {
        var envelope: rx_envelope.RxEnvelope = undefined;
        return switch (self.popInto(&envelope)) {
            .empty => .empty,
            .canceled => .canceled,
            .item => .{ .item = envelope },
        };
    }

    /// 在外部生产者屏障完成后关闭生产侧。被预留的槽位没有可回收的
    /// 信封，因此将其转换为已取消槽位是安全的，可让消费者推进到其
    /// 后方的任何已提交信封。
    pub fn cancelPendingReservations(self: *Self) usize {
        var canceled: usize = 0;
        const dequeue = self.dequeue_pos.load(.acquire);
        const enqueue = self.enqueue_pos.load(.acquire);
        var position = dequeue;
        while (position != enqueue) : (position +%= 1) {
            const slot = &self.slots[position & self.mask];
            if (slot.position != position) continue;
            if (slot.state.load(.acquire) != @intFromEnum(SlotState.reserved)) continue;
            _ = self.counters.reserved.fetchSub(1, .monotonic);
            _ = self.counters.canceled.fetchAdd(1, .monotonic);
            _ = self.counters.cancel.fetchAdd(1, .monotonic);
            slot.state.store(@intFromEnum(SlotState.canceled), .release);
            canceled += 1;
        }
        return canceled;
    }

    pub fn recordSourceDetach(self: *Self) void {
        if (comptime enable_rx_diag) {
            _ = self.counters.source_detach.fetchAdd(1, .monotonic);
        }
    }

    pub fn recordSourceRestore(self: *Self) void {
        if (comptime enable_rx_diag) {
            _ = self.counters.source_restore.fetchAdd(1, .monotonic);
        }
    }

    pub fn recordDropUdp(self: *Self) void {
        _ = self.counters.drop_udp.fetchAdd(1, .monotonic);
    }

    pub fn recordRecoveryRequired(self: *Self) void {
        _ = self.counters.recovery_required.fetchAdd(1, .monotonic);
    }

    pub fn accounting(self: *const Self) AccountingSnapshot {
        if (comptime enable_rx_diag) {
            return .{
                .reserve_ok = self.counters.reserve_ok.load(.monotonic),
                .reserve_fail = self.counters.reserve_fail.load(.monotonic),
                .commit_ok = self.counters.commit_ok.load(.monotonic),
                .commit_fail = self.counters.commit_fail.load(.monotonic),
                .cancel = self.counters.cancel.load(.monotonic),
                .source_detach = self.counters.source_detach.load(.monotonic),
                .source_restore = self.counters.source_restore.load(.monotonic),
                .target_consume = self.counters.target_consume.load(.monotonic),
                .drop_udp = self.counters.drop_udp.load(.monotonic),
                .recovery_required = self.counters.recovery_required.load(.monotonic),
                .reserved = self.counters.reserved.load(.monotonic),
                .committed = self.counters.committed.load(.monotonic),
                .canceled = self.counters.canceled.load(.monotonic),
                .pending = self.counters.reserved.load(.monotonic) +%
                    self.counters.committed.load(.monotonic) +%
                    self.counters.canceled.load(.monotonic),
            };
        } else {
            const enq = self.enqueue_pos.load(.acquire);
            const deq = self.dequeue_pos.load(.acquire);
            const cancels = self.counters.cancel.load(.monotonic);
            const pending_cnt = @min(enq -% deq, self.slots.len);
            return .{
                .reserve_ok = enq,
                .reserve_fail = self.counters.reserve_fail.load(.monotonic),
                .commit_ok = enq -% cancels,
                .commit_fail = self.counters.commit_fail.load(.monotonic),
                .cancel = cancels,
                .source_detach = enq,
                .source_restore = self.counters.source_restore.load(.monotonic),
                .target_consume = deq -% self.counters.canceled.load(.monotonic),
                .drop_udp = self.counters.drop_udp.load(.monotonic),
                .recovery_required = self.counters.recovery_required.load(.monotonic),
                .reserved = 0,
                .committed = pending_cnt,
                .canceled = self.counters.canceled.load(.monotonic),
                .pending = pending_cnt,
            };
        }
    }

    fn validateReservation(self: *Self, reservation: Reservation) LaneError!*Slot {
        if (reservation.lane_id != self.lane_id) return error.ReservationLaneMismatch;
        if (reservation.slot_index >= self.slots.len) return error.InvalidReservation;
        const slot = &self.slots[reservation.slot_index];
        if (slot.position != reservation.position or
            slot.state.load(.acquire) != @intFromEnum(SlotState.reserved))
            return error.ReservationStateMismatch;
        return slot;
    }
};

fn testEnvelope(id: u32) rx_envelope.RxEnvelope {
    return .{
        .descriptor = .{
            .queue_id = id,
            .buffer_id = id,
            .offset = 0,
            .length = 64,
            .flow_hash = id,
            .timestamp_ns = id,
        },
        .packet = null,
        .source_queue_id = id,
        .target_runtime_id = 1,
        .target_generation = 1,
    };
}

test "rx_spsc_lane: RX SPSC reserve commit consumes exactly once" {
    var lane = try RxSpscLane.init(std.testing.allocator, 11, 2);
    defer lane.deinit();

    const reservation = lane.reserve() orelse return error.TestUnexpectedResult;
    lane.recordSourceDetach();
    try lane.commit(reservation, &testEnvelope(7));
    switch (lane.pop()) {
        .item => |envelope| try std.testing.expectEqual(@as(u32, 7), envelope.descriptor.queue_id),
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(PopResult.empty, lane.pop());
    const counters = lane.accounting();
    try std.testing.expectEqual(@as(u64, 1), counters.reserve_ok);
    try std.testing.expectEqual(@as(u64, 1), counters.commit_ok);
    try std.testing.expectEqual(@as(u64, 1), counters.source_detach);
    try std.testing.expectEqual(@as(u64, 1), counters.target_consume);
}

test "rx_spsc_lane: RX SPSC reservation failure happens before detach and cancel unblocks FIFO" {
    var lane = try RxSpscLane.init(std.testing.allocator, 12, 1);
    defer lane.deinit();

    const first = lane.reserve() orelse return error.TestUnexpectedResult;
    try std.testing.expect(lane.reserve() == null);
    try lane.cancel(first);
    try std.testing.expectEqual(PopResult.canceled, lane.pop());
    const next = lane.reserve() orelse return error.TestUnexpectedResult;
    try lane.commit(next, &testEnvelope(8));
    try std.testing.expectEqual(@as(usize, 1), lane.len());
    switch (lane.pop()) {
        .item => {},
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 0), lane.len());
    const counters = lane.accounting();
    try std.testing.expectEqual(@as(u64, 2), counters.reserve_ok);
    try std.testing.expectEqual(@as(u64, 1), counters.reserve_fail);
    try std.testing.expectEqual(@as(u64, 1), counters.cancel);
}

test "rx_spsc_lane: RX SPSC rejects stale or cross-lane reservations" {
    var lane = try RxSpscLane.init(std.testing.allocator, 13, 2);
    defer lane.deinit();
    const reservation = lane.reserve() orelse return error.TestUnexpectedResult;
    var wrong_lane = reservation;
    wrong_lane.lane_id += 1;
    try std.testing.expectError(error.ReservationLaneMismatch, lane.commit(wrong_lane, &testEnvelope(9)));
    try lane.cancel(reservation);
    try std.testing.expectError(error.ReservationStateMismatch, lane.cancel(reservation));
    const counters = lane.accounting();
    try std.testing.expectEqual(@as(u64, 2), counters.commit_fail);
}

test "rx_spsc_lane: RX SPSC teardown cancels outstanding reservations without retaining slots" {
    var lane = try RxSpscLane.init(std.testing.allocator, 14, 2);
    defer lane.deinit();
    _ = lane.reserve() orelse return error.TestUnexpectedResult;
    const committed = lane.reserve() orelse return error.TestUnexpectedResult;
    try lane.commit(committed, &testEnvelope(10));
    try std.testing.expectEqual(@as(usize, 1), lane.cancelPendingReservations());
    try std.testing.expectEqual(PopResult.canceled, lane.pop());
    switch (lane.pop()) {
        .item => {},
        else => return error.TestUnexpectedResult,
    }
    const snapshot = lane.accounting();
    try std.testing.expectEqual(@as(u64, 0), snapshot.reserved);
    try std.testing.expectEqual(@as(u64, 0), snapshot.committed);
    try std.testing.expectEqual(@as(u64, 0), snapshot.canceled);
    try std.testing.expectEqual(@as(u64, 0), snapshot.pending);
}
