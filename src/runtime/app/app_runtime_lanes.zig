//! 连接单个 App Runtime 与全局后端适配器的 typed lane。
//!
//! AppRuntime 仅借用这些 lane。物理队列准入、TX mailbox 消费与回收的
//! 所有者仍是 AppIoLane/RuntimeContext。
//! 迁移期间旧的 AppContext PacketBuf/SHM 队列仍然可用。
const std = @import("std");
const app_handle = @import("app_handle.zig");
const queue_runtime_mod = @import("app_io_lane.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");
const rx_spsc = @import("../../io/rx_spsc_lane.zig");
const LaneMutex = @import("../../ipc/uds/app.zig").Mutex;
const swallowed = @import("../../common/swallowed.zig");

/// §12.73: 绑定索引/游标推进不用 `% binding_count`（runtime 除数触发硬件
/// div，app worker RX 排空热循环内每次扫描与弹出各执行一次）。入口已归一化
/// 且 offset < binding_count，单次比较减法即可等价取模。
inline fn bindingIndex(cursor: usize, offset: usize, binding_count: usize) usize {
    const sum = cursor + offset;
    return if (sum >= binding_count) sum - binding_count else sum;
}

inline fn nextBindingCursor(index: usize, binding_count: usize) usize {
    const next = index + 1;
    return if (next >= binding_count) next - binding_count else next;
}

pub const LaneError = error{
    OwnerUnavailable,
    OwnerContextMismatch,
    DuplicateLane,
    LaneNotBound,
    QueueMismatch,
    RuntimeMismatch,
    LaneFull,
    MailboxFull,
    InvalidEnvelope,
    LaneBusy,
};

pub const AppRuntimeBackendBindings = struct {
    const Self = @This();

    pub const Binding = struct {
        source: *queue_runtime_mod.AppIoLane,
        owner_context: *runtime_context_mod.RuntimeContext,
        identity: @import("../core/object_identity.zig").ObjectIdentity,
        /// 单个生产者可能供给多个 AppShard 消费者。每个目标 shard 保持
        /// 独立的 SPSC lane；共享同一 lane 会破坏契约中的
        /// 单消费者一侧。
        rx_lanes: []?*rx_spsc.RxSpscLane = &.{},
        rx_pops: std.atomic.Value(u64) = .init(0),
        rx_max_depth: std.atomic.Value(u64) = .init(0),
        rx_ready_wait_rounds: std.atomic.Value(u64) = .init(0),
        rx_max_ready_wait_rounds: std.atomic.Value(u64) = .init(0),
        rx_ready_wait_violations: std.atomic.Value(u64) = .init(0),
        active: bool = true,
    };

    pub const RxReservation = struct {
        binding: *Binding,
        shard_index: usize,
        reservation: rx_spsc.Reservation,
    };

    pub const SpscPop = struct {
        source: *queue_runtime_mod.AppIoLane,
        // 值存储：pop 后 SPSC 槽即被释放/可复用，绝不能持指针。
        envelope: rx_envelope.RxEnvelope,
    };

    pub const SpscAccounting = rx_spsc.AccountingSnapshot;

    pub const SpscLaneDiagnostic = struct {
        queue_id: u32 = 0,
        shard_index: usize = 0,
        depth: usize = 0,
        capacity: usize = 0,
        pops: u64 = 0,
        max_depth: usize = 0,
    };

    pub const SpscScheduleSnapshot = struct {
        lane_count: usize = 0,
        ready_lane_count: usize = 0,
        total_depth: usize = 0,
        max_depth: usize = 0,
        total_pops: u64 = 0,
        schedule_rounds: u64 = 0,
        scheduled_picks: u64 = 0,
        rotated_picks: u64 = 0,
        max_ready_wait_rounds: u64 = 0,
        ready_wait_violations: u64 = 0,
    };

    pub const MAX_BINDINGS: usize = 16;

    allocator: std.mem.Allocator,
    target: app_handle.AppRuntimeHandle,
    stable_bindings: std.ArrayList(*Binding),
    bindings: [MAX_BINDINGS]?*Binding = [_]?*Binding{null} ** MAX_BINDINGS,
    binding_count: std.atomic.Value(usize) = .init(0),
    rx_spsc_capacity: usize = 2048,
    rx_spsc_shard_count: usize = 1,
    /// 每个 shard 的 reserved/committed/canceled SPSC 槽位计数，
    /// 仅用作空轮检查的调度提示。聚合深度在诊断读取时按 shard 求和，
    /// 避免每个 RX reserve/pop 都额外争用一个全局 cache line。
    /// `init` 的无 shard slice 兼容构造仍使用 legacy 聚合槽位。
    rx_spsc_ready_depth: std.atomic.Value(usize) = .init(0),
    rx_spsc_ready_depth_by_shard: []std.atomic.Value(usize) = &.{},
    rx_schedule_rounds: std.atomic.Value(u64) = .init(0),
    rx_scheduled_picks: std.atomic.Value(u64) = .init(0),
    rx_rotated_picks: std.atomic.Value(u64) = .init(0),
    lock: LaneMutex = .{},

    pub fn init(allocator: std.mem.Allocator, target: app_handle.AppRuntimeHandle) Self {
        return .{
            .allocator = allocator,
            .target = target,
            .stable_bindings = std.ArrayList(*Binding).empty,
        };
    }

    pub fn initWithRxSpscForShards(
        allocator: std.mem.Allocator,
        target: app_handle.AppRuntimeHandle,
        capacity: usize,
        shard_count: usize,
    ) Self {
        var result = init(allocator, target);
        result.rx_spsc_capacity = capacity;
        result.rx_spsc_shard_count = @max(shard_count, 1);
        result.rx_spsc_ready_depth_by_shard = allocator.alloc(std.atomic.Value(usize), result.rx_spsc_shard_count) catch &.{};
        for (result.rx_spsc_ready_depth_by_shard) |*depth| depth.* = .init(0);
        return result;
    }

    pub fn deinit(self: *Self) void {
        self.lock.lock();
        for (self.stable_bindings.items) |binding| {
            for (binding.rx_lanes) |maybe_lane| {
                if (maybe_lane) |lane| {
                    const snapshot = lane.accounting();
                    if (snapshot.pending != 0) {
                        std.log.err("destroying RX SPSC lane with pending slots queue={} pending={}", .{ binding.identity.slot, snapshot.pending });
                    }
                    lane.deinit();
                    self.allocator.destroy(lane);
                }
            }
            if (binding.rx_lanes.len != 0) self.allocator.free(binding.rx_lanes);
            self.allocator.destroy(binding);
        }
        self.stable_bindings.deinit(self.allocator);
        self.stable_bindings = .empty;
        self.binding_count.store(0, .release);
        @memset(&self.bindings, null);
        self.rx_spsc_ready_depth.store(0, .release);
        if (self.rx_spsc_ready_depth_by_shard.len != 0) self.allocator.free(self.rx_spsc_ready_depth_by_shard);
        self.rx_spsc_ready_depth_by_shard = &.{};
        self.lock.unlock();
    }

    /// 注册后端适配器的 descriptor 与 TX lane，但不转移
    /// 队列/环所有权。一个源只能绑定到一个 App 一次。
    pub fn bind(
        self: *Self,
        source: *queue_runtime_mod.AppIoLane,
        owner_context: *runtime_context_mod.RuntimeContext,
    ) LaneError!void {
        self.lock.lock();
        defer self.lock.unlock();
        if (!source.isLive()) return error.OwnerUnavailable;
        if (owner_context.descriptorLane() != &source.ingress)
            return error.OwnerContextMismatch;
        if (!owner_context.txLaneMatches(source.backendQueueId(), source.ownerId())) return error.OwnerContextMismatch;
        const identity = source.queueIdentity();
        for (self.stable_bindings.items) |binding| {
            if (!binding.active) continue;
            if (binding.source == source) return error.DuplicateLane;
            if (binding.identity.same(identity) and binding.source.runtimeIdentity().same(source.runtimeIdentity()))
                return error.DuplicateLane;
        }
        const stable = self.allocator.create(Binding) catch return error.OwnerUnavailable;
        errdefer self.allocator.destroy(stable);
        stable.* = .{
            .source = source,
            .owner_context = owner_context,
            .identity = identity,
        };
        stable.rx_lanes = self.allocator.alloc(?*rx_spsc.RxSpscLane, self.rx_spsc_shard_count) catch return error.OwnerUnavailable;
        @memset(stable.rx_lanes, null);
        errdefer self.allocator.free(stable.rx_lanes);
        for (stable.rx_lanes, 0..) |*slot, shard_index| {
            const lane = self.allocator.create(rx_spsc.RxSpscLane) catch return error.OwnerUnavailable;
            errdefer self.allocator.destroy(lane);
            lane.* = rx_spsc.RxSpscLane.init(
                self.allocator,
                self.laneId(identity) ^ (@as(u64, @intCast(shard_index)) << 48),
                self.rx_spsc_capacity,
            ) catch return error.OwnerUnavailable;
            slot.* = lane;
        }
        const idx = self.stable_bindings.items.len;
        self.stable_bindings.append(self.allocator, stable) catch return error.OwnerUnavailable;
        if (idx < MAX_BINDINGS) {
            self.bindings[idx] = stable;
            self.binding_count.store(idx + 1, .release);
        }
    }

    pub fn unbind(self: *Self, source: *queue_runtime_mod.AppIoLane) LaneError!void {
        self.lock.lock();
        defer self.lock.unlock();
        for (self.stable_bindings.items) |binding| {
            if (binding.source == source and binding.active) {
                for (binding.rx_lanes) |maybe_lane| {
                    if (maybe_lane) |lane| if (lane.accounting().pending != 0) return error.LaneBusy;
                }
                binding.active = false;
                return;
            }
        }
        return error.LaneNotBound;
    }

    pub fn count(self: *const Self) usize {
        const mutable = @constCast(self);
        mutable.lock.lock();
        defer mutable.lock.unlock();
        var result: usize = 0;
        for (self.stable_bindings.items) |binding| result += @intFromBool(binding.active);
        return result;
    }

    /// 为诊断复制值类型的物理 owner 身份。后端适配器
    /// 指针绝不会越过此 API。
    pub fn copyBackendDiagnostics(self: *const Self, queue_ids: []u32, owner_ids: []u64) usize {
        const mutable = @constCast(self);
        mutable.lock.lock();
        defer mutable.lock.unlock();
        var copied: usize = 0;
        for (self.stable_bindings.items) |binding| {
            if (!binding.active or copied == @min(queue_ids.len, owner_ids.len)) break;
            queue_ids[copied] = binding.identity.slot;
            owner_ids[copied] = binding.source.ownerId();
            copied += 1;
        }
        return copied;
    }

    pub fn isBound(self: *const Self, source: *const queue_runtime_mod.AppIoLane) bool {
        const mutable = @constCast(self);
        mutable.lock.lock();
        defer mutable.lock.unlock();
        for (self.stable_bindings.items) |binding| {
            if (binding.active and binding.source == source) return binding.identity.same(source.queueIdentity());
        }
        return false;
    }

    pub fn sourceForBackendQueue(self: *Self, queue_id: u32) LaneError!*queue_runtime_mod.AppIoLane {
        self.lock.lock();
        defer self.lock.unlock();
        for (self.stable_bindings.items) |binding| {
            if (!binding.active) continue;
            if (binding.identity.slot != queue_id) continue;
            if (!binding.identity.same(binding.source.queueIdentity())) return error.RuntimeMismatch;
            if (!binding.source.isLive()) return error.OwnerUnavailable;
            return binding.source;
        }
        return error.LaneNotBound;
    }

    /// 仅在 typed envelope 已进入 lane 后使用的恢复查找。即使源的
    /// 代际/状态已变化，它也有意返回借用的源，
    /// 使调用方可以尝试显式 abort 而不是泄漏待处理的源 handoff。
    pub fn sourceForBackendQueueAny(self: *const Self, queue_id: u32) ?*queue_runtime_mod.AppIoLane {
        const mutable = @constCast(self);
        mutable.lock.lock();
        defer mutable.lock.unlock();
        for (self.stable_bindings.items) |binding| {
            if (binding.active and binding.identity.slot == queue_id) return binding.source;
        }
        return null;
    }

    fn bindingFor(self: *Self, source: *queue_runtime_mod.AppIoLane) LaneError!*Binding {
        const num_bindings = self.binding_count.load(.acquire);
        for (0..num_bindings) |i| {
            const binding = self.bindings[i] orelse continue;
            if (binding.source != source) continue;
            if (!binding.active) return error.LaneNotBound;
            if (!binding.identity.same(source.queueIdentity())) return error.RuntimeMismatch;
            if (!source.isLive()) return error.OwnerUnavailable;
            return binding;
        }
        return error.LaneNotBound;
    }

    fn laneId(self: *const Self, identity: @import("../core/object_identity.zig").ObjectIdentity) u64 {
        return identity.slot ^ (@as(u64, identity.generation) << 32) ^ self.target.slot;
    }

    /// 所有活跃 SPSC RX lane 的 reserved/committed 深度总和。
    /// 消费者（App worker）将其作为真实排空积压。
    pub fn rxSpscReadyDepth(self: *const Self) usize {
        if (self.rx_spsc_ready_depth_by_shard.len == 0) return self.rx_spsc_ready_depth.load(.acquire);
        var total: usize = 0;
        for (self.rx_spsc_ready_depth_by_shard) |*depth| {
            total +|= depth.load(.acquire);
        }
        return total;
    }

    pub inline fn rxSpscReadyDepthForShard(self: *const Self, shard_index: usize) usize {
        if (shard_index < self.rx_spsc_ready_depth_by_shard.len)
            return self.rx_spsc_ready_depth_by_shard[shard_index].load(.acquire);
        return self.rx_spsc_ready_depth.load(.acquire);
    }

    /// 直接读取目标 shard 所属 lanes 的队头状态。
    /// ready-depth 是 reserve 之后发布的保守提示。它可能因取消或失败路径
    /// 暂时偏大，因此只能用于确认空轮，不能直接表示某个 lane 已就绪。
    /// 深度为零时没有未完成 reservation，跳过每个 binding 的队头读取。
    pub inline fn hasReadyRxForShard(self: *const Self, shard_index: usize) bool {
        if (shard_index >= self.rx_spsc_shard_count) return false;
        if (self.rxSpscReadyDepthForShard(shard_index) == 0) return false;
        const binding_count = self.binding_count.load(.acquire);
        for (self.bindings[0..binding_count]) |maybe_binding| {
            const binding = maybe_binding orelse continue;
            if (!binding.active or shard_index >= binding.rx_lanes.len) continue;
            const lane = binding.rx_lanes[shard_index] orelse continue;
            if (lane.isReady()) return true;
        }
        return false;
    }

    /// 返回目标 shard lanes 的直接槽位深度，仅用于批量循环的继续条件。
    /// 它不参与是否开始消费的正确性判断。
    pub inline fn rxSpscBacklogForShard(self: *const Self, shard_index: usize) usize {
        if (shard_index >= self.rx_spsc_shard_count) return 0;
        const binding_count = self.binding_count.load(.acquire);
        var total: usize = 0;
        for (self.bindings[0..binding_count]) |maybe_binding| {
            const binding = maybe_binding orelse continue;
            if (!binding.active or shard_index >= binding.rx_lanes.len) continue;
            const lane = binding.rx_lanes[shard_index] orelse continue;
            total +|= lane.len();
        }
        return total;
    }

    fn addReadyDepth(self: *Self, shard_index: usize, delta: isize) void {
        if (shard_index < self.rx_spsc_ready_depth_by_shard.len) {
            if (delta > 0) {
                // reserve 在 lane 的 enqueue_pos 发布之后到达这里。release
                // 发布一个保守 hint，负向更新只承担提示维护，不需要反向同步。
                _ = self.rx_spsc_ready_depth_by_shard[shard_index].fetchAdd(@intCast(delta), .release);
            } else if (delta < 0) {
                _ = self.rx_spsc_ready_depth_by_shard[shard_index].fetchSub(@intCast(-delta), .monotonic);
            }
        } else if (delta > 0) {
            _ = self.rx_spsc_ready_depth.fetchAdd(@intCast(delta), .release);
        } else if (delta < 0) {
            _ = self.rx_spsc_ready_depth.fetchSub(@intCast(-delta), .monotonic);
        }
    }

    pub fn rxSpscAccounting(self: *const Self) SpscAccounting {
        const mutable = @constCast(self);
        mutable.lock.lock();
        defer mutable.lock.unlock();
        var total = SpscAccounting{};
        for (self.stable_bindings.items) |binding| {
            if (!binding.active) continue;
            for (binding.rx_lanes) |maybe_lane| {
                const lane = maybe_lane orelse continue;
                const snapshot = lane.accounting();
                total.reserve_ok +%= snapshot.reserve_ok;
                total.reserve_fail +%= snapshot.reserve_fail;
                total.commit_ok +%= snapshot.commit_ok;
                total.commit_fail +%= snapshot.commit_fail;
                total.cancel +%= snapshot.cancel;
                total.source_detach +%= snapshot.source_detach;
                total.source_restore +%= snapshot.source_restore;
                total.target_consume +%= snapshot.target_consume;
                total.drop_udp +%= snapshot.drop_udp;
                total.recovery_required +%= snapshot.recovery_required;
                total.reserved +%= snapshot.reserved;
                total.committed +%= snapshot.committed;
                total.canceled +%= snapshot.canceled;
                total.pending +%= snapshot.pending;
            }
        }
        return total;
    }

    /// 把 per-source SPSC ready/backlog 矩阵复制到值类型存储。
    /// 仅为诊断状态；任何 lane 或 owner 指针都不会外泄。
    pub fn copyRxSpscDiagnostics(
        self: *const Self,
        out: []SpscLaneDiagnostic,
    ) SpscScheduleSnapshot {
        const mutable = @constCast(self);
        mutable.lock.lock();
        defer mutable.lock.unlock();
        var result = SpscScheduleSnapshot{};
        for (self.stable_bindings.items) |binding| {
            if (!binding.active) continue;
            for (binding.rx_lanes, 0..) |maybe_lane, shard_index| {
                const lane = maybe_lane orelse continue;
                const depth = lane.len();
                result.lane_count += 1;
                result.total_depth += depth;
                result.max_depth = @max(result.max_depth, depth);
                if (depth != 0) result.ready_lane_count += 1;
                const pops = lane.accounting().target_consume;
                result.total_pops += pops;
                if (result.lane_count <= out.len) {
                    const index = result.lane_count - 1;
                    out[index] = .{
                        .queue_id = binding.identity.slot,
                        .shard_index = shard_index,
                        .depth = depth,
                        .capacity = lane.capacity(),
                        .pops = pops,
                        .max_depth = binding.rx_max_depth.load(.monotonic),
                    };
                }
            }
            result.max_ready_wait_rounds = @max(
                result.max_ready_wait_rounds,
                binding.rx_max_ready_wait_rounds.load(.monotonic),
            );
            result.ready_wait_violations += binding.rx_ready_wait_violations.load(.monotonic);
        }
        result.schedule_rounds = self.rx_schedule_rounds.load(.monotonic);
        result.scheduled_picks = self.rx_scheduled_picks.load(.monotonic);
        result.rotated_picks = self.rx_rotated_picks.load(.monotonic);
        return result;
    }

    pub fn reserveRx(self: *Self, source: *queue_runtime_mod.AppIoLane) LaneError!?RxReservation {
        return self.reserveRxForShard(0, source);
    }

    pub fn reserveRxForShard(self: *Self, shard_index: usize, source: *queue_runtime_mod.AppIoLane) LaneError!?RxReservation {
        if (shard_index >= self.rx_spsc_shard_count) return error.OwnerUnavailable;
        const binding = try self.bindingFor(source);
        const lane = binding.rx_lanes[shard_index] orelse return error.OwnerUnavailable;
        const reservation = lane.reserve() orelse return null;
        self.addReadyDepth(shard_index, 1);
        var max_depth = binding.rx_max_depth.load(.monotonic);
        const observed_depth = lane.len();
        while (@as(u64, @intCast(observed_depth)) > max_depth) {
            const observed = binding.rx_max_depth.cmpxchgWeak(max_depth, @intCast(observed_depth), .monotonic, .monotonic);
            if (observed == null) break;
            max_depth = observed.?;
        }
        return .{ .binding = binding, .shard_index = shard_index, .reservation = reservation };
    }

    pub fn commitRx(self: *Self, ticket: RxReservation, envelope: *const rx_envelope.RxEnvelope) LaneError!void {
        _ = self;
        if (ticket.shard_index >= ticket.binding.rx_lanes.len) return error.OwnerUnavailable;
        const lane = ticket.binding.rx_lanes[ticket.shard_index] orelse return error.OwnerUnavailable;
        lane.commit(ticket.reservation, envelope) catch return error.InvalidEnvelope;
    }

    pub fn cancelRx(self: *Self, ticket: RxReservation) LaneError!void {
        _ = self;
        if (ticket.shard_index >= ticket.binding.rx_lanes.len) return error.OwnerUnavailable;
        const lane = ticket.binding.rx_lanes[ticket.shard_index] orelse return error.OwnerUnavailable;
        lane.cancel(ticket.reservation) catch return error.InvalidEnvelope;
    }

    pub fn cancelPendingRxSpscReservations(self: *Self) usize {
        self.lock.lock();
        defer self.lock.unlock();
        var canceled: usize = 0;
        for (self.stable_bindings.items) |binding| {
            if (!binding.active) continue;
            for (binding.rx_lanes, 0..) |maybe_lane, shard_index| {
                if (maybe_lane) |lane| {
                    const canceled_count = lane.cancelPendingReservations();
                    canceled += canceled_count;
                    if (canceled_count != 0) self.addReadyDepth(shard_index, 0);
                }
            }
        }
        return canceled;
    }

    pub fn recordRxSpscSourceDetach(self: *Self, source: *queue_runtime_mod.AppIoLane) void {
        self.recordRxSpscSourceDetachForShard(0, source);
    }

    pub fn recordRxSpscSourceDetachForShard(self: *Self, shard_index: usize, source: *queue_runtime_mod.AppIoLane) void {
        const binding = self.bindingFor(source) catch return;
        if (shard_index < binding.rx_lanes.len) if (binding.rx_lanes[shard_index]) |lane| lane.recordSourceDetach();
    }

    pub fn recordRxSpscSourceRestore(self: *Self, source: *queue_runtime_mod.AppIoLane) void {
        self.recordRxSpscSourceRestoreForShard(0, source);
    }

    pub fn recordRxSpscSourceRestoreForShard(self: *Self, shard_index: usize, source: *queue_runtime_mod.AppIoLane) void {
        const binding = self.bindingFor(source) catch return;
        if (shard_index < binding.rx_lanes.len) if (binding.rx_lanes[shard_index]) |lane| lane.recordSourceRestore();
    }

    pub fn recordRxSpscRecoveryRequired(self: *Self, source: *queue_runtime_mod.AppIoLane) void {
        self.recordRxSpscRecoveryRequiredForShard(0, source);
    }

    pub fn recordRxSpscRecoveryRequiredForShard(self: *Self, shard_index: usize, source: *queue_runtime_mod.AppIoLane) void {
        const binding = self.bindingFor(source) catch return;
        if (shard_index < binding.rx_lanes.len) if (binding.rx_lanes[shard_index]) |lane| lane.recordRecoveryRequired();
    }

    pub fn popRxSpsc(self: *Self, cursor: *usize) ?SpscPop {
        return self.popRxSpscForShard(0, cursor);
    }

    pub fn popRxSpscForShard(self: *Self, shard_index: usize, cursor: *usize) ?SpscPop {
        if (shard_index >= self.rx_spsc_shard_count) return null;
        const binding_count = self.binding_count.load(.acquire);
        if (binding_count == 0) return null;
        if (cursor.* >= binding_count) cursor.* = 0;
        _ = self.rx_schedule_rounds.fetchAdd(1, .monotonic);
        for (0..binding_count) |i| {
            const binding = self.bindings[i] orelse continue;
            if (!binding.active) continue;
            const lane = if (shard_index < binding.rx_lanes.len) binding.rx_lanes[shard_index] else null;
            const selected_lane = lane orelse continue;
            if (!selected_lane.isReady()) {
                binding.rx_ready_wait_rounds.store(0, .monotonic);
                continue;
            }
            const wait_rounds = binding.rx_ready_wait_rounds.fetchAdd(1, .monotonic) + 1;
            var max_wait = binding.rx_max_ready_wait_rounds.load(.monotonic);
            while (wait_rounds > max_wait) {
                const observed = binding.rx_max_ready_wait_rounds.cmpxchgWeak(
                    max_wait,
                    wait_rounds,
                    .monotonic,
                    .monotonic,
                );
                if (observed == null) break;
                max_wait = observed.?;
            }
            // 持续的 ready lane 必须在活跃 lane 集合的
            // 一次扫描内得到服务。保持该上限保守，
            // 因为绑定数组可能包含非活跃或非 SPSC 的条目。
            if (wait_rounds > binding_count) {
                _ = binding.rx_ready_wait_violations.fetchAdd(1, .monotonic);
            }
        }
        for (0..binding_count) |offset| {
            const index = bindingIndex(cursor.*, offset, binding_count);
            const binding = self.bindings[index] orelse continue;
            if (!binding.active) continue;
            const lane = if (shard_index < binding.rx_lanes.len) binding.rx_lanes[shard_index] else null;
            const selected_lane = lane orelse continue;
            switch (selected_lane.pop()) {
                .empty => {},
                .canceled => {
                    binding.rx_ready_wait_rounds.store(0, .monotonic);
                    cursor.* = nextBindingCursor(index, binding_count);
                    self.addReadyDepth(shard_index, -1);
                    continue;
                },
                .item => |envelope| {
                    binding.rx_ready_wait_rounds.store(0, .monotonic);
                    cursor.* = nextBindingCursor(index, binding_count);
                    self.addReadyDepth(shard_index, -1);
                    _ = binding.rx_pops.fetchAdd(1, .monotonic);
                    _ = self.rx_scheduled_picks.fetchAdd(1, .monotonic);
                    if (offset != 0) _ = self.rx_rotated_picks.fetchAdd(1, .monotonic);
                    return .{ .source = binding.source, .envelope = envelope };
                },
            }
        }
        return null;
    }

    /// 在单次加锁内弹出至多 `out.len` 条 reserved SPSC 准入，
    /// 并在整个批次上推进 round-robin 游标。
    /// 公平扫描每批只跑一次，而不是每包一次。
    /// 这是热路径排空原语：有 N 个活跃源时，它把
    /// 一次全局 lanes 锁加一次绑定扫描摊薄到许多包上，
    /// 而不是逐包各付一次。
    pub fn popReservedRxBatch(self: *Self, cursor: *usize, out: []SpscPop) usize {
        return self.popReservedRxBatchForShard(0, cursor, out);
    }

    pub fn popReservedRxBatchForShard(self: *Self, shard_index: usize, cursor: *usize, out: []SpscPop) usize {
        if (out.len == 0) return 0;
        if (shard_index >= self.rx_spsc_shard_count) return 0;
        const binding_count = self.binding_count.load(.acquire);
        if (binding_count == 0) return 0;
        if (cursor.* >= binding_count) cursor.* = 0;
        _ = self.rx_schedule_rounds.fetchAdd(1, .monotonic);
        for (0..binding_count) |i| {
            const binding = self.bindings[i] orelse continue;
            if (!binding.active) continue;
            const lane = if (shard_index < binding.rx_lanes.len) binding.rx_lanes[shard_index] else null;
            const selected_lane = lane orelse continue;
            if (!selected_lane.isReady()) {
                binding.rx_ready_wait_rounds.store(0, .monotonic);
                continue;
            }
            const wait_rounds = binding.rx_ready_wait_rounds.fetchAdd(1, .monotonic) + 1;
            var max_wait = binding.rx_max_ready_wait_rounds.load(.monotonic);
            while (wait_rounds > max_wait) {
                const observed = binding.rx_max_ready_wait_rounds.cmpxchgWeak(
                    max_wait,
                    wait_rounds,
                    .monotonic,
                    .monotonic,
                );
                if (observed == null) break;
                max_wait = observed.?;
            }
            if (wait_rounds > binding_count) {
                _ = binding.rx_ready_wait_violations.fetchAdd(1, .monotonic);
            }
        }
        var popped: usize = 0;
        while (popped < out.len) {
            var found = false;
            for (0..binding_count) |offset| {
                const index = bindingIndex(cursor.*, offset, binding_count);
                const binding = self.bindings[index] orelse continue;
                if (!binding.active) continue;
                const lane = if (shard_index < binding.rx_lanes.len) binding.rx_lanes[shard_index] else null;
                const selected_lane = lane orelse continue;
                // 直接写入目标槽，省去 PopResult 中间值到 SpscPop 的 424B 拷贝。
                switch (selected_lane.popInto(&out[popped].envelope)) {
                    .empty => {},
                    .canceled => {
                        binding.rx_ready_wait_rounds.store(0, .monotonic);
                        cursor.* = nextBindingCursor(index, binding_count);
                        self.addReadyDepth(shard_index, -1);
                        continue;
                    },
                    .item => {
                        binding.rx_ready_wait_rounds.store(0, .monotonic);
                        cursor.* = nextBindingCursor(index, binding_count);
                        self.addReadyDepth(shard_index, -1);
                        _ = binding.rx_pops.fetchAdd(1, .monotonic);
                        _ = self.rx_scheduled_picks.fetchAdd(1, .monotonic);
                        if (offset != 0) _ = self.rx_rotated_picks.fetchAdd(1, .monotonic);
                        out[popped].source = binding.source;
                        popped += 1;
                        found = true;
                        break;
                    },
                }
            }
            if (!found) break;
        }
        return popped;
    }

    /// 绑定有意独立于 AppProtocolRuntime 的私有
    /// context。owner 以目标 context 调用此辅助函数，
    /// 使 typed handoff 无法静默回退到原始 PacketBuf 队列。
    pub fn submitRxTo(
        self: *Self,
        source: *queue_runtime_mod.AppIoLane,
        envelope: @import("../../io/rx_envelope.zig").RxEnvelope,
    ) !void {
        return self.submitRxToShard(0, source, envelope);
    }

    pub fn submitRxToShard(
        self: *Self,
        shard_index: usize,
        source: *queue_runtime_mod.AppIoLane,
        envelope: *const @import("../../io/rx_envelope.zig").RxEnvelope,
    ) !void {
        // P3：per-source 有界 SPSC，采用两阶段 reserve/commit。生产者在目标
        // lane 上（分离源 lease 之前）预留槽位。若 lane 已满，生产者不做分离，
        // 直接形成源端背压，避免先分离后失败再回滚。
        const ticket = try self.reserveRxForShard(shard_index, source) orelse return error.LaneFull;
        errdefer self.cancelRx(ticket) catch {
            swallowed.note(.runtime_best_effort);
        };
        try self.commitRx(ticket, envelope);
    }

    /// 入队前先校验。OwnerMailbox.push 非阻塞；
    /// mailbox 满时 envelope 及其 lease 留给调用方做回滚。
    pub fn submitTx(
        self: *Self,
        target_queue_id: u32,
        producer_owner_id: u64,
        envelope: *const tx_envelope.TxEnvelope,
    ) !void {
        self.lock.lock();
        defer self.lock.unlock();
        var selected: ?*Binding = null;
        const presented_capability = envelope.bindingCapability();
        for (self.stable_bindings.items) |candidate| {
            if (!candidate.active) continue;
            if (candidate.identity.slot != target_queue_id) continue;
            if (!candidate.identity.same(candidate.source.queueIdentity())) return error.RuntimeMismatch;
            if (!candidate.source.isLive()) continue;
            if (presented_capability) |capability| {
                const expected = candidate.source.bindingCapability() orelse continue;
                if (!expected.runtime.same(capability.runtime) or
                    !expected.queue.same(capability.queue) or
                    expected.binding_epoch != capability.binding_epoch or
                    expected.token != capability.token)
                    continue;
            } else if (selected != null) {
                // 一个队列可承载多个 AppRuntime 绑定；
                // 缺少完整能力的 envelope 无法安全选择其一。
                return error.InvalidEnvelope;
            }
            selected = candidate;
            if (presented_capability != null) break;
        }
        const target_binding = selected orelse return error.LaneNotBound;
        const snapshot = target_binding.source.bindingSnapshot() orelse return error.OwnerUnavailable;
        envelope.validateBinding(snapshot) catch return error.InvalidEnvelope;
        if (envelope.descriptor.queue_id != target_queue_id) return error.QueueMismatch;
        envelope.validateTypedBoundary(target_queue_id, std.math.maxInt(u32)) catch return error.InvalidEnvelope;
        if (!target_binding.owner_context.submitTx(producer_owner_id, envelope)) return error.MailboxFull;
    }
};
