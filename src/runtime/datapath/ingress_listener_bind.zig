//! Listener 绑定/解绑与 UDP 端口预留。
//!
//! 从 ingress_router.zig 拆出（listener 生命周期）。以 `anytype` 接收路由器，
//! 表操作复用 ingress_listener_table，runtime 校验复用 ingress_runtime_table。

const std = @import("std");
const config_access = @import("../../config_access.zig");
const ingress_cid = @import("ingress_cid.zig");
const UdpPortReservation = ingress_cid.UdpPortReservation;
const flow_table = @import("ingress_flow_table.zig");
const MAX_REUSEPORT_TARGETS = flow_table.MAX_REUSEPORT_TARGETS;
const route_types = @import("ingress_route_types.zig");
const ListenerKey = route_types.ListenerKey;
const AppRuntimeHandle = route_types.AppRuntimeHandle;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;
const listener_table = @import("ingress_listener_table.zig");
const ingress_runtime_table = @import("ingress_runtime_table.zig");

pub fn bindListener(self: anytype, listener: ListenerKey, target: AppRuntimeHandle) !void {
    if (!listener_table.listenerValidProtocol(listener.protocol)) return error.InvalidProtocol;
    self.control_lock.lock();
    defer self.control_lock.unlock();
    _ = try ingress_runtime_table.runtimeRecordLocked(self, target);
    if (listener.protocol == 17 and (if (self.udp_reservations.get(listener.port)) |reservation| reservation.active else false)) return error.AddressInUse;
    const entry = listener_table.findOrAllocListenerSlotLocked(self.listener_entries, listener) orelse return error.TooManyListeners;
    if (entry.state.load(.monotonic) == SLOT_USED) {
        if (entry.exclusive) return error.AddressInUse;
        for (entry.targets[0..entry.targets_count]) |t| {
            if (t.same(target)) return;
        }
        if (!(self.cfg orelse config_access.get()).so_reuseport) {
            return error.AddressInUse;
        }
        if (entry.targets_count >= MAX_REUSEPORT_TARGETS) {
            return error.TooManyListeners;
        }
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.targets[entry.targets_count] = target;
        entry.targets_count += 1;
        _ = entry.seq.fetchAdd(1, .acq_rel);
        return;
    }
    _ = entry.seq.fetchAdd(1, .acq_rel);
    entry.key = listener;
    entry.targets[0] = target;
    entry.targets_count = 1;
    entry.exclusive = false;
    _ = entry.seq.fetchAdd(1, .acq_rel);
    entry.state.store(SLOT_USED, .release);
}

/// 安装一个不可共享端口的 UDP listener，无论
/// so_reuseport 如何。检查与发布和 bindListener 共用 control_lock。
pub fn bindExclusiveUdpListener(self: anytype, port: u16, target: AppRuntimeHandle) !void {
    const listener = ListenerKey.udp(port);
    self.control_lock.lock();
    defer self.control_lock.unlock();
    _ = try ingress_runtime_table.runtimeRecordLocked(self, target);
    if ((if (self.udp_reservations.get(port)) |reservation| reservation.active else false)) return error.AddressInUse;
    const entry = listener_table.findOrAllocListenerSlotLocked(self.listener_entries, listener) orelse return error.TooManyListeners;
    if (entry.state.load(.monotonic) == SLOT_USED) return error.AddressInUse;
    _ = entry.seq.fetchAdd(1, .acq_rel);
    entry.key = listener;
    entry.targets[0] = target;
    entry.targets_count = 1;
    entry.exclusive = true;
    _ = entry.seq.fetchAdd(1, .acq_rel);
    entry.state.store(SLOT_USED, .release);
}

/// 原子撤销独占 listener，同时保留其端口。
/// 调用方必须在 finalize 前自行停止并排空所有旧流量。
pub fn reserveClosingUdpPort(self: anytype, port: u16, owner: AppRuntimeHandle) !UdpPortReservation {
    self.control_lock.lock();
    defer self.control_lock.unlock();
    if (self.udp_reservations.get(port)) |existing| {
        if (existing.active) {
            if (!existing.owner.same(owner)) return error.AddressInUse;
            return .{ .port = port, .owner = owner, .generation = existing.generation };
        }
    }
    const entry = listener_table.findListenerEntryLocked(self.listener_entries, ListenerKey.udp(port)) orelse return error.ListenerNotFound;
    if (!entry.exclusive or entry.targets_count != 1 or !entry.targets[0].same(owner)) return error.StaleGeneration;
    if (self.udp_reservation_generation == std.math.maxInt(u64)) return error.GenerationExhausted;
    const next_generation = self.udp_reservation_generation + 1;
    try self.udp_reservations.put(port, .{ .active = true, .owner = owner, .generation = next_generation });
    self.udp_reservation_generation = next_generation;
    const reservation: UdpPortReservation = .{ .port = port, .owner = owner, .generation = next_generation };
    _ = entry.seq.fetchAdd(1, .acq_rel);
    entry.state.store(SLOT_TOMBSTONE, .release);
    entry.key = .{ .port = 0, .protocol = 0 };
    entry.targets_count = 0;
    entry.exclusive = false;
    _ = entry.seq.fetchAdd(1, .acq_rel);
    return reservation;
}

/// 只有精确匹配的预留才能释放端口。重试会一直成功，直到
/// 该端口的另一个预留替换其已完成记录。这并不
/// 验证静止；调用方必须先自行确认再调用本方法。
pub fn finalizeClosingUdpPort(self: anytype, reservation: UdpPortReservation) !void {
    self.control_lock.lock();
    defer self.control_lock.unlock();
    const entry = self.udp_reservations.getPtr(reservation.port) orelse return error.StaleGeneration;
    if (reservation.generation == 0 or entry.generation != reservation.generation or !entry.owner.same(reservation.owner)) return error.StaleGeneration;
    entry.active = false;
}

pub fn unbindListener(self: anytype, listener: ListenerKey, target: AppRuntimeHandle) !void {
    if (!listener_table.listenerValidProtocol(listener.protocol)) return error.InvalidProtocol;
    self.control_lock.lock();
    defer self.control_lock.unlock();
    const entry = listener_table.findListenerEntryLocked(self.listener_entries, listener) orelse return;
    if (entry.state.load(.monotonic) != SLOT_USED) return;
    var found = false;
    var write_idx: usize = 0;
    var i: usize = 0;
    while (i < entry.targets_count) : (i += 1) {
        if (entry.targets[i].same(target)) {
            found = true;
        } else {
            entry.targets[write_idx] = entry.targets[i];
            write_idx += 1;
        }
    }
    if (!found) return error.StaleGeneration;
    _ = entry.seq.fetchAdd(1, .acq_rel);
    entry.targets_count = @intCast(write_idx);
    if (entry.targets_count == 0) {
        entry.state.store(SLOT_TOMBSTONE, .release);
        entry.key = .{ .port = 0, .protocol = 0 };
        entry.exclusive = false;
    }
    _ = entry.seq.fetchAdd(1, .acq_rel);
}

pub fn lookupListener(self: anytype, listener: ListenerKey) ?AppRuntimeHandle {
    if (!listener_table.listenerValidProtocol(listener.protocol)) return null;
    const mutable_self = @constCast(self);
    mutable_self.control_lock.lock();
    defer mutable_self.control_lock.unlock();
    const entry = listener_table.findListenerEntryLocked(mutable_self.listener_entries, listener) orelse return null;
    return if (entry.state.load(.acquire) == SLOT_USED and entry.targets_count > 0) entry.targets[0] else null;
}

pub fn lookupListenerCount(self: anytype, listener: ListenerKey) usize {
    if (!listener_table.listenerValidProtocol(listener.protocol)) return 0;
    const mutable_self = @constCast(self);
    mutable_self.control_lock.lock();
    defer mutable_self.control_lock.unlock();
    const entry = listener_table.findListenerEntryLocked(mutable_self.listener_entries, listener) orelse return 0;
    return if (entry.state.load(.acquire) == SLOT_USED) entry.targets_count else 0;
}

/// 返回活动 listener 条目是否为独占预留。
pub fn isListenerExclusive(self: anytype, listener: ListenerKey) bool {
    if (!listener_table.listenerValidProtocol(listener.protocol)) return false;
    const mutable_self = @constCast(self);
    mutable_self.control_lock.lock();
    defer mutable_self.control_lock.unlock();
    const entry = listener_table.findListenerEntryLocked(mutable_self.listener_entries, listener) orelse return false;
    return entry.state.load(.acquire) == SLOT_USED and entry.exclusive;
}
