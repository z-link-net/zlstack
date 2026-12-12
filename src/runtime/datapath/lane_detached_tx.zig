//! AppIoLane detached TX 租约管理与信封生命周期。
//!
//! 从 app_io_lane.zig 提取的 Detached TX 职责：
//!   - TX 租约剥离 (detachTxLease, detachTxLeaseWithPacket, detachTxLeaseInternal)
//!   - TX 信封物化 (txEnvelopeFromLease, txEnvelopeFromLeaseForPhysicalQueue, detachTxEnvelope)
//!   - TX 租约恢复与采纳 (restoreDetachedTxLease, adoptTxLease, adoptTxLeasePacket, adoptTxEnvelope)
//!   - TX 完成与终结 (markTxCompletion, beginTxSubmit, requeueUnsentTx, completeTxPacket, completeTx, abortTx)
//!   - Detached 记录生命周期与回滚 (completeDetachedTerminal, abortDetachedTerminal, rollbackDetachedTerminal, abortDetachedTx, abortDetachedRecord)
//!
//! 函数均接收 *AppIoLane 参数，使 app_io_lane.zig 能够保持精简并委托调用。

const std = @import("std");
const zlink = @import("zlink");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const lease_mod = @import("../../io/buffer_lease.zig");
const typed_lease = @import("../../io/lease_state.zig");
const typed_identity = @import("../core/object_identity.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const detached_reclaim = @import("detached_reclaim_directory.zig");
const lane_mod = @import("../app/app_io_lane.zig");
const swallowed = @import("../../common/swallowed.zig");
const AppIoLane = lane_mod.AppIoLane;

pub fn detachTxLease(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !lease_mod.BufferLease {
    return detachTxLeaseInternal(self, owner_id, item, null, null);
}

pub fn detachTxLeaseWithPacket(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
) !lease_mod.BufferLease {
    return detachTxLeaseInternal(self, owner_id, item, packet, null);
}

pub fn detachTxLeaseWithPacketForPhysicalQueue(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    physical_queue: typed_identity.ObjectIdentity,
) !lease_mod.BufferLease {
    return detachTxLeaseInternal(self, owner_id, item, packet, physical_queue);
}

pub fn detachTxLeaseInternal(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: ?*zlink.buffer.PacketBuf,
    physical_queue_override: ?typed_identity.ObjectIdentity,
) !lease_mod.BufferLease {
    try self.assertOwner(owner_id);
    const slot = self.leaseSlotById(item.buffer_id) orelse return error.UnknownBuffer;
    if ((item.generation != 0 and slot.lease.generation != item.generation) or
        (item.lease_id != 0 and slot.lease.lease_id != item.lease_id))
        return error.StaleLease;

    const registry = self.detached_tx_registry;
    if (registry == null) {
        try slot.lease.transfer(.protocol, .tx, slot.lease.lease_id);
        slot.lease.owner_queue = self.backend_queue_id;
        if (packet) |physical_packet| slot.lease.physical_owner_core = physical_packet.owner_core;
        self.markLeaseFreeSlot(slot);
        return slot.lease;
    }
    const ledger = registry.?;
    const directory = self.detached_reclaim_directory;
    if (directory != null and packet == null) return error.ReclaimSidecarRequired;
    const local_id = try self.reserveDetachedTx();
    var bridge_published = false;
    errdefer if (!bridge_published) self.releaseDetachedTx(local_id);

    try slot.lease.transfer(.protocol, .tx, slot.lease.lease_id);
    slot.lease.owner_queue = self.backend_queue_id;
    if (packet) |physical_packet| slot.lease.physical_owner_core = physical_packet.owner_core;
    var reclaim_reservation: ?detached_reclaim.Reservation = null;
    if (directory) |sidecars| {
        reclaim_reservation = sidecars.reserve(packet.?) catch |err| {
            slot.lease.transfer(.tx, .protocol, slot.lease.lease_id) catch {
                swallowed.note(.runtime_best_effort);
            };
            return err;
        };
    }
    errdefer if (reclaim_reservation) |reservation| {
        reservation.directory.rollbackReservation(reservation) catch {
            swallowed.note(.runtime_best_effort);
        };
    };
    const reclaim_token = if (reclaim_reservation) |reservation| reservation.token else item.buffer_id;
    const metadata = self.detachedWitnessMetadata(item, &slot.lease, reclaim_token, physical_queue_override) catch |err| {
        slot.lease.transfer(.tx, .protocol, slot.lease.lease_id) catch {
            swallowed.note(.runtime_best_effort);
        };
        return err;
    };
    const handle = ledger.reserveWithCompletionToken(metadata, &slot.completion_token) catch |err| {
        slot.lease.transfer(.tx, .protocol, slot.lease.lease_id) catch {
            swallowed.note(.runtime_best_effort);
        };
        return err;
    };
    self.rememberDetachedHandle(local_id, item.buffer_id, slot.lease.lease_id, handle) catch |err| {
        std.log.err("detach TX local handle bookkeeping failed before publication err={}", .{err});
        return err;
    };
    bridge_published = true;
    if (reclaim_reservation) |reservation| {
        directory.?.bind(reservation, handle, metadata) catch |err| {
            reservation.directory.rollbackReservation(reservation) catch {
                swallowed.note(.runtime_best_effort);
            };
            ledger.abortReserved(handle) catch {
                swallowed.note(.runtime_best_effort);
            };
            slot.lease.transfer(.tx, .protocol, slot.lease.lease_id) catch {
                swallowed.note(.runtime_best_effort);
            };
            return err;
        };
        reclaim_reservation = null;
    }
    var witness = ledger.witness(handle) catch |err| {
        std.log.err("detach TX witness lookup failed; leaving handle reserved for fail-closed recovery err={}", .{err});
        return err;
    };
    witness.detach() catch |err| {
        std.log.err("detach TX witness transition failed; leaving handle reserved for fail-closed recovery err={}", .{err});
        return err;
    };
    ledger.publishDetach(handle) catch |err| {
        std.log.err("detach TX publication failed; leaving handle recoverable err={}", .{err});
        return err;
    };
    const lease_pin = ledger.pin(handle, .lease) catch |err| {
        std.log.err("detach TX lease pin failed; leaving handle recoverable err={}", .{err});
        return err;
    };
    _ = lease_pin;

    var result = slot.lease;
    clearRegistryProjection(&result);
    self.markLeaseFreeSlot(slot);
    return result;
}

// registry 已接管完成来源；保留 incarnation 用于 registry 元数据校验，
// 不改变租约身份和物理/逻辑 owner，不能替换为会清零 incarnation 的 relinquish。
fn clearRegistryProjection(lease: *lease_mod.BufferLease) void {
    lease.completion_token = null;
    lease.completion_claim = null;
    lease.completion_authority = null;
    lease.completion_relinquished = true;
}

pub fn txEnvelopeFromLease(
    self: *const AppIoLane,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    lease: lease_mod.BufferLease,
) !tx_envelope.TxEnvelope {
    return txEnvelopeFromLeaseForPhysicalQueue(self, item, packet, lease, self.queueIdentity());
}

pub fn txEnvelopeFromLeaseForPhysicalQueue(
    self: *const AppIoLane,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    lease: lease_mod.BufferLease,
    physical_queue: typed_identity.ObjectIdentity,
) !tx_envelope.TxEnvelope {
    const detached_handle = if (self.detached_tx_registry != null)
        self.detachedHandleForBuffer(item.buffer_id)
    else
        null;
    if (lease.completion_relinquished and detached_handle == null)
        return error.InvalidLease;
    const typed = if (detached_handle) |handle| blk: {
        const snapshot = handle.snapshot() catch return error.InvalidLease;
        const buffer = typed_identity.ObjectIdentity.init(.buffer, lease.buffer_id, lease.generation) catch return error.InvalidLease;
        if (physical_queue.domain != .physical_queue or physical_queue.generation == 0)
            return error.InvalidLease;
        const logical = typed_identity.ObjectIdentity.init(.physical_queue, lease.owner_queue, physical_queue.generation) catch return error.InvalidLease;
        break :blk typed_lease.BufferLease{
            .identity = buffer,
            .physical_queue = physical_queue,
            .logical_owner = logical,
            .lease_id = lease.lease_id,
            .state = .tx,
            .offset = item.offset,
            .length = item.length,
            .completion_incarnation = snapshot.metadata.completion_incarnation,
            .completion_relinquished = true,
        };
    } else try self.typedProjection(&lease, .tx, packet.data_off, packet.data_len, physical_queue);
    var envelope = tx_envelope.TxEnvelope{
        .descriptor = item,
        .packet = packet,
        .source_queue_id = self.backend_queue_id,
        .lease = lease,
        .buffer_identity = typed.identity,
        .physical_queue_identity = typed.physical_queue,
        .typed_lease = typed,
    };
    if (self.binding_snapshot) |snapshot| {
        if (snapshot.capability.queue.same(typed.physical_queue)) {
            envelope.attachBinding(snapshot) catch return error.InvalidLease;
        }
    } else if (physical_queue.same(self.queueIdentity())) {
        return error.InvalidLease;
    }
    if (detached_handle) |handle| {
        envelope.attachDetached(handle) catch return error.InvalidLease;
        clearRegistryProjection(&envelope.lease);
        _ = @constCast(self).takeDetachedHandle(item.buffer_id, lease.lease_id);
    }
    envelope.lease.completion_token = if (envelope.lease.completion_relinquished)
        null
    else
        lease.completion_token;
    return envelope;
}

pub fn detachTxEnvelope(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
) !tx_envelope.TxEnvelope {
    return detachTxEnvelopeForPhysicalQueue(self, owner_id, item, packet, self.queueIdentity());
}

pub fn detachTxEnvelopeForPhysicalQueue(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    physical_queue: typed_identity.ObjectIdentity,
) !tx_envelope.TxEnvelope {
    try self.assertOwner(owner_id);
    const lease = try detachTxLeaseInternal(self, owner_id, item, packet, physical_queue);
    const detached_handle = if (self.detached_tx_registry != null)
        self.detachedHandleForBuffer(item.buffer_id)
    else
        null;
    packet.lease_queue = @intCast(self.backend_queue_id);
    packet.lease_generation = lease.generation;
    packet.lease_id = lease.lease_id;
    var envelope = txEnvelopeFromLeaseForPhysicalQueue(self, item, packet, lease, physical_queue) catch |err| {
        var cleanup_handle = detached_handle;
        if (cleanup_handle == null) {
            if (self.detached_tx_registry) |registry| {
                cleanup_handle = registry.findByPacketWitness(
                    item.buffer_id,
                    lease.generation,
                    lease.lease_id,
                ) catch null;
            }
        }
        if (cleanup_handle) |handle| {
            if (abortDetachedRecord(self, owner_id, handle)) |_| {
                _ = self.takeDetachedHandleForBuffer(item.buffer_id);
            } else |abort_err| {
                std.log.err("detachTxEnvelope: detached record abort failed queue={} buffer={} err={}", .{ self.backend_queue_id, item.buffer_id, abort_err });
                return error.DetachedAbortFailed;
            }
        } else if (self.detached_tx_registry != null) {
            std.log.err("detachTxEnvelope: registry handle missing queue={} buffer={}", .{ self.backend_queue_id, item.buffer_id });
            return error.DetachedHandleMissing;
        } else {
            restoreDetachedTxLease(self, owner_id, item, packet, lease) catch |rollback_err| {
                std.log.err("detachTxEnvelope: source rollback failed queue={} buffer={} err={}", .{ self.backend_queue_id, item.buffer_id, rollback_err });
                return error.DetachRollbackFailed;
            };
        }
        return err;
    };
    envelope.descriptor.generation = lease.generation;
    envelope.descriptor.lease_id = lease.lease_id;
    return envelope;
}

pub fn restoreDetachedTxLease(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    lease: lease_mod.BufferLease,
) !void {
    try self.assertOwner(owner_id);
    if (item.queue_id != self.backend_queue_id or item.buffer_id != lease.buffer_id or
        @as(u32, @truncate(@intFromPtr(packet))) != item.buffer_id or
        packet.data_off != item.offset or packet.data_len != item.length or
        lease.owner != .tx or lease.owner_queue != self.backend_queue_id or
        lease.generation != item.generation or lease.lease_id != item.lease_id)
        return error.InvalidDescriptor;
    const slot = self.leaseSlot(item.buffer_id) orelse return error.LeaseTableFull;
    if (slot.used) return error.InvalidTransition;
    var restored = lease;
    try restored.adopt(.tx, restored.lease_id, self.backend_queue_id);
    packet.lease_queue = @intCast(self.backend_queue_id);
    packet.lease_generation = restored.generation;
    packet.lease_id = restored.lease_id;
    slot.lease = restored;
    slot.binding_capability = self.bindingCapability();
    self.markLeaseBusy(slot);
}

pub fn adoptTxLease(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor, lease: lease_mod.BufferLease) !void {
    try self.assertOwner(owner_id);
    if (lease.completion_relinquished or lease.completion_authority != null)
        return error.InvalidTransition;
    if (item.queue_id != self.backend_queue_id or lease.buffer_id != item.buffer_id) return error.InvalidDescriptor;
    if (item.generation != 0 and lease.generation != item.generation) return error.StaleLease;
    var adopted_lease = lease;
    try adopted_lease.adopt(.tx, item.lease_id, self.backend_queue_id);
    const slot = self.leaseSlot(item.buffer_id) orelse return error.LeaseTableFull;
    if (slot.used) return error.InvalidTransition;
    slot.lease = adopted_lease;
    slot.binding_capability = self.bindingCapability();
    self.markLeaseBusy(slot);
}

pub fn adoptTxLeasePacket(
    self: *AppIoLane,
    owner_id: u64,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    lease: lease_mod.BufferLease,
) !void {
    try self.assertOwner(owner_id);
    if (lease.completion_relinquished or lease.completion_authority != null)
        return error.InvalidTransition;
    if (item.queue_id != self.backend_queue_id or lease.buffer_id != item.buffer_id or
        @as(u32, @truncate(@intFromPtr(packet))) != item.buffer_id or
        packet.data_off != item.offset or packet.data_len != item.length)
        return error.InvalidDescriptor;
    if (item.generation != 0 and lease.generation != item.generation) return error.StaleLease;
    var adopted_lease = lease;
    try adopted_lease.adopt(.tx, item.lease_id, self.backend_queue_id);
    const slot = self.leaseSlot(item.buffer_id) orelse return error.LeaseTableFull;
    if (slot.used) return error.InvalidTransition;
    packet.lease_queue = @intCast(self.backend_queue_id);
    packet.lease_generation = adopted_lease.generation;
    packet.lease_id = adopted_lease.lease_id;
    slot.lease = adopted_lease;
    slot.binding_capability = self.bindingCapability();
    self.markLeaseBusy(slot);
}

pub fn adoptTxEnvelope(
    self: *AppIoLane,
    owner_id: u64,
    envelope: *tx_envelope.TxEnvelope,
) !void {
    try self.assertOwner(owner_id);
    if (envelope.descriptor.queue_id != self.backend_queue_id) return error.InvalidDescriptor;
    if (envelope.bindingCapability() != null) {
        const snapshot = self.bindingSnapshot() orelse return error.InvalidLease;
        envelope.validateBinding(snapshot) catch return error.InvalidLease;
    }
    try envelope.validateTypedBoundary(self.backend_queue_id, std.math.maxInt(u32));
    const slot = self.leaseSlot(envelope.descriptor.buffer_id) orelse return error.LeaseTableFull;
    if (slot.used) return error.InvalidTransition;

    const detached_handle = envelope.detachedHandle();
    if (detached_handle) |handle| {
        const registry = self.detached_tx_registry orelse return error.InvalidTransition;
        const before = handle.snapshot() catch return error.InvalidLease;
        if (before.phase != .PENDING) return error.InvalidTransition;
        const local_id = try self.reserveDetachedTx();
        const original_envelope = envelope.*;
        const packet = envelope.packet orelse return error.InvalidDescriptor;
        const original_packet_lease_queue = packet.lease_queue;
        const original_packet_lease_generation = packet.lease_generation;
        const original_packet_lease_id = packet.lease_id;
        errdefer {
            self.releaseDetachedTx(local_id);
            slot.* = .{};
            envelope.* = original_envelope;
            packet.lease_queue = original_packet_lease_queue;
            packet.lease_generation = original_packet_lease_generation;
            packet.lease_id = original_packet_lease_id;
        }

        const target_capability = self.bindingCapability() orelse return error.InvalidLease;
        const detached_target = detached_tx_ledger.BindingCapability{
            .runtime = .{
                .slot = target_capability.runtime.slot,
                .generation = target_capability.runtime.generation,
            },
            .queue = .{
                .domain = .physical_queue,
                .slot = target_capability.queue.slot,
                .generation = target_capability.queue.generation,
            },
            .binding_epoch = target_capability.binding_epoch,
            .token = target_capability.token,
        };
        registry.claimAdopt(handle, detached_target) catch return error.InvalidTransition;
        errdefer _ = registry.returnToPending(handle) catch {
            swallowed.note(.runtime_best_effort);
        };

        try envelope.markAdopted(self.queueIdentity());
        slot.lease = envelope.lease;
        slot.binding_capability = self.bindingCapability();
        self.markLeaseBusy(slot);
        try self.rememberDetachedHandle(local_id, envelope.descriptor.buffer_id, envelope.descriptor.lease_id, handle);
        try registry.publishAdoption(handle);
        return;
    }

    try envelope.markAdopted(self.queueIdentity());
    slot.lease = envelope.lease;
    slot.binding_capability = self.bindingCapability();
    self.markLeaseBusy(slot);
}

pub fn markTxCompletion(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !u64 {
    try self.assertOwner(owner_id);
    const slot = self.leaseSlotById(item.buffer_id) orelse return error.UnknownBuffer;
    if (slot.lease.owner != .tx or slot.lease.owner_queue != self.backend_queue_id)
        return error.InvalidTransition;
    if (slot.lease.generation != item.generation or slot.lease.lease_id != item.lease_id)
        return error.StaleLease;
    const current_capability = self.bindingCapability() orelse return error.InvalidLeaseToken;
    const slot_capability = slot.binding_capability orelse return error.InvalidLeaseToken;
    if (!slot_capability.runtime.same(current_capability.runtime) or
        !slot_capability.queue.same(current_capability.queue) or
        slot_capability.binding_epoch != current_capability.binding_epoch or
        slot_capability.token != current_capability.token)
        return error.InvalidLeaseToken;

    if (self.detached_tx_registry) |registry| {
        if (self.detachedHandleForBuffer(item.buffer_id)) |handle| {
            var witness = registry.witness(handle) catch return error.InvalidTransition;
            const phase = witness.snapshot() catch return error.InvalidTransition;
            if (phase.phase == .ADOPTED) {
                witness.inFlight() catch return error.InvalidTransition;
            } else if (phase.phase != .IN_FLIGHT) {
                return error.InvalidTransition;
            }
            witness.completing() catch return error.InvalidTransition;
        }
    }
    try slot.lease.transfer(.tx, .completion, item.lease_id);
    return slot.lease.lease_id;
}

pub fn beginTxSubmit(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
    try self.assertOwner(owner_id);
    const registry = self.detached_tx_registry orelse return;
    const handle = self.detachedHandleForBuffer(item.buffer_id) orelse return;
    var witness = registry.witness(handle) catch return error.InvalidTransition;
    witness.inFlight() catch return error.InvalidTransition;
}

pub fn requeueUnsentTx(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
    try self.assertOwner(owner_id);
    const registry = self.detached_tx_registry orelse return;
    const handle = self.detachedHandleForBuffer(item.buffer_id) orelse return;
    registry.requeueUnsent(handle) catch return error.InvalidTransition;
}

pub fn completeTxPacket(self: *AppIoLane, owner_id: u64, packet: *zlink.buffer.PacketBuf) !void {
    const item = descriptor.PacketDescriptor{
        .queue_id = self.backend_queue_id,
        .buffer_id = @as(u32, @truncate(@intFromPtr(packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = packet.seq,
        .timestamp_ns = 0,
        .generation = packet.lease_generation,
        .lease_id = packet.lease_id,
    };
    const completion_lease_id = try markTxCompletion(self, owner_id, item);
    var completed_item = item;
    completed_item.lease_id = completion_lease_id;
    try completeTx(self, owner_id, completed_item);
}

pub fn abortTx(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
    try self.assertOwner(owner_id);
    const slot = self.leaseSlotById(item.buffer_id) orelse return error.UnknownBuffer;
    if (slot.lease.owner != .tx) return error.InvalidTransition;
    if (slot.lease.owner_queue != self.backend_queue_id) return error.InvalidTransition;
    if (slot.lease.generation != item.generation or slot.lease.lease_id != item.lease_id)
        return error.StaleLease;

    if (self.detached_tx_registry) |registry| {
        if (self.detachedHandleForBuffer(item.buffer_id)) |handle| {
            var witness = registry.witness(handle) catch return error.InvalidTransition;
            witness.abort() catch return error.InvalidTransition;
            witness.claimAbort() catch return error.InvalidTransition;
            const receipt = witness.terminal_receipt orelse return error.WrongReceipt;
            try slot.lease.release(slot.lease.lease_id);
            self.markLeaseFreeSlot(slot);
            _ = self.takeDetachedHandleForBuffer(item.buffer_id);
            if (self.detached_reclaim_directory == null)
                try finishCompatibilityDetachedTerminal(self, registry, handle, receipt);
            return;
        }
    }
    try slot.lease.release(slot.lease.lease_id);
    self.markLeaseFreeSlot(slot);
}

pub fn completeTx(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
    try self.assertOwner(owner_id);
    const slot = self.leaseSlotById(item.buffer_id) orelse return error.UnknownBuffer;
    if (slot.lease.owner != .completion) return error.InvalidTransition;
    if (slot.lease.owner_queue != self.backend_queue_id) return error.InvalidTransition;
    if (slot.lease.generation != item.generation) return error.StaleLease;
    if (slot.lease.lease_id != item.lease_id) return error.StaleLease;

    if (self.detached_tx_registry) |registry| {
        if (self.detachedHandleForBuffer(item.buffer_id)) |handle| {
            var witness = registry.witness(handle) catch return error.InvalidTransition;
            witness.claimCompletion() catch |err| return err;
            const receipt = witness.terminal_receipt orelse return error.WrongReceipt;
            try slot.lease.releaseAfterCompletion(slot.lease.lease_id);
            self.markLeaseFreeSlot(slot);
            _ = self.takeDetachedHandleForBuffer(item.buffer_id);
            if (self.detached_reclaim_directory == null)
                try finishCompatibilityDetachedTerminal(self, registry, handle, receipt);
            return;
        }
    }

    slot.lease.release(slot.lease.lease_id) catch |err| switch (err) {
        error.AlreadyReleased => {
            self.markLeaseFreeSlot(slot);
            return;
        },
        else => return err,
    };
    self.markLeaseFreeSlot(slot);
}

pub fn finishCompatibilityDetachedTerminal(
    self: *const AppIoLane,
    registry: *detached_tx_ledger.DetachedTxLedger,
    handle: detached_tx_ledger.DetachedTxHandle,
    receipt: detached_tx_ledger.TerminalReceipt,
) !void {
    if (self.detached_reclaim_directory != null) return;
    registry.unpinOne(handle, .lease) catch |err| switch (err) {
        error.InvalidPin => {},
        else => return err,
    };
    _ = try registry.beginPhysicalReclaim(receipt);
    try registry.ownerActionDone(receipt);
    try registry.finishTerminal(receipt);
}

pub fn completeDetachedTerminal(
    self: *AppIoLane,
    owner_id: u64,
    handle: detached_tx_ledger.DetachedTxHandle,
    receipt: detached_tx_ledger.TerminalReceipt,
    packet: *zlink.buffer.PacketBuf,
) !void {
    try self.assertOwner(owner_id);
    const registry = self.detached_tx_registry orelse return error.InvalidTransition;
    const persisted = registry.terminalReceipt(handle) catch return error.InvalidTransition;
    if (persisted.token != receipt.token or persisted.kind != receipt.kind) return error.WrongReceipt;
    const snapshot = registry.snapshot(handle) catch return error.InvalidTransition;
    if (snapshot.terminal_kind != .completion or snapshot.phase != .DONE or
        !snapshot.owner_action_pending)
        return error.InvalidTransition;
    const slot = self.leaseSlotById(snapshot.metadata.buffer_identity.slot) orelse {
        return;
    };
    if (!self.detachedPacketMatches(handle, packet, snapshot) or
        packet.lease_generation != snapshot.metadata.buffer_generation or
        packet.lease_id != snapshot.metadata.lease_id or
        (slot.lease.owner != .tx and slot.lease.owner != .completion) or
        slot.lease.generation != snapshot.metadata.buffer_generation or
        slot.lease.lease_id != snapshot.metadata.lease_id)
        return error.StaleLease;
    if (slot.lease.owner == .tx)
        slot.lease.transfer(.tx, .completion, slot.lease.lease_id) catch |err| return err;
    slot.lease.releaseAfterCompletion(slot.lease.lease_id) catch |err| return err;
    self.markLeaseFreeSlot(slot);
    _ = self.takeDetachedHandleForBuffer(snapshot.metadata.buffer_identity.slot);
    registry.unpinOne(handle, .lease) catch |err| switch (err) {
        error.InvalidPin => {},
        else => return err,
    };
}

pub fn abortDetachedTerminal(
    self: *AppIoLane,
    owner_id: u64,
    handle: detached_tx_ledger.DetachedTxHandle,
    receipt: detached_tx_ledger.TerminalReceipt,
    packet: *zlink.buffer.PacketBuf,
) !void {
    try self.assertOwner(owner_id);
    const registry = self.detached_tx_registry orelse return error.InvalidTransition;
    const persisted = registry.terminalReceipt(handle) catch return error.InvalidTransition;
    if (persisted.token != receipt.token or persisted.kind != receipt.kind) return error.WrongReceipt;
    const snapshot = registry.snapshot(handle) catch return error.InvalidTransition;
    if (snapshot.terminal_kind != .abort or snapshot.phase != .ABORTED or
        !snapshot.owner_action_pending)
        return error.InvalidTransition;
    const buffer_id = snapshot.metadata.buffer_identity.slot;
    const slot = self.leaseSlotById(buffer_id) orelse {
        registry.unpinOne(handle, .lease) catch |err| switch (err) {
            error.InvalidPin => {},
            else => return err,
        };
        return;
    };
    if (!self.detachedPacketMatches(handle, packet, snapshot) or
        packet.lease_generation != snapshot.metadata.buffer_generation or
        packet.lease_id != snapshot.metadata.lease_id or
        slot.lease.owner != .tx or
        slot.lease.generation != snapshot.metadata.buffer_generation or
        slot.lease.lease_id != snapshot.metadata.lease_id)
        return error.StaleLease;
    try slot.lease.release(slot.lease.lease_id);
    self.markLeaseFreeSlot(slot);
    _ = self.takeDetachedHandleForBuffer(buffer_id);
    registry.unpinOne(handle, .lease) catch |err| switch (err) {
        error.InvalidPin => {},
        else => return err,
    };
}

pub fn rollbackDetachedTerminal(
    self: *AppIoLane,
    owner_id: u64,
    handle: detached_tx_ledger.DetachedTxHandle,
    receipt: detached_tx_ledger.TerminalReceipt,
    packet: *zlink.buffer.PacketBuf,
) !void {
    try self.assertOwner(owner_id);
    const registry = self.detached_tx_registry orelse return error.InvalidTransition;
    const persisted = registry.terminalReceipt(handle) catch return error.InvalidTransition;
    if (persisted.token != receipt.token or persisted.kind != .rollback) return error.WrongReceipt;
    const snapshot = registry.snapshot(handle) catch return error.InvalidTransition;
    if (snapshot.terminal_kind != .rollback or snapshot.phase != .ORPHANED or
        !snapshot.owner_action_pending)
        return error.InvalidTransition;
    const current = self.bindingCapability() orelse return error.InvalidLeaseToken;
    const expected = snapshot.metadata.binding_capability;
    if (current.runtime.slot != expected.runtime.slot or
        current.runtime.generation != expected.runtime.generation or
        current.queue.slot != expected.queue.slot or
        current.queue.generation != expected.queue.generation or
        current.binding_epoch != expected.binding_epoch or
        current.token != expected.token)
        return error.InvalidLeaseToken;

    const buffer_id = snapshot.metadata.buffer_identity.slot;
    const generation: u32 = @intCast(snapshot.metadata.buffer_generation);
    if (!self.detachedPacketMatches(handle, packet, snapshot) or
        packet.lease_generation != generation or
        packet.lease_id != snapshot.metadata.lease_id)
        return error.StaleLease;
    const lease = lease_mod.BufferLease{
        .buffer_id = buffer_id,
        .generation = generation,
        .lease_id = snapshot.metadata.lease_id,
        .owner = .tx,
        .owner_queue = self.backend_queue_id,
        .physical_owner_core = snapshot.metadata.physical_owner_core,
        .completion_relinquished = true,
    };
    const item = descriptor.PacketDescriptor{
        .queue_id = self.backend_queue_id,
        .buffer_id = buffer_id,
        .offset = snapshot.metadata.offset,
        .length = snapshot.metadata.length,
        .flow_hash = packet.seq,
        .timestamp_ns = 0,
        .generation = generation,
        .lease_id = snapshot.metadata.lease_id,
    };
    try restoreDetachedTxLease(self, owner_id, item, packet, lease);
    try self.releaseBuffer(owner_id, buffer_id);
    _ = self.takeDetachedHandleForBuffer(buffer_id);
    registry.unpinOne(handle, .lease) catch |err| switch (err) {
        error.InvalidPin => {},
        else => return err,
    };
}

pub fn abortDetachedTx(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
    try self.assertOwner(owner_id);
    if (self.detached_tx_registry == null) return error.InvalidTransition;
    const handle = self.detachedHandleForBuffer(item.buffer_id) orelse return error.UnknownBuffer;
    _ = try abortDetachedRecord(self, owner_id, handle);
    _ = self.takeDetachedHandleForBuffer(item.buffer_id);
}

pub fn abortDetachedRecord(
    self: *AppIoLane,
    owner_id: u64,
    handle: detached_tx_ledger.DetachedTxHandle,
) !detached_tx_ledger.TerminalReceipt {
    try self.assertOwner(owner_id);
    const registry = self.detached_tx_registry orelse return error.InvalidTransition;
    var witness = registry.witness(handle) catch return error.InvalidTransition;
    const snapshot = witness.snapshot() catch return error.InvalidTransition;
    switch (snapshot.phase) {
        .RESERVED, .DETACHING => {
            witness.abortReserved() catch return error.InvalidTransition;
            witness.claimAbort() catch return error.InvalidTransition;
        },
        .PENDING => {
            witness.rollback() catch return error.InvalidTransition;
            witness.claimRollback() catch return error.InvalidTransition;
        },
        .ADOPTING => {
            registry.abortAdoption(handle) catch return error.InvalidTransition;
            witness.claimAbort() catch return error.InvalidTransition;
        },
        .ADOPTED, .IN_FLIGHT => {
            witness.abort() catch return error.InvalidTransition;
            witness.claimAbort() catch return error.InvalidTransition;
        },
        .ABORTING => {
            witness.claimRollback() catch |rollback_err| {
                switch (rollback_err) {
                    error.InvalidTransition => try witness.claimAbort(),
                    else => return rollback_err,
                }
            };
        },
        .COMPLETING, .DONE, .ABORTED, .ORPHANED => return error.InvalidTransition,
    }
    const receipt = witness.terminal_receipt orelse return error.WrongReceipt;
    if (self.detached_reclaim_directory == null)
        try finishCompatibilityDetachedTerminal(self, registry, handle, receipt);
    return receipt;
}
