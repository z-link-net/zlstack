//! 纯内存的 Runtime RX 交接测试。
//! 这些测试在不使用 AF_XDP 的情况下演练放置和邮箱校验。
const std = @import("std");
const zlink = @import("zlink");
const descriptor = @import("../dispatch/descriptor_dispatch.zig");
const rx_envelope = @import("../io/rx_envelope.zig");
const typed_lease = @import("../io/lease_state.zig");
const runtime_context = @import("../runtime/core/runtime_context.zig");

fn findLeaseSlot(runtime: *queue_runtime.AppIoLane, buffer_id: u32) ?*@TypeOf(runtime.leases[0]) {
    for (&runtime.leases) |*slot| {
        if (slot.used and slot.lease.buffer_id == buffer_id) return slot;
    }
    return null;
}
const runtime_registry = @import("../runtime/core/runtime_registry.zig");
const queue_runtime = @import("../runtime/app/app_io_lane.zig");
const runtime_mod = @import("../runtime/core/runtime.zig");
const identity = @import("../runtime/core/object_identity.zig");
const rx_owner_command = @import("../runtime/datapath/rx_owner_command.zig");

const ReclaimProbe = struct {
    count: usize = 0,
};

fn countReclaim(packet: *zlink.buffer.PacketBuf) void {
    const probe: *ReclaimProbe = @ptrCast(@alignCast(packet.free_ctx.?));
    probe.count += 1;
}

test "runtime_rx_handoff: pressure-aware production gate transitions fail closed and restores only with all gates" {
    var capability = runtime_mod.PressureAwareCapability{
        .configured = true,
        .production_enabled = false,
        .registry_healthy = true,
        .runtime_contexts_ready = true,
        .app_runtime_ios_ready = true,
        .health_window_ready = true,
        .reason = .production_disabled,
    };
    try std.testing.expect(!capability.enabled());

    capability.production_enabled = true;
    capability.reason = .ready;
    try std.testing.expect(capability.enabled());

    capability.production_enabled = false;
    try std.testing.expect(!capability.enabled());
    capability.production_enabled = true;
    capability.health_window_ready = false;
    try std.testing.expect(!capability.enabled());
    capability.health_window_ready = true;
    try std.testing.expect(capability.enabled());
}

test "runtime_rx_handoff: pressure-aware capability gate is fail-closed until every lease lifecycle is published" {
    var registry = try runtime_registry.RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(1);
    _ = try registry.register(2);
    try registry.bindQueue(1, 11);
    try registry.bindQueue(2, 12);
    try registry.start(1);
    try registry.start(2);
    try std.testing.expect(!registry.pressureAwareHealthy());
    try std.testing.expectEqual(runtime_registry.PressureAwareReason.descriptor_lease_unready, registry.pressureAwareHealth().reason);

    try registry.publishCapabilities(1, true, true, true);
    try registry.publishCapabilities(2, true, true, false);
    try std.testing.expect(!registry.pressureAwareHealthy());
    try std.testing.expectEqual(runtime_registry.PressureAwareReason.crash_recovery_unready, registry.pressureAwareHealth().reason);
    try registry.publishCapabilities(2, true, true, true);
    try std.testing.expect(registry.pressureAwareHealthy());
    try registry.stop(2);
    try std.testing.expect(!registry.pressureAwareHealthy());
}

test "runtime_rx_handoff: pressure health window fails closed then re-enables after heartbeat and progress recovery" {
    var registry = try runtime_registry.RuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    _ = try registry.register(3);
    try registry.bindQueue(3, 13);
    try registry.start(3);
    try registry.publishCapabilities(3, true, true, true);
    const entry = registry.get(3).?;
    entry.healthy_since_ns = 1_000;
    entry.last_heartbeat_ns = 1_000;
    entry.last_progress_ns = 1_000;
    try std.testing.expect(registry.pressureAwareHealthAt(1_100, 100).healthy);
    try std.testing.expectEqual(runtime_registry.PressureAwareReason.heartbeat_stale, registry.pressureAwareHealthAt(1_201, 100).reason);
    try registry.touchHeartbeat(3, 1_201);
    try registry.noteProgress(3, 1_201);
    const restored = registry.pressureAwareHealthAt(1_201, 100);
    try std.testing.expect(restored.healthy);
    try std.testing.expectEqual(runtime_registry.PressureAwareReason.ready, restored.reason);
}

var test_token: typed_lease.CompletionToken = typed_lease.CompletionToken.init();

fn makeEnvelope(
    packet: *zlink.buffer.PacketBuf,
    source_queue_id: u32,
    target_runtime_id: u16,
    target_generation: u32,
) rx_envelope.RxEnvelope {
    const target = identity.AppRuntimeHandle.init(target_runtime_id, target_generation) catch unreachable; // unreachable-proof: test constants are valid
    const buffer_id = @as(u32, @truncate(@intFromPtr(packet)));
    const buffer = identity.ObjectIdentity.init(.buffer, buffer_id, packet.lease_generation) catch unreachable; // unreachable-proof: test constants are valid
    const queue = identity.ObjectIdentity.init(.physical_queue, source_queue_id, 1) catch unreachable; // unreachable-proof: test constants are valid
    var source_lease = typed_lease.BufferLease.init(buffer, queue, queue, packet.data_off, packet.data_len, &test_token);
    source_lease.state = .rx_handoff;
    source_lease.lease_id = packet.lease_id;
    return rx_envelope.RxEnvelope.fromPacketCompatibility(
        source_queue_id,
        target,
        packet,
        .{ .flow_hash = 0xfeed, .timestamp_ns = 123 },
        &source_lease,
    ) catch unreachable; // unreachable-proof: valid test lease parameters
}

test "runtime_rx_handoff: runtime RX handoff chooses by pressure and validates end to end" {
    var registry = try runtime_registry.RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(10);
    _ = try registry.register(11);
    try registry.bindQueue(10, 7);
    try registry.bindQueue(11, 8);
    try registry.start(10);
    try registry.start(11);
    try registry.setPressure(10, 20);
    try registry.setPressure(11, 2);

    const target_runtime_id = try registry.chooseFlow(0x1234);
    try std.testing.expectEqual(@as(u16, 11), target_runtime_id);
    const target_generation = registry.get(target_runtime_id).?.generation;

    var target_context = try runtime_context.RuntimeContext.init(std.testing.allocator, target_runtime_id);
    defer target_context.deinit();
    var bytes: [256]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 16;
    packet.data_len = 48;
    packet.lease_queue = 7;
    packet.owner_core = 19;
    packet.lease_generation = 9;
    packet.lease_id = 42;

    const envelope = makeEnvelope(&packet, 7, target_runtime_id, target_generation);
    try envelope.validate(7, target_runtime_id, target_generation, null);
    const consumer_token = try target_context.claimRxConsumer(9001);
    try std.testing.expect(target_context.submitRx(&envelope));

    const received = (try target_context.popRxOwned(consumer_token)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 7), received.source_queue_id);
    try std.testing.expectEqual(target_runtime_id, received.target_runtime_id);
    try std.testing.expectEqual(target_generation, received.target_generation);
    try received.validate(7, target_runtime_id, target_generation, null);
    try std.testing.expectEqual(@as(usize, 0), target_context.rxDepth());
}

test "runtime_rx_handoff: runtime RX handoff rejects full mailbox and stale stopped target" {
    var registry = try runtime_registry.RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(20);
    _ = try registry.register(21);
    try registry.bindQueue(20, 3);
    try registry.bindQueue(21, 4);
    try registry.start(20);
    try registry.start(21);
    try registry.setPressure(20, 1);
    try registry.setPressure(21, 5);

    const target_runtime_id = try registry.chooseFlow(0x5678);
    const target_generation = registry.get(target_runtime_id).?.generation;
    var target_context = try runtime_context.RuntimeContext.init(std.testing.allocator, target_runtime_id);
    defer target_context.deinit();
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 32;
    packet.lease_queue = 3;
    packet.owner_core = 23;
    packet.lease_generation = 2;
    packet.lease_id = 8;
    const envelope = makeEnvelope(&packet, 3, target_runtime_id, target_generation);
    for (0..runtime_context.RuntimeContext.RX_MAILBOX_CAPACITY) |_| {
        try std.testing.expect(target_context.submitRx(&envelope));
    }
    try std.testing.expect(!target_context.submitRx(&envelope));
    try std.testing.expectEqual(runtime_context.RuntimeContext.RX_MAILBOX_CAPACITY, target_context.rxDepth());

    try registry.stop(target_runtime_id);
    try std.testing.expectEqual(runtime_registry.RuntimeState.stopped, registry.get(target_runtime_id).?.state);
    try std.testing.expect(registry.get(target_runtime_id).?.generation != target_generation);
    try std.testing.expect(!envelope.valid(
        3,
        target_runtime_id,
        registry.get(target_runtime_id).?.generation,
    ));
    try std.testing.expectEqual(@as(u16, if (target_runtime_id == 20) 21 else 20), try registry.chooseFlow(0x9abc));
}

test "runtime_rx_handoff: runtime RX handoff rejects invalid descriptor" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 4;
    packet.data_len = 12;
    packet.lease_queue = 5;
    packet.owner_core = 29;
    packet.lease_generation = 3;
    packet.lease_id = 17;

    var envelope = makeEnvelope(&packet, 5, 30, 2);
    try envelope.validate(5, 30, 2, null);
    envelope.descriptor.buffer_id +%= 1;
    try std.testing.expect(!envelope.valid(5, 30, 2));
}

test "runtime_rx_handoff: runtime RX lease detaches adopts and releases without changing physical owner" {
    var source: queue_runtime.AppIoLane = undefined;
    var target: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(7, 70);
    try target.initInPlace(8, 80);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 31;
    packet.data_len = 32;
    const item = descriptor.PacketDescriptor{ .queue_id = 7, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 32, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(70, item, &packet, 1);
    _ = try source.pop(70);
    const source_slot = findLeaseSlot(&source, @as(u32, @truncate(@intFromPtr(&packet)))) orelse return error.TestUnexpectedResult;
    const before_generation = source_slot.lease.generation;
    const envelope = try source.detachRxLease(70, &packet, 8, 4);
    try std.testing.expectEqual(before_generation, envelope.lease.generation);
    try std.testing.expectEqual(@as(u32, 7), envelope.lease.owner_queue);
    try std.testing.expectEqual(@as(u16, 31), packet.owner_core);
    const local = try target.adoptRxLeaseOnQueue(
        &source,
        80,
        &envelope,
        8,
        try identity.AppRuntimeHandle.init(8, 4),
    );
    try source.commitRxHandoff(70, &envelope);
    try std.testing.expectEqual(@as(u32, 8), local.queue_id);
    const target_slot = findLeaseSlot(&target, @as(u32, @truncate(@intFromPtr(&packet)))) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 8), target_slot.lease.owner_queue);
    try std.testing.expectEqual(@as(u16, 31), packet.owner_core);
    try target.releaseRxLease(80, local, &packet);
    try std.testing.expect(!target_slot.used);
}

test "runtime_rx_handoff: runtime RX lease abort restores source protocol with new lease id" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(9, 90);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 41;
    packet.data_len = 16;
    const item = descriptor.PacketDescriptor{ .queue_id = 9, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 16, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(90, item, &packet, 1);
    _ = try source.pop(90);
    const envelope = try source.detachRxLease(90, &packet, 10, 2);
    try source.abortRxHandoff(90, &envelope);
    try std.testing.expectError(error.StaleLease, source.abortRxHandoff(90, &envelope));
    const restored = findLeaseSlot(&source, @as(u32, @truncate(@intFromPtr(&packet)))) orelse return error.TestUnexpectedResult;
    try std.testing.expect(restored.used);
    try std.testing.expectEqual(@as(u32, 9), restored.lease.owner_queue);
    try std.testing.expectEqual(envelope.lease.lease_id + 1, restored.lease.lease_id);
    try std.testing.expectEqual(@as(u16, 41), packet.owner_core);
}

test "runtime_rx_handoff: runtime RX lease target full leaves source envelope unchanged" {
    var source: queue_runtime.AppIoLane = undefined;
    var target: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(12, 120);
    try target.initInPlace(13, 130);
    for (&target.leases, 0..) |*slot, i| {
        slot.* = .{ .used = true, .lease = .{ .buffer_id = 0x1000, .owner = .protocol, .owner_queue = 13 } };
        target.lease_hot[i].used = 1;
    }
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 51;
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{ .queue_id = 12, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 8, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(120, item, &packet, 1);
    _ = try source.pop(120);
    const envelope = try source.detachRxLease(120, &packet, 13, 2);
    try std.testing.expectError(error.LeaseTableFull, target.adoptRxLeaseOnQueue(
        &source,
        130,
        &envelope,
        13,
        try identity.AppRuntimeHandle.init(13, 2),
    ));
    try std.testing.expectEqual(@as(u32, 12), envelope.lease.owner_queue);
    try std.testing.expectEqual(@as(u16, 51), packet.owner_core);
}

test "runtime_rx_handoff: runtime RX lease rejects stale and replayed envelopes" {
    var source: queue_runtime.AppIoLane = undefined;
    var target: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(14, 140);
    try target.initInPlace(15, 150);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 61;
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{ .queue_id = 14, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 8, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(140, item, &packet, 1);
    _ = try source.pop(140);
    const envelope = try source.detachRxLease(140, &packet, 15, 3);
    var stale = envelope;
    stale.descriptor.lease_id -%= 1;
    try std.testing.expectError(error.InvalidDescriptor, target.adoptRxLeaseOnQueue(
        &source,
        150,
        &stale,
        15,
        try identity.AppRuntimeHandle.init(15, 3),
    ));
    const local = try target.adoptRxLeaseOnQueue(
        &source,
        150,
        &envelope,
        15,
        try identity.AppRuntimeHandle.init(15, 3),
    );
    try std.testing.expectError(error.InvalidDescriptor, target.adoptRxLeaseOnQueue(
        &source,
        150,
        &envelope,
        15,
        try identity.AppRuntimeHandle.init(15, 3),
    ));
    try target.releaseRxLease(150, local, &packet);
}

test "runtime_rx_handoff: runtime RX handoff ledger rejects detach when full" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(16, 160);
    var bytes: [queue_runtime.AppIoLane.RxHandoffLedger][16]u8 = undefined;
    var packets: [queue_runtime.AppIoLane.RxHandoffLedger]zlink.buffer.PacketBuf = undefined;
    for (&packets, 0..) |*packet, index| {
        packet.* = zlink.buffer.PacketBuf.init(&bytes[index]);
        packet.data_len = 8;
        const item = descriptor.PacketDescriptor{ .queue_id = 16, .buffer_id = @as(u32, @truncate(@intFromPtr(packet))), .offset = 0, .length = 8, .flow_hash = @intCast(index), .timestamp_ns = 0 };
        _ = try source.admitPacket(160, item, packet, 1);
        _ = try source.pop(160);
        _ = try source.detachRxLease(160, packet, 17, 1);
    }
    var extra_bytes: [16]u8 = undefined;
    var extra = zlink.buffer.PacketBuf.init(&extra_bytes);
    extra.data_len = 8;
    const extra_item = descriptor.PacketDescriptor{ .queue_id = 16, .buffer_id = @as(u32, @truncate(@intFromPtr(&extra))), .offset = 0, .length = 8, .flow_hash = 0, .timestamp_ns = 0 };
    _ = try source.admitPacket(160, extra_item, &extra, 1);
    _ = try source.pop(160);
    try std.testing.expectError(error.RxHandoffLedgerFull, source.detachRxLease(160, &extra, 17, 1));
    try std.testing.expectEqual(@as(u32, 16), extra.lease_queue);
    try std.testing.expectEqual(@as(usize, queue_runtime.AppIoLane.RxHandoffLedger), source.pending_rx_count());
}

test "runtime_rx_handoff: runtime RX handoff commit and abort reject replay and preserve identity" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(18, 180);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 77;
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{ .queue_id = 18, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 8, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(180, item, &packet, 1);
    _ = try source.pop(180);
    const envelope = try source.detachRxLease(180, &packet, 19, 3);
    try source.commitRxHandoff(180, &envelope);
    try std.testing.expectError(error.StaleLease, source.commitRxHandoff(180, &envelope));
    try std.testing.expectError(error.StaleLease, source.abortRxHandoff(180, &envelope));

    _ = try source.admitPacket(180, item, &packet, 1);
    _ = try source.pop(180);
    const pending = try source.detachRxLease(180, &packet, 19, 4);
    var forged = pending;
    forged.target_generation = 5;
    try std.testing.expectError(error.StaleLease, source.abortRxHandoff(180, &forged));
    try source.abortRxHandoff(180, &pending);
    try std.testing.expectEqual(@as(u16, 77), packet.owner_core);
    try std.testing.expectEqual(@as(u32, 18), packet.lease_queue);
    const restored_slot = findLeaseSlot(&source, pending.lease.buffer_id) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(pending.lease.generation, restored_slot.lease.generation);
    try std.testing.expectEqual(pending.lease.lease_id + 1, restored_slot.lease.lease_id);
    try std.testing.expectError(error.StaleLease, source.abortRxHandoff(180, &pending));
}

test "runtime_rx_handoff: runtime RX handoff crash recovery reclaims pending lease" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(22, 220);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 91;
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{ .queue_id = 22, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 8, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(220, item, &packet, 1);
    _ = try source.pop(220);
    const envelope = try source.detachRxLease(220, &packet, 23, 6);
    try std.testing.expectEqual(@as(u16, 91), envelope.lease.physical_owner_core);
    try std.testing.expectEqual(@as(usize, 1), try source.recoverAfterRuntimeCrash(220));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(@as(u16, 91), packet.owner_core);
    try std.testing.expectError(error.StaleLease, source.commitRxHandoff(220, &envelope));
}

test "runtime_rx_handoff: runtime RX handoff mailbox replay is consumed once and preserves owner_core" {
    var source: queue_runtime.AppIoLane = undefined;
    var target: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(24, 240);
    try target.initInPlace(25, 250);
    var context = try runtime_context.RuntimeContext.init(std.testing.allocator, 25);
    defer context.deinit();
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 103;
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{ .queue_id = 24, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 8, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(240, item, &packet, 1);
    _ = try source.pop(240);
    const envelope = try source.detachRxLease(240, &packet, 25, context.generation);
    try context.submitRxValidated(&source, &envelope);
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    const consumer_token = try context.claimRxConsumer(9002);
    const received = (try context.popRxOwned(consumer_token)) orelse return error.TestUnexpectedResult;
    const local = try target.adoptRxLeaseOnQueue(
        &source,
        250,
        &received,
        25,
        context.handle(),
    );
    try source.commitRxHandoff(240, &received);
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(@as(u16, 103), packet.owner_core);
    try std.testing.expectError(error.InvalidDescriptor, target.adoptRxLeaseOnQueue(
        &source,
        250,
        &received,
        25,
        context.handle(),
    ));
    try std.testing.expectError(error.StaleLease, source.abortRxHandoff(240, &received));
    try target.releaseRxLease(250, local, &packet);
}

test "runtime_rx_handoff: runtime RX handoff mailbox accepted but target adopt fails aborts source" {
    var source: queue_runtime.AppIoLane = undefined;
    var target: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(26, 260);
    try target.initInPlace(27, 270);
    for (&target.leases, 0..) |*slot, i| {
        slot.* = .{ .used = true, .lease = .{ .buffer_id = 0x2000, .owner = .protocol, .owner_queue = 27 } };
        target.lease_hot[i].used = 1;
    }
    var context = try runtime_context.RuntimeContext.init(std.testing.allocator, 27);
    defer context.deinit();
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 109;
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{ .queue_id = 26, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 8, .flow_hash = 1, .timestamp_ns = 2 };
    _ = try source.admitPacket(260, item, &packet, 1);
    _ = try source.pop(260);
    const envelope = try source.detachRxLease(260, &packet, 27, context.generation);
    try context.submitRxValidated(&source, &envelope);
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    const consumer_token = try context.claimRxConsumer(9002);
    const received = (try context.popRxOwned(consumer_token)) orelse return error.TestUnexpectedResult;
    try std.testing.expectError(error.LeaseTableFull, target.adoptRxLeaseOnQueue(
        &source,
        270,
        &received,
        27,
        context.handle(),
    ));
    try source.abortRxHandoff(260, &received);
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expect((findLeaseSlot(&source, envelope.lease.buffer_id) orelse return error.TestUnexpectedResult).used);
    try std.testing.expectEqual(@as(u32, 26), packet.lease_queue);
    try std.testing.expectError(error.StaleLease, source.abortRxHandoff(260, &received));
    try std.testing.expect((findLeaseSlot(&source, envelope.lease.buffer_id) orelse return error.TestUnexpectedResult).used);
    try std.testing.expectEqual(@as(u32, 26), packet.lease_queue);
}

test "runtime_rx_handoff: runtime RX handoff rollback restores source descriptor" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(28, 280);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{
        .queue_id = 28,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = 8,
        .flow_hash = 0x123,
        .timestamp_ns = 9,
    };
    _ = try source.admitPacket(280, item, &packet, 1);
    _ = try source.pop(280);
    const envelope = try source.detachRxLeaseWithMetadata(280, &packet, 29, 4, item.flow_hash, item.timestamp_ns);
    try source.abortRxHandoff(280, &envelope);
    try source.requeue(280, .{
        .queue_id = 28,
        .buffer_id = item.buffer_id,
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = envelope.descriptor.flow_hash,
        .timestamp_ns = envelope.descriptor.timestamp_ns,
        .generation = packet.lease_generation,
        .lease_id = packet.lease_id,
    });
    const restored = (try source.pop(280)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(item.buffer_id, restored.buffer_id);
    try std.testing.expectEqual(item.flow_hash, restored.flow_hash);
    try std.testing.expectEqual(packet.lease_id, restored.lease_id);
}

test "runtime_rx_handoff: runtime RX typed handoff preserves target identity and rejects stale target" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 24;
    packet.lease_queue = 31;
    packet.owner_core = 47;
    packet.lease_generation = 6;

    const target = try identity.AppRuntimeHandle.init(0x8002, 17);
    const buffer = try identity.ObjectIdentity.init(.buffer, @as(u32, @truncate(@intFromPtr(&packet))), 6);
    const queue = try identity.ObjectIdentity.init(.physical_queue, 31, 2);
    var completion_token = @import("../io/lease_state.zig").CompletionToken.init();
    var source_lease = @import("../io/lease_state.zig").BufferLease.init(buffer, queue, queue, 8, 24, &completion_token);
    try source_lease.transition(queue, .free, .rx);
    try source_lease.transition(queue, .rx, .protocol);
    try source_lease.transition(queue, .protocol, .rx_handoff);
    packet.lease_id = source_lease.lease_id;

    const envelope = try rx_envelope.RxEnvelope.fromPacketCompatibility(
        31,
        target,
        &packet,
        .{ .flow_hash = 0xabc, .timestamp_ns = 99 },
        &source_lease,
    );
    try envelope.validateRuntimeTarget(target);
    try std.testing.expectEqual(@as(u64, 17), envelope.target_identity.?.generation);
    try std.testing.expect(envelope.validTyped(31, target));

    const stale = try identity.AppRuntimeHandle.init(0x8002, 18);
    try std.testing.expectError(error.StaleGeneration, envelope.validateRuntimeTarget(stale));
}

test "runtime_rx_handoff: RX owner command aborts and requeues exact source descriptor" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(28, 280);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 17;
    packet.data_len = 74;
    const item = descriptor.PacketDescriptor{
        .queue_id = 28,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 91,
        .timestamp_ns = 9201,
        .flags = 3,
    };
    _ = try source.admitPacket(280, item, &packet, 1);
    _ = try source.pop(280);
    const envelope = try source.detachRxLeaseWithMetadata(280, &packet, 9, 7, item.flow_hash, item.timestamp_ns);
    const command = rx_owner_command.RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope),
        .descriptor = envelope.descriptor,
    } };

    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 0), source.ingress.depth());
    try source.enqueueRxOwnerCommand(command);
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(280, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());

    const restored = (try source.pop(280)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(item.buffer_id, restored.buffer_id);
    try std.testing.expectEqual(item.offset, restored.offset);
    try std.testing.expectEqual(item.length, restored.length);
    try std.testing.expectEqual(item.flow_hash, restored.flow_hash);
    try std.testing.expectEqual(item.timestamp_ns, restored.timestamp_ns);
    try std.testing.expectEqual(packet.lease_generation, restored.generation);
    try std.testing.expectEqual(packet.lease_id, restored.lease_id);
    try std.testing.expectEqual(@as(usize, 0), source.rxOwnerCommandDepth());

    try source.enqueueRxOwnerCommand(command);
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(280, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
}

test "runtime_rx_handoff: RX owner command rejects wildcard descriptor identity" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(32, 320);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{
        .queue_id = 32,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 41,
        .timestamp_ns = 42,
    };
    _ = try source.admitPacket(320, item, &packet, 1);
    _ = try source.pop(320);
    const envelope = try source.detachRxLeaseWithMetadata(320, &packet, 33, 11, item.flow_hash, item.timestamp_ns);
    var wildcard = rx_owner_command.RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope),
        .descriptor = envelope.descriptor,
    } };
    wildcard.abort_and_requeue.descriptor.generation = 0;
    try source.enqueueRxOwnerCommand(wildcard);
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(320, 1));
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    try source.enqueueRxOwnerCommand(.{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope),
        .descriptor = envelope.descriptor,
    } });
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(320, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
}

test "runtime_rx_handoff: RX owner command commits only the matching pending envelope" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(29, 290);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 16;
    const item = descriptor.PacketDescriptor{
        .queue_id = 29,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 11,
        .timestamp_ns = 12,
    };
    _ = try source.admitPacket(290, item, &packet, 1);
    _ = try source.pop(290);
    const envelope = try source.detachRxLeaseWithMetadata(290, &packet, 10, 8, item.flow_hash, item.timestamp_ns);
    const command = rx_owner_command.RxOwnerCommand{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope) } };
    try source.enqueueRxOwnerCommand(command);
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(290, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(rx_owner_command.Result.stale_rejected, try source.executeRxOwnerCommand(290, command));
}

test "runtime_rx_handoff: duplicate reclaim requests and commit preserve marker accounting" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(30, 300);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    var probe = ReclaimProbe{};
    packet.free_cb = countReclaim;
    packet.free_ctx = @ptrCast(&probe);
    const item = descriptor.PacketDescriptor{
        .queue_id = 30,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 2,
    };
    _ = try source.admitPacket(300, item, &packet, 1);
    _ = try source.pop(300);
    const envelope = try source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns);
    try source.requestRxReclaim(&envelope);
    try source.requestRxReclaim(&envelope);
    try std.testing.expectEqual(@as(u32, 1), source.pending_reclaims.load(.acquire));
    try source.enqueueRxOwnerCommand(.{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope) } });
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(300, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), probe.count);
    try std.testing.expectError(error.StaleLease, source.requestRxReclaim(&envelope));
}

test "runtime_rx_handoff: reclaim request racing commit preserves accounting" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(30, 300);
    var buffers: [64][64]u8 = undefined;
    var packets: [64]zlink.buffer.PacketBuf = undefined;
    var probe = ReclaimProbe{};
    const Race = struct {
        source: *queue_runtime.AppIoLane,
        envelope: rx_envelope.RxEnvelope,
        start: std.atomic.Value(bool) = .init(false),
        request_error: ?anyerror = null,
        commit_error: ?anyerror = null,
        committed: bool = false,
        fn request(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.source.requestRxReclaim(&self.envelope) catch |err| {
                self.request_error = err;
            };
        }
        fn commit(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            const result = self.source.executeRxOwnerCommand(300, .{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&self.envelope) } }) catch |err| {
                self.commit_error = err;
                return;
            };
            self.committed = result == .committed;
        }
    };
    for (&packets, 0..) |*packet, index| {
        packet.* = zlink.buffer.PacketBuf.init(&buffers[index]);
        packet.data_len = 8;
        packet.free_cb = countReclaim;
        packet.free_ctx = @ptrCast(&probe);
        const item = descriptor.PacketDescriptor{
            .queue_id = 30,
            .buffer_id = @as(u32, @truncate(@intFromPtr(packet))),
            .offset = 0,
            .length = packet.data_len,
            .flow_hash = 1,
            .timestamp_ns = 2,
        };
        _ = try source.admitPacket(300, item, packet, 1);
        _ = try source.pop(300);
        const envelope = try source.detachRxLeaseWithMetadata(300, packet, 11, 9, item.flow_hash, item.timestamp_ns);
        var race = Race{ .source = &source, .envelope = envelope };
        const request = try std.Thread.spawn(.{}, Race.request, .{&race});
        const commit = std.Thread.spawn(.{}, Race.commit, .{&race}) catch |err| {
            race.start.store(true, .release);
            request.join();
            return err;
        };
        race.start.store(true, .release);
        request.join();
        commit.join();
        try std.testing.expect(race.request_error == null or race.request_error.? == error.StaleLease);
        try std.testing.expect(race.commit_error == null and race.committed);
        try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
        try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
        try std.testing.expectEqual(index + 1, probe.count);
    }
}

test "runtime_rx_handoff: repeated reclaim requests produce one terminal reclaim" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(30, 300);
    var owner_pending = std.atomic.Value(bool).init(false);
    source.bindOwnerRxOwnerHot(&owner_pending);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    var probe = ReclaimProbe{};
    packet.free_cb = countReclaim;
    packet.free_ctx = @ptrCast(&probe);
    const item = descriptor.PacketDescriptor{
        .queue_id = 30,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 2,
    };
    _ = try source.admitPacket(300, item, &packet, 1);
    _ = try source.pop(300);
    const envelope = try source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns);
    try source.requestRxReclaim(&envelope);
    try std.testing.expect(owner_pending.swap(false, .acq_rel));
    try source.requestRxReclaim(&envelope);
    try std.testing.expect(owner_pending.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), source.pending_reclaims.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(300, 1));
    try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), probe.count);
    try std.testing.expectError(error.StaleLease, source.requestRxReclaim(&envelope));
}

test "runtime_rx_handoff: reclaim advances under sustained RX owner backlog" {
    var source: queue_runtime.AppIoLane = undefined;
    for ([_]usize{ 1, 2, 64 }) |budget| {
        try source.initInPlace(30, 300);
        var buffers: [2][64]u8 = undefined;
        var packets: [2]zlink.buffer.PacketBuf = undefined;
        var probe = ReclaimProbe{};
        for (&packets, &buffers) |*packet, *bytes| {
            packet.* = zlink.buffer.PacketBuf.init(bytes);
            packet.data_len = 8;
            packet.free_cb = countReclaim;
            packet.free_ctx = @ptrCast(&probe);
            const item = descriptor.PacketDescriptor{
                .queue_id = 30,
                .buffer_id = @truncate(@intFromPtr(packet)),
                .offset = 0,
                .length = packet.data_len,
                .flow_hash = 1,
                .timestamp_ns = 2,
            };
            _ = try source.admitPacket(300, item, packet, 1);
            _ = try source.pop(300);
            const envelope = try source.detachRxLeaseWithMetadata(300, packet, 11, 9, item.flow_hash, item.timestamp_ns);
            try source.requestRxReclaim(&envelope);
        }
        const stale: rx_owner_command.RxOwnerCommand = .{ .commit = .{ .ticket = .{
            .source_queue_id = 30,
            .buffer_id = 0,
            .generation = 0,
            .lease_id = 0,
            .completion_incarnation = 0,
            .target_runtime_id = 0,
            .target_generation = 0,
        } } };
        const backlog = budget + 1;
        for (0..backlog) |_| try source.enqueueRxOwnerCommand(stale);
        const rounds: usize = if (budget == 1) 4 else 2;
        for (0..rounds) |round| {
            try std.testing.expectEqual(budget, try source.drainRxOwnerCommands(300, budget));
            const reclaims = if (budget == 1) (round + 1) / 2 else round + 1;
            try std.testing.expectEqual(reclaims, probe.count);
            const commands = if (budget == 1) 1 - round % 2 else budget - 1;
            try std.testing.expectEqual(backlog - commands, source.rxOwnerCommandDepth());
            for (0..commands) |_| {
                try source.enqueueRxOwnerCommand(stale);
            }
        }
        try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
        try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
        try std.testing.expectEqual(backlog, try source.drainRxOwnerCommands(300, backlog));
        try std.testing.expect(source.teardownReady());
        try std.testing.expectEqual(@as(usize, 2), probe.count);
    }
}

test "runtime_rx_handoff: stale reclaim cannot target reused packet storage" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(30, 300);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{
        .queue_id = 30,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 2,
    };
    _ = try source.admitPacket(300, item, &packet, 1);
    _ = try source.pop(300);
    const old = try source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns);
    try std.testing.expectEqual(rx_owner_command.Result.committed, try source.executeRxOwnerCommand(300, .{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&old) } }));
    packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    _ = try source.admitPacket(300, item, &packet, 1);
    _ = try source.pop(300);
    const current = try source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns);
    try std.testing.expect(old.lease.completion_incarnation != 0);
    try std.testing.expect(current.lease.completion_incarnation != old.lease.completion_incarnation);
    try std.testing.expectError(error.StaleLease, source.requestRxReclaim(&old));
    try std.testing.expectEqual(rx_owner_command.Result.stale_rejected, try source.executeRxOwnerCommand(300, .{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&old) } }));
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
    try source.requestRxReclaim(&current);
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(300, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
}

test "runtime_rx_handoff: stale reclaim racing slot reuse cannot mark the new lease" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(30, 300);
    var bytes: [64]u8 = undefined;
    var packet: zlink.buffer.PacketBuf = undefined;
    const Request = struct {
        source: *queue_runtime.AppIoLane,
        envelope: rx_envelope.RxEnvelope,
        start: std.atomic.Value(bool) = .init(false),
        failure: ?anyerror = null,
        validation_error: ?anyerror = null,
        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.source.requestRxReclaim(&self.envelope) catch |err| {
                self.failure = err;
            };
            self.source.validateRxHandoff(&self.envelope, .{ .slot = 11, .generation = 9 }) catch |err| {
                self.validation_error = err;
            };
        }
    };
    for (0..64) |_| {
        packet = zlink.buffer.PacketBuf.init(&bytes);
        packet.data_len = 8;
        const item = descriptor.PacketDescriptor{
            .queue_id = 30,
            .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
            .offset = 0,
            .length = packet.data_len,
            .flow_hash = 1,
            .timestamp_ns = 2,
        };
        _ = try source.admitPacket(300, item, &packet, 1);
        _ = try source.pop(300);
        const old = try source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns);
        var request = Request{ .source = &source, .envelope = old };
        const thread = try std.Thread.spawn(.{}, Request.run, .{&request});
        request.start.store(true, .release);
        const old_result = source.executeRxOwnerCommand(300, .{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&old) } }) catch |err| {
            thread.join();
            return err;
        };
        if (old_result != .committed) {
            thread.join();
            return error.TestUnexpectedResult;
        }
        packet = zlink.buffer.PacketBuf.init(&bytes);
        packet.data_len = 8;
        _ = source.admitPacket(300, item, &packet, 1) catch |err| {
            thread.join();
            return err;
        };
        _ = source.pop(300) catch |err| {
            thread.join();
            return err;
        };
        const current = source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns) catch |err| {
            thread.join();
            return err;
        };
        thread.join();
        try std.testing.expect(request.failure == null or request.failure.? == error.StaleLease);
        try std.testing.expect(request.validation_error == null or request.validation_error.? == error.StaleLease);
        try std.testing.expect(old.lease.completion_incarnation != current.lease.completion_incarnation);
        try std.testing.expectEqual(@as(u32, 0), source.pending_reclaims.load(.acquire));
        try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
        try std.testing.expectEqual(rx_owner_command.Result.committed, try source.executeRxOwnerCommand(300, .{ .commit = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&current) } }));
    }
}

test "runtime_rx_handoff: RX owner command queue full preserves pending source ledger" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(30, 300);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 8;
    const item = descriptor.PacketDescriptor{
        .queue_id = 30,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 21,
        .timestamp_ns = 22,
    };
    _ = try source.admitPacket(300, item, &packet, 1);
    _ = try source.pop(300);
    const envelope = try source.detachRxLeaseWithMetadata(300, &packet, 11, 9, item.flow_hash, item.timestamp_ns);
    const command = rx_owner_command.RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope),
        .descriptor = envelope.descriptor,
    } };
    for (0..queue_runtime.AppIoLane.RxOwnerCommandCapacity) |_| {
        try source.enqueueRxOwnerCommand(command);
    }
    try std.testing.expectError(error.QueueFull, source.enqueueRxOwnerCommand(command));
    try std.testing.expectEqual(queue_runtime.AppIoLane.RxOwnerCommandCapacity, source.rxOwnerCommandDepth());
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    try std.testing.expectEqual(queue_runtime.AppIoLane.RxOwnerCommandCapacity, try source.drainRxOwnerCommands(300, queue_runtime.AppIoLane.RxOwnerCommandCapacity));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
}

test "runtime_rx_handoff: RX owner command requeue full releases and reclaims once" {
    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(31, 310);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 32;
    var probe = ReclaimProbe{};
    packet.free_cb = countReclaim;
    packet.free_ctx = @ptrCast(&probe);
    const item = descriptor.PacketDescriptor{
        .queue_id = 31,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 0,
        .length = packet.data_len,
        .flow_hash = 31,
        .timestamp_ns = 32,
    };
    _ = try source.admitPacket(310, item, &packet, 1);
    _ = try source.pop(310);
    const envelope = try source.detachRxLeaseWithMetadata(310, &packet, 12, 10, item.flow_hash, item.timestamp_ns);
    const command = rx_owner_command.RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope),
        .descriptor = envelope.descriptor,
    } };

    const filler = descriptor.PacketDescriptor{ .queue_id = 31, .buffer_id = 0xfeed, .offset = 0, .length = 1, .flow_hash = 0, .timestamp_ns = 0 };
    for (0..@import("../runtime/app/app_io_lane.zig").AppIoLane.LaneCapacity) |_| try std.testing.expect(source.ingress.push(filler));
    try source.enqueueRxOwnerCommand(command);
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(310, 1));
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expect(findLeaseSlot(&source, item.buffer_id) == null);
    try std.testing.expectEqual(@as(usize, 1), probe.count);
    try std.testing.expect(packet.free_cb == null);

    try source.enqueueRxOwnerCommand(command);
    try std.testing.expectEqual(@as(usize, 1), try source.drainRxOwnerCommands(310, 1));
    try std.testing.expectEqual(@as(usize, 1), probe.count);
}
