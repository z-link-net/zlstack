//! 强类型身份、租约与兼容信封的契约测试。
const std = @import("std");
const identity = @import("../runtime/core/object_identity.zig");
const lease_state = @import("../io/lease_state.zig");
const rx_envelope = @import("../io/rx_envelope.zig");
const tx_envelope = @import("../io/tx_envelope.zig");
const runtime_registry = @import("../runtime/core/runtime_registry.zig");
const zlink = @import("zlink");

fn packetId(packet: *zlink.buffer.PacketBuf) u32 {
    return @as(u32, @truncate(@intFromPtr(packet)));
}

test "lease_accounting: runtime registry validates typed runtime identity" {
    var registry = try runtime_registry.RuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    _ = try registry.register(7);
    const entry = registry.get(7).?;
    const current = entry.identity();
    try std.testing.expectEqual(entry, try registry.validateIdentity(current));

    var stale = current;
    stale.generation +%= 1;
    try std.testing.expectError(error.StaleGeneration, registry.validateIdentity(stale));

    var wrong_domain = current;
    wrong_domain.domain = .physical_queue;
    try std.testing.expectError(error.WrongDomain, registry.validateIdentity(wrong_domain));
}

test "lease_accounting: rx envelope validates typed owner queue generation and bounds" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 64;
    packet.data_off = 8;
    packet.data_len = 16;
    packet.lease_queue = 3;
    packet.lease_generation = 5;
    packet.lease_id = 9;

    const buffer = try identity.ObjectIdentity.init(.buffer, packetId(&packet), 5);
    const queue = try identity.ObjectIdentity.init(.physical_queue, 3, 2);
    const app = try identity.ObjectIdentity.init(.app_runtime, 12, 7);
    var completion_token = lease_state.CompletionToken.init();
    const item = rx_envelope.RxEnvelope{
        .descriptor = .{
            .queue_id = 3,
            .buffer_id = packetId(&packet),
            .offset = 8,
            .length = 16,
            .flow_hash = 1,
            .timestamp_ns = 2,
            .generation = 5,
            .lease_id = 9,
        },
        .packet = &packet,
        .source_queue_id = 3,
        .target_runtime_id = 12,
        .target_generation = 7,
        .lease = .{ .buffer_id = packetId(&packet), .generation = 5, .lease_id = 9, .owner = .rx_handoff, .owner_queue = 3, .physical_owner_core = packet.owner_core },
        .buffer_identity = buffer,
        .physical_queue_identity = queue,
        .target_identity = app,
        .typed_lease = .{
            .identity = buffer,
            .physical_queue = queue,
            .logical_owner = queue,
            .lease_id = 9,
            .state = .rx_handoff,
            .offset = 8,
            .length = 16,
            .completion_token = &completion_token,
        },
    };
    try item.validate(3, 12, 7, 64);

    var missing = item;
    missing.buffer_identity = null;
    missing.physical_queue_identity = null;
    missing.target_identity = null;
    missing.typed_lease = null;
    try std.testing.expectError(error.InvalidLease, missing.validate(3, 12, 7, 64));

    var stale = item;
    stale.target_identity.?.generation = 8;
    try std.testing.expectError(error.StaleGeneration, stale.validate(3, 12, 7, 64));

    var out_of_bounds = item;
    out_of_bounds.descriptor.length = 60;
    try std.testing.expectError(error.DescriptorMismatch, out_of_bounds.validate(3, 12, 7, 64));
}

test "lease_accounting: tx envelope preserves identity through partial send" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 64;
    packet.data_off = 4;
    packet.data_len = 12;
    packet.lease_queue = 4;
    packet.lease_generation = 2;
    packet.lease_id = 4;

    const buffer = try identity.ObjectIdentity.init(.buffer, packetId(&packet), 2);
    const queue = try identity.ObjectIdentity.init(.physical_queue, 4, 9);
    var completion_token = lease_state.CompletionToken.init();
    var item = tx_envelope.TxEnvelope{
        .descriptor = .{ .queue_id = 4, .buffer_id = packetId(&packet), .offset = 4, .length = 12, .flow_hash = 3, .timestamp_ns = 4, .generation = 2, .lease_id = 4 },
        .packet = &packet,
        .source_queue_id = 4,
        .lease = .{ .buffer_id = packetId(&packet), .generation = 2, .lease_id = 4, .owner = .tx, .owner_queue = 4 },
        .buffer_identity = buffer,
        .physical_queue_identity = queue,
        .typed_lease = .{ .identity = buffer, .physical_queue = queue, .logical_owner = queue, .lease_id = 4, .state = .tx, .offset = 4, .length = 12, .completion_token = &completion_token },
    };
    try item.validate(4, 64);
    item.descriptor.flags |= 1; // A partial-send marker does not alter identity.
    try item.validate(4, 64);
    try std.testing.expectEqual(buffer, item.buffer_identity.?);
    try std.testing.expectEqual(queue, item.physical_queue_identity.?);

    var missing = item;
    missing.buffer_identity = null;
    missing.physical_queue_identity = null;
    missing.typed_lease = null;
    try std.testing.expectError(error.InvalidLease, missing.validate(4, 64));
}

test "lease_accounting: RX envelope builder requires a real source handoff lease" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 16;
    packet.lease_queue = 2;
    packet.owner_core = 7;
    packet.lease_generation = 4;

    const target = try identity.AppRuntimeHandle.init(0x8000, 9);
    const buffer = try identity.ObjectIdentity.init(.buffer, packetId(&packet), 4);
    const queue = try identity.ObjectIdentity.init(.physical_queue, 2, 6);
    var completion_token = lease_state.CompletionToken.init();
    var source_lease = lease_state.BufferLease.init(buffer, queue, queue, 8, 16, &completion_token);
    try source_lease.transition(queue, .free, .rx);
    try source_lease.transition(queue, .rx, .protocol);
    try source_lease.transition(queue, .protocol, .rx_handoff);
    packet.lease_id = source_lease.lease_id;

    const envelope = try rx_envelope.RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 11 },
        &source_lease,
    );
    try std.testing.expectEqual(@as(u32, 0x8000), envelope.target_identity.?.slot);
    try std.testing.expectEqual(@as(u64, 9), envelope.target_identity.?.generation);
    try envelope.validateRuntimeTarget(target);
    try envelope.validateTypedBoundary(2, target, 128);
    try std.testing.expect(envelope.validTyped(2, target));

    const wide_target = try identity.AppRuntimeHandle.init(0x1_0000, 0x1_0000_0000);
    const wide_envelope = try rx_envelope.RxEnvelope.fromPacketCompatibility(
        2,
        wide_target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 11 },
        &source_lease,
    );
    try std.testing.expectEqual(@as(u16, 0), wide_envelope.target_runtime_id);
    try std.testing.expectEqual(@as(u32, 0), wide_envelope.target_generation);
    try std.testing.expectEqual(@as(u32, 0x1_0000), wide_envelope.target_identity.?.slot);
    try std.testing.expectEqual(@as(u64, 0x1_0000_0000), wide_envelope.target_identity.?.generation);
    try wide_envelope.validateTypedBoundary(2, wide_target, 128);

    var wrong_state = source_lease;
    wrong_state.state = .protocol;
    try std.testing.expectError(error.InvalidLease, rx_envelope.RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 11 },
        &wrong_state,
    ));

    packet.lease_generation = 0;
    try std.testing.expectError(error.StaleGeneration, rx_envelope.RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 11 },
        &source_lease,
    ));
}

test "lease_accounting: TX envelope rejects stale lease before AppRuntimeIo adopt" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 4;
    packet.data_len = 12;
    packet.lease_queue = 2;
    packet.lease_generation = 2;
    packet.lease_id = 4;

    const buffer = try identity.ObjectIdentity.init(.buffer, packetId(&packet), 2);
    const queue = try identity.ObjectIdentity.init(.physical_queue, 2, 9);
    var completion_token = lease_state.CompletionToken.init();
    var envelope = tx_envelope.TxEnvelope{
        .descriptor = .{ .queue_id = 2, .buffer_id = packetId(&packet), .offset = 4, .length = 12, .flow_hash = 3, .timestamp_ns = 4, .generation = 2, .lease_id = 4 },
        .packet = &packet,
        .source_queue_id = 2,
        .lease = .{ .buffer_id = packetId(&packet), .generation = 2, .lease_id = 4, .owner = .tx, .owner_queue = 2 },
        .buffer_identity = buffer,
        .physical_queue_identity = queue,
        .typed_lease = .{ .identity = buffer, .physical_queue = queue, .logical_owner = queue, .lease_id = 4, .state = .tx, .offset = 4, .length = 12, .completion_token = &completion_token },
    };
    envelope.typed_lease.?.state = .completion;
    try std.testing.expectError(error.InvalidLease, envelope.validateTypedBoundary(2, 2048));
}

test "lease_accounting: typed lease rollback and completion require the current owner token" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 2, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 19, 4);
    var completion_token = lease_state.CompletionToken.init();
    var lease = lease_state.BufferLease.init(buffer, queue, queue, 0, 8, &completion_token);

    try lease.transition(queue, .free, .rx);
    try lease.transition(queue, .rx, .protocol);
    try lease.transition(queue, .protocol, .tx);
    const tx_id = lease.lease_id;
    try lease.rollbackToProtocol(queue, tx_id);
    try std.testing.expectEqual(lease_state.LeaseState.protocol, lease.state);
    try std.testing.expectError(error.InvalidLeaseId, lease.rollbackToProtocol(queue, tx_id));

    try lease.transition(queue, .protocol, .tx);
    try lease.transition(queue, .tx, .completion);
    const completion_id = lease.lease_id;
    try lease.completeToFree(queue, completion_id);
    try std.testing.expectEqual(lease_state.LeaseState.free, lease.state);
    try std.testing.expectError(error.DuplicateCompletion, lease.completeToFree(queue, completion_id));
}

test "lease_accounting: TX envelope marks a typed AppRuntimeIo adoption without changing physical identity" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 4;
    packet.data_len = 12;
    packet.lease_queue = 4;
    packet.lease_generation = 2;
    packet.lease_id = 6;

    const buffer = try identity.ObjectIdentity.init(.buffer, packetId(&packet), 2);
    const source = try identity.ObjectIdentity.init(.physical_queue, 4, 9);
    const target = try identity.ObjectIdentity.init(.physical_queue, 8, 3);
    var completion_token = lease_state.CompletionToken.init();
    var envelope = tx_envelope.TxEnvelope{
        .descriptor = .{ .queue_id = 8, .buffer_id = packetId(&packet), .offset = 4, .length = 12, .flow_hash = 0, .timestamp_ns = 0, .generation = 2, .lease_id = 6 },
        .packet = &packet,
        .source_queue_id = 4,
        .lease = .{ .buffer_id = packetId(&packet), .generation = 2, .lease_id = 6, .owner = .tx, .owner_queue = 4 },
        .buffer_identity = buffer,
        .physical_queue_identity = source,
        .typed_lease = .{ .identity = buffer, .physical_queue = source, .logical_owner = source, .lease_id = 6, .state = .tx, .offset = 4, .length = 12, .completion_token = &completion_token },
    };

    try envelope.markAdopted(target);
    try envelope.validateTypedBoundary(8, 128);
    try std.testing.expectEqual(target, envelope.typed_lease.?.logical_owner);
    try std.testing.expectEqual(source, envelope.typed_lease.?.physical_queue);
}
