//! app_io_lane_test.zig - AppIoLane 单元测试
const std = @import("std");
const zlink = @import("zlink");
const descriptor = @import("../dispatch/descriptor_dispatch.zig");
const flow = @import("../dispatch/flow_scheduler.zig");
const lease_mod = @import("../io/buffer_lease.zig");
const typed_lease = @import("../io/lease_state.zig");
const typed_identity = @import("../runtime/core/object_identity.zig");
const tx_envelope = @import("../io/tx_envelope.zig");
const rx_envelope = @import("../io/rx_envelope.zig");
const rx_owner_command = @import("../runtime/datapath/rx_owner_command.zig");
const detached_tx_ledger = @import("../io/detached_tx_ledger.zig");
const detached_reclaim = @import("../runtime/datapath/detached_reclaim_directory.zig");
const binding = @import("../runtime/core/binding_snapshot.zig");
const app_io_lane = @import("../runtime/app/app_io_lane.zig");
const AppIoLane = app_io_lane.AppIoLane;
const PhysicalRxCallbackBridge = app_io_lane.PhysicalRxCallbackBridge;
const physicalRxCallbackRegistrationMarker = app_io_lane.physicalRxCallbackRegistrationMarker;

test "app_io_lane: AppRuntime IO lane routes flow and bounds ingress" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(2, 99);
    const item = descriptor.PacketDescriptor{
        .queue_id = 2,
        .buffer_id = 10,
        .offset = 0,
        .length = 64,
        .flow_hash = 123,
        .timestamp_ns = 1,
    };
    _ = try runtime.submit(99, item, 4);
    _ = try runtime.submit(99, item, 4);
    try std.testing.expectEqual(@as(usize, 2), runtime.ingress.depth());
    try std.testing.expect((try runtime.pop(99)).?.flow_hash == 123);
}

test "app_io_lane: AppRuntime IO lane releases admitted buffer lease" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(2, 99);
    const item = descriptor.PacketDescriptor{
        .queue_id = 2,
        .buffer_id = 10,
        .offset = 0,
        .length = 64,
        .flow_hash = 123,
        .timestamp_ns = 1,
    };
    _ = try runtime.admit(99, item, 1);
    _ = try runtime.pop(99);
    try runtime.releaseBuffer(99, 10);
    _ = try runtime.admit(99, item, 1);
}

test "app_io_lane: AppRuntime IO lane admits PacketBuf and synchronizes RX metadata" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(2, 99);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.owner_core = 17;
    packet.data_off = 8;
    packet.data_len = 32;
    packet.lease_queue = 2;
    packet.lease_generation = 41;
    packet.lease_id = 73;
    const item = descriptor.PacketDescriptor{
        .queue_id = 2,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 123,
        .timestamp_ns = 1,
    };

    _ = try runtime.admitPacket(99, item, &packet, 1);
    const admitted = (try runtime.pop(99)).?;
    try std.testing.expectEqual(@as(u16, 17), packet.owner_core);
    try std.testing.expectEqual(@as(u16, 2), packet.lease_queue);
    try std.testing.expectEqual(admitted.generation, packet.lease_generation);
    try std.testing.expectEqual(admitted.lease_id, packet.lease_id);
    try std.testing.expectEqual(item.buffer_id, admitted.buffer_id);
    const envelope = try runtime.detachRxLease(99, &packet, 6, 3);
    try std.testing.expect(envelope.valid(2, 6, 3));
}

test "app_io_lane: AppRuntime IO lane rejects mismatched PacketBuf admission" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(2, 99);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 4;
    packet.data_len = 16;
    packet.lease_queue = 2;
    packet.lease_generation = 7;
    packet.lease_id = 8;
    const old_generation = packet.lease_generation;
    const item = descriptor.PacketDescriptor{
        .queue_id = 2,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 5,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 1,
    };

    try std.testing.expectError(error.InvalidDescriptor, runtime.admitPacket(99, item, &packet, 1));
    try std.testing.expectEqual(old_generation, packet.lease_generation);
    try std.testing.expectEqual(@as(usize, 0), runtime.ingress.depth());
}

test "app_io_lane: AppRuntime IO lane preserves rearmed physical RX callback after wrapper return" {
    const TestState = struct {
        bridge: PhysicalRxCallbackBridge,
        calls: usize = 0,
    };
    const TestFns = struct {
        fn wrapperBegin(_: *zlink.buffer.PacketBuf, _: *anyopaque) bool {
            return true;
        }

        fn callback(packet: *zlink.buffer.PacketBuf) void {
            // 模拟 QueueOwner 在兼容包装器返回时
            // 重新装载同一回调。
            packet.free_cb = callback;
            packet.completion_cb = physicalRxCallbackRegistrationMarker;
        }

        fn wrapperDone(packet: *zlink.buffer.PacketBuf, ctx: *anyopaque) void {
            const state: *TestState = @ptrCast(@alignCast(ctx));
            state.calls += 1;
            packet.completion_cb = physicalRxCallbackRegistrationMarker;
        }
    };

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    var state: TestState = .{
        .bridge = .{
            .wrapper_begin = TestFns.wrapperBegin,
            .wrapper_done = TestFns.wrapperDone,
        },
    };
    packet.free_cb = TestFns.callback;
    packet.free_ctx = @ptrCast(&state);
    packet.completion_cb = physicalRxCallbackRegistrationMarker;

    AppIoLane.reclaimPhysicalPacket(&packet);

    try std.testing.expectEqual(@as(usize, 1), state.calls);
    try std.testing.expect(packet.free_cb == TestFns.callback);
    try std.testing.expectEqual(@as(?*anyopaque, @ptrCast(&state)), packet.free_ctx);
    try std.testing.expect(packet.completion_cb == physicalRxCallbackRegistrationMarker);
}

test "app_io_lane: AppRuntime IO lane preserves generic callback reinstalled by callback" {
    const TestState = struct {
        original_calls: usize = 0,
    };
    const TestFns = struct {
        fn replacement(_: *zlink.buffer.PacketBuf) void {}

        fn original(packet: *zlink.buffer.PacketBuf) void {
            const state: *TestState = @ptrCast(@alignCast(packet.free_ctx.?));
            state.original_calls += 1;
            // 回调可能在运行期间发布替换条目。兼容
            // 包装器不得在其回调后的清理中擦除
            // 新安装的 free_cb。
            packet.free_cb = replacement;
        }
    };

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    var state = TestState{};
    packet.free_cb = TestFns.original;
    packet.free_ctx = @ptrCast(&state);

    AppIoLane.reclaimPhysicalPacket(&packet);

    try std.testing.expectEqual(@as(usize, 1), state.original_calls);
    try std.testing.expect(packet.free_cb == TestFns.replacement);
    try std.testing.expectEqual(@as(?*anyopaque, null), packet.free_ctx);
    try std.testing.expectEqual(@as(?*const fn (*zlink.buffer.PacketBuf) void, null), packet.completion_cb);
}

test "app_io_lane: AppRuntime IO lane rolls back PacketBuf admission on full lane" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(2, 99);
    const filler = descriptor.PacketDescriptor{ .queue_id = 2, .buffer_id = 900, .offset = 0, .length = 1, .flow_hash = 1, .timestamp_ns = 1 };
    for (0..AppIoLane.LaneCapacity) |_| try std.testing.expect(runtime.ingress.push(filler));
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 3;
    packet.data_len = 12;
    packet.lease_queue = 2;
    packet.lease_generation = 9;
    packet.lease_id = 10;
    const old_queue = packet.lease_queue;
    const old_generation = packet.lease_generation;
    const old_lease_id = packet.lease_id;
    const item = descriptor.PacketDescriptor{ .queue_id = 2, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = packet.data_off, .length = packet.data_len, .flow_hash = 1, .timestamp_ns = 1 };

    try std.testing.expectError(error.QueueFull, runtime.admitPacket(99, item, &packet, 1));
    try std.testing.expectEqual(old_queue, packet.lease_queue);
    try std.testing.expectEqual(old_generation, packet.lease_generation);
    try std.testing.expectEqual(old_lease_id, packet.lease_id);
    try std.testing.expect(!runtime.leases[0].used);
}

test "app_io_lane: AppRuntime IO lane preserves TX descriptor metadata" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(2, 99);
    const item = descriptor.PacketDescriptor{
        .queue_id = 2,
        .buffer_id = 44,
        .offset = 8,
        .length = 128,
        .flow_hash = 7,
        .timestamp_ns = 9,
        .generation = 3,
        .lease_id = 4,
    };
    try runtime.enqueueTx(99, item);
    const received = (try runtime.dequeueTx(99)).?;
    try std.testing.expectEqual(item.buffer_id, received.buffer_id);
    try std.testing.expectEqual(item.generation, received.generation);
    try std.testing.expectEqual(item.lease_id, received.lease_id);
}

test "app_io_lane: AppRuntime IO lane transfers TX lease through completion" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(1, 11);
    try target.initInPlace(2, 22);
    const rx_item = descriptor.PacketDescriptor{ .queue_id = 1, .buffer_id = 44, .offset = 8, .length = 128, .flow_hash = 7, .timestamp_ns = 9 };
    _ = try source.admit(11, rx_item, 1);
    const protocol_item = (try source.pop(11)).?;
    const lease = try source.detachTxLease(11, protocol_item);
    var tx_item = protocol_item;
    tx_item.queue_id = 2;
    tx_item.lease_id = lease.lease_id;
    tx_item.generation = lease.generation;
    try target.adoptTxLease(22, tx_item, lease);
    const target_slot = target.leaseSlotById(tx_item.buffer_id) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 2), target_slot.lease.owner_queue);
    tx_item.lease_id = try target.markTxCompletion(22, tx_item);
    try target.completeTx(22, tx_item);
}

test "app_io_lane: AppRuntime IO typed TX reclaim preserves nonzero PacketBuf descriptor" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(30, 300);
    try target.initInPlace(31, 310);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 12;
    packet.data_len = 36;
    packet.owner_core = 31;
    packet.lease_queue = 30;
    const item = descriptor.PacketDescriptor{
        .queue_id = 30,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 77,
        .timestamp_ns = 88,
    };
    _ = try source.admitPacket(300, item, &packet, 1);
    const protocol_item = (try source.pop(300)).?;
    var envelope = try source.detachTxEnvelopeForPhysicalQueue(
        300,
        protocol_item,
        &packet,
        target.queueIdentity(),
    );
    try std.testing.expectEqual(@as(u32, 12), envelope.descriptor.offset);
    try std.testing.expectEqual(@as(u32, 36), envelope.descriptor.length);
    try std.testing.expectEqual(@as(u32, 31), envelope.physical_queue_identity.?.slot);
    envelope.descriptor.queue_id = 31;
    try target.adoptTxEnvelope(310, &envelope);
    try target.completeTxPacket(310, &packet);
    try std.testing.expect(source.leaseSlotById(protocol_item.buffer_id) == null);
    try std.testing.expect(target.leaseSlotById(protocol_item.buffer_id) == null);
    try std.testing.expectError(error.UnknownBuffer, target.completeTxPacket(310, &packet));
}

test "app_io_lane: AppRuntime IO typed TX adoption full target rolls source back" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(32, 320);
    try target.initInPlace(33, 330);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 24;
    packet.owner_core = 33;
    packet.lease_queue = 32;
    const item = descriptor.PacketDescriptor{
        .queue_id = 32,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 2,
    };
    _ = try source.admitPacket(320, item, &packet, 1);
    const protocol_item = (try source.pop(320)).?;
    const target_buffer_id = protocol_item.buffer_id;
    try target.ensureProtocolLease(330, target_buffer_id);
    var envelope = try source.detachTxEnvelopeForPhysicalQueue(320, protocol_item, &packet, target.queueIdentity());
    const detached_item = envelope.descriptor;
    envelope.descriptor.queue_id = 33;
    try std.testing.expectError(error.InvalidTransition, target.adoptTxEnvelope(330, &envelope));
    try std.testing.expect(!envelope.adopted);
    try std.testing.expectEqual(@as(u16, 32), packet.lease_queue);
    try source.restoreDetachedTxLease(320, detached_item, &packet, envelope.lease);
    try std.testing.expect(source.leaseSlotById(target_buffer_id) != null);
    try source.completeTxPacket(320, &packet);
    try target.releaseBuffer(330, target_buffer_id);
}

test "app_io_lane: AppRuntime IO typed TX adoption invalid descriptor rolls source back" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(34, 340);
    try target.initInPlace(35, 350);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 16;
    packet.data_len = 20;
    packet.owner_core = 35;
    packet.lease_queue = 34;
    const item = descriptor.PacketDescriptor{
        .queue_id = 34,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 3,
        .timestamp_ns = 4,
    };
    _ = try source.admitPacket(340, item, &packet, 1);
    const protocol_item = (try source.pop(340)).?;
    var envelope = try source.detachTxEnvelopeForPhysicalQueue(340, protocol_item, &packet, target.queueIdentity());
    const detached_item = envelope.descriptor;
    envelope.descriptor.queue_id = 35;
    envelope.descriptor.length += 1;
    try std.testing.expectError(error.DescriptorMismatch, target.adoptTxEnvelope(350, &envelope));
    try std.testing.expect(!envelope.adopted);
    try std.testing.expectEqual(@as(u16, 34), packet.lease_queue);
    try source.restoreDetachedTxLease(340, detached_item, &packet, envelope.lease);
    try source.completeTxPacket(340, &packet);
    try std.testing.expect(source.leaseSlotById(protocol_item.buffer_id) == null);
}

test "app_io_lane: AppRuntime IO production copies share one completion token" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(14, 140);
    try target.initInPlace(15, 150);
    const item = descriptor.PacketDescriptor{ .queue_id = 14, .buffer_id = 144, .offset = 0, .length = 32, .flow_hash = 1, .timestamp_ns = 1 };
    _ = try source.admit(140, item, 1);
    const lease = try source.detachTxLease(140, (try source.pop(140)).?);
    var target_item = item;
    target_item.queue_id = 15;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLease(150, target_item, lease);
    target_item.lease_id = try target.markTxCompletion(150, target_item);
    const slot = target.leaseSlotById(target_item.buffer_id) orelse return error.TestUnexpectedResult;
    var copied = slot.lease;
    try copied.release(copied.lease_id);
    try target.completeTx(150, target_item);
    try std.testing.expect(target.leaseSlotById(target_item.buffer_id) == null);
}

test "app_io_lane: AppRuntime IO TX callback path completes a lease exactly once" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(20, 200);
    try target.initInPlace(21, 210);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 8;
    packet.data_len = 24;
    packet.owner_core = 20;
    packet.lease_queue = 20;
    const item = descriptor.PacketDescriptor{
        .queue_id = 20,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = 8,
        .length = 24,
        .flow_hash = 5,
        .timestamp_ns = 1,
    };
    _ = try source.admitPacket(200, item, &packet, 1);
    const lease = try source.detachTxLease(200, (try source.pop(200)).?);
    var target_item = item;
    target_item.queue_id = 21;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLeasePacket(210, target_item, &packet, lease);

    // 这是 AF_XDP free/CQ 和同步回退释放所使用的
    // 回调体。它执行 tx -> completion 以及单次 token 认领。
    try target.completeTxPacket(210, &packet);
    try std.testing.expect(target.leaseSlotById(target_item.buffer_id) == null);
    try std.testing.expectError(error.UnknownBuffer, target.completeTxPacket(210, &packet));
}
test "app_io_lane: AppRuntime IO TX packet adoption updates the target logical queue" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(16, 160);
    try target.initInPlace(17, 170);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 4;
    packet.data_len = 20;
    packet.owner_core = 16;
    packet.lease_queue = 16;
    const item = descriptor.PacketDescriptor{ .queue_id = 16, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 4, .length = 20, .flow_hash = 1, .timestamp_ns = 1 };
    _ = try source.admitPacket(160, item, &packet, 1);
    const lease = try source.detachTxLease(160, (try source.pop(160)).?);
    var target_item = item;
    target_item.queue_id = 17;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLeasePacket(170, target_item, &packet, lease);
    try std.testing.expectEqual(@as(u32, 17), @as(u32, packet.lease_queue));
    try std.testing.expectEqual(@as(u32, 17), (target.leaseSlotById(target_item.buffer_id) orelse return error.TestUnexpectedResult).lease.owner_queue);
}
test "app_io_lane: AppRuntime IO lane rejects completion on the source owner" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(8, 88);
    try target.initInPlace(9, 99);
    const item = descriptor.PacketDescriptor{ .queue_id = 8, .buffer_id = 90, .offset = 0, .length = 32, .flow_hash = 3, .timestamp_ns = 1 };
    _ = try source.admit(88, item, 1);
    const lease = try source.detachTxLease(88, (try source.pop(88)).?);
    var target_item = item;
    target_item.queue_id = 9;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLease(99, target_item, lease);
    try std.testing.expectError(error.UnknownBuffer, source.markTxCompletion(88, item));
    target_item.lease_id = try target.markTxCompletion(99, target_item);
    try target.completeTx(99, target_item);
}

test "app_io_lane: AppRuntime IO lane detaches generated TX descriptor with zero metadata" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(3, 33);
    const item = descriptor.PacketDescriptor{
        .queue_id = 3,
        .buffer_id = 55,
        .offset = 0,
        .length = 64,
        .flow_hash = 99,
        .timestamp_ns = 1,
    };
    _ = try runtime.admit(33, item, 1);
    const protocol_item = (try runtime.pop(33)).?;
    const lease = try runtime.detachTxLease(33, .{
        .queue_id = protocol_item.queue_id,
        .buffer_id = protocol_item.buffer_id,
        .offset = protocol_item.offset,
        .length = protocol_item.length,
        .flow_hash = protocol_item.flow_hash,
        .timestamp_ns = protocol_item.timestamp_ns,
    });
    try std.testing.expectEqual(lease_mod.Owner.tx, lease.owner);
}

test "app_io_lane: AppRuntime IO lane rejects replayed adopted TX lease" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(4, 44);
    try target.initInPlace(5, 55);
    const item = descriptor.PacketDescriptor{ .queue_id = 4, .buffer_id = 66, .offset = 0, .length = 32, .flow_hash = 1, .timestamp_ns = 1 };
    _ = try source.admit(44, item, 1);
    const lease = try source.detachTxLease(44, (try source.pop(44)).?);
    var target_item = item;
    target_item.queue_id = 5;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLease(55, target_item, lease);
    try std.testing.expectError(error.InvalidTransition, target.adoptTxLease(55, target_item, lease));
}

test "app_io_lane: AppRuntime IO lane rejects stale TX completion lease id" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(6, 66);
    try target.initInPlace(7, 77);
    const item = descriptor.PacketDescriptor{ .queue_id = 6, .buffer_id = 88, .offset = 0, .length = 32, .flow_hash = 2, .timestamp_ns = 1 };
    _ = try source.admit(66, item, 1);
    const lease = try source.detachTxLease(66, (try source.pop(66)).?);
    var target_item = item;
    target_item.queue_id = 7;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLease(77, target_item, lease);
    target_item.lease_id = try target.markTxCompletion(77, target_item);
    var stale_completion = target_item;
    stale_completion.lease_id -%= 1;
    try std.testing.expectError(error.StaleLease, target.completeTx(77, stale_completion));
    try target.completeTx(77, target_item);
}

test "app_io_lane: AppRuntime IO lane aborts adopted TX before completion" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(10, 110);
    try target.initInPlace(11, 111);
    const item = descriptor.PacketDescriptor{ .queue_id = 10, .buffer_id = 120, .offset = 0, .length = 32, .flow_hash = 4, .timestamp_ns = 1 };
    _ = try source.admit(110, item, 1);
    const lease = try source.detachTxLease(110, (try source.pop(110)).?);
    var target_item = item;
    target_item.queue_id = 11;
    target_item.generation = lease.generation;
    target_item.lease_id = lease.lease_id;
    try target.adoptTxLease(111, target_item, lease);
    try target.abortTx(111, target_item);
    try std.testing.expectError(error.UnknownBuffer, target.abortTx(111, target_item));
}

test "app_io_lane: AppRuntime IO lane recovers protocol and completion leases after Runtime crash" {
    var runtime: AppIoLane = undefined;
    try runtime.initInPlace(12, 120);
    const item = descriptor.PacketDescriptor{ .queue_id = 12, .buffer_id = 121, .offset = 0, .length = 32, .flow_hash = 4, .timestamp_ns = 1 };
    _ = try runtime.admit(120, item, 1);
    try std.testing.expectEqual(@as(usize, 1), try runtime.recoverAfterRuntimeCrash(120));
    try std.testing.expectEqual(@as(usize, 0), try runtime.recoverAfterRuntimeCrash(120));
    _ = try runtime.admit(120, item, 1);
}

test "app_io_lane: AppRuntime IO RX production rejects forged envelope without ledger authority" {
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initInPlace(18, 180);
    try target.initInPlace(19, 190);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 16;
    packet.owner_core = 18;
    packet.lease_queue = 18;
    const item = descriptor.PacketDescriptor{ .queue_id = 18, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 0, .length = 16, .flow_hash = 1, .timestamp_ns = 1 };
    _ = try source.admitPacket(180, item, &packet, 1);
    _ = try source.pop(180);
    const envelope = try source.detachRxLease(180, &packet, 19, 2);
    var forged = envelope;
    var fake_owner_cookie: u8 = 0;
    forged.ledger_owner_cookie = @as(*const anyopaque, @ptrCast(&fake_owner_cookie));
    try std.testing.expectError(error.InvalidDescriptor, target.adoptRxLeaseOnQueue(
        &source,
        190,
        &forged,
        19,
        try typed_identity.AppRuntimeHandle.init(19, 2),
    ));

    var fake_token = typed_lease.CompletionToken.init();
    forged = envelope;
    forged.lease.completion_token = &fake_token;
    forged.typed_lease.?.completion_token = &fake_token;
    try std.testing.expectError(error.InvalidDescriptor, target.adoptRxLeaseOnQueue(
        &source,
        190,
        &forged,
        19,
        try typed_identity.AppRuntimeHandle.init(19, 2),
    ));
    try source.abortRxHandoff(180, &envelope);
}

test "app_io_lane: AppRuntime IO lane binds completion tokens to its runtime authority" {
    var lane: AppIoLane = undefined;
    var other: AppIoLane = undefined;
    try lane.initInPlace(24, 240);
    try other.initInPlace(25, 250);

    var token = typed_lease.CompletionToken.init();
    try lane.bindCompletionToken(&token, 0x1234, 1);
    try lane.validateCompletionToken(&token, 0x1234, 1);
    try std.testing.expectError(error.InvalidLeaseToken, other.validateCompletionToken(&token, 0x1234, 1));
    try std.testing.expectError(error.InvalidLeaseToken, lane.validateCompletionToken(&token, 0x1234, 2));
    try std.testing.expectError(error.InvalidLeaseToken, lane.validateCompletionToken(&token, 0x1235, 1));
}

test "app_io_lane: AppRuntime IO RX copy completion terminates detached lease" {
    var source: AppIoLane = undefined;
    try source.initInPlace(20, 200);
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 16;
    packet.owner_core = 20;
    const item = descriptor.PacketDescriptor{
        .queue_id = 20,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 2,
        .timestamp_ns = 3,
    };
    _ = try source.admitPacket(200, item, &packet, 1);
    _ = try source.pop(200);
    const envelope = try source.detachRxLeaseWithMetadata(200, &packet, 4, 2, 2, 3);
    try source.completeRxCopy(200, &envelope);
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectError(error.StaleLease, source.completeRxCopy(200, &envelope));
}

test "app_io_lane: AppRuntime IO lane initializes on a small thread stack" {
    const Context = struct {
        ok: *bool,

        fn run(context: @This()) void {
            const runtime = std.heap.page_allocator.create(AppIoLane) catch return;
            defer std.heap.page_allocator.destroy(runtime);
            runtime.initInPlace(31, 310) catch return;
            context.ok.* = runtime.isLive() and runtime.ownerId() == 310;
        }
    };

    var ok = false;
    var thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, Context.run, .{Context{ .ok = &ok }});
    thread.join();
    try std.testing.expect(ok);
}

test "app_io_lane: AppRuntime IO lane starts unbound and rotates binding capability on rebind" {
    const handle = try typed_identity.AppRuntimeHandle.init(91, 7);
    var lane: AppIoLane = undefined;
    try lane.initWithRuntime(handle, std.math.maxInt(u32), 0);
    try std.testing.expect(!lane.isLive());
    try std.testing.expectEqual(@as(u64, 0), lane.bindingEpoch());
    try std.testing.expectError(error.NotOwner, lane.noteRx(0));

    try lane.bindBackendQueueWithAffinity(4, 0, .{
        .owner_cpu = 3,
        .runtime_cpu = 3,
        .co_located = true,
        .numa_local = true,
    });
    const first = lane.bindingSnapshot().?;
    try std.testing.expect(lane.isLive());
    try std.testing.expect(first.affinity.direct());

    try lane.bindBackendQueueWithAffinity(4, 0, .{
        .owner_cpu = 3,
        .runtime_cpu = 5,
        .co_located = false,
        .numa_local = false,
    });
    const second = lane.bindingSnapshot().?;
    try std.testing.expectEqual(@as(u64, first.capability.binding_epoch + 1), second.capability.binding_epoch);
    try std.testing.expect(first.capability.token != second.capability.token);
    try std.testing.expect(!second.affinity.direct());
    try lane.close(0);
    try std.testing.expect(!lane.isLive());
}

test "app_io_lane: AppRuntime IO lane registry activity blocks source rebind" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 1);
    defer registry.deinit() catch unreachable;
    const runtime_handle = try typed_identity.AppRuntimeHandle.init(92, 8);
    var lane: AppIoLane = undefined;
    try lane.initWithRuntimeAndDetachedRegistry(runtime_handle, 5, 0, &registry);
    const source_binding = lane.detachedSourceBinding() orelse return error.TestUnexpectedResult;
    const metadata = detached_tx_ledger.DetachedTxWitnessMetadata{
        .source_binding = source_binding,
        .app_runtime = source_binding.app_runtime,
        .binding_capability = source_binding.binding_capability,
        .physical_queue = source_binding.physical_queue,
        .buffer_identity = .{ .domain = .buffer, .slot = 77, .generation = 3 },
        .buffer_generation = 3,
        .lease_id = 9,
        .offset = 0,
        .length = 16,
        .packet_buf_reclaim_ticket = 77,
        .completion_incarnation = 0x9000,
    };
    const handle = try registry.reserve(metadata);
    try std.testing.expectError(error.RebindBusy, lane.bindBackendQueue(6, 0));
    try registry.abortReserved(handle);
    const receipt = try registry.claimTerminal(handle, .abort, null);
    _ = try registry.beginPhysicalReclaim(receipt);
    try registry.ownerActionDone(receipt);
    try registry.finishTerminal(receipt);
    try lane.bindBackendQueue(6, 0);
}

test "app_io_lane: AppRuntime IO registry detach transfers source token and completes target" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 4);
    defer registry.deinit() catch unreachable;
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(101, 1), 30, 300, &registry);
    try target.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(102, 1), 31, 310, &registry);

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 24;
    packet.owner_core = 31;
    packet.lease_queue = 30;
    const item = descriptor.PacketDescriptor{
        .queue_id = 30,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 2,
    };
    _ = try source.admitPacket(300, item, &packet, 1);
    const protocol_item = (try source.pop(300)).?;
    const source_lease = (source.leaseSlotById(protocol_item.buffer_id) orelse return error.TestUnexpectedResult).lease;
    var envelope = try source.detachTxEnvelopeForPhysicalQueue(300, protocol_item, &packet, target.queueIdentity());
    const handle = envelope.detachedHandle() orelse return error.TestUnexpectedResult;
    const metadata = (try handle.snapshot()).metadata;
    try std.testing.expect(envelope.lease.completion_token == null);
    try std.testing.expect(envelope.lease.completion_claim == null);
    try std.testing.expect(envelope.lease.completion_authority == null);
    try std.testing.expect(envelope.lease.completion_relinquished);
    try std.testing.expect(source_lease.completion_incarnation != 0);
    try std.testing.expectEqual(source_lease.completion_incarnation, envelope.lease.completion_incarnation);
    try std.testing.expectEqual(metadata.completion_incarnation, envelope.lease.completion_incarnation);
    var expected = source_lease.snapshot();
    expected.owner = .tx;
    expected.lease_id +%= 1;
    try std.testing.expectEqualDeep(expected, envelope.lease.snapshot());
    try std.testing.expectEqual(source_lease.physical_owner_core, envelope.lease.physical_owner_core);
    try std.testing.expectEqual(source_lease.physical_owner_core, packet.owner_core);

    const typed = envelope.typed_lease orelse return error.TestUnexpectedResult;
    try std.testing.expect(typed.completion_token == null);
    try std.testing.expect(typed.completion_claim == null);
    try std.testing.expect(typed.completion_authority == null);
    try std.testing.expect(typed.completion_relinquished);
    try std.testing.expectEqual(metadata.completion_incarnation, typed.completion_incarnation);
    try std.testing.expect(typed.identity.same(try typed_identity.ObjectIdentity.init(.buffer, expected.buffer_id, expected.generation)));
    try std.testing.expect(typed.physical_queue.same(target.queueIdentity()));
    try std.testing.expect(typed.logical_owner.same(source.queueIdentity()));
    try std.testing.expectEqual(expected.lease_id, typed.lease_id);
    try std.testing.expectEqual(typed_lease.LeaseState.tx, typed.state);
    try std.testing.expectEqual(protocol_item.offset, typed.offset);
    try std.testing.expectEqual(protocol_item.length, typed.length);
    try std.testing.expectEqual(@as(usize, 1), registry.activeCount());
    envelope.descriptor.queue_id = 31;
    try target.adoptTxEnvelope(310, &envelope);
    try std.testing.expect(envelope.adopted);
    try target.completeTxPacket(310, &packet);
    try std.testing.expectEqual(@as(usize, 0), registry.activeCount());
    try std.testing.expect(source.leaseSlotById(protocol_item.buffer_id) == null);
    try std.testing.expect(target.leaseSlotById(protocol_item.buffer_id) == null);
}

test "app_io_lane: AppRuntime IO QueueOwner terminal completion separates logical and physical reclaim" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 2);
    defer registry.deinit() catch unreachable;
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(106, 1), 36, 360, &registry);
    try target.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(107, 1), 37, 370, &registry);

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 24;
    packet.owner_core = 37;
    packet.lease_queue = 36;
    const item = descriptor.PacketDescriptor{
        .queue_id = 36,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 1,
        .timestamp_ns = 2,
    };
    _ = try source.admitPacket(360, item, &packet, 1);
    var envelope = try source.detachTxEnvelopeForPhysicalQueue(360, (try source.pop(360)).?, &packet, target.queueIdentity());
    const handle = envelope.detachedHandle() orelse return error.TestUnexpectedResult;
    envelope.descriptor.queue_id = 37;
    try target.adoptTxEnvelope(370, &envelope);

    var witness = try registry.witness(handle);
    try witness.inFlight();
    try witness.completing();
    const receipt = try registry.claimTerminal(handle, .completion, packet.lease_id);
    try target.completeDetachedTerminal(370, handle, receipt, &packet);
    try std.testing.expect(target.leaseSlotById(item.buffer_id) == null);
    try std.testing.expect(try registry.beginPhysicalReclaim(receipt));
    _ = try registry.beginPhysicalReclaim(receipt);
    try registry.ownerActionDone(receipt);
    try registry.finishTerminal(receipt);
    try std.testing.expectEqual(@as(usize, 0), registry.activeCount());
}

test "app_io_lane: AppRuntime IO QueueOwner terminal abort releases target before reclaim" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 2);
    defer registry.deinit() catch unreachable;
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(108, 1), 38, 380, &registry);
    try target.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(109, 1), 39, 390, &registry);

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 4;
    packet.data_len = 20;
    packet.owner_core = 39;
    packet.lease_queue = 38;
    const item = descriptor.PacketDescriptor{
        .queue_id = 38,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 3,
        .timestamp_ns = 4,
    };
    _ = try source.admitPacket(380, item, &packet, 1);
    var envelope = try source.detachTxEnvelopeForPhysicalQueue(380, (try source.pop(380)).?, &packet, target.queueIdentity());
    const handle = envelope.detachedHandle() orelse return error.TestUnexpectedResult;
    envelope.descriptor.queue_id = 39;
    try target.adoptTxEnvelope(390, &envelope);

    var witness = try registry.witness(handle);
    try witness.abort();
    const receipt = try registry.claimTerminal(handle, .abort, null);
    try target.abortDetachedTerminal(390, handle, receipt, &packet);
    try std.testing.expect(target.leaseSlotById(item.buffer_id) == null);
    try std.testing.expect(try registry.beginPhysicalReclaim(receipt));
    _ = try registry.beginPhysicalReclaim(receipt);
    try registry.ownerActionDone(receipt);
    try registry.finishTerminal(receipt);
    try std.testing.expectEqual(@as(usize, 0), registry.activeCount());
}
test "app_io_lane: AppRuntime IO source rollback restores and releases source owner" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 1);
    defer registry.deinit() catch unreachable;
    var source: AppIoLane = undefined;
    try source.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(110, 1), 40, 400, &registry);

    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 64;
    packet.data_off = 4;
    packet.data_len = 16;
    packet.owner_core = 40;
    packet.lease_queue = 40;
    const item = descriptor.PacketDescriptor{
        .queue_id = 40,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 0,
        .timestamp_ns = 0,
    };
    _ = try source.admitPacket(400, item, &packet, 1);
    const protocol_item = (try source.pop(400)).?;
    const envelope = try source.detachTxEnvelopeForPhysicalQueue(400, protocol_item, &packet, source.queueIdentity());
    const handle = envelope.detachedHandle() orelse return error.TestUnexpectedResult;
    var witness = try registry.witness(handle);
    try witness.rollback();
    const receipt = try registry.claimTerminal(handle, .rollback, null);

    try source.rollbackDetachedTerminal(400, handle, receipt, &packet);
    try std.testing.expect(source.leaseSlotById(protocol_item.buffer_id) == null);
    try std.testing.expect(source.detachedHandleForBuffer(protocol_item.buffer_id) == null);
    _ = try registry.beginPhysicalReclaim(receipt);
    try registry.ownerActionDone(receipt);
    try registry.finishTerminal(receipt);
    try std.testing.expectEqual(@as(usize, 0), registry.activeCount());
}

test "app_io_lane: AppRuntime IO registry construction failure terminalizes detached record" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 1);
    defer registry.deinit() catch unreachable;
    var source: AppIoLane = undefined;
    try source.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(105, 1), 34, 340, &registry);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 16;
    packet.owner_core = 34;
    packet.lease_queue = 34;
    const item = descriptor.PacketDescriptor{
        .queue_id = 34,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 0,
        .timestamp_ns = 0,
    };
    _ = try source.admitPacket(340, item, &packet, 1);
    const protocol_item = (try source.pop(340)).?;
    const invalid_physical = try typed_identity.ObjectIdentity.init(.buffer, 999, 1);
    try std.testing.expectError(
        error.InvalidLease,
        source.detachTxEnvelopeForPhysicalQueue(340, protocol_item, &packet, invalid_physical),
    );
    try std.testing.expectEqual(@as(usize, 0), registry.activeCount());
    try std.testing.expect(source.leaseSlotById(protocol_item.buffer_id) == null);
}

test "app_io_lane: AppRuntime IO registry rejects legacy detached adoption" {
    var registry = try detached_tx_ledger.DetachedTxLedger.init(std.testing.allocator, 2);
    defer registry.deinit() catch unreachable;
    var source: AppIoLane = undefined;
    var target: AppIoLane = undefined;
    try source.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(103, 1), 32, 320, &registry);
    try target.initWithRuntimeAndDetachedRegistry(try typed_identity.AppRuntimeHandle.init(104, 1), 33, 330, &registry);
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = 16;
    packet.owner_core = 33;
    packet.lease_queue = 32;
    const item = descriptor.PacketDescriptor{
        .queue_id = 32,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 0,
        .timestamp_ns = 0,
    };
    _ = try source.admitPacket(320, item, &packet, 1);
    const protocol_item = (try source.pop(320)).?;
    var projection = (source.leaseSlotById(protocol_item.buffer_id) orelse return error.TestUnexpectedResult).lease;
    const lease = try source.detachTxLeaseWithPacketForPhysicalQueue(320, protocol_item, &packet, target.queueIdentity());
    const handle = source.detachedHandleForBuffer(protocol_item.buffer_id) orelse return error.TestUnexpectedResult;
    const metadata = (try handle.snapshot()).metadata;
    try std.testing.expect(lease.completion_token == null);
    try std.testing.expect(lease.completion_claim == null);
    try std.testing.expect(lease.completion_authority == null);
    try std.testing.expect(lease.completion_relinquished);
    try std.testing.expect(projection.completion_incarnation != 0);
    try std.testing.expectEqual(projection.completion_incarnation, lease.completion_incarnation);
    try std.testing.expectEqual(metadata.completion_incarnation, lease.completion_incarnation);
    projection.owner = .tx;
    projection.lease_id +%= 1;
    try std.testing.expectEqualDeep(projection.snapshot(), lease.snapshot());
    try std.testing.expectEqual(projection.physical_owner_core, lease.physical_owner_core);

    // 用仍带来源 token 的副本物化信封，独立覆盖 registry 投影清理入口。
    try std.testing.expect(projection.completion_token != null);
    var detached_item = protocol_item;
    detached_item.generation = lease.generation;
    detached_item.lease_id = lease.lease_id;
    packet.lease_queue = @intCast(lease.owner_queue);
    packet.lease_generation = lease.generation;
    packet.lease_id = lease.lease_id;
    var envelope = try source.txEnvelopeFromLeaseForPhysicalQueue(detached_item, &packet, projection, target.queueIdentity());
    try std.testing.expect(envelope.detachedHandle() != null);
    try std.testing.expectEqualDeep(lease, envelope.lease);
    envelope.descriptor.queue_id = 33;
    try std.testing.expectError(error.InvalidTransition, target.adoptTxLease(330, envelope.descriptor, envelope.lease));
    _ = try target.abortDetachedRecord(330, handle);
}
