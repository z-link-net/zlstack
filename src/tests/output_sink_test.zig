//! 从 runtime/output_sink.zig 迁出的测试（批次 1 测试外迁）。
//! 20 行断言已从 `@import("std").testing.X(...)` 规范化为
//! `std.testing.X(...)`，使用下方声明的 `std` 导入；没有改变测试逻辑、
//! 夹具或预期。下方 9 个别名使每个生产
//! 引用都保持非限定形式，使这次迁移读起来如同行移动。
const std = @import("std");
const zlink = @import("zlink");
const descriptor_dispatch = @import("../dispatch/descriptor_dispatch.zig");
const buffer_lease = @import("../io/buffer_lease.zig");
const output_sink = @import("../runtime/datapath/output_sink.zig");

const PacketBuf = output_sink.PacketBuf;
const DescriptorLeaseOutput = output_sink.DescriptorLeaseOutput;
const DescriptorOfferResult = output_sink.DescriptorOfferResult;
const DescriptorConsumerRegistry = output_sink.DescriptorConsumerRegistry;
const WireLeaseLookup = output_sink.WireLeaseLookup;
const DescriptorLeaseOutputSink = output_sink.DescriptorLeaseOutputSink;
const DescriptorLeaseOutputAdapter = output_sink.DescriptorLeaseOutputAdapter;
const CompletionSink = output_sink.CompletionSink;
const TxOutputSink = output_sink.TxOutputSink;

test "output_sink: completion sink passes shard id to fake sink" {
    const Fake = struct {
        shard_idx: u16 = 0,

        fn flush(ctx: ?*anyopaque, shard_idx: u16) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.shard_idx = shard_idx;
        }
    };

    var fake = Fake{};
    const sink = CompletionSink{ .ctx = &fake, .flushShardFn = Fake.flush };
    sink.flushShard(37);

    try std.testing.expectEqual(@as(u16, 37), fake.shard_idx);
}

test "output_sink: tx output sink passes queue and packet count and supports partial send" {
    const Fake = struct {
        queue_id: u32 = 0,
        packet_count: usize = 0,

        fn send(ctx: ?*anyopaque, queue_id: u32, packets: []const *PacketBuf) usize {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.queue_id = queue_id;
            self.packet_count = packets.len;
            return packets.len - 1;
        }
    };

    var bytes: [3][64]u8 = undefined;
    var packet_storage: [3]zlink.buffer.PacketBuf = undefined;
    for (&packet_storage, 0..) |*packet, index| packet.* = zlink.buffer.PacketBuf.init(&bytes[index]);
    const packets = [_]*zlink.buffer.PacketBuf{ &packet_storage[0], &packet_storage[1], &packet_storage[2] };

    var fake = Fake{};
    const sink = TxOutputSink{ .ctx = &fake, .sendFn = Fake.send };
    const sent = sink.send(11, packets[0..]);

    try std.testing.expectEqual(@as(u32, 11), fake.queue_id);
    try std.testing.expectEqual(@as(usize, 3), fake.packet_count);
    try std.testing.expectEqual(@as(usize, 2), sent);
}

test "output_sink: tx output sink kick is optional and receives queue id" {
    const Fake = struct {
        kick_count: usize = 0,
        queue_id: u32 = 0,

        fn send(_: ?*anyopaque, _: u32, _: []const *PacketBuf) usize {
            return 0;
        }

        fn kick(ctx: ?*anyopaque, queue_id: u32) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.kick_count += 1;
            self.queue_id = queue_id;
        }
    };

    var fake = Fake{};
    const with_kick = TxOutputSink{ .ctx = &fake, .sendFn = Fake.send, .kickFn = Fake.kick };
    with_kick.kick(23);

    const without_kick = TxOutputSink{ .ctx = &fake, .sendFn = Fake.send };
    without_kick.kick(99);

    try std.testing.expectEqual(@as(usize, 1), fake.kick_count);
    try std.testing.expectEqual(@as(u32, 23), fake.queue_id);
}

test "output_sink: descriptor lease output retry preserves descriptor and lease identity" {
    const Fake = struct {
        offered: ?DescriptorLeaseOutput = null,

        fn offer(ctx: ?*anyopaque, output: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.offered = output;
            return .retry;
        }
    };

    var lease = buffer_lease.BufferLease.init(41);
    lease.owner = .protocol;
    lease.owner_queue = 3;
    const descriptor = descriptor_dispatch.PacketDescriptor{
        .queue_id = 3,
        .buffer_id = lease.buffer_id,
        .offset = 8,
        .length = 64,
        .flow_hash = 99,
        .timestamp_ns = 100,
        .generation = lease.generation,
        .lease_id = lease.lease_id,
    };
    const output = DescriptorLeaseOutput{ .descriptor = descriptor, .lease = &lease, .lease_id = lease.lease_id };
    var fake = Fake{};
    const sink = DescriptorLeaseOutputSink{ .ctx = &fake, .offerFn = Fake.offer };

    try std.testing.expectEqual(DescriptorOfferResult.retry, sink.offer(output));
    try std.testing.expect(fake.offered.?.lease == &lease);
    try std.testing.expectEqual(descriptor, fake.offered.?.descriptor);
    try std.testing.expectEqual(output.lease_id, fake.offered.?.lease_id);
}

test "output_sink: descriptor lease output sink preserves accepted and rejected outcomes" {
    const Fake = struct {
        result: DescriptorOfferResult,

        fn offer(ctx: ?*anyopaque, _: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            return self.result;
        }
    };

    var lease = buffer_lease.BufferLease.init(42);
    lease.owner = .protocol;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 1, .buffer_id = lease.buffer_id, .offset = 0, .length = 1, .flow_hash = 0, .timestamp_ns = 0 },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var fake = Fake{ .result = .accepted };
    const sink = DescriptorLeaseOutputSink{ .ctx = &fake, .offerFn = Fake.offer };
    try std.testing.expectEqual(DescriptorOfferResult.accepted, sink.offer(output));
    fake.result = .rejected;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, sink.offer(output));
}

test "output_sink: descriptor lease output adapter validates identity before consuming" {
    const Fake = struct {
        consumed: usize = 0,

        fn consume(ctx: ?*anyopaque, _: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.consumed += 1;
            return .accepted;
        }
    };

    var lease = buffer_lease.BufferLease.init(43);
    lease.owner = .protocol;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 7, .buffer_id = 43, .offset = 4, .length = 8, .flow_hash = 0, .timestamp_ns = 0, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var fake = Fake{};
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 7, .buffer_bytes = 64, .consumer = .{ .ctx = &fake, .offerFn = Fake.consume } };
    try std.testing.expectEqual(DescriptorOfferResult.accepted, adapter.sink().offer(output));
    try std.testing.expectEqual(@as(usize, 1), fake.consumed);

    var stale = output;
    stale.descriptor.lease_id +%= 1;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, adapter.sink().offer(stale));
    try std.testing.expectEqual(@as(usize, 1), fake.consumed);
}

test "output_sink: descriptor lease output adapter without consumer stays fail-closed" {
    var lease = buffer_lease.BufferLease.init(45);
    lease.owner = .protocol;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 4, .buffer_id = 45, .offset = 0, .length = 8, .flow_hash = 0, .timestamp_ns = 0, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 4, .buffer_bytes = 64 };
    try std.testing.expectEqual(DescriptorOfferResult.rejected, adapter.offer(output));
    try std.testing.expectEqual(buffer_lease.Owner.protocol, lease.owner);
}

test "output_sink: descriptor lease output adapter transfers accepted ownership" {
    const Fake = struct {
        saw_app_owner: bool = false,

        fn offer(ctx: ?*anyopaque, output: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.saw_app_owner = output.lease.owner == .app;
            return .accepted;
        }
    };

    var lease = buffer_lease.BufferLease.init(46);
    lease.owner = .protocol;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 5, .buffer_id = 46, .offset = 0, .length = 8, .flow_hash = 0, .timestamp_ns = 0, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var fake = Fake{};
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 5, .buffer_bytes = 64, .consumer = .{ .ctx = &fake, .offerFn = Fake.offer } };
    try std.testing.expectEqual(DescriptorOfferResult.accepted, adapter.offer(output));
    try std.testing.expect(fake.saw_app_owner);
    try std.testing.expectEqual(buffer_lease.Owner.app, lease.owner);
}

test "output_sink: descriptor lease output adapter preserves retry and delegates reclaim" {
    const Fake = struct {
        result: DescriptorOfferResult = .retry,
        reclaimed: ?DescriptorLeaseOutput = null,

        fn consume(ctx: ?*anyopaque, _: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            return self.result;
        }

        fn reclaim(ctx: ?*anyopaque, output: DescriptorLeaseOutput) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.reclaimed = output;
        }
    };

    var lease = buffer_lease.BufferLease.init(44);
    lease.owner = .protocol;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 9, .buffer_id = 44, .offset = 0, .length = 16, .flow_hash = 1, .timestamp_ns = 2, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var fake = Fake{};
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 9, .buffer_bytes = 64, .consumer = .{ .ctx = &fake, .offerFn = Fake.consume, .reclaimFn = Fake.reclaim } };
    try std.testing.expectEqual(DescriptorOfferResult.retry, adapter.sink().offer(output));
    // 重试会将确切的租约和描述符留给调用者。
    try std.testing.expect(output.lease == &lease);
    fake.result = .rejected;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, adapter.sink().offer(output));
    try std.testing.expectEqual(buffer_lease.Owner.protocol, lease.owner);
    try std.testing.expect(!adapter.reclaim(output));
    try lease.claimApp(output.lease_id);
    try std.testing.expect(adapter.reclaim(output));
    try std.testing.expect(!adapter.reclaim(output));
    try std.testing.expect(fake.reclaimed.?.lease == &lease);
    try std.testing.expectEqual(output.descriptor, fake.reclaimed.?.descriptor);
}

test "output_sink: descriptor consumer registry is fail-closed and owns accepted leases" {
    const Fake = struct {
        result: DescriptorOfferResult = .accepted,
        offers: usize = 0,
        reclaims: usize = 0,

        fn offer(ctx: ?*anyopaque, _: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.offers += 1;
            return self.result;
        }

        fn reclaim(ctx: ?*anyopaque, _: DescriptorLeaseOutput) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.reclaims += 1;
        }
    };

    var lease = buffer_lease.BufferLease.init(47);
    lease.owner = .protocol;
    lease.owner_queue = 6;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 6, .buffer_id = 47, .offset = 0, .length = 8, .flow_hash = 0, .timestamp_ns = 0, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };

    var registry = DescriptorConsumerRegistry{};
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 6, .buffer_bytes = 64, .registry = &registry };
    try std.testing.expectEqual(DescriptorOfferResult.rejected, adapter.offer(output));
    try std.testing.expectEqual(buffer_lease.Owner.protocol, lease.owner);

    var fake = Fake{};
    const token = try registry.register(.{ .ctx = &fake, .offerFn = Fake.offer, .reclaimFn = Fake.reclaim });
    try std.testing.expectEqual(DescriptorOfferResult.accepted, adapter.offer(output));
    try std.testing.expectEqual(buffer_lease.Owner.app, lease.owner);
    try std.testing.expectEqual(@as(usize, 1), fake.offers);
    try std.testing.expect(registry.reclaim(output));
    try std.testing.expectEqual(buffer_lease.Owner.free, lease.owner);
    try std.testing.expectEqual(@as(usize, 1), fake.reclaims);
    try std.testing.expect(!registry.reclaim(output));
    try std.testing.expect(registry.unregister(token));
}

test "output_sink: descriptor consumer registry rolls back retry and rejected ownership" {
    const Fake = struct {
        result: DescriptorOfferResult,
        fn offer(ctx: ?*anyopaque, _: DescriptorLeaseOutput) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            return self.result;
        }
    };

    var lease = buffer_lease.BufferLease.init(48);
    lease.owner = .protocol;
    lease.owner_queue = 2;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 2, .buffer_id = 48, .offset = 0, .length = 1, .flow_hash = 0, .timestamp_ns = 0, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var registry = DescriptorConsumerRegistry{};
    var fake = Fake{ .result = .retry };
    const token = try registry.register(.{ .ctx = &fake, .offerFn = Fake.offer });
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 2, .buffer_bytes = 64, .registry = &registry };
    try std.testing.expectEqual(DescriptorOfferResult.retry, adapter.offer(output));
    try std.testing.expectEqual(buffer_lease.Owner.protocol, lease.owner);
    fake.result = .rejected;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, adapter.offer(output));
    try std.testing.expectEqual(buffer_lease.Owner.protocol, lease.owner);
    try std.testing.expect(registry.unregister(token));
}

test "output_sink: descriptor consumer registry unregister reclaims accepted leases" {
    const Fake = struct {
        reclaims: usize = 0,
        fn offer(_: ?*anyopaque, _: DescriptorLeaseOutput) DescriptorOfferResult {
            return .accepted;
        }
        fn reclaim(ctx: ?*anyopaque, _: DescriptorLeaseOutput) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.reclaims += 1;
        }
    };

    var lease = buffer_lease.BufferLease.init(49);
    lease.owner = .protocol;
    lease.owner_queue = 1;
    const output = DescriptorLeaseOutput{
        .descriptor = .{ .queue_id = 1, .buffer_id = 49, .offset = 0, .length = 1, .flow_hash = 0, .timestamp_ns = 0, .generation = lease.generation, .lease_id = lease.lease_id },
        .lease = &lease,
        .lease_id = lease.lease_id,
    };
    var fake = Fake{};
    var registry = DescriptorConsumerRegistry{};
    const token = try registry.register(.{ .ctx = &fake, .offerFn = Fake.offer, .reclaimFn = Fake.reclaim });
    var adapter = DescriptorLeaseOutputAdapter{ .queue_id = 1, .buffer_bytes = 64, .registry = &registry };
    try std.testing.expectEqual(DescriptorOfferResult.accepted, adapter.offer(output));
    try std.testing.expect(registry.unregister(token));
    try std.testing.expectEqual(buffer_lease.Owner.free, lease.owner);
    try std.testing.expectEqual(@as(usize, 1), fake.reclaims);
    try std.testing.expect(!registry.unregister(token));
}

test "output_sink: wire consumer validates explicit lease lookup before callback" {
    const Fake = struct {
        calls: usize = 0,
        saw_wire: descriptor_dispatch.WireDescriptor = undefined,
        saw_descriptor: descriptor_dispatch.PacketDescriptor = undefined,

        fn offer(ctx: ?*anyopaque, wire: descriptor_dispatch.WireDescriptor, descriptor: descriptor_dispatch.PacketDescriptor, _: buffer_lease.LeaseSnapshot) DescriptorOfferResult {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            self.saw_wire = wire;
            self.saw_descriptor = descriptor;
            return .accepted;
        }
    };
    const Lookup = struct {
        snapshot: ?buffer_lease.LeaseSnapshot,

        fn lookup(ctx: ?*anyopaque, _: u32) ?buffer_lease.LeaseSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            return self.snapshot;
        }
    };

    const descriptor = descriptor_dispatch.PacketDescriptor{
        .queue_id = 8,
        .buffer_id = 51,
        .offset = 4,
        .length = 16,
        .flow_hash = 10,
        .timestamp_ns = 20,
        .generation = 3,
        .lease_id = 9,
    };
    var wire: descriptor_dispatch.WireDescriptor = undefined;
    try descriptor_dispatch.encodeWire(descriptor, &wire);
    var lookup = Lookup{ .snapshot = .{ .buffer_id = 51, .generation = 3, .lease_id = 9, .owner = .protocol, .owner_queue = 8 } };
    var fake = Fake{};
    var registry = DescriptorConsumerRegistry{};
    const token = try registry.registerWire(.{ .ctx = &fake, .offerFn = Fake.offer });
    const lease_lookup = WireLeaseLookup{ .ctx = &lookup, .lookupFn = Lookup.lookup };

    try std.testing.expectEqual(DescriptorOfferResult.accepted, registry.offerWire(wire, 8, 64, .protocol, lease_lookup));
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expectEqual(descriptor, fake.saw_descriptor);
    try std.testing.expectEqual(wire, fake.saw_wire);

    lookup.snapshot.?.generation = 2;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, registry.offerWire(wire, 8, 64, .protocol, lease_lookup));
    lookup.snapshot.?.owner_queue = 7;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, registry.offerWire(wire, 8, 64, .protocol, lease_lookup));
    lookup.snapshot = null;
    try std.testing.expectEqual(DescriptorOfferResult.rejected, registry.offerWire(wire, 8, 64, .protocol, lease_lookup));
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    try std.testing.expect(registry.unregister(token));
}

test "output_sink: wire offer stays fail-closed without a wire consumer and rejects invalid bounds" {
    const Lookup = struct {
        fn lookup(_: ?*anyopaque, _: u32) ?buffer_lease.LeaseSnapshot {
            return .{ .buffer_id = 52, .generation = 1, .lease_id = 1, .owner = .protocol, .owner_queue = 1 };
        }
    };
    const descriptor = descriptor_dispatch.PacketDescriptor{ .queue_id = 1, .buffer_id = 52, .offset = 60, .length = 8, .flow_hash = 0, .timestamp_ns = 0, .generation = 1, .lease_id = 1 };
    var wire: descriptor_dispatch.WireDescriptor = undefined;
    try descriptor_dispatch.encodeWire(descriptor, &wire);
    var registry = DescriptorConsumerRegistry{};
    const lookup = WireLeaseLookup{ .lookupFn = Lookup.lookup };

    try std.testing.expectEqual(DescriptorOfferResult.rejected, registry.offerWire(wire, 1, 64, .protocol, lookup));
    try std.testing.expectEqual(DescriptorOfferResult.rejected, registry.offerWire(wire, 1, 128, .protocol, lookup));
}
