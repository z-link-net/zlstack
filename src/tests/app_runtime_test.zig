//! app_runtime 内联测试外迁（批次 1）
const std = @import("std");
const config_mod = @import("../config.zig");
const app_handle = @import("../runtime/app/app_handle.zig");
const queue_runtime = @import("../runtime/app/app_io_lane.zig");
const runtime_context = @import("../runtime/core/runtime_context.zig");
const rx_envelope = @import("../io/rx_envelope.zig");
const tx_envelope = @import("../io/tx_envelope.zig");
const zlink = @import("zlink");
const app_runtime = @import("../runtime/app/app_runtime.zig");
const pipeline = @import("../observability/pipeline_counters.zig");

const AppRuntime = app_runtime.AppRuntime;

const ReclaimProbe = struct {
    calls: usize = 0,
    shard_mask: u8 = 0,
    tokens: [3]u64 = .{0} ** 3,
};

fn recordReclaimedRuntimeConn(user_data: ?*anyopaque, token: u64) void {
    const probe: *ReclaimProbe = @ptrCast(@alignCast(user_data.?));
    const binding = app_handle.global().resolve(token) orelse return;
    if (binding.object_type != .conn or binding.shard_index >= probe.tokens.len) return;
    probe.calls += 1;
    probe.shard_mask |= @as(u8, 1) << @intCast(binding.shard_index);
    probe.tokens[binding.shard_index] = token;
}

test "app_runtime: AppRuntime immediately reclaims closed UDP connections on every shard during teardown" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.app_shard_count = 3;
    const handle = try app_handle.AppRuntimeHandle.init(0x8a01, 1);
    const before = pipeline.snapshot();
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 0x8a01, handle, cfg);
    var runtime_needs_deinit = true;
    defer if (runtime_needs_deinit) runtime.deinit();

    var probe = ReclaimProbe{};
    runtime.setReclaimConnCallback(recordReclaimedRuntimeConn, @ptrCast(&probe));
    const primary = try runtime.openUdp(18201);
    var storage: [3]u64 = undefined;
    const shard_handles = (try runtime.copyUdpShardHandles(18201, &storage)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 3), shard_handles.len);
    try std.testing.expectEqual(primary, shard_handles[0]);
    for (shard_handles) |shard_handle| try runtime.close(shard_handle);
    for (runtime.app_shards) |*shard| {
        try std.testing.expectEqual(@as(usize, 1), shard.protocol.context.sessions.countConns());
    }

    runtime.deinit();
    runtime_needs_deinit = false;
    const after = pipeline.snapshot();
    try std.testing.expectEqual(@as(u64, 3), after.conn_alloc - before.conn_alloc);
    try std.testing.expectEqual(@as(u64, 3), after.conn_destroy - before.conn_destroy);
    try std.testing.expectEqual(@as(usize, 3), probe.calls);
    try std.testing.expectEqual(@as(u8, 0b111), probe.shard_mask);
    for (probe.tokens) |token| try std.testing.expect(app_handle.global().resolve(token) == null);
}

test "app_runtime: AppRuntime teardown reclaims established TCP connections and balances lifecycle counters" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const handle = try app_handle.AppRuntimeHandle.init(0x8a02, 1);
    const before = pipeline.snapshot();
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 0x8a02, handle, cfg);
    var runtime_needs_deinit = true;
    defer if (runtime_needs_deinit) runtime.deinit();
    const protocol = runtime.protocol;
    const local_id = try protocol.context.sessions.createConn(18202, @intCast(handle.slot));
    const zconn = try protocol.context.protocolEngine().?.createAcceptedTcp(18202);
    try protocol.context.sessions.bindZlinkConn(local_id, zconn);
    const conn = protocol.context.sessions.getConn(local_id) orelse return error.TestUnexpectedResult;
    conn.protocol = .tcp;
    conn.markConnected();
    const token = try protocol.opaqueObject(.conn, local_id);

    runtime.deinit();
    runtime_needs_deinit = false;
    const after = pipeline.snapshot();
    try std.testing.expectEqual(@as(u64, 1), after.conn_alloc - before.conn_alloc);
    try std.testing.expectEqual(@as(u64, 1), after.conn_destroy - before.conn_destroy);
    try std.testing.expectEqual(@as(u64, 1), after.conn_established - before.conn_established);
    try std.testing.expectEqual(@as(u64, 1), after.conn_close - before.conn_close);
    try std.testing.expect(app_handle.global().resolve(token) == null);
}

test "app_runtime: AppRuntime handle guards IO entry points before lease mutation" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const handle = try app_handle.AppRuntimeHandle.init(0x8010, 7);
    const stale = try app_handle.AppRuntimeHandle.init(0x8010, 8);
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 10, handle, cfg);
    defer runtime.deinit();

    try std.testing.expectError(error.StaleGeneration, runtime.driveEngine(stale, 0, 1));
    var packet: zlink.buffer.PacketBuf = undefined;
    try std.testing.expectError(error.StaleGeneration, runtime.ingestRxBatch(
        stale,
        0,
        undefined,
        &packet,
        1,
    ));
}

test "app_runtime: AppRuntime owns an independent protocol runtime" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const runtime = try AppRuntime.create(std.testing.allocator, 1, 0x8000, cfg);
    defer runtime.deinit();
    try std.testing.expect(runtime.isRunning());
    try std.testing.expect(runtime.protocolEngine() != null);
    try std.testing.expectEqual(@as(u16, 0x8000), runtime.runtime_id);
}

test "app_runtime: two AppRuntime instances isolate protocol state" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const first = try AppRuntime.create(std.testing.allocator, 1, 0x8001, cfg);
    defer first.deinit();
    const second = try AppRuntime.create(std.testing.allocator, 2, 0x8002, cfg);
    defer second.deinit();
    try std.testing.expect(first.protocol != second.protocol);
    try std.testing.expect(first.sessionTable() != second.sessionTable());
    try std.testing.expect(first.protocolEngine() != second.protocolEngine());
}

test "app_runtime: AppRuntime reuses one protocol runtime for multiple ports" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const runtime = try AppRuntime.create(std.testing.allocator, 7, 0x8003, cfg);
    defer runtime.deinit();
    const first = try runtime.listen(18080);
    const second = try runtime.listen(18081);
    try std.testing.expect(first != second);
    try std.testing.expect(runtime.ownsListenerPort(18080));
    try std.testing.expect(runtime.ownsListenerPort(18081));
}

test "app_runtime: AppRuntime binds a AppRuntimeIo typed RX lane without taking physical ownership" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.rx_spsc = false;
    const runtime = try AppRuntime.create(std.testing.allocator, 8, 0x8004, cfg);
    defer runtime.deinit();

    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(51, 510);
    var owner_context = try runtime_context.RuntimeContext.init(std.testing.allocator, 51);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        51,
        510,
        2,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);

    try runtime.bindBackendLane(&source, &owner_context);
    try std.testing.expectEqual(@as(usize, 1), runtime.backendLaneCount());

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = bytes.len;
    packet.data_len = 32;
    packet.owner_core = 51;
    const item = @import("../dispatch/descriptor_dispatch.zig").PacketDescriptor{
        .queue_id = 51,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 77,
        .timestamp_ns = 88,
    };
    _ = try source.admitPacket(510, item, &packet, 1);
    _ = try source.pop(510);
    const envelope = try source.detachRxLeaseWithMetadata(
        510,
        &packet,
        runtime.runtime_id,
        @intCast(runtime.generation),
        77,
        88,
    );
    try runtime.submitRxEnvelope(&source, &envelope);
    try std.testing.expectEqual(@as(usize, 1), runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    try source.commitRxHandoff(510, &envelope);
    try runtime.claimTypedRxConsumer();
    _ = try runtime.protocol.context.popRxOwned(runtime.rx_consumer_token);
}

test "app_runtime: AppRuntime drains typed RX into an App-owned copy and commits source handoff" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const runtime = try AppRuntime.create(std.testing.allocator, 10, 0x8006, cfg);
    defer runtime.deinit();

    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(53, 530);
    var owner_context = try runtime_context.RuntimeContext.init(std.testing.allocator, 53);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        53,
        530,
        2,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);
    try runtime.bindBackendLane(&source, &owner_context);

    const engine = runtime.protocol.context.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try engine.pool.alloc(@intCast(runtime.runtime_id), 32);
    packet.owner_core = 53;
    @memset(packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len], 0xab);
    _ = runtime.retainTx();
    packet.free_cb = AppRuntime.freePacketWithoutLease;
    packet.free_ctx = @ptrCast(runtime);
    const item = @import("../dispatch/descriptor_dispatch.zig").PacketDescriptor{
        .queue_id = 53,
        .buffer_id = @as(u32, @truncate(@intFromPtr(packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 101,
        .timestamp_ns = 102,
    };
    _ = try source.admitPacket(530, item, packet, 1);
    _ = try source.pop(530);
    const envelope = try source.detachRxLeaseWithMetadata(530, packet, runtime.runtime_id, @intCast(runtime.generation), 101, 102);
    try runtime.submitRxEnvelope(&source, &envelope);
    try std.testing.expectEqual(@as(usize, 1), try runtime.drainTypedRx(103, 1));
    try std.testing.expectEqual(@as(usize, 0), runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
    _ = try source.drainRxOwnerCommands(530, 1);
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
}

test "app_runtime: AppRuntime typed TX lane preserves mailbox backpressure and owner check" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const runtime = try AppRuntime.create(std.testing.allocator, 9, 0x8005, cfg);
    defer runtime.deinit();

    var source: queue_runtime.AppIoLane = undefined;
    try source.initInPlace(52, 520);
    var owner_context = try runtime_context.RuntimeContext.init(std.testing.allocator, 52);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        52,
        520,
        1,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);
    try runtime.bindBackendLane(&source, &owner_context);

    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = bytes.len;
    packet.data_len = 24;
    packet.owner_core = 52;
    const item = @import("../dispatch/descriptor_dispatch.zig").PacketDescriptor{
        .queue_id = 52,
        .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
        .offset = packet.data_off,
        .length = packet.data_len,
        .flow_hash = 91,
        .timestamp_ns = 92,
    };
    _ = try source.admitPacket(520, item, &packet, 1);
    const protocol_item = (try source.pop(520)) orelse return error.TestUnexpectedResult;
    const envelope = try source.detachTxEnvelope(520, protocol_item, &packet);
    try runtime.submitTxEnvelope(52, 999, &envelope);
    try std.testing.expectEqual(@as(usize, 1), owner_context.txDepth());
    try std.testing.expectError(error.MailboxFull, runtime.submitTxEnvelope(52, 999, &envelope));
    var out: [1]tx_envelope.TxEnvelope = undefined;
    try std.testing.expectEqual(@as(usize, 1), try owner_context.popTxBatch(520, &out));
    try std.testing.expectError(error.NotOwner, owner_context.popTxBatch(521, &out));
    try source.restoreDetachedTxLease(520, envelope.descriptor, &packet, envelope.lease);
}

test "app_runtime: AppRuntime runtime packet lease survives source reclaim" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const runtime = try AppRuntime.create(std.testing.allocator, 11, 0x8007, cfg);
    defer runtime.deinit();

    const engine = runtime.protocol.context.protocolEngine() orelse return error.TestUnexpectedResult;
    const source_payload = "runtime-lease";
    const source = try engine.pool.alloc(@intCast(runtime.runtime_id), @intCast(source_payload.len));
    defer engine.pool.free(source);
    source.data_off = engine.pool.packet_headroom;
    source.data_len = @intCast(source_payload.len);
    @memcpy(source.buf_addr[source.data_off .. source.data_off + source_payload.len], source_payload);

    const lease = try runtime.cloneRuntimePacket(source);
    try std.testing.expectEqualSlices(
        u8,
        source_payload,
        lease.buf_addr[lease.data_off .. lease.data_off + lease.data_len],
    );

    @memset(source.buf_addr[source.data_off .. source.data_off + source.data_len], 0);
    source.data_off = 0;
    source.data_len = 0;
    try std.testing.expectEqualSlices(
        u8,
        source_payload,
        lease.buf_addr[lease.data_off .. lease.data_off + lease.data_len],
    );
    _ = runtime.releasePacketOnOwner(lease, lease.lease_id);
}

test "app_runtime: AppRuntime rejects stale stable packet owner release without touching pool" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    const runtime = try AppRuntime.create(std.testing.allocator, 12, 0x8008, cfg);
    defer runtime.deinit();

    const engine = runtime.protocol.context.protocolEngine() orelse return error.TestUnexpectedResult;
    const source = try engine.pool.alloc(@intCast(runtime.runtime_id), 16);
    defer engine.pool.free(source);
    source.data_off = engine.pool.packet_headroom;
    source.data_len = 16;
    @memset(source.buf_addr[source.data_off .. source.data_off + source.data_len], 0x5a);

    const lease = try runtime.cloneRuntimePacket(source);
    const original_lease_id = lease.lease_id;
    const available_after_clone = engine.pool.available512();

    // 通用池释放没有值能力，不得清除租约，
    // 也不得在稳定条目仍发布时使该槽位可复用。
    engine.pool.free(lease);
    try std.testing.expectEqual(original_lease_id, lease.lease_id);
    try std.testing.expectEqual(available_after_clone, engine.pool.available512());

    _ = runtime.releasePacketOnOwner(lease, original_lease_id + 1);
    try std.testing.expectEqual(original_lease_id, lease.lease_id);
    try std.testing.expectEqual(available_after_clone, engine.pool.available512());

    _ = runtime.releasePacketOnOwner(lease, original_lease_id);
    try std.testing.expectEqual(@as(u64, 0), lease.lease_id);
    try std.testing.expectEqual(available_after_clone, engine.pool.available512());

    // 重复的陈旧属主释放即使注册表条目已被移除，
    // 也必须保持 fail-closed。
    _ = runtime.releasePacketOnOwner(lease, original_lease_id);
    try std.testing.expectEqual(available_after_clone, engine.pool.available512());
}

test "app_runtime: UDP close removes the protocol port mapping" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const handle = try app_handle.AppRuntimeHandle.init(0x8a08, 1);
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 0x8a08, handle, cfg);
    defer runtime.deinit();
    const first = try runtime.openUdp(18208);
    const protocol = runtime.app_shards[0].protocol;
    try std.testing.expectEqual(@as(usize, 1), protocol.udp_ports.count);
    try runtime.close(first);
    try std.testing.expectEqual(@as(usize, 0), protocol.udp_ports.count);
}

test "app_runtime: UDP rebind replaces a closed cached handle" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const handle = try app_handle.AppRuntimeHandle.init(0x8a09, 1);
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 0x8a09, handle, cfg);
    defer runtime.deinit();
    const first = try runtime.openUdp(18209);
    try std.testing.expectEqual(first, try runtime.openUdp(18209));
    try runtime.close(first);
    try std.testing.expectError(error.WouldBlock, runtime.existingUdp(18209));
    const second = try runtime.openUdp(18209);
    try std.testing.expect(first != second);
}

test "app_runtime: UDP duplicate bind rejects a partially closed shard group" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.app_shard_count = 3;
    const handle = try app_handle.AppRuntimeHandle.init(0x8a0a, 1);
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 0x8a0a, handle, cfg);
    defer runtime.deinit();
    _ = try runtime.openUdp(18210);
    var storage: [3]u64 = undefined;
    const handles = (try runtime.copyUdpShardHandles(18210, &storage)) orelse return error.TestUnexpectedResult;
    try runtime.close(handles[1]);
    try std.testing.expectError(error.WouldBlock, runtime.openUdp(18210));
}

test "app_runtime: UDP all-shard close permits a fresh rebind" {
    var cfg = config_mod.global;
    cfg.backend = .tap;
    cfg.app_shard_count = 3;
    const handle = try app_handle.AppRuntimeHandle.init(0x8a0b, 1);
    const runtime = try AppRuntime.createWithHandle(std.testing.allocator, 0x8a0b, handle, cfg);
    defer runtime.deinit();
    const first = try runtime.openUdp(18211);
    var storage: [3]u64 = undefined;
    const handles = (try runtime.copyUdpShardHandles(18211, &storage)) orelse return error.TestUnexpectedResult;
    for (handles) |shard_handle| try runtime.close(shard_handle);
    const second = try runtime.openUdp(18211);
    try std.testing.expect(first != second);
    try std.testing.expect(!runtime.app_shards[0].protocol.connIsClosed(second));
}
