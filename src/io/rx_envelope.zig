//! 原子的进程内 RX 交接单元。
//! 在类型化迁移期间，包元数据与其 PacketBuf 保持兼容。
const descriptor = @import("../dispatch/descriptor_dispatch.zig");
const lease_mod = @import("buffer_lease.zig");
const typed_identity = @import("../runtime/core/object_identity.zig");
const typed_lease = @import("lease_state.zig");
const binding = @import("../runtime/core/binding_snapshot.zig");
const std = @import("std");
const zlink = @import("zlink");

pub const RxEnvelopeError = error{
    NullPacket,
    DescriptorMismatch,
    QueueMismatch,
    BufferMismatch,
    BoundsViolation,
    StaleGeneration,
    StaleLease,
    OwnerMismatch,
    WrongDomain,
    SlotMismatch,
    InvalidLease,
    BindingMismatch,
};

pub const RxMetadata = struct {
    flow_hash: u64,
    timestamp_ns: u64,
};

pub const RxEnvelope = struct {
    descriptor: descriptor.PacketDescriptor,
    /// 遗留载荷引用。它保留到所有生产者迁移至类型化载荷访问器为止；
    /// 严格校验始终也会检查它。
    packet: ?*zlink.buffer.PacketBuf,
    source_queue_id: u32,
    /// 仅用于兼容的目标投影。类型化调用方必须使用
    /// `target_identity`，它保留完整的槽位与代际。
    target_runtime_id: u16,
    target_generation: u32,
    lease: lease_mod.BufferLease = lease_mod.BufferLease.init(0),

    buffer_identity: ?typed_identity.ObjectIdentity = null,
    physical_queue_identity: ?typed_identity.ObjectIdentity = null,
    target_identity: ?typed_identity.ObjectIdentity = null,
    /// 内部 binding 快照。它绝不会被序列化进 SHM/IPC ABI。
    binding_snapshot: ?binding.BindingSnapshot = null,
    typed_lease: ?typed_lease.BufferLease = null,
    /// 仅用于兼容的元数据。生产校验将其作为 pending-envelope 快照的
    /// 一部分进行比较，但绝不把它当作来源 authority；来源 authority
    /// 由实时 AppIoLane 账本提供。
    ledger_owner_cookie: ?*const anyopaque = null,

    /// 面向账本之前类型化投影的显式兼容/测试适配器。
    /// 生产交接必须使用 AppIoLane.detachRxLease，它会将该信封
    /// 记录到来源 owner 的实时 pending 账本中。
    pub fn fromPacketCompatibilityInto(
        out: *RxEnvelope,
        source_queue_id: u32,
        target: typed_identity.AppRuntimeHandle,
        packet: *zlink.buffer.PacketBuf,
        metadata: RxMetadata,
        source_lease: *const typed_lease.BufferLease,
    ) RxEnvelopeError!void {
        if (target.generation == 0) return error.StaleGeneration;
        if (packet.lease_generation == 0) return error.StaleGeneration;
        if (packet.lease_id == 0) return error.StaleLease;
        if (packet.lease_queue != source_queue_id) return error.QueueMismatch;

        const buffer_id = @as(u32, @truncate(@intFromPtr(packet)));
        const buffer_bytes = if (packet.buf_len != 0) @as(u32, packet.buf_len) else std.math.maxInt(u32);
        if (source_lease.state != .rx_handoff) return error.InvalidLease;
        if (source_lease.physical_queue.domain != .physical_queue or
            source_lease.physical_queue.slot != source_queue_id)
            return error.QueueMismatch;
        if (source_lease.identity.domain != .buffer or source_lease.identity.slot != buffer_id)
            return error.BufferMismatch;
        if (source_lease.identity.generation != packet.lease_generation)
            return error.StaleGeneration;
        if (source_lease.lease_id != packet.lease_id or
            source_lease.offset != packet.data_off or source_lease.length != packet.data_len)
            return error.StaleLease;
        source_lease.validate(source_lease.logical_owner, .rx_handoff, buffer_bytes) catch |err| return mapLeaseError(err);
        if (!source_lease.logical_owner.same(source_lease.physical_queue)) return error.OwnerMismatch;

        const buffer = source_lease.identity;
        const physical_queue = source_lease.physical_queue;
        const legacy_runtime_id = if (target.slot <= std.math.maxInt(u16)) @as(u16, @intCast(target.slot)) else 0;
        const legacy_generation = if (target.generation <= std.math.maxInt(u32)) @as(u32, @intCast(target.generation)) else 0;
        const legacy_lease = lease_mod.BufferLease{
            .buffer_id = buffer_id,
            .generation = packet.lease_generation,
            .lease_id = packet.lease_id,
            .owner = .rx_handoff,
            .owner_queue = source_queue_id,
            .physical_owner_core = packet.owner_core,
            .completion_token = if (source_lease.completion_authority == null) source_lease.completion_token else null,
            .completion_authority = source_lease.completion_authority,
            .completion_claim = if (source_lease.completion_authority == null and source_lease.completion_token == null)
                source_lease.completion_claim
            else
                null,
            .completion_incarnation = source_lease.completion_incarnation,
        };
        var typed_projection = source_lease.*;
        if (source_lease.completion_authority != null) {
            typed_projection.completion_token = null;
            typed_projection.completion_claim = null;
        }

        out.* = .{
            .descriptor = .{
                .queue_id = source_queue_id,
                .buffer_id = buffer_id,
                .offset = packet.data_off,
                .length = packet.data_len,
                .flow_hash = metadata.flow_hash,
                .timestamp_ns = metadata.timestamp_ns,
                .generation = packet.lease_generation,
                .lease_id = packet.lease_id,
            },
            .packet = packet,
            .source_queue_id = source_queue_id,
            .target_runtime_id = legacy_runtime_id,
            .target_generation = legacy_generation,
            .lease = legacy_lease,
            .buffer_identity = buffer,
            .physical_queue_identity = physical_queue,
            .target_identity = target.identity(),
            .typed_lease = typed_projection,
        };
    }


    /// 兼容包装：按值返回原地构造结果（测试/旧调用方使用）。
    pub fn fromPacketCompatibility(
        source_queue_id: u32,
        target: typed_identity.AppRuntimeHandle,
        packet: *zlink.buffer.PacketBuf,
        metadata: RxMetadata,
        source_lease: *const typed_lease.BufferLease,
    ) RxEnvelopeError!RxEnvelope {
        var result: RxEnvelope = undefined;
        try fromPacketCompatibilityInto(&result, source_queue_id, target, packet, metadata, source_lease);
        return result;
    }

    /// 生产交接使用的、由 AppRuntimeIo 支持的构造函数。调用方
    /// 必须出示为来源账本槽位签发的 token；被复制的遗留租约或
    /// 来自其他队列的 token 都会被拒绝。
    pub fn fromAppRuntimeInto(
        out: *RxEnvelope,
        source_authority: *const typed_lease.OwnerAuthority,
        owner_cookie: *const anyopaque,
        source_queue_id: u32,
        completion_token: *typed_lease.CompletionToken,
        target: typed_identity.AppRuntimeHandle,
        packet: *zlink.buffer.PacketBuf,
        metadata: RxMetadata,
        source_lease: *const typed_lease.BufferLease,
    ) RxEnvelopeError!void {
        if (source_lease.completion_token != completion_token) return error.InvalidLease;
        completion_token.validateBinding(
            source_authority,
            owner_cookie,
            source_queue_id,
            @as(u32, @truncate(@intFromPtr(packet))),
            @as(u32, @intCast(source_lease.identity.generation)),
        ) catch return error.InvalidLease;
        try fromPacketCompatibilityInto(out, source_queue_id, target, packet, metadata, source_lease);
        out.ledger_owner_cookie = owner_cookie;
    }

    pub fn fromAppRuntime(
        source_authority: *const typed_lease.OwnerAuthority,
        owner_cookie: *const anyopaque,
        source_queue_id: u32,
        completion_token: *typed_lease.CompletionToken,
        target: typed_identity.AppRuntimeHandle,
        packet: *zlink.buffer.PacketBuf,
        metadata: RxMetadata,
        source_lease: *const typed_lease.BufferLease,
    ) RxEnvelopeError!RxEnvelope {
        var result: RxEnvelope = undefined;
        try fromAppRuntimeInto(&result, source_authority, owner_cookie, source_queue_id, completion_token, target, packet, metadata, source_lease);
        return result;
    }

    /// 附加为此交接使用的不可变物理 binding 快照。
    /// 该快照是进程内私有元数据，不属于 ABI 数据。
    pub fn attachBinding(self: *RxEnvelope, snapshot: binding.BindingSnapshot) RxEnvelopeError!void {
        if (!snapshot.active) return error.BindingMismatch;
        const target = self.target_identity orelse return error.InvalidLease;
        if (target.domain != .app_runtime or target.generation == 0) return error.BindingMismatch;
        const physical = self.physical_queue_identity orelse return error.InvalidLease;
        if (!physical.same(snapshot.capability.queue)) return error.BindingMismatch;
        if (self.binding_snapshot) |attached| {
            if (!attached.active or
                !attached.capability.runtime.same(snapshot.capability.runtime) or
                !attached.capability.queue.same(snapshot.capability.queue) or
                attached.capability.binding_epoch != snapshot.capability.binding_epoch or
                attached.capability.token != snapshot.capability.token)
                return error.BindingMismatch;
            return;
        }
        self.binding_snapshot = snapshot;
    }

    pub fn validateBinding(self: *const RxEnvelope, snapshot: binding.BindingSnapshot) RxEnvelopeError!void {
        const attached = self.binding_snapshot orelse return error.BindingMismatch;
        if (!attached.capability.runtime.same(snapshot.capability.runtime) or
            !attached.capability.queue.same(snapshot.capability.queue) or
            attached.capability.binding_epoch != snapshot.capability.binding_epoch or
            attached.capability.token != snapshot.capability.token)
            return error.BindingMismatch;
        if (!snapshot.active) return error.BindingMismatch;
        snapshot.validate(
            attached.capability.runtime,
            attached.capability.queue,
            attached.capability.binding_epoch,
            attached.capability.token,
        ) catch return error.BindingMismatch;
    }

    /// 有意不查询狭窄的遗留目标投影。
    pub fn validateTypedBoundary(
        self: *const RxEnvelope,
        expected_source_queue_id: u32,
        expected_target: typed_identity.AppRuntimeHandle,
        buffer_bytes: ?u32,
    ) RxEnvelopeError!void {
        try self.validatePacketPayload(expected_source_queue_id, buffer_bytes);
        const target = self.target_identity orelse return error.InvalidLease;
        target.validate(.app_runtime, expected_target.slot, expected_target.generation) catch |err| return mapIdentityError(err);
        try self.validateTypedFields(@as(u32, @truncate(@intFromPtr(self.packet.?))), buffer_bytes);
    }

    /// 生产边界校验要求来源 AppIoLane
    /// 依据其 pending 账本条目校验该信封。因此 cookie
    /// 参数是来源运行时独立获取的 owner 身份；`ledger_owner_cookie`
    /// 绝不会被用作 authority。
    pub fn validateAppRuntimeBoundary(
        self: *const RxEnvelope,
        expected_source_queue_id: u32,
        expected_target: typed_identity.AppRuntimeHandle,
        source_authority: *const typed_lease.OwnerAuthority,
        source_owner_cookie: *const anyopaque,
        buffer_bytes: ?u32,
    ) RxEnvelopeError!void {
        try self.validateTypedBoundary(expected_source_queue_id, expected_target, buffer_bytes);
        const packet = self.packet orelse return error.NullPacket;
        const lease = self.typed_lease orelse return error.InvalidLease;
        if (lease.completion_authority) |authority| {
            if (lease.completion_incarnation == 0 or
                authority.incarnationId() != lease.completion_incarnation)
                return error.InvalidLease;
            return;
        }
        const token = lease.completion_token orelse return error.InvalidLease;
        token.validateBinding(
            source_authority,
            source_owner_cookie,
            expected_source_queue_id,
            @as(u32, @truncate(@intFromPtr(packet))),
            @as(u32, @intCast(lease.identity.generation)),
        ) catch return error.InvalidLease;
    }

    /// 遗留目标参数。需要完整句柄的调用方请使用上方的边界。
    pub fn validate(
        self: *const RxEnvelope,
        expected_source_queue_id: u32,
        expected_target_runtime_id: u16,
        expected_target_generation: u32,
        buffer_bytes: ?u32,
    ) RxEnvelopeError!void {
        const target = typed_identity.AppRuntimeHandle.init(expected_target_runtime_id, expected_target_generation) catch return error.StaleGeneration;
        try self.validateTypedBoundary(expected_source_queue_id, target, buffer_bytes);
    }

    pub fn valid(
        self: *const RxEnvelope,
        expected_source_queue_id: u32,
        expected_target_runtime_id: u16,
        expected_target_generation: u32,
    ) bool {
        self.validate(expected_source_queue_id, expected_target_runtime_id, expected_target_generation, null) catch return false;
        return true;
    }

    pub fn validTyped(
        self: *const RxEnvelope,
        expected_source_queue_id: u32,
        expected_target: typed_identity.AppRuntimeHandle,
    ) bool {
        self.validateTypedBoundary(expected_source_queue_id, expected_target, null) catch return false;
        return true;
    }

    /// 校验该信封仍然指向路由器所选定的精确运行时代际。
    /// 完整类型化身份才是权威。
    pub fn validateRuntimeTarget(self: *const RxEnvelope, expected: typed_identity.AppRuntimeHandle) RxEnvelopeError!void {
        const target = self.target_identity orelse return error.OwnerMismatch;
        target.validate(.app_runtime, expected.slot, expected.generation) catch |err| return mapIdentityError(err);
    }

    fn validatePacketPayload(self: *const RxEnvelope, expected_source_queue_id: u32, buffer_bytes: ?u32) RxEnvelopeError!void {
        const packet = self.packet orelse return error.NullPacket;
        const packet_id = @as(u32, @truncate(@intFromPtr(packet)));
        if (self.source_queue_id != expected_source_queue_id or
            self.descriptor.queue_id != self.source_queue_id or
            self.lease.owner_queue != self.source_queue_id or
            self.descriptor.queue_id != @as(u32, packet.lease_queue))
            return error.QueueMismatch;
        if (self.descriptor.buffer_id != packet_id or self.lease.buffer_id != packet_id)
            return error.BufferMismatch;
        if (self.descriptor.offset != packet.data_off or self.descriptor.length != packet.data_len)
            return error.DescriptorMismatch;
        if (self.lease.owner != .rx_handoff) return error.OwnerMismatch;
        if (self.lease.physical_owner_core != packet.owner_core) return error.OwnerMismatch;
        if (self.lease.generation != self.descriptor.generation or
            self.lease.lease_id != self.descriptor.lease_id or
            self.descriptor.generation != packet.lease_generation or
            self.descriptor.lease_id != packet.lease_id)
            return error.StaleLease;

        const bounds = buffer_bytes orelse if (packet.buf_len != 0) @as(u32, packet.buf_len) else null;
        if (bounds) |limit| {
            const end = @as(u64, self.descriptor.offset) + @as(u64, self.descriptor.length);
            if (end > limit) return error.BoundsViolation;
        }
    }

    fn validateTypedFields(self: *const RxEnvelope, packet_id: u32, buffer_bytes: ?u32) RxEnvelopeError!void {
        const buffer = self.buffer_identity orelse return error.InvalidLease;
        const queue = self.physical_queue_identity orelse return error.InvalidLease;
        const lease = self.typed_lease orelse return error.InvalidLease;
        const target = self.target_identity orelse return error.InvalidLease;

        if (buffer.domain != .buffer) return error.WrongDomain;
        if (buffer.slot != packet_id) return error.BufferMismatch;
        if (buffer.generation != self.descriptor.generation or buffer.generation == 0)
            return error.StaleGeneration;
        if (queue.domain != .physical_queue or queue.slot != self.source_queue_id)
            return error.QueueMismatch;
        if (queue.generation == 0) return error.StaleGeneration;
        if (target.domain != .app_runtime or target.generation == 0)
            return error.WrongDomain;
        if (lease.state != .rx_handoff) return error.InvalidLease;
        if (lease.identity.domain != .buffer or lease.identity.slot != packet_id)
            return error.BufferMismatch;
        if (lease.identity.generation != self.descriptor.generation)
            return error.StaleGeneration;
        if (lease.lease_id != self.descriptor.lease_id) return error.StaleLease;
        if (lease.offset != self.descriptor.offset or lease.length != self.descriptor.length)
            return error.DescriptorMismatch;
        if (!lease.identity.same(buffer)) return error.StaleGeneration;
        if (!lease.physical_queue.same(queue)) return error.QueueMismatch;
        if (lease.logical_owner.domain != .physical_queue or lease.logical_owner.generation == 0 or
            lease.logical_owner.slot != self.source_queue_id)
            return error.OwnerMismatch;

        const limit = buffer_bytes orelse std.math.maxInt(u32);
        lease.validate(lease.logical_owner, .rx_handoff, limit) catch |err| return mapLeaseError(err);
    }
};

fn mapIdentityError(err: anyerror) RxEnvelopeError {
    return switch (err) {
        error.WrongDomain => error.WrongDomain,
        error.SlotMismatch => error.OwnerMismatch,
        error.StaleGeneration, error.InvalidGeneration => error.StaleGeneration,
        else => error.InvalidLease,
    };
}

fn mapLeaseError(err: anyerror) RxEnvelopeError {
    return switch (err) {
        error.WrongDomain => error.WrongDomain,
        error.SlotMismatch => error.QueueMismatch,
        error.StaleGeneration, error.InvalidGeneration => error.StaleGeneration,
        error.OwnerMismatch => error.OwnerMismatch,
        error.InvalidTransition, error.DuplicateCompletion, error.MissingCompletionToken => error.InvalidLease,
        error.InvalidBounds => error.BoundsViolation,
        error.InvalidLeaseId => error.InvalidLease,
        else => error.InvalidLease,
    };
}

test "rx_envelope: RX envelope validates descriptor, PacketBuf, queue, and runtime metadata" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 32;
    packet.lease_queue = 2;
    packet.owner_core = 17;
    packet.lease_generation = 4;
    packet.lease_id = 9;

    const target = try typed_identity.AppRuntimeHandle.init(6, 3);
    const buffer = try typed_identity.ObjectIdentity.init(.buffer, @as(u32, @truncate(@intFromPtr(&packet))), 4);
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, 2, 1);
    var token = typed_lease.CompletionToken.init();
    var source = typed_lease.BufferLease.init(buffer, queue, queue, 8, 32, &token);
    source.state = .rx_handoff;
    source.lease_id = 9;

    const item = try RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 9 },
        &source,
    );

    try item.validate(2, 6, 3, 64);
    try std.testing.expect(item.valid(2, 6, 3));
    try std.testing.expect(item.validTyped(2, target));
}

test "rx_envelope: RX envelope rejects null, mismatched, stale, and out of bounds metadata" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 0;
    packet.data_len = 0;
    packet.lease_queue = 2;
    packet.owner_core = 17;
    packet.lease_generation = 4;
    packet.lease_id = 9;

    const target = try typed_identity.AppRuntimeHandle.init(6, 3);
    const buffer = try typed_identity.ObjectIdentity.init(.buffer, @as(u32, @truncate(@intFromPtr(&packet))), 4);
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, 2, 1);
    var token = typed_lease.CompletionToken.init();
    var source = typed_lease.BufferLease.init(buffer, queue, queue, 0, 0, &token);
    source.state = .rx_handoff;
    source.lease_id = 9;

    var item = try RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 0, .timestamp_ns = 0 },
        &source,
    );

    try item.validate(2, 6, 3, 64);
    try std.testing.expectError(error.StaleGeneration, item.validate(2, 6, 4, null));
    item.descriptor.queue_id = 3;
    try std.testing.expectError(error.QueueMismatch, item.validate(2, 6, 3, null));
    item.descriptor.queue_id = 2;
    item.packet.?.data_len = 100;
    item.descriptor.length = 100;
    try std.testing.expectError(error.BoundsViolation, item.validate(2, 6, 3, 32));
    item.packet = null;
    try std.testing.expectError(error.NullPacket, item.validate(2, 6, 3, null));
}

test "rx_envelope: RX compatibility projection shares the typed stable completion claim" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 16;
    packet.lease_queue = 2;
    packet.lease_generation = 4;
    packet.owner_core = 2;

    const target = try typed_identity.AppRuntimeHandle.init(9, 3);
    const buffer = try typed_identity.ObjectIdentity.init(.buffer, @as(u32, @truncate(@intFromPtr(&packet))), 4);
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, 2, 6);
    var authority = typed_lease.CompletionClaimAuthority.init();
    var token = typed_lease.CompletionToken.init();
    try token.attachClaimAuthority(authority.handle());
    var source = typed_lease.BufferLease.init(buffer, queue, queue, 8, 16, &token);
    try source.transition(queue, .free, .rx);
    try source.transition(queue, .rx, .protocol);
    try source.transition(queue, .protocol, .rx_handoff);
    packet.lease_id = source.lease_id;

    const envelope = try RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 11 },
        &source,
    );
    const typed_claim = source.claimAuthority() orelse return error.TestUnexpectedResult;
    const legacy_claim = envelope.lease.claimAuthority() orelse return error.TestUnexpectedResult;
    const projected_claim = envelope.typed_lease.?.claimAuthority() orelse return error.TestUnexpectedResult;
    try std.testing.expect(envelope.lease.completion_token == null);
    try std.testing.expect(envelope.typed_lease.?.completion_token == null);
    try std.testing.expect(legacy_claim.eql(typed_claim));
    try std.testing.expect(projected_claim.eql(typed_claim));
    var owner_marker: u8 = 0;
    const source_authority: *const typed_lease.OwnerAuthority = @ptrCast(&owner_marker);
    const source_owner_cookie: *const anyopaque = @ptrCast(&owner_marker);
    try envelope.validateAppRuntimeBoundary(
        2,
        target,
        source_authority,
        source_owner_cookie,
        128,
    );
    try legacy_claim.claim(source.lease_id);
    try std.testing.expectError(error.DuplicateCompletion, projected_claim.claim(source.lease_id));
}

test "rx_envelope: RX binding attachment is idempotent and rejects replacement" {
    const target = try typed_identity.AppRuntimeHandle.init(7, 3);
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, 2, 6);
    const first = try binding.BindingSnapshot.init(target, queue, 1, .{
        .owner_cpu = 2,
        .runtime_cpu = 2,
        .co_located = true,
    });
    const replacement = try binding.BindingSnapshot.init(target, queue, 2, .{
        .owner_cpu = 2,
        .runtime_cpu = 4,
        .co_located = false,
    });
    var envelope = RxEnvelope{
        .descriptor = .{
            .queue_id = 2,
            .buffer_id = 0,
            .offset = 0,
            .length = 0,
            .flow_hash = 0,
            .timestamp_ns = 0,
        },
        .packet = null,
        .source_queue_id = 2,
        .target_runtime_id = 7,
        .target_generation = 3,
        .lease = .{ .buffer_id = 0, .owner_queue = 2 },
        .physical_queue_identity = queue,
        .target_identity = target.identity(),
    };

    try envelope.attachBinding(first);
    try envelope.attachBinding(first);
    try std.testing.expectError(error.BindingMismatch, envelope.attachBinding(replacement));
    try std.testing.expectError(error.BindingMismatch, envelope.attachBinding(first.inactive()));
    try envelope.validateBinding(first);
}

test "rx_envelope: RX token-only app boundary still requires source binding" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = 128;
    packet.data_off = 8;
    packet.data_len = 16;
    packet.lease_queue = 2;
    packet.lease_generation = 4;
    packet.owner_core = 2;

    const target = try typed_identity.AppRuntimeHandle.init(9, 3);
    const buffer = try typed_identity.ObjectIdentity.init(.buffer, @as(u32, @truncate(@intFromPtr(&packet))), 4);
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, 2, 6);
    var token = typed_lease.CompletionToken.init();
    var source = typed_lease.BufferLease.init(buffer, queue, queue, 8, 16, &token);
    try source.transition(queue, .free, .rx);
    try source.transition(queue, .rx, .protocol);
    try source.transition(queue, .protocol, .rx_handoff);
    packet.lease_id = source.lease_id;

    const envelope = try RxEnvelope.fromPacketCompatibility(
        2,
        target,
        &packet,
        .{ .flow_hash = 7, .timestamp_ns = 11 },
        &source,
    );
    var owner_marker: u8 = 0;
    const source_authority: *const typed_lease.OwnerAuthority = @ptrCast(&owner_marker);
    const source_owner_cookie: *const anyopaque = @ptrCast(&owner_marker);
    try std.testing.expectError(error.InvalidLease, envelope.validateAppRuntimeBoundary(
        2,
        target,
        source_authority,
        source_owner_cookie,
        128,
    ));
}
