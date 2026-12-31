//! 原子的进程内 TX 交接单元。
//! 在类型化迁移期间，包元数据与其 PacketBuf 保持兼容。
const descriptor = @import("../dispatch/descriptor_dispatch.zig");
const lease_mod = @import("buffer_lease.zig");
const typed_identity = @import("../runtime/core/object_identity.zig");
const typed_lease = @import("lease_state.zig");
const detached_tx_ledger = @import("detached_tx_ledger.zig");
const binding = @import("../runtime/core/binding_snapshot.zig");
const std = @import("std");
const zlink = @import("zlink");

pub const TxEnvelopeError = error{
    NullPacket,
    DescriptorMismatch,
    QueueMismatch,
    BufferMismatch,
    BoundsViolation,
    StaleGeneration,
    StaleLease,
    OwnerMismatch,
    WrongDomain,
    InvalidLease,
    BindingMismatch,
};

pub const TxEnvelope = struct {
    descriptor: descriptor.PacketDescriptor,
    /// 为现有 AppRuntimeIo 生产者保留的遗留载荷引用。
    packet: ?*zlink.buffer.PacketBuf,
    source_queue_id: u32,
    lease: lease_mod.BufferLease,

    /// `validate` 与 `validateTypedBoundary` 需要类型化字段。
    /// 保留可选表示是为了让旧的结构体字面量继续编译，
    /// 并可选择使用显式的 `validateLegacy` 适配器。
    buffer_identity: ?typed_identity.ObjectIdentity = null,
    physical_queue_identity: ?typed_identity.ObjectIdentity = null,
    /// 内部 binding 快照。它绝不会被序列化进 SHM/IPC ABI。
    binding_snapshot: ?binding.BindingSnapshot = null,
    /// 内部 detached 传输 capability。它仅存在于进程本地，绝不会
    /// 序列化进 ABI/SHM。副本保留相同的 registry 身份。
    detached: ?detached_tx_ledger.DetachedTxHandle = null,
    /// 类型化 detached 记录必须使用与来源无关的 registry 句柄；
    /// 没有来源 lane 指针或回调上下文跨过此信封。
    typed_lease: ?typed_lease.BufferLease = null,
    /// 仅在目标 AppRuntimeIo 已原子地同步类型化逻辑 owner、遗留投影
    /// 与 PacketBuf lease_queue 之后才置位。
    adopted: bool = false,

    /// 附加为此 TX 交接选定的不可变 binding 快照。
    pub fn attachBinding(self: *TxEnvelope, snapshot: binding.BindingSnapshot) TxEnvelopeError!void {
        if (!snapshot.active) return error.BindingMismatch;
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

    /// 附加与来源无关的 detached capability。仅对完全相同的 registry
    /// 句柄，重复附加才是幂等的。
    pub fn attachDetached(self: *TxEnvelope, handle: detached_tx_ledger.DetachedTxHandle) TxEnvelopeError!void {
        _ = handle.snapshot() catch return error.StaleLease;
        if (self.detached) |existing| {
            if (!existing.key.eql(handle.key) or
                existing.instance_nonce != handle.instance_nonce or
                existing.ledger != handle.ledger)
                return error.InvalidLease;
            return;
        }
        self.detached = handle;
    }

    pub fn detachedHandle(self: *const TxEnvelope) ?detached_tx_ledger.DetachedTxHandle {
        return self.detached;
    }

    pub fn clearDetached(self: *TxEnvelope) void {
        self.detached = null;
    }

    /// value 绝不是冻结 ABI 或 SHM 描述符的一部分。
    pub fn bindingCapability(self: *const TxEnvelope) ?binding.BindingCapability {
        return if (self.binding_snapshot) |snapshot| snapshot.capability else null;
    }

    /// 对照当前活跃的物理绑定校验不可变 capability。
    /// AppRuntime 代际与 binding epoch 保持相互独立。
    pub fn validateBinding(self: *const TxEnvelope, snapshot: binding.BindingSnapshot) TxEnvelopeError!void {
        const attached = self.binding_snapshot orelse return error.BindingMismatch;
        if (!attached.active or !snapshot.active) return error.BindingMismatch;
        if (!attached.capability.runtime.same(snapshot.capability.runtime) or
            !attached.capability.queue.same(snapshot.capability.queue) or
            attached.capability.binding_epoch != snapshot.capability.binding_epoch or
            attached.capability.token != snapshot.capability.token)
            return error.BindingMismatch;
        snapshot.validate(
            attached.capability.runtime,
            attached.capability.queue,
            attached.capability.binding_epoch,
            attached.capability.token,
        ) catch return error.BindingMismatch;
    }

    /// 严格类型化校验。缺少类型化字段即为无效信封，
    /// 而不是回退到遗留检查的借口。
    pub fn validate(self: *const TxEnvelope, queue_id: u32, buffer_bytes: ?u32) TxEnvelopeError!void {
        try self.validateLegacyPacket(queue_id, buffer_bytes);
        const packet = self.packet orelse return error.NullPacket;
        try self.validateTypedFields(@as(u32, @truncate(@intFromPtr(packet))), buffer_bytes);
    }

    /// 面向类型化之前 Queue Owner 生产者的显式兼容适配器。
    pub fn validateLegacy(self: *const TxEnvelope, queue_id: u32, buffer_bytes: ?u32) TxEnvelopeError!void {
        try self.validateLegacyPacket(queue_id, buffer_bytes);
    }

    pub fn valid(self: *const TxEnvelope, queue_id: u32) bool {
        self.validate(queue_id, null) catch return false;
        return true;
    }

    pub fn validLegacy(self: *const TxEnvelope, queue_id: u32) bool {
        self.validateLegacy(queue_id, null) catch return false;
        return true;
    }

    /// 在 AppRuntimeIo 采用该描述符之前使用的严格边界。
    pub fn validateTypedBoundary(self: *const TxEnvelope, queue_id: u32, buffer_bytes: u32) TxEnvelopeError!void {
        try self.validate(queue_id, buffer_bytes);
    }

    /// 记录将要采用此 TX 租约的逻辑 AppRuntimeIo。物理 queue 身份
    /// 保持不可变；仅转移队列本地逻辑 owner。
    pub fn markAdopted(self: *TxEnvelope, owner_queue: typed_identity.ObjectIdentity) TxEnvelopeError!void {
        if (owner_queue.domain != .physical_queue) return error.WrongDomain;
        if (owner_queue.generation == 0) return error.StaleGeneration;
        if (owner_queue.slot != self.descriptor.queue_id) return error.QueueMismatch;
        const packet = self.packet orelse return error.NullPacket;
        if (@as(u32, packet.lease_queue) != self.source_queue_id and
            @as(u32, packet.lease_queue) != owner_queue.slot)
            return error.QueueMismatch;
        try self.validateTypedBoundary(owner_queue.slot, std.math.maxInt(u32));

        const physical_queue = self.physical_queue_identity orelse return error.InvalidLease;
        const buffer = self.buffer_identity orelse return error.InvalidLease;
        var lease = self.typed_lease orelse return error.InvalidLease;
        // `source_queue_id` 是当前逻辑租约 owner。包可能在先前的队列交接
        // 之后到达此处，因此其不可变的物理回收队列允许不同于该逻辑 owner。
        if (physical_queue.domain != .physical_queue or physical_queue.generation == 0)
            return error.QueueMismatch;
        if (buffer.domain != .buffer or buffer.slot != self.descriptor.buffer_id)
            return error.BufferMismatch;
        if (buffer.generation != self.descriptor.generation or buffer.generation == 0)
            return error.StaleGeneration;
        if (lease.state != .tx) return error.InvalidLease;
        if (!lease.physical_queue.same(physical_queue) or !lease.identity.same(buffer))
            return error.StaleGeneration;
        if (lease.lease_id != self.descriptor.lease_id or lease.offset != self.descriptor.offset or
            lease.length != self.descriptor.length)
            return error.StaleLease;
        if (lease.logical_owner.domain != .physical_queue or lease.logical_owner.generation == 0)
            return error.OwnerMismatch;

        self.lease.adopt(.tx, self.lease.lease_id, owner_queue.slot) catch |err| return switch (err) {
            error.InvalidTransition => error.InvalidLease,
            error.StaleLease => error.StaleLease,
            error.AlreadyReleased => error.InvalidLease,
            error.MissingCompletionClaim => error.InvalidLease,
        };
        lease.logical_owner = owner_queue;
        self.typed_lease = lease;
        packet.lease_queue = @intCast(owner_queue.slot);
        packet.lease_generation = self.lease.generation;
        packet.lease_id = self.lease.lease_id;
        self.adopted = true;
    }

    fn targetOwned(self: *const TxEnvelope) TxEnvelopeError!bool {
        if (self.detached) |handle| {
            const snapshot = handle.snapshot() catch return error.InvalidLease;
            return switch (snapshot.phase) {
                .ADOPTED, .IN_FLIGHT, .COMPLETING, .DONE => true,
                .RESERVED, .DETACHING, .PENDING, .ADOPTING, .ABORTING, .ABORTED, .ORPHANED => false,
            };
        }
        return self.adopted;
    }

    fn validateLegacyPacket(self: *const TxEnvelope, queue_id: u32, buffer_bytes: ?u32) TxEnvelopeError!void {
        const target_owned = try self.targetOwned();
        const packet = self.packet orelse return error.NullPacket;
        const packet_id = @as(u32, @truncate(@intFromPtr(packet)));
        if (self.descriptor.queue_id != queue_id)
            return error.QueueMismatch;
        if (self.descriptor.buffer_id != packet_id or self.lease.buffer_id != packet_id)
            return error.BufferMismatch;
        if (self.descriptor.offset != packet.data_off or self.descriptor.length != packet.data_len)
            return error.DescriptorMismatch;
        if (self.lease.owner != .tx or
            (if (target_owned)
                self.lease.owner_queue != self.descriptor.queue_id
            else
                (self.lease.owner_queue != self.source_queue_id and
                    self.lease.owner_queue != self.descriptor.queue_id)))
            return error.OwnerMismatch;
        if (self.lease.generation != self.descriptor.generation or
            self.lease.lease_id != self.descriptor.lease_id)
            return error.StaleLease;
        if (target_owned) {
            if (@as(u32, packet.lease_queue) != self.descriptor.queue_id) return error.QueueMismatch;
        } else if (@as(u32, packet.lease_queue) != self.source_queue_id and
            @as(u32, packet.lease_queue) != self.descriptor.queue_id)
        {
            return error.QueueMismatch;
        }

        const bounds = buffer_bytes orelse if (packet.buf_len != 0) @as(u32, packet.buf_len) else null;
        if (bounds) |limit| {
            const end = @as(u64, self.descriptor.offset) + @as(u64, self.descriptor.length);
            if (end > limit) return error.BoundsViolation;
        }
    }

    fn validateTypedFields(self: *const TxEnvelope, packet_id: u32, buffer_bytes: ?u32) TxEnvelopeError!void {
        const buffer = self.buffer_identity orelse return error.InvalidLease;
        const queue = self.physical_queue_identity orelse return error.InvalidLease;
        const lease = self.typed_lease orelse return error.InvalidLease;
        const target_owned = try self.targetOwned();

        if (buffer.domain != .buffer) return error.WrongDomain;
        if (buffer.slot != packet_id) return error.BufferMismatch;
        if (buffer.generation != self.descriptor.generation or buffer.generation == 0)
            return error.StaleGeneration;
        if (queue.domain != .physical_queue or queue.generation == 0)
            return error.QueueMismatch;
        if (lease.state != .tx) return error.InvalidLease;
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
            (if (target_owned)
                lease.logical_owner.slot != self.descriptor.queue_id
            else
                (lease.logical_owner.slot != self.source_queue_id and
                    lease.logical_owner.slot != self.descriptor.queue_id)))
            return error.QueueMismatch;

        const limit = buffer_bytes orelse std.math.maxInt(u32);
        if (self.detached) |handle| {
            const snapshot = handle.snapshot() catch return error.InvalidLease;
            if (snapshot.metadata.buffer_identity.slot != buffer.slot or
                snapshot.metadata.buffer_identity.generation != buffer.generation or
                snapshot.metadata.buffer_generation != self.descriptor.generation or
                snapshot.metadata.lease_id != self.descriptor.lease_id or
                snapshot.metadata.offset != self.descriptor.offset or
                snapshot.metadata.length != self.descriptor.length or
                lease.completion_incarnation != snapshot.metadata.completion_incarnation)
                return error.StaleLease;
            if (lease.state != .tx) return error.InvalidLease;
            if (lease.offset +| lease.length > limit) return error.BoundsViolation;
            return;
        }
        lease.validate(lease.logical_owner, .tx, limit) catch |err| return switch (err) {
            error.WrongDomain => error.WrongDomain,
            error.SlotMismatch => error.QueueMismatch,
            error.StaleGeneration => error.StaleGeneration,
            error.InvalidGeneration => error.StaleGeneration,
            error.OwnerMismatch => error.OwnerMismatch,
            error.InvalidTransition, error.DuplicateCompletion, error.MissingCompletionToken, error.UnboundToken, error.TokenAlreadyBound, error.BindingMismatch => error.InvalidLease,
            error.InvalidBounds => error.BoundsViolation,
            error.InvalidLeaseId => error.InvalidLease,
        };
    }
};

test "tx_envelope: TX envelope keeps descriptor and PacketBuf paired" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 8;
    packet.data_len = 32;
    packet.lease_queue = 2;
    const item = TxEnvelope{
        .descriptor = .{
            .queue_id = 2,
            .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))),
            .offset = 8,
            .length = 32,
            .flow_hash = 7,
            .timestamp_ns = 9,
            .generation = 1,
            .lease_id = 1,
        },
        .packet = &packet,
        .source_queue_id = 2,
        .lease = .{ .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .owner = .tx, .generation = 1, .lease_id = 1, .owner_queue = 2 },
    };
    try item.validateLegacy(2, 64);
    try std.testing.expect(item.validLegacy(2));
}

test "tx_envelope: TX envelope rejects owner, stale, queue, and bounds mismatches" {
    var bytes: [128]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_off = 4;
    packet.data_len = 12;
    packet.lease_queue = 2;
    const item = TxEnvelope{
        .descriptor = .{ .queue_id = 2, .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .offset = 4, .length = 12, .flow_hash = 0, .timestamp_ns = 0, .generation = 2, .lease_id = 4 },
        .packet = &packet,
        .source_queue_id = 2,
        .lease = .{ .buffer_id = @as(u32, @truncate(@intFromPtr(&packet))), .owner = .tx, .generation = 2, .lease_id = 4, .owner_queue = 2 },
    };
    try std.testing.expectError(error.QueueMismatch, item.validateLegacy(3, null));
    try std.testing.expectError(error.BoundsViolation, item.validateLegacy(2, 8));
    packet.lease_queue = 9;
    try std.testing.expectError(error.QueueMismatch, item.validateLegacy(2, null));
}

test "tx_envelope: TX binding attachment is idempotent and rejects replacement" {
    const runtime = try typed_identity.AppRuntimeHandle.init(7, 3);
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, 2, 6);
    const first = try binding.BindingSnapshot.init(runtime, queue, 1, .{
        .owner_cpu = 2,
        .runtime_cpu = 2,
        .co_located = true,
    });
    const replacement = try binding.BindingSnapshot.init(runtime, queue, 2, .{
        .owner_cpu = 2,
        .runtime_cpu = 4,
        .co_located = false,
    });
    var envelope = TxEnvelope{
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
        .lease = .{ .buffer_id = 0, .owner_queue = 2 },
        .physical_queue_identity = queue,
    };

    try envelope.attachBinding(first);
    try envelope.attachBinding(first);
    try std.testing.expectError(error.BindingMismatch, envelope.attachBinding(replacement));
    try std.testing.expectError(error.BindingMismatch, envelope.attachBinding(first.inactive()));
    try envelope.validateBinding(first);
}
