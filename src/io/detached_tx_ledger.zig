//! 分离 TX 终态账本。
//!
//! 该实现有意保持自包含。它跟踪内部
//! 分离传输，同时不改变 ABI、SHM、线缆描述符或现有
//! AppIoLane/TxEnvelope 调用路径。
const std = @import("std");
const lease_state = @import("lease_state.zig");
const detached_tx_record = @import("detached_tx_record.zig");

pub const DetachedTxLedger = detached_tx_record.DetachedTxLedger;

const testing = std.testing;

var default_metadata_completion_sequence = std.atomic.Value(u64).init(0x20_0000);

pub const ObjectDomain = enum { physical_queue, buffer };

pub const AppRuntimeHandle = struct {
    slot: u32,
    generation: u64,

    pub fn same(self: AppRuntimeHandle, other: AppRuntimeHandle) bool {
        return self.slot == other.slot and self.generation == other.generation;
    }
};

pub const ObjectIdentity = struct {
    domain: ObjectDomain,
    slot: u32,
    generation: u64,

    pub fn same(self: ObjectIdentity, other: ObjectIdentity) bool {
        return self.domain == other.domain and self.slot == other.slot and self.generation == other.generation;
    }
};

pub const BindingCapability = struct {
    runtime: AppRuntimeHandle,
    queue: ObjectIdentity,
    binding_epoch: u64,
    token: u64,

    pub fn eql(self: BindingCapability, other: BindingCapability) bool {
        return self.runtime.same(other.runtime) and
            self.queue.same(other.queue) and
            self.binding_epoch == other.binding_epoch and
            self.token == other.token;
    }
};

pub const LedgerError = error{
    InvalidCapacity,
    CapacityFull,
    StaleHandle,
    ForeignLedger,
    InvalidMetadata,
    DuplicateWitness,
    AmbiguousWitness,
    InvalidTransition,
    InvalidTerminalKind,
    TerminalAlreadyClaimed,
    DuplicateCompletion,
    OwnerActionPending,
    TerminalNotReady,
    PinUnderflow,
    PinOverflow,
    InvalidPin,
    WrongReceipt,
    InvalidLeaseId,
    CompletionIncarnationMismatch,
    BindingMismatch,
    ClosedLedger,
    ActiveRecords,
    IdentityExhausted,
    OutOfMemory,
};

/// 终态所有权只被 claim 一次。`.none` 是未 claim 的 CAS
/// 值，绝不被任何 claim 方法接受。
pub const TerminalKind = enum(u8) {
    none = 0,
    completion = 1,
    abort = 2,
    rollback = 3,
};

/// 来源绑定的不可变身份。所有字段都保留在
/// 记录中，以便重绑时能精确统计属于某一来源的记录。
pub const SourceBindingKey = struct {
    app_runtime: AppRuntimeHandle,
    binding_capability: BindingCapability,
    physical_queue: ObjectIdentity,

    pub fn eql(self: SourceBindingKey, other: SourceBindingKey) bool {
        return self.app_runtime.same(other.app_runtime) and
            self.physical_queue.same(other.physical_queue) and
            self.binding_capability.runtime.same(other.binding_capability.runtime) and
            self.binding_capability.queue.same(other.binding_capability.queue) and
            self.binding_capability.binding_epoch == other.binding_capability.binding_epoch and
            self.binding_capability.token == other.binding_capability.token;
    }
};

/// 完整的不可变凭证元数据。它被复制进每个值
/// 快照，且在 `create` 之后绝不被修改。
pub const DetachedTxWitnessMetadata = struct {
    source_binding: SourceBindingKey,
    app_runtime: AppRuntimeHandle,
    binding_capability: BindingCapability,
    physical_queue: ObjectIdentity,
    buffer_identity: ObjectIdentity,
    buffer_generation: u64,
    lease_id: u64,
    offset: u32,
    length: u32,
    packet_buf_reclaim_ticket: u64,
    /// 分离时捕获的 PacketBuf.owner_core。哨兵值表示在
    /// 兼容/测试投影中物理 owner 不可用。
    physical_owner_core: u16 = std.math.maxInt(u16),
    completion_incarnation: u64,
};

pub const WitnessMetadata = DetachedTxWitnessMetadata;
pub const SourceWitness = DetachedTxWitnessMetadata;

/// 这些状态属于私有账本记录。调用方只能通过复制的 `Snapshot`
/// 观察当前标签；没有记录指针会逃逸出去。
pub const State = enum(u8) {
    RESERVED,
    DETACHING,
    PENDING,
    ADOPTING,
    ADOPTED,
    IN_FLIGHT,
    COMPLETING,
    ABORTING,
    DONE,
    ABORTED,
    ORPHANED,
};

pub const DetachedTxKey = struct {
    slot: u32,
    incarnation: u64,
    transfer_id: u64,

    pub fn eql(self: DetachedTxKey, other: DetachedTxKey) bool {
        return self.slot == other.slot and
            self.incarnation == other.incarnation and
            self.transfer_id == other.transfer_id;
    }
};

pub const Snapshot = struct {
    key: DetachedTxKey,
    metadata: DetachedTxWitnessMetadata,
    /// 为 phase-1 API 保留的别名。两个字段是同一个复制而来的
    /// 不可变来源凭证；二者都不是指向记录的指针。
    source_witness: DetachedTxWitnessMetadata,
    state: State,
    phase: State,
    terminal_kind: TerminalKind,
    /// 目标进入 ADOPTING 时捕获的 binding capability。它独立
    /// 于不可变来源凭证，并对目标 abort/completion owner
    /// 命令保持权威。
    target_binding_capability: ?BindingCapability,
    completion_incarnation: u64,
    completed_lease_id: u64,
    callback_pins: u32,
    lease_pins: u32,
    owner_action_pending: bool,
    terminal_receipt_id: u64,
    physical_reclaim_in_progress: bool,
    occupied: bool,
    active_for_binding: bool,
};

/// 运行时诊断使用的纯值生命周期计数器。状态计数
/// 由当前被占用的记录推导；事件计数器在记录复用后仍保留，
/// 且绝不暴露 registry 或 PacketBuf 地址。
pub const LifecycleStats = struct {
    pending: usize = 0,
    adopted: usize = 0,
    in_flight: usize = 0,
    done: usize = 0,
    aborted: usize = 0,
    terminal_duplicate: u64 = 0,
    source_unavailable: u64 = 0,
    rebind_blocked: u64 = 0,
};

pub const Phase = State;

/// completion claim 由固定记录槽位拥有。分离调用方
/// 收到的是以 registry 为键的 capability，而不是原始 authority 指针。
const CompletionClaimAuthority = lease_state.CompletionClaimAuthority;

pub const CompletionClaimHandle = struct {
    ledger: *DetachedTxLedger,
    instance_nonce: u64,
    key: DetachedTxKey,
    /// 从记录 authority 复制而来的不可变凭证。它由
    /// registry 在任何固定槽位 authority 被触及之前检查。
    incarnation: u64,

    pub fn eql(self: CompletionClaimHandle, other: CompletionClaimHandle) bool {
        return self.ledger == other.ledger and
            self.instance_nonce == other.instance_nonce and
            self.key.eql(other.key) and
            self.incarnation == other.incarnation;
    }

    pub fn incarnationId(self: CompletionClaimHandle) u64 {
        return self.incarnation;
    }

    pub fn claim(self: CompletionClaimHandle, lease_id: u64) LedgerError!void {
        return self.ledger.claimDetachedHandle(self, lease_id);
    }

    pub fn wasCompleted(self: CompletionClaimHandle, lease_id: u64) LedgerError!bool {
        return self.ledger.wasCompletedDetachedHandle(self, lease_id);
    }
};

pub const PinKind = enum { callback, lease };

/// pin 收据由账本的 token 表消费。复制此值
/// 不会复制底层 pin；只有第一份副本可以 unpin。
pub const DetachedTxPin = struct {
    ledger: *DetachedTxLedger,
    key: DetachedTxKey,
    instance_nonce: u64,
    kind: PinKind,
    token: u64,

    pub fn unpin(self: DetachedTxPin) LedgerError!void {
        return self.ledger.unpin(self);
    }
};

/// 终态动作的唯一赢家 capability。持有不同 token 的普通句柄和
/// 收据无法确认或完成该记录。
pub const TerminalReceipt = struct {
    ledger: *DetachedTxLedger,
    key: DetachedTxKey,
    instance_nonce: u64,
    kind: TerminalKind,
    token: u64,
    lease_id: u64,
};

pub const DetachedTxHandle = struct {
    /// 账本指针及其不可复用的实例身份，以及完整的
    /// slot/incarnation/transfer 身份。
    ledger: *DetachedTxLedger,
    instance_nonce: u64,
    key: DetachedTxKey,

    pub fn witness(self: DetachedTxHandle) LedgerError!DetachedTxWitness {
        return self.ledger.witness(self);
    }

    pub fn claimHandle(self: DetachedTxHandle) LedgerError!CompletionClaimHandle {
        return self.ledger.claimHandle(self);
    }

    pub fn snapshot(self: DetachedTxHandle) LedgerError!Snapshot {
        return self.ledger.snapshot(self);
    }
};

pub const DetachedTxWitness = struct {
    ledger: *DetachedTxLedger,
    instance_nonce: u64,
    key: DetachedTxKey,
    callback_pin: ?DetachedTxPin = null,
    lease_pin: ?DetachedTxPin = null,
    terminal_receipt: ?TerminalReceipt = null,

    fn handle(self: *const DetachedTxWitness) DetachedTxHandle {
        return .{ .ledger = self.ledger, .instance_nonce = self.instance_nonce, .key = self.key };
    }

    pub fn snapshot(self: *const DetachedTxWitness) LedgerError!Snapshot {
        return self.ledger.snapshot(self.handle());
    }

    pub fn claimHandle(self: *const DetachedTxWitness) LedgerError!CompletionClaimHandle {
        return self.ledger.claimHandle(self.handle());
    }

    pub fn wasCompleted(self: *const DetachedTxWitness) LedgerError!bool {
        const snap = try self.snapshot();
        const claim = try self.claimHandle();
        return claim.wasCompleted(snap.metadata.lease_id) catch |err| switch (err) {
            error.InvalidLeaseId => error.InvalidLeaseId,
            error.StaleGeneration => error.StaleHandle,
            else => error.CompletionIncarnationMismatch,
        };
    }

    pub fn detach(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.transitionHandle(self.handle(), .RESERVED, .DETACHING);
    }

    pub fn pending(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.transitionHandle(self.handle(), .DETACHING, .PENDING);
    }

    pub fn adopt(self: *DetachedTxWitness) LedgerError!void {
        const source = try self.snapshot();
        try self.ledger.claimAdopt(self.handle(), source.metadata.binding_capability);
    }

    pub fn adopted(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.publishAdoption(self.handle());
    }

    pub fn inFlight(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.beginSubmit(self.handle());
    }

    pub fn completing(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.transitionHandle(self.handle(), .IN_FLIGHT, .COMPLETING);
    }

    pub fn abortReserved(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.abortReserved(self.handle());
    }

    pub fn rollback(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.rollbackHandle(self.handle());
    }

    pub fn abort(self: *DetachedTxWitness) LedgerError!void {
        try self.ledger.abortHandle(self.handle());
    }

    pub fn claimCompletion(self: *DetachedTxWitness) LedgerError!void {
        const snap = try self.snapshot();
        self.terminal_receipt = try self.ledger.claimTerminal(self.handle(), .completion, snap.metadata.lease_id);
    }

    pub fn claimAbort(self: *DetachedTxWitness) LedgerError!void {
        self.terminal_receipt = try self.ledger.claimTerminal(self.handle(), .abort, null);
    }

    pub fn claimRollback(self: *DetachedTxWitness) LedgerError!void {
        self.terminal_receipt = try self.ledger.claimTerminal(self.handle(), .rollback, null);
    }

    pub fn beginPhysicalReclaim(self: *DetachedTxWitness) LedgerError!bool {
        const receipt = self.terminal_receipt orelse return error.WrongReceipt;
        return self.ledger.beginPhysicalReclaim(receipt);
    }

    pub fn ownerActionDone(self: *DetachedTxWitness) LedgerError!void {
        const receipt = self.terminal_receipt orelse return error.WrongReceipt;
        try self.ledger.ownerActionDone(receipt);
    }

    pub fn finishTerminal(self: *DetachedTxWitness) LedgerError!void {
        const receipt = self.terminal_receipt orelse return error.WrongReceipt;
        try self.ledger.finishTerminal(receipt);
    }

    pub fn pinCallback(self: *DetachedTxWitness) LedgerError!void {
        if (self.callback_pin != null) return error.InvalidTransition;
        self.callback_pin = try self.ledger.pin(self.handle(), .callback);
    }

    pub fn unpinCallback(self: *DetachedTxWitness) LedgerError!void {
        const pin = self.callback_pin orelse return error.PinUnderflow;
        try self.ledger.unpin(pin);
        self.callback_pin = null;
    }

    pub fn pinLease(self: *DetachedTxWitness) LedgerError!void {
        if (self.lease_pin != null) return error.InvalidTransition;
        self.lease_pin = try self.ledger.pin(self.handle(), .lease);
    }

    pub fn unpinLease(self: *DetachedTxWitness) LedgerError!void {
        const pin = self.lease_pin orelse return error.PinUnderflow;
        try self.ledger.unpin(pin);
        self.lease_pin = null;
    }
};

pub const Handle = DetachedTxHandle;
pub const Witness = DetachedTxWitness;
pub const Ledger = DetachedTxLedger;

fn nextDefaultMetadataCompletionIncarnation() u64 {
    const value = default_metadata_completion_sequence.fetchAdd(1, .monotonic);
    if (value != 0 and value != std.math.maxInt(u64)) return value;
    const next = default_metadata_completion_sequence.fetchAdd(1, .monotonic);
    return if (next == 0 or next == std.math.maxInt(u64)) 1 else next;
}

pub fn defaultMetadata() DetachedTxWitnessMetadata {
    var metadata = metadataFor(0, 0, 0);
    // 兼容性 create() API 没有外部元数据来源，因此其
    // 合成凭证在每次预留时都会获得一个全新的 incarnation。
    metadata.completion_incarnation = nextDefaultMetadataCompletionIncarnation();
    return metadata;
}

pub fn metadataFor(runtime_slot: u32, queue_slot: u32, buffer_slot: u32) DetachedTxWitnessMetadata {
    const runtime: AppRuntimeHandle = .{ .slot = runtime_slot, .generation = 0x1_0000_0000 + @as(u64, runtime_slot) + 1 };
    const queue: ObjectIdentity = .{ .domain = .physical_queue, .slot = queue_slot, .generation = 0x100 + queue_slot + 1 };
    const buffer: ObjectIdentity = .{ .domain = .buffer, .slot = buffer_slot, .generation = 0x200 + buffer_slot + 1 };
    const capability: BindingCapability = .{
        .runtime = runtime,
        .queue = queue,
        .binding_epoch = 0x10 + runtime_slot,
        .token = 0x1000 + runtime_slot,
    };
    return .{
        .source_binding = .{ .app_runtime = runtime, .binding_capability = capability, .physical_queue = queue },
        .app_runtime = runtime,
        .binding_capability = capability,
        .physical_queue = queue,
        .buffer_identity = buffer,
        .buffer_generation = buffer.generation,
        .lease_id = 0x20 + buffer_slot,
        .offset = 8,
        .length = 64,
        .packet_buf_reclaim_ticket = 0x10000 + buffer_slot,
        .completion_incarnation = 0x20000 + buffer_slot,
    };
}

pub fn validMetadata(metadata: DetachedTxWitnessMetadata) bool {
    if (metadata.app_runtime.generation == 0 or
        metadata.physical_queue.generation == 0 or
        metadata.buffer_identity.generation == 0 or
        metadata.buffer_generation == 0 or
        metadata.lease_id == 0 or
        metadata.packet_buf_reclaim_ticket == 0 or
        metadata.completion_incarnation == 0)
        return false;
    if (metadata.physical_queue.domain != .physical_queue or
        metadata.buffer_identity.domain != .buffer)
        return false;
    if (!metadata.source_binding.app_runtime.same(metadata.app_runtime))
        return false;
    if (!metadata.source_binding.physical_queue.same(metadata.source_binding.binding_capability.queue))
        return false;
    if (!metadata.binding_capability.runtime.same(metadata.app_runtime) or
        metadata.binding_capability.binding_epoch == 0 or
        metadata.binding_capability.token == 0)
        return false;
    if (metadata.buffer_identity.generation != metadata.buffer_generation) return false;
    return metadata.source_binding.binding_capability.runtime.same(metadata.binding_capability.runtime) and
        metadata.source_binding.binding_capability.queue.same(metadata.binding_capability.queue) and
        metadata.source_binding.binding_capability.binding_epoch == metadata.binding_capability.binding_epoch and
        metadata.source_binding.binding_capability.token == metadata.binding_capability.token;
}
