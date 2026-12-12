//! detached TX 终端动作的仅值 QueueOwner 命令。
//!
//! 生产者入队稳定的分离句柄与终结回执。命令不保留源 lane、运行时、回调、
//! owner cookie 或借出的租约槽。物理租约与 PacketBuf 变更仍是 QueueOwner 的职责。
const detached = @import("../../io/detached_tx_ledger.zig");
const std = @import("std");

pub const Action = enum {
    source_rollback,
    target_abort,
    complete,
    physical_fallback_reclaim,
    finalize_ack,
};

pub const CommandError = detached.LedgerError || error{
    InvalidCommand,
    WrongDestination,
};

/// 命令携带的源/目标属主身份。该身份是
/// 复制的 capability，绝非指向属主对象的指针。
pub const Destination = union(enum) {
    binding: detached.BindingCapability,
    physical_queue: detached.ObjectIdentity,
    none,
};

pub const TxOwnerCommand = union(enum) {
    source_rollback: struct {
        handle: detached.DetachedTxHandle,
        receipt: detached.TerminalReceipt,
        source: detached.BindingCapability,
    },
    target_abort: struct {
        handle: detached.DetachedTxHandle,
        receipt: detached.TerminalReceipt,
        target: detached.BindingCapability,
    },
    complete: struct {
        handle: detached.DetachedTxHandle,
        receipt: detached.TerminalReceipt,
        owner: detached.BindingCapability,
    },
    physical_fallback_reclaim: struct {
        handle: detached.DetachedTxHandle,
        receipt: detached.TerminalReceipt,
        physical_queue: detached.ObjectIdentity,
    },
    finalize_ack: struct {
        handle: detached.DetachedTxHandle,
        receipt: detached.TerminalReceipt,
    },

    pub fn action(self: TxOwnerCommand) Action {
        return switch (self) {
            .source_rollback => .source_rollback,
            .target_abort => .target_abort,
            .complete => .complete,
            .physical_fallback_reclaim => .physical_fallback_reclaim,
            .finalize_ack => .finalize_ack,
        };
    }

    pub fn handle(self: TxOwnerCommand) detached.DetachedTxHandle {
        return switch (self) {
            inline else => |command| command.handle,
        };
    }

    pub fn receipt(self: TxOwnerCommand) detached.TerminalReceipt {
        return switch (self) {
            inline else => |command| command.receipt,
        };
    }

    pub fn destination(self: TxOwnerCommand) Destination {
        return switch (self) {
            .source_rollback => |command| .{ .binding = command.source },
            .target_abort => |command| .{ .binding = command.target },
            .complete => |command| .{ .binding = command.owner },
            .physical_fallback_reclaim => |command| .{ .physical_queue = command.physical_queue },
            .finalize_ack => .none,
        };
    }

    /// 依据不可变见证与胜出回执校验命令。
    /// 这不做物理变更，且绝不解引用 PacketBuf。
    pub fn validate(self: TxOwnerCommand) CommandError!detached.Snapshot {
        const command_handle = self.handle();
        const command_receipt = self.receipt();
        if (command_receipt.ledger != command_handle.ledger or
            command_receipt.instance_nonce != command_handle.instance_nonce or
            !command_receipt.key.eql(command_handle.key))
            return error.WrongReceipt;

        const snapshot = try command_handle.snapshot();
        if (command_receipt.kind != snapshot.terminal_kind or snapshot.owner_action_pending == false)
            return error.WrongReceipt;

        switch (self) {
            .source_rollback => |command| {
                if (command_receipt.kind != .rollback or snapshot.phase != .ORPHANED)
                    return error.InvalidCommand;
                if (!command.source.eql(snapshot.metadata.binding_capability))
                    return error.WrongDestination;
            },
            .target_abort => |command| {
                if (command_receipt.kind != .abort or snapshot.phase != .ABORTED)
                    return error.InvalidCommand;
                const expected_target = snapshot.target_binding_capability orelse snapshot.metadata.binding_capability;
                if (!command.target.eql(expected_target))
                    return error.WrongDestination;
            },
            .complete => |command| {
                if (command_receipt.kind != .completion or snapshot.phase != .DONE)
                    return error.InvalidCommand;
                const expected_owner = snapshot.target_binding_capability orelse snapshot.metadata.binding_capability;
                if (!command.owner.eql(expected_owner))
                    return error.WrongDestination;
            },
            .physical_fallback_reclaim => |command| {
                if (command_receipt.kind != .abort and command_receipt.kind != .rollback and
                    command_receipt.kind != .completion)
                    return error.InvalidCommand;
                if (snapshot.metadata.physical_owner_core != std.math.maxInt(u16)) {
                    if (command.physical_queue.domain != .physical_queue or
                        command.physical_queue.slot != snapshot.metadata.physical_owner_core)
                        return error.WrongDestination;
                } else if (!command.physical_queue.same(snapshot.metadata.physical_queue)) {
                    return error.WrongDestination;
                }
            },
            .finalize_ack => {},
        }
        return snapshot;
    }
};

pub const Result = enum {
    accepted,
    stale_rejected,
    reclaimed,
    completed,
};

test "tx_owner_command: TX owner command carries only stable terminal values" {
    var ledger = try detached.DetachedTxLedger.init(std.testing.allocator, 1);
    defer ledger.deinit() catch unreachable; // unreachable-proof: test-owned ledger init/deinit is infallible

    const metadata = blk: {
        const value = detached.DetachedTxWitnessMetadata{
            .source_binding = .{
                .app_runtime = .{ .slot = 1, .generation = 2 },
                .binding_capability = .{
                    .runtime = .{ .slot = 1, .generation = 2 },
                    .queue = .{ .domain = .physical_queue, .slot = 3, .generation = 4 },
                    .binding_epoch = 5,
                    .token = 6,
                },
                .physical_queue = .{ .domain = .physical_queue, .slot = 3, .generation = 4 },
            },
            .app_runtime = .{ .slot = 1, .generation = 2 },
            .binding_capability = .{
                .runtime = .{ .slot = 1, .generation = 2 },
                .queue = .{ .domain = .physical_queue, .slot = 3, .generation = 4 },
                .binding_epoch = 5,
                .token = 6,
            },
            .physical_queue = .{ .domain = .physical_queue, .slot = 3, .generation = 4 },
            .buffer_identity = .{ .domain = .buffer, .slot = 7, .generation = 8 },
            .buffer_generation = 8,
            .lease_id = 9,
            .offset = 10,
            .length = 11,
            .packet_buf_reclaim_ticket = 12,
            .completion_incarnation = 13,
        };
        break :blk value;
    };
    const handle = try ledger.reserve(metadata);
    try ledger.abortReserved(handle);
    const receipt = try ledger.claimTerminal(handle, .abort, null);
    const command = TxOwnerCommand{ .target_abort = .{
        .handle = handle,
        .receipt = receipt,
        .target = metadata.binding_capability,
    } };
    _ = try command.validate();
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}

test "tx_owner_command: TX owner command accepts completion physical fallback" {
    var ledger = try detached.DetachedTxLedger.init(std.testing.allocator, 1);
    defer ledger.deinit() catch unreachable; // unreachable-proof: test-owned ledger init/deinit is infallible

    const runtime: detached.AppRuntimeHandle = .{ .slot = 4, .generation = 5 };
    const queue: detached.ObjectIdentity = .{ .domain = .physical_queue, .slot = 6, .generation = 7 };
    const capability: detached.BindingCapability = .{
        .runtime = runtime,
        .queue = queue,
        .binding_epoch = 8,
        .token = 9,
    };
    const metadata = detached.DetachedTxWitnessMetadata{
        .source_binding = .{
            .app_runtime = runtime,
            .binding_capability = capability,
            .physical_queue = queue,
        },
        .app_runtime = runtime,
        .binding_capability = capability,
        .physical_queue = queue,
        .buffer_identity = .{ .domain = .buffer, .slot = 10, .generation = 11 },
        .buffer_generation = 11,
        .lease_id = 12,
        .offset = 13,
        .length = 14,
        .packet_buf_reclaim_ticket = 15,
        .completion_incarnation = 16,
    };
    const handle = try ledger.reserve(metadata);
    var witness = try ledger.witness(handle);
    try witness.detach();
    try witness.pending();
    try witness.adopt();
    try witness.adopted();
    try witness.inFlight();
    try witness.completing();
    const receipt = try ledger.claimTerminal(handle, .completion, metadata.lease_id);

    const command = TxOwnerCommand{ .physical_fallback_reclaim = .{
        .handle = handle,
        .receipt = receipt,
        .physical_queue = queue,
    } };
    _ = try command.validate();
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}

test "tx_owner_command: TX owner command validates the recorded target capability" {
    var ledger = try detached.DetachedTxLedger.init(std.testing.allocator, 1);
    defer ledger.deinit() catch unreachable; // unreachable-proof: test-owned ledger init/deinit is infallible

    const metadata = blk: {
        const runtime: detached.AppRuntimeHandle = .{ .slot = 1, .generation = 2 };
        const queue: detached.ObjectIdentity = .{ .domain = .physical_queue, .slot = 3, .generation = 4 };
        const capability: detached.BindingCapability = .{
            .runtime = runtime,
            .queue = queue,
            .binding_epoch = 5,
            .token = 6,
        };
        break :blk detached.DetachedTxWitnessMetadata{
            .source_binding = .{ .app_runtime = runtime, .binding_capability = capability, .physical_queue = queue },
            .app_runtime = runtime,
            .binding_capability = capability,
            .physical_queue = queue,
            .buffer_identity = .{ .domain = .buffer, .slot = 7, .generation = 8 },
            .buffer_generation = 8,
            .lease_id = 9,
            .offset = 10,
            .length = 11,
            .packet_buf_reclaim_ticket = 12,
            .completion_incarnation = 13,
        };
    };
    const handle = try ledger.reserve(metadata);
    var witness = try ledger.witness(handle);
    try witness.detach();
    try witness.pending();
    const target = detached.BindingCapability{
        .runtime = .{ .slot = 99, .generation = 100 },
        .queue = metadata.physical_queue,
        .binding_epoch = 55,
        .token = 66,
    };
    try ledger.claimAdopt(handle, target);
    try ledger.publishAdoption(handle);
    try witness.abort();
    const receipt = try ledger.claimTerminal(handle, .abort, null);

    const stale = TxOwnerCommand{ .target_abort = .{
        .handle = handle,
        .receipt = receipt,
        .target = metadata.binding_capability,
    } };
    try std.testing.expectError(error.WrongDestination, stale.validate());
    const current = TxOwnerCommand{ .target_abort = .{
        .handle = handle,
        .receipt = receipt,
        .target = target,
    } };
    _ = try current.validate();
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}
