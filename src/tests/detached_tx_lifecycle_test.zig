//! 分离 TX 生命周期边界的可执行契约测试。
const std = @import("std");
const ledger_mod = @import("../io/detached_tx_ledger.zig");

const TestFixture = struct {
    ledger: ledger_mod.DetachedTxLedger,
    source_alive: bool = true,
    physical_owner_alive: bool = true,
    next_completion_incarnation: u64 = 0x90000,
    terminal_receipt: ?ledger_mod.TerminalReceipt = null,
    callback_pin: ?ledger_mod.DetachedTxPin = null,
    lease_pin: ?ledger_mod.DetachedTxPin = null,

    fn init() !TestFixture {
        return .{
            .ledger = try ledger_mod.DetachedTxLedger.init(std.testing.allocator, 1),
        };
    }

    fn deinit(self: *TestFixture) void {
        // 测试会刻意演练物理属主 teardown 失败。不要
        // 将该预期错误变成第二次 teardown 尝试。
        if (self.ledger.activeCount() == 0) {
            self.ledger.deinit() catch {};
        }
    }

    fn metadata(self: *TestFixture) ledger_mod.DetachedTxWitnessMetadata {
        const runtime: ledger_mod.AppRuntimeHandle = .{ .slot = 7, .generation = 0x10007 };
        const queue: ledger_mod.ObjectIdentity = .{
            .domain = .physical_queue,
            .slot = 3,
            .generation = 0x103,
        };
        const buffer: ledger_mod.ObjectIdentity = .{
            .domain = .buffer,
            .slot = 11,
            .generation = 0x20b,
        };
        const capability: ledger_mod.BindingCapability = .{
            .runtime = runtime,
            .queue = queue,
            .binding_epoch = 0x17,
            .token = 0x7003,
        };
        const incarnation = self.next_completion_incarnation;
        self.next_completion_incarnation += 1;
        return .{
            .source_binding = .{
                .app_runtime = runtime,
                .binding_capability = capability,
                .physical_queue = queue,
            },
            .app_runtime = runtime,
            .binding_capability = capability,
            .physical_queue = queue,
            .buffer_identity = buffer,
            .buffer_generation = buffer.generation,
            .lease_id = 0x7011,
            .offset = 8,
            .length = 64,
            .packet_buf_reclaim_ticket = 0x5011,
            .completion_incarnation = incarnation,
        };
    }

    fn detachTypedTx(self: *TestFixture) !ledger_mod.DetachedTxHandle {
        if (!self.source_alive) return error.SourceLaneDestroyed;
        if (!self.physical_owner_alive) return error.PhysicalOwnerDestroyed;
        const handle = try self.ledger.reserve(self.metadata());
        var witness = try self.ledger.witness(handle);
        try witness.detach();
        try witness.pending();
        return handle;
    }

    fn destroySourceLogicalLane(self: *TestFixture) !void {
        self.source_alive = false;
    }

    fn claimCompletion(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        var witness = try self.ledger.witness(handle);
        var snapshot = try witness.snapshot();
        if (snapshot.state == .RESERVED) {
            try witness.detach();
            try witness.pending();
            snapshot = try witness.snapshot();
        }
        if (snapshot.state == .DETACHING) {
            try witness.pending();
            snapshot = try witness.snapshot();
        }
        if (snapshot.state == .PENDING) {
            try witness.adopt();
            try witness.adopted();
            try witness.inFlight();
            try witness.completing();
        } else if (snapshot.state == .ADOPTING) {
            try witness.adopted();
            try witness.inFlight();
            try witness.completing();
        } else if (snapshot.state == .ADOPTED) {
            try witness.inFlight();
            try witness.completing();
        } else if (snapshot.state == .IN_FLIGHT) {
            try witness.completing();
        }
        const completing = try self.ledger.snapshot(handle);
        self.terminal_receipt = try self.ledger.claimTerminal(
            handle,
            .completion,
            completing.metadata.lease_id,
        );
    }

    fn ownerActionDone(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        _ = handle;
        const receipt = self.terminal_receipt orelse return error.WrongReceipt;
        _ = try self.ledger.beginPhysicalReclaim(receipt);
        try self.ledger.ownerActionDone(receipt);
    }

    fn finishTerminal(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        _ = handle;
        const receipt = self.terminal_receipt orelse return error.WrongReceipt;
        try self.ledger.finishTerminal(receipt);
    }

    fn pinCallback(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        if (self.callback_pin != null) return error.InvalidTransition;
        self.callback_pin = try self.ledger.pin(handle, .callback);
    }

    fn unpinCallback(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        _ = handle;
        const pin = self.callback_pin orelse return error.PinUnderflow;
        try self.ledger.unpin(pin);
        self.callback_pin = null;
    }

    fn pinLease(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        if (self.lease_pin != null) return error.InvalidTransition;
        self.lease_pin = try self.ledger.pin(handle, .lease);
    }

    fn unpinLease(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        _ = handle;
        const pin = self.lease_pin orelse return error.PinUnderflow;
        try self.ledger.unpin(pin);
        self.lease_pin = null;
    }

    fn complete(self: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
        try self.claimCompletion(handle);
        try self.ownerActionDone(handle);
        try self.finishTerminal(handle);
    }

    fn deinitPhysicalOwner(self: *TestFixture) !void {
        if (!self.physical_owner_alive) return;
        if (self.ledger.activeCount() != 0) return error.ActiveRecords;
        try self.ledger.deinit();
        self.physical_owner_alive = false;
    }
};

fn expectStaleHandle(fixture: *TestFixture, handle: ledger_mod.DetachedTxHandle) !void {
    try std.testing.expectError(error.StaleHandle, fixture.ledger.snapshot(handle));
}

test "detached_tx_lifecycle: source logical lane destroy keeps detached terminal record valid" {
    var fixture = try TestFixture.init();
    defer fixture.deinit();

    const handle = try fixture.detachTypedTx();
    try fixture.destroySourceLogicalLane();

    _ = try fixture.ledger.snapshot(handle);
    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());

    try fixture.claimCompletion(handle);
    try fixture.pinCallback(handle);
    try fixture.pinLease(handle);
    try fixture.ownerActionDone(handle);
    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());

    try fixture.unpinCallback(handle);
    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());

    try fixture.unpinLease(handle);
    try fixture.finishTerminal(handle);
    try std.testing.expectEqual(@as(usize, 0), fixture.ledger.activeCount());
    try fixture.deinitPhysicalOwner();
}

test "detached_tx_lifecycle: owner action must finish before physical owner deinit" {
    var fixture = try TestFixture.init();
    defer fixture.deinit();

    const handle = try fixture.detachTypedTx();
    try fixture.claimCompletion(handle);

    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());
    try fixture.ownerActionDone(handle);
    try fixture.finishTerminal(handle);
    try fixture.deinitPhysicalOwner();
}

test "detached_tx_lifecycle: terminal decision pins and finish reclaim gate physical owner deinit" {
    var fixture = try TestFixture.init();
    defer fixture.deinit();

    const handle = try fixture.detachTypedTx();
    try fixture.claimCompletion(handle);
    try fixture.pinCallback(handle);
    try fixture.pinLease(handle);

    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());

    try fixture.ownerActionDone(handle);
    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());

    try fixture.unpinCallback(handle);
    try std.testing.expectError(error.ActiveRecords, fixture.deinitPhysicalOwner());

    try fixture.unpinLease(handle);
    try fixture.finishTerminal(handle);
    try fixture.deinitPhysicalOwner();
}

test "detached_tx_lifecycle: stale detached complete and pin cannot mutate a replacement record" {
    var fixture = try TestFixture.init();
    defer fixture.deinit();

    const stale = try fixture.detachTypedTx();
    try fixture.claimCompletion(stale);
    try fixture.ownerActionDone(stale);
    try fixture.finishTerminal(stale);

    const reused = try fixture.detachTypedTx();
    const before = try fixture.ledger.snapshot(reused);
    try std.testing.expectEqual(@as(usize, 1), fixture.ledger.activeCount());

    try expectStaleHandle(&fixture, stale);
    try std.testing.expect(stale.key.slot == reused.key.slot);
    try std.testing.expect(stale.key.incarnation != reused.key.incarnation);
    try std.testing.expect(stale.key.transfer_id != reused.key.transfer_id);

    try std.testing.expectError(error.StaleHandle, fixture.ownerActionDone(stale));
    const after_owner_action = try fixture.ledger.snapshot(reused);
    try std.testing.expectEqual(before, after_owner_action);
    try std.testing.expectEqual(@as(usize, 1), fixture.ledger.activeCount());

    try std.testing.expectError(error.StaleHandle, fixture.finishTerminal(stale));
    const after_finish = try fixture.ledger.snapshot(reused);
    try std.testing.expectEqual(before, after_finish);
    try std.testing.expectEqual(@as(usize, 1), fixture.ledger.activeCount());

    try std.testing.expectError(error.StaleHandle, fixture.claimCompletion(stale));
    const after_claim = try fixture.ledger.snapshot(reused);
    try std.testing.expectEqual(before, after_claim);
    try std.testing.expectEqual(@as(usize, 1), fixture.ledger.activeCount());

    try std.testing.expectError(error.StaleHandle, fixture.complete(stale));
    const after_complete = try fixture.ledger.snapshot(reused);
    try std.testing.expectEqual(before, after_complete);
    try std.testing.expectEqual(@as(usize, 1), fixture.ledger.activeCount());

    try std.testing.expectError(error.StaleHandle, fixture.pinCallback(stale));
    const after_pin = try fixture.ledger.snapshot(reused);
    try std.testing.expectEqual(before, after_pin);
    try std.testing.expectEqual(@as(usize, 1), fixture.ledger.activeCount());

    try fixture.complete(reused);
    try std.testing.expectEqual(@as(usize, 0), fixture.ledger.activeCount());
}
