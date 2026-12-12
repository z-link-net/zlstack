//! io/detached_tx_ledger.zig 内联测试外迁（批次 1）
//! 注意：数据面 TX 生命周期权威。本文件只含测试；生产语义与
//! detached_tx_ledger.zig 完全一致，仅将 defaultMetadata/metadataFor 暴露为 pub
//! 供测试引用（Zig 0.16 无 pub test 修饰符）。
const std = @import("std");
const testing = std.testing;
const ledger_mod = @import("../io/detached_tx_ledger.zig");

const DetachedTxLedger = ledger_mod.DetachedTxLedger;
const State = ledger_mod.State;
const TerminalKind = ledger_mod.TerminalKind;
const defaultMetadata = ledger_mod.defaultMetadata;
const metadataFor = ledger_mod.metadataFor;
test "detached_tx_ledger: detached TX lifecycle exposes every hidden state through value snapshots" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const handle = try ledger.create();
    var witness = try ledger.witness(handle);

    try testing.expectEqual(State.RESERVED, (try witness.snapshot()).state);
    try testing.expect(ledger.activeForBinding(defaultMetadata().source_binding) != 0);
    try testing.expectEqual(@as(usize, 1), ledger.activeCount());

    try witness.detach();
    try testing.expectEqual(State.DETACHING, (try witness.snapshot()).state);
    try witness.pending();
    try testing.expectEqual(State.PENDING, (try witness.snapshot()).state);
    try witness.adopt();
    try testing.expectEqual(State.ADOPTING, (try witness.snapshot()).state);
    try witness.adopted();
    try testing.expectEqual(State.ADOPTED, (try witness.snapshot()).state);
    try witness.inFlight();
    try testing.expectEqual(State.IN_FLIGHT, (try witness.snapshot()).state);
    try witness.completing();
    try testing.expectEqual(State.COMPLETING, (try witness.snapshot()).state);

    try witness.pinCallback();
    try witness.pinLease();
    try witness.claimCompletion();
    const terminal = try witness.snapshot();
    try testing.expectEqual(State.DONE, terminal.state);
    try testing.expectEqual(TerminalKind.completion, terminal.terminal_kind);
    try testing.expectEqual(@as(u32, 1), terminal.callback_pins);
    try testing.expectEqual(@as(u32, 1), terminal.lease_pins);
    try testing.expect(ledger.activeForBinding(defaultMetadata().source_binding) != 0);
    try testing.expectEqual(@as(usize, 1), ledger.activeCount());

    try testing.expectError(error.TerminalAlreadyClaimed, witness.claimAbort());
    try testing.expectError(error.OwnerActionPending, witness.finishTerminal());
    try witness.unpinCallback();
    try testing.expect(ledger.activeForBinding(defaultMetadata().source_binding) != 0);
    try testing.expectEqual(@as(usize, 1), ledger.activeCount());
    try witness.unpinLease();
    try testing.expectError(error.OwnerActionPending, witness.finishTerminal());
    _ = try witness.beginPhysicalReclaim();
    try witness.ownerActionDone();
    try witness.finishTerminal();
    try testing.expectError(error.StaleHandle, witness.snapshot());
}

test "detached_tx_ledger: terminal kind is a one-time CAS and abort/orphan states are distinct" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 2);
    defer ledger.deinit() catch unreachable;

    const aborted_handle = try ledger.create();
    var aborted = try ledger.witness(aborted_handle);
    try aborted.pinLease();
    try aborted.abortReserved();
    try aborted.claimAbort();
    try testing.expectEqual(State.ABORTED, (try aborted.snapshot()).state);
    try testing.expectEqual(TerminalKind.abort, (try aborted.snapshot()).terminal_kind);
    try testing.expectError(error.TerminalAlreadyClaimed, aborted.claimRollback());
    try testing.expect((try aborted.snapshot()).active_for_binding);
    try testing.expectEqual(@as(usize, 1), ledger.activeCount());
    try aborted.unpinLease();
    _ = try aborted.beginPhysicalReclaim();
    try aborted.ownerActionDone();
    try aborted.finishTerminal();

    const orphaned_handle = try ledger.create();
    var orphaned = try ledger.witness(orphaned_handle);
    try orphaned.pinLease();
    try orphaned.detach();
    try orphaned.pending();
    try orphaned.rollback();
    try orphaned.claimRollback();
    try testing.expectEqual(State.ORPHANED, (try orphaned.snapshot()).state);
    try testing.expectEqual(TerminalKind.rollback, (try orphaned.snapshot()).terminal_kind);
    try orphaned.unpinLease();
    _ = try orphaned.beginPhysicalReclaim();
    try orphaned.ownerActionDone();
    try orphaned.finishTerminal();
}

test "detached_tx_ledger: callback and lease pins keep a terminal slot until both are released" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const handle = try ledger.create();
    var witness = try ledger.witness(handle);
    try witness.pinCallback();
    try witness.pinLease();
    try witness.abortReserved();
    try witness.claimAbort();

    try testing.expect(ledger.activeForBinding(defaultMetadata().source_binding) != 0);
    try testing.expectEqual(@as(usize, 1), ledger.activeCount());
    try testing.expectError(error.CapacityFull, ledger.create());
    try witness.unpinCallback();
    try testing.expect(ledger.activeForBinding(defaultMetadata().source_binding) != 0);
    try testing.expectEqual(@as(usize, 1), ledger.activeCount());
    try testing.expectError(error.CapacityFull, ledger.create());
    try witness.unpinLease();
    try testing.expectError(error.OwnerActionPending, witness.finishTerminal());
    _ = try witness.beginPhysicalReclaim();
    try witness.ownerActionDone();
    try witness.finishTerminal();

    const replacement = try ledger.create();
    var replacement_witness = try ledger.witness(replacement);
    try replacement_witness.abortReserved();
    try replacement_witness.claimAbort();
    _ = try replacement_witness.beginPhysicalReclaim();
    try replacement_witness.ownerActionDone();
    try replacement_witness.finishTerminal();
    try testing.expect(replacement.key.incarnation != handle.key.incarnation);
    try testing.expect(replacement.key.slot == handle.key.slot);
}

test "detached_tx_ledger: handles and witnesses reject stale incarnation and transfer identity" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const first = try ledger.create();
    var first_witness = try ledger.witness(first);
    try first_witness.pinLease();
    try first_witness.abortReserved();
    try first_witness.claimAbort();
    try first_witness.unpinLease();
    _ = try first_witness.beginPhysicalReclaim();
    try first_witness.ownerActionDone();
    try first_witness.finishTerminal();
    try testing.expectEqual(@as(usize, 0), ledger.activeCount());

    const second = try ledger.create();
    try testing.expectError(error.StaleHandle, ledger.witness(first));
    try testing.expectError(error.StaleHandle, first_witness.snapshot());
    try testing.expectError(error.StaleHandle, ledger.snapshot(first));
    try testing.expect(second.key.transfer_id != first.key.transfer_id);
    var second_witness = try ledger.witness(second);
    try second_witness.abortReserved();
    try second_witness.claimAbort();
    _ = try second_witness.beginPhysicalReclaim();
    try second_witness.ownerActionDone();
    try second_witness.finishTerminal();
}

test "detached_tx_ledger: invalid lifecycle transitions and pin underflow fail closed" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const handle = try ledger.create();
    var witness = try ledger.witness(handle);
    try testing.expectError(error.InvalidTransition, witness.pending());
    try testing.expectError(error.PinUnderflow, witness.unpinCallback());
    try witness.detach();
    try testing.expectError(error.InvalidTransition, witness.adopted());
    try witness.pending();
    try witness.adopt();
    try witness.adopted();
    try witness.inFlight();
    try witness.completing();
    try witness.pinLease();
    try witness.claimCompletion();
    try witness.unpinLease();
    _ = try witness.beginPhysicalReclaim();
    try witness.ownerActionDone();
    try witness.finishTerminal();
}

test "detached_tx_ledger: binding scoped counts and snapshots retain complete immutable witness metadata" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 3);
    defer ledger.deinit() catch unreachable;

    const first_metadata = metadataFor(1, 2, 3);
    const second_metadata = metadataFor(2, 4, 5);
    const first = try ledger.createWithMetadata(first_metadata);
    const second = try ledger.createWithMetadata(first_metadata);
    const third = try ledger.createWithMetadata(second_metadata);

    try testing.expectEqual(@as(usize, 2), ledger.activeForBinding(first_metadata.source_binding));
    try testing.expectEqual(@as(usize, 1), ledger.activeForBinding(second_metadata.source_binding));
    try testing.expectEqual(@as(usize, 2), try ledger.activeForBindingHandle(first));
    try testing.expectEqual(first_metadata, (try ledger.snapshot(first)).metadata);
    try testing.expectEqual(@as(u64, first_metadata.app_runtime.generation), (try ledger.snapshot(first)).metadata.app_runtime.generation);
    try testing.expectEqual(first_metadata.packet_buf_reclaim_ticket, (try ledger.snapshot(first)).metadata.packet_buf_reclaim_ticket);

    var foreign_ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer foreign_ledger.deinit() catch unreachable;
    try testing.expectError(error.ForeignLedger, foreign_ledger.witness(first));
    try testing.expectError(error.ForeignLedger, foreign_ledger.snapshot(first));
    try testing.expectError(error.ForeignLedger, foreign_ledger.activeForBindingHandle(first));

    var first_witness = try ledger.witness(first);
    try first_witness.abortReserved();
    try first_witness.claimAbort();
    _ = try first_witness.beginPhysicalReclaim();
    try first_witness.ownerActionDone();
    try first_witness.finishTerminal();
    var second_witness = try ledger.witness(second);
    try second_witness.abortReserved();
    try second_witness.claimAbort();
    _ = try second_witness.beginPhysicalReclaim();
    try second_witness.ownerActionDone();
    try second_witness.finishTerminal();
    var third_witness = try ledger.witness(third);
    try third_witness.abortReserved();
    try third_witness.claimAbort();
    _ = try third_witness.beginPhysicalReclaim();
    try third_witness.ownerActionDone();
    try third_witness.finishTerminal();
}

test "detached_tx_ledger: abort paths are strict and terminal decision stays separate from reclaim" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const reserved = try ledger.create();
    var reserved_witness = try ledger.witness(reserved);
    try testing.expectError(error.InvalidTransition, reserved_witness.abort());
    try testing.expectError(error.InvalidTransition, reserved_witness.rollback());
    try reserved_witness.detach();
    try testing.expectError(error.InvalidTransition, reserved_witness.abort());
    try reserved_witness.abortReserved();
    try testing.expectError(error.InvalidTransition, reserved_witness.abortReserved());
    try reserved_witness.claimAbort();
    _ = try reserved_witness.beginPhysicalReclaim();
    try reserved_witness.ownerActionDone();
    try reserved_witness.finishTerminal();

    const pending = try ledger.create();
    var pending_witness = try ledger.witness(pending);
    try pending_witness.detach();
    try pending_witness.pending();
    try testing.expectError(error.InvalidTransition, pending_witness.abortReserved());
    try testing.expectError(error.InvalidTransition, pending_witness.abort());
    try pending_witness.rollback();
    try testing.expectError(error.InvalidTransition, pending_witness.rollback());
    try pending_witness.claimRollback();
    _ = try pending_witness.beginPhysicalReclaim();
    try pending_witness.ownerActionDone();
    try pending_witness.finishTerminal();

    const adopting = try ledger.create();
    var adopting_witness = try ledger.witness(adopting);
    try adopting_witness.detach();
    try adopting_witness.pending();
    try adopting_witness.adopt();
    try testing.expectError(error.InvalidTransition, adopting_witness.abortReserved());
    try testing.expectError(error.InvalidTransition, adopting_witness.rollback());
    try testing.expectError(error.InvalidTransition, adopting_witness.abort());
    try adopting_witness.adopted();
    try adopting_witness.abort();
    try testing.expectError(error.InvalidTransition, adopting_witness.abort());
    try adopting_witness.claimAbort();
    _ = try adopting_witness.beginPhysicalReclaim();
    try adopting_witness.ownerActionDone();
    try adopting_witness.finishTerminal();

    const completing = try ledger.create();
    var completing_witness = try ledger.witness(completing);
    try completing_witness.detach();
    try completing_witness.pending();
    try completing_witness.adopt();
    try completing_witness.adopted();
    try completing_witness.inFlight();
    try completing_witness.completing();
    try testing.expectError(error.InvalidTransition, completing_witness.abortReserved());
    try testing.expectError(error.InvalidTransition, completing_witness.rollback());
    try testing.expectError(error.InvalidTransition, completing_witness.abort());
    try completing_witness.claimCompletion();
    try testing.expectError(error.OwnerActionPending, completing_witness.finishTerminal());
    _ = try completing_witness.beginPhysicalReclaim();
    try completing_witness.ownerActionDone();
    try completing_witness.finishTerminal();
}

test "detached_tx_ledger: metadata validation, deinit quiescence, and identity exhaustion fail closed" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    var invalid = defaultMetadata();
    invalid.buffer_generation += 1;
    try testing.expectError(error.InvalidMetadata, ledger.createWithMetadata(invalid));

    const handle = try ledger.create();
    try testing.expectError(error.ActiveRecords, ledger.deinit());
    var witness = try ledger.witness(handle);
    try witness.abortReserved();
    try witness.claimAbort();
    _ = try witness.beginPhysicalReclaim();
    try witness.ownerActionDone();
    try witness.finishTerminal();
    try ledger.deinit();

    var exhausted_slot = try DetachedTxLedger.init(testing.allocator, 1);
    defer exhausted_slot.deinit() catch unreachable;
    exhausted_slot.slots[0].key.incarnation = std.math.maxInt(u64);
    try testing.expectError(error.IdentityExhausted, exhausted_slot.create());
    exhausted_slot.slots[0].key.incarnation = 0;
    exhausted_slot.next_transfer_id = std.math.maxInt(u64);
    try testing.expectError(error.IdentityExhausted, exhausted_slot.create());
    try exhausted_slot.deinit();
}

test "detached_tx_ledger: detached claim projection cannot preempt terminal receipt" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const metadata = metadataFor(10, 11, 12);
    const handle = try ledger.reserve(metadata);
    var witness = try ledger.witness(handle);
    try witness.detach();
    try witness.pending();
    try witness.adopt();
    try witness.adopted();
    try witness.inFlight();
    try witness.completing();

    const claim = try ledger.claimHandle(handle);
    try testing.expectError(error.InvalidTransition, claim.claim(metadata.lease_id));
    const before = try ledger.snapshot(handle);
    try testing.expectEqual(TerminalKind.none, before.terminal_kind);
    try testing.expect(!before.owner_action_pending);

    const receipt = try ledger.claimTerminal(handle, .completion, metadata.lease_id);
    try testing.expect(try claim.wasCompleted(metadata.lease_id));
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}

test "detached_tx_ledger: stable completion claim is source-independent and stale-safe" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const source = metadataFor(7, 8, 9);
    const handle = try ledger.reserve(source);
    const claim = try ledger.claimHandle(handle);
    try testing.expectEqual(source.completion_incarnation, (try ledger.snapshot(handle)).completion_incarnation);
    try testing.expect(!(try claim.wasCompleted(source.lease_id)));

    var witness = try ledger.witness(handle);
    try witness.detach();
    try ledger.publishDetach(handle);
    try ledger.claimAdopt(handle, source.binding_capability);
    try ledger.publishAdoption(handle);
    try ledger.beginSubmit(handle);
    try witness.completing();
    const receipt = try ledger.claimTerminal(handle, .completion, source.lease_id);
    try testing.expect(try claim.wasCompleted(source.lease_id));
    try testing.expectEqual(State.DONE, (try ledger.snapshot(handle)).phase);
    try testing.expectError(error.DuplicateCompletion, claim.claim(source.lease_id));

    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
    try testing.expectError(error.CompletionIncarnationMismatch, ledger.reserve(source));
    var replacement_metadata = source;
    replacement_metadata.completion_incarnation += 1;
    const replacement = try ledger.reserve(replacement_metadata);
    try testing.expectEqual(@as(u32, handle.key.slot), replacement.key.slot);
    try testing.expect(replacement.key.incarnation != handle.key.incarnation);
    try testing.expectEqual(replacement_metadata.completion_incarnation, (try ledger.snapshot(replacement)).completion_incarnation);
    try testing.expectError(error.StaleHandle, claim.wasCompleted(source.lease_id));
    var stale_transfer = handle;
    stale_transfer.key.transfer_id += 1;
    try testing.expectError(error.StaleHandle, ledger.publishDetach(stale_transfer));
    try testing.expectEqual(State.RESERVED, (try ledger.snapshot(replacement)).phase);
    try ledger.abortReserved(replacement);
    const replacement_receipt = try ledger.claimTerminal(replacement, .abort, null);
    _ = try ledger.beginPhysicalReclaim(replacement_receipt);
    try ledger.ownerActionDone(replacement_receipt);
    try ledger.finishTerminal(replacement_receipt);
}

test "detached_tx_ledger: unified phase API rejects half-complete terminal handling and requeues unsent" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const reserved = try ledger.reserve(defaultMetadata());
    var witness = try ledger.witness(reserved);
    try testing.expectError(error.InvalidTransition, ledger.claimTerminal(reserved, .completion, null));
    try witness.detach();
    try ledger.publishDetach(reserved);
    try testing.expectEqual(State.PENDING, (try ledger.snapshot(reserved)).phase);
    try ledger.claimAdopt(reserved, defaultMetadata().binding_capability);
    try testing.expectError(error.InvalidTransition, ledger.claimTerminal(reserved, .completion, null));
    try ledger.publishAdoption(reserved);
    try ledger.beginSubmit(reserved);
    try ledger.requeueUnsent(reserved);
    try testing.expectEqual(State.ADOPTED, (try ledger.snapshot(reserved)).phase);
    try ledger.beginSubmit(reserved);
    try witness.completing();
    const receipt = try ledger.claimTerminal(reserved, .completion, defaultMetadata().lease_id);
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}

test "detached_tx_ledger: value pins and owner action form a terminal reuse barrier" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const handle = try ledger.reserve(defaultMetadata());
    const callback_pin = try ledger.pin(handle, .callback);
    const lease_pin = try ledger.pin(handle, .lease);
    try ledger.abortReserved(handle);
    const receipt = try ledger.claimTerminal(handle, .abort, null);
    try testing.expectError(error.OwnerActionPending, ledger.finishTerminal(receipt));
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try testing.expectError(error.TerminalNotReady, ledger.finishTerminal(receipt));
    try testing.expectError(error.CapacityFull, ledger.reserve(defaultMetadata()));
    try ledger.unpin(callback_pin);
    try testing.expectError(error.TerminalNotReady, ledger.finishTerminal(receipt));
    try ledger.unpin(lease_pin);
    try ledger.finishTerminal(receipt);
    const replacement = try ledger.reserve(defaultMetadata());
    try ledger.abortReserved(replacement);
    const replacement_receipt = try ledger.claimTerminal(replacement, .abort, null);
    _ = try ledger.beginPhysicalReclaim(replacement_receipt);
    try ledger.ownerActionDone(replacement_receipt);
    try ledger.finishTerminal(replacement_receipt);
}

test "detached_tx_ledger: completion and abort claims are mutually exclusive" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 2);
    defer ledger.deinit() catch unreachable;

    const reserved = try ledger.reserve(defaultMetadata());
    try testing.expectError(error.InvalidTransition, ledger.claimTerminal(reserved, .completion, null));
    try ledger.abortReserved(reserved);
    const receipt = try ledger.claimTerminal(reserved, .abort, null);
    try testing.expectError(error.TerminalAlreadyClaimed, ledger.claimTerminal(reserved, .completion, null));
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);

    const detaching = try ledger.reserve(defaultMetadata());
    var witness = try ledger.witness(detaching);
    try witness.detach();
    try testing.expectError(error.InvalidTransition, ledger.claimTerminal(detaching, .completion, null));
    try witness.abortReserved();
    try witness.claimAbort();
    _ = try witness.beginPhysicalReclaim();
    try witness.ownerActionDone();
    try witness.finishTerminal();
}

test "detached_tx_ledger: pin receipts and terminal winner receipts reject copies and losers" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const handle = try ledger.reserve(defaultMetadata());
    const pin = try ledger.pin(handle, .lease);
    var wrong_pin = pin;
    wrong_pin.kind = .callback;
    try testing.expectError(error.WrongReceipt, ledger.unpin(wrong_pin));
    try testing.expectEqual(@as(u32, 1), (try ledger.snapshot(handle)).lease_pins);
    try ledger.unpin(pin);
    try testing.expectError(error.InvalidPin, ledger.unpin(pin));

    try ledger.abortReserved(handle);
    const winner = try ledger.claimTerminal(handle, .abort, null);
    var loser = winner;
    loser.token += 1;
    try testing.expectError(error.WrongReceipt, ledger.ownerActionDone(loser));
    try testing.expectError(error.WrongReceipt, ledger.finishTerminal(loser));
    _ = try ledger.beginPhysicalReclaim(winner);
    try ledger.ownerActionDone(winner);
    try ledger.finishTerminal(winner);
}

test "detached_tx_ledger: adopting failure returns to pending or aborts without terminal shortcut" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const metadata = defaultMetadata();
    const handle = try ledger.reserve(metadata);
    var witness = try ledger.witness(handle);
    try witness.detach();
    try ledger.publishDetach(handle);
    try ledger.claimAdopt(handle, metadata.binding_capability);
    try testing.expectError(error.InvalidTransition, ledger.claimTerminal(handle, .completion, null));
    try ledger.returnToPending(handle);
    try ledger.claimAdopt(handle, metadata.binding_capability);
    try ledger.abortAdoption(handle);
    const receipt = try ledger.claimTerminal(handle, .abort, null);
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}

test "detached_tx_ledger: instance, lease, and completion incarnation prevent ABA reuse" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    const metadata = defaultMetadata();
    const old_handle = try ledger.reserve(metadata);
    const old_claim = try ledger.claimHandle(old_handle);
    try ledger.abortReserved(old_handle);
    const old_receipt = try ledger.claimTerminal(old_handle, .abort, null);
    _ = try ledger.beginPhysicalReclaim(old_receipt);
    _ = try ledger.beginPhysicalReclaim(old_receipt);
    try ledger.ownerActionDone(old_receipt);
    try ledger.finishTerminal(old_receipt);

    var replacement_metadata = metadata;
    replacement_metadata.completion_incarnation += 1;
    const reused = try ledger.reserve(replacement_metadata);
    try testing.expectError(error.StaleHandle, old_claim.wasCompleted(metadata.lease_id));
    try ledger.abortReserved(reused);
    const reused_receipt = try ledger.claimTerminal(reused, .abort, null);
    _ = try ledger.beginPhysicalReclaim(reused_receipt);
    _ = try ledger.beginPhysicalReclaim(reused_receipt);
    try ledger.ownerActionDone(reused_receipt);
    try ledger.finishTerminal(reused_receipt);
    try ledger.deinit();

    try testing.expectError(error.StaleHandle, ledger.snapshot(old_handle));
    try testing.expectError(error.ClosedLedger, ledger.reserve(metadata));

    ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;
    const replacement = try ledger.reserve(metadata);
    try testing.expectError(error.StaleHandle, ledger.snapshot(old_handle));
    try testing.expectEqual(State.RESERVED, (try ledger.snapshot(replacement)).phase);
    const claim = try ledger.claimHandle(replacement);
    var wrong_claim = claim;
    wrong_claim.incarnation += 1;
    try testing.expectError(error.CompletionIncarnationMismatch, wrong_claim.wasCompleted(metadata.lease_id));
    const wrong_lease: u64 = 0;
    try testing.expectError(error.InvalidTransition, claim.claim(wrong_lease));
    try ledger.abortReserved(replacement);
    const receipt = try ledger.claimTerminal(replacement, .abort, null);
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
}

test "detached_tx_ledger: physical fallback claim preserves rollback terminal path" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const metadata = metadataFor(4, 5, 6);
    const handle = try ledger.reserve(metadata);
    var witness = try ledger.witness(handle);
    try witness.detach();
    try witness.pending();
    try witness.rollback();

    const receipt = try ledger.claimPhysicalFallback(handle);
    const terminal = try ledger.snapshot(handle);
    try testing.expectEqual(State.ORPHANED, terminal.phase);
    try testing.expectEqual(TerminalKind.rollback, terminal.terminal_kind);
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
    try testing.expectEqual(@as(usize, 0), ledger.activeCount());
}

test "detached_tx_ledger: packet witness lookup returns the active stable handle" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 1);
    defer ledger.deinit() catch unreachable;

    const metadata = metadataFor(7, 8, 9);
    const handle = try ledger.reserve(metadata);
    const found = try ledger.findByPacketWitness(
        metadata.packet_buf_reclaim_ticket,
        @intCast(metadata.buffer_generation),
        metadata.lease_id,
    );
    try testing.expect(found != null);
    try testing.expect(found.?.key.eql(handle.key));

    const receipt = try ledger.claimPhysicalFallback(handle);
    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
    try testing.expect((try ledger.findByPacketWitness(
        metadata.packet_buf_reclaim_ticket,
        @intCast(metadata.buffer_generation),
        metadata.lease_id,
    )) == null);
}

test "detached_tx_ledger: lifecycle stats are value-only and survive record reuse" {
    var ledger = try DetachedTxLedger.init(testing.allocator, 2);
    defer ledger.deinit() catch unreachable;

    const pending = try ledger.reserve(defaultMetadata());
    var pending_witness = try ledger.witness(pending);
    try pending_witness.detach();
    try pending_witness.pending();

    const adopted = try ledger.reserve(metadataFor(12, 13, 14));
    var adopted_witness = try ledger.witness(adopted);
    try adopted_witness.detach();
    try adopted_witness.pending();
    try adopted_witness.adopt();
    try adopted_witness.adopted();

    var stats = ledger.lifecycleStats();
    try testing.expectEqual(@as(usize, 1), stats.pending);
    try testing.expectEqual(@as(usize, 1), stats.adopted);
    try testing.expectEqual(@as(usize, 0), stats.in_flight);
    try testing.expectEqual(@as(usize, 0), stats.done);
    try testing.expectEqual(@as(usize, 0), stats.aborted);

    ledger.noteSourceUnavailable();
    ledger.noteRebindBlocked();
    try testing.expectError(error.InvalidTransition, ledger.claimTerminal(pending, .abort, null));
    try pending_witness.rollback();
    const receipt = try ledger.claimTerminal(pending, .rollback, null);
    try testing.expectError(error.TerminalAlreadyClaimed, ledger.claimTerminal(pending, .abort, null));
    stats = ledger.lifecycleStats();
    try testing.expectEqual(@as(usize, 1), stats.aborted);
    try testing.expectEqual(@as(u64, 1), stats.source_unavailable);
    try testing.expectEqual(@as(u64, 1), stats.rebind_blocked);
    try testing.expectEqual(@as(u64, 1), stats.terminal_duplicate);

    _ = try ledger.beginPhysicalReclaim(receipt);
    try ledger.ownerActionDone(receipt);
    try ledger.finishTerminal(receipt);
    try adopted_witness.abort();
    const adopted_receipt = try ledger.claimTerminal(adopted, .abort, null);
    _ = try ledger.beginPhysicalReclaim(adopted_receipt);
    try ledger.ownerActionDone(adopted_receipt);
    try ledger.finishTerminal(adopted_receipt);
}
