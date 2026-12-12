//! lease_state 内联测试外迁（批次 1）
const std = @import("std");
const identity = @import("../runtime/core/object_identity.zig");
const binding_snapshot = @import("../runtime/core/binding_snapshot.zig");
const lease_state = @import("../io/lease_state.zig");

const LeaseState = lease_state.LeaseState;
const LeaseError = lease_state.LeaseError;
const OwnerAuthority = lease_state.OwnerAuthority;
const CompletionClaim = lease_state.CompletionClaim;
const CompletionClaimAuthority = lease_state.CompletionClaimAuthority;
const CompletionClaimHandle = lease_state.CompletionClaimHandle;
const CompletionToken = lease_state.CompletionToken;
const BufferLease = lease_state.BufferLease;

test "lease_state: completion token rejects a stale binding capability" {
    const runtime = try identity.AppRuntimeHandle.init(5, 7);
    const queue = try identity.ObjectIdentity.init(.physical_queue, 3, 1);
    const first = try binding_snapshot.BindingSnapshot.init(runtime, queue, 1, .{
        .owner_cpu = 2,
        .runtime_cpu = 2,
        .co_located = true,
    });
    const second = try binding_snapshot.BindingSnapshot.init(runtime, queue, 2, .{
        .owner_cpu = 2,
        .runtime_cpu = 4,
        .co_located = false,
    });
    var token = CompletionToken.init();
    try token.attachBinding(first.capability);
    try token.validateCapability(first.capability);
    try std.testing.expectError(error.BindingMismatch, token.validateCapability(second.capability));
}

test "lease_state: lease accepts only valid transition" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 2, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 9, 4);
    const owner = try identity.ObjectIdentity.init(.app_runtime, 7, 3);
    var token = CompletionToken.init();
    var lease = BufferLease.init(buffer, queue, owner, 8, 16, &token);

    try std.testing.expectError(error.OwnerMismatch, lease.transition(queue, .free, .rx));
    try lease.transition(owner, .free, .rx);
    try std.testing.expectError(error.InvalidTransition, lease.transition(owner, .free, .protocol));
    try lease.transition(owner, .rx, .protocol);
    try lease.transition(owner, .protocol, .app);
    try std.testing.expectError(error.InvalidTransition, lease.transition(owner, .app, .tx));
}

test "lease_state: duplicate completion is rejected across copied leases" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    var token = CompletionToken.init();
    var lease = BufferLease.init(buffer, queue, owner, 0, 8, &token);
    try lease.transition(owner, .free, .rx);
    try lease.transition(owner, .rx, .protocol);
    try lease.transition(owner, .protocol, .tx);
    try lease.transition(owner, .tx, .completion);
    const completion_id = lease.lease_id;

    var copied = lease;
    try copied.completeToFree(owner, completion_id);
    try std.testing.expectError(error.DuplicateCompletion, lease.completeToFree(owner, completion_id));
    try std.testing.expectEqual(LeaseState.free, copied.state);
}

test "lease_state: completion token cannot replace a projected compatibility claim" {
    var token = CompletionToken.init();
    const canonical = token.claimStorage();
    var replacement = CompletionClaim.init();

    try std.testing.expectError(error.TokenAlreadyBound, token.attachClaim(&replacement));
    try std.testing.expectEqual(@intFromPtr(canonical), @intFromPtr(token.claimStorage()));
}

test "lease_state: binding preserves a projected compatibility claim" {
    var owner: u8 = 0;
    const owner_cookie: *const anyopaque = @ptrCast(&owner);
    const authority: *const OwnerAuthority = @ptrCast(&owner);
    var token = CompletionToken.init();
    const canonical = token.claimStorage();

    try token.bind(authority, owner_cookie, 4, 17, 9);
    try std.testing.expectEqual(@intFromPtr(canonical), @intFromPtr(token.claimStorage()));
    try token.claimLegacy(17, 9, 31);
    try std.testing.expect(canonical.wasCompleted(31));
    try std.testing.expectError(error.DuplicateCompletion, token.claimCompletion(32));
}

test "lease_state: completion token cannot attach after binding" {
    var owner: u8 = 0;
    const owner_cookie: *const anyopaque = @ptrCast(&owner);
    const authority: *const OwnerAuthority = @ptrCast(&owner);
    var token = CompletionToken.init();
    var claim = CompletionClaim.init();

    try token.bind(authority, owner_cookie, 4, 17, 9);
    try std.testing.expectError(error.TokenAlreadyBound, token.attachClaim(&claim));
}

test "lease_state: completion token rejects replacing an attached claim" {
    var token = CompletionToken.init();
    var first = CompletionClaim.init();
    var second = CompletionClaim.init();

    try token.attachClaim(&first);
    try std.testing.expectError(error.TokenAlreadyBound, token.attachClaim(&second));
    try token.attachClaim(&first);
}

test "lease_state: relinquished completion token cannot attach or bind again" {
    var owner: u8 = 0;
    const owner_cookie: *const anyopaque = @ptrCast(&owner);
    const authority: *const OwnerAuthority = @ptrCast(&owner);
    var token = CompletionToken.init();
    var claim = CompletionClaim.init();

    try token.attachClaim(&claim);
    _ = token.relinquishClaim() orelse return error.TestUnexpectedResult;
    try std.testing.expectError(error.UnboundToken, token.attachClaim(&claim));
    try std.testing.expectError(error.UnboundToken, token.bind(authority, owner_cookie, 4, 17, 9));
}

test "lease_state: repeated claim attach cannot restore completion authority" {
    var token = CompletionToken.init();
    var claim = CompletionClaim.init();

    try token.attachClaim(&claim);
    // 仅在声明被使用之前，重复同一 attach 才是无害的。
    try token.attachClaim(&claim);
    try token.claimCompletion(17);
    try std.testing.expectError(error.DuplicateCompletion, token.claimCompletion(18));
    try token.attachClaim(&claim);

    _ = token.relinquishClaim() orelse return error.TestUnexpectedResult;
    try std.testing.expectError(error.UnboundToken, token.attachClaim(&claim));
    try std.testing.expectError(error.UnboundToken, token.claimCompletion(19));
}

test "lease_state: completion token requires one binding and rejects rebinding" {
    var owner: u8 = 0;
    const owner_cookie: *const anyopaque = @ptrCast(&owner);
    const authority: *const OwnerAuthority = @ptrCast(&owner);
    var token = CompletionToken.init();
    try std.testing.expectError(error.UnboundToken, token.validateBinding(authority, owner_cookie, 4, 17, 9));
    try token.bind(authority, owner_cookie, 4, 17, 9);

    try token.claimFor(authority, owner_cookie, 4, 17, 9, 5);
    // 第二个回调不得仅仅因为一份陈旧/损坏的副本携带不同的 lease id
    // 就替换第一次声明。
    try std.testing.expectError(error.DuplicateCompletion, token.claimFor(authority, owner_cookie, 4, 17, 9, 6));
    try std.testing.expectError(error.StaleGeneration, token.claimFor(authority, owner_cookie, 4, 17, 8, 7));
    try std.testing.expectError(error.TokenAlreadyBound, token.bind(authority, owner_cookie, 4, 17, 10));

    // 复用的账本槽位会获得新的 token 对象，而不是重新绑定
    // 陈旧信封仍引用的 token。
    var next = CompletionToken.init();
    try next.bind(authority, owner_cookie, 4, 17, 10);
    try next.claimFor(authority, owner_cookie, 4, 17, 10, 1);
}

test "lease_state: detached stable claim survives source token relinquish" {
    var authority = CompletionClaimAuthority.init();
    const source_handle = authority.handle();
    var source_token = CompletionToken.init();
    try source_token.attachClaimAuthority(source_handle);
    const detached_handle = try source_token.relinquishClaimAuthority() orelse return error.TestUnexpectedResult;

    try std.testing.expect(source_handle.eql(detached_handle));
    try detached_handle.claim(41);
    try std.testing.expectError(error.DuplicateCompletion, detached_handle.claim(42));
}

test "lease_state: completion claim storage is attached by pointer, never copied" {
    var claim = CompletionClaim.init();
    var token = CompletionToken.init();
    try token.attachClaim(&claim);
    try std.testing.expectEqual(@intFromPtr(&claim), @intFromPtr(token.claimStorage()));

    const first = token.relinquishClaim() orelse return error.TestUnexpectedResult;
    var target = CompletionToken.init();
    try target.attachClaim(first);
    try target.claimCompletion(7);
    try std.testing.expectError(error.DuplicateCompletion, claim.claim(8));
}

test "lease_state: typed lease copies retain one detached completion claim" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    var claim = CompletionClaim.init();
    var token = CompletionToken.init();
    try token.attachClaim(&claim);
    var source = BufferLease.init(buffer, queue, owner, 0, 8, &token);
    try source.transition(owner, .free, .rx);
    try source.transition(owner, .rx, .protocol);
    try source.transition(owner, .protocol, .tx);
    try source.transition(owner, .tx, .completion);

    var target = source;
    source.completion_claim = &claim;
    source.completion_incarnation = claim.incarnationId();
    target.completion_token = null;
    target.completion_claim = null;
    target.completion_incarnation = 0;
    _ = token.relinquishClaim() orelse return error.TestUnexpectedResult;
    try target.attachCompletionClaim(&claim);
    const completion_id = target.lease_id;
    try target.completeToFree(owner, completion_id);
    try std.testing.expectError(error.DuplicateCompletion, source.completeToFree(owner, completion_id));
}

test "lease_state: stable claim survives source token and lease clear" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    var authority = CompletionClaimAuthority.init();
    const handle = authority.handle();
    var detached: BufferLease = undefined;

    {
        var token = CompletionToken.init();
        try token.attachClaimAuthority(handle);
        var source = BufferLease.init(buffer, queue, owner, 0, 8, &token);
        try source.transition(owner, .free, .rx);
        try source.transition(owner, .rx, .protocol);
        try source.transition(owner, .protocol, .tx);
        try source.transition(owner, .tx, .completion);
        detached = source;
        _ = try source.relinquishCompletionAuthority();
        _ = try token.relinquishClaimAuthority();
        try std.testing.expect(token.claimAuthority() == null);
        try std.testing.expectEqual(@as(u64, 0), token.incarnationId());
        try std.testing.expectError(error.UnboundToken, source.attachCompletionAuthority(handle));
        try detached.detachCompletionAuthority(handle);
        try std.testing.expect(source.completion_token == null);
        try std.testing.expect(source.completion_claim == null);
        try std.testing.expect(source.completion_authority == null);
        try std.testing.expect(detached.completion_token == null);
        try std.testing.expect(detached.completion_claim == null);
        try std.testing.expect(detached.completion_authority != null);
    }

    const completion_id = detached.lease_id;
    try detached.completeToFree(owner, completion_id);
    try std.testing.expectEqual(LeaseState.free, detached.state);
}

test "lease_state: typed raw relinquish and detach retain stable completion metadata" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.app_runtime, 7, 3);
    var authority = CompletionClaimAuthority.init();
    const handle = authority.handle();
    var token = CompletionToken.init();
    try token.attachClaimAuthority(handle);
    var lease = BufferLease.init(buffer, queue, owner, 4, 8, &token);
    const without_raw = lease;
    lease.completion_claim = &authority.claim;

    // typed 的 raw API 只清 raw，不套用 legacy 的全清语义。
    try std.testing.expectEqual(&authority.claim, lease.relinquishCompletionClaim().?);
    try std.testing.expectEqualDeep(without_raw, lease);
    try std.testing.expect(lease.relinquishCompletionClaim() == null);
    try std.testing.expectEqualDeep(without_raw, lease);

    lease.completion_claim = &authority.claim;
    try lease.detachCompletionAuthority(handle);
    try std.testing.expect(lease.completion_token == null);
    try std.testing.expect(lease.completion_claim == null);
    try std.testing.expect(handle.eql(lease.completion_authority.?));
    try std.testing.expectEqual(handle.incarnation, lease.completion_incarnation);
    try std.testing.expect(!lease.completion_relinquished);
    var detached = without_raw;
    detached.completion_token = null;
    try std.testing.expectEqualDeep(detached, lease);
}

test "lease_state: old stable claim handle fails closed after authority reset" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    var authority = CompletionClaimAuthority.init();
    const old_handle = authority.handle();
    var old_token = CompletionToken.init();
    try old_token.attachClaimAuthority(old_handle);
    var old_lease = BufferLease.init(buffer, queue, owner, 0, 8, &old_token);
    try old_lease.transition(owner, .free, .rx);
    try old_lease.transition(owner, .rx, .protocol);
    try old_lease.transition(owner, .protocol, .tx);
    try old_lease.transition(owner, .tx, .completion);
    _ = try old_token.relinquishClaimAuthority();

    authority.reset();
    const new_handle = authority.handle();
    var new_token = CompletionToken.init();
    try new_token.attachClaimAuthority(new_handle);
    var new_lease = BufferLease.init(buffer, queue, owner, 0, 8, &new_token);
    try new_lease.transition(owner, .free, .rx);
    try new_lease.transition(owner, .rx, .protocol);
    try new_lease.transition(owner, .protocol, .tx);
    try new_lease.transition(owner, .tx, .completion);

    try std.testing.expectError(error.StaleGeneration, old_lease.completeToFree(owner, old_lease.lease_id));
    try new_lease.completeToFree(owner, new_lease.lease_id);
    try std.testing.expectEqual(LeaseState.free, new_lease.state);
}

test "lease_state: claim authority attach is fresh, idempotent, and rejects replacement" {
    var token = CompletionToken.init();
    var first = CompletionClaimAuthority.init();
    var second = CompletionClaimAuthority.init();
    try token.attachClaimAuthority(first.handle());
    try token.attachClaimAuthority(first.handle());
    try std.testing.expectError(error.TokenAlreadyBound, token.attachClaimAuthority(second.handle()));
}

test "lease_state: lease initialization projects compatibility claim before attach" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    var token = CompletionToken.init();
    _ = BufferLease.init(buffer, queue, owner, 0, 8, &token);
    var authority = CompletionClaimAuthority.init();
    try std.testing.expectError(error.TokenAlreadyBound, token.attachClaimAuthority(authority.handle()));
}

test "lease_state: relinquished token cannot restore old stable authority" {
    var token = CompletionToken.init();
    var authority = CompletionClaimAuthority.init();
    const handle = authority.handle();
    try token.attachClaimAuthority(handle);
    _ = try token.relinquishClaimAuthority();
    try std.testing.expect(token.claimAuthority() == null);
    try std.testing.expectError(error.UnboundToken, token.attachClaimAuthority(handle));

    var owner: u8 = 0;
    const owner_cookie: *const anyopaque = @ptrCast(&owner);
    const binding_authority: *const OwnerAuthority = @ptrCast(&owner);
    try std.testing.expectError(error.UnboundToken, token.bind(binding_authority, owner_cookie, 1, 2, 3));
}

test "lease_state: typed completion without a claim returns an explicit error" {
    const queue = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    const buffer = try identity.ObjectIdentity.init(.buffer, 3, 2);
    const owner = try identity.ObjectIdentity.init(.physical_queue, 1, 1);
    var lease = BufferLease{
        .identity = buffer,
        .physical_queue = queue,
        .logical_owner = owner,
        .lease_id = 1,
        .state = .completion,
        .offset = 0,
        .length = 8,
    };
    try std.testing.expectError(error.MissingCompletionToken, lease.completeToFree(owner, lease.lease_id));
}
