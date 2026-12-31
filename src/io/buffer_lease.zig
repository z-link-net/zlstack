//! 进程内描述符租约状态机。
const std = @import("std");
const lease_state = @import("lease_state.zig");

pub const LeaseError = error{ InvalidTransition, StaleLease, AlreadyReleased, MissingCompletionClaim };
pub const Owner = enum(u8) { free, rx, protocol, rx_handoff, tx, completion, app };

pub const LeaseSnapshot = struct {
    buffer_id: u32,
    generation: u32,
    lease_id: u64,
    owner: Owner,
    owner_queue: u32,
};

pub const BufferLease = struct {
    buffer_id: u32,
    generation: u32 = 1,
    lease_id: u64 = 1,
    owner: Owner = .free,
    /// 队列本地逻辑 owner。PacketBuf 上的 `owner_core` 仍是
    /// 物理 UMEM 回收队列，二者被有意分开。
    owner_queue: u32 = std.math.maxInt(u32),
    /// 物理回收 owner。它在队列本地交接期间不可变。
    physical_owner_core: u16 = std.math.maxInt(u16),
    /// 为现有生产者保留的共享 AppRuntimeIo 账本 token。
    completion_token: ?*lease_state.CompletionToken = null,
    /// 分离租约仅保留与来源无关的 claim 句柄。
    completion_authority: ?lease_state.CompletionClaimHandle = null,
    /// 遗留原始 claim 兼容字段；分离路径会清空它。
    completion_claim: ?*lease_state.CompletionClaim = null,
    /// 随遗留投影一起复制的每租约不可变化身。陈旧值无法在
    /// 同一固定账本槽位内 claim 一个已重置的 token。
    completion_incarnation: u64 = 0,
    /// 对此来源租约而言，让出是单向的。
    completion_relinquished: bool = false,

    pub fn init(buffer_id: u32) BufferLease {
        return .{ .buffer_id = buffer_id };
    }

    /// 为仅兼容性调用方附加共享的原始 claim 存储。
    pub fn attachCompletionClaim(self: *BufferLease, claim: *lease_state.CompletionClaim) LeaseError!void {
        if (self.completion_relinquished) return error.AlreadyReleased;
        const incarnation = claim.incarnationId();
        if (incarnation == 0) return error.StaleLease;
        if (self.completion_incarnation != 0 and self.completion_incarnation != incarnation)
            return error.StaleLease;
        if (self.completion_authority != null) return error.StaleLease;
        if (self.completion_claim) |existing| {
            if (existing != claim) return error.StaleLease;
            return;
        }
        self.completion_claim = claim;
        self.completion_incarnation = incarnation;
    }

    /// 附加独立的稳定 claim 存储。重复附加同一 authority
    /// 无害；替换它则会被拒绝。
    pub fn attachCompletionClaimAuthority(self: *BufferLease, authority: lease_state.CompletionClaimHandle) LeaseError!void {
        if (self.completion_relinquished) return error.AlreadyReleased;
        if (authority.authority.claim.incarnationId() != authority.incarnation)
            return error.StaleLease;
        if (self.completion_incarnation != 0 and self.completion_incarnation != authority.incarnation)
            return error.StaleLease;
        if (self.completion_authority) |existing| {
            if (!existing.eql(authority)) return error.StaleLease;
            return;
        }
        if (self.completion_claim != null) return error.StaleLease;
        if (self.completion_token) |token| {
            const token_authority = token.claimAuthority() orelse return error.StaleLease;
            if (!token_authority.eql(authority)) return error.StaleLease;
        }
        self.completion_authority = authority;
        self.completion_incarnation = authority.incarnation;
    }

    /// 清空来源 token/原始 claim 指针，同时保留一个稳定句柄。
    pub fn detachCompletionClaimAuthority(self: *BufferLease, authority: lease_state.CompletionClaimHandle) LeaseError!void {
        try self.attachCompletionClaimAuthority(authority);
        self.completion_token = null;
        self.completion_claim = null;
    }

    /// 不可逆地放弃对稳定 claim 的来源所有权。
    pub fn relinquishCompletionClaimAuthority(self: *BufferLease) LeaseError!?lease_state.CompletionClaimHandle {
        if (self.completion_relinquished) return null;
        const authority = self.completion_authority orelse {
            if (self.completion_token != null or self.completion_claim != null)
                return error.MissingCompletionClaim;
            return null;
        };
        self.clearCompletionSources();
        return authority;
    }

    pub fn claimAuthority(self: *const BufferLease) ?lease_state.CompletionClaimHandle {
        return self.completion_authority;
    }

    /// 遗留原始指针 API。清空所有 completion 来源，使此调用成为
    /// 单向操作，即使被复制的租约仍携带稳定的来源元数据。
    /// 分离生产路径必须改用 relinquishCompletionClaimAuthority()。
    pub fn relinquishCompletionClaim(self: *BufferLease) ?*lease_state.CompletionClaim {
        if (self.completion_relinquished) return null;
        const claim = self.completion_claim;
        self.clearCompletionSources();
        return claim;
    }

    fn clearCompletionSources(self: *BufferLease) void {
        self.completion_token = null;
        self.completion_claim = null;
        self.completion_authority = null;
        self.completion_incarnation = 0;
        self.completion_relinquished = true;
    }

    pub fn snapshot(self: BufferLease) LeaseSnapshot {
        return .{
            .buffer_id = self.buffer_id,
            .generation = self.generation,
            .lease_id = self.lease_id,
            .owner = self.owner,
            .owner_queue = self.owner_queue,
        };
    }

    pub fn acquireRx(self: *BufferLease) LeaseError!void {
        try self.transfer(.free, .rx, self.lease_id);
    }

    pub fn acquireProtocol(self: *BufferLease) LeaseError!void {
        try self.transfer(.rx, .protocol, self.lease_id);
    }

    pub fn transfer(self: *BufferLease, expected: Owner, next: Owner, lease_id: u64) LeaseError!void {
        if (self.owner != expected) return error.InvalidTransition;
        if (self.lease_id != lease_id) return error.StaleLease;
        self.owner = next;
        self.lease_id +%= 1;
    }

    pub fn release(self: *BufferLease, lease_id: u64) LeaseError!void {
        if (self.owner == .free) return error.AlreadyReleased;
        if (self.lease_id != lease_id) return error.StaleLease;
        if (self.owner == .completion) {
            if (self.completion_authority) |authority| {
                if (self.completion_incarnation != 0 and
                    authority.authority.claim.incarnationId() != self.completion_incarnation)
                    return error.AlreadyReleased;
                authority.claim(lease_id) catch return error.AlreadyReleased;
            } else if (self.completion_claim) |claim| {
                if (self.completion_incarnation != 0 and
                    claim.incarnationId() != self.completion_incarnation)
                    return error.AlreadyReleased;
                claim.claim(lease_id) catch return error.AlreadyReleased;
            } else if (self.completion_token) |token| {
                if (self.completion_incarnation != 0 and
                    token.incarnationId() != self.completion_incarnation)
                    return error.AlreadyReleased;
                token.claimLegacy(self.buffer_id, self.generation, lease_id) catch |err| return switch (err) {
                    error.DuplicateCompletion, error.StaleGeneration, error.InvalidLeaseId => error.AlreadyReleased,
                    else => error.AlreadyReleased,
                };
            } else {
                return error.MissingCompletionClaim;
            }
        }
        try self.transfer(self.owner, .free, lease_id);
        self.generation +%= 1;
        self.owner_queue = std.math.maxInt(u32);
    }

    /// 完成一个其规范 completion claim 已被外部 detached registry 消费的
    /// 租约。QueueOwner 代码仅在该 registry 已选出终态赢家后才使用它；
    /// 它绝不会对遗留投影执行第二次 completion claim。
    pub fn releaseAfterCompletion(self: *BufferLease, lease_id: u64) LeaseError!void {
        if (self.owner != .completion) return error.InvalidTransition;
        if (self.lease_id != lease_id) return error.StaleLease;
        try self.transfer(.completion, .free, lease_id);
        self.generation +%= 1;
        self.owner_queue = std.math.maxInt(u32);
    }

    /// 将分离的 TX 租约重新安置到另一个队列本地运行时，且不改变
    /// 其代际或租约身份。
    pub fn adopt(self: *BufferLease, expected: Owner, lease_id: u64, queue_id: u32) LeaseError!void {
        if (self.owner != expected) return error.InvalidTransition;
        if (self.lease_id != lease_id) return error.StaleLease;
        self.owner_queue = queue_id;
    }

    pub fn detachRx(self: *BufferLease, lease_id: u64) LeaseError!void {
        try self.transfer(.protocol, .rx_handoff, lease_id);
    }

    pub fn adoptRx(self: *BufferLease, lease_id: u64, queue_id: u32) LeaseError!void {
        try self.transfer(.rx_handoff, .protocol, lease_id);
        self.owner_queue = queue_id;
    }

    pub fn abortRx(self: *BufferLease, lease_id: u64) LeaseError!void {
        try self.transfer(.rx_handoff, .protocol, lease_id);
    }

    pub fn claimApp(self: *BufferLease, lease_id: u64) LeaseError!void {
        if (self.owner != .protocol) return error.InvalidTransition;
        if (self.lease_id != lease_id) return error.StaleLease;
        self.owner = .app;
    }

    pub fn returnAppToProtocol(self: *BufferLease, lease_id: u64) LeaseError!void {
        if (self.owner != .app) return error.InvalidTransition;
        if (self.lease_id != lease_id) return error.StaleLease;
        self.owner = .protocol;
    }

    pub fn reclaimApp(self: *BufferLease, lease_id: u64) LeaseError!void {
        if (self.owner != .app) return error.InvalidTransition;
        try self.release(lease_id);
    }
};

test "buffer_lease: buffer lease rejects stale and double release" {
    var lease = BufferLease.init(7);
    try lease.transfer(.free, .rx, 1);
    try std.testing.expectError(error.StaleLease, lease.transfer(.rx, .protocol, 1));
    try lease.transfer(.rx, .protocol, 2);
    try lease.release(3);
    try std.testing.expectError(error.AlreadyReleased, lease.release(4));
}

test "buffer_lease: buffer lease rejects completion before TX and after reclaim" {
    var lease = BufferLease.init(8);
    var authority = lease_state.CompletionClaimAuthority.init();
    try lease.attachCompletionClaimAuthority(authority.handle());
    try lease.transfer(.free, .rx, 1);
    try lease.transfer(.rx, .protocol, 2);
    try lease.transfer(.protocol, .tx, 3);
    try std.testing.expectError(error.InvalidTransition, lease.transfer(.protocol, .completion, 4));
    try lease.transfer(.tx, .completion, 4);
    try lease.release(5);
    try std.testing.expectEqual(Owner.free, lease.owner);
    try std.testing.expectError(error.AlreadyReleased, lease.release(6));
}

test "buffer_lease: delayed DMA completion and duplicate completion are fail-closed" {
    var lease = BufferLease.init(18);
    var authority = lease_state.CompletionClaimAuthority.init();
    const claim = authority.handle();
    try lease.attachCompletionClaimAuthority(claim);
    try lease.transfer(.free, .rx, 1);
    try lease.transfer(.rx, .protocol, 2);
    try lease.transfer(.protocol, .tx, 3);
    // App may release its producer reference while DMA still owns the TX lease.
    try lease.transfer(.tx, .completion, 4);
    try claim.claim(lease.lease_id);
    try std.testing.expectError(error.DuplicateCompletion, claim.claim(lease.lease_id));
    try lease.releaseAfterCompletion(lease.lease_id);
    try std.testing.expectEqual(Owner.free, lease.owner);
    try std.testing.expectError(error.DuplicateCompletion, claim.claim(lease.lease_id));
    try std.testing.expectError(error.AlreadyReleased, lease.release(6));
    // A reused lease has a new generation and cannot accept the delayed old claim.
    try lease.transfer(.free, .rx, lease.lease_id);
    try std.testing.expect(lease.generation > 0);
    try std.testing.expectError(error.DuplicateCompletion, claim.claim(lease.lease_id - 1));
}

test "buffer_lease: buffer lease RX handoff preserves generation and physical owner" {
    var lease = BufferLease.init(9);
    lease.owner_queue = 3;
    lease.physical_owner_core = 17;
    try lease.transfer(.free, .rx, lease.lease_id);
    try lease.transfer(.rx, .protocol, lease.lease_id);
    const generation = lease.generation;
    const detached_id = lease.lease_id;
    try lease.detachRx(detached_id);
    try std.testing.expectEqual(Owner.rx_handoff, lease.owner);
    try std.testing.expectEqual(generation, lease.generation);
    try std.testing.expectEqual(detached_id + 1, lease.lease_id);
    try lease.adoptRx(lease.lease_id, 8);
    try std.testing.expectEqual(Owner.protocol, lease.owner);
    try std.testing.expectEqual(@as(u32, 8), lease.owner_queue);
    try std.testing.expectEqual(generation, lease.generation);
    try std.testing.expectEqual(@as(u16, 17), lease.physical_owner_core);
}

test "buffer_lease: buffer lease App claim preserves identity and reclaim is single-owner" {
    var lease = BufferLease.init(10);
    try lease.transfer(.free, .rx, lease.lease_id);
    try lease.transfer(.rx, .protocol, lease.lease_id);
    const identity = lease.lease_id;
    try lease.claimApp(identity);
    try std.testing.expectEqual(Owner.app, lease.owner);
    try std.testing.expectEqual(identity, lease.lease_id);
    try lease.returnAppToProtocol(identity);
    try lease.claimApp(identity);
    try lease.reclaimApp(identity);
    try std.testing.expectEqual(Owner.free, lease.owner);
    try std.testing.expectError(error.InvalidTransition, lease.reclaimApp(identity));
}

test "buffer_lease: legacy relinquish clears all completion sources and is one-way" {
    var authority = lease_state.CompletionClaimAuthority.init();
    const handle = authority.handle();
    var token = lease_state.CompletionToken.init();
    try token.attachClaimAuthority(handle);

    var lease = BufferLease{
        .buffer_id = 14,
        .generation = 3,
        .lease_id = 9,
        .owner = .tx,
        .owner_queue = 5,
        .physical_owner_core = 17,
    };
    const before = lease.snapshot();
    const physical_owner_core = lease.physical_owner_core;
    lease.completion_claim = &authority.claim;
    lease.completion_token = &token;
    lease.completion_authority = handle;
    lease.completion_incarnation = handle.incarnation;

    const claim = lease.relinquishCompletionClaim() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(&authority.claim, claim);
    try std.testing.expect(lease.completion_claim == null);
    try std.testing.expect(lease.completion_token == null);
    try std.testing.expect(lease.completion_authority == null);
    try std.testing.expectEqual(@as(u64, 0), lease.completion_incarnation);
    try std.testing.expect(lease.completion_relinquished);
    try std.testing.expectEqualDeep(before, lease.snapshot());
    try std.testing.expectEqual(physical_owner_core, lease.physical_owner_core);
    const relinquished = lease;
    try std.testing.expectEqual(@as(?*lease_state.CompletionClaim, null), lease.relinquishCompletionClaim());
    try std.testing.expectEqualDeep(relinquished, lease);
    try std.testing.expectError(error.AlreadyReleased, lease.attachCompletionClaimAuthority(handle));
}

test "buffer_lease: legacy relinquish without raw claim still clears stable sources" {
    var authority = lease_state.CompletionClaimAuthority.init();
    const handle = authority.handle();
    var token = lease_state.CompletionToken.init();
    try token.attachClaimAuthority(handle);

    var lease = BufferLease.init(15);
    lease.completion_token = &token;
    lease.completion_authority = handle;
    lease.completion_incarnation = handle.incarnation;

    try std.testing.expectEqual(@as(?*lease_state.CompletionClaim, null), lease.relinquishCompletionClaim());
    try std.testing.expect(lease.completion_claim == null);
    try std.testing.expect(lease.completion_token == null);
    try std.testing.expect(lease.completion_authority == null);
    try std.testing.expectEqual(@as(u64, 0), lease.completion_incarnation);
    try std.testing.expect(lease.completion_relinquished);

    var empty = BufferLease.init(16);
    empty.completion_incarnation = handle.incarnation;
    var expected = empty;
    expected.completion_incarnation = 0;
    expected.completion_relinquished = true;
    try std.testing.expect(empty.relinquishCompletionClaim() == null);
    try std.testing.expectEqualDeep(expected, empty);
}

test "buffer_lease: authority relinquish leaves empty and missing sources unchanged" {
    var claim = lease_state.CompletionClaim.init();
    var token = lease_state.CompletionToken.init();
    try token.attachClaim(&claim);
    var lease = BufferLease{
        .buffer_id = 17,
        .generation = 3,
        .lease_id = 9,
        .owner = .tx,
        .owner_queue = 5,
        .physical_owner_core = 17,
        .completion_incarnation = claim.incarnationId(),
    };
    const empty = lease;
    try std.testing.expect(try lease.relinquishCompletionClaimAuthority() == null);
    try std.testing.expectEqualDeep(empty, lease);

    lease.completion_token = &token;
    const token_only = lease;
    try std.testing.expectError(error.MissingCompletionClaim, lease.relinquishCompletionClaimAuthority());
    try std.testing.expectEqualDeep(token_only, lease);

    lease.completion_token = null;
    lease.completion_claim = &claim;
    const raw_only = lease;
    try std.testing.expectError(error.MissingCompletionClaim, lease.relinquishCompletionClaimAuthority());
    try std.testing.expectEqualDeep(raw_only, lease);
}

test "buffer_lease: detached legacy lease copies share claim after token relinquish" {
    var claim = lease_state.CompletionClaim.init();
    var token = lease_state.CompletionToken.init();
    try token.attachClaim(&claim);
    var source = BufferLease.init(11);
    try source.attachCompletionClaim(&claim);
    try source.transfer(.free, .rx, source.lease_id);
    try source.transfer(.rx, .protocol, source.lease_id);
    try source.transfer(.protocol, .tx, source.lease_id);
    try source.transfer(.tx, .completion, source.lease_id);

    var target = source;
    _ = token.relinquishClaim() orelse return error.TestUnexpectedResult;
    try target.release(target.lease_id);
    try std.testing.expectError(error.AlreadyReleased, source.release(source.lease_id));
}

test "buffer_lease: legacy detached lease keeps independent stable authority after source clear" {
    var authority = lease_state.CompletionClaimAuthority.init();
    const handle = authority.handle();
    var token = lease_state.CompletionToken.init();
    try token.attachClaimAuthority(handle);
    var source = BufferLease.init(12);
    source.owner_queue = 5;
    source.physical_owner_core = 17;
    source.completion_token = &token;
    try source.attachCompletionClaimAuthority(handle);
    source.completion_claim = &authority.claim;
    try source.transfer(.free, .rx, source.lease_id);
    try source.transfer(.rx, .protocol, source.lease_id);
    try source.transfer(.protocol, .tx, source.lease_id);
    try source.transfer(.tx, .completion, source.lease_id);

    var target = source;
    const before = source.snapshot();
    const relinquished_handle = try source.relinquishCompletionClaimAuthority() orelse return error.TestUnexpectedResult;
    try std.testing.expect(handle.eql(relinquished_handle));
    try std.testing.expect(source.completion_token == null);
    try std.testing.expect(source.completion_claim == null);
    try std.testing.expect(source.completion_authority == null);
    try std.testing.expectEqual(@as(u64, 0), source.completion_incarnation);
    try std.testing.expect(source.completion_relinquished);
    try std.testing.expectEqualDeep(before, source.snapshot());
    try std.testing.expectEqual(target.physical_owner_core, source.physical_owner_core);
    const relinquished = source;
    try std.testing.expect(try source.relinquishCompletionClaimAuthority() == null);
    try std.testing.expectEqualDeep(relinquished, source);
    try target.detachCompletionClaimAuthority(handle);
    try target.release(target.lease_id);
    try std.testing.expectEqual(Owner.free, target.owner);
    try std.testing.expectError(error.MissingCompletionClaim, source.release(source.lease_id));
}

test "buffer_lease: legacy completion without a claim returns an explicit error" {
    var lease = BufferLease{
        .buffer_id = 13,
        .owner = .completion,
        .lease_id = 4,
    };
    try std.testing.expectError(error.MissingCompletionClaim, lease.release(lease.lease_id));
}
