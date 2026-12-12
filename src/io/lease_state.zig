//! 面向运行时边界契约的类型化缓冲区租约状态机。
//! 遗留的 `io/buffer_lease.zig` 仍可供现有生产者使用。
const std = @import("std");
const identity = @import("../runtime/core/object_identity.zig");
const binding_snapshot = @import("../runtime/core/binding_snapshot.zig");

pub const LeaseState = enum(u8) {
    free,
    rx,
    protocol,
    tx,
    app,
    rx_handoff,
    completion,
};

pub const LeaseError = error{
    InvalidTransition,
    OwnerMismatch,
    StaleGeneration,
    DuplicateCompletion,
    InvalidBounds,
    InvalidLeaseId,
    MissingCompletionToken,
    UnboundToken,
    TokenAlreadyBound,
    BindingMismatch,
};

/// 仅由 AppRuntimeIo 持有的不透明凭证。CompletionToken 绑定 API
/// 要求此类型，因此调用方无法通过初始化结构体字面量来
/// 安全地伪造一个 binding 凭证。
pub const OwnerAuthority = opaque {};

var completion_incarnation_sequence = std.atomic.Value(u64).init(1);
var completion_claim_mutex: std.atomic.Mutex = .unlocked;

fn nextCompletionIncarnation() u64 {
    return takeCompletionIncarnation(&completion_incarnation_sequence);
}

fn takeCompletionIncarnation(sequence: *std.atomic.Value(u64)) u64 {
    var value = sequence.load(.monotonic);
    while (value != 0 and value != std.math.maxInt(u64)) {
        if (sequence.cmpxchgWeak(value, value + 1, .monotonic, .monotonic)) |actual| {
            value = actual;
        } else return value;
    }
    // 耗尽状态永久保持；零值保留用于表示无效 authority。
    return 0;
}

test "lease_state: completion incarnation exhaustion never wraps" {
    var sequence = std.atomic.Value(u64).init(std.math.maxInt(u64) - 1);
    try std.testing.expectEqual(@as(u64, std.math.maxInt(u64) - 1), takeCompletionIncarnation(&sequence));
    try std.testing.expectEqual(@as(u64, 0), takeCompletionIncarnation(&sequence));
    try std.testing.expectEqual(@as(u64, 0), takeCompletionIncarnation(&sequence));
    try std.testing.expectEqual(@as(u64, std.math.maxInt(u64)), sequence.load(.monotonic));
}

/// CompletionClaim 由同一个类型化租约的所有值副本共享。否则，
/// 某份值副本无法察觉到另一份副本已经消费了
/// completion 凭据。
///
/// 它有意不包含任何来源 lane owner 或 authority 指针，因此
/// 转移此指针不会保留来源所有权元数据。
pub const CompletionClaim = struct {
    last_completed_lease_id: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 使用原子操作，因为当来源 token 正被清空或固定记录正被复用时，
    /// 过期句柄可能观察到一次 epoch 转换。
    incarnation: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    pub fn init() CompletionClaim {
        return .{ .incarnation = std.atomic.Value(u64).init(nextCompletionIncarnation()) };
    }

    pub fn incarnationId(self: *const CompletionClaim) u64 {
        return self.incarnation.load(.acquire);
    }

    pub fn completedLeaseId(self: *const CompletionClaim) u64 {
        return self.last_completed_lease_id.load(.acquire);
    }

    pub fn wasCompleted(self: *const CompletionClaim, lease_id: u64) bool {
        return lease_id != 0 and self.last_completed_lease_id.load(.acquire) == lease_id;
    }

    pub fn claim(self: *CompletionClaim, lease_id: u64) LeaseError!void {
        if (lease_id == 0) return error.InvalidLeaseId;
        while (!completion_claim_mutex.tryLock()) std.atomic.spinLoopHint();
        defer completion_claim_mutex.unlock();
        if (self.incarnation.load(.acquire) == 0) return error.StaleGeneration;
        if (self.last_completed_lease_id.cmpxchgStrong(0, lease_id, .acq_rel, .acquire) != null)
            return error.DuplicateCompletion;
    }

    fn reset(self: *CompletionClaim, incarnation: u64) void {
        while (!completion_claim_mutex.tryLock()) std.atomic.spinLoopHint();
        defer completion_claim_mutex.unlock();
        self.last_completed_lease_id.store(0, .release);
        self.incarnation.store(incarnation, .release);
    }
};

/// 独立于来源租约槽位或 token 拥有的稳定存储。
/// authority 互斥锁将 claim/凭证操作与 reset 串行化。句柄的
/// incarnation 检查仍是针对固定槽位 ABA 的 fail-closed 守卫。
pub const CompletionClaimAuthority = struct {
    claim: CompletionClaim = .{},
    mutex: std.atomic.Mutex = .unlocked,
    /// 曾经安装到此 authority 的最大 incarnation。它阻止
    /// A -> B -> A 的重置复活一个旧的稳定句柄。
    last_incarnation: u64 = 0,

    pub fn init() CompletionClaimAuthority {
        const claim = CompletionClaim.init();
        return .{ .claim = claim, .last_incarnation = claim.incarnationId() };
    }

    pub fn handle(self: *CompletionClaimAuthority) CompletionClaimHandle {
        return .{ .authority = self, .incarnation = self.claim.incarnationId() };
    }

    /// 将固定 authority 重置为外部提供的 incarnation。
    ///
    /// detached 元数据可能携带来源租约分配的 incarnation。该 authority
    /// 必须采用这个精确值，而不是静默创建第二个 completion 身份。
    /// 零值永远无效，且 incarnation 绝不能回退或重复。
    pub fn resetTo(self: *CompletionClaimAuthority, incarnation: u64) LeaseError!void {
        if (incarnation == 0) return error.StaleGeneration;
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        if (self.last_incarnation != 0 and incarnation <= self.last_incarnation)
            return error.StaleGeneration;
        self.claim.reset(incarnation);
        self.last_incarnation = incarnation;
    }

    pub fn reset(self: *CompletionClaimAuthority) void {
        const incarnation = nextCompletionIncarnation();
        if (incarnation == 0) {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
            defer self.mutex.unlock();
            self.claim.reset(0);
            self.last_incarnation = std.math.maxInt(u64);
            return;
        }
        // 安全 fallback：resetTo 可能返回 OutOfMemory，日志告警并保留旧 incarnation
        self.resetTo(incarnation) catch |err| {
            std.log.err("CompletionClaimAuthority.reset: resetTo failed incarnation={d} err={s}", .{ incarnation, @errorName(err) });
        };
    }

    /// 将一个未被消费的 completion claim 移入另一个固定 authority。
    /// 来源句柄在操作返回之前即被失效，因此过期的来源 token
    /// 无法独立 claim 目标 epoch。
    pub fn transferTo(
        self: *CompletionClaimAuthority,
        destination: *CompletionClaimAuthority,
        incarnation: u64,
    ) LeaseError!void {
        if (self == destination or incarnation == 0) return error.StaleGeneration;

        // 来源和目标可能被不同的 owner 触及。按地址顺序获取
        // 锁，使 transfer 不会与 claim/reset 死锁。
        const first: *CompletionClaimAuthority = if (@intFromPtr(self) < @intFromPtr(destination)) self else destination;
        const second: *CompletionClaimAuthority = if (first == self) destination else self;
        while (!first.mutex.tryLock()) std.atomic.spinLoopHint();
        defer first.mutex.unlock();
        while (!second.mutex.tryLock()) std.atomic.spinLoopHint();
        defer second.mutex.unlock();

        if (self.claim.incarnationId() != incarnation or self.last_incarnation != incarnation)
            return error.StaleGeneration;
        if (self.claim.completedLeaseId() != 0) return error.DuplicateCompletion;
        if (destination.claim.incarnationId() != 0 and
            destination.claim.incarnationId() != incarnation)
            return error.TokenAlreadyBound;
        if (destination.last_incarnation != 0 and destination.last_incarnation != incarnation)
            return error.TokenAlreadyBound;
        if (destination.claim.completedLeaseId() != 0) return error.DuplicateCompletion;

        destination.claim.reset(incarnation);
        destination.last_incarnation = incarnation;
        self.claim.reset(0);
        self.last_incarnation = std.math.maxInt(u64);
    }

    /// 将遗留 CompletionClaim 收养进稳定 authority 存储。在复制其
    /// completion 值之前，先以原子 incarnation 交换使来源
    /// claim 失效，因此迟到的来源 claimant 无法在传输开始后创建
    /// 第二个 owner。这是一个兼容桥，用于处理在稳定 authority
    /// 附加之前创建的 token。
    pub fn transferFromClaim(
        self: *CompletionClaimAuthority,
        source: *CompletionClaim,
        incarnation: u64,
    ) LeaseError!void {
        if (source == &self.claim or incarnation == 0) return error.StaleGeneration;
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        while (!completion_claim_mutex.tryLock()) std.atomic.spinLoopHint();
        defer completion_claim_mutex.unlock();

        if (self.claim.incarnationId() != incarnation or self.last_incarnation != incarnation)
            return error.StaleGeneration;
        if (self.claim.completedLeaseId() != 0) return error.DuplicateCompletion;
        if (source.incarnation.cmpxchgStrong(incarnation, 0, .acq_rel, .acquire) != null)
            return error.StaleGeneration;

        const completed = source.last_completed_lease_id.load(.acquire);
        self.claim.last_completed_lease_id.store(completed, .release);
        if (completed != 0) return error.DuplicateCompletion;
    }

    fn claimFor(self: *CompletionClaimAuthority, incarnation: u64, lease_id: u64) LeaseError!void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        while (!completion_claim_mutex.tryLock()) std.atomic.spinLoopHint();
        defer completion_claim_mutex.unlock();
        if (self.claim.incarnationId() != incarnation) return error.StaleGeneration;
        if (lease_id == 0) return error.InvalidLeaseId;
        if (self.claim.last_completed_lease_id.cmpxchgStrong(0, lease_id, .acq_rel, .acquire) != null)
            return error.DuplicateCompletion;
    }

    fn wasCompletedFor(self: *CompletionClaimAuthority, incarnation: u64, lease_id: u64) LeaseError!bool {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        while (!completion_claim_mutex.tryLock()) std.atomic.spinLoopHint();
        defer completion_claim_mutex.unlock();
        if (self.claim.incarnationId() != incarnation) return error.StaleGeneration;
        return self.claim.wasCompleted(lease_id);
    }
};

/// 与来源无关的 completion capability。它是值句柄，而不是
/// 指向 CompletionToken 或来源 LeaseSlot claim 字段的指针。该指针
/// 只指向 authority owner，后者可能是某个固定的 detached 账本槽位。
pub const CompletionClaimHandle = struct {
    authority: *CompletionClaimAuthority,
    incarnation: u64,

    pub fn eql(self: CompletionClaimHandle, other: CompletionClaimHandle) bool {
        return self.authority == other.authority and self.incarnation == other.incarnation;
    }

    pub fn incarnationId(self: CompletionClaimHandle) u64 {
        return self.incarnation;
    }

    pub fn claim(self: CompletionClaimHandle, lease_id: u64) LeaseError!void {
        return self.authority.claimFor(self.incarnation, lease_id);
    }

    pub fn wasCompleted(self: CompletionClaimHandle, lease_id: u64) LeaseError!bool {
        return self.authority.wasCompletedFor(self.incarnation, lease_id);
    }
};

pub const CompletionToken = struct {
    const Binding = struct {
        authority: *const OwnerAuthority,
        owner_cookie: *const anyopaque,
        queue_id: u32,
        buffer_id: u32,
        generation: u32,
    };

    compatibility_claim: CompletionClaim = .{},
    attached_claim: ?*CompletionClaim = null,
    attached_authority: ?CompletionClaimHandle = null,
    /// 投影或租约取得了规范 claim。一旦置位，token 的 claim 身份
    /// 就无法被后续 attach 改变。
    claim_projected: bool = false,
    claim_relinquished: bool = false,
    binding: ?Binding = null,
    binding_capability: ?binding_snapshot.BindingCapability = null,

    pub fn init() CompletionToken {
        return .{};
    }

    /// 返回共享 claim 存储地址而不复制其原子状态。
    /// 该指针仅为兼容性调用方保留；detached 租约使用
    /// claimAuthority() 并改为存储 CompletionClaimHandle。
    pub fn claimStorage(self: *CompletionToken) *CompletionClaim {
        if (self.claim_relinquished) return &self.compatibility_claim;
        if (self.attached_authority) |authority| return &authority.authority.claim;
        if (self.attached_claim) |claim| return claim;
        if (self.compatibility_claim.incarnationId() == 0)
            self.compatibility_claim = CompletionClaim.init();
        self.claim_projected = true;
        return &self.compatibility_claim;
    }

    /// 附加遗留原始 claim。此 API 为兼容性保留，但
    /// detached 租约必须改用 attachClaimAuthority()。
    pub fn attachClaim(self: *CompletionToken, completion_claim: *CompletionClaim) LeaseError!void {
        if (completion_claim.incarnationId() == 0) return error.StaleGeneration;
        if (self.claim_relinquished) return error.UnboundToken;
        if (self.binding != null) return error.TokenAlreadyBound;
        if (self.attached_authority != null) return error.TokenAlreadyBound;
        if (self.attached_claim) |existing| {
            if (existing != completion_claim) return error.TokenAlreadyBound;
            return;
        }
        if (self.compatibility_claim.incarnationId() != 0 or self.claim_projected)
            return error.TokenAlreadyBound;
        self.attached_claim = completion_claim;
    }

    /// 附加与来源无关的稳定 claim 存储。重复附加同一 authority
    /// 无害；附加不同的 authority 则会被拒绝。
    pub fn attachClaimAuthority(self: *CompletionToken, authority: CompletionClaimHandle) LeaseError!void {
        if (authority.authority.claim.incarnationId() != authority.incarnation)
            return error.StaleGeneration;
        if (self.claim_relinquished) return error.UnboundToken;
        if (self.binding != null) return error.TokenAlreadyBound;
        if (self.attached_authority) |existing| {
            if (!existing.eql(authority)) return error.TokenAlreadyBound;
            return;
        }
        if (self.attached_claim != null or self.compatibility_claim.incarnationId() != 0 or self.claim_projected)
            return error.TokenAlreadyBound;
        self.attached_authority = authority;
    }

    pub fn claimAuthority(self: *const CompletionToken) ?CompletionClaimHandle {
        if (self.claim_relinquished) return null;
        return self.attached_authority;
    }

    /// 将稳定 claim 所有权移出来源 token。来源绑定和所有 claim 指针
    /// 在返回之前被单向清空。
    pub fn relinquishClaimAuthority(self: *CompletionToken) LeaseError!?CompletionClaimHandle {
        if (self.claim_relinquished) return null;
        const authority = self.attached_authority orelse return error.UnboundToken;
        if (authority.authority.claim.incarnationId() != authority.incarnation)
            return error.StaleGeneration;
        self.clearClaimSource();
        return authority;
    }

    /// 将此 token 所倚靠的 claim 移入调用方持有的稳定 authority 存储。
    /// 这是来源 QueueOwner 的交接接缝：成功返回后，该 token 不再
    /// 携带 binding 或 claim 状态。目标可以是某个 detached 账本记录
    /// 的 authority。
    pub fn transferClaimTo(
        self: *CompletionToken,
        destination: *CompletionClaimAuthority,
        incarnation: u64,
    ) LeaseError!void {
        if (self.claim_relinquished) return error.UnboundToken;
        const result = if (self.attached_authority) |authority|
            authority.authority.transferTo(destination, incarnation)
        else if (self.attached_claim) |claim|
            destination.transferFromClaim(claim, incarnation)
        else
            destination.transferFromClaim(&self.compatibility_claim, incarnation);
        result catch |err| {
            // transferFromClaim 在报告重复 completion 之前就已使来源失效。
            // 在该终态竞争中，不要留下一个仍宣称拥有来源所有权的 token。
            if (err == error.DuplicateCompletion) self.clearClaimSource();
            return err;
        };
        self.clearClaimSource();
    }

    /// 保留遗留原始指针 API 以维持源码兼容。它仅在 claim 由
    /// 兼容性调用方提供时有效；分离生产路径必须改用
    /// relinquishClaimAuthority()。
    pub fn relinquishClaim(self: *CompletionToken) ?*CompletionClaim {
        if (self.claim_relinquished) return null;
        const claim = self.attached_claim;
        self.clearClaimSource();
        return claim;
    }

    fn clearClaimSource(self: *CompletionToken) void {
        self.attached_claim = null;
        self.attached_authority = null;
        self.binding = null;
        self.binding_capability = null;
        self.claim_projected = false;
        self.claim_relinquished = true;
        self.compatibility_claim.reset(0);
    }

    fn activeClaim(self: *CompletionToken) LeaseError!*CompletionClaim {
        if (self.claim_relinquished) return error.UnboundToken;
        if (self.attached_authority) |authority| {
            if (authority.authority.claim.incarnationId() != authority.incarnation)
                return error.StaleGeneration;
            return &authority.authority.claim;
        }
        if (self.attached_claim) |claim| return claim;
        return self.claimStorage();
    }

    fn claimCurrent(self: *CompletionToken, lease_id: u64) LeaseError!void {
        if (self.claim_relinquished) return error.UnboundToken;
        if (self.attached_authority) |authority| {
            return authority.authority.claimFor(authority.incarnation, lease_id);
        }
        try (try self.activeClaim()).claim(lease_id);
    }

    pub fn incarnationId(self: *const CompletionToken) u64 {
        if (self.claim_relinquished) return 0;
        if (self.attached_authority) |authority| return authority.incarnation;
        if (self.attached_claim) |claim| return claim.incarnationId();
        return self.compatibility_claim.incarnationId();
    }

    /// 当账本槽位被复用时，调用方必须初始化一个新的 token。
    pub fn bind(
        self: *CompletionToken,
        authority: *const OwnerAuthority,
        owner_cookie: *const anyopaque,
        queue_id: u32,
        buffer_id: u32,
        generation: u32,
    ) LeaseError!void {
        if (generation == 0) return error.StaleGeneration;
        if (self.binding != null) return error.TokenAlreadyBound;
        if (self.claim_relinquished) return error.UnboundToken;
        if (self.attached_authority == null and self.attached_claim == null and self.compatibility_claim.incarnationId() == 0)
            self.compatibility_claim = CompletionClaim.init();
        if (self.incarnationId() == 0) return error.StaleGeneration;
        self.binding = .{
            .authority = authority,
            .owner_cookie = owner_cookie,
            .queue_id = queue_id,
            .buffer_id = buffer_id,
            .generation = generation,
        };
    }

    pub fn attachBinding(self: *CompletionToken, capability: binding_snapshot.BindingCapability) LeaseError!void {
        if (capability.binding_epoch == 0 or capability.token == 0 or capability.queue.generation == 0)
            return error.BindingMismatch;
        if (self.binding_capability) |existing| {
            if (!existing.runtime.same(capability.runtime) or
                !existing.queue.same(capability.queue) or
                existing.binding_epoch != capability.binding_epoch or
                existing.token != capability.token)
                return error.BindingMismatch;
            return;
        }
        self.binding_capability = capability;
    }

    pub fn validateCapability(self: *const CompletionToken, capability: binding_snapshot.BindingCapability) LeaseError!void {
        const attached = self.binding_capability orelse return error.BindingMismatch;
        if (!attached.runtime.same(capability.runtime) or
            !attached.queue.same(capability.queue) or
            attached.binding_epoch != capability.binding_epoch or
            attached.token != capability.token)
            return error.BindingMismatch;
    }

    pub fn validateBinding(
        self: *const CompletionToken,
        authority: *const OwnerAuthority,
        owner_cookie: *const anyopaque,
        queue_id: u32,
        buffer_id: u32,
        generation: u32,
    ) LeaseError!void {
        const binding = self.binding orelse return error.UnboundToken;
        if (binding.authority != authority or binding.owner_cookie != owner_cookie or
            binding.queue_id != queue_id or binding.buffer_id != buffer_id or
            binding.generation != generation)
            return error.StaleGeneration;
    }

    fn wasCompleted(self: *const CompletionToken, lease_id: u64) bool {
        if (self.claim_relinquished) return false;
        if (self.attached_authority) |authority| {
            return authority.authority.wasCompletedFor(authority.incarnation, lease_id) catch false;
        }
        const claim_ptr = self.attached_claim orelse &self.compatibility_claim;
        return claim_ptr.wasCompleted(lease_id);
    }

    pub fn claimFor(
        self: *CompletionToken,
        authority: *const OwnerAuthority,
        owner_cookie: *const anyopaque,
        queue_id: u32,
        buffer_id: u32,
        generation: u32,
        lease_id: u64,
    ) LeaseError!void {
        try self.validateBinding(authority, owner_cookie, queue_id, buffer_id, generation);
        try self.claimCurrent(lease_id);
    }

    /// 面向被复制的遗留租约的显式兼容完成路径。它有意
    /// 不建立类型化 authority；生产类型化路径必须在已绑定的 token
    /// 上使用 `claimFor`。
    pub fn claimLegacy(self: *CompletionToken, buffer_id: u32, generation: u32, lease_id: u64) LeaseError!void {
        if (self.binding) |binding| {
            if (binding.buffer_id != buffer_id or binding.generation != generation)
                return error.StaleGeneration;
        }
        try self.claimCurrent(lease_id);
    }

    pub fn claimCompletion(self: *CompletionToken, lease_id: u64) LeaseError!void {
        try self.claimCurrent(lease_id);
    }
};

pub const BufferLease = struct {
    identity: identity.ObjectIdentity,
    physical_queue: identity.ObjectIdentity,
    logical_owner: identity.ObjectIdentity,
    lease_id: u64,
    state: LeaseState,
    offset: u32,
    length: u32,
    /// 当此租约被复制进信封、邮箱槽位或 completion 记录时，
    /// 指针身份被有意共享。
    completion_token: ?*CompletionToken = null,
    /// detached 所有权由与来源无关的句柄表示，绝不由复制的
    /// CompletionToken（它会保留来源绑定元数据）表示。
    completion_authority: ?CompletionClaimHandle = null,
    /// 仅为稳定 authority 之前的调用方保留的遗留原始 claim 投影。
    completion_claim: ?*CompletionClaim = null,
    /// 不可变的 incarnation 凭证可防止过期租约消费一个
    /// 已为另一租约 epoch 复用的 claim 存储。
    completion_incarnation: u64 = 0,
    /// 一旦来源所有权被放弃，此租约就无法重新附加它。
    completion_relinquished: bool = false,

    pub fn init(
        buffer_identity: identity.ObjectIdentity,
        physical_queue: identity.ObjectIdentity,
        logical_owner: identity.ObjectIdentity,
        offset: u32,
        length: u32,
        completion_token: *CompletionToken,
    ) BufferLease {
        const authority = completion_token.claimAuthority();
        if (authority == null) _ = completion_token.claimStorage();
        return .{
            .identity = buffer_identity,
            .physical_queue = physical_queue,
            .logical_owner = logical_owner,
            .lease_id = 1,
            .state = .free,
            .offset = offset,
            .length = length,
            .completion_token = completion_token,
            .completion_authority = authority,
            .completion_incarnation = completion_token.incarnationId(),
        };
    }

    /// 为仅兼容性租约附加遗留原始 claim。detached
    /// 所有权必须使用 attachCompletionAuthority()。
    pub fn attachCompletionClaim(self: *BufferLease, claim: *CompletionClaim) LeaseError!void {
        if (self.completion_relinquished) return error.UnboundToken;
        const incarnation = claim.incarnationId();
        if (incarnation == 0) return error.StaleGeneration;
        if (self.completion_incarnation != 0 and self.completion_incarnation != incarnation)
            return error.StaleGeneration;
        if (self.completion_authority != null) return error.TokenAlreadyBound;
        if (self.completion_claim) |existing| {
            if (existing != claim) return error.TokenAlreadyBound;
            return;
        }
        self.completion_claim = claim;
        self.completion_incarnation = incarnation;
    }

    /// 附加独立的稳定 claim 存储。重复附加同一句柄是
    /// 幂等的；替换它则会被拒绝。
    pub fn attachCompletionAuthority(self: *BufferLease, authority: CompletionClaimHandle) LeaseError!void {
        if (self.completion_relinquished) return error.UnboundToken;
        if (authority.authority.claim.incarnationId() != authority.incarnation)
            return error.StaleGeneration;
        if (self.completion_incarnation != 0 and self.completion_incarnation != authority.incarnation)
            return error.StaleGeneration;
        if (self.completion_authority) |existing| {
            if (!existing.eql(authority)) return error.TokenAlreadyBound;
            return;
        }
        if (self.completion_claim != null) return error.TokenAlreadyBound;
        if (self.completion_token) |token| {
            const token_authority = token.claimAuthority() orelse return error.TokenAlreadyBound;
            if (!token_authority.eql(authority)) return error.TokenAlreadyBound;
        }
        self.completion_authority = authority;
        self.completion_incarnation = authority.incarnation;
    }

    /// 清空来源 token/claim 指针，只保留稳定的 authority。
    pub fn detachCompletionAuthority(self: *BufferLease, authority: CompletionClaimHandle) LeaseError!void {
        try self.attachCompletionAuthority(authority);
        self.completion_token = null;
        self.completion_claim = null;
    }

    /// 不可逆地放弃来源所有权。没有独立稳定存储的租约
    /// 无法被安全分离，将返回空句柄。
    pub fn relinquishCompletionAuthority(self: *BufferLease) LeaseError!?CompletionClaimHandle {
        if (self.completion_relinquished) return null;
        const authority = self.completion_authority orelse {
            if (self.completion_token != null or self.completion_claim != null)
                return error.UnboundToken;
            return null;
        };
        self.completion_token = null;
        self.completion_claim = null;
        self.completion_authority = null;
        self.completion_incarnation = 0;
        self.completion_relinquished = true;
        return authority;
    }

    pub fn claimAuthority(self: *const BufferLease) ?CompletionClaimHandle {
        return self.completion_authority;
    }

    pub fn relinquishCompletionClaim(self: *BufferLease) ?*CompletionClaim {
        const claim = self.completion_claim orelse return null;
        self.completion_claim = null;
        return claim;
    }

    pub fn transition(
        self: *BufferLease,
        owner: identity.ObjectIdentity,
        from: LeaseState,
        to: LeaseState,
    ) LeaseError!void {
        if (!self.logical_owner.same(owner)) return error.OwnerMismatch;
        if (self.lease_id == 0 or self.identity.generation == 0 or
            self.physical_queue.generation == 0 or self.logical_owner.generation == 0)
            return error.StaleGeneration;
        if (self.state == .completion and to == .completion) return error.DuplicateCompletion;
        if (self.state != from) return error.InvalidTransition;
        if (!allowedTransition(from, to)) return error.InvalidTransition;
        if (from == .completion and to == .free)
            try self.claimCompletion();

        self.state = to;
        self.bumpLeaseId();
    }

    /// 在不改变物理回收身份的前提下转移队列本地逻辑 owner。
    /// 租约仍保持其当前流水线状态。
    pub fn transferOwner(
        self: *BufferLease,
        owner: identity.ObjectIdentity,
        lease_id: u64,
        next_owner: identity.ObjectIdentity,
    ) LeaseError!void {
        try self.validateCurrent(owner, lease_id);
        if (self.state == .free) return error.InvalidTransition;
        if (self.state == .completion) return error.DuplicateCompletion;
        if (next_owner.generation == 0) return error.StaleGeneration;
        self.logical_owner = next_owner;
    }

    /// 将以交给协议/队列边界的租约归还给协议 owner。
    /// 这是有意显式的，而不是把无效状态当作已释放的租约。
    pub fn rollbackToProtocol(
        self: *BufferLease,
        owner: identity.ObjectIdentity,
        lease_id: u64,
    ) LeaseError!void {
        try self.validateCurrent(owner, lease_id);
        switch (self.state) {
            .tx, .rx_handoff, .app => {},
            .completion => return error.DuplicateCompletion,
            else => return error.InvalidTransition,
        }
        self.state = .protocol;
        self.bumpLeaseId();
    }

    /// 完成一个已处于 completion 所有权的租约，并将其返回 free 状态。
    /// 即使是同一 BufferLease 的两份独立值副本，completion token
    /// 也不能被消费两次。
    pub fn completeToFree(
        self: *BufferLease,
        owner: identity.ObjectIdentity,
        lease_id: u64,
    ) LeaseError!void {
        if (!self.logical_owner.same(owner)) return error.OwnerMismatch;
        if (self.completion_authority) |authority| {
            if (authority.authority.claim.incarnationId() != authority.incarnation or
                (self.completion_incarnation != 0 and self.completion_incarnation != authority.incarnation))
                return error.StaleGeneration;
            if (try authority.wasCompleted(lease_id)) return error.DuplicateCompletion;
        } else if (self.completion_claim) |claim| {
            if (self.completion_incarnation != 0 and
                claim.incarnationId() != self.completion_incarnation)
                return error.StaleGeneration;
            if (claim.wasCompleted(lease_id)) return error.DuplicateCompletion;
        } else if (self.completion_token) |token| {
            if (self.completion_incarnation != 0 and
                token.incarnationId() != self.completion_incarnation)
                return error.StaleGeneration;
            if (token.wasCompleted(lease_id)) return error.DuplicateCompletion;
        }
        try self.validateCurrent(owner, lease_id);
        if (self.state != .completion) return error.InvalidTransition;
        try self.claimCompletion();
        self.state = .free;
        self.bumpLeaseId();
    }

    fn validateCurrent(self: BufferLease, owner: identity.ObjectIdentity, lease_id: u64) LeaseError!void {
        if (!self.logical_owner.same(owner)) return error.OwnerMismatch;
        if (self.lease_id == 0 or self.lease_id != lease_id) return error.InvalidLeaseId;
        if (self.identity.generation == 0 or self.physical_queue.generation == 0 or
            self.logical_owner.generation == 0)
            return error.StaleGeneration;
    }

    fn claimCompletion(self: *BufferLease) LeaseError!void {
        if (self.completion_authority) |authority| {
            if (self.completion_incarnation != 0 and
                authority.authority.claim.incarnationId() != self.completion_incarnation)
                return error.StaleGeneration;
            try authority.claim(self.lease_id);
            return;
        }
        if (self.completion_claim) |claim| {
            if (self.completion_incarnation != 0 and
                claim.incarnationId() != self.completion_incarnation)
                return error.StaleGeneration;
            try claim.claim(self.lease_id);
            return;
        }
        const token = self.completion_token orelse return error.MissingCompletionToken;
        if (self.completion_incarnation != 0 and token.incarnationId() != self.completion_incarnation)
            return error.StaleGeneration;
        try token.claimCompletion(self.lease_id);
    }

    fn bumpLeaseId(self: *BufferLease) void {
        self.lease_id +%= 1;
        if (self.lease_id == 0) self.lease_id = 1;
    }

    pub fn validate(
        self: BufferLease,
        owner: identity.ObjectIdentity,
        expected_state: LeaseState,
        buffer_bytes: u32,
    ) (identity.IdentityError || LeaseError)!void {
        try self.identity.validate(.buffer, self.identity.slot, self.identity.generation);
        if (!generationValid(self.physical_queue) or !generationValid(self.logical_owner))
            return error.StaleGeneration;
        if (self.completion_token == null and self.completion_claim == null and self.completion_authority == null)
            return error.MissingCompletionToken;
        if (self.completion_authority) |authority| {
            if (self.completion_incarnation == 0 or
                authority.authority.claim.incarnationId() != self.completion_incarnation or
                authority.incarnation != self.completion_incarnation)
                return error.StaleGeneration;
        }
        if (self.completion_claim) |claim| {
            if (self.completion_incarnation == 0 or claim.incarnationId() != self.completion_incarnation)
                return error.StaleGeneration;
        }
        if (self.completion_token) |token| {
            if (self.completion_incarnation != 0 and token.incarnationId() != self.completion_incarnation)
                return error.StaleGeneration;
        }
        if (!self.logical_owner.same(owner)) return error.OwnerMismatch;
        if (self.state != expected_state) {
            if (self.state == .completion and expected_state == .completion)
                return error.DuplicateCompletion;
            return error.InvalidTransition;
        }
        if (self.lease_id == 0) return error.InvalidLeaseId;
        try self.validateBounds(buffer_bytes);
    }

    pub fn validateBounds(self: BufferLease, buffer_bytes: u32) LeaseError!void {
        const end = @as(u64, self.offset) + @as(u64, self.length);
        if (end > buffer_bytes) return error.InvalidBounds;
    }

    pub fn validateIdentity(self: BufferLease, expected: identity.ObjectIdentity) (identity.IdentityError || LeaseError)!void {
        if (self.identity.domain != expected.domain or self.identity.slot != expected.slot)
            return error.OwnerMismatch;
        if (self.identity.generation != expected.generation) return error.StaleGeneration;
    }
};

fn allowedTransition(from: LeaseState, to: LeaseState) bool {
    return switch (from) {
        .free => to == .rx,
        .rx => to == .protocol,
        .protocol => to == .tx or to == .app or to == .rx_handoff or to == .completion,
        .tx => to == .completion,
        .app => to == .protocol or to == .completion,
        .rx_handoff => to == .protocol,
        .completion => to == .free,
    };
}

fn generationValid(self: identity.ObjectIdentity) bool {
    return self.generation != 0;
}
