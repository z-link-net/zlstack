//! 内部 AppRuntime 到 QueueOwner 的绑定身份。
//!
//! 该定义刻意位于 zlstack-abi 之外。AppRuntime 代次标识
//! 逻辑运行时；binding_epoch 与 token 标识一次物理绑定
//! 实例，并在每次 bind/rebind 时失效。
const std = @import("std");
const object_identity = @import("object_identity.zig");

pub const BindingError = error{
    Inactive,
    InvalidEpoch,
    InvalidToken,
    RuntimeMismatch,
    QueueMismatch,
    StaleEpoch,
    CapabilityMismatch,
};

pub const CoLocationDecision = struct {
    owner_cpu: u32,
    runtime_cpu: u32,
    co_located: bool,
    smt_sibling: bool = false,
    numa_local: bool = false,
    oversubscribed: bool = false,

    pub fn direct(self: *const CoLocationDecision) bool {
        return self.co_located and !self.oversubscribed;
    }
};

pub const BindingCapability = struct {
    runtime: object_identity.AppRuntimeHandle,
    queue: object_identity.ObjectIdentity,
    binding_epoch: u64,
    token: u64,

    pub fn validate(
        self: *const BindingCapability,
        runtime: object_identity.AppRuntimeHandle,
        queue: object_identity.ObjectIdentity,
        binding_epoch: u64,
        token: u64,
    ) BindingError!void {
        if (self.binding_epoch == 0 or binding_epoch == 0) return error.InvalidEpoch;
        if (self.token == 0 or token == 0) return error.InvalidToken;
        if (!self.runtime.same(runtime)) return error.RuntimeMismatch;
        if (!self.queue.same(queue)) return error.QueueMismatch;
        if (self.binding_epoch != binding_epoch) return error.StaleEpoch;
        if (self.token != token) return error.CapabilityMismatch;
    }
};

pub const BindingSnapshot = struct {
    capability: BindingCapability,
    affinity: CoLocationDecision,
    active: bool = true,

    pub fn init(
        runtime: object_identity.AppRuntimeHandle,
        queue: object_identity.ObjectIdentity,
        binding_epoch: u64,
        affinity: CoLocationDecision,
    ) BindingError!BindingSnapshot {
        if (binding_epoch == 0) return error.InvalidEpoch;
        const token = nextCapabilityToken();
        return .{
            .capability = .{
                .runtime = runtime,
                .queue = queue,
                .binding_epoch = binding_epoch,
                .token = token,
            },
            .affinity = affinity,
        };
    }

    pub fn inactive(self: BindingSnapshot) BindingSnapshot {
        var result = self;
        result.active = false;
        return result;
    }

    pub fn validate(self: *const BindingSnapshot, runtime: object_identity.AppRuntimeHandle, queue: object_identity.ObjectIdentity, epoch: u64, token: u64) BindingError!void {
        if (!self.active) return error.Inactive;
        try self.capability.validate(runtime, queue, epoch, token);
    }
};

var capability_sequence = std.atomic.Value(u64).init(1);

fn nextCapabilityToken() u64 {
    const token = capability_sequence.fetchAdd(1, .monotonic);
    // 回绕后的零令牌永远不是有效能力。进程需要签发 2^64 次绑定
    // 才会到达该分支；显式保留此不变量。
    if (token == 0) return capability_sequence.fetchAdd(1, .monotonic);
    return token;
}

test "binding_snapshot: binding snapshot separates runtime generation from binding epoch" {
    const runtime = try object_identity.AppRuntimeHandle.init(7, 0x1_0000_0001);
    const queue = try object_identity.ObjectIdentity.init(.physical_queue, 3, 9);
    const snapshot = try BindingSnapshot.init(runtime, queue, 1, .{
        .owner_cpu = 4,
        .runtime_cpu = 4,
        .co_located = true,
    });

    try snapshot.validate(runtime, queue, 1, snapshot.capability.token);
    try std.testing.expectError(error.StaleEpoch, snapshot.validate(runtime, queue, 2, snapshot.capability.token));
    try std.testing.expectError(error.CapabilityMismatch, snapshot.validate(runtime, queue, 1, snapshot.capability.token + 1));
    try std.testing.expectError(error.RuntimeMismatch, snapshot.validate(.{ .slot = 7, .generation = 2 }, queue, 1, snapshot.capability.token));
}

test "binding_snapshot: same physical queue gets a new capability on every binding epoch" {
    const runtime = try object_identity.AppRuntimeHandle.init(2, 8);
    const queue = try object_identity.ObjectIdentity.init(.physical_queue, 1, 3);
    const first = try BindingSnapshot.init(runtime, queue, 1, .{ .owner_cpu = 1, .runtime_cpu = 1, .co_located = true });
    const second = try BindingSnapshot.init(runtime, queue, 2, .{ .owner_cpu = 1, .runtime_cpu = 2, .co_located = false });

    try std.testing.expect(first.capability.token != second.capability.token);
    try std.testing.expectError(error.StaleEpoch, second.validate(runtime, queue, first.capability.binding_epoch, first.capability.token));
    try std.testing.expect(second.affinity.direct() == false);
}
