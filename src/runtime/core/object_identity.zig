//! 跨运行时所有权边界的对象类型化身份标识。
const std = @import("std");

pub const ObjectDomain = enum(u8) {
    physical_queue,
    app_runtime,
    listener,
    connection,
    buffer,
};

pub const IdentityError = error{
    WrongDomain,
    SlotMismatch,
    StaleGeneration,
    InvalidGeneration,
};

pub const ObjectIdentity = struct {
    domain: ObjectDomain,
    slot: u32,
    generation: u64,

    pub fn init(domain: ObjectDomain, slot: u32, generation: u64) IdentityError!ObjectIdentity {
        if (generation == 0) return error.InvalidGeneration;
        return .{ .domain = domain, .slot = slot, .generation = generation };
    }

    pub fn validate(self: ObjectIdentity, expected: ObjectDomain, slot: u32, generation: u64) IdentityError!void {
        if (self.domain != expected) return error.WrongDomain;
        if (self.slot != slot) return error.SlotMismatch;
        if (generation == 0 or self.generation != generation) return error.StaleGeneration;
    }

    pub fn same(self: ObjectIdentity, other: ObjectIdentity) bool {
        return self.domain == other.domain and
            self.slot == other.slot and
            self.generation == other.generation;
    }
};

pub const AppRuntimeHandle = struct {
    slot: u32,
    generation: u64,

    pub fn init(slot: u32, generation: u64) IdentityError!AppRuntimeHandle {
        if (generation == 0) return error.InvalidGeneration;
        return .{ .slot = slot, .generation = generation };
    }

    pub fn identity(self: AppRuntimeHandle) ObjectIdentity {
        return .{ .domain = .app_runtime, .slot = self.slot, .generation = self.generation };
    }

    pub fn same(self: AppRuntimeHandle, other: AppRuntimeHandle) bool {
        return self.slot == other.slot and self.generation == other.generation;
    }
};
test "object_identity: app runtime handle exposes typed identity" {
    const handle = try AppRuntimeHandle.init(7, 11);
    try handle.identity().validate(.app_runtime, 7, 11);
    try std.testing.expect(handle.same(.{ .slot = 7, .generation = 11 }));
    try std.testing.expectError(error.InvalidGeneration, AppRuntimeHandle.init(7, 0));
}

test "object_identity: identity rejects stale generation" {
    const current = try ObjectIdentity.init(.app_runtime, 3, 8);
    try std.testing.expectError(error.StaleGeneration, current.validate(.app_runtime, 3, 7));
    try std.testing.expectError(error.StaleGeneration, current.validate(.app_runtime, 3, 0));
}

test "object_identity: identity rejects wrong domain" {
    const identity = try ObjectIdentity.init(.physical_queue, 4, 2);
    try std.testing.expectError(error.WrongDomain, identity.validate(.app_runtime, 4, 2));
    try std.testing.expectError(error.SlotMismatch, identity.validate(.physical_queue, 5, 2));
}
