//! UDS 交付路由域与代际感知的路由元数据。
const identity = @import("../../runtime/core/object_identity.zig");

/// 内部 UDS 交付路由域。它绝不序列化到
/// 冻结的 zstack-abi IPC 或 SHM 布局中。
pub const DeliveryRouteDomain = enum(u8) {
    legacy_physical,
    app_runtime,
};

pub const MAX_ROUTE_SHARDS: u16 = 64;

/// 可零初始化的内部路由元数据。DeliveryItem 值由
/// MPSC 队列以 std.mem.zeroes 初始化，因此这里必须保持 struct 而非
/// tagged union。`domain` 是唯一权威判别字段。
pub const DeliveryRouteSidecarV1 = struct {
    domain_tag: DeliveryRouteDomain = .legacy_physical,
    physical_shard: u16 = 0,
    app_handle: identity.AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    drain_shard: u16 = 0,

    pub const Error = error{ InvalidShard, InvalidGeneration, WrongDomain };

    pub fn legacy(shard_idx: u16) Error!DeliveryRouteSidecarV1 {
        if (shard_idx >= MAX_ROUTE_SHARDS) return error.InvalidShard;
        return .{ .domain_tag = .legacy_physical, .physical_shard = shard_idx };
    }

    pub fn appRuntime(handle: identity.AppRuntimeHandle, drain_shard: u16) Error!DeliveryRouteSidecarV1 {
        if (handle.generation == 0) return error.InvalidGeneration;
        if (drain_shard >= MAX_ROUTE_SHARDS) return error.InvalidShard;
        return .{
            .domain_tag = .app_runtime,
            .app_handle = handle,
            .drain_shard = drain_shard,
        };
    }

    pub fn domain(self: DeliveryRouteSidecarV1) DeliveryRouteDomain {
        return self.domain_tag;
    }

    pub fn projectedShard(self: DeliveryRouteSidecarV1) u16 {
        return switch (self.domain_tag) {
            .legacy_physical => self.physical_shard,
            .app_runtime => self.drain_shard,
        };
    }

    pub fn validate(self: DeliveryRouteSidecarV1, runtime_shards: usize) Error!void {
        if (runtime_shards > MAX_ROUTE_SHARDS or @as(usize, self.projectedShard()) >= runtime_shards)
            return error.InvalidShard;
        switch (self.domain_tag) {
            .legacy_physical => {},
            .app_runtime => if (self.app_handle.generation == 0) return error.InvalidGeneration,
        }
    }

    pub fn sameIdentity(self: DeliveryRouteSidecarV1, other: DeliveryRouteSidecarV1) bool {
        if (self.domain_tag != other.domain_tag) return false;
        return switch (self.domain_tag) {
            .legacy_physical => self.physical_shard == other.physical_shard,
            .app_runtime => self.app_handle.slot == other.app_handle.slot and
                self.app_handle.generation == other.app_handle.generation and
                self.drain_shard == other.drain_shard,
        };
    }
};

pub fn validateLegacyAckRoute(
    route: DeliveryRouteSidecarV1,
    queue_shard: u16,
    runtime_shards: usize,
) DeliveryRouteSidecarV1.Error!void {
    try route.validate(runtime_shards);
    if (route.domain() != .legacy_physical) return error.WrongDomain;
    if (route.projectedShard() != queue_shard) return error.WrongDomain;
}

const std = @import("std");

test "delivery_route: legacy route validates physical shard and projects the same shard" {
    const route = try DeliveryRouteSidecarV1.legacy(3);
    try route.validate(MAX_ROUTE_SHARDS);
    try std.testing.expectEqual(@as(u16, 3), route.projectedShard());
    try std.testing.expect(route.domain() == .legacy_physical);
}

test "delivery_route: app runtime route retains full generation-aware identity" {
    const handle = try identity.AppRuntimeHandle.init(7, 99);
    const route = try DeliveryRouteSidecarV1.appRuntime(handle, 2);
    try route.validate(MAX_ROUTE_SHARDS);
    try std.testing.expect(route.sameIdentity(try DeliveryRouteSidecarV1.appRuntime(handle, 2)));
    try std.testing.expect(!route.sameIdentity(try DeliveryRouteSidecarV1.appRuntime(
        try identity.AppRuntimeHandle.init(7, 100),
        2,
    )));
}

test "delivery_route: route rejects invalid generation and out-of-range projections" {
    try std.testing.expectError(error.InvalidShard, DeliveryRouteSidecarV1.legacy(MAX_ROUTE_SHARDS));
    try std.testing.expectError(error.InvalidGeneration, identity.AppRuntimeHandle.init(4, 0));
    try std.testing.expectError(
        error.InvalidShard,
        DeliveryRouteSidecarV1.appRuntime(try identity.AppRuntimeHandle.init(4, 1), MAX_ROUTE_SHARDS),
    );
    const route = try DeliveryRouteSidecarV1.appRuntime(try identity.AppRuntimeHandle.init(4, 1), 2);
    try std.testing.expectError(error.WrongDomain, validateLegacyAckRoute(route, 2, MAX_ROUTE_SHARDS));
    try std.testing.expectError(error.WrongDomain, validateLegacyAckRoute(try DeliveryRouteSidecarV1.legacy(2), 3, MAX_ROUTE_SHARDS));
}
