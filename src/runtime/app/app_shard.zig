//! 纯值 AppShard 工厂与流亲和契约。
//!
//! 首个生产配置为每个 App 使用一个分片。本模块显式定义身份、配额与
//! 新流选择规则，而不暴露 Engine、SessionTable、lane 或物理 QueueOwner 指针。

const std = @import("std");
const identity = @import("../core/object_identity.zig");
const app_protocol_runtime = @import("app_protocol_runtime.zig");

pub const AppShardHandle = struct {
    app: identity.AppRuntimeHandle,
    shard_index: u16,
    generation: u32,

    pub fn same(self: AppShardHandle, other: AppShardHandle) bool {
        return self.app.same(other.app) and self.shard_index == other.shard_index and self.generation == other.generation;
    }
};

pub const Quota = struct {
    rx: u32 = 16384,
    tx: u32 = 16384,
    connections: u32 = 16384,
};

pub const Resource = enum { rx, tx, connections };

pub const Usage = struct {
    rx: u32 = 0,
    tx: u32 = 0,
    connections: u32 = 0,
};

pub const Error = error{ StaleGeneration, QuotaExceeded };

pub const AppShard = struct {
    handle: AppShardHandle,
    quota: Quota,
};

pub const Factory = struct {
    allocator: std.mem.Allocator,
    shards: []AppShard,
    usage: []Usage,

    pub fn init(allocator: std.mem.Allocator, app: identity.AppRuntimeHandle, shard_count: u16, quota: Quota) !Factory {
        const bounded = @max(@as(u16, 1), @min(shard_count, 64));
        const shards = try allocator.alloc(AppShard, bounded);
        errdefer allocator.free(shards);
        const usage = try allocator.alloc(Usage, bounded);
        errdefer allocator.free(usage);
        for (shards, 0..) |*shard, index| {
            shard.* = .{
                .handle = .{ .app = app, .shard_index = @intCast(index), .generation = 1 },
                .quota = quota,
            };
        }
        @memset(usage, .{});
        return .{ .allocator = allocator, .shards = shards, .usage = usage };
    }

    pub fn deinit(self: *Factory) void {
        self.allocator.free(self.shards);
        self.allocator.free(self.usage);
        self.shards = &.{};
        self.usage = &.{};
    }

    pub fn count(self: *const Factory) usize {
        return self.shards.len;
    }

    /// 压力只可影响新流放置。调用方提供归一化的流哈希；
    /// 已建立的路径保留其返回值。
    pub fn selectNewFlow(self: *const Factory, flow_hash: u64) AppShardHandle {
        return self.shards[@intCast(flow_hash % self.shards.len)].handle;
    }

    pub fn validateEstablished(self: *const Factory, handle: AppShardHandle) bool {
        for (self.shards) |shard| {
            if (shard.handle.same(handle)) return true;
        }
        return false;
    }

    pub fn quotaFor(self: *const Factory, handle: AppShardHandle) ?Quota {
        for (self.shards) |shard| {
            if (shard.handle.same(handle)) return shard.quota;
        }
        return null;
    }

    fn indexOf(self: *const Factory, handle: AppShardHandle) ?usize {
        for (self.shards, 0..) |shard, index| {
            if (shard.handle.same(handle)) return index;
        }
        return null;
    }

    pub fn usageFor(self: *const Factory, handle: AppShardHandle) ?Usage {
        const index = self.indexOf(handle) orelse return null;
        return self.usage[index];
    }

    pub fn tryReserve(self: *Factory, handle: AppShardHandle, resource: Resource) Error!void {
        const index = self.indexOf(handle) orelse return error.StaleGeneration;
        const quota = self.shards[index].quota;
        const current = switch (resource) {
            .rx => self.usage[index].rx,
            .tx => self.usage[index].tx,
            .connections => self.usage[index].connections,
        };
        const limit = switch (resource) {
            .rx => quota.rx,
            .tx => quota.tx,
            .connections => quota.connections,
        };
        if (current >= limit) return error.QuotaExceeded;
        switch (resource) {
            .rx => self.usage[index].rx += 1,
            .tx => self.usage[index].tx += 1,
            .connections => self.usage[index].connections += 1,
        }
    }

    pub fn release(self: *Factory, handle: AppShardHandle, resource: Resource) Error!void {
        const index = self.indexOf(handle) orelse return error.StaleGeneration;
        const value = switch (resource) {
            .rx => &self.usage[index].rx,
            .tx => &self.usage[index].tx,
            .connections => &self.usage[index].connections,
        };
        if (value.* != 0) value.* -= 1;
    }
};

/// 每分片协议运行时，拥有独立的 Engine、SessionTable 与 worker。
/// 每个 AppShardRuntime 拥有自己的 AppProtocolRuntime（其内含一个
/// 带独立 Engine、SessionTable 与 protocol_lock 的 RuntimeContext）。
pub const AppShardRuntime = struct {
    handle: AppShardHandle,
    protocol: *app_protocol_runtime.AppProtocolRuntime,
    is_running: std.atomic.Value(bool),
    shard_index: u16,
    rx_consumer_token: u64,

    const RX_NO_CONSUMER: u64 = 0;

    pub fn deinit(self: *AppShardRuntime) void {
        self.protocol.deinit();
    }

    pub fn rxConsumerId(self: *const AppShardRuntime) u64 {
        return @as(u64, self.shard_index) + 1;
    }
};

test "app_shard: AppShard factory creates bounded independent value identities" {
    const app = try identity.AppRuntimeHandle.init(0x8000, 7);
    var factory = try Factory.init(std.testing.allocator, app, 3, .{ .rx = 11, .tx = 13, .connections = 17 });
    defer factory.deinit();
    try std.testing.expectEqual(@as(usize, 3), factory.count());
    const first = factory.selectNewFlow(1);
    const same = factory.selectNewFlow(1);
    try std.testing.expect(first.same(same));
    try std.testing.expect(factory.validateEstablished(first));
    try std.testing.expectEqual(@as(u32, 11), factory.quotaFor(first).?.rx);
}

test "app_shard: AppShard factory keeps flow affinity while distributing new hashes" {
    const app = try identity.AppRuntimeHandle.init(0x8001, 9);
    var factory = try Factory.init(std.testing.allocator, app, 4, .{});
    defer factory.deinit();
    const a = factory.selectNewFlow(4);
    const b = factory.selectNewFlow(5);
    try std.testing.expect(!a.same(b));
    try std.testing.expectEqual(a.shard_index, factory.selectNewFlow(4).shard_index);
}

test "app_shard: AppShard quota is isolated and stale generation fails closed" {
    const app = try identity.AppRuntimeHandle.init(0x8002, 10);
    var factory = try Factory.init(std.testing.allocator, app, 2, .{ .rx = 1, .tx = 1, .connections = 1 });
    defer factory.deinit();
    const a = factory.selectNewFlow(0);
    const b = factory.selectNewFlow(1);
    try factory.tryReserve(a, .rx);
    try std.testing.expectError(error.QuotaExceeded, factory.tryReserve(a, .rx));
    try factory.tryReserve(b, .rx);
    try std.testing.expectEqual(@as(u32, 1), factory.usageFor(a).?.rx);
    try std.testing.expectEqual(@as(u32, 1), factory.usageFor(b).?.rx);
    try std.testing.expectError(error.StaleGeneration, factory.tryReserve(.{ .app = app, .shard_index = 0, .generation = 99 }, .rx));
    try factory.release(a, .rx);
    try std.testing.expectEqual(@as(u32, 0), factory.usageFor(a).?.rx);
}
