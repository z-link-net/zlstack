//! AppRuntime 的 shard 访问。
//! 从 app_runtime.zig 拆分：shard accessor、AppShard 选择、flow shard 路由。
const std = @import("std");
const zlink = @import("zlink");
const app_shard_mod = @import("app_shard.zig");
const runtime_context = @import("../core/runtime_context.zig");
const AppRuntime = @import("app_runtime.zig").AppRuntime;
const AppShardHandle = app_shard_mod.AppShardHandle;

pub fn shardRuntime(self: *AppRuntime, index: usize) *app_shard_mod.AppShardRuntime {
    return &self.app_shards[index];
}

pub fn shardProtocolContext(self: *AppRuntime, index: usize) *runtime_context.RuntimeContext {
    return self.app_shards[index].protocol.context;
}

pub fn shardSessionTable(self: *AppRuntime, index: usize) *@import("../../core/session.zig").SessionTable {
    return &self.app_shards[index].protocol.context.sessions;
}

pub fn shardEngine(self: *AppRuntime, index: usize) ?*zlink.Engine {
    return self.app_shards[index].protocol.context.protocolEngine();
}

pub fn selectAppShardForNewFlow(self: *const AppRuntime, flow_hash: u64) app_shard_mod.AppShardHandle {
    return self.shards.selectNewFlow(flow_hash);
}

/// 规范化 flow key 的稳定 shard 选择。flow key 做了
/// 方向归一化，因此一条流的两个方向及其每个包
/// 都会解析到与建立连接时那个包相同的 shard。
pub fn shardForFlowKey(self: *const AppRuntime, flow_key: anytype) usize {
    const count = self.shardCount();
    if (count <= 1) return 0;
    return @intCast(std.hash.Wyhash.hash(0, std.mem.asBytes(flow_key)) % @as(u64, count));
}

/// 兼容兜底：根据 envelope 头哈希尽力选择 shard。仅用于
/// 缺少规范化 flow key 的调用方；权威的
/// RX 路径（submitTypedRxItem）按 shardForFlowKey 路由。
pub fn shardForHeaderHash(self: *const AppRuntime, header_hash: u64) usize {
    const count = self.shardCount();
    if (count <= 1) return 0;
    return @intCast(header_hash % @as(u64, count));
}

pub fn ownsListenerPort(self: *const AppRuntime, port: u16) bool {
    return self.protocol.context.sessions.findListenerByPort(port) != null;
}
