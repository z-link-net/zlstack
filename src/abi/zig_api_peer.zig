//! ABI 句柄 -> 连接对端信息（peer IPv4 + generation）查询。
const std = @import("std");
const zabi = @import("zlstack_abi");
const Handle = zabi.Handle;
const conn_mod = @import("../core/conn.zig");
const zig_api_handles = @import("zig_api_handles.zig");
const runtime_core = @import("../runtime/core/init.zig");

pub fn connPeerInfo(handle: u64) conn_mod.PeerInfo {
    const class = zig_api_handles.classifyHandle(handle);
    if (class == .active_app or class == .legacy_app) {
        if (zig_api_handles.resolveAppContextForHandle(handle)) |ctx_opt| {
            if (ctx_opt) |ctx| {
                defer ctx.releaseIngress();
                return ctx.stack_runtime.connPeerInfo(handle);
            }
        } else |_| {}
        return .{};
    }
    if (class == .legacy_physical) {
        const rt = runtime_core.getOrNull() orelse return .{};
        const shard_idx = Handle.decodeShard(handle);
        if (shard_idx >= rt.shards.len) return .{};
        const shard = &rt.shards[shard_idx];
        const conn = shard.sessionTable().getConnByHandle(handle) orelse return .{};
        var info = conn_mod.PeerInfo{ .generation = conn.generation };
        if (conn.zlink_conn) |zconn| {
            if (shard.protocolEngine()) |engine| {
                if (engine.getPeerAddr(zconn)) |pn| {
                    info = conn_mod.peerInfoFromZlinkAddr(pn.family, pn.ip4, pn.ip6, pn.port, conn.generation);
                } else |_| {}
            }
        }
        return info;
    }
    return .{};
}
