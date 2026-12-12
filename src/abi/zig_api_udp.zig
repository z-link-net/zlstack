//! zig_api_udp.zig — UDP 通信功能模块（从 zig_api.zig 拆分）
const std = @import("std");
const runtime = @import("../runtime/core/init.zig");
const scheduler = @import("../core/scheduler.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const zig_api_socket = @import("zig_api_socket.zig");
const zig_api = @import("zig_api.zig");
const swallowed = @import("../common/swallowed.zig");

pub const UdpHandle = u64;
pub const UdpRecv = struct {
    n: usize,
    conn_id: UdpHandle,
};

const getShard = zig_api_socket.getShard;
const decodeIndex = zig_api_socket.decodeIndex;
const encodeConnHandle = zig_api_socket.encodeConnHandle;

/// 打开 UDP socket 并绑定到本地端口，返回 UDP 句柄
pub fn udpOpen(local_port: u16) !UdpHandle {
    const rt = runtime.getOrInit();
    const worker = scheduler.assign(local_port, rt.workers, rt.config.affinity);
    const shard_idx = zig_api.mapWorkerToActiveShard(rt, worker);
    const shard = &rt.shards[shard_idx];
    const id = try shard.sessionTable().createConn(local_port, worker);
    errdefer shard.sessionTable().destroyConn(id);
    const conn = shard.sessionTable().getConn(id) orelse return error.BadFd;
    conn.state = .bound;
    conn.protocol = .udp;
    conn.local_port = local_port;

    const physical_udp_registration = zig_api.ownsPhysicalAfXdp(rt);
    if (physical_udp_registration) {
        if (!af_xdp.updateXdpConfig(local_port, rt.config.af_xdp_queue_count, rt.config.af_xdp_queue))
            return error.BackendUnavailable;
        try af_xdp.registerUdpPort(local_port);
        if (shard.sessionTable().getConn(id)) |registered_conn| registered_conn.physical_protocol_registration = true;
        errdefer af_xdp.unregisterUdpPort(local_port) catch {
            swallowed.note(.abi_best_effort);
        };
    }

    const engine = shard.protocolEngine() orelse {
        std.log.err("udpOpen: no protocol engine for local_port={} worker={} shard={} backend={s} queue_count={} shards={}", .{
            local_port, worker, shard_idx, @tagName(rt.active_backend), rt.config.af_xdp_queue_count, rt.shards.len,
        });
        return error.NotSupported;
    };
    const zconn = engine.openUdp(local_port) catch return error.WouldBlock;
    errdefer engine.close(zconn) catch {
        swallowed.note(.abi_best_effort);
    };
    try shard.sessionTable().bindZlinkConn(id, zconn);
    return encodeConnHandle(shard_idx, id);
}

/// 通过 UDP 连接发送数据到指定目标地址
pub fn udpSendTo(conn_id: UdpHandle, dst_ip: u32, dst_port: u16, buf: []const u8) !usize {
    const rt = runtime.getOrInit();
    const shard = getShard(rt, conn_id) orelse return error.BadFd;
    const index = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
    const engine = shard.protocolEngine() orelse return error.NotSupported;
    const zconn = conn.zlink_conn orelse return error.BadFd;

    const n = engine.sendTo(zconn, dst_ip, dst_port, buf) catch |err| switch (err) {
        error.WouldBlock => return error.WouldBlock,
        else => return error.BadFd,
    };

    try shard.sessionTable().noteSend(index, n);
    return n;
}

pub fn udpRecv(conn_id: UdpHandle, out: []u8) !UdpRecv {
    const n = try zig_api.recv(conn_id, out);
    return .{ .n = n, .conn_id = conn_id };
}

/// 关闭 UDP 连接
pub fn udpClose(conn_id: UdpHandle) !void {
    const rt = runtime.getOrInit();
    const shard = getShard(rt, conn_id) orelse return error.BadFd;
    const index = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
    if (conn.protocol != @import("../core/conn.zig").TransportProtocol.udp) return zig_api.close(conn_id);
    try zig_api.close(conn_id);
}
