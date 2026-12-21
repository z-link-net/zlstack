//! zlcore 钩子桥接层。
//! 将 zlcore 侧的 C ABI 事件与回调适配到 zlstack 运行时/zig_api。
const std = @import("std");
const zig_api = @import("zig_api.zig");
const zabi = @import("zlstack_abi");
const runtime = @import("../runtime/core/init.zig");
const swallowed = @import("../common/swallowed.zig");
const zig_api_peer = @import("zig_api_peer.zig");

const SocketEvent = extern struct {
    typ: zabi.EventType,
    conn_id: u64,
    listener_id: u64,
    data_ptr: ?*const u8,
    data_len: u64,
};

const RegisterAppResp = extern struct {
    status: i32,
    hugepage_path: [128]u8,
    pool_size: u64,
    rx_ring_offset: u64,
    tx_ring_offset: u64,
    control_shm_offset: u64 = 0,
    control_shm_size: u64 = 0,
};

const BindPortResp = extern struct {
    status: i32,
    listener_id: u64,
};

const ConnectResp = extern struct {
    status: i32,
    conn_id: u64,
};

const AcceptConnResp = extern struct {
    status: i32,
    conn_id: u64,
    peer_ip4: u32 = 0,
    peer_port: u16 = 0,
    peer_family: u16 = 0,
    generation: u64 = 0,
    peer_ip6: [16]u8 = [_]u8{0} ** 16,
};

export fn __zlstack_runtime_ready() callconv(.c) bool {
    return runtime.getOrNull() != null;
}

export fn zlstack_buf_alloc() callconv(.c) ?*anyopaque {
    const rt = runtime.getOrInit();
    const engine = rt.primaryShard().protocolEngine() orelse return null;
    const pkt = engine.getPool().allocFast(2048) catch return null;
    return @ptrCast(pkt.buf_addr);
}

export fn zlstack_buf_release(buf: *anyopaque) callconv(.c) void {
    const rt = runtime.getOrInit();
    const ptr: [*]u8 = @ptrCast(buf);
    for (rt.shards) |*shard| {
        const engine = shard.protocolEngine() orelse continue;
        const pool = engine.getPool();
        if (pool.containsDataPtr(ptr)) {
            _ = pool.freeDataPtr(ptr);
            return;
        }
    }
}

export fn zlstack_buf_capacity() callconv(.c) u32 {
    return 2048;
}

export fn zlstack_buf_pool_size() callconv(.c) u64 {
    return 1024 * 1024 * 16;
}

export fn zlstack_buf_pool_available() callconv(.c) u64 {
    return 1024 * 1024 * 8;
}

export fn zlstack_wait_on(worker_id: u16, timeout_ms: i32) callconv(.c) usize {
    return zig_api.waitOn(worker_id, timeout_ms) catch 0;
}

export fn zlstack_reap_on(worker_id: u16) callconv(.c) SocketEvent {
    const ev = zig_api.reapOn(worker_id) orelse return SocketEvent{
        .typ = @as(zabi.EventType, @enumFromInt(1)),
        .conn_id = 0,
        .listener_id = 0,
        .data_ptr = null,
        .data_len = 0,
    };
    return SocketEvent{
        .typ = ev.typ,
        .conn_id = ev.conn_id orelse 0,
        .listener_id = ev.listener_id orelse 0,
        .data_ptr = null,
        .data_len = 0,
    };
}

export fn zlstack_reap_on_batch(worker_id: u16, out: [*]SocketEvent, out_len: usize) callconv(.c) usize {
    var scratch: [64]zig_api.Event = undefined;
    const count = @min(out_len, scratch.len);
    const n = zig_api.reapOnBatch(worker_id, scratch[0..count]);
    var i: usize = 0;
    while (i < n) : (i += 1) {
        out[i] = SocketEvent{
            .typ = scratch[i].typ,
            .conn_id = scratch[i].conn_id orelse 0,
            .listener_id = scratch[i].listener_id orelse 0,
            .data_ptr = null,
            .data_len = 0,
        };
    }
    return n;
}

export fn zlstack_drive_once() callconv(.c) usize {
    if (runtime.getOrNull()) |rt| {
        _ = rt;
    }
    return 0;
}

export fn zlstack_ipc_register_app(pid: i32, worker_count: u32) callconv(.c) RegisterAppResp {
    _ = pid;
    _ = worker_count;
    var hp_path: [128]u8 = undefined;
    @memset(&hp_path, 0);
    return RegisterAppResp{
        .status = 0,
        .hugepage_path = hp_path,
        .pool_size = 1024 * 1024 * 16,
        .rx_ring_offset = 4096,
        .tx_ring_offset = 4096 + 4096 * @sizeOf(zabi.ipc.ShmDescriptor),
    };
}

export fn zlstack_ipc_bind_port(port: u16) callconv(.c) BindPortResp {
    const lid = zig_api.listen(port) catch {
        return BindPortResp{ .status = -1, .listener_id = 0 };
    };
    return BindPortResp{ .status = 0, .listener_id = lid };
}

export fn zlstack_ipc_bind_udp_port(port: u16) callconv(.c) BindPortResp {
    const id = zig_api.udpOpen(port) catch {
        return BindPortResp{ .status = -1, .listener_id = 0 };
    };
    return BindPortResp{ .status = 0, .listener_id = id };
}
export fn zlstack_ipc_bind_port_all(port: u16) callconv(.c) BindPortResp {
    zig_api.listenOnAllShards(port) catch {
        return BindPortResp{ .status = -1, .listener_id = 0 };
    };
    return BindPortResp{ .status = 0, .listener_id = 0 };
}

export fn zlstack_ipc_accept_conn(listener_id: u64) callconv(.c) AcceptConnResp {
    const cid = zig_api.accept(listener_id) catch {
        return AcceptConnResp{ .status = -1, .conn_id = 0 };
    };
    const peer = zig_api_peer.connPeerInfo(cid);
    return AcceptConnResp{
        .status = 0,
        .conn_id = cid,
        .peer_ip4 = peer.ip4,
        .peer_port = peer.port,
        .peer_family = peer.family,
        .generation = peer.generation,
        .peer_ip6 = peer.ip6,
    };
}

export fn zlstack_ipc_connect_req(remote_ip: u32, remote_port: u16) callconv(.c) ConnectResp {
    const cid = zig_api.connect(remote_ip, remote_port) catch {
        return ConnectResp{ .status = -1, .conn_id = 0 };
    };
    return ConnectResp{ .status = 0, .conn_id = cid };
}

export fn zlstack_ipc_udp_close_conn(conn_id: u64) callconv(.c) void {
    zig_api.udpClose(conn_id) catch {
        swallowed.note(.abi_best_effort);
    };
}

export fn zlstack_ipc_close_conn(conn_id: u64) callconv(.c) void {
    zig_api.close(conn_id) catch {
        swallowed.note(.abi_best_effort);
    };
}
