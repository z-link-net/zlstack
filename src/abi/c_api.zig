//! 面向 SDK 的稳定、高性能 C 语言接口。
// ZLStack C ABI 层（SDK 基础）
// 提供稳定、高性能的 C 语言接口，用于构建多语言 SDK。
// 所有以 zl_ 为前缀的导出函数均可通过 C ABI 调用。

const std = @import("std");
const zig_api = @import("zig_api.zig");
const stats_mod = @import("../observability/stats.zig");
const zabi = @import("zlstack_abi");
const testing = std.testing;

// 错误码：直接使用 v1 ABI 的 zabi.Error（唯一真相源）
//
// 旧实现：ZlResult 是 zabi.Error 的镜像但**值不同**（BAD_FD=-5 vs -2 等），
// 形成 C ABI 内部漂移。P1 任务"消灭 Error 镜像类型"已合并到 zabi.Error。
//
// 兼容性说明：ZlResult 类型名作为 zabi.Error 的别名保留，方便现有用户迁移。
// 新代码应直接使用 zabi.Error。
pub const ZlResult = zabi.Error;

/// Zig 错误 → C ABI 错误码
/// 缺失错误码统一映射到 UNKNOWN（v1 ABI 兜底）
pub const fromZigError = zabi.Error.fromZigError;

// 全局统计信息结构（C 兼容）
pub const ZlStats = extern struct {
    rx_packets: u64,
    tx_packets: u64,
    rx_bytes: u64,
    tx_bytes: u64,
    errors: u64,
    session_lookup_hits: u64 = 0,
    session_lookup_misses: u64 = 0,
    listener_lookup_hits: u64 = 0,
    listener_lookup_misses: u64 = 0,
};

// 运行时信息结构（C 兼容）
pub const ZlRuntimeInfo = extern struct {
    worker_count: u16,
    shard_count: u16,
    active_conns: u32,
    active_listeners: u32,
};

pub const ZlSendRequest = extern struct {
    conn_id: u64,
    data: [*]const u8,
    len: usize,
};

// 初始化 zlstack 运行时
pub export fn zl_init() callconv(.c) ZlResult {
    _ = zig_api.runtimeHandle();
    return .SUCCESS;
}

// 创建监听器并监听指定端口，返回 listener 句柄
pub export fn zl_listener_create(port: u16) callconv(.c) u64 {
    return zig_api.listen(port) catch 0;
}

// 在所有 Shard 上监听指定端口（全队列广播绑定）
pub export fn zl_listener_create_all(port: u16) callconv(.c) ZlResult {
    zig_api.listenOnAllShards(port) catch |err| return fromZigError(err);
    return .SUCCESS;
}

pub export fn zl_conn_open(flow_id: u64) callconv(.c) u64 {
    const remote_ip: u32 = 0x0A000002;
    const remote_port: u16 = @as(u16, @intCast((flow_id % 64511) + 1024));
    return zig_api.connect(remote_ip, remote_port) catch 0;
}

// 向连接发送数据，返回实际发送字节数或负值错误码
pub export fn zl_conn_send(conn: u64, buf: [*]const u8, len: usize) callconv(.c) isize {
    const n = zig_api.send(conn, buf[0..len]) catch |err| {
        return @intCast(@intFromEnum(fromZigError(err)));
    };
    return @intCast(n);
}

// 向连接批量发送多个缓冲区
pub export fn zl_conn_send_batch(conn: u64, data_vec: [*]const ?*const anyopaque, len_vec: [*]const usize, count: usize) callconv(.c) isize {
    var req_bufs: [128][]const u8 = undefined;
    const capped = @min(count, req_bufs.len);
    for (0..capped) |i| {
        const ptr = data_vec[i] orelse return @intCast(@intFromEnum(zabi.Error.UNKNOWN));
        req_bufs[i] = @as([*]const u8, @ptrCast(ptr))[0..len_vec[i]];
    }
    const n = zig_api.sendBatch(conn, req_bufs[0..capped]) catch |err| {
        return @intCast(@intFromEnum(fromZigError(err)));
    };
    return @intCast(n);
}

pub export fn zl_conn_send_batch_multi(reqs: [*]const ZlSendRequest, count: usize) callconv(.c) isize {
    var batch: [128]zig_api.SendRequest = undefined;
    const capped = @min(count, batch.len);
    for (0..capped) |i| {
        batch[i] = .{
            .conn_id = reqs[i].conn_id,
            .buf = reqs[i].data[0..reqs[i].len],
        };
    }
    const n = zig_api.sendBatchMulti(batch[0..capped]) catch |err| {
        return @intCast(@intFromEnum(fromZigError(err)));
    };
    return @intCast(n);
}

// 从连接接收数据，返回实际读取字节数或负值错误码
pub export fn zl_conn_recv(conn: u64, buf: [*]u8, len: usize) callconv(.c) isize {
    const n = zig_api.recv(conn, buf[0..len]) catch |err| {
        return @intCast(@intFromEnum(fromZigError(err)));
    };
    return @intCast(n);
}

// 关闭连接
pub export fn zl_close(conn: u64) callconv(.c) ZlResult {
    zig_api.close(conn) catch |err| return fromZigError(err);
    return .SUCCESS;
}

// 立即刷新所有发送队列到网卡
pub export fn zl_flush() callconv(.c) void {
    zig_api.flushAllTx();
}

// 等待事件就绪，返回可用事件数
pub export fn zl_wait(timeout_ms: c_int) callconv(.c) isize {
    const n = zig_api.wait(timeout_ms) catch |err| {
        return @intCast(@intFromEnum(fromZigError(err)));
    };
    return @intCast(n);
}

// 获取全局统计信息
pub export fn zl_get_global_stats(out_stats: *ZlStats) callconv(.c) ZlResult {
    const rt = zig_api.runtimeHandle();
    rt.refreshAggregatedStats();

    const s = stats_mod.globalStats().snapshot();
    out_stats.* = .{
        .rx_packets = s.rx_packets,
        .tx_packets = s.tx_packets,
        .rx_bytes = s.rx_bytes,
        .tx_bytes = s.tx_bytes,
        .errors = s.errors,
        .session_lookup_hits = s.session_lookup_hits,
        .session_lookup_misses = s.session_lookup_misses,
        .listener_lookup_hits = s.listener_lookup_hits,
        .listener_lookup_misses = s.listener_lookup_misses,
    };
    return .SUCCESS;
}

// 获取运行时信息（worker/shard/连接数等）
pub export fn zl_get_runtime_info(out_info: *ZlRuntimeInfo) callconv(.c) ZlResult {
    const info = zig_api.debugRuntime();
    out_info.* = .{
        .worker_count = @intCast(info.worker_count),
        .shard_count = @intCast(info.shard_count),
        .active_conns = @intCast(info.conn_count),
        .active_listeners = @intCast(info.listener_count),
    };
    return .SUCCESS;
}

// 获取连接的 TCP 状态
pub export fn zl_get_tcp_state(conn: u64) callconv(.c) c_int {
    switch (zig_api.classifyHandle(conn)) {
        .active_app, .legacy_app, .stale_opaque => return -1,
        else => {},
    }
    const rt = zig_api.runtimeHandle();
    const shard = rt.shardForConn(conn) orelse return -1;
    const raw = conn & ((1 << 48) - 1);
    const local_conn = if (raw == 0) raw else raw - 1;
    const internal_conn = shard.sessionTable().getConn(local_conn) orelse return -1;

    if (shard.protocolEngine()) |eng| {
        if (internal_conn.zlink_conn) |h| {
            // 这里调用我们刚刚在 zlink 中增加的 getTcpState 接口
            const state = eng.getTcpState(h) catch return -1;
            return @intCast(@intFromEnum(state));
        }
    }
    return -1;
}

// 分配零拷贝缓冲区（固定大小 2048 字节）
pub export fn zl_buf_alloc(size: usize) callconv(.c) ?[*]u8 {
    _ = size;
    const rt = zig_api.runtimeHandle();
    const engine = rt.primaryShard().protocolEngine() orelse return null;
    const pkt = engine.getPool().allocFast(2048) catch return null; // 简单实现，固定大小
    return pkt.buf_addr;
}

/// 释放零拷贝缓冲区
pub export fn zl_buf_free(ptr: [*]u8) callconv(.c) void {
    const rt = zig_api.runtimeHandle();
    for (rt.shards) |*shard| {
        const engine = shard.protocolEngine() orelse continue;
        if (engine.getPool().freeDataPtr(ptr)) return;
    }
}

// ============================================================================
// TDD 验证：ZlResult 已是 zabi.Error 的别名（P1: 镜像已消除）
//
// 历史：ZlResult 是 zabi.Error 的镜像但**值不同**（BAD_FD=-5 vs -2 等），
// 形成 C ABI 内部漂移。P1 任务"消灭 Error 镜像类型"已将 ZlResult 改为
// zabi.Error 的类型别名，所有值与 v1 ABI 完全一致。
// ============================================================================

test "c_api: ZlResult 是 zabi.Error 的别名（P1 验证）" {
    // 类型层面：ZlResult = zabi.Error
    try testing.expectEqual(zabi.Error, ZlResult);
    // 值层面：所有 v1 错误码必须一致
    try testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), @intFromEnum(ZlResult.SUCCESS));
    try testing.expectEqual(@intFromEnum(zabi.Error.WOULD_BLOCK), @intFromEnum(ZlResult.WOULD_BLOCK));
    try testing.expectEqual(@intFromEnum(zabi.Error.BAD_FD), @intFromEnum(ZlResult.BAD_FD));
    try testing.expectEqual(@intFromEnum(zabi.Error.NO_MEMORY), @intFromEnum(ZlResult.NO_MEMORY));
    try testing.expectEqual(@intFromEnum(zabi.Error.INVALID), @intFromEnum(ZlResult.INVALID));
    try testing.expectEqual(@intFromEnum(zabi.Error.NOT_SUPPORTED), @intFromEnum(ZlResult.NOT_SUPPORTED));
    try testing.expectEqual(@intFromEnum(zabi.Error.BACKEND_UNAVAILABLE), @intFromEnum(ZlResult.BACKEND_UNAVAILABLE));
    try testing.expectEqual(@intFromEnum(zabi.Error.UNKNOWN), @intFromEnum(ZlResult.UNKNOWN));
}

test "c_api: fromZigError 命中已知错误映射到 v1 ABI 错误码" {
    try testing.expectEqual(zabi.Error.WOULD_BLOCK, fromZigError(error.WouldBlock));
    try testing.expectEqual(zabi.Error.BAD_FD, fromZigError(error.BadFd));
    try testing.expectEqual(zabi.Error.NO_MEMORY, fromZigError(error.OutOfMemory));
    try testing.expectEqual(zabi.Error.INVALID, fromZigError(error.InvalidArgument));
    try testing.expectEqual(zabi.Error.NOT_SUPPORTED, fromZigError(error.NotSupported));
    try testing.expectEqual(zabi.Error.BACKEND_UNAVAILABLE, fromZigError(error.BackendUnavailable));
    try testing.expectEqual(zabi.Error.CONN_RESET, fromZigError(error.ConnectionResetByPeer));
    // 未知错误 → UNKNOWN（兜底）
    try testing.expectEqual(zabi.Error.UNKNOWN, fromZigError(error.Unexpected));
}
