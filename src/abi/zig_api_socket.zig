//! zig_api_socket.zig — zlstack ABI socket 句柄/类型层（zig_api_socket）
//
//! 2026-09-09: 从 zig_api.zig 拆出的 socket 句柄编码/解码纯函数
//! 与 socket ABI 共享类型（SendRequest/ZcBuffer）。全部无内部状态依赖，
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。
const std = @import("std");
const zabi = @import("zlstack_abi");

pub const ConnHandle = u64;
pub const ListenerHandle = u64;
pub const UdpHandle = u64;

/// 将 shard 索引和内部 ID 编码为全局监听器句柄
pub fn encodeListenerHandle(shard_idx: u16, id: u64) u64 {
    return zabi.Handle.encode(.listener, id, shard_idx);
}

/// 将 shard 索引和内部 ID 编码为全局连接句柄
pub fn encodeConnHandle(shard_idx: u16, id: u64) u64 {
    return zabi.Handle.encode(.conn, id, shard_idx);
}

/// 判断句柄是否为监听器类型
pub fn isListenerHandle(handle: u64) bool {
    return zabi.Handle.decodeType(handle) == .listener;
}

/// 从句柄中解码出 shard 索引
pub fn decodeShard(handle: u64) u16 {
    return zabi.Handle.decodeShard(handle);
}

/// 从句柄中解码出内部索引
pub fn decodeIndex(handle: u64) u64 {
    return zabi.Handle.decodeLocalId(handle);
}

/// 根据句柄获取对应的 shard，无效句柄返回 null
pub fn getShard(rt: *@import("../runtime/core/init.zig").StackRuntime, handle: u64) ?*@import("../runtime/worker/worker.zig").AppRuntimeWorker {
    if (handle == 0) return null;
    const shard_idx = decodeShard(handle);
    if (shard_idx >= rt.shards.len) return null;
    return &rt.shards[shard_idx];
}

/// 批量发送请求单元
pub const SendRequest = struct {
    conn_id: ConnHandle,
    buf: []const u8,
};

/// 零拷贝接收缓冲区，包含数据指针和释放句柄
pub const ZcBuffer = struct {
    data: []const u8,
    handle: *anyopaque,
};

test "zig_api_socket: socket handle encode/decode round-trips" {
    const h = encodeListenerHandle(7, 42);
    try std.testing.expect(isListenerHandle(h));
    try std.testing.expectEqual(@as(u16, 7), decodeShard(h));
    try std.testing.expectEqual(@as(u64, 42), decodeIndex(h));
    const c = encodeConnHandle(3, 99);
    try std.testing.expect(!isListenerHandle(c));
    try std.testing.expectEqual(@as(u16, 3), decodeShard(c));
    try std.testing.expectEqual(@as(u64, 99), decodeIndex(c));
}
