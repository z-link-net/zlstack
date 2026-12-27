//! App 协议发送 ABI：TCP/QUIC send、UDP sendTo 与批量发送。
//!
//! 从 app_protocol_runtime.zig 拆出（ABI 分组）。以 `anytype` 接收运行时，
//! 锁与连接解码仍由调用方类型提供。

const std = @import("std");
const app_protocol_io = @import("app_protocol_io.zig");
const SendToBatchItem = @import("app_protocol_types.zig").SendToBatchItem;

pub fn send(self: anytype, handle: u64, data: []const u8) !usize {
    self.lockProtocol();
    defer self.unlockProtocol();
    return self.sendLocked(handle, data);
}

pub fn sendLocked(self: anytype, handle: u64, data: []const u8) !usize {
    const conn_id = self.decodeConn(handle) catch |err| {
        std.log.err("AppProtocolRuntime.send decodeConn failed handle=0x{x} err={any}", .{ handle, err });
        return error.BadFd;
    };
    return sendResolvedLocked(self, conn_id, data) catch |err| {
        if (err == error.BadFd) std.log.err("AppProtocolRuntime.send resolved send failed conn_id={}", .{conn_id});
        return err;
    };
}

/// 已有 local_id 的发送入口：shard-direct 消费端已做一次 decode，
/// 避免同一条热路径重复 seqlock 解析与 session 查找。
pub fn sendResolvedLocked(self: anytype, conn_id: u64, data: []const u8) !usize {
    const session = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
    const zconn = session.zlink_conn orelse return error.BadFd;
    const engine = self.context.protocolEngine() orelse return error.NotSupported;
    const n = try engine.send(zconn, data);
    try self.context.sessions.noteSend(conn_id, n);
    return n;
}

pub fn sendTo(self: anytype, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8) !usize {
    self.lockProtocol();
    defer self.unlockProtocol();
    return self.sendToLocked(handle_or_port, dst_ip, dst_port, data);
}

/// 批量 UDP sendTo：在一次协议锁获取下处理多次 UDP sendTo 调用。
/// 各项按切片顺序执行；瞬时背压（WouldBlock/NoMem）会停止该批次，
/// 以便 TX drain 重试未完成的尾部。
/// 若有任一项需要重试则返回 true。
pub fn sendToBatchLocked(self: anytype, items: []SendToBatchItem) bool {
    var retry_pending = false;
    for (items) |*item| {
        if (!item.result_done) {
            const result = self.sendToLockedWithIdentity(item.handle_or_port, item.dst_ip, item.dst_port, item.data, &item.arp_retry_handle);
            if (result) |bytes| {
                item.result_bytes = bytes;
                item.result_done = true;
                if (bytes < item.data.len) {
                    // 部分发送——重试剩余部分
                    retry_pending = true;
                    break;
                }
            } else |err| {
                if (err != error.ArpIncomplete and err != error.NoMem and err != error.WouldBlock and !(err == error.BadFd and item.handle_or_port >= 0xFFFF_0000_0000_0000)) std.log.err("[SENDTO_BATCH_ERR] handle_or_port={} dst_ip={x} dst_port={} err={any}", .{ item.handle_or_port, item.dst_ip, item.dst_port, err });
                item.result_error = err;
                item.result_done = true;
                if (err == error.WouldBlock or err == error.NoMem) {
                    retry_pending = true;
                    break;
                }
            }
        }
    }
    return retry_pending;
}

pub fn sendToLocked(self: anytype, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8) !usize {
    return self.sendToLockedWithIdentity(handle_or_port, dst_ip, dst_port, data, null);
}

pub fn sendToLockedWithIdentity(self: anytype, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8, retry_handle: ?*u64) !usize {
    return app_protocol_io.sendToLockedWithIdentity(self, handle_or_port, dst_ip, dst_port, data, retry_handle);
}
