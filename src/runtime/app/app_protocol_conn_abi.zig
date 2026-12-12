//! App 协议连接 ABI：recv/zero-copy、完成事件、close/abort。
//!
//! 从 app_protocol_runtime.zig 拆出（ABI 分组）。以 `anytype` 接收运行时。

const std = @import("std");
const zlink = @import("zlink");
const app_handle = @import("app_handle.zig");
const app_protocol_io = @import("app_protocol_io.zig");
const completion = @import("../../core/completion.zig");
const connKey = @import("app_protocol_types.zig").connKey;

pub fn recv(self: anytype, handle: u64, out: []u8) !usize {
    return self.recvCopy(handle, out);
}

pub fn recvZc(self: anytype, handle: u64) !struct { data: []const u8, handle: *anyopaque } {
    const packet = try self.recvPacket(handle);
    self.validatePacketData(packet) catch |err| {
        releasePacket(self, packet);
        return err;
    };
    return .{ .data = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len], .handle = packet };
}

pub fn releasePacket(self: anytype, packet: *zlink.buffer.PacketBuf) void {
    self.lockProtocol();
    defer self.unlockProtocol();
    if (self.context.protocolEngine()) |engine| engine.releaseRxPacket(packet);
}

pub fn pollCompletion(self: anytype) ?completion.Completion {
    const local = self.context.sessions.popCompletion() orelse return null;
    if (local.typ == .connected and local.listener_id != null) {
        return .{
            .typ = .accept_ready,
            .worker = @intCast(self.app.slot),
            .listener_id = if (local.listener_id) |id| self.opaqueObject(.listener, id) catch return null else null,
        };
    }
    return .{
        .typ = local.typ,
        .worker = @intCast(self.app.slot),
        .conn_id = if (local.conn_id) |id| self.opaqueObject(.conn, id) catch return null else null,
        .listener_id = if (local.listener_id) |id| self.opaqueObject(.listener, id) catch return null else null,
    };
}

pub fn close(self: anytype, handle: u64) !void {
    self.lockProtocol();
    defer self.unlockProtocol();
    return closeLocked(self, handle);
}

pub fn closeLocked(self: anytype, handle: u64) !void {
    return app_protocol_io.closeLocked(self, handle);
}

pub fn abort(self: anytype, handle: u64) !void {
    self.lockProtocol();
    defer self.unlockProtocol();
    return abortLocked(self, handle);
}

pub fn abortLocked(self: anytype, handle: u64) !void {
    const binding = app_handle.global().resolve(handle) orelse return error.BadFd;
    if (!binding.runtime.same(self.app)) return error.BadFd;
    switch (binding.object_type) {
        .listener => return closeLocked(self, handle),
        .conn => {
            const conn = self.context.sessions.getConn(binding.local_id) orelse return error.BadFd;
            if (conn.zlink_conn) |zconn| {
                if (self.context.protocolEngine()) |engine| {
                    engine.abort(zconn) catch {
                        engine.purgeConn(zconn);
                    };
                }
                _ = self.deferred_events.remove(connKey(zconn));
            }
            if (conn.physical_protocol_registration) {
                conn.physical_protocol_registration = false;
            }
            conn.noteTerminal(.reset);
            conn.markClosed();
            self.context.sessions.pushStale(@intCast(binding.local_id));
        },
    }
}
