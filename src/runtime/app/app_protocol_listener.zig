//! Listener ABI：创建/关闭/端口查询与待接入探测。
//!
//! 从 app_protocol_runtime.zig 拆出（ABI 分组）。以 `anytype` 接收运行时，
//! 锁与对象解码仍由调用方类型提供。

const std = @import("std");
const app_handle = @import("app_handle.zig");
const swallowed = @import("../../common/swallowed.zig");

pub fn listen(self: anytype, port: u16) !u64 {
    self.lockProtocol();
    defer self.unlockProtocol();
    if (!self.isActive()) return error.RuntimeNotReady;
    if (self.context.sessions.findListenerByPort(port)) |listener_id|
        return try self.opaqueObject(.listener, listener_id);

    const listener_id = try self.context.sessions.createListener(port, @intCast(self.app.slot));
    errdefer self.context.sessions.destroyListener(listener_id);
    _ = self.context.sessions.activateListener(listener_id);
    const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
    const zlistener = try engine.listen(port);
    try self.context.sessions.bindZlinkListener(listener_id, zlistener);
    try self.context.sessions.markListenerIngressReady(listener_id);
    // IPv6 双栈：若引擎配置了本地 IPv6 地址，
    // 同时在同一端口注册一个 IPv6 listener。
    if (engine.hasIpv6()) {
        if (engine.listen6(port)) |zlistener6| {
            self.context.sessions.bindZlinkListener6(listener_id, zlistener6) catch |err| {
                std.log.warn("bindZlinkListener6({}) failed (non-fatal): {any}", .{ port, err });
            };
        } else |err| {
            std.log.warn("listen6({}) failed (non-fatal): {any}", .{ port, err });
        }
    }
    try self.listeners.put(port, listener_id);
    return try self.opaqueObject(.listener, listener_id);
}

pub fn closeListener(self: anytype, handle: u64) void {
    self.closeListenerChecked(handle) catch {
        swallowed.note(.runtime_best_effort);
    };
}

pub fn closeListenerChecked(self: anytype, handle: u64) !void {
    self.lockProtocol();
    defer self.unlockProtocol();
    const listener_id = try self.decodeObject(handle, .listener);
    const listener = self.context.sessions.getListener(listener_id) orelse return error.BadFd;
    _ = self.listeners.remove(listener.port);
    self.context.sessions.destroyListener(listener_id);
    app_handle.global().unbindObject(self.app, .listener, self.shard_index, listener_id);
}

pub fn listenerPort(self: anytype, handle: u64) ?u16 {
    const listener_id = self.decodeObject(handle, .listener) catch return null;
    return if (self.context.sessions.getListener(listener_id)) |listener| listener.port else null;
}

pub fn listenerHasPendingAccept(self: anytype, handle: u64) bool {
    const listener_id = self.decodeObject(handle, .listener) catch return false;
    const listener = self.context.sessions.getListener(listener_id) orelse return false;
    if (listener.peekAccept() != null) return true;
    if (self.context.protocolEngine()) |engine| {
        if (listener.zlink_listener) |zlistener| {
            if (engine.hasPendingAccept(zlistener)) return true;
        }
        if (listener.zlink_listener6) |zlistener6| {
            if (engine.hasPendingAccept(zlistener6)) return true;
        }
    }
    return false;
}
