//! AppRuntime 的 accept / acceptBatch 路径。
//! 从 app_runtime.zig 拆分：listener accept 路径（单 shard + 多 shard round-robin）。
const std = @import("std");
const AppRuntime = @import("app_runtime.zig").AppRuntime;

pub fn accept(self: *AppRuntime, listener_handle: u64) !u64 {
    const manager = @import("app_context.zig").getAppStackManager();
    if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
        ctx.noteAcceptAttempt();
        ctx.releaseIngress();
    }
    const port = self.listenerPort(listener_handle) orelse return error.BadFd;
    // 单 shard：精确保留原有 accept 路径。
    if (self.app_shards.len <= 1) {
        const conn_handle = if (self.protocol_command_lane_enabled.load(.acquire))
            try self.protocol.submitAccept(listener_handle)
        else
            try self.protocol.accept(listener_handle);
        if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
            ctx.noteAcceptSuccess();
            ctx.releaseIngress();
        }
        return conn_handle;
    }
    // 多 shard：每个 shard 为该 port 持有一个 listener。使用 round-robin
    // 游标从各 shard 拉取，避免多 shard 饥饿。
    const per_shard = self.listener_shard_handles.get(port) orelse return error.BadFd;
    const n = per_shard.len;
    if (n == 0) return error.BadFd;
    var had_would_block = false;
    var last_err: ?anyerror = null;
    const cursor = self.accept_shard_cursor.fetchAdd(1, .monotonic);
    const mask = n - 1;
    const is_pow2 = (n & mask) == 0;
    const start = if (is_pow2) cursor & mask else cursor % n;
    for (0..n) |step| {
        const sum = start + step;
        const i = if (is_pow2) sum & mask else (if (sum < n) sum else sum - n);
        if (i >= self.app_shards.len) continue;
        const shard_handle = per_shard[i];
        // 快速预检：若该 shard 并无待接受连接，跳过昂贵的跨线程 Futex 往返
        if (!self.app_shards[i].protocol.listenerHasPendingAccept(shard_handle)) {
            had_would_block = true;
            continue;
        }
        var conn_handle: u64 = undefined;
        if (self.protocol_command_lane_enabled.load(.acquire)) {
            conn_handle = self.app_shards[i].protocol.submitAccept(shard_handle) catch |err| {
                if (err != error.WouldBlock) {
                    std.log.debug("[ACCEPT_SINGLE] shard={} submitAccept failed: {any}", .{ i, err });
                }
                if (err == error.WouldBlock) {
                    had_would_block = true;
                } else {
                    last_err = err;
                }
                continue;
            };
        } else {
            conn_handle = self.app_shards[i].protocol.accept(shard_handle) catch |err| {
                if (err != error.WouldBlock) {
                    std.log.debug("[ACCEPT_SINGLE] shard={} accept failed: {any}", .{ i, err });
                }
                if (err == error.WouldBlock) {
                    had_would_block = true;
                } else {
                    last_err = err;
                }
                continue;
            };
        }
        if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
            ctx.noteAcceptSuccess();
            ctx.releaseIngress();
        }
        return conn_handle;
    }
    if (had_would_block) return error.WouldBlock;
    return last_err orelse error.WouldBlock;
}

/// 批量并行接受就绪连接，消除单连接逐个 Futex 唤醒开销
pub fn acceptBatch(self: *AppRuntime, listener_handle: u64, out: []u64) usize {
    if (out.len == 0) return 0;
    const manager = @import("app_context.zig").getAppStackManager();
    if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
        ctx.noteAcceptAttempt();
        ctx.releaseIngress();
    }
    const port = self.listenerPort(listener_handle) orelse return 0;
    var total_accepted: usize = 0;

    if (self.app_shards.len <= 1) {
        while (total_accepted < out.len) {
            const conn = if (self.protocol_command_lane_enabled.load(.acquire))
                self.protocol.submitAccept(listener_handle) catch break
            else
                self.protocol.accept(listener_handle) catch break;
            out[total_accepted] = conn;
            total_accepted += 1;
        }
        if (total_accepted > 0) {
            if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
                ctx.noteAcceptSuccess();
                ctx.releaseIngress();
            }
        }
        return total_accepted;
    }

    const per_shard = self.listener_shard_handles.get(port) orelse return 0;
    const n = per_shard.len;
    if (n == 0) return 0;
    const cursor = self.accept_shard_cursor.fetchAdd(1, .monotonic);
    const mask = n - 1;
    const is_pow2 = (n & mask) == 0;
    const start = if (is_pow2) cursor & mask else cursor % n;
    for (0..n) |step| {
        if (total_accepted >= out.len) break;
        const sum = start + step;
        const i = if (is_pow2) sum & mask else (if (sum < n) sum else sum - n);
        if (i >= self.app_shards.len) continue;
        const shard_handle = per_shard[i];

        while (total_accepted < out.len) {
            const conn = if (self.protocol_command_lane_enabled.load(.acquire))
                self.app_shards[i].protocol.submitAccept(shard_handle) catch break
            else
                self.app_shards[i].protocol.accept(shard_handle) catch break;
            out[total_accepted] = conn;
            total_accepted += 1;
        }
    }

    if (total_accepted > 0) {
        if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
            ctx.noteAcceptSuccess();
            ctx.releaseIngress();
        }
    }
    return total_accepted;
}
