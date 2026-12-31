//! UDS 连接交接：fd 所有权在 worker 之间的转移。
const std = @import("std");
const zabi = @import("zlstack_abi");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const app_registry = @import("app_registry.zig");
const io = @import("io.zig");
const Handle = zabi.Handle;
const util = @import("util.zig");
const swallowed = @import("../../common/swallowed.zig");

pub fn handleHandoffTakeover(worker_id: u16, fd: i32, req: zabi.ipc.HandoffTakeoverReq) !void {
    var resp = zabi.ipc.HandoffTakeoverResp{
        .status = @intFromEnum(zabi.Error.SUCCESS),
        .active_conn_count = 0,
    };

    const new_app_opt = state.findAppByFdOnWorker(worker_id, fd);
    if (new_app_opt) |new_app| {
        app_registry.registry.global_apps_lock.lock();
        const old_app_opt = util.findAppByPidLocked(req.old_pid);
        if (old_app_opt) |old_app| {
            // 迁移存量连接
            old_app.conns_lock.lock();
            new_app.conns_lock.lock();
            for (old_app.conns.items) |conn_id| {
                const shard = Handle.decodeShard(conn_id);
                const local_id = Handle.decodeLocalId(conn_id);
                if (shard < state.MAX_SHARDS and local_id < state.MAX_CONNS_PER_SHARD) {
                    conn_state.tables.conn_apps_locks[shard].lock();
                    conn_state.tables.conn_apps[shard][local_id] = new_app;
                    conn_state.tables.conn_apps_locks[shard].unlock();
                }
                new_app.conns.append(std.heap.c_allocator, conn_id) catch {
                    swallowed.note(.ipc_best_effort);
                };
            }
            resp.active_conn_count = @intCast(old_app.conns.items.len);
            new_app.conns_lock.unlock();
            old_app.conns_lock.unlock();

            // 迁移端口监听路由
            old_app.listener_mutex.lock();
            new_app.listener_mutex.lock();
            var it = old_app.listeners.iterator();
            while (it.next()) |entry| {
                const listener_id = entry.key_ptr.*;
                app_registry.registry.global_listeners.put(listener_id, new_app) catch {
                    swallowed.note(.ipc_best_effort);
                };
                new_app.listeners.put(listener_id, entry.value_ptr.*) catch {
                    swallowed.note(.ipc_best_effort);
                };
            }
            new_app.listener_mutex.unlock();
            old_app.listener_mutex.unlock();

            std.log.info("IPC handoff_takeover SUCCESS: port={} old_pid={} new_pid={} migrated_conns={}", .{
                req.port, req.old_pid, req.new_pid, resp.active_conn_count,
            });
        } else {
            resp.status = @intFromEnum(zabi.Error.INVALID);
        }
        app_registry.registry.global_apps_lock.unlock();
    } else {
        resp.status = @intFromEnum(zabi.Error.INVALID);
    }

    try io.writeIpcResponseToAppOrFd(new_app_opt, fd, .handoff_takeover, @ptrCast(&resp), @sizeOf(zabi.ipc.HandoffTakeoverResp));
}
