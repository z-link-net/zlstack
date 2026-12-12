//! UDS 出站连接建立：connect 请求与连接状态安装。
const std = @import("std");
const zabi = @import("zlstack_abi");
const zig_api = @import("../../abi/zig_api.zig");
const session_mod = @import("../../core/session.zig");
const state = @import("state.zig");
const eventfd_pool = @import("eventfd_pool.zig");
const io = @import("io.zig");
const shm_forward = @import("shm_forward.zig");
const Handle = zabi.Handle;
const util = @import("util.zig");
const conn_install = @import("conn_install.zig");

pub fn handleConnect(worker_id: u16, fd: i32, req: zabi.ipc.ConnectReq) !void {
    var resp = zabi.ipc.ConnectResp{
        .status = @intFromEnum(zabi.Error.SUCCESS),
        .conn_id = Handle.INVALID,
    };

    if (zig_api.connect(req.remote_ip, req.remote_port)) |conn_id| {
        resp.conn_id = conn_id;

        // P2-OPT: 使用 fd→app 直接映射，无锁查找。
        const app_opt = state.findAppByFdOnWorker(worker_id, fd);
        const use_shared_efd = if (app_opt) |app| (app.rx_efd >= 0 and app.tx_efd >= 0) else false;

        if (use_shared_efd) {
            const rx_efd = app_opt.?.rx_efd;
            const tx_efd = app_opt.?.tx_efd;
            const pending_sessions = conn_install.installConnAppStateAndReplay(app_opt.?, conn_id, rx_efd, tx_efd);
            try io.writeIpcResponseToAppOrFd(app_opt, fd, .connect_req, @ptrCast(&resp), @sizeOf(zabi.ipc.ConnectResp));
            shm_forward.replayPendingForConn(pending_sessions, conn_id);
            return;
        }

        // P2-OPT: 从 eventfd 池取，避免 syscall。
        const pool_pair = if (worker_id < state.UDS_WORKER_COUNT)
            eventfd_pool.eventfd_pools[worker_id].acquire()
        else
            null;
        const rx_efd, const tx_efd = if (pool_pair) |pair| b: {
            break :b .{ pair[0], pair[1] };
        } else b: {
            const r = try util.createEventFd();
            errdefer _ = std.os.linux.close(r);
            const t = try util.createEventFd();
            break :b .{ r, t };
        };

        var pending_sessions: ?*session_mod.SessionTable = null;
        if (app_opt) |app| {
            pending_sessions = conn_install.installConnAppStateAndReplay(app, conn_id, rx_efd, tx_efd);
        }

        if (app_opt) |_| {
            const fds = [2]i32{ rx_efd, tx_efd };
            try io.writeIpcResponseToAppOrFdWithFds(app_opt, fd, .connect_req, @ptrCast(&resp), @sizeOf(zabi.ipc.ConnectResp), &fds);
            shm_forward.replayPendingForConn(pending_sessions, conn_id);
        } else {
            _ = std.os.linux.close(rx_efd);
            _ = std.os.linux.close(tx_efd);
        }
    } else |err| {
        resp.status = @intFromEnum(zabi.Error.fromZigError(err));

        const app_opt = state.findAppByFdOnWorker(worker_id, fd);
        try io.writeIpcResponseToAppOrFd(app_opt, fd, .connect_req, @ptrCast(&resp), @sizeOf(zabi.ipc.ConnectResp));
    }
}
