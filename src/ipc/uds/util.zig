//! UDS 公共工具：eventfd 创建、fd 归属判定与辅助函数。
const std = @import("std");
const os_paths = @import("../../common/os_paths.zig");
const zabi = @import("zlstack_abi");
const state = @import("state.zig");
const app_registry = @import("app_registry.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const ingress_router_mod = @import("../../runtime/datapath/ingress_router.zig");
const app_handle_mod = @import("../../runtime/app/app_handle.zig");
const App = @import("app.zig").App;

pub var g_efd_exhausted_count: std.atomic.Value(u64) = .init(0);

pub fn signalAppRuntimeWork(user_data: *anyopaque) void {
    const app: *App = @ptrCast(@alignCast(user_data));
    // delivery 与 retry 同属一个 UDS worker（注册时保证
    // uds_worker_id == client_worker_id）。retry 唤醒分支会同时执行
    // retryPendingAccepts + flushAppDeliveries，因此只需一次 eventfd
    // 写入即可覆盖两类工作，避免每次 completion 批量双写 eventfd。
    if (app.uds_worker_id == app.client_worker_id) {
        state.signalRetryWorkForApp(app);
        return;
    }
    state.signalDeliveryWorkForApp(app);
    state.signalRetryWorkForApp(app);
}

pub fn recordAcceptFailure(err: anyerror, listener_id: u64) void {
    pipeline.incCtrlAcceptFailed();
    if (err == error.WouldBlock) {
        pipeline.incCtrlAcceptWouldBlock();
    } else if (err == error.StaleGeneration) {
        pipeline.incCtrlAcceptStaleGeneration();
    } else if (err == error.BadFd) {
        // 仍可解析但其 session 已消失的 listener capability 属于
        // listener 查找失败，而非格式错误的 fd。这里有意
        // 只做纯值诊断；不保留 runtime 或 lane 指针。
        if (app_handle_mod.global().resolve(listener_id) != null) {
            pipeline.incCtrlAcceptListenerNotFound();
        } else {
            pipeline.incCtrlAcceptBadFd();
        }
    } else {
        pipeline.incCtrlAcceptOther();
    }
}

pub fn routerForApp(app: *App) ?*ingress_router_mod.IngressRouter {
    const context = app.app_context orelse return null;
    const handle = app.app_runtime_handle orelse return null;
    if (!context.stack_runtime.protocol.identity().same(handle)) return null;
    const stack = @import("../../runtime/core/init.zig").getOrNull() orelse return null;
    return stack.ingress_router;
}

pub fn findAppByPidLocked(pid: i32) ?*App {
    for (app_registry.registry.global_apps.items) |app| {
        if (app.pid == pid) return app;
    }
    return null;
}

pub fn findAppByFd(fd: i32) ?*App {
    for (app_registry.registry.global_apps.items) |app| {
        if (app.socket_fd == fd) return app;
    }
    return null;
}

const Ucred = extern struct {
    pid: i32,
    uid: u32,
    gid: u32,
};
const SO_PEERCRED: u32 = 17;

pub fn peerPid(fd: i32) ?i32 {
    if (fd < 0) return null;
    var cred: Ucred = undefined;
    var cred_len: std.os.linux.socklen_t = @sizeOf(Ucred);
    const rc = std.os.linux.syscall5(
        std.os.linux.SYS.getsockopt,
        @as(usize, @intCast(fd)),
        std.os.linux.SOL.SOCKET,
        SO_PEERCRED,
        @intFromPtr(&cred),
        @intFromPtr(&cred_len),
    );
    if (std.os.linux.errno(rc) != .SUCCESS or cred_len != @sizeOf(Ucred) or cred.pid <= 0) return null;
    return cred.pid;
}

pub fn processAlive(pid: i32) bool {
    // 无效或不可用的身份不是进程死亡的证据。
    if (pid <= 0) return true;
    const rc = std.os.linux.syscall2(
        std.os.linux.SYS.kill,
        @as(usize, @intCast(pid)),
        0,
    );
    return killResultMayBeAlive(std.os.linux.errno(rc));
}

fn killResultMayBeAlive(err: std.os.linux.E) bool {
    // EPERM 与瞬时失败无法证明进程已退出。
    return err != .SRCH;
}

test "uds util: only ESRCH proves a process absent" {
    try std.testing.expect(!killResultMayBeAlive(.SRCH));
    try std.testing.expect(killResultMayBeAlive(.SUCCESS));
    try std.testing.expect(killResultMayBeAlive(.PERM));
    try std.testing.expect(killResultMayBeAlive(.INTR));
    try std.testing.expect(processAlive(0));
    try std.testing.expect(processAlive(-1));
}

test "uds util: peer pid comes from kernel credentials" {
    var fds: [2]i32 = undefined;
    const rc = std.os.linux.socketpair(std.os.linux.AF.UNIX, std.os.linux.SOCK.SEQPACKET, 0, &fds);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(rc));
    defer _ = std.os.linux.close(fds[0]);
    defer _ = std.os.linux.close(fds[1]);
    const current_pid: i32 = @intCast(std.os.linux.syscall0(.getpid));
    try std.testing.expectEqual(@as(?i32, current_pid), peerPid(fds[0]));
    try std.testing.expectEqual(@as(?i32, null), peerPid(-1));
}

pub fn createEventFd() !i32 {
    const raw = std.os.linux.syscall2(std.os.linux.SYS.eventfd2, 0, std.os.linux.EFD.NONBLOCK);
    if (std.os.linux.errno(raw) != .SUCCESS) return error.EventFdCreateFailed;
    return @intCast(raw);
}

pub fn pidfdOpen(pid: i32) ?i32 {
    if (pid <= 0) return null;
    const rc = std.os.linux.syscall2(std.os.linux.SYS.pidfd_open, @as(usize, @intCast(pid)), 0);
    if (std.os.linux.errno(rc) != .SUCCESS) return null;
    return @intCast(rc);
}

pub fn pidfdExited(pidfd: i32) bool {
    if (pidfd < 0) return true;
    var pfd: std.os.linux.pollfd = .{
        .fd = pidfd,
        .events = std.os.linux.POLL.IN | std.os.linux.POLL.HUP,
        .revents = 0,
    };
    const rc = std.os.linux.poll(@ptrCast(&pfd), 1, 0);
    if (rc < 0) return false;
    return (pfd.revents & (std.os.linux.POLL.IN | std.os.linux.POLL.HUP | std.os.linux.POLL.ERR)) != 0;
}

pub fn getProcessStartTime(pid: i32) u64 {
    if (pid <= 0) return 0;
    var path_buf: [64:0]u8 = undefined;
    const path_z = std.fmt.bufPrintZ(&path_buf, os_paths.proc_pid_stat_fmt, .{pid}) catch return 0;
    const fd_raw = std.os.linux.open(path_z.ptr, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
    if (std.os.linux.errno(fd_raw) != .SUCCESS) return 0;
    const fd: i32 = @intCast(fd_raw);
    defer _ = std.os.linux.close(fd);
    var buf: [1024]u8 = undefined;
    const rc = std.os.linux.read(fd, &buf, buf.len);
    if (std.os.linux.errno(rc) != .SUCCESS) return 0;
    const n: usize = @intCast(rc);
    const text = buf[0..n];
    const last_paren = std.mem.lastIndexOfScalar(u8, text, ')') orelse return 0;
    if (last_paren + 2 >= text.len) return 0;
    var it = std.mem.tokenizeScalar(u8, text[last_paren + 2 ..], ' ');
    var idx: usize = 0;
    while (it.next()) |token| : (idx += 1) {
        if (idx == 19) {
            return std.fmt.parseInt(u64, token, 10) catch 0;
        }
    }
    return 0;
}

test "uds util: pidfd and starttime lifecycle checks" {
    const current_pid: i32 = @intCast(std.os.linux.syscall0(.getpid));
    try std.testing.expectEqual(@as(?i32, null), pidfdOpen(-1));
    try std.testing.expect(pidfdExited(-1));
    const maybe_pidfd = pidfdOpen(current_pid);
    if (maybe_pidfd) |pfd| {
        defer _ = std.os.linux.close(pfd);
        try std.testing.expect(!pidfdExited(pfd));
    }
    const starttime = getProcessStartTime(current_pid);
    try std.testing.expect(starttime > 0);
    try std.testing.expectEqual(@as(u64, 0), getProcessStartTime(-1));
}
