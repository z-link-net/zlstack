//! UDS 服务循环：epoll 事件处理、交付冲刷与 worker 启停。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const eventfd_pool = @import("eventfd_pool.zig");
const worker_tables = @import("worker_tables.zig");
const app_registry = @import("app_registry.zig");
const txd = @import("tx_dispatch.zig");
const retry_wake = @import("retry_wake.zig");
const handler = @import("handler.zig");
const io = @import("io.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const route_mod = @import("delivery_route.zig");
const completion = @import("../../core/completion.zig");
const epoll_register_mod = @import("epoll_register.zig");
const completion_scan_mod = @import("completion_scan.zig");
const delivery_flush_mod = @import("delivery_flush.zig");
const PacketBuf = @import("../../adapter/zlink_types.zig").PacketBuf;

var server_path: [256]u8 = undefined;
var server_path_len: usize = 0;

/// 在 AppRuntime 发布期间保持全局 IO plane 存活。短暂的
/// app 断连/重连窗口可能在空闲清理期间停止该 plane；如果
/// 替换 app 在惰性启动路径运行前已可见，
/// daemon 否则仍可连通但静默地不处理任何流量。
fn ensureIoPlaneForActiveApps() void {
    const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    if (manager.active_apps_count.load(.acquire) == 0) return;
    const io_manager = @import("../../runtime/core/init.zig").io_manager.getIoManager();
    if (io_manager.isRunning()) return;
    io_manager.startIfNeeded() catch |err| {
        std.log.warn("UDS IO plane restart failed while app is active: {any}", .{err});
    };
}

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
pub const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

pub const addEpollFd = epoll_register_mod.addEpollFd;

pub const setClientInterest = epoll_register_mod.setClientInterest;

pub const drainEventFd = epoll_register_mod.drainEventFd;

/// 在 daemon 侧 App-session 清扫销毁 conn 槽后，
/// 释放每 App 运行时 conn 状态（eventfd、conn 注册）。运行在 App
/// worker 线程；只触碰 App 拥有的映射和 fd。
pub fn reclaimAppRuntimeConn(user_data: ?*anyopaque, opaque_conn: u64) void {
    const app = @as(*@import("app.zig").App, @ptrCast(@alignCast(user_data orelse return)));
    if (app.stopping.load(.acquire)) return;
    const fds = app.removeRuntimeConn(opaque_conn);
    const worker_id = app.client_worker_id;

    if (fds.tx != -1 and fds.tx != app.tx_efd) {
        conn_state.tables.app_tx_epoll_mutex.lock();
        if (conn_state.tables.app_tx_epoll_source_slots.fetchRemove(fds.tx)) |entry| {
            const epoll_tx_fd = entry.value;
            _ = conn_state.tables.app_tx_epoll_fd_slots.remove(epoll_tx_fd);
            conn_state.tables.app_tx_epoll_mutex.unlock();
            const w0_epoll = worker_tables.tables.worker_epoll_fds[0];
            if (w0_epoll != -1) {
                _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(w0_epoll), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
            }
            _ = std.os.linux.close(epoll_tx_fd);
        } else {
            conn_state.tables.app_tx_epoll_mutex.unlock();
        }
    }

    if (fds.rx != -1 and fds.rx != app.rx_efd) {
        if (fds.tx != -1 and fds.tx != app.tx_efd) {
            if (worker_id < state.UDS_WORKER_COUNT) {
                eventfd_pool.eventfd_pools[worker_id].release(fds.rx, fds.tx);
            } else {
                _ = std.os.linux.close(fds.rx);
                _ = std.os.linux.close(fds.tx);
            }
        } else {
            _ = std.os.linux.close(fds.rx);
        }
    } else if (fds.tx != -1 and fds.tx != app.tx_efd) {
        _ = std.os.linux.close(fds.tx);
    }
    _ = app.removeConn(opaque_conn);
}

pub const registerTxEventFds = epoll_register_mod.registerTxEventFds;

pub const unregisterMissingTxEventFds = epoll_register_mod.unregisterMissingTxEventFds;

pub const noteTxFdReady = epoll_register_mod.noteTxFdReady;

pub const setClientInterestForApp = epoll_register_mod.setClientInterestForApp;

pub const armListenerRetryTimer = epoll_register_mod.armListenerRetryTimer;

pub const retryPendingAccepts = epoll_register_mod.retryPendingAccepts;

// 交付工作一次由一个 UDS worker 执行。保持每 worker
// 持久的游标，使繁忙的 App 不会在唤醒后总是被优先服务。
// 这只是调度游标；不携带 App 指针。
var delivery_round_cursor: [128]usize = [_]usize{0} ** 128;

pub const runtimePacketPayload = completion_scan_mod.runtimePacketPayload;

const CompletionProcessResult = enum { consumed, blocked };

pub const drainAppRuntimeCompletions = completion_scan_mod.drainAppRuntimeCompletions;

pub const pushRetry = delivery_flush_mod.pushRetry;

/// 有界的开放寻址集合，记录当前交付批次中已通知的 rx_efd 值。
/// 表满时退化为额外的（幂等）
/// eventfd 写入，绝不会漏掉唤醒。0 是空哨兵（真实
/// eventfd 值 >= 3）。
const NOTIFIED_EFD_SLOTS: usize = 1024;

pub const flushAppDeliveries = delivery_flush_mod.flushAppDeliveries;

const zabi = @import("zlstack_abi");
const app_mod = @import("app.zig");
const App = app_mod.App;

/// UDS peer credential 认证
/// 通过 SO_PEERCRED 获取连接方的 uid/pid，拒绝非授权进程
/// 安全策略：仅允许同 UID 进程连接（root 可连任意）
const Ucred = extern struct {
    pid: i32,
    uid: u32,
    gid: u32,
};

const SO_PEERCRED: u32 = 17; // Linux SO_PEERCRED 常量

fn authenticatePeer(fd: i32) bool {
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
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.warn("IPC auth: SO_PEERCRED failed on fd={}, rejecting", .{fd});
        return false;
    }
    const my_uid = std.os.linux.getuid();
    // 仅允许同 UID 进程连接（包括 root 运行下的 root app，非 root 互不相通，防跨租户越权 Z-11）
    if (cred.uid != my_uid) {
        std.log.warn("IPC auth: rejected fd={} pid={} uid={} (my uid={})", .{ fd, cred.pid, cred.uid, my_uid });
        return false;
    }
    return true;
}

fn udsServerLoop(worker_id: u16) void {
    const epoll_fd = @as(i32, @intCast(std.os.linux.syscall1(std.os.linux.SYS.epoll_create1, 0)));
    if (epoll_fd < 0) {
        std.log.err("udsServerLoop: epoll_create1 failed", .{});
        return;
    }
    defer _ = std.os.linux.close(epoll_fd);

    // P1-OPT: 存储 epoll_fd 到全局数组，允许跨 worker 的 setClientInterest。
    worker_tables.tables.worker_epoll_fds[worker_id] = epoll_fd;

    if (worker_id == 0) {
        addEpollFd(epoll_fd, state.shared.server_fd, std.os.linux.EPOLL.IN);
        if (retry_wake.shared.retry_wake_fd != -1) addEpollFd(epoll_fd, retry_wake.shared.retry_wake_fd, std.os.linux.EPOLL.IN);
        if (retry_wake.shared.listener_retry_timer_fd != -1) addEpollFd(epoll_fd, retry_wake.shared.listener_retry_timer_fd, std.os.linux.EPOLL.IN);
        for (&txd.tables.tx_dispatches) |*dispatch| {
            if (dispatch.space_efd != -1) addEpollFd(epoll_fd, dispatch.space_efd, std.os.linux.EPOLL.IN);
        }
    }
    if (worker_tables.tables.accept_wake_fds[worker_id] != -1) addEpollFd(epoll_fd, worker_tables.tables.accept_wake_fds[worker_id], std.os.linux.EPOLL.IN);
    if (retry_wake.shared.per_worker_retry_wake_fds[worker_id] != -1) addEpollFd(epoll_fd, retry_wake.shared.per_worker_retry_wake_fds[worker_id], std.os.linux.EPOLL.IN);
    if (retry_wake.shared.per_worker_retry_timer_fds[worker_id] != -1) addEpollFd(epoll_fd, retry_wake.shared.per_worker_retry_timer_fds[worker_id], std.os.linux.EPOLL.IN);
    if (retry_wake.shared.delivery_wake_fds[worker_id] != -1) addEpollFd(epoll_fd, retry_wake.shared.delivery_wake_fds[worker_id], std.os.linux.EPOLL.IN);
    // 每 shard 重试定时器不在此注册 —— shard worker 在每次
    // forwardShmTraffic 调用中内联处理重试。在此注册会产生
    // 数据竞争（UDS 线程与 shard worker 同时修改 conn 状态）。

    // 命令批缓冲按 worker 进程内仅分配一次，避免大对象落在线程栈上。
    const command_batch = std.heap.c_allocator.alloc(io.IpcRecord, handler.COMMAND_BATCH_CAPACITY) catch |err| {
        std.log.err("udsServerLoop: failed to allocate IPC command batch: {any}", .{err});
        return;
    };
    defer std.heap.c_allocator.free(command_batch);

    var events: [state.MAX_EPOLL_EVENTS]std.os.linux.epoll_event = undefined;
    var last_control_scan_ns: u64 = 0;
    while (state.shared.uds_running.load(.acquire)) {
        ensureIoPlaneForActiveApps();
        if (worker_id == 0) {
            if (state.takeTxEpollRegistryDirty()) {
                registerTxEventFds(epoll_fd);
                unregisterMissingTxEventFds(epoll_fd);
            }
            // P0-优化: 仅在存在停止的 app 时才执行 prune——稳态下无 app 停止时跳过
            if (txd.tables.tx_schedule_dirty) {
                state.pruneStoppedTxSchedules();
                txd.tables.tx_schedule_dirty = false;
            }
        }

        // 保持有界控制面 tick，使在该 worker 进入 epoll_wait 后
        // 停止的 IO plane 在 AppRuntime 仍活跃时被观察并重启。
        // 这在数据包/数据热路径之外；
        // eventfd 活动仍会立即唤醒循环。
        const timeout: i32 = @intCast(cfg_injection.get().uds_control_poll_timeout_ms);
        const nfds = std.os.linux.syscall4(
            std.os.linux.SYS.epoll_wait,
            @intCast(epoll_fd),
            @intFromPtr(&events),
            @intCast(state.MAX_EPOLL_EVENTS),
            @intCast(timeout),
        );
        const signed_nfds = @as(isize, @bitCast(nfds));
        if (signed_nfds < 0) continue;
        const now_ns = monotonicNowNs();
        if (signed_nfds == 0 or last_control_scan_ns == 0 or now_ns == 0 or
            now_ns < last_control_scan_ns or now_ns - last_control_scan_ns >= std.time.ns_per_s)
        {
            // SHM close 条目没有客户端到 UDS 的唤醒 fd。即使无关事件
            // 让 epoll 繁忙，也按周期 tick 排空它们。
            flushAppDeliveries(worker_id);
            last_control_scan_ns = now_ns;
        }
        if (signed_nfds == 0) continue;

        for (events[0..@intCast(signed_nfds)]) |curr_ev| {
            const fd = curr_ev.data.fd;
            // EPOLLHUP/RDHUP 独立于订阅的 EPOLL.IN 掩码报告。
            // 在 TX/eventfd 分类之前处理它，使
            // 死掉的 App 在对端进程退出后不能让其规范注册和路由
            // 继续发布。
            const client_hup = (curr_ev.events & (std.os.linux.EPOLL.HUP | std.os.linux.EPOLL.RDHUP | std.os.linux.EPOLL.ERR)) != 0 and
                state.findAppByFdOnWorker(worker_id, fd) != null;
            if (client_hup) {
                _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(fd), 0);
                _ = std.os.linux.close(fd);
                handler.cleanupAppByFdAsync(worker_id, fd);
                continue;
            }
            if (worker_id == 0 and fd == state.shared.server_fd) {
                while (true) {
                    var client_addr: std.os.linux.sockaddr = undefined;
                    var client_addr_len: std.os.linux.socklen_t = @sizeOf(std.os.linux.sockaddr);
                    const client_fd_raw = std.os.linux.accept4(state.shared.server_fd, &client_addr, &client_addr_len, std.os.linux.SOCK.NONBLOCK);
                    const accept_err = std.os.linux.errno(client_fd_raw);
                    if (accept_err == .AGAIN) break;
                    if (accept_err != .SUCCESS) {
                        std.log.err("udsServerLoop: accept failed errno={any}", .{accept_err});
                        break;
                    }
                    const client_fd: i32 = @intCast(client_fd_raw);
                    // IPC 认证：检查连接方凭证，拒绝非授权进程
                    if (!authenticatePeer(client_fd)) {
                        std.log.warn("IPC auth: rejecting unauthorized connection fd={}", .{client_fd});
                        _ = std.os.linux.close(client_fd);
                        continue;
                    }
                    // P1-OPT: 使用共享的 client-fd 投影，使
                    // epoll 拥有者与 worker_apps 查找不会分歧。
                    const target_worker = state.workerForClientFd(client_fd);
                    worker_tables.tables.pending_client_locks[target_worker].lock();
                    worker_tables.tables.pending_client_fds[target_worker].append(std.heap.c_allocator, client_fd) catch {
                        worker_tables.tables.pending_client_locks[target_worker].unlock();
                        _ = std.os.linux.close(client_fd);
                        continue;
                    };
                    worker_tables.tables.pending_client_locks[target_worker].unlock();
                    const one: u64 = 1;
                    _ = std.os.linux.write(worker_tables.tables.accept_wake_fds[target_worker], @ptrCast(&one), @sizeOf(u64));
                }
            } else if (worker_id == 0 and fd == retry_wake.shared.retry_wake_fd) {
                state.clearGlobalRetryWakePending();
                drainEventFd(fd);
                retryPendingAccepts(worker_id);
                flushAppDeliveries(worker_id);
            } else if (worker_id == 0 and fd == retry_wake.shared.listener_retry_timer_fd) {
                drainEventFd(fd);
                retryPendingAccepts(worker_id);
            } else if (fd == retry_wake.shared.per_worker_retry_wake_fds[worker_id]) {
                state.clearRetryWakePending(worker_id);
                drainEventFd(fd);
                retryPendingAccepts(worker_id);
                flushAppDeliveries(worker_id);
            } else if (fd == retry_wake.shared.per_worker_retry_timer_fds[worker_id]) {
                drainEventFd(fd);
                retryPendingAccepts(worker_id);
            } else if (fd == worker_tables.tables.accept_wake_fds[worker_id]) {
                drainEventFd(fd);
                worker_tables.tables.pending_client_locks[worker_id].lock();
                const fds = worker_tables.tables.pending_client_fds[worker_id].items;
                worker_tables.tables.pending_client_fds[worker_id].items.len = 0;
                worker_tables.tables.pending_client_locks[worker_id].unlock();
                for (fds) |client_fd| {
                    var client_ev = std.os.linux.epoll_event{
                        .events = std.os.linux.EPOLL.IN | std.os.linux.EPOLL.RDHUP,
                        .data = .{ .fd = client_fd },
                    };
                    const ctl_rc = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_ADD, @intCast(client_fd), @intFromPtr(&client_ev));
                    if (std.os.linux.errno(ctl_rc) != .SUCCESS) _ = std.os.linux.close(client_fd);
                }
            } else if (fd == retry_wake.shared.delivery_wake_fds[worker_id]) {
                drainEventFd(fd);
                // P0-FIX 2026-08-02: 先处理再清标志——原顺序（先清除再处理）导致
                // flushAppDeliveries 期间新入队的 item 立即触发 eventfd 重写，
                // worker 每轮只处理少量 item（avg_batch=9）就被新 eventfd 打断。
                // 先处理再清标志：处理期间保持 pending=true，新 item 不会触发 eventfd，
                // worker 一次性 drain 所有待处理 item（batch 可达上千）。
                // 在冲刷前清除。冲刷期间发布的生产者必须能够
                // 武装新的 eventfd 唤醒；之后清除会在生产者
                // 仍观察到旧合并标志时丢失该唤醒。
                // 旧合并标志仍被视为已设置状态。
                state.clearDeliveryWakePending(worker_id);
                flushAppDeliveries(worker_id);
            } else if (fd == retry_wake.shared.listener_retry_timer_fd) {
                drainEventFd(fd);
                retryPendingAccepts(worker_id);
            } else {
                var was_tx_space = false;
                for (&txd.tables.tx_dispatches) |*dispatch| {
                    if (fd != dispatch.space_efd) continue;
                    drainEventFd(fd);
                    // 空间通知是合并唤醒。app 的
                    // drain shard 拥有其待处理头，并在轮次中重试
                    // （每 64 tick 强制扫描一次）。
                    was_tx_space = true;
                    break;
                }
                if (was_tx_space) continue;
                if (noteTxFdReady(fd)) {
                    continue;
                }
                // P1-opt: 不是 TX eventfd —— 落到客户端命令处理器。
                // 已关闭连接的过期 eventfd 会在此清理。
                if (curr_ev.events & std.os.linux.EPOLL.OUT != 0) {
                    retryPendingAccepts(worker_id);
                }
                if (curr_ev.events & (std.os.linux.EPOLL.IN | std.os.linux.EPOLL.HUP | std.os.linux.EPOLL.ERR) != 0) {
                    handler.handleClientCommandWithBatch(worker_id, fd, command_batch) catch |err| {
                        if (err != error.Eof) std.log.err("Error handling client fd={}: {any}", .{ fd, err });
                        _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(fd), 0);
                        _ = std.os.linux.close(fd);
                        handler.cleanupAppByFdAsync(worker_id, fd);
                    };
                }
                // P0-PERF 2026-08-03: 每次处理完 IPC 消息后，主动 drain delivery queue。
                // 避免 close 通知（terminal 事件）因 delivery_wake_fd 未及时触发而积压。
                // flushAppDeliveries 在队列为空时快速返回，不会阻塞。
                // 在客户端命令快路径上保持相同顺序。
                state.clearDeliveryWakePending(worker_id);
                flushAppDeliveries(worker_id);
            }
        }
    }
}

pub fn start(path: []const u8) !void {
    if (state.shared.uds_running.load(.acquire)) return;
    if (path.len >= server_path.len or path.len >= @sizeOf(@FieldType(std.os.linux.sockaddr.un, "path"))) return error.PathTooLong;
    @memcpy(server_path[0..path.len], path);
    server_path_len = path.len;

    const fd_raw = std.os.linux.socket(
        std.os.linux.AF.UNIX,
        std.os.linux.SOCK.SEQPACKET | std.os.linux.SOCK.NONBLOCK,
        0,
    );
    const signed_fd = @as(isize, @bitCast(fd_raw));
    if (signed_fd < 0) return error.SocketCreateFailed;
    state.shared.server_fd = @intCast(signed_fd);

    // P0-PERF 2026-08-03: 增大 UDS socket 接收缓冲区，避免 close_conn 批量
    // 到达时因 recvmsg buffer 满被丢弃，导致连接关闭积压。
    const recvbuf_size: usize = 1024 * 1024; // 1MB
    _ = std.os.linux.setsockopt(state.shared.server_fd, std.os.linux.SOL.SOCKET, std.os.linux.SO.RCVBUF, @ptrCast(&recvbuf_size), @sizeOf(usize));

    errdefer {
        _ = std.os.linux.close(state.shared.server_fd);
        state.shared.server_fd = -1;
    }

    const retry_wake_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
    if (std.os.linux.errno(retry_wake_raw) != .SUCCESS) return error.EventFdCreateFailed;
    retry_wake.shared.retry_wake_fd = @intCast(retry_wake_raw);
    errdefer {
        _ = std.os.linux.close(retry_wake.shared.retry_wake_fd);
        retry_wake.shared.retry_wake_fd = -1;
    }

    for (0..state.UDS_WORKER_COUNT) |i| {
        const delivery_wake_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
        if (std.os.linux.errno(delivery_wake_raw) != .SUCCESS) return error.EventFdCreateFailed;
        retry_wake.shared.delivery_wake_fds[i] = @intCast(delivery_wake_raw);
        retry_wake.shared.delivery_wake_pending[i].store(false, .release);
        errdefer {
            for (0..state.UDS_WORKER_COUNT) |j| {
                if (retry_wake.shared.delivery_wake_fds[j] != -1) {
                    _ = std.os.linux.close(retry_wake.shared.delivery_wake_fds[j]);
                    retry_wake.shared.delivery_wake_fds[j] = -1;
                }
            }
        }
    }

    // P1-OPT 2026-08-04：每 worker 的 accept_wake_fds + pending_client_fds
    for (0..state.UDS_WORKER_COUNT) |i| {
        const accept_wake_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
        if (std.os.linux.errno(accept_wake_raw) != .SUCCESS) return error.EventFdCreateFailed;
        worker_tables.tables.accept_wake_fds[i] = @intCast(accept_wake_raw);
        worker_tables.tables.pending_client_locks[i] = .{};
    }
    // P2-OPT: eventfd 池（每 worker 16384 对，支持并发安全与就地初始化）
    for (0..state.UDS_WORKER_COUNT) |i| {
        try eventfd_pool.eventfd_pools[i].initInPlace();
    }
    // P2-OPT: fd→app 映射
    for (0..state.UDS_WORKER_COUNT) |i| {
        state.shared.worker_apps[i] = std.AutoHashMap(i32, *App).init(std.heap.c_allocator);
    }
    // P1-OPT: 每 worker 重试唤醒 + 定时器
    for (0..state.UDS_WORKER_COUNT) |i| {
        const pw_retry_wake_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
        if (std.os.linux.errno(pw_retry_wake_raw) != .SUCCESS) return error.EventFdCreateFailed;
        retry_wake.shared.per_worker_retry_wake_fds[i] = @intCast(pw_retry_wake_raw);
        const pw_retry_timer_raw = std.os.linux.timerfd_create(.MONOTONIC, .{ .NONBLOCK = true, .CLOEXEC = true });
        if (std.os.linux.errno(pw_retry_timer_raw) != .SUCCESS) return error.TimerFdCreateFailed;
        retry_wake.shared.per_worker_retry_timer_fds[i] = @intCast(pw_retry_timer_raw);
    }

    const listener_timer_raw = std.os.linux.timerfd_create(.MONOTONIC, .{ .NONBLOCK = true, .CLOEXEC = true });
    if (std.os.linux.errno(listener_timer_raw) != .SUCCESS) return error.TimerFdCreateFailed;
    retry_wake.shared.listener_retry_timer_fd = @intCast(listener_timer_raw);
    errdefer {
        _ = std.os.linux.close(retry_wake.shared.listener_retry_timer_fd);
        retry_wake.shared.listener_retry_timer_fd = -1;
    }
    try state.initRetryTimers();
    errdefer state.deinitRetryTimers();
    try state.initTxDispatches();
    errdefer state.deinitTxDispatches();

    // ROOT-CAUSE-FIX: 清零整个 sockaddr_un，避免 path[107] 为栈垃圾导致内核路径查找失败。
    // 与 zlcore/src/backends/zlstack/ipc.zig 的 connectUnixSeqpacket 修复对称。
    var addr = std.mem.zeroes(std.os.linux.sockaddr.un);
    addr.family = std.os.linux.AF.UNIX;
    var path_buf: [256:0]u8 = undefined;
    if (std.fmt.bufPrintZ(&path_buf, "{s}", .{path})) |path_z| {
        _ = std.os.linux.unlink(path_z.ptr);
    } else |_| {}
    @memcpy(addr.path[0..path.len], path);
    addr.path[path.len] = 0;

    // 传递精确地址长度，避免内核检查 path[107] 是否为 null。
    const addr_len: std.os.linux.socklen_t = @intCast(@sizeOf(u16) + path.len + 1);
    const bind_rc = std.os.linux.bind(state.shared.server_fd, @ptrCast(&addr), addr_len);
    if (std.os.linux.errno(bind_rc) != .SUCCESS) {
        return error.SocketBindFailed;
    }

    // 限制 socket 文件权限为 0600（仅 owner 可读写），防止非授权进程连接
    if (std.fmt.bufPrintZ(&path_buf, "{s}", .{path})) |path_z| {
        _ = std.os.linux.chmod(path_z.ptr, 0o600);
    } else |_| {}

    const listen_rc = std.os.linux.listen(state.shared.server_fd, 128);
    if (std.os.linux.errno(listen_rc) != .SUCCESS) {
        return error.SocketListenFailed;
    }

    state.shared.uds_running.store(true, .release);
    for (0..state.UDS_WORKER_COUNT) |i| {
        const worker_id: u16 = @intCast(i);
        state.shared.uds_threads[i] = try std.Thread.spawn(.{}, udsServerLoop, .{worker_id});
        std.log.info("UDS worker {} started on {s}", .{ worker_id, path });
    }
}

pub fn stop() void {
    if (!state.shared.uds_running.load(.acquire)) return;
    state.shared.uds_running.store(false, .release);
    // epoll_wait 使用实际无限超时，因此仅修改标志
    // 无法唤醒 UDS 线程以完成 join。
    for (0..state.UDS_WORKER_COUNT) |i| {
        if (retry_wake.shared.delivery_wake_fds[i] != -1) {
            const one: u64 = 1;
            _ = std.os.linux.write(retry_wake.shared.delivery_wake_fds[i], @ptrCast(&one), @sizeOf(u64));
        }
        if (worker_tables.tables.accept_wake_fds[i] != -1) {
            const one: u64 = 1;
            _ = std.os.linux.write(worker_tables.tables.accept_wake_fds[i], @ptrCast(&one), @sizeOf(u64));
        }
        if (retry_wake.shared.per_worker_retry_wake_fds[i] != -1) {
            const one: u64 = 1;
            _ = std.os.linux.write(retry_wake.shared.per_worker_retry_wake_fds[i], @ptrCast(&one), @sizeOf(u64));
        }
    }
    if (retry_wake.shared.retry_wake_fd != -1) {
        const one: u64 = 1;
        _ = std.os.linux.write(retry_wake.shared.retry_wake_fd, @ptrCast(&one), @sizeOf(u64));
    }
    for (0..state.UDS_WORKER_COUNT) |i| {
        if (state.shared.uds_threads[i]) |t| {
            t.join();
            state.shared.uds_threads[i] = null;
        }
    }
    // 已 join 的 worker 是唯一的异步清理生产者。保持所有 server
    // 和运行时资源存活，直到其分离任务完成。
    @import("cleanup.zig").waitForAsyncCleanup();
    state.closeTxEpollDuplicates();
    if (state.shared.server_fd != -1) {
        _ = std.os.linux.close(state.shared.server_fd);
        state.shared.server_fd = -1;
    }

    if (retry_wake.shared.retry_wake_fd != -1) {
        _ = std.os.linux.close(retry_wake.shared.retry_wake_fd);
        retry_wake.shared.retry_wake_fd = -1;
    }
    // D-5 修复：把 App 清理循环上移到本循环之前。cleanupAppByFd → detachAppByFd →
    // state.removeAppFromWorker(fd) 会读 worker_apps[worker_id]（及 eventfd_pools /
    // tx dispatch）——而下面的循环会 `worker_apps[i].deinit()`。原顺序在 deinit 之后
    // 才 cleanup（本函数尾部），访问已释放的 HashMap → `@alignCast` 失败
    // “incorrect alignment” panic（state.zig:460）。threads 已 join，此处无并发。
    while (true) {
        app_registry.registry.global_apps_lock.lock();
        const fd = if (app_registry.registry.global_apps.items.len == 0) -1 else app_registry.registry.global_apps.items[0].socket_fd;
        app_registry.registry.global_apps_lock.unlock();
        if (fd == -1) break;
        handler.cleanupAppByFd(0, fd);
    }
    for (0..state.UDS_WORKER_COUNT) |i| {
        if (retry_wake.shared.delivery_wake_fds[i] != -1) {
            _ = std.os.linux.close(retry_wake.shared.delivery_wake_fds[i]);
            retry_wake.shared.delivery_wake_fds[i] = -1;
        }
        if (worker_tables.tables.accept_wake_fds[i] != -1) {
            _ = std.os.linux.close(worker_tables.tables.accept_wake_fds[i]);
            worker_tables.tables.accept_wake_fds[i] = -1;
        }
        if (worker_tables.tables.pending_client_fds[i].items.len > 0) {
            for (worker_tables.tables.pending_client_fds[i].items) |cfd| {
                _ = std.os.linux.close(cfd);
            }
        }
        worker_tables.tables.pending_client_fds[i].deinit(std.heap.c_allocator);
        if (retry_wake.shared.per_worker_retry_wake_fds[i] != -1) {
            _ = std.os.linux.close(retry_wake.shared.per_worker_retry_wake_fds[i]);
            retry_wake.shared.per_worker_retry_wake_fds[i] = -1;
        }
        if (retry_wake.shared.per_worker_retry_timer_fds[i] != -1) {
            _ = std.os.linux.close(retry_wake.shared.per_worker_retry_timer_fds[i]);
            retry_wake.shared.per_worker_retry_timer_fds[i] = -1;
        }
        eventfd_pool.eventfd_pools[i].deinit();
        state.shared.worker_apps[i].deinit();
    }
    if (retry_wake.shared.listener_retry_timer_fd != -1) {
        _ = std.os.linux.close(retry_wake.shared.listener_retry_timer_fd);
        retry_wake.shared.listener_retry_timer_fd = -1;
    }
    state.deinitRetryTimers();
    state.deinitTxDispatches();

    // D-5：App 清理已上至 worker_apps deinit 之前（见 closeTxEpollDuplicates 后），
    // 此处不再重复清理，仅继续回收剩余全局状态。
    state.clearDrainApps();
    app_registry.registry.global_apps.deinit(std.heap.c_allocator);
    app_registry.registry.global_apps = std.ArrayList(*@import("app.zig").App).empty;
    app_registry.registry.global_listeners.deinit();
    app_registry.registry.global_listeners = @TypeOf(app_registry.registry.global_listeners).init(std.heap.c_allocator);
    if (server_path_len > 0) {
        server_path[server_path_len] = 0;
        _ = std.os.linux.unlink(server_path[0..server_path_len :0].ptr);
        server_path_len = 0;
    }
}
