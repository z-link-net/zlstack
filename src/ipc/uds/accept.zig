//! UDS 连接接受（accept）路径：处理 accept_conn 请求、分配 eventfd 并安装连接状态。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const zabi = @import("zlstack_abi");
const zig_api = @import("../../abi/zig_api.zig");
const session_mod = @import("../../core/session.zig");
const state = @import("state.zig");
const eventfd_pool = @import("eventfd_pool.zig");
const app_registry = @import("app_registry.zig");
const io = @import("io.zig");
const shm_forward = @import("shm_forward.zig");
const App = @import("app.zig").App;
const Handle = zabi.Handle;
const pipeline = @import("../../observability/pipeline_counters.zig");
const util = @import("util.zig");
const conn_install = @import("conn_install.zig");
const close_conn = @import("close_conn.zig");
const swallowed = @import("../../common/swallowed.zig");
const zig_api_peer = @import("../../abi/zig_api_peer.zig");

fn acceptConnRespLen(app_opt: ?*App) usize {
    if (app_opt) |app| {
        if (app.peer_passthrough_v2) return @sizeOf(zabi.ipc.AcceptConnResp);
    }
    return zabi.ipc.ACCEPT_CONN_RESP_LEGACY_SIZE;
}

fn acceptBatchRespLen(app_opt: ?*App) usize {
    if (app_opt) |app| {
        if (app.peer_passthrough_v2) return @sizeOf(zabi.ipc.AcceptBatchResp);
    }
    return zabi.ipc.ACCEPT_BATCH_RESP_LEGACY_SIZE;
}

pub fn handleAcceptConn(worker_id: u16, fd: i32, req: zabi.ipc.AcceptConnReq) !void {
    var resp = zabi.ipc.AcceptConnResp{
        .status = @intFromEnum(zabi.Error.SUCCESS),
        .conn_id = Handle.INVALID,
    };

    if (zig_api.accept(req.listener_id)) |conn_id| {
        pipeline.incCtrlAcceptProcessed();
        // 记录 register_pending 等待时长（accept_ready→accept_conn IPC）
        {
            const conn_class = zig_api.classifyHandle(conn_id);
            var connected_at: ?u64 = null;
            if (conn_class == .active_app or conn_class == .legacy_app) {
                if (zig_api.resolveAppContextForHandle(conn_id)) |ctx_opt| {
                    if (ctx_opt) |ctx| {
                        defer ctx.releaseIngress();
                        connected_at = ctx.stack_runtime.connConnectedAt(conn_id);
                    }
                } else |_| {}
            } else if (conn_class == .legacy_physical) {
                const shard = Handle.decodeShard(conn_id);
                const rt = zig_api.runtimeHandle();
                if (shard < rt.shards.len) {
                    if (rt.shards[shard].sessionTable().getConnByHandle(conn_id)) |conn| {
                        connected_at = if (conn.connected_at_ns > 0) conn.connected_at_ns else null;
                    }
                }
            }
            if (connected_at) |connected_ns| {
                const age_ns = pipeline.monotonicNowNs() - connected_ns;
                pipeline.recordRegisterPendingAge(age_ns);
            }
        }
        resp.conn_id = conn_id;
        {
            const peer = zig_api_peer.connPeerInfo(conn_id);
            resp.peer_ip4 = peer.ip4;
            resp.peer_port = peer.port;
            resp.peer_family = peer.family;
            resp.generation = peer.generation;
            resp.peer_ip6 = peer.ip6;
        }

        const t0 = pipeline.monotonicNowNs();
        // P2-OPT: 从 eventfd 池取，避免 syscall。
        const pool_pair = if (worker_id < state.UDS_WORKER_COUNT)
            eventfd_pool.eventfd_pools[worker_id].acquire()
        else
            null;
        const rx_efd, const tx_efd = if (pool_pair) |pair| b: {
            break :b .{ pair[0], pair[1] };
        } else b: {
            if (worker_id < state.UDS_WORKER_COUNT) {
                conn_install.onEventfdPoolExhausted(worker_id);
            }
            const r = try util.createEventFd();
            errdefer _ = std.os.linux.close(r);
            const t = try util.createEventFd();
            break :b .{ r, t };
        };
        const t1 = pipeline.monotonicNowNs();
        pipeline.recordAcceptStageEventfdNs(t1 - t0);

        // P2-OPT: 使用 fd→app 直接映射，无锁查找。
        var app_opt = state.findAppByFdOnWorker(worker_id, fd);
        // P0-FIX 2026-08-04: accept_conn 可能从 app 的任一 UDS 连接发出
        // （zlcore 多连接 IPC 的轮询连接），fd→app 映射只登记了注册连接。
        // 回退到 listener 映射查找 app，否则 conn 无法关联 app，
        // 后续数据交付 no_app 失败（recv_ready=0、curl 超时）。
        if (app_opt == null) {
            app_registry.registry.global_apps_lock.lock();
            app_opt = app_registry.registry.global_listeners.get(req.listener_id);
            app_registry.registry.global_apps_lock.unlock();
        }
        var pending_sessions: ?*session_mod.SessionTable = null;
        if (app_opt) |app| {
            // DIAG 2026-08-26: 确认 app 连接的 TX eventfd 安装。
            {
                const dt = struct {
                    threadlocal var tick: u32 = 0;
                };
                dt.tick +%= 1;
                if (dt.tick % 128 == 1) {
                    std.log.warn("ACCEPT_INSTALL_DIAG conn_id=0x{x} rx_efd={d} tx_efd={d} app_id={d}", .{
                        conn_id, rx_efd, tx_efd, app.app_id,
                    });
                }
            }
            pending_sessions = conn_install.installConnAppStateAndReplay(app, conn_id, rx_efd, tx_efd);
        }
        const t2 = pipeline.monotonicNowNs();
        pipeline.recordAcceptStageRegisterNs(t2 - t1);

        if (app_opt) |_| {
            const fds = [2]i32{ rx_efd, tx_efd };
            io.writeIpcResponseToAppOrFdWithFds(app_opt, fd, .accept_conn, @ptrCast(&resp), acceptConnRespLen(app_opt), &fds) catch |err| {
                std.log.err("accept_conn writeIpcResponse failed: fd={} err={any}", .{ fd, err });
                if (worker_id < state.UDS_WORKER_COUNT) {
                    eventfd_pool.eventfd_pools[worker_id].release(rx_efd, tx_efd);
                } else {
                    _ = std.os.linux.close(rx_efd);
                    _ = std.os.linux.close(tx_efd);
                }
                _ = zig_api.close(conn_id) catch {
                    swallowed.note(.ipc_best_effort);
                };
                return err;
            };
            const t3 = pipeline.monotonicNowNs();
            pipeline.recordAcceptStageSendmsgNs(t3 - t2);
            shm_forward.replayPendingForConn(pending_sessions, conn_id);
            // P1-PERF 2026-08-03: accept_ready 是 per-listener 合并布尔。
            // 多个连接同时入队时只发布一次通知，app 消费完第一个后
            // 不再被通知，导致 accept 队列积压（register_pending 数百）。
            // 且连接可能落在任意 shard（跨 shard accept），仅检查主 shard
            // 队列会漏掉其他 shard 的待接受连接。
            // 修复：检查所有 shard 该端口的 accept 队列，任一非空即
            // 重新发布 accept_ready，让 app 持续 drain 直到全部排空。
            if (app_opt.?.listeners.contains(req.listener_id)) {
                var any_pending = false;
                const listener_class = zig_api.classifyHandle(req.listener_id);
                if (listener_class == .active_app or listener_class == .legacy_app) {
                    if (app_opt.?.app_context) |ctx| {
                        any_pending = ctx.stack_runtime.listenerHasPendingAccept(req.listener_id);
                    }
                } else if (listener_class == .legacy_physical) {
                    const rt2 = zig_api.runtimeHandle();
                    const l_shard = Handle.decodeShard(req.listener_id);
                    if (l_shard < rt2.shards.len) {
                        const l_local = Handle.decodeLocalId(req.listener_id);
                        const primary_port = if (rt2.shards[l_shard].sessionTable().getListener(l_local)) |l|
                            l.port
                        else
                            null;
                        if (primary_port) |port| {
                            for (rt2.shards) |*s| {
                                const s_local = s.sessionTable().findListenerByPort(port) orelse continue;
                                if (s.sessionTable().getListener(s_local)) |listener| {
                                    if (listener.peekAccept() != null) {
                                        any_pending = true;
                                        break;
                                    }
                                }
                            }
                        } else if (rt2.shards[l_shard].sessionTable().getListener(l_local)) |listener| {
                            any_pending = listener.peekAccept() != null;
                        }
                    }
                }
                if (any_pending) {
                    app_opt.?.noteAcceptReady(req.listener_id);
                    state.signalRetryWork();
                }
            }
        } else {
            if (worker_id < state.UDS_WORKER_COUNT) {
                eventfd_pool.eventfd_pools[worker_id].release(rx_efd, tx_efd);
            } else {
                _ = std.os.linux.close(rx_efd);
                _ = std.os.linux.close(tx_efd);
            }
        }
    } else |err| {
        util.recordAcceptFailure(err, req.listener_id);
        // accept_conn 与 per-listener 就绪边沿存在竞态。一旦
        // 另一个 UDS worker 消费了待处理连接，
        // WouldBlock 就是预期结果，而非服务故障。
        // 保留计数器用于诊断，但在高并发的
        // 正常 miss 上避免同步日志 I/O。
        if (err != error.WouldBlock) {
            std.log.warn("IPC accept_conn FAILED: listener_id={} err={any}", .{ req.listener_id, err });
        }
        resp.status = @intFromEnum(zabi.Error.fromZigError(err));

        // P2-OPT: 使用 fd→app 直接映射，无锁查找。
        const app_opt = state.findAppByFdOnWorker(worker_id, fd);
        try io.writeIpcResponseToAppOrFd(app_opt, fd, .accept_conn, @ptrCast(&resp), acceptConnRespLen(app_opt));
    }
}

pub fn handleAcceptBatch(worker_id: u16, fd: i32, req: zabi.ipc.AcceptBatchReq) !void {
    // P0-PERF 2026-09-01: 批量 accept。一次 IPC 往返接受至多
    // ACCEPT_BATCH_MAX 个连接，替代逐连接 accept_conn 串行链
    // （每连接一次 IPC 往返 + 一次 re-notify ping-pong）。
    var resp = zabi.ipc.AcceptBatchResp{
        .status = @intFromEnum(zabi.Error.SUCCESS),
        .count = 0,
    };
    var fds: [2 * zabi.ipc.ACCEPT_BATCH_MAX]i32 = [_]i32{-1} ** (2 * zabi.ipc.ACCEPT_BATCH_MAX);
    var conn_ids: [zabi.ipc.ACCEPT_BATCH_MAX]u64 = undefined;

    const max_count: usize = @min(@as(usize, req.max_count), zabi.ipc.ACCEPT_BATCH_MAX);
    var accepted: usize = 0;

    // P2-OPT: 使用 fd→app 直接映射，无锁查找。批量路径的响应要写回
    // 发起 IPC 的 fd；若该 fd 未登记，回退到 listener 映射。
    var app_opt = state.findAppByFdOnWorker(worker_id, fd);
    if (app_opt == null) {
        app_registry.registry.global_apps_lock.lock();
        app_opt = app_registry.registry.global_listeners.get(req.listener_id);
        app_registry.registry.global_apps_lock.unlock();
    }

    const use_shared_efd = if (app_opt) |app| (app.rx_efd >= 0 and app.tx_efd >= 0) else false;

    while (accepted < max_count) {
        // P2: 优先通过批量并行 acceptBatch 一次性从各 worker/shard 提取连接，避免逐个阻塞
        var pulled_batch: [zabi.ipc.ACCEPT_BATCH_MAX]u64 = undefined;
        const want = max_count - accepted;
        const pulled = zig_api.acceptBatch(req.listener_id, pulled_batch[0..want]);
        if (pulled > 0) {
            std.log.debug("[IPC_ACCEPT_BATCH] listener={} pulled={} accepted_so_far={}", .{ req.listener_id, pulled, accepted });
            for (pulled_batch[0..pulled]) |conn_id| {
                pipeline.incCtrlAcceptProcessed();
                if (use_shared_efd) {
                    const rx_efd = app_opt.?.rx_efd;
                    const tx_efd = app_opt.?.tx_efd;
                    const pending_sessions = conn_install.installConnAppStateNoSignal(app_opt.?, conn_id, rx_efd, tx_efd);
                    conn_ids[accepted] = conn_id;
                    accepted += 1;
                    shm_forward.replayPendingForConn(pending_sessions, conn_id);
                } else {
                    const t0 = pipeline.monotonicNowNs();
                    const pool_pair = if (worker_id < state.UDS_WORKER_COUNT)
                        eventfd_pool.eventfd_pools[worker_id].acquire()
                    else
                        null;
                    const rx_efd, const tx_efd = if (pool_pair) |pair| b: {
                        break :b .{ pair[0], pair[1] };
                    } else b: {
                        if (worker_id < state.UDS_WORKER_COUNT) {
                            conn_install.onEventfdPoolExhausted(worker_id);
                        }
                        const r = try util.createEventFd();
                        errdefer _ = std.os.linux.close(r);
                        const t = try util.createEventFd();
                        break :b .{ r, t };
                    };
                    const t1 = pipeline.monotonicNowNs();
                    pipeline.recordAcceptStageEventfdNs(t1 - t0);

                    var pending_sessions: ?*session_mod.SessionTable = null;
                    if (app_opt) |app| {
                        pending_sessions = conn_install.installConnAppStateNoSignal(app, conn_id, rx_efd, tx_efd);
                    }
                    const t2 = pipeline.monotonicNowNs();
                    pipeline.recordAcceptStageRegisterNs(t2 - t1);

                    if (app_opt) |_| {
                        conn_ids[accepted] = conn_id;
                        fds[2 * accepted] = rx_efd;
                        fds[2 * accepted + 1] = tx_efd;
                        accepted += 1;
                        shm_forward.replayPendingForConn(pending_sessions, conn_id);
                    } else {
                        _ = std.os.linux.close(rx_efd);
                        _ = std.os.linux.close(tx_efd);
                        break;
                    }
                }
            }
            continue;
        }

        const conn_id = zig_api.accept(req.listener_id) catch |err| {
            if (err == error.WouldBlock) break;
            util.recordAcceptFailure(err, req.listener_id);
            if (err != error.WouldBlock) {
                std.log.warn("IPC accept_conn_batch FAILED: listener_id={} err={any}", .{ req.listener_id, err });
            }
            resp.status = @intFromEnum(zabi.Error.fromZigError(err));
            break;
        };
        pipeline.incCtrlAcceptProcessed();

        if (use_shared_efd) {
            const rx_efd = app_opt.?.rx_efd;
            const tx_efd = app_opt.?.tx_efd;
            const pending_sessions = conn_install.installConnAppStateNoSignal(app_opt.?, conn_id, rx_efd, tx_efd);
            conn_ids[accepted] = conn_id;
            accepted += 1;
            shm_forward.replayPendingForConn(pending_sessions, conn_id);
        } else {
            const t0 = pipeline.monotonicNowNs();
            const pool_pair = if (worker_id < state.UDS_WORKER_COUNT)
                eventfd_pool.eventfd_pools[worker_id].acquire()
            else
                null;
            const rx_efd, const tx_efd = if (pool_pair) |pair| b: {
                break :b .{ pair[0], pair[1] };
            } else b: {
                if (worker_id < state.UDS_WORKER_COUNT) {
                    conn_install.onEventfdPoolExhausted(worker_id);
                }
                const r = try util.createEventFd();
                errdefer _ = std.os.linux.close(r);
                const t = try util.createEventFd();
                break :b .{ r, t };
            };
            const t1 = pipeline.monotonicNowNs();
            pipeline.recordAcceptStageEventfdNs(t1 - t0);

            var pending_sessions: ?*session_mod.SessionTable = null;
            if (app_opt) |app| {
                pending_sessions = conn_install.installConnAppStateNoSignal(app, conn_id, rx_efd, tx_efd);
            }
            const t2 = pipeline.monotonicNowNs();
            pipeline.recordAcceptStageRegisterNs(t2 - t1);

            if (app_opt) |_| {
                conn_ids[accepted] = conn_id;
                fds[2 * accepted] = rx_efd;
                fds[2 * accepted + 1] = tx_efd;
                accepted += 1;
                shm_forward.replayPendingForConn(pending_sessions, conn_id);
            } else {
                // 无 app：释放刚分配的 eventfds，停止批量。
                _ = std.os.linux.close(rx_efd);
                _ = std.os.linux.close(tx_efd);
                break;
            }
        }
    }

    if (accepted > 0 and app_opt != null) {
        state.markTxEpollRegistryDirty();
        state.signalRetryWorkForApp(app_opt.?);
        state.signalDeliveryWorkForApp(app_opt.?);
    }

    resp.count = @intCast(accepted);
    if (accepted > 0) {
        // 把局部 conn_ids 拷入响应载荷（否则 resp.conn_ids 全为 0，
        // app 端 setOwner(0, ...) legacy 分支下溢崩溃）。
        @memcpy(resp.conn_ids[0..accepted], conn_ids[0..accepted]);
        const queue_count = @max(cfg_injection.get().af_xdp_queue_count, 1);
        for (0..accepted) |i| {
            const cid = conn_ids[i];
            const shard_idx = if (@import("../../runtime/app/app_handle.zig").resolve(cid)) |b| b.shard_index else 0;
            resp.queue_ids[i] = @intCast(shard_idx % queue_count);
            const peer = zig_api_peer.connPeerInfo(cid);
            resp.peer_ip4[i] = peer.ip4;
            resp.peer_port[i] = peer.port;
            resp.generation[i] = peer.generation;
            resp.peer_ip6[i] = peer.ip6;
        }
        if (use_shared_efd) {
            // P0-PERF: 共享通道模式下无需向 app 传递逐连接 eventfd（fd_count = 0）
            // 彻底消除 SCM_RIGHTS 开销与内核句柄表膨胀
            io.writeIpcResponseToAppOrFd(app_opt, fd, .accept_conn_batch, @ptrCast(&resp), acceptBatchRespLen(app_opt)) catch |err| {
                std.log.err("accept_conn_batch writeIpcResponse failed: fd={} err={any}, cleaning up {} shared-fd conns", .{ fd, err, accepted });
                var cleanup_failed = false;
                for (conn_ids[0..accepted]) |conn_id| {
                    const close_status = close_conn.processConnCloseInternal(worker_id, fd, conn_id, app_opt, false);
                    if (close_status != @intFromEnum(zabi.Error.SUCCESS)) {
                        std.log.err("accept_conn_batch cleanup failed: conn_id=0x{x} status={d}", .{ conn_id, close_status });
                        cleanup_failed = true;
                    }
                }
                if (cleanup_failed) return error.AcceptBatchCleanupFailed;
                return err;
            };
        } else {
            io.writeIpcResponseToAppOrFdWithFds(app_opt, fd, .accept_conn_batch, @ptrCast(&resp), acceptBatchRespLen(app_opt), fds[0 .. 2 * accepted]) catch |err| {
                std.log.err("accept_conn_batch writeIpcResponse failed: fd={} err={any}, cleaning up {} conns", .{ fd, err, accepted });
                for (0..accepted) |i| {
                    if (worker_id < state.UDS_WORKER_COUNT) {
                        eventfd_pool.eventfd_pools[worker_id].release(fds[2 * i], fds[2 * i + 1]);
                    } else {
                        _ = std.os.linux.close(fds[2 * i]);
                        _ = std.os.linux.close(fds[2 * i + 1]);
                    }
                    _ = zig_api.close(conn_ids[i]) catch {
                        swallowed.note(.ipc_best_effort);
                    };
                }
                return err;
            };
        }
    } else {
        // 无可用连接：仍需回一个响应（count=0），app 据此停止 drain。
        try io.writeIpcResponseToAppOrFd(app_opt, fd, .accept_conn_batch, @ptrCast(&resp), acceptBatchRespLen(app_opt));
    }

    // 若批量耗尽后仍有 pending，仅做一次 re-notify（替代逐连接 ping-pong）。
    if (app_opt) |app| {
        if (app.listeners.contains(req.listener_id)) {
            var any_pending = false;
            const listener_class = zig_api.classifyHandle(req.listener_id);
            if (listener_class == .active_app or listener_class == .legacy_app) {
                if (app.app_context) |ctx| {
                    any_pending = ctx.stack_runtime.listenerHasPendingAccept(req.listener_id);
                }
            } else if (listener_class == .legacy_physical) {
                const rt2 = zig_api.runtimeHandle();
                const l_shard = Handle.decodeShard(req.listener_id);
                if (l_shard < rt2.shards.len) {
                    const l_local = Handle.decodeLocalId(req.listener_id);
                    const primary_port = if (rt2.shards[l_shard].sessionTable().getListener(l_local)) |l|
                        l.port
                    else
                        null;
                    if (primary_port) |port| {
                        for (rt2.shards) |*s| {
                            const s_local = s.sessionTable().findListenerByPort(port) orelse continue;
                            if (s.sessionTable().getListener(s_local)) |listener| {
                                if (listener.peekAccept() != null) {
                                    any_pending = true;
                                    break;
                                }
                            }
                        }
                    } else if (rt2.shards[l_shard].sessionTable().getListener(l_local)) |listener| {
                        any_pending = listener.peekAccept() != null;
                    }
                }
            }
            if (any_pending) {
                app.noteAcceptReady(req.listener_id);
                state.signalRetryWork();
                state.signalRetryWorkForApp(app);
            }
        }
    }
}
