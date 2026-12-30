//! UDS 连接关闭处理：批量 close_conn 与连接槽回收。
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const zabi = @import("zlstack_abi");
const cfg_injection = @import("cfg_injection.zig");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const eventfd_pool = @import("eventfd_pool.zig");
const app_registry = @import("app_registry.zig");
const state_obs = @import("state_observability.zig");
const io = @import("io.zig");
const shm_forward = @import("shm_forward.zig");
const tx_drain = @import("tx_drain.zig");
const App = @import("app.zig").App;
const Handle = zabi.Handle;
const pipeline = @import("../../observability/pipeline_counters.zig");
const app_handle_mod = @import("../../runtime/app/app_handle.zig");
const bind = @import("bind.zig");
const util = @import("util.zig");
const swallowed = @import("../../common/swallowed.zig");

const CloseConnReq = zabi.ipc.CloseConnReq;
const CloseConnResp = zabi.ipc.CloseConnResp;
const CloseBatchReq = zabi.ipc.CloseBatchReq;
const CloseBatchResp = zabi.ipc.CloseBatchResp;

/// 批量断连核心处理。处理单条连接的断连业务逻辑，（P0-PERF 2026-09-08）
/// 返回处理状态码（成功/失败归因到单连接，不影响批内其他连接）。
/// 与 handleCloseConn 共享同一套解绑/归还 eventfd/close 链路。
/// 注意：不在本函数内写响应，由调用方聚合后单次写回。
pub fn processConnClose(worker_id: u16, fd: i32, conn_id: u64, app_opt_close: ?*App) i32 {
    return processConnCloseInternal(worker_id, fd, conn_id, app_opt_close, true);
}

pub fn processConnCloseInternal(worker_id: u16, fd: i32, conn_id: u64, app_opt_close: ?*App, do_drain: bool) i32 {
    var drained = false;
    return processConnCloseAuthorized(worker_id, fd, conn_id, app_opt_close, do_drain, &drained);
}

fn ownsPhysicalConnection(app: *App, conn_id: u64) bool {
    if (Handle.decodeType(conn_id) != .conn) return false;
    const slot = io.indexConnSlot(Handle.decodeShard(conn_id), Handle.decodeLocalId(conn_id)) orelse return false;
    conn_state.tables.conn_apps_locks[slot.shard].lock();
    defer conn_state.tables.conn_apps_locks[slot.shard].unlock();
    return conn_state.tables.conn_apps[slot.shard][slot.local_id] == app;
}

fn processConnCloseAuthorized(worker_id: u16, fd: i32, conn_id: u64, app_opt_close: ?*App, do_drain: bool, drained: *bool) i32 {
    var status: i32 = @intFromEnum(zabi.Error.SUCCESS);
    // null 表示未注册调用方，绝不是管理员能力。
    const caller = app_opt_close orelse return @intFromEnum(zabi.Error.INVALID);
    if (!caller.retainProducer()) return @intFromEnum(zabi.Error.INVALID);
    defer caller.releaseProducer();

    const handle_class = zig_api.classifyHandle(conn_id);
    if (handle_class == .stale_opaque or handle_class == .invalid) {
        return @intFromEnum(zabi.Error.INVALID);
    }
    const is_runtime_handle = handle_class == .active_app or handle_class == .legacy_app;
    var retained_ctx: ?*@import("../../runtime/app/app_context.zig").AppContext = null;
    defer if (retained_ctx) |ctx| ctx.releaseIngress();
    if (is_runtime_handle) {
        const ctx = (zig_api.resolveAppContextForHandle(conn_id) catch return @intFromEnum(zabi.Error.INVALID)) orelse return @intFromEnum(zabi.Error.INVALID);
        retained_ctx = ctx;
        const identity = caller.app_runtime_handle orelse return @intFromEnum(zabi.Error.INVALID);
        if (caller.app_context != ctx or !identity.same(ctx.stack_runtime.runtimeHandle())) return @intFromEnum(zabi.Error.INVALID);
        if (app_handle_mod.global().resolve(conn_id)) |binding| {
            if (!binding.runtime.same(identity) or binding.shard_index >= ctx.stack_runtime.app_shards.len)
                return @intFromEnum(zabi.Error.INVALID);
        } else {
            // 旧式编码 App ID 不是不透明运行时中对象的
            // 能力。绝不把它们的本地槽全局重新解释。
            return @intFromEnum(zabi.Error.INVALID);
        }
    } else if (!ownsPhysicalConnection(caller, conn_id)) {
        return @intFromEnum(zabi.Error.INVALID);
    }
    const shard: u16 = if (is_runtime_handle) 0 else Handle.decodeShard(conn_id);
    const local_id: u64 = if (is_runtime_handle) 0 else Handle.decodeLocalId(conn_id);

    var rx_efd: i32 = -1;
    var tx_efd: i32 = -1;
    var conn_id_to_close: u64 = conn_id;
    var runtime_listener_port: ?u16 = null;
    var runtime_udp_port: ?u16 = null;

    const physical_rt = @import("../../runtime/core/bootstrap.zig").getOrNull();
    if (!is_runtime_handle) {
        const existing = physical_rt orelse return @intFromEnum(zabi.Error.INVALID);
        if (shard >= existing.shards.len) return @intFromEnum(zabi.Error.INVALID);
    }
    // 仅在授权后排空，并在分离任何路由或 fd 之前。
    // 一个批次共享该标志，并在其首个已授权条目处排空一次。
    if (do_drain and !drained.* and caller.has_shm_pool and !caller.pool_closed) {
        shm_forward.drainTxTrafficForApp(caller, true, cfg_injection.get());
        drained.* = true;
    }
    if (fd >= 0 and do_drain and caller.shard_direct_fd < 0 and caller.has_shm_pool and !caller.pool_closed and
        (caller.deferred_uds_close_count != 0 or !tx_drain.legacyTxDrainedForClose(caller)))
    {
        const pending = caller.deferred_uds_closes[0..caller.deferred_uds_close_count];
        if (std.mem.indexOfScalar(u64, pending, conn_id) != null) return status;
        if (pending.len == caller.deferred_uds_closes.len) return @intFromEnum(zabi.Error.WOULD_BLOCK);
        caller.deferred_uds_closes[pending.len] = conn_id;
        caller.deferred_uds_close_count += 1;
        state.noteAppTxReady(caller);
        state.signalDeliveryWorkForApp(caller);
        return status;
    }
    if (is_runtime_handle) {
        if (app_opt_close) |app| {
            if (app_handle_mod.global().resolve(conn_id)) |binding| {
                if (binding.object_type == .listener) {
                    if (app.app_context) |ctx| {
                        runtime_listener_port = ctx.stack_runtime.listenerPort(conn_id);
                    }
                } else if (binding.object_type == .conn) {
                    if (app.app_context) |ctx| {
                        runtime_udp_port = ctx.stack_runtime.udpPort(conn_id);
                        if (runtime_udp_port != null and ctx.stack_runtime.app_shards[binding.shard_index].protocol.connIsClosed(conn_id))
                            return @intFromEnum(zabi.Error.INVALID);
                    }
                }
            }
        }
    } else if (io.indexConnSlot(shard, local_id)) |slot| {
        const rt = physical_rt.?;
        if (slot.shard >= rt.shards.len) {
            status = @intFromEnum(zabi.Error.INVALID);
        } else {
            conn_id_to_close = Handle.encode(.conn, slot.local_id, slot.shard);
            conn_state.tables.conn_apps_locks[slot.shard].lock();
            // 认领槽时重新检查：锁释放后所有权可能变化。
            // 重复/外部 close 不能释放该对。
            if (conn_state.tables.conn_apps[slot.shard][slot.local_id] != caller) {
                conn_state.tables.conn_apps_locks[slot.shard].unlock();
                return @intFromEnum(zabi.Error.INVALID);
            }
            conn_state.tables.conn_apps[slot.shard][slot.local_id] = null;
            rx_efd = conn_state.tables.conn_rx_eventfds[slot.shard][slot.local_id];
            tx_efd = conn_state.tables.conn_tx_eventfds[slot.shard][slot.local_id];
            conn_state.tables.conn_rx_eventfds[slot.shard][slot.local_id] = -1;
            conn_state.tables.conn_tx_eventfds[slot.shard][slot.local_id] = -1;
            conn_state.tables.conn_apps_locks[slot.shard].unlock();
        }
    }

    var udp_locked_ctx: ?*@import("../../runtime/app/app_context.zig").AppContext = null;
    defer if (udp_locked_ctx) |ctx| ctx.udp_control_lock.unlock();
    if (runtime_udp_port) |port| {
        const context = retained_ctx orelse return @intFromEnum(zabi.Error.INVALID);
        context.udp_control_lock.lock();
        udp_locked_ctx = context;
        if (!context.is_running.load(.acquire)) return @intFromEnum(zabi.Error.INVALID);
        const binding = app_handle_mod.global().resolve(conn_id) orelse return @intFromEnum(zabi.Error.INVALID);
        if (binding.shard_index >= context.stack_runtime.app_shards.len or
            context.stack_runtime.udpPort(conn_id) != port or
            context.stack_runtime.app_shards[binding.shard_index].protocol.connIsClosed(conn_id))
            return @intFromEnum(zabi.Error.INVALID);
        _ = caller.drainUdpArpRetries(port);
    }

    var udp_handles_storage: ?[]u64 = null;
    defer if (udp_handles_storage) |storage| std.heap.c_allocator.free(storage);
    var udp_handles: []u64 = &.{};
    if (runtime_udp_port) |port| {
        const context = retained_ctx orelse return @intFromEnum(zabi.Error.INVALID);
        const storage = std.heap.c_allocator.alloc(u64, context.stack_runtime.app_shards.len) catch return @intFromEnum(zabi.Error.fromZigError(error.OutOfMemory));
        udp_handles_storage = storage;
        udp_handles = (context.stack_runtime.copyUdpShardHandles(port, storage) catch return @intFromEnum(zabi.Error.INVALID)) orelse return @intFromEnum(zabi.Error.INVALID);
        var owns_handle = false;
        for (udp_handles) |shard_handle| {
            if (shard_handle == conn_id) owns_handle = true;
        }
        if (!owns_handle) return @intFromEnum(zabi.Error.INVALID);
    }

    if (!is_runtime_handle) {
        if (app_opt_close) |app| {
            _ = app.removeConn(conn_id);
        }
    } else if (runtime_udp_port == null) {
        if (app_opt_close) |app| {
            const efd_pair = app.removeRuntimeConn(conn_id);
            if (rx_efd == -1) rx_efd = efd_pair.rx;
            if (tx_efd == -1) tx_efd = efd_pair.tx;
        }
    }

    // 每 App 通知 fd 被每个连接借用。只把独立拥有的
    // 每连接描述符归还 pool。
    if (rx_efd == caller.rx_efd or rx_efd == caller.tx_efd) rx_efd = -1;
    if (tx_efd == caller.rx_efd or tx_efd == caller.tx_efd) tx_efd = -1;
    if (rx_efd != -1 and tx_efd != -1) {
        if (worker_id < state.UDS_WORKER_COUNT) {
            eventfd_pool.eventfd_pools[worker_id].release(rx_efd, tx_efd);
        } else {
            _ = std.os.linux.close(rx_efd);
            _ = std.os.linux.close(tx_efd);
        }
    } else {
        if (rx_efd != -1) _ = std.os.linux.close(rx_efd);
        if (tx_efd != -1) _ = std.os.linux.close(tx_efd);
    }
    if (conn_id_to_close != zabi.Handle.INVALID) {
        if (handle_class == .legacy_physical) {
            const slot_shard = Handle.decodeShard(conn_id_to_close);
            if (physical_rt) |rt| {
                if (slot_shard < rt.shards.len) rt.shards[slot_shard].sessionTable().clearPendingReplayForHandle(conn_id_to_close);
            }
        }
        state.markTxEpollRegistryDirty();
    }

    if (runtime_listener_port) |port| {
        if (app_opt_close) |app| {
            bind.closeAppListenerTransaction(app, conn_id, port) catch |err| {
                status = @intFromEnum(zabi.Error.fromZigError(err));
            };
        } else {
            _ = zig_api.close(conn_id) catch |err| {
                status = @intFromEnum(zabi.Error.fromZigError(err));
            };
        }
    } else if (runtime_udp_port != null) {
        const context = retained_ctx orelse return @intFromEnum(zabi.Error.INVALID);
        const exclusive = if (util.routerForApp(caller)) |router|
            router.isListenerExclusive(.udp(runtime_udp_port.?))
        else
            false;
        if (exclusive) {
            context.udp_delivery_gate.pause() catch |err| {
                context.wakeAppWorkers();
                return @intFromEnum(zabi.Error.fromZigError(err));
            };
        }
        defer {
            if (exclusive) {
                context.udp_delivery_gate.reopen();
                context.wakeAppWorkers();
            }
        }
        // 让调用方句柄保持打开，直到其他所有 shard 已关闭；
        // 若次级 close 失败，它仍是可用的重试令牌。
        for (udp_handles, 0..) |shard_handle, index| {
            if (shard_handle == conn_id) continue;
            if (!context.stack_runtime.app_shards[index].protocol.connIsClosed(shard_handle)) {
                zig_api.close(shard_handle) catch |err| return @intFromEnum(zabi.Error.fromZigError(err));
            }
            removeUdpShardRegistration(caller, shard_handle);
        }
        const port = runtime_udp_port.?;
        if (caller.app_runtime_handle) |handle| {
            if (util.routerForApp(caller)) |router| {
                router.unbindListener(.udp(port), handle) catch |err| return @intFromEnum(zabi.Error.fromZigError(err));
            }
        }
        // AppContext 跟踪该 App 是否仍拥有入站引用。
        // 失败时保留它；仅在成功注销后移除，使
        // 后续重试不会再次丢弃引用。
        if (context.hasUdpPort(port)) {
            @import("../../abi/zig_api.zig").unregisterUdpIngressPort(port) catch |err| return @intFromEnum(zabi.Error.fromZigError(err));
            context.removeUdpPort(port);
        }
        zig_api.close(conn_id) catch |err| return @intFromEnum(zabi.Error.fromZigError(err));
        removeUdpShardRegistration(caller, conn_id);
    } else {
        _ = zig_api.close(conn_id) catch |err| {
            status = @intFromEnum(zabi.Error.fromZigError(err));
        };
    }
    pipeline.incCtrlCloseProcessed();
    return status;
}

fn removeUdpShardRegistration(caller: *App, shard_handle: u64) void {
    _ = caller.removeRuntimeConn(shard_handle);
    app_registry.registry.global_apps_lock.lock();
    if (app_registry.registry.global_listeners.get(shard_handle)) |owner| {
        if (owner == caller) _ = app_registry.registry.global_listeners.remove(shard_handle);
    }
    app_registry.registry.global_apps_lock.unlock();
    caller.removeListener(shard_handle);
}

/// 为下一条 UDS 记录预留完整批次的空间，满时让 socket 自身提供背压。
pub fn refreshUdsCloseReadInterest(app: *App) bool {
    const paused = app.deferred_uds_closes.len - app.deferred_uds_close_count < zabi.ipc.CLOSE_BATCH_MAX;
    if (paused != app.deferred_uds_read_paused) {
        app.deferred_uds_read_paused = paused;
        @import("epoll_register.zig").setClientInterestForApp(app, app.hasPendingAccepts());
    }
    return !paused;
}

/// 旧 UDS 客户端异步提交 close。成功响应表示请求已受理，
/// 在旧 TX 排空前保留连接和通知 fd。
pub fn drainDeferredUdsCloses(worker_id: u16, app: *App) void {
    if (app.deferred_uds_close_count == 0) return;
    if (!tx_drain.legacyTxDrainedForClose(app)) {
        state.noteAppTxReady(app);
        return;
    }
    const limit = @min(app.deferred_uds_close_count, zabi.ipc.CLOSE_BATCH_MAX);
    for (app.deferred_uds_closes[0..limit]) |conn_id| {
        _ = processConnCloseInternal(worker_id, -1, conn_id, app, false);
    }
    const remaining = app.deferred_uds_closes[limit..app.deferred_uds_close_count];
    std.mem.copyForwards(u64, app.deferred_uds_closes[0..remaining.len], remaining);
    app.deferred_uds_close_count = remaining.len;
    _ = refreshUdsCloseReadInterest(app);
}

pub fn handleCloseConn(worker_id: u16, fd: i32, req: CloseConnReq) !void {
    // P2-OPT: 使用 fd→app 直接映射，无锁查找。
    const app_opt_close = state.findAppByFdOnWorker(worker_id, fd);
    const status = processConnClose(worker_id, fd, req.conn_id, app_opt_close);

    var resp = CloseConnResp{ .status = status };
    _ = io.writeIpcResponseToAppOrFd(app_opt_close, fd, .close_conn, @ptrCast(&resp), @sizeOf(CloseConnResp)) catch {
        swallowed.note(.ipc_best_effort);
    };
}

/// 批量断连。单条 IPC 携带最多 CLOSE_BATCH_MAX 个（P0-PERF 2026-09-08）
/// conn_id（旧接口 close_conn=5 保留作为向后兼容 fallback），替代 FIN 洪峰
/// 下逐连接 close_conn 的 N 次 sendmsg + N 次 UDS 往返，根除 UDS 拥塞。
/// 处理完批内全部连接后单次写回 CloseBatchResp。
pub fn handleCloseConnBatch(worker_id: u16, fd: i32, req: CloseBatchReq) !void {
    const app_opt_close = state.findAppByFdOnWorker(worker_id, fd);
    var resp = processCloseBatch(worker_id, fd, req, app_opt_close);
    _ = io.writeIpcResponseToAppOrFd(app_opt_close, fd, .close_conn_batch, @ptrCast(&resp), @sizeOf(CloseBatchResp)) catch {
        swallowed.note(.ipc_best_effort);
    };
}

fn processCloseBatch(worker_id: u16, fd: i32, req: CloseBatchReq, app_opt_close: ?*App) CloseBatchResp {
    if (app_opt_close == null) return .{ .status = @intFromEnum(zabi.Error.INVALID), .closed_count = 0 };
    const count: usize = @min(@as(usize, req.count), zabi.ipc.CLOSE_BATCH_MAX);
    var drained = false;
    var closed_count: u32 = 0;
    var status: i32 = @intFromEnum(zabi.Error.SUCCESS);
    for (req.conn_ids[0..count]) |conn_id| {
        const result = processConnCloseAuthorized(worker_id, fd, conn_id, app_opt_close, true, &drained);
        if (result == @intFromEnum(zabi.Error.SUCCESS)) {
            closed_count += 1;
        } else if (status == @intFromEnum(zabi.Error.SUCCESS)) {
            status = result;
        }
    }
    return .{ .status = status, .closed_count = closed_count };
}

fn closeTestApp(id: u32) App {
    return .{
        .app_id = id,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = .empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = undefined,
    };
}

fn deinitCloseTestApp(app: *App) void {
    app.conns.deinit(std.heap.c_allocator);
    app.conn_indices.deinit(std.heap.c_allocator);
    app.runtime_conn_rx_eventfds.deinit();
    app.runtime_conn_tx_eventfds.deinit();
    app.listeners.deinit();
}

test "close_conn: UDS close rejects foreign physical owner without detaching its resources" {
    var owner = closeTestApp(12001);
    defer deinitCloseTestApp(&owner);
    var attacker = closeTestApp(12002);
    defer deinitCloseTestApp(&attacker);
    const handle = Handle.encode(.conn, 31, 0);
    owner.addConn(handle);
    conn_state.tables.conn_apps[0][31] = &owner;
    defer conn_state.tables.conn_apps[0][31] = null;
    const result = processConnCloseInternal(state.UDS_WORKER_COUNT, -1, handle, &attacker, false);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), result);
    try std.testing.expect(conn_state.tables.conn_apps[0][31] == &owner);
    try std.testing.expect(owner.conn_indices.contains(handle));
}

test "close_conn: UDS close rejects unregistered caller before touching physical ownership" {
    var owner = closeTestApp(12003);
    defer deinitCloseTestApp(&owner);
    const handle = Handle.encode(.conn, 32, 0);
    owner.addConn(handle);
    conn_state.tables.conn_apps[0][32] = &owner;
    defer conn_state.tables.conn_apps[0][32] = null;
    const result = processConnCloseInternal(state.UDS_WORKER_COUNT, -1, handle, null, false);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), result);
    try std.testing.expect(conn_state.tables.conn_apps[0][32] == &owner);
}

test "close_conn: UDS close permits owner once and preserves shared App eventfds" {
    var owner = closeTestApp(12004);
    defer deinitCloseTestApp(&owner);
    const raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(raw));
    const efd: i32 = @intCast(raw);
    defer _ = std.os.linux.close(efd);
    owner.rx_efd = efd;
    owner.tx_efd = efd;
    const handle = try zig_api.udpOpen(28914);
    const shard = Handle.decodeShard(handle);
    const local = Handle.decodeLocalId(handle);
    @import("conn_install.zig").installConnAppState(&owner, handle, efd, efd);
    defer {
        conn_state.tables.conn_apps[shard][local] = null;
        conn_state.tables.conn_rx_eventfds[shard][local] = -1;
        conn_state.tables.conn_tx_eventfds[shard][local] = -1;
    }
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, handle, &owner, false));
    try std.testing.expect(conn_state.tables.conn_apps[shard][local] == null);
    try std.testing.expect(!owner.conn_indices.contains(handle));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, handle, &owner, false));
    var value: u64 = 1;
    try std.testing.expectEqual(@as(usize, 8), std.os.linux.write(efd, std.mem.asBytes(&value), 8));
}

test "close_conn: UDS close rejects foreign opaque listener and conn with intact binding" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    const registered = try probe.registerApp(1005);
    const listener = try registered.context.stack_runtime.listen(28915);
    const conn = try registered.context.stack_runtime.openUdp(28916);
    var attacker = closeTestApp(12006);
    defer deinitCloseTestApp(&attacker);
    for ([_]u64{ listener, conn }) |handle| {
        try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, handle, &attacker, false));
        try std.testing.expect(app_handle_mod.global().resolve(handle) != null);
    }
    try std.testing.expectEqual(@as(?u16, 28915), registered.context.stack_runtime.listenerPort(listener));
    try std.testing.expectEqual(@as(?u16, 28916), registered.context.stack_runtime.udpPort(conn));
}

test "close_conn: delayed close after terminal publication preserves reused session slot" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    const registered = try probe.registerApp(1006);
    probe.stopWorkerForTest(registered);

    var owner = closeTestApp(12009);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const raw_fd = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(raw_fd));
    const shared_fd: i32 = @intCast(raw_fd);
    defer _ = std.os.linux.close(shared_fd);
    owner.rx_efd = shared_fd;
    owner.tx_efd = shared_fd;

    const runtime = registered.context.stack_runtime;
    runtime.setReclaimConnCallback(@import("server.zig").reclaimAppRuntimeConn, @ptrCast(&owner));
    defer runtime.setReclaimConnCallback(ignoreTestReclaim, null);
    const sessions = runtime.sessionTable();
    const worker: u16 = @intCast(registered.handle.slot);
    const old_slot = try sessions.createConn(1, worker);
    const old_handle = try runtime.protocol.opaqueObject(.conn, old_slot);
    owner.addRuntimeConn(old_handle, shared_fd, shared_fd);
    (sessions.getConn(old_slot) orelse return error.TestUnexpectedResult).markClosed();
    registered.context.finalizeTerminalDescriptor(old_handle);
    try std.testing.expectEqual(zig_api.HandleClass.stale_opaque, zig_api.classifyHandle(old_handle));
    try std.testing.expect(!owner.conn_indices.contains(old_handle));

    const new_slot = try sessions.createConn(2, worker);
    try std.testing.expectEqual(old_slot, new_slot);
    const new_handle = try runtime.protocol.opaqueObject(.conn, new_slot);
    try std.testing.expect(new_handle != old_handle);
    owner.addRuntimeConn(new_handle, shared_fd, shared_fd);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), processConnClose(0, -1, old_handle, &owner));
    try std.testing.expect(sessions.getConn(new_slot) != null);
    try std.testing.expectEqual(@as(?i32, shared_fd), owner.runtimeRxEventFd(new_handle));
    try std.testing.expect(owner.conn_indices.contains(new_handle));
    const value: u64 = 1;
    try std.testing.expectEqual(@as(usize, @sizeOf(u64)), std.os.linux.write(shared_fd, std.mem.asBytes(&value), @sizeOf(u64)));
}

fn ignoreTestReclaim(_: ?*anyopaque, _: u64) void {}

test "close_conn: legacy UDS fallback retains authorized close while TX is pending" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    const registered = try probe.registerApp(1014);
    const conn = try fixture.createAppConnectedConn(&probe, registered, 0xc000020a, 43123);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [128]u8 = undefined;
    const path = try std.fmt.bufPrintZ(&path_buffer, ".zig-cache/tmp/{s}/deferred-close", .{tmp.sub_path});
    var owner = try fixture.makeUdsTestAppAt(path);
    defer owner.deinit();
    defer state.pruneStoppedTxSchedules();
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    owner.addRuntimeConn(conn, -1, -1);

    var request: CloseBatchReq = std.mem.zeroes(CloseBatchReq);
    request.count = 2;
    request.conn_ids[0] = conn;
    request.conn_ids[1] = conn;
    try std.testing.expect(owner.shm_pool.txPush(.{ .conn_id = conn, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }));
    {
        try std.testing.expect(owner.tx_drain_lock.tryLock());
        defer owner.tx_drain_lock.unlock();
        const response = processCloseBatch(0, 1, request, &owner);
        try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), response.status);
        try std.testing.expectEqual(@as(usize, 1), owner.deferred_uds_close_count);
        drainDeferredUdsCloses(0, &owner);
        try std.testing.expectEqual(@as(usize, 1), owner.deferred_uds_close_count);
        try std.testing.expect(owner.conn_indices.contains(conn));
    }
    drainDeferredUdsCloses(0, &owner);
    try std.testing.expectEqual(@as(usize, 1), owner.deferred_uds_close_count);
    var desc: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(owner.shm_pool.txPop(&desc));
    drainDeferredUdsCloses(0, &owner);
    try std.testing.expectEqual(@as(usize, 0), owner.deferred_uds_close_count);
    try std.testing.expect(!owner.conn_indices.contains(conn));
    owner.app_context = null;
}

test "close_conn: UDS close batch rejects foreign items and keeps partial success" {
    var owner = closeTestApp(12007);
    defer deinitCloseTestApp(&owner);
    defer state.pruneStoppedTxSchedules();
    var foreign = closeTestApp(12008);
    defer deinitCloseTestApp(&foreign);
    const path = "/dev/shm/zlstack-close-batch-owner-test";
    _ = std.os.linux.unlink(path);
    owner.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    owner.has_shm_pool = true;
    defer {
        owner.shm_pool.unlink();
        owner.shm_pool.close();
    }
    const handle = try zig_api.udpOpen(28917);
    @import("conn_install.zig").installConnAppState(&owner, handle, -1, -1);
    const other = Handle.encode(.conn, 33, 0);
    conn_state.tables.conn_apps[0][33] = &foreign;
    defer conn_state.tables.conn_apps[0][33] = null;
    var req: CloseBatchReq = std.mem.zeroes(CloseBatchReq);
    req.count = 3;
    req.conn_ids[0] = other;
    req.conn_ids[1] = handle;
    req.conn_ids[2] = handle;
    const before = state_obs.counters.tx_flush_calls.load(.monotonic);
    const response = processCloseBatch(state.UDS_WORKER_COUNT, -1, req, &owner);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), response.status);
    try std.testing.expectEqual(@as(u32, 1), response.closed_count);
    try std.testing.expect(conn_state.tables.conn_apps[0][33] == &foreign);
    try std.testing.expectEqual(before + 1, state_obs.counters.tx_flush_calls.load(.monotonic));
    const unregistered = processCloseBatch(state.UDS_WORKER_COUNT, -1, req, null);
    try std.testing.expectEqual(@as(u32, 0), unregistered.closed_count);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), unregistered.status);
}

test "close_conn: UDS close accepts opaque owner and rejects encoded legacy aliases" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    const registered = try probe.registerApp(1006);
    const bound = try probe.bindPort(registered, 28918);
    var owner = closeTestApp(1006);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const conn = try registered.context.stack_runtime.openUdp(28919);
    const binding = app_handle_mod.global().resolve(conn).?;
    const legacy = Handle.encode(.conn, binding.local_id, @intCast(registered.handle.slot));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, legacy, &owner, false));
    try std.testing.expectEqual(@as(?u16, 28919), registered.context.stack_runtime.udpPort(conn));
    try std.testing.expect(!registered.context.stack_runtime.connIsClosed(conn));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, conn, &owner, false));
    try std.testing.expect(registered.context.stack_runtime.connIsClosed(conn));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, bound.listener, &owner, false));
    try std.testing.expect(registered.context.stack_runtime.listenerPort(bound.listener) == null);
    try std.testing.expect(probe.manager.getAppContextForPort(28918) == null);
}

test "close_conn: UDP owner close reclaims every shard and permits rebind" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    cfg_injection.getMut().app_shard_count = 3;
    const registered = try probe.registerApp(1012);
    var owner = closeTestApp(1012);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const runtime = registered.context.stack_runtime;
    const first = try runtime.openUdp(28922);
    var storage: [3]u64 = undefined;
    const handles = (try runtime.copyUdpShardHandles(28922, &storage)) orelse return error.TestUnexpectedResult;
    for (handles) |handle| owner.addRuntimeConn(handle, -1, -1);
    try runtime.close(handles[1]);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false));
    for (handles, 0..) |handle, i| {
        try std.testing.expect(runtime.app_shards[i].protocol.connIsClosed(handle));
        try std.testing.expect(owner.runtimeRxEventFd(handle) == null);
    }
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false));
    const second = try runtime.openUdp(28922);
    try std.testing.expect(first != second);
}

test "close_conn: UDP secondary close failure retains primary for retry" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    cfg_injection.getMut().app_shard_count = 3;
    const registered = try probe.registerApp(1013);
    _ = try probe.bindPort(registered, 28924);
    const router = probe.router orelse return error.TestUnexpectedResult;
    const key = @import("../../runtime/datapath/ingress_router.zig").ListenerKey.udp(28923);
    try router.bindListener(key, registered.handle);
    defer router.unbindListener(key, registered.handle) catch |err| {
        std.log.warn("test UDP router cleanup failed: {any}", .{err});
    };
    var owner = closeTestApp(1013);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const runtime = registered.context.stack_runtime;
    const first = try runtime.openUdp(28923);
    var storage: [3]u64 = undefined;
    const handles = (try runtime.copyUdpShardHandles(28923, &storage)) orelse return error.TestUnexpectedResult;
    for (handles) |handle| owner.addRuntimeConn(handle, -1, -1);
    // 禁用一个次级命令通道以注入 close 失败。
    runtime.app_shards[2].protocol.disableProtocolCommandLane();
    const failed = processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false);
    runtime.app_shards[2].protocol.enableProtocolCommandLane();
    try std.testing.expect(failed != @intFromEnum(zabi.Error.SUCCESS));
    try std.testing.expect(!runtime.app_shards[0].protocol.connIsClosed(first));
    try std.testing.expect((router.lookupListener(key) orelse return error.TestUnexpectedResult).same(registered.handle));
    try std.testing.expect(runtime.app_shards[1].protocol.connIsClosed(handles[1]));
    try std.testing.expect(owner.runtimeRxEventFd(handles[1]) == null);
    try std.testing.expect(owner.runtimeRxEventFd(first) != null);
    try std.testing.expect(owner.runtimeRxEventFd(handles[2]) != null);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false));
    for (handles, 0..) |handle, index| try std.testing.expect(runtime.app_shards[index].protocol.connIsClosed(handle));
    try std.testing.expect(router.lookupListener(key) == null);
    const second = try runtime.openUdp(28923);
    try std.testing.expect(first != second);
}

test "close_conn: UDP close waits for in-flight delivery" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    const registered = try probe.registerApp(1017);
    _ = try probe.bindPort(registered, 28932);
    const router = probe.router orelse return error.TestUnexpectedResult;
    try router.bindExclusiveUdpListener(28930, registered.handle);
    var owner = closeTestApp(1017);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const handle = try registered.context.stack_runtime.openUdp(28930);
    owner.addRuntimeConn(handle, -1, -1);
    const gate = &registered.context.udp_delivery_gate;
    try std.testing.expect(gate.tryEnter());
    const CloseThread = struct {
        app: *App,
        conn: u64,
        result: std.atomic.Value(i32) = .init(12345),
        fn run(self: *@This()) void {
            self.result.store(processConnCloseInternal(state.UDS_WORKER_COUNT, -1, self.conn, self.app, false), .release);
        }
    };
    var closer = CloseThread{ .app = &owner, .conn = handle };
    const thread = try std.Thread.spawn(.{}, CloseThread.run, .{&closer});
    var blocked = false;
    var spins: usize = 0;
    while (spins < 10_000_000 and closer.result.load(.acquire) == 12345) : (spins += 1) {
        if (!gate.tryEnter()) {
            blocked = true;
            break;
        }
        gate.leave();
        std.atomic.spinLoopHint();
    }
    const early = closer.result.load(.acquire);
    gate.leave();
    thread.join();
    try std.testing.expect(blocked);
    try std.testing.expectEqual(@as(i32, 12345), early);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), closer.result.load(.acquire));
    try std.testing.expect(registered.context.stack_runtime.connIsClosed(handle));
}

test "close_conn: UDP primary close failure permits route cleanup retry" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    cfg_injection.getMut().app_shard_count = 3;
    const registered = try probe.registerApp(1014);
    _ = try probe.bindPort(registered, 28926);
    const router = probe.router orelse return error.TestUnexpectedResult;
    const key = @import("../../runtime/datapath/ingress_router.zig").ListenerKey.udp(28925);
    try router.bindListener(key, registered.handle);
    defer router.unbindListener(key, registered.handle) catch |err| {
        std.log.warn("test UDP router cleanup failed: {any}", .{err});
    };
    var owner = closeTestApp(1014);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const runtime = registered.context.stack_runtime;
    const first = try runtime.openUdp(28925);
    var storage: [3]u64 = undefined;
    const handles = (try runtime.copyUdpShardHandles(28925, &storage)) orelse return error.TestUnexpectedResult;
    for (handles) |handle| owner.addRuntimeConn(handle, -1, -1);
    try registered.context.addUdpPort(28925);
    runtime.app_shards[0].protocol.disableProtocolCommandLane();
    const failed = processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false);
    runtime.app_shards[0].protocol.enableProtocolCommandLane();
    try std.testing.expect(failed != @intFromEnum(zabi.Error.SUCCESS));
    try std.testing.expect(!runtime.app_shards[0].protocol.connIsClosed(first));
    try std.testing.expect(owner.runtimeRxEventFd(first) != null);
    try std.testing.expect(router.lookupListener(key) == null);
    try std.testing.expect(!registered.context.hasUdpPort(28925));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false));
    try std.testing.expect(try runtime.openUdp(28925) != first);
}

test "close_conn: UDP foreign route failure preserves primary for retry" {
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    cfg_injection.getMut().app_shard_count = 2;
    const registered = try probe.registerApp(1015);
    const other = try probe.registerApp(1016);
    _ = try probe.bindPort(registered, 28928);
    const router = probe.router orelse return error.TestUnexpectedResult;
    try router.registerRuntime(other.handle, 0);
    const key = @import("../../runtime/datapath/ingress_router.zig").ListenerKey.udp(28927);
    try router.bindListener(key, other.handle);
    defer router.unbindListener(key, registered.handle) catch |err| {
        std.log.warn("test UDP router cleanup failed: {any}", .{err});
    };
    var owner = closeTestApp(1015);
    defer deinitCloseTestApp(&owner);
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    const runtime = registered.context.stack_runtime;
    const first = try runtime.openUdp(28927);
    var storage: [2]u64 = undefined;
    const handles = (try runtime.copyUdpShardHandles(28927, &storage)) orelse return error.TestUnexpectedResult;
    for (handles) |handle| owner.addRuntimeConn(handle, -1, -1);
    try registered.context.addUdpPort(28927);
    const failed = processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false);
    try std.testing.expect(failed != @intFromEnum(zabi.Error.SUCCESS));
    try std.testing.expect(!runtime.app_shards[0].protocol.connIsClosed(first));
    try std.testing.expect(registered.context.hasUdpPort(28927));
    try std.testing.expect((router.lookupListener(key) orelse return error.TestUnexpectedResult).same(other.handle));
    try router.unbindListener(key, other.handle);
    try router.bindListener(key, registered.handle);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false));
    try std.testing.expect(!registered.context.hasUdpPort(28927));
    try std.testing.expect(try runtime.openUdp(28927) != first);
}
