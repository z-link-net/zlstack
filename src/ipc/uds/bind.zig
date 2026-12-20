//! UDS listener 绑定与解绑：发布 AppRuntime listener 及兼容投影。
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const zabi = @import("zlstack_abi");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const app_registry = @import("app_registry.zig");
const io = @import("io.zig");
const App = @import("app.zig").App;
const Handle = zabi.Handle;
const util = @import("util.zig");
const ingress_router_mod = @import("../../runtime/datapath/ingress_router.zig");
const swallowed = @import("../../common/swallowed.zig");

/// 数据面就绪后回填直接 UMEM 借出几何。
/// register 阶段 UMEM 尚未分配（IO worker 惰性 setupXskRings），只能发布占位；
/// bind 成功且 waitForDataPlaneReady 完成后，把 queue-0 真实借出池几何写入
/// App 的 SHM 头部并重建空闲栈。App 在首个 sendLent 时读取（连接建立前
/// 不会调用，因此无窗口问题）。
/// 多 App 隔离模型：支持 MAX_APPS (16) 个独立 App 分片隔离；每个活跃 App 由位图分配器
/// 保证独占 app_id，获得独立不重叠的 UMEM lend 区间 (per_app_count = count / 16)，杜绝跨 App 冲突。
pub fn publishLendGeometry(app: *App) void {
    app.lend_geometry_mutex.lock();
    defer app.lend_geometry_mutex.unlock();
    // 后续 bind 绝不能重建包含活跃借出的栈。
    if (app.lend_geometry_published) return;
    const af_xdp = @import("../../backend/af_xdp/main.zig");
    const queue_count = bootstrap.config().af_xdp_queue_count;
    const lend_queue = bootstrap.config().af_xdp_queue;
    const base = af_xdp.getLendChunkBase(lend_queue);
    const count = af_xdp.getLendChunkCount(lend_queue);
    const umem_size = af_xdp.getUmemSize(lend_queue) orelse 0;
    const pool = &app.shm_pool;
    pool.header.umem_size = umem_size;
    pool.header.umem_chunk_size = @intCast(@import("../../backend/af_xdp/umem.zig").UMEM_CHUNK_SIZE);
    const app_slots: u32 = state.MAX_APPS;
    const app_idx: u32 = if (app.app_id > 0) (app.app_id - 1) % app_slots else 0;

    const per_app_count = count / app_slots;
    const app_base = base + app_idx * per_app_count;
    pool.header.lend_chunk_base = app_base;
    pool.header.lend_chunk_count = per_app_count;

    const actual_queues = @min(queue_count, zabi.shm_pool.MAX_AF_XDP_QUEUES);
    pool.header.lend_queue_count = actual_queues;
    var q: u32 = 0;
    while (q < actual_queues) : (q += 1) {
        const physical_queue = @import("../../backend/af_xdp/lend_queue.zig").physical(lend_queue, actual_queues, q) orelse continue;
        const q_base = af_xdp.getLendChunkBase(physical_queue);
        const q_count = af_xdp.getLendChunkCount(physical_queue);
        const q_per_app = q_count / app_slots;
        const q_app_base = q_base + app_idx * q_per_app;
        pool.header.lend_queues[q] = .{
            .chunk_base = q_app_base,
            .chunk_count = q_per_app,
            .free_head = std.atomic.Value(u64).init(zabi.shm_pool.INVALID_LENT_CHUNK),
        };
    }
    pool.lendInitStack();
    // 数据面尚未就绪时，让空几何保持可重试。
    app.lend_geometry_published = umem_size != 0 and per_app_count != 0 and actual_queues != 0;

    // Phase 8 / Task 12.2: 初始模式发布（auto且有可用池时激活zero_copy，否则保守copy）
    if (af_xdp.getLendArbiter(lend_queue)) |arb| {
        arb.evaluateAndPublish(pool.header);
    } else {
        const is_active = bootstrap.config().tx_zero_copy_mode == .auto;
        const initial_mode: zabi.shm_pool.LendTxMode = if (is_active and pool.header.lend_chunk_count > 0) .zero_copy else .copy;
        pool.header.lend_tx_mode.store(@intFromEnum(initial_mode), .release);
    }

    std.log.info("bind: published lend geometry app_id={} app_idx={} queues={} queue0_base={} queue0_count={} umem_size={} mode={}", .{
        app.app_id, app_idx, actual_queues, app_base, per_app_count, umem_size, pool.header.lend_tx_mode.load(.acquire),
    });
}

test "bind: repeated geometry publication preserves outstanding lend" {
    const header = try std.testing.allocator.create(zabi.shm_pool.ShmPoolHeader);
    defer std.testing.allocator.destroy(header);
    header.lend_queue_count = 1;
    header.lend_queues[0].chunk_base = 4096;
    header.lend_queues[0].chunk_count = 256;
    header.lend_queues[0].free_count = .init(255);
    header.lend_queues[0].free_head = .init(1234);
    var app: App = undefined;
    app.lend_geometry_mutex = .{};
    app.lend_geometry_published = true;
    app.shm_pool = undefined;
    app.shm_pool.header = header;
    publishLendGeometry(&app);
    try std.testing.expectEqual(@as(u32, 255), header.lend_queues[0].free_count.load(.acquire));
    try std.testing.expectEqual(@as(u64, 1234), header.lend_queues[0].free_head.load(.acquire));
}

const BindTransactionState = struct {
    created_listener: bool = false,
    router_runtime_added: bool = false,
    router_listener_added: bool = false,
    manager_port_projected: bool = false,
    global_listener_projected: bool = false,
    app_listener_projected: bool = false,
    ingress_ref_added: bool = false,
    app_ingress_retained: bool = false,
};

fn rollbackBindTransaction(
    app: *App,
    port: u16,
    listener_id: u64,
    router: ?*ingress_router_mod.IngressRouter,
    state_tx: *BindTransactionState,
) void {
    if (state_tx.ingress_ref_added) {
        zig_api.unregisterIngressPort(port) catch {
            swallowed.note(.ipc_best_effort);
        };
        state_tx.ingress_ref_added = false;
    }

    const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    if (state_tx.manager_port_projected) {
        if (app.app_runtime_handle) |handle| {
            manager.unbindPortForHandle(app.app_id, port, handle) catch {
                swallowed.note(.ipc_best_effort);
            };
        } else {
            manager.unbindPortForApp(app.app_id, port) catch {
                swallowed.note(.ipc_best_effort);
            };
        }
        state_tx.manager_port_projected = false;
    }
    if (state_tx.app_listener_projected) {
        app.removeListener(listener_id);
        state_tx.app_listener_projected = false;
    }
    if (state_tx.global_listener_projected) {
        app_registry.registry.global_apps_lock.lock();
        if (app_registry.registry.global_listeners.get(listener_id)) |owner| {
            if (owner == app) _ = app_registry.registry.global_listeners.remove(listener_id);
        }
        app_registry.registry.global_apps_lock.unlock();
        state_tx.global_listener_projected = false;
    }

    if (router) |route| {
        if (state_tx.router_listener_added) {
            route.unbindListener(.tcp(port), app.app_runtime_handle.?) catch {
                swallowed.note(.ipc_best_effort);
            };
            state_tx.router_listener_added = false;
        }
        if (state_tx.router_runtime_added) {
            route.unregisterRuntime(app.app_runtime_handle.?) catch {
                swallowed.note(.ipc_best_effort);
            };
            state_tx.router_runtime_added = false;
        }
    }
    if (state_tx.created_listener) {
        app.app_context.?.stack_runtime.closeListener(listener_id);
        state_tx.created_listener = false;
    }
    if (state_tx.app_ingress_retained) {
        app.app_context.?.releaseIngress();
        state_tx.app_ingress_retained = false;
    }
}

/// 将单个 AppRuntime listener 及所有兼容投影作为一次
/// 事务发布。每个副作用都有显式标志，使回滚只能
/// 撤销本次 bind 尝试创建的状态。
pub fn bindAppPortTransaction(app: *App, port: u16) !u64 {
    const context = app.app_context orelse return error.AppRuntimeUnavailable;
    const handle = app.app_runtime_handle orelse return error.AppRuntimeUnavailable;
    if (!context.stack_runtime.protocol.identity().same(handle)) return error.IdentityMismatch;
    if (!context.retainIngress()) return error.AppRuntimeUnavailable;

    var state_tx = BindTransactionState{ .app_ingress_retained = true };
    var listener_id: u64 = Handle.INVALID;
    errdefer rollbackBindTransaction(app, port, listener_id, util.routerForApp(app), &state_tx);

    // 在启动全局 IO plane 之前解析每个兼容投影。
    // 被拒绝的 bind 不得创建 worker 或暴露瞬时
    // 路由，即使冲突属于另一个 App。
    app_registry.registry.global_apps_lock.lock();
    const port_conflict = isPortBoundByOtherApp(port, app.socket_fd);
    app_registry.registry.global_apps_lock.unlock();
    if (port_conflict) return error.AddressInUse;

    // AppProtocolRuntime.listen 是幂等的并返回已有句柄；
    // 该行为对 bind 事务不安全，因此在调用前拒绝
    // 重复。已有 listener 绝不会被回滚关闭。
    if (context.stack_runtime.ownsListenerPort(port)) return error.AddressInUse;
    listener_id = try context.stack_runtime.listenExclusive(port);
    state_tx.created_listener = true;

    // 只有成功的冲突检查与 listener 创建才到达
    // 此处。IoManager 串行化并发调用方并拥有唯一的
    // 全局 IoPlane；后续路由/投影失败留给 stopIfIdle()。
    const io_manager = @import("../../runtime/core/init.zig").io_manager.getIoManager();
    try io_manager.startIfNeeded();
    // 绑定是生命周期操作。plane 存在后，在暴露其路由前
    // 发布 AppRuntime 到 QueueOwner 的值能力；
    // submitTypedRxItem 绝不能按包创建该绑定。
    try io_manager.bindAppRuntime(context.stack_runtime);

    const router = util.routerForApp(app) orelse return error.AppRuntimeUnavailable;
    state_tx.router_runtime_added = !router.hasRuntime(handle);
    try router.registerRuntime(handle, 0);
    try router.bindListener(.tcp(port), handle);
    state_tx.router_listener_added = true;

    const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    try manager.projectPortForHandle(app.app_id, port, handle);
    state_tx.manager_port_projected = true;

    const shard_handles: []const u64 = if (context.stack_runtime.getListenerShardHandles(port)) |handles| handles else &[_]u64{listener_id};

    app_registry.registry.global_apps_lock.lock();
    for (shard_handles) |sh_id| {
        if (app_registry.registry.global_listeners.get(sh_id)) |owner| {
            if (owner != app) {
                app_registry.registry.global_apps_lock.unlock();
                return error.AddressInUse;
            }
        } else {
            app_registry.registry.global_listeners.put(sh_id, app) catch |err| {
                app_registry.registry.global_apps_lock.unlock();
                return err;
            };
        }
        app.addListener(sh_id) catch |err| {
            app_registry.registry.global_apps_lock.unlock();
            return err;
        };
    }
    state_tx.app_listener_projected = true;
    state_tx.global_listener_projected = true;
    app_registry.registry.global_apps_lock.unlock();
    zig_api.registerIngressPort(port) catch |err| return err;
    state_tx.ingress_ref_added = true;
    // 数据面已就绪（registerIngressPort 内含 waitForDataPlaneReady），
    // 回填 queue-0 UMEM 借出几何（chunk base/count/umem 大小）到 App SHM 头部。
    publishLendGeometry(app);
    context.releaseIngress();
    state_tx.app_ingress_retained = false;
    std.log.warn("LISTENER_LIFECYCLE|event=create|app_id={}|port={}|id={}|slot={}|generation={}|uds_worker={}|client_worker={}|listener_count={}", .{
        app.app_id,
        port,
        listener_id,
        handle.slot,
        handle.generation,
        app.uds_worker_id,
        app.client_worker_id,
        app.listenerCount(),
    });
    return listener_id;
}

pub fn closeAppListenerTransaction(app: *App, listener_id: u64, port: u16) !void {
    const handle = app.app_runtime_handle orelse return error.AppRuntimeUnavailable;
    const router = util.routerForApp(app) orelse return error.AppRuntimeUnavailable;

    // 在销毁携带完整代际感知身份的对象之前撤销
    // 权威 listener。现有 flow 条目
    // 不受 unbindListener 影响，因此保留已建立的亲和性。
    try router.unbindListener(.tcp(port), handle);

    const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    manager.unbindPortForHandle(app.app_id, port, handle) catch |err| switch (err) {
        error.NotOwner => {},
        else => return err,
    };

    const shard_handles: []const u64 = if (app.app_context) |ctx|
        (if (ctx.stack_runtime.getListenerShardHandles(port)) |handles| handles else &[_]u64{listener_id})
    else
        &[_]u64{listener_id};

    app_registry.registry.global_apps_lock.lock();
    for (shard_handles) |sh_id| {
        if (app_registry.registry.global_listeners.get(sh_id)) |owner| {
            if (owner == app) _ = app_registry.registry.global_listeners.remove(sh_id);
        }
        app.removeListener(sh_id);
    }
    app_registry.registry.global_apps_lock.unlock();

    try zig_api.close(listener_id);
    try zig_api.unregisterIngressPort(port);
    std.log.warn("LISTENER_LIFECYCLE|event=destroy|app_id={}|port={}|id={}|slot={}|generation={}|listener_count={}", .{
        app.app_id, port, listener_id, handle.slot, handle.generation, app.listenerCount(),
    });
}

pub fn isPortBoundByOtherApp(port: u16, current_fd: i32) bool {
    if (bootstrap.config().so_reuseport) return false;

    const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    const manager_owner = manager.getAppContextForPort(port);
    const current_app = util.findAppByFd(current_fd);
    if (manager_owner) |owner_ctx| {
        if (current_app == null or current_app.?.app_context != owner_ctx) return true;
    }

    var it = app_registry.registry.global_listeners.iterator();
    while (it.next()) |entry| {
        const lid = entry.key_ptr.*;
        const app = entry.value_ptr.*;
        if (app.socket_fd == current_fd) continue;

        const handle_class = zig_api.classifyHandle(lid);
        if (handle_class == .active_app or handle_class == .legacy_app) {
            if (app.app_context) |ctx| {
                if (ctx.stack_runtime.listenerPort(lid)) |listener_port| {
                    if (listener_port == port) return true;
                }
            }
            continue;
        }
        if (handle_class != .legacy_physical) continue;
        const shard_idx = Handle.decodeShard(lid);
        const local_id = Handle.decodeLocalId(lid);
        const rt = zig_api.runtimeHandle();
        if (shard_idx < rt.shards.len) {
            if (rt.shards[shard_idx].sessionTable().getListener(local_id)) |listener| {
                if (listener.port == port) {
                    return true;
                }
            }
        }
    }
    return false;
}

pub fn handleBindPort(worker_id: u16, fd: i32, msg_type: zabi.ipc.IpcMsgType, req: zabi.ipc.BindPortReq) !void {
    var resp = zabi.ipc.BindPortResp{
        .status = @intFromEnum(zabi.Error.SUCCESS),
        .listener_id = Handle.INVALID,
    };
    const app_opt = state.findAppByFdOnWorker(worker_id, fd);
    if (app_opt == null) {
        resp.status = @intFromEnum(zabi.Error.INVALID);
    } else {
        const listener_id = bindAppPortTransaction(app_opt.?, req.port) catch |err| blk: {
            resp.status = @intFromEnum(zabi.Error.fromZigError(err));
            break :blk Handle.INVALID;
        };
        if (listener_id != Handle.INVALID) resp.listener_id = listener_id;
    }
    try io.writeIpcResponseToAppOrFd(app_opt, fd, msg_type, @ptrCast(&resp), @sizeOf(zabi.ipc.BindPortResp));
}

pub fn handleBindUdpPort(worker_id: u16, fd: i32, req: zabi.ipc.BindPortReq) !void {
    var resp = zabi.ipc.BindPortResp{ .status = @intFromEnum(zabi.Error.SUCCESS), .listener_id = Handle.INVALID };
    const app_opt = state.retainAppByFdOnWorker(worker_id, fd);
    defer if (app_opt) |app| app.releaseProducer();
    if (app_opt) |app| {
        if (app.udp_ownership_mapping != null and !app.udp_ownership_active.load(.acquire)) {
            std.log.warn("[BIND_UDP_FAIL] app_id={} ownership mapping exists but NOT active", .{app.app_id});
            resp.status = @intFromEnum(zabi.Error.INVALID);
            try io.writeIpcResponseToAppOrFd(app, fd, .bind_udp_port, @ptrCast(&resp), @sizeOf(zabi.ipc.BindPortResp));
            return;
        }
        const bind_res = bindUdpApp(app, req.port);

        if (bind_res) |id| {
            std.log.debug("[BIND_UDP_DBG] handleBindUdpPort worker={} fd={} port={} SUCCESS id={}", .{ worker_id, fd, req.port, id });
            publishLendGeometry(app);
            resp.listener_id = id;
        } else |err| {
            std.log.warn("[BIND_UDP_FAIL] bindUdpApp failed: {any}", .{err});
            resp.status = @intFromEnum(zabi.Error.fromZigError(err));
        }
    } else {
        std.log.warn("[BIND_UDP_FAIL] retainAppByFdOnWorker returned null for worker={} fd={}", .{ worker_id, fd });
        resp.status = @intFromEnum(zabi.Error.INVALID);
    }
    try io.writeIpcResponseToAppOrFd(app_opt, fd, .bind_udp_port, @ptrCast(&resp), @sizeOf(zabi.ipc.BindPortResp));
}

const EPHEMERAL_FIRST: u16 = 49152;
const EPHEMERAL_COUNT: u32 = 16384;
const EPHEMERAL_BIND_ATTEMPTS: usize = 128;

fn randomEphemeralStart() !u16 {
    var bytes: [2]u8 = undefined;
    var offset: usize = 0;
    while (offset < bytes.len) {
        // GRND_NONBLOCK：失败是显式的；绝不使用可预测的回退。
        const rc = std.os.linux.getrandom(bytes[offset..].ptr, bytes.len - offset, 1);
        const signed: isize = @bitCast(rc);
        if (signed < 0) {
            if (-signed == @intFromEnum(std.os.linux.E.INTR)) continue;
            return error.RandomFailed;
        }
        if (signed == 0) return error.RandomFailed;
        offset += @intCast(signed);
    }
    return std.mem.readInt(u16, &bytes, .little) & @as(u16, EPHEMERAL_COUNT - 1);
}

pub fn handleBindUdpAuto(worker_id: u16, fd: i32, req: zabi.ipc.BindUdpAutoReq) !void {
    const app_opt = state.retainAppByFdOnWorker(worker_id, fd);
    defer if (app_opt) |app| app.releaseProducer();
    const app = app_opt orelse {
        const resp = zabi.ipc.BindUdpAutoResp{ .status = @intFromEnum(zabi.Error.INVALID) };
        try io.writeIpcResponseToAppOrFd(null, fd, .bind_udp_auto, @ptrCast(&resp), @sizeOf(zabi.ipc.BindUdpAutoResp));
        return;
    };
    if (req.version != 1) {
        const resp = zabi.ipc.BindUdpAutoResp{ .status = @intFromEnum(zabi.Error.INVALID) };
        try io.writeIpcResponseToAppOrFd(app, fd, .bind_udp_auto, @ptrCast(&resp), @sizeOf(zabi.ipc.BindUdpAutoResp));
        return;
    }
    if (app.udp_ownership_mapping != null and !app.udp_ownership_active.load(.acquire)) {
        const resp = zabi.ipc.BindUdpAutoResp{ .status = @intFromEnum(zabi.Error.INVALID) };
        try io.writeIpcResponseToAppOrFd(app, fd, .bind_udp_auto, @ptrCast(&resp), @sizeOf(zabi.ipc.BindUdpAutoResp));
        return;
    }
    const binding = bindUdpAuto(app) catch |err| {
        const resp = zabi.ipc.BindUdpAutoResp{ .status = @intFromEnum(zabi.Error.fromZigError(err)) };
        try io.writeIpcResponseToAppOrFd(app, fd, .bind_udp_auto, @ptrCast(&resp), @sizeOf(zabi.ipc.BindUdpAutoResp));
        return;
    };
    const resp = zabi.ipc.BindUdpAutoResp{
        .status = 0,
        .listener_id = binding.handle,
        .port = binding.port,
        .reserved = 0,
    };
    try io.writeIpcResponseToAppOrFd(app, fd, .bind_udp_auto, @ptrCast(&resp), @sizeOf(zabi.ipc.BindUdpAutoResp));
}

test "udp: automatic bind request validation" {
    var req = zabi.ipc.BindUdpAutoReq{ .version = 2 };
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), validateAutoBindReq(false, req));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), validateAutoBindReq(true, req));
    req.version = 1;
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), validateAutoBindReq(false, req));
    try std.testing.expectEqual(@as(i32, 0), validateAutoBindReq(true, req));
}

test "udp: automatic bind response releases the app reference" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    var app: App = undefined;
    app.socket_fd = pair.server;
    app.uds_worker_id = 0;
    app.producer_refs = .init(0);
    app.stopping = .init(false);
    app_registry.registry.global_apps_lock.lock();
    app_registry.registry.global_apps.append(std.heap.c_allocator, &app) catch |err| {
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        for (app_registry.registry.global_apps.items, 0..) |entry, index| {
            if (entry == &app) {
                _ = app_registry.registry.global_apps.swapRemove(index);
                break;
            }
        }
        app_registry.registry.global_apps_lock.unlock();
    }
    try handleBindUdpAuto(0, pair.server, .{ .version = 2 });
    const response = try fixture.receiveDaemonRecord(zabi.ipc.BindUdpAutoResp, pair.client, .bind_udp_auto);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), response.status);
    try std.testing.expectEqual(@as(u32, 0), app.producer_refs.load(.acquire));
    try std.testing.expect(app.beginStopping());
    try handleBindUdpAuto(0, pair.server, .{});
    const stopped = try fixture.receiveDaemonRecord(zabi.ipc.BindUdpAutoResp, pair.client, .bind_udp_auto);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), stopped.status);
    app.waitForProducers();
}

test "udp: bind auto and port fail closed when ownership prepared but not activated" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    var mapping = try zabi.udp_ownership.Mapping.create(16);
    defer mapping.deinit();

    var app: App = undefined;
    app.socket_fd = pair.server;
    app.uds_worker_id = 0;
    app.producer_refs = .init(0);
    app.stopping = .init(false);
    app.udp_ownership_mapping = mapping;
    app.udp_ownership_active = .init(false);

    app_registry.registry.global_apps_lock.lock();
    app_registry.registry.global_apps.append(std.heap.c_allocator, &app) catch |err| {
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        for (app_registry.registry.global_apps.items, 0..) |entry, index| {
            if (entry == &app) {
                _ = app_registry.registry.global_apps.swapRemove(index);
                break;
            }
        }
        app_registry.registry.global_apps_lock.unlock();
    }

    try handleBindUdpAuto(0, pair.server, .{ .version = 1 });
    const auto_resp = try fixture.receiveDaemonRecord(zabi.ipc.BindUdpAutoResp, pair.client, .bind_udp_auto);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), auto_resp.status);

    try handleBindUdpPort(0, pair.server, .{ .port = 8080 });
    const port_resp = try fixture.receiveDaemonRecord(zabi.ipc.BindPortResp, pair.client, .bind_udp_port);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), port_resp.status);
}

fn validateAutoBindReq(registered: bool, req: zabi.ipc.BindUdpAutoReq) i32 {
    if (!registered or req.version != 1) return @intFromEnum(zabi.Error.INVALID);
    return 0;
}

const AutoUdpBinding = struct { handle: u64, port: u16 };

fn bindUdpAuto(app: *App) !AutoUdpBinding {
    return bindUdpAutoWithStart(app, try randomEphemeralStart(), UdpIngressOps{});
}

fn bindUdpAutoWithStart(app: *App, start: u16, ingress: anytype) !AutoUdpBinding {
    if (!app.retainProducer()) return error.AppRuntimeUnavailable;
    defer app.releaseProducer();
    const context = app.app_context orelse return error.AppRuntimeUnavailable;
    if (!context.retainIngress()) return error.AppRuntimeUnavailable;
    defer context.releaseIngress();
    const io_manager = @import("../../runtime/core/init.zig").io_manager.getIoManager();
    try io_manager.startIfNeeded();
    try io_manager.bindAppRuntime(context.stack_runtime);
    const router = util.routerForApp(app) orelse return error.AppRuntimeUnavailable;
    const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    var attempts: usize = 0;
    for (0..EPHEMERAL_COUNT) |offset| {
        if (!context.is_running.load(.acquire)) return error.AppRuntimeUnavailable;
        const candidate: u16 = @intCast(@as(u32, EPHEMERAL_FIRST) + ((@as(u32, start) + @as(u32, @intCast(offset))) & (EPHEMERAL_COUNT - 1)));
        if (router.lookupListenerCount(.udp(candidate)) != 0 or manager.getAppContextForPort(candidate) != null) continue;
        if (attempts == EPHEMERAL_BIND_ATTEMPTS) return error.AddressInUse;
        attempts += 1;
        const handle = bindUdpAppWithIngress(app, candidate, ingress, true) catch |err| switch (err) {
            error.AddressInUse => continue,
            else => return err,
        };
        return .{ .handle = handle, .port = candidate };
    }
    return error.AddressInUse;
}

const UdpIngressOps = struct {
    fn register(_: @This(), port: u16) !void {
        try zig_api.registerUdpIngressPort(port);
    }

    fn unregister(_: @This(), port: u16) !void {
        try zig_api.unregisterUdpIngressPort(port);
    }
};

fn bindUdpApp(app: *App, port: u16) !u64 {
    return bindUdpAppWithIngress(app, port, UdpIngressOps{}, false);
}

fn bindUdpAppWithIngress(app: *App, port: u16, ingress: anytype, exclusive: bool) !u64 {
    return blk: {
        if (!app.retainProducer()) break :blk error.AppRuntimeUnavailable;
        defer app.releaseProducer();
        const context = app.app_context orelse break :blk error.AppRuntimeUnavailable;
        context.udp_control_lock.lock();
        defer context.udp_control_lock.unlock();
        if (!context.retainIngress()) break :blk error.AppRuntimeUnavailable;
        defer context.releaseIngress();
        if (context.hasUdpPort(port)) {
            if (exclusive) break :blk error.AddressInUse;
            const router = util.routerForApp(app) orelse break :blk error.AppRuntimeUnavailable;
            if (router.isListenerExclusive(.udp(port))) break :blk error.AddressInUse;
            break :blk try context.stack_runtime.existingUdp(port);
        }
        const storage = try std.heap.c_allocator.alloc(u64, context.stack_runtime.app_shards.len);
        defer std.heap.c_allocator.free(storage);
        const id = try context.stack_runtime.openUdp(port);
        const shard_handles = (try context.stack_runtime.copyUdpShardHandles(port, storage)) orelse break :blk error.AppRuntimeUnavailable;
        app.addRuntimeConn(id, -1, -1);
        {
            for (shard_handles) |sh_id| {
                if (sh_id != id) app.addRuntimeConn(sh_id, -1, -1);
            }
        }
        errdefer {
            for (shard_handles) |sh_id| {
                _ = app.removeRuntimeConn(sh_id);
                app_registry.registry.global_apps_lock.lock();
                if (app_registry.registry.global_listeners.get(sh_id)) |owner| {
                    if (owner == app) _ = app_registry.registry.global_listeners.remove(sh_id);
                }
                app_registry.registry.global_apps_lock.unlock();
                app.removeListener(sh_id);
                zig_api.close(sh_id) catch {
                    swallowed.note(.ipc_best_effort);
                };
            }
        }
        const io_manager = @import("../../runtime/core/init.zig").io_manager.getIoManager();
        try io_manager.startIfNeeded();
        try io_manager.bindAppRuntime(context.stack_runtime);

        const handle = app.app_runtime_handle orelse break :blk error.AppRuntimeUnavailable;
        const router = util.routerForApp(app) orelse break :blk error.AppRuntimeUnavailable;
        const had_runtime = router.hasRuntime(handle);
        if (!had_runtime) try router.registerRuntime(handle, 0);
        // app 拥有该运行时注册直到拆除。在 UDP 回滚时
        // 注销可能撤销并发的 TCP 发布。
        if (exclusive) {
            try router.bindExclusiveUdpListener(port, handle);
        } else {
            try router.bindListener(.udp(port), handle);
        }
        errdefer router.unbindListener(.udp(port), handle) catch {
            swallowed.note(.ipc_best_effort);
        };

        app_registry.registry.global_apps_lock.lock();
        for (shard_handles) |sh_id| {
            _ = app_registry.registry.global_listeners.put(sh_id, app) catch {
                swallowed.note(.ipc_best_effort);
            };
            _ = app.addListener(sh_id) catch {
                swallowed.note(.ipc_best_effort);
            };
        }
        app_registry.registry.global_apps_lock.unlock();

        try ingress.register(port);
        errdefer ingress.unregister(port) catch {
            swallowed.note(.ipc_best_effort);
        };
        try context.addUdpPort(port);
        errdefer context.removeUdpPort(port);
        // 独占出站 UDP 由 IngressRouter 路由。它不得添加
        // 没有 UDP 专用释放路径的 TCP 兼容端口投影。
        if (!exclusive) {
            const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
            try manager.projectPortForHandle(app.app_id, port, handle);
        }
        break :blk id;
    };
}

test "bind: duplicate UDP binding acquires one ingress reference" {
    const FakeIngress = struct {
        acquisitions: usize = 0,
        fail: bool = false,
        fn register(self: *@This(), _: u16) !void {
            if (self.fail) return error.InjectedFailure;
            self.acquisitions += 1;
        }
        fn unregister(self: *@This(), _: u16) !void {
            self.acquisitions -= 1;
        }
    };
    const probe_mod = @import("../../tests/support/app_runtime_probe.zig");
    var probe = try probe_mod.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();
    bootstrap.configMut().app_shard_count = 3;
    bootstrap.configMut().so_reuseport = false;
    const registered = try probe.registerApp(1017);
    _ = try probe.bindPort(registered, 28930);
    var owner = App{
        .app_id = 1017,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = .empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = undefined,
    };
    defer {
        owner.conns.deinit(std.heap.c_allocator);
        owner.conn_indices.deinit(std.heap.c_allocator);
        owner.runtime_conn_rx_eventfds.deinit();
        owner.runtime_conn_tx_eventfds.deinit();
        owner.listeners.deinit();
    }
    owner.app_context = registered.context;
    owner.app_runtime_handle = registered.handle;
    var ingress = FakeIngress{ .fail = true };
    try std.testing.expectError(error.InjectedFailure, bindUdpAppWithIngress(&owner, 28929, &ingress, false));
    try std.testing.expect(!registered.context.hasUdpPort(28929));
    try std.testing.expect(probe.manager.getAppContextForPort(28929) == null);
    try std.testing.expectEqual(@as(u32, 0), owner.runtime_conns_count.load(.acquire));
    var failed_storage: [3]u64 = undefined;
    const failed_handles = (try registered.context.stack_runtime.copyUdpShardHandles(28929, &failed_storage)) orelse return error.TestUnexpectedResult;
    for (failed_handles, 0..) |handle, index| {
        try std.testing.expect(registered.context.stack_runtime.app_shards[index].protocol.connIsClosed(handle));
        app_registry.registry.global_apps_lock.lock();
        const published = app_registry.registry.global_listeners.contains(handle);
        app_registry.registry.global_apps_lock.unlock();
        try std.testing.expect(!published);
    }
    try std.testing.expectEqual(@as(usize, 0), owner.listenerCount());
    const router = probe.router orelse return error.TestUnexpectedResult;
    try std.testing.expect(router.lookupListener(ingress_router_mod.ListenerKey.udp(28929)) == null);
    ingress.fail = false;
    const other = try probe.registerApp(1018);
    _ = try probe.bindPort(other, 28931);
    try std.testing.expectError(error.AddressInUse, bindUdpAppWithIngress(&owner, 28931, &ingress, false));
    try std.testing.expectEqual(@as(usize, 0), ingress.acquisitions);
    try std.testing.expect(!registered.context.hasUdpPort(28931));
    try std.testing.expect(probe.manager.getAppContextForPort(28931) == other.context);
    try std.testing.expect(router.lookupListener(ingress_router_mod.ListenerKey.udp(28931)) == null);
    var conflict_storage: [3]u64 = undefined;
    const conflict_handles = (try registered.context.stack_runtime.copyUdpShardHandles(28931, &conflict_storage)) orelse return error.TestUnexpectedResult;
    for (conflict_handles, 0..) |handle, index| {
        try std.testing.expect(registered.context.stack_runtime.app_shards[index].protocol.connIsClosed(handle));
        app_registry.registry.global_apps_lock.lock();
        const published = app_registry.registry.global_listeners.contains(handle);
        app_registry.registry.global_apps_lock.unlock();
        try std.testing.expect(!published);
    }
    const BindWorker = struct {
        app: *App,
        ingress: *FakeIngress,
        result: ?u64 = null,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.result = bindUdpAppWithIngress(self.app, 28929, self.ingress, false) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    var first_worker = BindWorker{ .app = &owner, .ingress = &ingress };
    var second_worker = BindWorker{ .app = &owner, .ingress = &ingress };
    const first_thread = try std.Thread.spawn(.{}, BindWorker.run, .{&first_worker});
    const second_thread = std.Thread.spawn(.{}, BindWorker.run, .{&second_worker}) catch |err| {
        first_thread.join();
        return err;
    };
    first_thread.join();
    second_thread.join();
    if (first_worker.failure) |err| return err;
    if (second_worker.failure) |err| return err;
    const first = first_worker.result orelse return error.TestUnexpectedResult;
    const second = second_worker.result orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(first, second);
    try std.testing.expectEqual(@as(usize, 1), ingress.acquisitions);
    try std.testing.expectEqual(@as(usize, 1), registered.context.udp_ports.items.len);
    try std.testing.expectEqual(@as(u32, 3), owner.runtime_conns_count.load(.acquire));
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), @import("close_conn.zig").processConnCloseInternal(state.UDS_WORKER_COUNT, -1, first, &owner, false));
    try std.testing.expect(!registered.context.hasUdpPort(28929));

    const reserved = ingress_router_mod.ListenerKey.udp(49152);
    try router.bindExclusiveUdpListener(49152, other.handle);
    defer router.unbindListener(reserved, other.handle) catch |err| {
        std.log.warn("test UDP reservation cleanup failed: {any}", .{err});
    };
    const AutoWorker = struct {
        app: *App,
        ingress: *FakeIngress,
        result: ?AutoUdpBinding = null,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.result = bindUdpAutoWithStart(self.app, 0, self.ingress) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    var auto_a = AutoWorker{ .app = &owner, .ingress = &ingress };
    var auto_b = AutoWorker{ .app = &owner, .ingress = &ingress };
    const auto_thread_a = try std.Thread.spawn(.{}, AutoWorker.run, .{&auto_a});
    const auto_thread_b = std.Thread.spawn(.{}, AutoWorker.run, .{&auto_b}) catch |err| {
        auto_thread_a.join();
        return err;
    };
    auto_thread_a.join();
    auto_thread_b.join();
    if (auto_a.failure) |err| return err;
    if (auto_b.failure) |err| return err;
    const first_auto = auto_a.result orelse return error.TestUnexpectedResult;
    const second_auto = auto_b.result orelse return error.TestUnexpectedResult;
    try std.testing.expect(first_auto.port != second_auto.port);
    try std.testing.expect(first_auto.port == 49153 or second_auto.port == 49153);
    for ([_]AutoUdpBinding{ first_auto, second_auto }) |automatic| {
        try std.testing.expect(router.isListenerExclusive(.udp(automatic.port)));
        try std.testing.expect(probe.manager.getAppContextForPort(automatic.port) == null);
        try std.testing.expectError(error.AddressInUse, bindUdpAppWithIngress(&owner, automatic.port, &ingress, false));
        try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), @import("close_conn.zig").processConnCloseInternal(state.UDS_WORKER_COUNT, -1, automatic.handle, &owner, false));
        try std.testing.expect(!registered.context.hasUdpPort(automatic.port));
        try std.testing.expect(!router.isListenerExclusive(.udp(automatic.port)));
    }
}
