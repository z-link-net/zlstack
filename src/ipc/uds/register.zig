//! UDS App 注册：创建 App 运行时、UMEM 借出区与发布注册表。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const os_paths = @import("../../common/os_paths.zig");
const zabi = @import("zlstack_abi");
const shm_pool = zabi.shm_pool;
const state = @import("state.zig");
const app_registry = @import("app_registry.zig");
const io = @import("io.zig");
const App = @import("app.zig").App;
const util = @import("util.zig");
const cleanup = @import("cleanup.zig");
const route_mod = @import("../../io/shard_direct_route.zig");

fn negotiateControlRing(req: zabi.ipc.RegisterAppReq) struct { cap: u32, ver: u32, caps: u64 } {
    var cap: u32 = zabi.shm_control.AppControlShm.RING_CAPACITY;
    var ver: u32 = zabi.shm_control.SHM_ABI_VERSION_1;
    var caps: u64 = 0;

    if (req.requested_abi_version >= zabi.shm_control.SHM_ABI_VERSION_2) {
        ver = zabi.shm_control.SHM_ABI_VERSION_2;
        if (req.min_ring_capacity > 0) {
            var c: u32 = 32768;
            while (c < req.min_ring_capacity and c < 131072) {
                c *= 2;
            }
            cap = c;
            if (c > 32768) {
                caps |= zabi.shm_control.SHM_CAP_DYNAMIC_RING;
            }
        }
    }
    return .{ .cap = cap, .ver = ver, .caps = caps };
}

/// App 发布所有权标记（由 registerAppTransaction 抽取）；errdefer 据此回滚。
const Publication = struct {
    global: bool = false,
    drain: bool = false,
    fd: bool = false,
};

/// 从 global_apps 摘除 app（由 registerAppTransaction 抽取的三处重复循环）；假定持有 global_apps_lock。
fn removeAppFromGlobalLocked(app: *App) void {
    for (app_registry.registry.global_apps.items, 0..) |published, index| {
        if (published == app) {
            _ = app_registry.registry.global_apps.swapRemove(index);
            break;
        }
    }
}

/// 每次注册都有自己不可预测的名称，即使 daemon
/// 实例或后续重启复用同一 app id。
fn newPoolSuffix(app_id: u32, buf: []u8) ![]const u8 {
    var nonce: [16]u8 = undefined;
    var offset: usize = 0;
    while (offset < nonce.len) {
        const rc = std.os.linux.getrandom(nonce[offset..].ptr, nonce.len - offset, 1);
        switch (std.os.linux.errno(rc)) {
            .SUCCESS => {
                if (rc == 0) return error.RandomUnavailable;
                offset += rc;
            },
            .INTR => continue,
            else => return error.RandomUnavailable,
        }
    }
    const first = std.mem.readInt(u64, nonce[0..8], .little);
    const second = std.mem.readInt(u64, nonce[8..16], .little);
    return std.fmt.bufPrint(buf, "zlstack_shm_pool_{d}_{x:0>16}{x:0>16}", .{ app_id, first, second });
}

/// 计算池需要分配的子环表长度：>= max(app_shard_count, worker_count) 的 2 的幂，
/// 上限由 ABI MAX_SHM_SHARDS 约束。App shard i 始终独占 sub-ring i。
fn poolShardRingCount(app_shard_count: u16, worker_count: u32) !usize {
    if (app_shard_count == 0 or app_shard_count > shm_pool.MAX_SHM_SHARDS) return error.InvalidShardCount;
    const workers: usize = @min(@as(usize, worker_count), shm_pool.MAX_SHM_SHARDS);
    const active: usize = @max(@as(usize, app_shard_count), workers);
    var count: usize = 1;
    while (count < active) count <<= 1;
    return count;
}

/// 创建独占 app pool；hugetlbfs 不可用时回退到 tmpfs。
fn openAppShmPool(app_id: u32, control_capacity: u32, control_version: u32, shard_count: usize) !shm_pool.ShmPool {
    var suffix_buf: [80]u8 = undefined;
    const suffix = try newPoolSuffix(app_id, &suffix_buf);
    var path_buf: [128]u8 = undefined;
    var path = try std.fmt.bufPrint(&path_buf, os_paths.dev_hugepages_fmt, .{suffix});
    return shm_pool.ShmPool.createExclusiveWithControlCapacityAndShards(path, 65536, 2048, 65536, control_capacity, control_version, shard_count) catch |err| blk: {
        if (err == error.AlreadyExists) return err;
        std.log.warn("Hugetlbfs mount not accessible: {any}. Falling back to /dev/shm.", .{err});
        path = try std.fmt.bufPrint(&path_buf, os_paths.dev_shm_fmt, .{suffix});
        break :blk try shm_pool.ShmPool.createExclusiveWithControlCapacityAndShards(path, 65536, 2048, 65536, control_capacity, control_version, shard_count);
    };
}

/// 注册先于后端初始化。保持借出 pool 禁用，
/// 直到后端的实际每 App 几何已发布。
fn configureAppLendRing(pool: *shm_pool.ShmPool) void {
    pool.header.lend_chunk_base = 0;
    pool.header.lend_chunk_count = 0;
    pool.header.lend_queue_count = 0;
    pool.header.umem_chunk_size = 0;
    pool.header.umem_size = 0;
    pool.lendInitStack();
}

/// 由 registerAppTransaction 抽取：锁下按 global_apps → drain → worker fd 索引发布，
/// 中途失败完整回滚部分发布后再返回（锁的获取/释放对称）。
fn publishApp(app: *App, fd: i32, publication: *Publication) !void {
    app_registry.registry.global_apps_lock.lock();
    if (util.findAppByFd(fd) != null) {
        app_registry.registry.global_apps_lock.unlock();
        return error.FdAlreadyRegistered;
    }
    app_registry.registry.global_apps.append(std.heap.c_allocator, app) catch |err| {
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    publication.global = true;
    state.addDrainApp(app) catch |err| {
        removeAppFromGlobalLocked(app);
        publication.global = false;
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    publication.drain = true;
    state.addAppToWorker(fd, app) catch |err| {
        state.removeDrainApp(app);
        removeAppFromGlobalLocked(app);
        publication.global = false;
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    app_registry.registry.global_apps_lock.unlock();
    publication.fd = true;
}

fn registerAppTransaction(worker_id: u16, fd: i32, req: zabi.ipc.RegisterAppReq) !*App {
    app_registry.registry.global_apps_lock.lock();
    if (util.findAppByFd(fd) != null) {
        app_registry.registry.global_apps_lock.unlock();
        return error.FdAlreadyRegistered;
    }

    var app_id_opt = state.allocateAppId();
    if (app_id_opt == null) {
        app_registry.registry.global_apps_lock.unlock();
        const cleanup_mod = @import("cleanup.zig");
        if (cleanup_mod.quarantined_apps.tryReclaimQuiescentApps() > 0) {
            app_registry.registry.global_apps_lock.lock();
            app_id_opt = state.allocateAppId();
        } else {
            return error.MaxAppsExceeded;
        }
    }
    const app_id = app_id_opt orelse {
        app_registry.registry.global_apps_lock.unlock();
        return error.MaxAppsExceeded;
    };
    app_registry.registry.global_apps_lock.unlock();

    errdefer {
        app_registry.registry.global_apps_lock.lock();
        state.releaseAppId(app_id);
        app_registry.registry.global_apps_lock.unlock();
    }

    // 在发布 App 前构建所有私有资源。pool 与
    // 交付队列仅在完全初始化后才转移给 App 所有权，
    // 因此每次发布前失败都可回收。
    // App shard 投影必须以非 App worker shard 数为基数，并落在预留区间
    // [base, base + max_apps)；drain shard 仍按物理队列数计算。
    const cfg_global = cfg_injection.get();
    const io_worker_count: usize = @intCast(cfg_global.effectiveQueueCount());
    const app_shard_base: usize = cfg_global.ioWorkerShardCount();
    const max_apps: u32 = @max(@as(u32, cfg_global.max_apps), 1);
    const drain_shard = App.computeDrainShard(app_id, io_worker_count);
    const negotiated = negotiateControlRing(req);
    const shard_count = try poolShardRingCount(cfg_global.app_shard_count, req.worker_count);
    var pool = try openAppShmPool(app_id, negotiated.cap, negotiated.ver, shard_count);
    var pool_in_app = false;
    errdefer if (!pool_in_app) {
        pool.unlink();
        pool.close();
    };
    _ = pool.header.flags.fetchOr(zabi.shm_pool.ShmWakeFlags.DAEMON_WAKE_AWARE, .seq_cst);

    // 配置 Direct UMEM Chunk Lending 借出区（几何发布与空闲栈预填充，见 configureAppLendRing）。
    configureAppLendRing(&pool);

    var delivery_queue = try @import("../../runtime/core/mpsc_queue.zig").MpscQueue(@import("app.zig").DeliveryItem).init(
        std.heap.c_allocator,
        @import("app.zig").DELIVERY_QUEUE_CAPACITY,
    );
    var delivery_queue_in_app = false;
    errdefer if (!delivery_queue_in_app) delivery_queue.deinit(std.heap.c_allocator);

    // 单个 UDS worker 必须拥有 AppRuntime completion、data、delivery、
    // 与 socket 路径。注册命令已运行在拥有该 App socket 的
    // worker 上；从 app_id 推导交付所有权会让
    // 另一个 worker 与重试工作并发排空相同队列。
    const uds_worker_id = worker_id;
    const app_shard_id = @as(u16, @intCast(app_shard_base + (app_id - 1) % max_apps));
    const client_worker_id = worker_id;
    const app = try std.heap.c_allocator.create(App);
    var app_initialized = false;
    var publication: Publication = .{};
    errdefer {
        if (app.shard_direct_route_registered) {
            if (app.app_runtime_handle) |handle| {
                _ = app_registry.shard_direct_routes.unregisterApp(@intCast(app.app_id), handle.generation) catch |err| {
                    std.log.err("register rollback could not revoke shard-direct route app_id={} generation={} err={any}", .{ app.app_id, handle.generation, err });
                };
            }
            app.shard_direct_route_registered = false;
            app.shard_direct_route_epoch = 0;
        }
        // 在拆除 runtime 前反向撤销发布。查找
        // 绝不能观察到 context 已在销毁的 App。
        if (publication.fd) state.removeAppFromWorker(fd);
        if (publication.global) {
            app_registry.registry.global_apps_lock.lock();
            if (publication.drain) state.removeDrainApp(app);
            removeAppFromGlobalLocked(app);
            app_registry.registry.global_apps_lock.unlock();
        }
        if (app_initialized) {
            app.deinit();
            std.heap.c_allocator.destroy(app);
        } else {
            std.heap.c_allocator.destroy(app);
        }
    }

    const app_rx_efd = try util.createEventFd();
    errdefer _ = std.os.linux.close(app_rx_efd);
    const app_tx_efd = try util.createEventFd();
    errdefer _ = std.os.linux.close(app_tx_efd);

    // Stage3-①: 客户端请求 ABI>=4 时创建 per-worker RX 唤醒 eventfd。
    // fail-soft：任一创建失败则整组回退（count=0），继续使用共享 rx_efd。
    var worker_rx_efds = [_]i32{-1} ** zabi.ipc.MAX_WORKER_RX_EFDS;
    var worker_rx_efd_count: u32 = 0;
    if (req.requested_abi_version >= zabi.ipc.ABI_VERSION_REQUEST_WORKER_RX_EFD and
        req.worker_count >= 1 and req.worker_count <= zabi.ipc.MAX_WORKER_RX_EFDS)
    {
        var n: u32 = 0;
        while (n < req.worker_count) : (n += 1) {
            const raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
            if (std.os.linux.errno(raw) != .SUCCESS) break;
            worker_rx_efds[n] = @intCast(raw);
            worker_rx_efd_count = n + 1;
        }
        if (worker_rx_efd_count < req.worker_count) {
            for (0..worker_rx_efd_count) |i| _ = std.os.linux.close(worker_rx_efds[i]);
            worker_rx_efds = [_]i32{-1} ** zabi.ipc.MAX_WORKER_RX_EFDS;
            worker_rx_efd_count = 0;
        }
    }
    errdefer {
        for (0..worker_rx_efd_count) |i| _ = std.os.linux.close(worker_rx_efds[i]);
    }

    const client_pidfd = util.pidfdOpen(req.pid) orelse -1;
    errdefer if (client_pidfd >= 0) {
        _ = std.os.linux.close(client_pidfd);
    };
    const client_starttime = util.getProcessStartTime(req.pid);

    app.* = .{
        .app_id = app_id,
        .app_shard_id = app_shard_id,
        .uds_worker_id = uds_worker_id,
        .client_worker_id = client_worker_id,
        .drain_shard = drain_shard,
        .worker_count = @max(req.worker_count, 1),
        .pid = req.pid,
        .peer_pid = util.peerPid(fd),
        .pidfd = client_pidfd,
        .starttime = client_starttime,
        .socket_fd = fd,
        .rx_efd = app_rx_efd,
        .tx_efd = app_tx_efd,
        .worker_rx_efds = worker_rx_efds,
        .worker_rx_efd_count = worker_rx_efd_count,
        .has_shm_pool = true,
        .peer_passthrough_v2 = req.requested_abi_version >= zabi.ipc.ABI_VERSION_REQUEST_PEER_PASSTHROUGH_V2,
        .shard_direct_negotiated = shardDirectCapability(cfg_global.shard_direct_enabled, req.requested_abi_version) != 0,
        .shm_pool = pool,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
        .write_mutex = .{},
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.heap.c_allocator),
        .delivery_queue = delivery_queue,
    };
    app_initialized = true;
    pool_in_app = true;
    delivery_queue_in_app = true;

    // Stage1:LENT 异步完成通道仅在 AF_XDP 后端且配置开启时创建;
    // 分配失败保持 null,数据面自动退化到同步路径(fail-soft,不阻断注册)。
    const cfg_now = cfg_injection.get();
    if (cfg_now.lent_async_tx and cfg_now.backend == .af_xdp) {
        if (std.heap.c_allocator.create(@import("../../runtime/app/lent_async_lane.zig").LentAsyncState)) |la| {
            la.* = .{};
            if (la.init(std.heap.c_allocator)) {
                app.lent_async = la;
                std.log.warn("Stage1 async TX lane enabled app_id={}", .{app_id});
            } else |_| std.heap.c_allocator.destroy(la);
        } else |_| {}
    }

    // runtime 创建是注册的一部分，但不启动 IoPlane。
    // manager 拥有完整的 slot+generation 预留，工厂
    // 执行 Engine/RuntimeContext/SessionTable/worker 构造。
    const app_manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
    const app_handle = try app_manager.allocateRuntimeHandle(@intCast(cfg_injection.get().effectiveQueueCount()));
    const context = try app_manager.createAppContextWithHandle(app_id, app_handle, cfg_injection.get());
    app.app_runtime_handle = app_handle;
    app.app_context = context;
    context.setApp(@ptrCast(app));
    context.setWakeFn(util.signalAppRuntimeWork, @ptrCast(app));
    // daemon 侧 App-session 清扫复用该 App 拥有的
    // 每 App conn 注册。UDS 层在 App worker 回收
    // 已关闭 conn 槽时释放 eventfd 和 conn 条目。
    context.stack_runtime.setReclaimConnCallback(@import("server.zig").reclaimAppRuntimeConn, @ptrCast(app));

    // D2.2：注册完成后立即发布 worker、shard 和 drain queue 的不可变
    // 路由快照。publishApp 之前的任何失败都会由现有 errdefer 回滚。
    if (app.shard_direct_negotiated) {
        const handle = app.app_runtime_handle orelse return error.RuntimeUnavailable;
        const route_specs = [_]route_mod.RouteKey{
            .{ .app_id = @intCast(app.app_id), .runtime_generation = handle.generation, .worker_index = app.client_worker_id, .shard_index = @intCast(app.app_shard_id), .kind = .app_tx_submit },
            .{ .app_id = @intCast(app.app_id), .runtime_generation = handle.generation, .worker_index = app.client_worker_id, .shard_index = @intCast(app.app_shard_id), .kind = .app_result_release },
            .{ .app_id = @intCast(app.app_id), .runtime_generation = handle.generation, .io_queue_id = @intCast(app.drain_shard), .shard_index = @intCast(app.app_shard_id), .kind = .rx_envelope },
            .{ .app_id = @intCast(app.app_id), .runtime_generation = handle.generation, .io_queue_id = @intCast(app.drain_shard), .shard_index = @intCast(app.app_shard_id), .kind = .tx_ready },
            .{ .app_id = @intCast(app.app_id), .runtime_generation = handle.generation, .io_queue_id = @intCast(app.drain_shard), .shard_index = @intCast(app.app_shard_id), .kind = .dma_return },
        };
        app.shard_direct_route_epoch = try app_registry.shard_direct_routes.registerApp(route_specs[0..]);
        app.shard_direct_route_registered = true;
    }

    // 仅在每个 App 拥有的资源和 runtime 查找都就绪后发布。
    // 发布列表与 worker 本地 fd 索引构成一个查找
    // 边界。两个辅助函数都记录 global_apps_lock 由
    // 调用方持有；在所有私有资源构造留在锁外时，
    // 保持最后这段短小代码原子。
    try publishApp(app, fd, &publication);
    state.syncDrainAppSleeping(app);
    return app;
}

/// D7.6 回滚/兼容门控：仅当配置启用且客户端 ABI 版本支持时才授予 SHARD_DIRECT 能力位。
fn shardDirectCapability(enabled: bool, requested_abi_version: u32) u64 {
    if (!enabled or requested_abi_version < zabi.ipc.ABI_VERSION_REQUEST_SHARD_DIRECT) return 0;
    return zabi.ipc.NEG_CAP_SHARD_DIRECT;
}

pub fn handleRegisterApp(worker_id: u16, fd: i32, req: zabi.ipc.RegisterAppReq) !void {
    const app = registerAppTransaction(worker_id, fd, req) catch |err| {
        std.log.err("registerAppTransaction failed: {any}", .{err});
        var resp = zabi.ipc.RegisterAppResp{
            .status = @intFromEnum(zabi.Error.fromZigError(err)),
            .hugepage_path = std.mem.zeroes([128]u8),
            .pool_size = 0,
            .rx_ring_offset = 0,
            .tx_ring_offset = 0,
        };
        return io.writeIpcResponseToAppOrFd(null, fd, .register_app, @ptrCast(&resp), @sizeOf(zabi.ipc.RegisterAppResp));
    };

    const ctrl = app.shm_pool.control_shm;
    const ctrl_cap = app.shm_pool.control_capacity;
    const ctrl_ver = app.shm_pool.control_version;
    const ctrl_caps = if (ctrl.magic == zabi.shm_control.SHM_MAGIC) ctrl.capabilities else 0;

    var resp = zabi.ipc.RegisterAppResp{
        .status = @intFromEnum(zabi.Error.SUCCESS),
        .hugepage_path = std.mem.zeroes([128]u8),
        .pool_size = app.shm_pool.header.pool_size,
        .rx_ring_offset = @intFromPtr(app.shm_pool.rx_ring.ptr) - @intFromPtr(app.shm_pool.header),
        .tx_ring_offset = @intFromPtr(app.shm_pool.tx_ring.ptr) - @intFromPtr(app.shm_pool.header),
        .control_shm_offset = app.shm_pool.control_shm_offset,
        .control_shm_size = @intCast(zabi.shm_control.AppControlShm.calculateTotalSize(ctrl_cap)),
        .negotiated_abi_version = ctrl_ver,
        .negotiated_ring_capacity = ctrl_cap,
        .negotiated_capabilities = ctrl_caps | zabi.ipc.NEG_CAP_DNS_CONFIG | zabi.ipc.NEG_CAP_UDP_AUTO |
            (if (app.peer_passthrough_v2) zabi.ipc.NEG_CAP_PEER_PASSTHROUGH_V2 else 0) |
            (if (app.worker_rx_efd_count > 0) zabi.ipc.NEG_CAP_WORKER_RX_EFD else 0) |
            (if (app.shard_direct_negotiated) zabi.ipc.NEG_CAP_SHARD_DIRECT else 0),
    };
    const path = app.shm_pool.hugepage_path;
    @memcpy(resp.hugepage_path[0..path.len], path);
    // Stage3-①: per-worker RX eventfd 追加在 rx/tx 之后随响应下发。
    var out_fds: [2 + zabi.ipc.MAX_WORKER_RX_EFDS]i32 = undefined;
    out_fds[0] = app.rx_efd;
    out_fds[1] = app.tx_efd;
    var out_fds_len: usize = 2;
    for (0..@min(@as(usize, @intCast(app.worker_rx_efd_count)), app.worker_rx_efds.len)) |i| {
        if (app.worker_rx_efds[i] >= 0) {
            out_fds[out_fds_len] = app.worker_rx_efds[i];
            out_fds_len += 1;
        }
    }
    io.writeIpcResponseToAppOrFdWithFds(app, fd, .register_app, @ptrCast(&resp), @sizeOf(zabi.ipc.RegisterAppResp), out_fds[0..out_fds_len]) catch |err| {
        // 响应失败意味着对端不能拥有该 App。使用正常拆除
        // 路径移除已完全发布的事务，而不是留下
        // 查找可见的孤儿。
        cleanup.cleanupAppByFd(worker_id, fd);
        return err;
    };
    state.markTxEpollRegistryDirty();
    std.log.warn("Stage3 worker-rx-efd negotiation: app_id={} requested_abi_version={} worker_count={} provisioned={} rx_efd={} tx_efd={} worker_efd0={}", .{ app.app_id, req.requested_abi_version, req.worker_count, app.worker_rx_efd_count, app.rx_efd, app.tx_efd, if (app.worker_rx_efd_count > 0) app.worker_rx_efds[0] else -1 });
    std.log.warn("App app_id={} pid={} registered, runtime_slot={} generation={} pool_size={} MB shards={} control_ring abi=v{} cap={} caps=0x{x}", .{
        app.app_id,
        req.pid,
        app.app_runtime_handle.?.slot,
        app.app_runtime_handle.?.generation,
        app.shm_pool.header.pool_size / (1024 * 1024),
        app.shm_pool.header.shard_count,
        ctrl_ver,
        ctrl_cap,
        ctrl_caps,
    });
}

pub fn handleRegisterWorker(worker_id: u16, fd: i32, req: zabi.ipc.RegisterWorkerReq) !void {
    var resp = zabi.ipc.RegisterWorkerResp{
        .status = 0,
        .queue_id = 0,
    };

    const worker_config = @import("../../abi/zig_api.zig").WorkerConfig{
        .worker_id = req.worker_id,
        .numa_node = req.numa_node,
        .cpu_id = req.cpu_id,
    };

    resp.queue_id = @import("../../abi/zig_api.zig").registerWorker(worker_config) catch 0;

    std.log.info("IPC register_worker: worker={} numa={} cpu={} queue_id={}", .{ req.worker_id, req.numa_node, req.cpu_id, resp.queue_id });

    const app_opt = state.findAppByFdOnWorker(worker_id, fd);
    try io.writeIpcResponseToAppOrFd(app_opt, fd, .register_worker, @ptrCast(&resp), @sizeOf(zabi.ipc.RegisterWorkerResp));
}

/// 共享 UMEM 借出池 memfd 给 App。
/// App 在数据面就绪（bind 完成）后调用，daemon 返回 queue-0 UMEM 的 memfd
/// （SCM_RIGHTS）与大小信息。App mmap 同一 UMEM 后即可直写借出 chunk。
/// UMEM 未就绪或借出池未启用时返回错误（App 回退拷贝路径）。
fn validPublishedLendGeometry(app_id: u32, published_base: u64, published_count: u32, backend_base: u32, backend_count: u32, published_size: u64, backend_size: usize, chunk_size: u32) bool {
    if (app_id == 0 or app_id > state.MAX_APPS or chunk_size == 0 or published_size == 0 or published_size != backend_size) return false;
    const per_app = backend_count / state.MAX_APPS;
    if (per_app == 0 or published_count != per_app) return false;
    const expected_base = @as(u64, backend_base) + @as(u64, app_id - 1) * per_app;
    if (published_base != expected_base) return false;
    return (expected_base + per_app) * chunk_size <= published_size;
}

pub fn handleShareUmem(worker_id: u16, fd: i32, req: zabi.ipc.ShareUmemReq) !void {
    const app_opt = state.retainAppByFdOnWorker(worker_id, fd);
    defer if (app_opt) |app| app.releaseProducer();
    const af_xdp = @import("../../backend/af_xdp/main.zig");
    const logical_queue = req.queue_id;

    var resp = zabi.ipc.ShareUmemResp{
        .status = @intFromEnum(zabi.Error.BACKEND_UNAVAILABLE),
        .umem_size = 0,
        .umem_chunk_size = 0,
        .queue_id = logical_queue,
    };

    if (app_opt == null or cfg_injection.get().backend != .af_xdp) {
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    }
    const header = app_opt.?.shm_pool.header;
    if (logical_queue >= header.lend_queue_count or logical_queue >= zabi.shm_pool.MAX_AF_XDP_QUEUES)
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    const lend_queue = @import("../../backend/af_xdp/lend_queue.zig").physical(cfg_injection.get().af_xdp_queue, header.lend_queue_count, logical_queue) orelse
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));

    // 等待 queue UMEM 完成惰性分配（正常情况下 bind 已触发）。
    if (!af_xdp.waitForQueueUmemReady(lend_queue, cfg_injection.get().uds_umem_ready_timeout_ms)) {
        std.log.warn("share_umem: queue {} UMEM not ready for fd={}", .{ lend_queue, fd });
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    }
    if (af_xdp.getLendChunkCount(lend_queue) == 0) {
        std.log.warn("share_umem: queue {} lend pool disabled for fd={}", .{ lend_queue, fd });
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    }
    const umem_fd = af_xdp.getUmemFd(lend_queue) orelse {
        std.log.warn("share_umem: queue {} has no UMEM memfd (plain allocation)", .{lend_queue});
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    };
    const umem_size = af_xdp.getUmemSize(lend_queue) orelse {
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    };

    const app = app_opt.?;
    const geom = &header.lend_queues[logical_queue];
    if (!validPublishedLendGeometry(app.app_id, geom.chunk_base, geom.chunk_count, af_xdp.getLendChunkBase(lend_queue), af_xdp.getLendChunkCount(lend_queue), header.umem_size, umem_size, header.umem_chunk_size) or
        header.umem_chunk_size != @import("../../backend/af_xdp/umem.zig").UMEM_CHUNK_SIZE)
    {
        std.log.warn("share_umem: unpublished or invalid lend geometry app_id={} queue={}", .{ app.app_id, lend_queue });
        return io.writeIpcResponseToAppOrFd(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp));
    }

    resp.status = @intFromEnum(zabi.Error.SUCCESS);
    resp.umem_size = umem_size;
    resp.umem_chunk_size = @intCast(@import("../../backend/af_xdp/umem.zig").UMEM_CHUNK_SIZE);
    io.writeIpcResponseToAppOrFdWithFds(app_opt, fd, .share_umem, @ptrCast(&resp), @sizeOf(zabi.ipc.ShareUmemResp), &.{umem_fd}) catch |err| {
        std.log.warn("share_umem: response write failed err={any}", .{err});
    };
}

// ============================================================================
// Task 5.1: negotiateControlRing 协商逻辑单元测试
// ============================================================================

const testing = std.testing;

test "register: shared UMEM requires the actual per-App lend geometry" {
    const size: usize = 8192 * 4096;
    try testing.expect(validPublishedLendGeometry(1, 4096, 256, 4096, 4096, size, size, 4096));
    try testing.expect(validPublishedLendGeometry(2, 4352, 256, 4096, 4096, size, size, 4096));
    try testing.expect(!validPublishedLendGeometry(1, 0, 4096, 4096, 4096, 0, size, 4096));
    try testing.expect(!validPublishedLendGeometry(2, 4096, 256, 4096, 4096, size, size, 4096));
    try testing.expect(!validPublishedLendGeometry(1, 4096, 256, 4096, 4096, size - 1, size, 4096));
    try testing.expect(!validPublishedLendGeometry(0, 4096, 256, 4096, 4096, size, size, 4096));
}

test "register: negotiateControlRing v1 fallback for legacy app" {
    // 旧版 App 不请求 ABI v2 → 回退到 v1 32768
    const req = zabi.ipc.RegisterAppReq{
        .pid = 1,
        .worker_count = 1,
        .min_ring_capacity = 0,
        .requested_abi_version = 1,
    };
    const result = negotiateControlRing(req);
    try testing.expectEqual(@as(u32, 32768), result.cap);
    try testing.expectEqual(zabi.shm_control.SHM_ABI_VERSION_1, result.ver);
    try testing.expectEqual(@as(u64, 0), result.caps);
}

test "register: negotiateControlRing v2 with zero min_capacity defaults to 32768" {
    // v2 请求但 min_ring_capacity=0 → 保持 32768 但标记 v2
    const req = zabi.ipc.RegisterAppReq{
        .pid = 1,
        .worker_count = 1,
        .min_ring_capacity = 0,
        .requested_abi_version = 2,
    };
    const result = negotiateControlRing(req);
    try testing.expectEqual(@as(u32, 32768), result.cap);
    try testing.expectEqual(zabi.shm_control.SHM_ABI_VERSION_2, result.ver);
    try testing.expectEqual(@as(u64, 0), result.caps);
}

test "register: negotiateControlRing v2 with 131072 requests full capacity" {
    // Task 5.1: App 请求 131072 → 协商出 131072 + DYNAMIC_RING cap
    const req = zabi.ipc.RegisterAppReq{
        .pid = 1,
        .worker_count = 1,
        .min_ring_capacity = 131072,
        .requested_abi_version = 2,
    };
    const result = negotiateControlRing(req);
    try testing.expectEqual(@as(u32, 131072), result.cap);
    try testing.expectEqual(zabi.shm_control.SHM_ABI_VERSION_2, result.ver);
    try testing.expectEqual(zabi.shm_control.SHM_CAP_DYNAMIC_RING, result.caps);
}

test "register: negotiateControlRing v2 with 65536 rounds up to 65536" {
    // 请求 65536 → 协商出 65536 + DYNAMIC_RING cap
    const req = zabi.ipc.RegisterAppReq{
        .pid = 1,
        .worker_count = 1,
        .min_ring_capacity = 65536,
        .requested_abi_version = 2,
    };
    const result = negotiateControlRing(req);
    try testing.expectEqual(@as(u32, 65536), result.cap);
    try testing.expectEqual(zabi.shm_control.SHM_ABI_VERSION_2, result.ver);
    try testing.expectEqual(zabi.shm_control.SHM_CAP_DYNAMIC_RING, result.caps);
}

test "register: negotiateControlRing v2 with 50000 rounds up to 65536" {
    // 请求 50000（非 2 的幂）→ 向上对齐到 65536
    const req = zabi.ipc.RegisterAppReq{
        .pid = 1,
        .worker_count = 1,
        .min_ring_capacity = 50000,
        .requested_abi_version = 2,
    };
    const result = negotiateControlRing(req);
    try testing.expectEqual(@as(u32, 65536), result.cap);
    try testing.expectEqual(zabi.shm_control.SHM_ABI_VERSION_2, result.ver);
    try testing.expectEqual(zabi.shm_control.SHM_CAP_DYNAMIC_RING, result.caps);
}

test "register: negotiateControlRing v2 with 131073 capped at 131072" {
    // 请求超过 131072 → 封顶到 131072
    const req = zabi.ipc.RegisterAppReq{
        .pid = 1,
        .worker_count = 1,
        .min_ring_capacity = 131073,
        .requested_abi_version = 2,
    };
    const result = negotiateControlRing(req);
    try testing.expectEqual(@as(u32, 131072), result.cap);
    try testing.expectEqual(zabi.shm_control.SHM_ABI_VERSION_2, result.ver);
    try testing.expectEqual(zabi.shm_control.SHM_CAP_DYNAMIC_RING, result.caps);
}

test "register: pool suffix differs when app id is reused" {
    var first_buf: [80]u8 = undefined;
    var second_buf: [80]u8 = undefined;
    const first = try newPoolSuffix(1, &first_buf);
    const second = try newPoolSuffix(1, &second_buf);
    try std.testing.expect(!std.mem.eql(u8, first, second));
    try std.testing.expect(std.mem.startsWith(u8, first, "zlstack_shm_pool_1_"));
    try std.testing.expect(first.len + "/dev/hugepages/".len < 128);
}

test "register: shard_direct capability is gated by config and requested ABI" {
    try std.testing.expectEqual(@as(u64, 0), shardDirectCapability(false, zabi.ipc.ABI_VERSION_REQUEST_SHARD_DIRECT));
    try std.testing.expectEqual(@as(u64, 0), shardDirectCapability(false, zabi.ipc.ABI_VERSION_REQUEST_SHARD_DIRECT + 99));
    try std.testing.expectEqual(@as(u64, 0), shardDirectCapability(true, zabi.ipc.ABI_VERSION_REQUEST_SHARD_DIRECT - 1));
    try std.testing.expectEqual(zabi.ipc.NEG_CAP_SHARD_DIRECT, shardDirectCapability(true, zabi.ipc.ABI_VERSION_REQUEST_SHARD_DIRECT));
    try std.testing.expectEqual(zabi.ipc.NEG_CAP_SHARD_DIRECT, shardDirectCapability(true, zabi.ipc.ABI_VERSION_REQUEST_SHARD_DIRECT + 9));
}
