//! UDS App 清理：连接回收、运行时槽释放与延迟拆除。
const std = @import("std");
const zabi = @import("zlstack_abi");
const zig_api = @import("../../abi/zig_api.zig");
const session_mod = @import("../../core/session.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const eventfd_pool = @import("eventfd_pool.zig");
const worker_tables = @import("worker_tables.zig");
const app_registry = @import("app_registry.zig");
const txd = @import("tx_dispatch.zig");
const io = @import("io.zig");
const App = @import("app.zig").App;
const Handle = zabi.Handle;
const util = @import("util.zig");
const CascadeReaper = @import("../../runtime/core/cascade_reaper.zig").CascadeReaper;
const swallowed = @import("../../common/swallowed.zig");
const common_util = @import("../../common/util.zig");

fn revokeShardDirectRoute(app: *App) bool {
    if (!app.shard_direct_route_registered) return true;
    const handle = app.app_runtime_handle orelse return false;
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    var revoked = true;
    _ = app_registry.shard_direct_routes.unregisterApp(@intCast(app.app_id), handle.generation) catch |err| {
        if (err != error.NotFound) {
            std.log.warn("App shard-direct route revoke deferred app_id={} generation={} err={any}", .{ app.app_id, handle.generation, err });
            revoked = false;
        }
    };
    if (!revoked) return false;
    app.shard_direct_route_registered = false;
    app.shard_direct_route_epoch = 0;
    return true;
}

fn closeTeardownListener(app: *App, listener_id: u64) void {
    const port = if (app.app_context) |ctx|
        ctx.stack_runtime.listenerPort(listener_id)
    else
        null;
    _ = zig_api.close(listener_id) catch {
        swallowed.note(.ipc_best_effort);
    };
    if (port) |value| {
        if (app.app_runtime_handle) |handle| {
            std.log.warn("LISTENER_LIFECYCLE|event=destroy|app_id={}|port={}|id={}|slot={}|generation={}|uds_worker={}|client_worker={}|listener_count={}", .{
                app.app_id,
                value,
                listener_id,
                handle.slot,
                handle.generation,
                app.uds_worker_id,
                app.client_worker_id,
                app.listenerCount(),
            });
        } else {
            std.log.warn("LISTENER_LIFECYCLE|event=destroy|app_id={}|port={}|id={}|slot=none|generation=none|uds_worker={}|client_worker={}|listener_count={}", .{
                app.app_id,
                value,
                listener_id,
                app.uds_worker_id,
                app.client_worker_id,
                app.listenerCount(),
            });
        }
    }
}

const CleanupJob = struct {
    worker_id: u16,
    app: *App,
    publications_revoked: bool,
    is_crash: bool = true,
};

fn quarantineAppLendChunks(app: *App) void {
    if (!app.has_shm_pool or app.pool_closed) return;
    const header = app.shm_pool.header;
    const queue_count = @min(header.lend_queue_count, zabi.shm_pool.MAX_AF_XDP_QUEUES);
    for (0..queue_count) |q| {
        const geom = &header.lend_queues[q];
        if (!zabi.shm_pool.validLendGeometry(geom.chunk_base, geom.chunk_count)) continue;
        for (0..geom.chunk_count) |i| {
            const chunk_idx: u32 = @intCast(geom.chunk_base + i);
            _ = app.shm_pool.transitionChunkState(@intCast(q), chunk_idx, 0, .app_borrowed, .quarantined, @truncate(app.app_id), app.appGeneration());
            _ = app.shm_pool.transitionChunkState(@intCast(q), chunk_idx, 0, .retry_queued, .quarantined, @truncate(app.app_id), app.appGeneration());
        }
    }
}

/// 已观察到共享锁或存在未完成共享所有权的已分离 App。
/// 其 ID 与 App 映射在 daemon 运行期间保持在此处拥有，
/// 位于 server 活跃 app 关机循环之外。后端关机是独立
/// 生命周期，本存储不保留其 UMEM。即使 ID 不变量
/// 失败，溢出仍然可达。
pub const QuarantineStore = struct {
    lock: @import("app.zig").Mutex = .{},
    slots: [state.MAX_APPS]?*App = [_]?*App{null} ** state.MAX_APPS,
    overflow: ?*App = null,
    count: usize = 0,

    pub fn retain(self: *QuarantineStore, app: *App, reason: []const u8) usize {
        self.lock.lock();
        defer self.lock.unlock();
        for (self.slots) |item| if (item == app) return self.count;
        var cursor = self.overflow;
        while (cursor) |item| : (cursor = item.quarantine_next) {
            if (item == app) return self.count;
        }
        quarantineAppLendChunks(app);
        app.quarantine_reason = reason;
        app.quarantine_time_ns = common_util.monotonicNowNs();
        app.quarantine_bytes = if (app.has_shm_pool and !app.pool_closed and app.shm_pool.mapped_size > 0) app.shm_pool.mapped_size else 0;
        for (&self.slots) |*slot| {
            if (slot.* == null) {
                slot.* = app;
                self.count += 1;
                return self.count;
            }
        }
        app.quarantine_next = self.overflow;
        self.overflow = app;
        self.count += 1;
        return self.count;
    }

    pub fn getQuarantinedStats(self: *QuarantineStore) struct { count: usize, total_bytes: usize } {
        self.lock.lock();
        defer self.lock.unlock();
        var bytes: usize = 0;
        for (self.slots) |maybe_app| {
            if (maybe_app) |a| bytes += a.quarantine_bytes;
        }
        var cursor = self.overflow;
        while (cursor) |a| : (cursor = a.quarantine_next) {
            bytes += a.quarantine_bytes;
        }
        return .{ .count = self.count, .total_bytes = bytes };
    }

    fn retainIfSharedLockObserved(self: *QuarantineStore, app: *App, lock_observed: bool) ?usize {
        if (!lock_observed) return null;
        return self.retain(app, "observed_shared_lock");
    }

    /// 非满或无效的借出空闲计数是某个 UMEM chunk
    /// 可能仍被持有的证据。仅凭完整快照不能证明静默。
    pub fn retainIfLendOutstanding(self: *QuarantineStore, app: *App) ?usize {
        if (!app.has_shm_pool or app.pool_closed) return null;
        const header = app.shm_pool.header;
        const queue_count = header.lend_queue_count;
        if (queue_count > zabi.shm_pool.MAX_AF_XDP_QUEUES) return self.retain(app, "observed_umem_lend");
        if (queue_count == 0 and header.lend_chunk_count != 0) return self.retain(app, "observed_umem_lend");
        for (0..queue_count) |queue_id| {
            if (!zabi.shm_pool.lendFreeStackSnapshotComplete(header, app.shm_pool.lend_stack, @intCast(queue_id))) {
                return self.retain(app, "observed_umem_lend");
            }
        }
        return null;
    }

    pub fn tryReclaimQuiescentApps(self: *QuarantineStore) usize {
        var to_reclaim: [state.MAX_APPS]*App = undefined;
        var reclaim_count: usize = 0;

        self.lock.lock();
        for (&self.slots) |*slot| {
            if (slot.*) |app| {
                if (isAppQuiescent(app)) {
                    to_reclaim[reclaim_count] = app;
                    reclaim_count += 1;
                    slot.* = null;
                    if (self.count > 0) self.count -= 1;
                }
            }
        }
        var prev_ptr: *?*App = &self.overflow;
        while (prev_ptr.*) |app| {
            if (reclaim_count >= to_reclaim.len) break;
            if (isAppQuiescent(app)) {
                to_reclaim[reclaim_count] = app;
                reclaim_count += 1;
                prev_ptr.* = app.quarantine_next;
                app.quarantine_next = null;
                if (self.count > 0) self.count -= 1;
            } else {
                prev_ptr = &app.quarantine_next;
            }
        }
        self.lock.unlock();

        var reclaimed_actual: usize = 0;
        for (to_reclaim[0..reclaim_count]) |app| {
            const app_id = app.app_id;
            const reason = app.quarantine_reason;
            const pid = app.pid;
            const slot = if (app.app_runtime_handle) |h| h.slot else 0;
            const gen = if (app.app_runtime_handle) |h| h.generation else 0;
            const worker = if (app.uds_worker_id < state.UDS_WORKER_COUNT) app.uds_worker_id else 0;
            if (completeTeardownApp(worker, app, true, true)) {
                reclaimed_actual += 1;
                std.log.warn("APP_LIFECYCLE|event=quarantine_reclaim|app_id={}|slot={}|generation={}|pid={}|reason={s}", .{
                    app_id,
                    slot,
                    gen,
                    pid,
                    reason,
                });
            }
        }
        return reclaimed_actual;
    }
};

fn isAppQuiescent(app: *App) bool {
    if (app.pidfd >= 0) {
        if (!util.pidfdExited(app.pidfd)) return false;
    } else {
        if (app.starttime > 0) {
            if (util.getProcessStartTime(app.pid) == app.starttime) return false;
        } else if (app.pid != 0 and util.processAlive(app.pid)) {
            return false;
        }
    }
    if (app.peer_pid) |peer| {
        if (peer != 0 and util.processAlive(peer)) return false;
    }
    if (app.hasActiveProducers()) return false;
    if (app.has_shm_pool and !app.pool_closed and app.shm_pool.hasObservedSharedLock()) return false;
    return true;
}

pub var quarantined_apps: QuarantineStore = .{};
var active_cleanup_jobs: std.atomic.Value(usize) = .init(0);

/// 在所有 UDS worker 已 join 后调用，确保没有新的异步任务启动。
pub fn waitForAsyncCleanup() void {
    while (active_cleanup_jobs.load(.acquire) != 0) {
        _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = std.time.ns_per_ms }, null);
    }
}

test "cleanup: shutdown barrier waits for detached jobs" {
    var completed = std.atomic.Value(bool).init(false);
    _ = active_cleanup_jobs.fetchAdd(1, .acq_rel);
    const Worker = struct {
        fn run(done: *std.atomic.Value(bool)) void {
            _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = 5 * std.time.ns_per_ms }, null);
            done.store(true, .release);
            _ = active_cleanup_jobs.fetchSub(1, .release);
        }
    };
    const thread = try std.Thread.spawn(.{}, Worker.run, .{&completed});
    defer thread.join();
    waitForAsyncCleanup();
    try std.testing.expect(completed.load(.acquire));
}

test "cleanup: quarantine retains overflow and ignores duplicate entries" {
    const apps = try std.testing.allocator.alloc(App, state.MAX_APPS + 1);
    defer std.testing.allocator.free(apps);
    var store = QuarantineStore{};
    for (apps, 0..) |*app, index| {
        app.quarantine_next = null;
        app.pool_closed = true;
        app.has_shm_pool = false;
        app.app_runtime_handle = null;
        try std.testing.expectEqual(index + 1, store.retain(app, "test_overflow"));
    }
    try std.testing.expect(store.overflow == &apps[state.MAX_APPS]);
    try std.testing.expectEqual(state.MAX_APPS + 1, store.retain(&apps[0], "test_overflow"));
    try std.testing.expectEqual(state.MAX_APPS + 1, store.retain(&apps[state.MAX_APPS], "test_overflow"));
}

test "cleanup: refused pool lock retains the App ID outside active cleanup" {
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    defer app_registry.registry.app_id_bitmap = saved_bitmap;
    app_registry.registry.app_id_bitmap.set(2);
    var app: App = undefined;
    app.app_id = 3;
    app.quarantine_next = null;
    app.has_shm_pool = false;
    app.pool_closed = true;
    app.app_runtime_handle = null;
    var store = QuarantineStore{};
    try std.testing.expectEqual(@as(?usize, null), store.retainIfSharedLockObserved(&app, false));
    try std.testing.expectEqual(@as(?usize, 1), store.retainIfSharedLockObserved(&app, true));
    try std.testing.expect(store.slots[0] == &app);
    try std.testing.expect(app_registry.registry.app_id_bitmap.isSet(2));
}

test "cleanup: outstanding UMEM lend retains App and ID" {
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    defer app_registry.registry.app_id_bitmap = saved_bitmap;
    app_registry.registry.app_id_bitmap.set(2);

    const header = try std.testing.allocator.create(zabi.shm_pool.ShmPoolHeader);
    defer std.testing.allocator.destroy(header);
    header.lend_queue_count = 1;
    header.lend_chunk_count = 4;
    header.lend_queues[0].chunk_base = 100;
    header.lend_queues[0].chunk_count = 4;
    header.lend_queues[0].free_count = .init(4);
    header.lend_queues[0].free_head = .init(zabi.shm_pool.packHead(0, 100));
    var stack = [_]u64{ 101, 102, 103, zabi.shm_pool.INVALID_CHUNK_U32 };
    var app: App = undefined;
    app.app_id = 3;
    app.quarantine_next = null;
    app.pool_closed = false;
    app.has_shm_pool = true;
    app.app_runtime_handle = null;
    app.shm_pool = undefined;
    app.shm_pool.header = header;
    app.shm_pool.lend_stack = &stack;
    app.shm_pool.mapped_size = 0;
    var store = QuarantineStore{};
    try std.testing.expectEqual(@as(?usize, null), store.retainIfLendOutstanding(&app));
    header.lend_queues[0].free_count.store(3, .release);
    try std.testing.expectEqual(@as(?usize, 1), store.retainIfLendOutstanding(&app));
    try std.testing.expect(store.slots[0] == &app);
    try std.testing.expect(app_registry.registry.app_id_bitmap.isSet(2));
}

test "cleanup: exit phases quarantine borrowed lend and preserve protocol-owned until DMA completion" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/cleanup_lend_phase_pool", .{tmp.sub_path});
    var app: App = undefined;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.shm_pool.header.lend_queue_count = 1;
    app.shm_pool.header.lend_queues[0].chunk_base = 1;
    app.shm_pool.header.lend_queues[0].chunk_count = 2;
    app.shm_pool.lendInitStack();
    // token0 模拟协议已接受、DMA 在途；token1 模拟提交前 App 崩溃遗留的 app_borrowed。
    const token0 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const token1 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    try testing.expect(app.shm_pool.transitionChunkState(0, token0.chunk_idx, token0.generation, .app_borrowed, .protocol_owned, 0, 0));
    try testing.expectEqual(@as(u32, 0), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));

    app.app_id = 3;
    app.quarantine_next = null;
    app.pool_closed = false;
    app.has_shm_pool = true;
    app.app_runtime_handle = null;
    var store = QuarantineStore{};
    try testing.expect(store.retainIfLendOutstanding(&app) != null);
    try testing.expectEqual(@as(usize, 1), store.count);

    // 提交前 app_borrowed 被转为 quarantined，避免后续被误归还/认领；protocol_owned 保持不变。
    try testing.expect(!app.shm_pool.transitionChunkState(0, token1.chunk_idx, token1.generation, .app_borrowed, .quarantined, 0, 0));
    try testing.expect(app.shm_pool.transitionChunkState(0, token1.chunk_idx, token1.generation, .quarantined, .app_borrowed, 0, 0));
    try testing.expect(app.shm_pool.lendReturnInFlightWithGen(0, token0.chunk_idx, token0.generation));
    try testing.expectEqual(@as(u32, 1), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    try testing.expect(store.retainIfLendOutstanding(&app) != null);

    // 被隔离的 app_borrowed chunk 经安全回收路径归还后，快照完整且不再触发新的保留。
    try testing.expect(app.shm_pool.lendReturnChunkForQueueWithGen(0, token1.chunk_idx, token1.generation));
    try testing.expectEqual(@as(u32, 2), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    try testing.expect(zabi.shm_pool.lendFreeStackSnapshotComplete(app.shm_pool.header, app.shm_pool.lend_stack, 0));
    try testing.expectEqual(@as(?usize, null), store.retainIfLendOutstanding(&app));
}

test "cleanup: missing lend node with full counter retains App" {
    const header = try std.testing.allocator.create(zabi.shm_pool.ShmPoolHeader);
    defer std.testing.allocator.destroy(header);
    header.lend_queue_count = 1;
    header.lend_chunk_count = 4;
    const queue = &header.lend_queues[0];
    queue.chunk_base = 100;
    queue.chunk_count = 4;
    queue.free_count = .init(4);
    // head 已从 100 前进到 101，但借用者在
    // 递减 free_count 前死亡。槽 100 不再可达。
    queue.free_head = .init(zabi.shm_pool.packHead(1, 101));
    var stack = [_]u64{ 101, 102, 103, zabi.shm_pool.INVALID_CHUNK_U32 };
    var app: App = undefined;
    app.app_id = 1;
    app.quarantine_next = null;
    app.pool_closed = false;
    app.has_shm_pool = true;
    app.app_runtime_handle = null;
    app.shm_pool = undefined;
    app.shm_pool.header = header;
    app.shm_pool.lend_stack = &stack;
    app.shm_pool.mapped_size = 0;
    var store = QuarantineStore{};
    try std.testing.expectEqual(@as(?usize, 1), store.retainIfLendOutstanding(&app));
}

test "cleanup: claimed dead pid does not authorize lend pool reset" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const header = try std.testing.allocator.create(zabi.shm_pool.ShmPoolHeader);
    defer std.testing.allocator.destroy(header);
    header.lend_queue_count = 1;
    header.lend_chunk_count = 4;
    const queue = &header.lend_queues[0];
    queue.chunk_base = 100;
    queue.chunk_count = 4;
    queue.free_count = .init(3);
    queue.free_head = .init(zabi.shm_pool.packHead(1, 101));
    var stack = [_]u64{ 101, 102, 103, zabi.shm_pool.INVALID_CHUNK_U32 };
    var app: App = undefined;
    app.app_id = 999;
    app.pid = 99999999;
    app.peer_pid = @intCast(std.os.linux.getpid());
    app.producer_refs = .init(0);
    app.quarantine_next = null;
    app.pool_closed = false;
    app.has_shm_pool = true;
    app.app_runtime_handle = null;
    app.shm_pool = undefined;
    app.shm_pool.header = header;
    app.shm_pool.lend_stack = &stack;
    app.shm_pool.mapped_size = 0;
    var store = QuarantineStore{};
    const head = queue.free_head.load(.acquire);
    try std.testing.expectEqual(@as(?usize, 1), store.retainIfLendOutstanding(&app));
    try std.testing.expectEqual(@as(u32, 3), queue.free_count.load(.acquire));
    try std.testing.expectEqual(head, queue.free_head.load(.acquire));
}

/// 在昂贵的连接回收之前撤销公共 listener 与路由发布。
/// 清理 worker 仍拥有 SessionTable/worker 拆除。
fn revokeAppPublications(app: *App) void {
    if (app.app_runtime_handle) |handle| {
        std.log.warn("APP_LIFECYCLE|event=revoke_begin|app_id={}|slot={}|generation={}|uds_worker={}|client_worker={}|listeners={}|conns={}|app_socket_fd={}", .{
            app.app_id, handle.slot, handle.generation, app.uds_worker_id, app.client_worker_id, app.listenerCount(), app.conns.items.len, app.socket_fd,
        });
    }
    _ = revokeShardDirectRoute(app);
    if (app.app_context) |ctx| {
        _ = ctx.stopIngress();
        var ports = std.ArrayList(u16).empty;
        var udp_ports = std.ArrayList(u16).empty;
        defer ports.deinit(std.heap.c_allocator);
        defer udp_ports.deinit(std.heap.c_allocator);
        for (ctx.ports.items) |port| ports.append(std.heap.c_allocator, port) catch {
            swallowed.note(.ipc_best_effort);
        };
        ctx.udp_control_lock.lock();
        for (ctx.udp_ports.items) |port| udp_ports.append(std.heap.c_allocator, port) catch {
            swallowed.note(.ipc_best_effort);
        };
        ctx.udp_control_lock.unlock();
        if (app.app_runtime_handle) |handle| {
            if (util.routerForApp(app)) |router| router.unregisterRuntime(handle) catch {
                swallowed.note(.ipc_best_effort);
            };
            const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
            for (ports.items) |port| manager.unbindPortForHandle(app.app_id, port, handle) catch {
                swallowed.note(.ipc_best_effort);
            };
            if (manager.unregisterAppStack(app.app_id)) |detached_ctx| {
                if (app.app_context == detached_ctx) app.app_context_detached = true;
            }
        }
        for (ports.items) |port| zig_api.unregisterIngressPort(port) catch {
            swallowed.note(.ipc_best_effort);
        };
        for (udp_ports.items) |port| zig_api.unregisterUdpIngressPort(port) catch {
            swallowed.note(.ipc_best_effort);
        };
    }

    var to_remove = std.ArrayList(u64).empty;
    defer to_remove.deinit(std.heap.c_allocator);
    var it = app_registry.registry.global_listeners.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* == app) to_remove.append(std.heap.c_allocator, entry.key_ptr.*) catch {
            swallowed.note(.ipc_best_effort);
        };
    }
    for (to_remove.items) |listener_id| {
        _ = app_registry.registry.global_listeners.remove(listener_id);
        app.removeListener(listener_id);
        closeTeardownListener(app, listener_id);
    }
}

fn detachAppByFd(fd: i32) ?*App {
    app_registry.registry.global_apps_lock.lock();
    var app_idx: ?usize = null;
    for (app_registry.registry.global_apps.items, 0..) |app, idx| {
        if (app.socket_fd == fd) {
            app_idx = idx;
            break;
        }
    }

    const idx = app_idx orelse {
        app_registry.registry.global_apps_lock.unlock();
        return null;
    };
    const app = app_registry.registry.global_apps.swapRemove(idx);
    state.removeDrainApp(app);
    // 在持有全局列表锁时把 App 从发布中移除，然后在任何
    // 路由撤销、worker join、SessionTable 回收或 AppRuntime
    // 销毁之前释放锁。拆除可能触碰全局 listener/app 状态，
    // 绝不能在 global_apps_lock 下运行；否则 App A 的清理会阻塞
    // App B 的 UDS/控制路径（并且此前在 listener 移除时自死锁）。
    app_registry.registry.global_apps_lock.unlock();

    // 在把昂贵拆除交给 worker 之前，把 App 从 fd 发布中移除。
    // 这样复用的 fd 不会解析到旧 App。
    state.removeAppFromWorker(fd);
    txd.tables.tx_schedule_dirty = true;
    _ = app.beginStopping();
    // App 可能仍有被睡眠目标 QueueOwner 持有的 TX 描述符。
    // 在唤醒所有目标前发布 stop，使它们正常的
    // 过期条目路径释放生产者引用。
    state.wakeAllTxDispatch();
    return app;
}

/// 一个 webserver 拥有多个 UDS 连接，而 App 只存储一个规范
/// 注册 fd。若辅助连接在对端已退出后报告 EOF，
/// 通过 SO_PEERCRED PID 恢复 App；存活的
/// 对端保持不变，因为一条辅助通道可能独立关闭。
fn isSameKernelPeer(app: *const App, pid: i32) bool {
    return app.peer_pid != null and app.peer_pid.? == pid;
}

test "cleanup: auxiliary peer matching requires kernel identity" {
    var app: App = undefined;
    app.pid = 1234;
    app.peer_pid = null;
    try std.testing.expect(!isSameKernelPeer(&app, 1234));
    app.peer_pid = 4321;
    try std.testing.expect(!isSameKernelPeer(&app, 1234));
    try std.testing.expect(isSameKernelPeer(&app, 4321));
}

fn detachAppByFdOrDeadPeer(fd: i32) ?*App {
    if (detachAppByFd(fd)) |app| return app;
    const pid = util.peerPid(fd) orelse return null;
    if (util.processAlive(pid)) return null;
    const app = blk: {
        app_registry.registry.global_apps_lock.lock();
        defer app_registry.registry.global_apps_lock.unlock();
        var found: ?*App = null;
        for (app_registry.registry.global_apps.items) |app_item| {
            if (isSameKernelPeer(app_item, pid)) {
                found = app_item;
                break;
            }
        }
        const app_item = found orelse break :blk null;
        for (app_registry.registry.global_apps.items, 0..) |candidate, index| {
            if (candidate == app_item) {
                _ = app_registry.registry.global_apps.swapRemove(index);
                break;
            }
        }
        state.removeDrainApp(app_item);
        break :blk app_item;
    } orelse return null;

    state.removeAppFromWorker(app.socket_fd);
    txd.tables.tx_schedule_dirty = true;
    _ = app.beginStopping();
    state.wakeAllTxDispatch();
    std.log.warn("App peer exited on auxiliary fd={}, recovered app_id={} pid={} via SO_PEERCRED", .{ fd, app.app_id, pid });
    return app;
}

fn stopDetachedAppWork(app: *App) void {
    if (app.app_context) |ctx| {
        _ = ctx.stopIngress();
        ctx.stack_runtime.protocol.context.stopRxProducers();
        // 拒绝待执行命令并等已执行命令发布完成，解除同步调用方的等待。
        ctx.stopWorkers();
    }
    // App 已撤销生产者准入。先让既有派发者退出，再由清理线程独占收割异步批次。
    state.wakeAllTxDispatch();
    app.waitForProducers();
    @import("tx_drain_batch_async.zig").shutdownLentAsync(app);
    // 异步 slot 持有的 ingress 引用由收割释放，不能在收割前等待它们归零。
    if (app.app_context) |ctx| ctx.waitForIngress();
}

test "cleanup: rejected async TX releases ingress before detached App teardown waits" {
    const testing = std.testing;
    const context_mod = @import("../../runtime/app/app_context.zig");
    const runtime_mod = @import("../../runtime/app/app_runtime.zig");
    const lane_mod = @import("../../runtime/app/lent_async_lane.zig");
    var cfg = @import("../../config.zig").global;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const runtime = try runtime_mod.AppRuntime.create(testing.allocator, 833, 1033, cfg);
    const ctx = try context_mod.AppContext.init(testing.allocator, 833, runtime);
    defer ctx.deinit();
    var lane = lane_mod.LentAsyncState{};
    try lane.init(testing.allocator);
    defer lane.deinit(testing.allocator);

    var app: App = undefined;
    app.app_id = 833;
    app.app_context = ctx;
    app.lent_async = &lane;
    app.producer_refs = .init(0);
    app.stopping = .init(false);
    ctx.is_running.store(true, .release);
    runtime.protocol.enableProtocolCommandLane();
    const slot = lane.acquireSlot() orelse return error.TestUnexpectedResult;
    slot.count = 0;
    slot.gate_index = 0;
    slot.submitted_ts_ns = 1;
    try testing.expect(lane.tryGateAcquire(0, slot));
    try testing.expect(ctx.retainIngress());
    slot.ingress = ctx;
    slot.command = .{
        .kind = .send_lent_batch,
        .handle = 0,
        .data = &.{},
        .async_done = true,
        .done_queue = &lane.done.?,
    };
    runtime.protocol.enqueueProtocolCommand(&slot.command) catch |err| {
        ctx.releaseIngress();
        return err;
    };
    lane.pending = 1;
    lane.noteSubmitted(1, 0);
    try testing.expect(app.beginStopping());
    stopDetachedAppWork(&app);
    try testing.expectEqual(@as(u32, 0), ctx.ingress_refs.load(.acquire));
    try testing.expectEqual(@as(usize, 0), lane.pending);
    try testing.expect(!slot.in_use);
}

fn cleanupDetachedApp(worker_id: u16, app: *App, publications_revoked: bool, is_crash: bool) void {
    stopDetachedAppWork(app);

    // D4.4: AppShard worker 已停止；在 lend outstanding/quarantine 评估前
    // 回收 direct TX 的 pending 与未消费 lane（copy buffer/lent chunk），
    // 否则残留 app_borrowed chunk 会使 retainIfLendOutstanding 永久保留 App。
    if (app.app_context) |ctx| {
        if (app.shard_direct_fd >= 0) {
            const queue_count: u32 = @max(ctx.stack_runtime.cfg.af_xdp_queue_count, 1);
            for (ctx.stack_runtime.app_shards, 0..) |*shard, idx| {
                @import("../../runtime/app/shard_direct_cleanup.zig").releaseUnconsumedForShard(
                    app,
                    @intCast(idx),
                    shard.direct_tx_pending[0..],
                    &shard.direct_tx_pending_mask,
                    queue_count,
                );
            }
        }
    }

    // 这仅检测此刻观察到的锁与租约；它并不能
    // 证明继承映射在未观察到时处于静默。
    // 在连接或 buffer 拆除可能触碰 pool 前保留。
    // 保留前缓存 app_id，避免另一线程并发回收时的 UAF。
    const app_id = app.app_id;
    const lock_observed = if (app.has_shm_pool and !app.pool_closed) app.shm_pool.hasObservedSharedLock() else false;
    if (quarantined_apps.retainIfSharedLockObserved(app, lock_observed)) |retained| {
        std.log.warn("APP_LIFECYCLE|event=quarantined|app_id={}|reason=observed_shared_lock|retained_apps={}", .{ app_id, retained });
        return;
    }
    if (quarantined_apps.retainIfLendOutstanding(app)) |retained| {
        std.log.warn("APP_LIFECYCLE|event=quarantined|app_id={}|reason=observed_umem_lend|retained_apps={}", .{ app_id, retained });
        return;
    }

    _ = completeTeardownApp(worker_id, app, publications_revoked, is_crash);
    _ = quarantined_apps.tryReclaimQuiescentApps();
}

fn completeTeardownApp(worker_id: u16, app: *App, publications_revoked: bool, is_crash: bool) bool {
    var cleanup_failed = false;
    if (!revokeShardDirectRoute(app)) cleanup_failed = true;
    // 在移除 Manager 可见性或释放运行时槽之前撤销
    // 权威路由。完整句柄防止过期的 App
    // 拆除撤销替换代际。
    var bound_ports = std.ArrayList(u16).empty;
    var bound_udp_ports = std.ArrayList(u16).empty;
    defer bound_ports.deinit(std.heap.c_allocator);
    defer bound_udp_ports.deinit(std.heap.c_allocator);
    if (!publications_revoked) {
        if (app.app_context) |ctx| {
            for (ctx.ports.items) |port| bound_ports.append(std.heap.c_allocator, port) catch {
                swallowed.note(.ipc_best_effort);
            };
            ctx.udp_control_lock.lock();
            for (ctx.udp_ports.items) |port| bound_udp_ports.append(std.heap.c_allocator, port) catch {
                swallowed.note(.ipc_best_effort);
            };
            ctx.udp_control_lock.unlock();
            if (app.app_runtime_handle) |handle| {
                if (util.routerForApp(app)) |router| {
                    router.unregisterRuntime(handle) catch |err| switch (err) {
                        error.RuntimeUnavailable => {},
                        else => {
                            cleanup_failed = true;
                            std.log.warn("App route revoke app_id={} handle={any} err={any}", .{ app.app_id, handle, err });
                        },
                    };
                }
                const manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
                for (bound_ports.items) |port| {
                    manager.unbindPortForHandle(app.app_id, port, handle) catch |err| switch (err) {
                        error.NotOwner => {},
                        else => {
                            cleanup_failed = true;
                            std.log.warn("App projection revoke app_id={} port={} err={any}", .{ app.app_id, port, err });
                        },
                    };
                }
            }
        }
    }

    // 在触碰 pool 前停止新的派发者。先清除映射
    // 再关闭 fd，使并发查找无法使用复用的 fd。
    const rt = zig_api.runtimeHandle();
    for (app.conns.items) |conn_id| {
        const handle_class = zig_api.classifyHandle(conn_id);
        if (handle_class == .active_app or handle_class == .legacy_app) {
            const fds = app.removeRuntimeConn(conn_id);
            if (fds.rx != -1) _ = std.os.linux.close(fds.rx);
            if (fds.tx != -1) _ = std.os.linux.close(fds.tx);
            if (is_crash) {
                zig_api.abort(conn_id) catch {
                    _ = zig_api.close(conn_id) catch {
                        swallowed.note(.ipc_best_effort);
                    };
                };
            } else {
                _ = zig_api.close(conn_id) catch {
                    swallowed.note(.ipc_best_effort);
                };
            }
            continue;
        }
        if (handle_class != .legacy_physical) {
            // 路由/运行时撤销会有意让未完成的不透明
            // App 句柄在清理 worker 到达连接列表前过期。
            // 从 App 的视角它们已是终态；不要保留整个 App 或
            // 无限重试拆除。避免任何物理算术或 close 调用，
            // 以失败关闭。
            continue;
        }
        const shard = Handle.decodeShard(conn_id);
        const local_id = Handle.decodeLocalId(conn_id);
        // P2-fix: 清理 terminal pending 状态。app 已停止，terminal 事件无法投递，
        // 若不清理则 terminalIsPending() 永远为 true，cleanupClosedConns 无法回收 slot。
        if (shard < rt.shards.len) {
            if (rt.shards[shard].sessionTable().getConnByHandle(conn_id)) |conn| {
                conn.clearTerminalPending();
            }
        }
        if (io.indexConnSlot(shard, local_id)) |slot| {
            // P0-fix: per-shard 锁保护 conn_apps 写入。
            conn_state.tables.conn_apps_locks[slot.shard].lock();
            conn_state.tables.conn_apps[slot.shard][slot.local_id] = null;
            conn_state.tables.conn_apps_locks[slot.shard].unlock();
        }
    }

    state.releaseUndeliveredAppEvents(app);
    const rx_reclaimed = app.drainCommittedRxBuffers();
    std.log.warn("APP_LIFECYCLE|event=rx_reclaim|app_id={}|pid={}|is_crash={}|rx_bufs={}", .{
        app.app_id, app.pid, is_crash, rx_reclaimed,
    });

    for (app.conns.items) |conn_id| {
        if (zig_api.classifyHandle(conn_id) != .legacy_physical) continue;
        const shard = Handle.decodeShard(conn_id);
        const local_id = Handle.decodeLocalId(conn_id);
        if (shard < rt.shards.len) {
            rt.shards[shard].sessionTable().clearPendingReplayForHandle(conn_id);
        }
        if (io.indexConnSlot(shard, local_id)) |slot| {
            // P0-fix: per-shard 锁保护 eventfds 读写。
            conn_state.tables.conn_apps_locks[slot.shard].lock();
            const rx_efd = conn_state.tables.conn_rx_eventfds[slot.shard][slot.local_id];
            const tx_efd = conn_state.tables.conn_tx_eventfds[slot.shard][slot.local_id];
            const is_shared = (app.rx_efd == rx_efd and rx_efd >= 0);

            if (!is_shared) {
                // P2-OPT: 归还 eventfd 到池，避免 close syscall。
                const target_worker = if (app.uds_worker_id < state.UDS_WORKER_COUNT)
                    app.uds_worker_id
                else if (worker_id < state.UDS_WORKER_COUNT)
                    worker_id
                else
                    state.UDS_WORKER_COUNT;
                if (rx_efd != -1 and tx_efd != -1) {
                    if (target_worker < state.UDS_WORKER_COUNT) {
                        eventfd_pool.eventfd_pools[target_worker].release(rx_efd, tx_efd);
                    } else {
                        _ = std.os.linux.close(rx_efd);
                        _ = std.os.linux.close(tx_efd);
                    }
                } else {
                    if (rx_efd != -1) _ = std.os.linux.close(rx_efd);
                    if (tx_efd != -1) _ = std.os.linux.close(tx_efd);
                }
            }
            conn_state.tables.conn_rx_eventfds[slot.shard][slot.local_id] = -1;
            conn_state.tables.conn_tx_eventfds[slot.shard][slot.local_id] = -1;
            conn_state.tables.conn_apps_locks[slot.shard].unlock();
        }

        if (is_crash) {
            zig_api.abort(conn_id) catch {
                _ = zig_api.close(conn_id) catch {
                    swallowed.note(.ipc_best_effort);
                };
            };
        } else {
            _ = zig_api.close(conn_id) catch {
                swallowed.note(.ipc_best_effort);
            };
        }
    }
    state.markTxEpollRegistryDirty();

    var to_remove = std.ArrayList(u64).empty;
    defer to_remove.deinit(std.heap.c_allocator);

    if (!publications_revoked) {
        var it = app_registry.registry.global_listeners.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* == app) {
                to_remove.append(std.heap.c_allocator, entry.key_ptr.*) catch {
                    swallowed.note(.ipc_best_effort);
                };
            }
        }
    }

    for (to_remove.items) |lid| {
        _ = app_registry.registry.global_listeners.remove(lid);
        app.removeListener(lid);
        closeTeardownListener(app, lid);
    }

    if (!publications_revoked) {
        for (bound_ports.items) |port| {
            zig_api.unregisterIngressPort(port) catch |err| {
                cleanup_failed = true;
                std.log.warn("App ingress revoke app_id={} port={} err={any}", .{ app.app_id, port, err });
            };
        }
        for (bound_udp_ports.items) |port| {
            zig_api.unregisterUdpIngressPort(port) catch |err| {
                cleanup_failed = true;
                std.log.warn("App UDP ingress revoke app_id={} port={} err={any}", .{ app.app_id, port, err });
            };
        }
    }
    if (cleanup_failed) {
        app_registry.registry.global_apps_lock.lock();
        app_registry.registry.global_apps.append(std.heap.c_allocator, app) catch |err| {
            std.log.err("App cleanup could not retain residual app_id={} err={any}", .{ app.app_id, err });
        };
        state.addDrainApp(app) catch |err| {
            std.log.err("App cleanup could not restore drain publication app_id={} err={any}", .{ app.app_id, err });
        };
        app_registry.registry.global_apps_lock.unlock();
        state.addAppToWorker(app.socket_fd, app) catch |err| {
            std.log.err("App cleanup could not restore fd mapping app_id={} err={any}", .{ app.app_id, err });
        };
        std.log.err("App app_id={} retained for cleanup retry", .{app.app_id});
        return false;
    }
    if (app.app_runtime_handle) |handle| {
        std.log.warn("APP_LIFECYCLE|event=cleanup_complete|app_id={}|slot={}|generation={}|listeners={}|conns={}|cleanup_failed={}", .{
            app.app_id, handle.slot, handle.generation, app.listenerCount(), app.conns.items.len, cleanup_failed,
        });
    }
    std.log.info("App app_id={} pid={} fd={} exited, cleaned up {} conns", .{ app.app_id, app.pid, app.socket_fd, app.conns.items.len });
    const reclaim_stats = CascadeReaper.reclaimApp(app, is_crash);
    _ = reclaim_stats;
    if (app.tx_efd >= 0) {
        conn_state.tables.app_tx_epoll_mutex.lock();
        if (conn_state.tables.app_tx_epoll_source_slots.fetchRemove(app.tx_efd)) |entry| {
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
    app_registry.registry.global_apps_lock.lock();
    state.clearAppTxSchedule(app);
    state.releaseAppId(app.app_id);
    app_registry.registry.global_apps_lock.unlock();
    state.markTxEpollRegistryDirty();
    app.deinit();
    std.heap.c_allocator.destroy(app);
    return true;
}

pub fn cleanupAppByFdExt(worker_id: u16, fd: i32, is_crash: bool) void {
    if (detachAppByFdOrDeadPeer(fd)) |app| {
        revokeAppPublications(app);
        cleanupDetachedApp(worker_id, app, true, is_crash);
    }
}

pub fn cleanupAppByFd(worker_id: u16, fd: i32) void {
    cleanupAppByFdExt(worker_id, fd, true);
}

fn cleanupJobMain(job: *CleanupJob) void {
    defer _ = active_cleanup_jobs.fetchSub(1, .release);
    defer std.heap.c_allocator.destroy(job);
    cleanupDetachedApp(job.worker_id, job.app, job.publications_revoked, job.is_crash);
}

/// 立即分离，然后在 UDS epoll worker 之外执行连接/session 回收。
/// 当 App A 的大型连接集正在回收时，App B 必须保持
/// 控制面可响应。
pub fn cleanupAppByFdAsyncExt(worker_id: u16, fd: i32, is_crash: bool) void {
    std.log.warn("cleanupAppByFdAsyncExt called: worker_id={} fd={}", .{ worker_id, fd });
    const app = detachAppByFdOrDeadPeer(fd) orelse {
        std.log.warn("cleanupAppByFdAsyncExt: detachAppByFdOrDeadPeer returned null for fd={}", .{fd});
        return;
    };
    revokeAppPublications(app);
    const job = std.heap.c_allocator.create(CleanupJob) catch |err| {
        std.log.err("async App cleanup allocation failed fd={} err={any}; completing synchronously", .{ fd, err });
        cleanupDetachedApp(worker_id, app, true, is_crash);
        return;
    };
    job.* = .{ .worker_id = worker_id, .app = app, .publications_revoked = true, .is_crash = is_crash };
    _ = active_cleanup_jobs.fetchAdd(1, .acq_rel);
    var thread = std.Thread.spawn(.{}, cleanupJobMain, .{job}) catch |err| {
        _ = active_cleanup_jobs.fetchSub(1, .release);
        std.heap.c_allocator.destroy(job);
        std.log.err("async App cleanup thread failed fd={} err={any}; completing synchronously", .{ fd, err });
        cleanupDetachedApp(worker_id, app, true, is_crash);
        return;
    };
    thread.detach();
}

pub fn cleanupAppByFdAsync(worker_id: u16, fd: i32) void {
    cleanupAppByFdAsyncExt(worker_id, fd, true);
}

test "cleanup: direct App retirement preserves legacy peer and rejects old handle after reuse" {
    const testing = std.testing;
    const linux = std.os.linux;
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const context_mod = @import("../../runtime/app/app_context.zig");
    const app_handle = @import("../../runtime/app/app_handle.zig");
    const handler = @import("handler.zig");
    const sd = zabi.shard_direct_shm;
    const manager = context_mod.getAppStackManager();

    try testing.expect(!state.shared.uds_running.load(.acquire));
    for (&state.shared.worker_apps) |*map| map.* = .init(std.heap.c_allocator);
    defer for (&state.shared.worker_apps) |*map| {
        map.deinit();
        map.* = .init(std.heap.c_allocator);
    };

    const FixtureApp = struct {
        fn publish(app_manager: *context_mod.AppStackManager, path: []const u8, fd: i32) !*App {
            const cfg = @import("../../config.zig").Config{ .backend = .tap, .app_shard_count = 1 };
            const id = state.allocateAppId() orelse return error.TestUnexpectedResult;
            errdefer state.releaseAppId(id);
            const handle = try app_manager.allocateRuntimeHandle(1);
            const ctx = try app_manager.createAppContextWithHandle(id, handle, &cfg);
            errdefer app_manager.destroyAppContext(id);
            const app = try std.heap.c_allocator.create(App);
            errdefer std.heap.c_allocator.destroy(app);
            app.* = try fixture.makeUdsTestAppAt(path);
            app.app_id = id;
            app.socket_fd = fd;
            app.uds_worker_id = state.workerForClientFd(fd);
            app.app_runtime_handle = handle;
            app.app_context = ctx;
            errdefer app.deinit();
            app_registry.registry.global_apps_lock.lock();
            defer app_registry.registry.global_apps_lock.unlock();
            try app_registry.registry.global_apps.append(std.heap.c_allocator, app);
            errdefer _ = app_registry.registry.global_apps.pop();
            try state.addDrainApp(app);
            errdefer state.removeDrainApp(app);
            try state.addAppToWorker(fd, app);
            return app;
        }
    };

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_a_buf: [128]u8 = undefined;
    var path_b_buf: [128]u8 = undefined;
    const path_a = try std.fmt.bufPrintZ(&path_a_buf, ".zig-cache/tmp/{s}/direct", .{tmp.sub_path});
    const path_b = try std.fmt.bufPrintZ(&path_b_buf, ".zig-cache/tmp/{s}/legacy", .{tmp.sub_path});
    const pair_a = try fixture.UdsPair.open();
    defer pair_a.close();
    const pair_b = try fixture.UdsPair.open();
    defer pair_b.close();
    const a = try FixtureApp.publish(manager, path_a, pair_a.server);
    var a_published = true;
    defer if (a_published) cleanupAppByFd(0, pair_a.server);
    const b = try FixtureApp.publish(manager, path_b, pair_b.server);
    defer cleanupAppByFd(0, pair_b.server);

    const handle_a = a.app_runtime_handle.?;
    const token_a = try app_handle.global().bind(handle_a, .conn, 0, 1);
    try testing.expectEqual(zig_api.HandleClass.active_app, zig_api.classifyHandle(token_a));
    const id_a = a.app_id;
    const context_a = a.app_context.?;
    const attachment = try @import("shard_direct_attach.zig").create(@intCast(id_a), handle_a.generation, 1, 1, 0, 4);
    a.shard_direct_fd = attachment.fd;
    a.shard_direct_mapping = attachment.mapping;
    a.shard_direct_layout = attachment.layout;
    // 独立 client 映射存活到 daemon 解除其映射后，用于核对归还结果。
    const raw = linux.mmap(null, attachment.layout.total_size, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, attachment.fd, 0);
    if (linux.errno(raw) != .SUCCESS) return error.TestUnexpectedResult;
    const mapped: [*]align(4096) u8 = @ptrFromInt(raw);
    const region = mapped[0..attachment.layout.total_size];
    defer std.posix.munmap(region);
    var client_pool = try zabi.shm_pool.ShmPool.createOrOpen(path_a, 4, 64, 4, false);
    defer client_pool.close();
    const free_before_submit = client_pool.header.free_stack_top;
    const buf = a.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    sd.slotDescPtr(region, attachment.layout, 0, 0).* = .{
        .conn_id = token_a,
        .buf_index = buf,
        .len = 8,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    const lane = sd.laneControlPtr(region, attachment.layout, 0);
    lane.write_index.store(1, .release);

    // 保留真实 ingress 引用，使 teardown 在拆除发布后等待，直到 B 完成 IPC。
    try testing.expect(context_a.retainIngress());
    {
        const thread = std.Thread.spawn(.{}, cleanupAppByFd, .{ a.uds_worker_id, pair_a.server }) catch |err| {
            context_a.releaseIngress();
            return err;
        };
        a_published = false;
        defer {
            context_a.releaseIngress();
            thread.join();
        }
        const deadline = common_util.monotonicNowNs() + 3 * std.time.ns_per_s;
        while (manager.getAppContextForRuntimeHandle(handle_a) != null) {
            if (common_util.monotonicNowNs() >= deadline) return error.TestDetachTimedOut;
            _ = linux.nanosleep(&.{ .sec = 0, .nsec = std.time.ns_per_ms }, null);
        }
        try expectRetiredTestHandle(token_a);
        try testing.expectEqual(@as(u64, 0), lane.read_index.load(.acquire));
        try testing.expectEqual(@as(u32, 1), client_pool.ref_counts[buf].load(.acquire));
        const req = zabi.ipc.GetDnsConfigReq{};
        try fixture.sendRawUdsRecord(pair_b.client, .{ .msg_type = .get_dns_config, .len = @sizeOf(@TypeOf(req)) }, std.mem.asBytes(&req));
        try handler.handleClientCommand(b.uds_worker_id, pair_b.server);
        const response = try fixture.receiveDaemonRecord(zabi.ipc.GetDnsConfigResp, pair_b.client, .get_dns_config);
        try testing.expectEqual(@as(i32, 0), response.status);
        try testing.expectEqual(@as(i32, -1), b.shard_direct_fd);
    }

    try testing.expectEqual(@as(u64, 1), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(u32, 0), client_pool.ref_counts[buf].load(.acquire));
    try testing.expectEqual(free_before_submit, client_pool.header.free_stack_top);
    try testing.expectEqual(linux.E.BADF, linux.errno(linux.fcntl(attachment.fd, linux.F.GETFD, 0)));
    try tmp.dir.access(testing.io, "legacy", .{});
    try testing.expectError(error.FileNotFound, tmp.dir.access(testing.io, "direct", .{}));

    const replacement = try FixtureApp.publish(manager, path_a, pair_a.server);
    defer cleanupAppByFd(0, pair_a.server);
    const next = replacement.app_runtime_handle.?;
    try testing.expectEqual(id_a, replacement.app_id);
    try testing.expectEqual(handle_a.slot, next.slot);
    try testing.expect(handle_a.generation != next.generation);
    try expectRetiredTestHandle(token_a);
    const token_next = try app_handle.global().bind(next, .conn, 0, 1);
    const retained = (try @import("../../abi/zig_api_handles.zig").resolveAppContextForHandle(token_next)) orelse return error.TestUnexpectedResult;
    defer retained.releaseIngress();
    try testing.expectEqual(replacement.app_context.?, retained);
}

fn expectRetiredTestHandle(token: u64) !void {
    const ctx = @import("../../abi/zig_api_handles.zig").resolveAppContextForHandle(token) catch |err| {
        try std.testing.expectEqual(error.BadFd, err);
        return;
    };
    if (ctx) |retained| retained.releaseIngress();
    return error.TestUnexpectedResult;
}
