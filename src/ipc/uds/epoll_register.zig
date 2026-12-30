//! UDS epoll 注册/兴趣管理（epoll_register）
//! 从 server.zig 拆分：epoll fd 增删、TX eventfd 注册、listener 重试定时器、
//! 待处理 accept 重试。跨组调用 completion_scan 的 AppRuntime 排空。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const app_registry = @import("app_registry.zig");
const worker_tables = @import("worker_tables.zig");
const retry_wake = @import("retry_wake.zig");
const io = @import("io.zig");
const zabi = @import("zlstack_abi");
const Handle = zabi.Handle;
const app_mod = @import("app.zig");
const completion_scan = @import("completion_scan.zig");
const monotonicNowNs = @import("server.zig").monotonicNowNs;

const App = app_mod.App;
const AppContextAlias = @import("../../runtime/app/app_context.zig").AppContext;
const zig_api = @import("../../abi/zig_api.zig");
const conn_install = @import("conn_install.zig");
const shm_forward = @import("shm_forward.zig");
const app_handle = @import("../../runtime/app/app_handle.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const util = @import("util.zig");
const swallowed = @import("../../common/swallowed.zig");
const zig_api_peer = @import("../../abi/zig_api_peer.zig");

pub const ACCEPT_BACKPRESSURE_WATERMARK_PCT: u32 = 85;

fn drainAcceptToShmRing(app: *App, listener_id: u64, max_accept: usize) struct { pushed: usize, done: bool } {
    if (app.rx_efd < 0 or app.tx_efd < 0) return .{ .pushed = 0, .done = false };
    // 方案 07B: 85% 水位限流。当控制环水位达到 85% 时，停止主动从内核/引擎拉取连接，施加背压
    if (app.shm_pool.isAcceptWatermarkHighTrusted(ACCEPT_BACKPRESSURE_WATERMARK_PCT)) {
        return .{ .pushed = 0, .done = false };
    }

    var pushed_count: usize = 0;
    const queue_count = @max(cfg_injection.get().af_xdp_queue_count, 1);
    var done = false;
    var conn_batch: [64]u64 = undefined;
    var entry_batch: [64]zabi.shm_control.AppAcceptEntry = undefined;

    while (pushed_count < max_accept) {
        if (app.shm_pool.isAcceptWatermarkHighTrusted(ACCEPT_BACKPRESSURE_WATERMARK_PCT)) break;
        const want = @min(max_accept - pushed_count, conn_batch.len);
        var pulled = zig_api.acceptBatch(listener_id, conn_batch[0..want]);
        if (pulled == 0) {
            const single = zig_api.accept(listener_id) catch |err| {
                if (err == error.WouldBlock) {
                    done = true;
                } else {
                    util.recordAcceptFailure(err, listener_id);
                }
                break;
            };
            conn_batch[0] = single;
            pulled = 1;
        }

        var entry_count: usize = 0;
        for (conn_batch[0..pulled]) |conn_id| {
            pipeline.incCtrlAcceptProcessed();

            const pending_sessions = conn_install.installConnAppStateNoSignal(app, conn_id, app.rx_efd, app.tx_efd);
            const shard_idx = if (app_handle.resolve(conn_id)) |b| b.shard_index else Handle.decodeShard(conn_id);
            const queue_id: u8 = @intCast(shard_idx % queue_count);

            var entry = zabi.shm_control.AppAcceptEntry{
                .conn_id = conn_id,
                .listener_id = listener_id,
                .local_addr = std.mem.zeroes(zabi.net_addr.SocketAddr),
                .remote_addr = std.mem.zeroes(zabi.net_addr.SocketAddr),
                .rx_ring_offset = 0,
                .tx_ring_offset = 0,
                .shard_id = @intCast(shard_idx),
                .queue_id = queue_id,
            };
            const peer = zig_api_peer.connPeerInfo(conn_id);
            if (peer.family == 2) {
                entry.remote_addr = zabi.net_addr.SocketAddr.fromIpv4(peer.ip4, std.mem.bigToNative(u16, peer.port));
            } else if (peer.family == 10) {
                entry.remote_addr = zabi.net_addr.SocketAddr.fromIpv6(peer.ip6, std.mem.bigToNative(u16, peer.port));
            }
            entry.setPeerGeneration(peer.generation);
            entry_batch[entry_count] = entry;
            entry_count += 1;

            if (pending_sessions) |sessions| {
                shm_forward.replayPendingForConn(sessions, conn_id);
            }
        }
        if (entry_count > 0) {
            const ctrl_pushed = app.shm_pool.pushAcceptBatchTrusted(entry_batch[0..entry_count]);
            pushed_count += ctrl_pushed;
            if (ctrl_pushed < entry_count) {
                // 没有旧式 accept ring 回退：未交付的连接
                // 会被关闭，使 app 看不到半安装的 accept。
                for (entry_batch[ctrl_pushed..entry_count]) |entry| {
                    zig_api.close(entry.conn_id) catch {
                        swallowed.note(.ipc_best_effort);
                    };
                    util.recordAcceptFailure(error.WouldBlock, listener_id);
                }
            }
        }
    }
    if (pushed_count > 0) {
        state.markTxEpollRegistryDirty();
        state.signalRetryWorkForApp(app);
        state.signalDeliveryWorkForApp(app);
        if (app.rx_efd >= 0) {
            const one: u64 = 1;
            _ = std.os.linux.write(app.rx_efd, @ptrCast(&one), @sizeOf(u64));
        }
    }
    return .{ .pushed = pushed_count, .done = done };
}

pub fn addEpollFd(epoll_fd: i32, fd: i32, events: u32) void {
    var event = std.os.linux.epoll_event{ .events = events, .data = .{ .fd = fd } };
    _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_ADD, @intCast(fd), @intFromPtr(&event));
}
fn setClientInterest(epoll_fd: i32, fd: i32, wants_read: bool, wants_write: bool) void {
    const events = std.os.linux.EPOLL.RDHUP |
        (if (wants_read) @as(u32, std.os.linux.EPOLL.IN) else 0) |
        (if (wants_write) @as(u32, std.os.linux.EPOLL.OUT) else 0);
    var event = std.os.linux.epoll_event{
        .events = events,
        .data = .{ .fd = fd },
    };
    _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_MOD, @intCast(fd), @intFromPtr(&event));
}
pub fn drainEventFd(fd: i32) void {
    var count: u64 = undefined;
    while (true) {
        const rc = std.os.linux.read(fd, @ptrCast(&count), @sizeOf(u64));
        const err = std.os.linux.errno(rc);
        if (err == .AGAIN or err == .SUCCESS) return;
        if (err != .INTR) return;
    }
}
pub fn registerTxEventFds(epoll_fd: i32) void {
    // P0-FIX 2026-08-04: 只遍历活跃连接（app.conns），不再全扫描
    // MAX_SHARDS × MAX_CONNS_PER_SHARD（16384×5=81920 槽）。
    // 全扫描在高压下每轮消耗 worker 0 全部 CPU，导致 accept_conn/close_conn
    // IPC 处理延迟、close_backlog 积压（c200 劣化根因）。
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    for (app_registry.registry.global_apps.items) |app| {
        if (app.stopping.load(.acquire)) continue;
        // P0-PERF: 若 app 拥有共享 tx_efd，只需注册该单一 fd 到 epoll，完全跳过逐连接遍历与 dup
        if (app.tx_efd >= 0) {
            conn_state.tables.app_tx_epoll_mutex.lock();
            const existing_epoll_fd = conn_state.tables.app_tx_epoll_source_slots.get(app.tx_efd);
            var is_registered_for_this_app = false;
            if (existing_epoll_fd) |efd| {
                if (conn_state.tables.app_tx_epoll_fd_slots.get(efd) == app) {
                    is_registered_for_this_app = true;
                } else {
                    _ = conn_state.tables.app_tx_epoll_source_slots.remove(app.tx_efd);
                    _ = conn_state.tables.app_tx_epoll_fd_slots.remove(efd);
                    _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(efd), 0);
                    _ = std.os.linux.close(efd);
                }
            }
            conn_state.tables.app_tx_epoll_mutex.unlock();
            if (!is_registered_for_this_app) {
                const dup_raw = std.os.linux.syscall1(std.os.linux.SYS.dup, @intCast(app.tx_efd));
                if (std.os.linux.errno(dup_raw) == .SUCCESS) {
                    const epoll_tx_fd: i32 = @intCast(dup_raw);
                    var event = std.os.linux.epoll_event{ .events = std.os.linux.EPOLL.IN, .data = .{ .fd = epoll_tx_fd } };
                    const rc = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_ADD, @intCast(epoll_tx_fd), @intFromPtr(&event));
                    if (std.os.linux.errno(rc) == .SUCCESS) {
                        conn_state.tables.app_tx_epoll_mutex.lock();
                        conn_state.tables.app_tx_epoll_source_slots.put(app.tx_efd, epoll_tx_fd) catch {
                            conn_state.tables.app_tx_epoll_mutex.unlock();
                            _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
                            _ = std.os.linux.close(epoll_tx_fd);
                            continue;
                        };
                        conn_state.tables.app_tx_epoll_fd_slots.put(epoll_tx_fd, app) catch {
                            _ = conn_state.tables.app_tx_epoll_source_slots.remove(app.tx_efd);
                            conn_state.tables.app_tx_epoll_mutex.unlock();
                            _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
                            _ = std.os.linux.close(epoll_tx_fd);
                            continue;
                        };
                        conn_state.tables.app_tx_epoll_mutex.unlock();
                    } else {
                        _ = std.os.linux.close(epoll_tx_fd);
                    }
                }
            }
            continue;
        }

        // 回退逻辑：legacy per-connection eventfd 注册
        {
            const AppTxDuplicate = struct {
                source_fd: i32,
                epoll_fd: i32,
            };
            var duplicates: [4096]AppTxDuplicate = undefined;
            var duplicate_count: usize = 0;
            var truncated = false;

            // 在持有 conns_lock 时 dup，确保源 fd 不会在
            // 查找与 dup() 之间被关闭并复用。副本
            // 在锁释放后仍然有效；epoll_ctl 与 hashmap
            // 操作有意保持在该 App 锁之外。
            app.conns_lock.lock();
            var app_it = app.runtime_conn_tx_eventfds.iterator();
            while (app_it.next()) |entry| {
                const tx_fd = entry.value_ptr.*;
                if (tx_fd == -1) continue;
                conn_state.tables.app_tx_epoll_mutex.lock();
                const already_has = conn_state.tables.app_tx_epoll_source_slots.contains(tx_fd);
                conn_state.tables.app_tx_epoll_mutex.unlock();
                if (already_has) continue;
                const dup_raw = std.os.linux.syscall1(std.os.linux.SYS.dup, @intCast(tx_fd));
                if (std.os.linux.errno(dup_raw) != .SUCCESS) continue;
                if (duplicate_count == duplicates.len) {
                    _ = std.os.linux.close(@intCast(dup_raw));
                    truncated = true;
                    continue;
                }
                duplicates[duplicate_count] = .{
                    .source_fd = tx_fd,
                    .epoll_fd = @intCast(dup_raw),
                };
                duplicate_count += 1;
            }
            app.conns_lock.unlock();

            for (duplicates[0..duplicate_count]) |duplicate| {
                const epoll_tx_fd = duplicate.epoll_fd;
                var event = std.os.linux.epoll_event{ .events = std.os.linux.EPOLL.IN, .data = .{ .fd = epoll_tx_fd } };
                const rc = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_ADD, @intCast(epoll_tx_fd), @intFromPtr(&event));
                if (std.os.linux.errno(rc) == .SUCCESS) {
                    conn_state.tables.app_tx_epoll_mutex.lock();
                    conn_state.tables.app_tx_epoll_source_slots.put(duplicate.source_fd, epoll_tx_fd) catch {
                        conn_state.tables.app_tx_epoll_mutex.unlock();
                        _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
                        _ = std.os.linux.close(epoll_tx_fd);
                        continue;
                    };
                    conn_state.tables.app_tx_epoll_fd_slots.put(epoll_tx_fd, app) catch {
                        _ = conn_state.tables.app_tx_epoll_source_slots.remove(duplicate.source_fd);
                        conn_state.tables.app_tx_epoll_mutex.unlock();
                        _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
                        _ = std.os.linux.close(epoll_tx_fd);
                        continue;
                    };
                    conn_state.tables.app_tx_epoll_mutex.unlock();
                } else {
                    _ = std.os.linux.close(epoll_tx_fd);
                }
            }
            if (truncated) state.markTxEpollRegistryDirty();
        }
        var conns: [4096]u64 = undefined;
        var conn_count: usize = 0;
        app.conns_lock.lock();
        for (app.conns.items) |conn_id| {
            if (conn_count == conns.len) break;
            conns[conn_count] = conn_id;
            conn_count += 1;
        }
        app.conns_lock.unlock();
        for (conns[0..conn_count]) |conn_id| {
            if (@import("../../abi/zig_api.zig").classifyHandle(conn_id) != .legacy_physical) continue;
            const shard_idx = zabi.Handle.decodeShard(conn_id);
            const local_id = zabi.Handle.decodeLocalId(conn_id);
            if (shard_idx >= state.MAX_SHARDS or local_id >= state.MAX_CONNS_PER_SHARD) continue;
            var epoll_tx_fd: i32 = -1;
            conn_state.tables.conn_apps_locks[shard_idx].lock();
            const tx_fd = conn_state.tables.conn_tx_eventfds[shard_idx][local_id];
            const already = conn_state.tables.conn_tx_epoll_registered[shard_idx][local_id];
            if (tx_fd != -1 and !already) {
                const dup_raw = std.os.linux.syscall1(std.os.linux.SYS.dup, @intCast(tx_fd));
                if (std.os.linux.errno(dup_raw) == .SUCCESS) epoll_tx_fd = @intCast(dup_raw);
            }
            conn_state.tables.conn_apps_locks[shard_idx].unlock();
            if (epoll_tx_fd == -1) continue;
            var event = std.os.linux.epoll_event{ .events = std.os.linux.EPOLL.IN, .data = .{ .fd = epoll_tx_fd } };
            const rc = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_ADD, @intCast(epoll_tx_fd), @intFromPtr(&event));
            if (std.os.linux.errno(rc) == .SUCCESS) {
                conn_state.tables.conn_apps_locks[shard_idx].lock();
                conn_state.tables.conn_tx_epoll_fds[shard_idx][local_id] = epoll_tx_fd;
                conn_state.tables.conn_tx_epoll_registered[shard_idx][local_id] = true;
                conn_state.tables.conn_apps_locks[shard_idx].unlock();
                conn_state.tables.tx_epoll_fd_slots.put(epoll_tx_fd, .{ .shard = shard_idx, .local_id = local_id }) catch {
                    _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
                    _ = std.os.linux.close(epoll_tx_fd);
                    conn_state.tables.conn_apps_locks[shard_idx].lock();
                    conn_state.tables.conn_tx_epoll_fds[shard_idx][local_id] = -1;
                    conn_state.tables.conn_tx_epoll_registered[shard_idx][local_id] = false;
                    conn_state.tables.conn_apps_locks[shard_idx].unlock();
                };
            } else {
                _ = std.os.linux.close(epoll_tx_fd);
            }
        }
    }
}
pub fn unregisterMissingTxEventFds(epoll_fd: i32) void {
    // P0-FIX 2026-08-04: 只遍历活跃连接（app.conns），不再全扫描。
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();

    // 清理已断开 App 的共享 TX eventfd
    conn_state.tables.app_tx_epoll_mutex.lock();
    var stale_source_fds: [64]struct { src: i32, epoll: i32 } = undefined;
    var stale_count: usize = 0;
    var it_app = conn_state.tables.app_tx_epoll_source_slots.iterator();
    while (it_app.next()) |entry| {
        const src_fd = entry.key_ptr.*;
        const epoll_tx_fd = entry.value_ptr.*;
        const app_opt = conn_state.tables.app_tx_epoll_fd_slots.get(epoll_tx_fd);
        var still_alive = false;
        if (app_opt) |a| {
            if (!a.stopping.load(.acquire)) {
                for (app_registry.registry.global_apps.items) |pub_app| {
                    if (pub_app == a and a.tx_efd == src_fd) {
                        still_alive = true;
                        break;
                    }
                }
            }
        }
        if (!still_alive and stale_count < stale_source_fds.len) {
            stale_source_fds[stale_count] = .{ .src = src_fd, .epoll = epoll_tx_fd };
            stale_count += 1;
        }
    }
    for (stale_source_fds[0..stale_count]) |stale| {
        _ = conn_state.tables.app_tx_epoll_source_slots.remove(stale.src);
        _ = conn_state.tables.app_tx_epoll_fd_slots.remove(stale.epoll);
        _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(stale.epoll), 0);
        _ = std.os.linux.close(stale.epoll);
    }
    conn_state.tables.app_tx_epoll_mutex.unlock();

    for (app_registry.registry.global_apps.items) |app| {
        if (app.stopping.load(.acquire)) continue;
        app.conns_lock.lock();
        const conns = app.conns.items;
        app.conns_lock.unlock();
        for (conns) |conn_id| {
            if (@import("../../abi/zig_api.zig").classifyHandle(conn_id) != .legacy_physical) continue;
            const shard_idx = zabi.Handle.decodeShard(conn_id);
            const local_id = zabi.Handle.decodeLocalId(conn_id);
            if (shard_idx >= state.MAX_SHARDS or local_id >= state.MAX_CONNS_PER_SHARD) continue;
            conn_state.tables.conn_apps_locks[shard_idx].lock();
            if (!conn_state.tables.conn_tx_epoll_registered[shard_idx][local_id]) {
                conn_state.tables.conn_apps_locks[shard_idx].unlock();
                continue;
            }
            const still_valid = conn_state.tables.conn_tx_eventfds[shard_idx][local_id] != -1 and conn_state.tables.conn_apps[shard_idx][local_id] != null;
            const epoll_tx_fd = conn_state.tables.conn_tx_epoll_fds[shard_idx][local_id];
            if (!still_valid) {
                if (epoll_tx_fd != -1) {
                    conn_state.tables.conn_apps_locks[shard_idx].unlock();
                    _ = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_DEL, @intCast(epoll_tx_fd), 0);
                    _ = std.os.linux.close(epoll_tx_fd);
                    _ = conn_state.tables.tx_epoll_fd_slots.remove(epoll_tx_fd);
                    conn_state.tables.conn_apps_locks[shard_idx].lock();
                }
                conn_state.tables.conn_tx_epoll_fds[shard_idx][local_id] = -1;
                conn_state.tables.conn_tx_epoll_registered[shard_idx][local_id] = false;
            }
            conn_state.tables.conn_apps_locks[shard_idx].unlock();
        }
    }
}
pub fn noteTxFdReady(fd: i32) bool {
    // DIAG 2026-08-26: TX eventfd 唤醒诊断（节流，仅 debug 开启）。
    if (cfg_injection.get().debug) {
        const dt = struct {
            threadlocal var tick: u32 = 0;
        };
        dt.tick +%= 1;
        if (dt.tick % 512 == 1) {
            std.log.warn("NOTE_TX_DIAG fd={d} app_slots={d} legacy_slots={d}", .{
                fd, conn_state.tables.app_tx_epoll_fd_slots.count(), conn_state.tables.tx_epoll_fd_slots.count(),
            });
        }
    }
    // P0-优化: 无需 global_apps_lock——tx_epoll_fd_slots 仅由 UDS 线程读写，
    // conn_apps/conn_tx_epoll_fds 也只由 UDS 线程写入，处理 worker 读。
    // 指针读在 x86-64 上是原子的；app.stopping 提供拆卸期间的保护。
    // P1-opt: 来自已关闭连接的过期事件是良性的 —— 静默返回。
    conn_state.tables.app_tx_epoll_mutex.lock();
    const app_opt = conn_state.tables.app_tx_epoll_fd_slots.get(fd);
    conn_state.tables.app_tx_epoll_mutex.unlock();
    if (app_opt) |app| {
        if (app.stopping.load(.acquire)) return false;
        // 在发布工作前消费事件。否则 drain
        // shard 可能消费调度，而新生产者通知
        // 被随后的 eventfd 读取吞掉。
        drainEventFd(fd);
        if (app.shard_direct_fd >= 0) {
            if (app.app_context) |ctx| ctx.wakeAppWorkers();
            return true;
        }
        state.noteAppTxReady(app);
        return true;
    }
    const slot = conn_state.tables.tx_epoll_fd_slots.get(fd) orelse return false;
    if (conn_state.tables.conn_tx_epoll_fds[slot.shard][slot.local_id] != fd) return false;
    const app = conn_state.tables.conn_apps[slot.shard][slot.local_id] orelse return false;
    if (app.stopping.load(.acquire)) return false;
    drainEventFd(fd);
    if (app.shard_direct_fd >= 0) {
        if (app.app_context) |ctx| ctx.wakeAppWorkers();
        return true;
    }
    state.noteAppTxReady(app);
    return true;
}
/// 跨 worker 安全的 setClientInterest：根据 app 的 client_worker_id 找到正确的 epoll_fd。
pub fn setClientInterestForApp(app: *App, wants_write: bool) void {
    const worker_id = app.client_worker_id;
    if (worker_id >= state.UDS_WORKER_COUNT) return;
    const epoll_fd = worker_tables.tables.worker_epoll_fds[worker_id];
    if (epoll_fd == -1) return;
    setClientInterest(epoll_fd, app.socket_fd, !app.deferred_uds_read_paused, wants_write);
}
pub fn armListenerRetryTimer(worker_id: u16, armed: bool) void {
    _ = armed;
    if (worker_id >= state.UDS_WORKER_COUNT) return;
    const fd = retry_wake.shared.per_worker_retry_timer_fds[worker_id];
    if (fd == -1) return;
    // P0-FIX: 保持常驻 20ms 心跳扫描，防止系统进入空闲后，异步推入的 completion 丢失唤醒陷入死锁。
    const interval_ns: i64 = @intCast(@as(u64, cfg_injection.get().uds_retry_timer_interval_ms) * std.time.ns_per_ms);
    const spec = std.os.linux.itimerspec{
        .it_interval = .{ .sec = 0, .nsec = interval_ns },
        .it_value = .{ .sec = 0, .nsec = interval_ns },
    };
    _ = std.os.linux.timerfd_settime(fd, .{}, &spec, null);
}
/// 每个 app 最多重试一个合并的 listener 轮次。EAGAIN 保留
/// 该轮次；部分 seqpacket 写是致命的，因为对端是否收到未知。
pub fn retryPendingAccepts(worker_id: u16) void {
    var any_pending = false;

    // 排空 AppRuntime 数据/完成事件或向 App socket 写异步事件时
    // 不要持有 global_apps_lock。那些操作可能执行有界队列工作
    // 并争用每 App 写互斥锁；跨它们持有注册表锁会延迟
    // register/bind/accept 控制回复，并出现在对端同步
    // ctrl_mutex 等待中。生产者引用让每个快照条目
    // 在从发布中移除后保持存活。
    const MAX_APPS = state.MAX_UDS_WORKER_APPS;
    var local_apps: [MAX_APPS]*App = undefined;
    var app_count: usize = 0;

    app_count = state.retainWorkerApps(worker_id, &local_apps);
    defer {
        for (local_apps[0..app_count]) |app| app.releaseProducer();
    }

    for (local_apps[0..app_count]) |app| {
        if (app.app_context) |ctx| {
            completion_scan.emitAppRuntimePathDiag(app, ctx, monotonicNowNs());
            completion_scan.drainAppRuntimeData(app, ctx);
            completion_scan.drainAppRuntimeCompletions(app, ctx);
            // 当协议 RX 队列在事件发布与数据包
            // 物化之间被观察到时，recv_ready completion 可能被延迟。
            // 保持重试定时器运行，直到该记录
            // 被物化或回收。
            // 生产者通常在发布 completion 时发出重试工作信号，
            // 但该信号有意合并，可能与 worker 清除/排空其 eventfd 竞态。
            // 对每个非空 AppRuntime 交接队列保持有界
            // 重试定时器运行，而不仅是延迟 FIFO，这样常规 completion
            // 不会在丢失唤醒后
            // 被搁浅。
            if (ctx.hasDeferredCompletion() or
                ctx.completion_queue.len() != 0 or
                ctx.runtime_data_queue.len() != 0 or
                ctx.runtime_release_queue.len() != 0)
            {
                any_pending = true;
            }
            for (0..ctx.shard_accept_queues.len) |shard_idx| {
                while (ctx.popPendingAcceptFromShard(shard_idx)) |listener_id| {
                    app.noteAcceptReady(listener_id);
                }
            }
            while (ctx.popPendingAccept()) |listener_id| {
                app.noteAcceptReady(listener_id);
            }
            // 扫描 App 注册的所有监听器，若底层任一 Shard 有待接受连接，立即标记 accept_ready
            var it = app.listeners.keyIterator();
            while (it.next()) |lid_ptr| {
                const lid = lid_ptr.*;
                if (ctx.stack_runtime.listenerHasPendingAccept(lid)) {
                    app.noteAcceptReady(lid);
                    any_pending = true;
                }
            }
        }
        if (app.claimPendingAccept()) |first_listener| {
            // P0-PERF 2026-08-31: 原实现单次 if 只投递 1 个 accept_ready/round。
            // 高并发下多个连接坍缩成 per-listener 布尔后，需要多次 retry round
            // 才能把 accept_ready 全部送达，配合 20ms retry timer 成为建连瓶颈
            // （实测 ~11/s）。改为本轮内把该 app 所有 pending listener 依次投递，
            // 每个 listener 最多投递一次（claimPendingAccept 轮询 cursor 保证）。
            var accepted_deliveries: usize = 0;
            var listener_id = first_listener;
            while (true) {
                // 方案 01: 直推至 SHM 控制环（App 端已打通 popAcceptBatch 无锁消费）
                _ = drainAcceptToShmRing(app, listener_id, 64);
                if (app.app_context) |ctx| {
                    var lit = app.listeners.keyIterator();
                    while (lit.next()) |lid_ptr| {
                        const lid = lid_ptr.*;
                        if (ctx.stack_runtime.listenerHasPendingAccept(lid)) {
                            app.noteAcceptReady(lid);
                            any_pending = true;
                        }
                    }
                }

                const event = zabi.ipc.AsyncEvent{ .event_type = .accept_ready, .handle = listener_id };
                io.sendRecordFromOwner(app, .async_event, std.mem.asBytes(&event), &.{}) catch |err| {
                    // P0-FIX: 不再在 send 失败时调用 cleanupAppByFd。
                    //
                    // 根因：高负载下 UDS 发送 accept_ready 事件失败（EPIPE/SendMsgFailed）
                    // 触发 cleanupAppByFd → 销毁所有 listeners → BPF map 移除端口 8080
                    // → XDP 停止 redirect（xdp_pass 暴涨 3M+）→ AF_XDP 收不到包
                    // → 全系统不可用，压测后无法恢复连接。
                    //
                    // 修复策略：send 失败只标记 accept 未投递，等待下次重试。
                    // 如果 UDS 连接真正断开（peer close），handleClientCommand 的
                    // recv EOF 路径会正确触发 cleanupAppByFd，无需在此处提前清理。
                    // epoll 的 EPOLL.OUT 兴趣会在 socket 出错时立即返回事件，
                    // 由 handleClientCommand 处理断连检测。
                    if (err != error.WouldBlock) {
                        std.log.warn("retryPendingAccepts: owner send failed listener={} err={any} (will retry, NOT cleaning up)", .{ listener_id, err });
                    }
                    app.completePendingAccept(listener_id, false);
                    any_pending = true;
                    setClientInterestForApp(app, true);
                    break;
                };
                app.completePendingAccept(listener_id, true);
                accepted_deliveries += 1;
                // 有界投递：防止单个 app 长期霸占 UDS worker，其余 app 饿死。
                // 扩容至 1024，支持高并发建连突发本轮完整投递，避免 20ms timer 延迟。
                if (accepted_deliveries >= 1024) break;
                listener_id = app.claimPendingAccept() orelse break;
            }
        }
        if (app.app_context) |ctx| {
            var it = app.listeners.keyIterator();
            while (it.next()) |lid_ptr| {
                const lid = lid_ptr.*;
                if (ctx.stack_runtime.listenerHasPendingAccept(lid)) {
                    app.noteAcceptReady(lid);
                    any_pending = true;
                }
            }
        }
        const pending = app.hasPendingAccepts();
        any_pending = any_pending or pending;
        // 在交付 eventfd 边沿被合并或
        // 丢失后，重试 worker 可能已把 completion 物化到
        // 交付队列。根据队列状态本身重新武装 App 的交付 worker；
        // 这只是故障安全的唤醒，不改变队列所有权或
        // 交付顺序。
        if (app.delivery_queue.len() != 0 or
            app.delivery_pending != null or
            app.delivery_wake_pending != null or
            app.delivery_ack_pending != null)
        {
            state.signalDeliveryWorkForApp(app);
        }
        setClientInterestForApp(app, pending);
    }

    armListenerRetryTimer(worker_id, any_pending);
    // P0-FIX: 移除 failed_fds 清理循环。
    // 之前：send 失败 → close(fd) + cleanupAppByFd(fd) → 销毁所有 listeners
    // 现在：send 失败 → 仅标记 accept 未投递，等待重试或 handleClientCommand 检测断连
}
