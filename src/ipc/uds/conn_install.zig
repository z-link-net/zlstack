//! 将已接受连接安装到 App 的物理连接表并重放待投递事件。
const std = @import("std");
const zabi = @import("zlstack_abi");
const zig_api = @import("../../abi/zig_api.zig");
const session_mod = @import("../../core/session.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const eventfd_pool = @import("eventfd_pool.zig");
const App = @import("app.zig").App;
const Handle = zabi.Handle;
const util = @import("util.zig");

/// 将 conn 注册到 App 的物理连接表（per-shard conn_apps + per-app conns）。
pub fn installConnAppState(app: *App, conn_id: u64, rx_efd: i32, tx_efd: i32) void {
    const shard = Handle.decodeShard(conn_id);
    const local_id = Handle.decodeLocalId(conn_id);

    if (shard < state.MAX_SHARDS and local_id < state.MAX_CONNS_PER_SHARD) {
        // P0-fix: 使用 per-shard 锁保护 conn_apps 写入，与 retryConnDelivery 读取互斥。
        conn_state.tables.conn_apps_locks[shard].lock();
        conn_state.tables.conn_apps[shard][local_id] = app;
        conn_state.tables.conn_rx_eventfds[shard][local_id] = rx_efd;
        conn_state.tables.conn_tx_eventfds[shard][local_id] = tx_efd;
        state.markTxEpollRegistryDirty();
        conn_state.tables.conn_apps_locks[shard].unlock();
    }
    app.addConn(conn_id);
}

/// 安装连接状态但不上信号（批量 accept 共享 eventfd 场景）。
pub fn installConnAppStateNoSignal(app: *App, conn_id: u64, rx_efd: i32, tx_efd: i32) ?*session_mod.SessionTable {
    const handle_class = zig_api.classifyHandle(conn_id);
    if (handle_class == .active_app or handle_class == .legacy_app) {
        app.addRuntimeConn(conn_id, rx_efd, tx_efd);
        state.markTxEpollRegistryDirty();
        state.signalRetryWork();
        state.signalDeliveryWorkForApp(app);
        return null;
    }
    if (handle_class != .legacy_physical) return null;
    installConnAppState(app, conn_id, rx_efd, tx_efd);
    const rt = zig_api.runtimeHandle();
    const shard = Handle.decodeShard(conn_id);
    if (shard < rt.shards.len) {
        return rt.shards[shard].sessionTable();
    }
    return null;
}

/// 安装连接状态并回放 pending SHM 数据。
pub fn installConnAppStateAndReplay(app: *App, conn_id: u64, rx_efd: i32, tx_efd: i32) ?*session_mod.SessionTable {
    const handle_class = zig_api.classifyHandle(conn_id);
    if (handle_class == .active_app or handle_class == .legacy_app) {
        app.addRuntimeConn(conn_id, rx_efd, tx_efd);
        // P0-FIX 2026-08-26: app 连接的 TX eventfd 需要注册到 epoll（否则
        // zlwebserver 的 TX 通知丢失、tx_work_pending 恒 false、响应堆积冻结）。
        // 原来只走 installConnAppState 才 markTxEpollRegistryDirty，app 分支
        // 漏掉 —— registerTxEventFds 从不执行，TX fd 从未注册。
        state.markTxEpollRegistryDirty();
        state.signalRetryWork();
        state.signalDeliveryWorkForApp(app);
        return null;
    }
    if (handle_class != .legacy_physical) return null;
    installConnAppState(app, conn_id, rx_efd, tx_efd);
    const rt = zig_api.runtimeHandle();
    const shard = Handle.decodeShard(conn_id);
    if (shard < rt.shards.len) {
        return rt.shards[shard].sessionTable();
    }
    return null;
}

/// eventfd 池耗尽计数（accept/connect 路径共享）。
pub fn onEventfdPoolExhausted(worker_id: u16) void {
    const cnt = util.g_efd_exhausted_count.fetchAdd(1, .monotonic);
    if ((cnt & 1023) == 0) {
        std.log.warn("eventfd pool exhausted! worker={} top={} total_exhausted={}", .{ worker_id, eventfd_pool.eventfd_pools[worker_id].top, cnt + 1 });
    }
}
