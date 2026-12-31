//! UDS 连接槽与 TX eventfd/epoll 表。
//!
//! 从 state.zig 拆出的连接级存储：每 shard 的连接归属与 rx/tx eventfd、UDS
//! 持有的 TX epoll dup fd 及注册标记、fd→连接/app 的 epoll 映射。存储所有权
//! 随本模块；state.zig 的 epoll 辅助函数通过 `conn.*` 引用，外部直接引用
//! 变量的路径改为导入本模块。

const std = @import("std");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");

const App = app_mod.App;

pub const ConnSlot = struct {
    shard: usize,
    local_id: usize,
};

pub const ConnState = struct {
    /// per-shard 锁，保护 conn_apps[shard][*] / conn_rx_eventfds / conn_tx_eventfds 访问（P0-fix）。
    /// 替代热路径上的 global_apps_lock，消除 4-worker 跨 shard 锁争用。
    /// 锁顺序规则：conn_apps_locks[shard] 必须在 global_apps_lock 之前获取（如需同时持有）。
    conn_apps_locks: [limits.MAX_SHARDS]app_mod.Mutex = [_]app_mod.Mutex{.{}} ** limits.MAX_SHARDS,

    conn_apps: [limits.MAX_SHARDS][limits.MAX_CONNS_PER_SHARD]?*App = [_][limits.MAX_CONNS_PER_SHARD]?*App{[_]?*App{null} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    conn_rx_eventfds: [limits.MAX_SHARDS][limits.MAX_CONNS_PER_SHARD]i32 = [_][limits.MAX_CONNS_PER_SHARD]i32{[_]i32{-1} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    conn_tx_eventfds: [limits.MAX_SHARDS][limits.MAX_CONNS_PER_SHARD]i32 = [_][limits.MAX_CONNS_PER_SHARD]i32{[_]i32{-1} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,

    /// UDS 循环持有每个已注册应用 TX fd 的副本。这让它
    /// 即使在命令处理器先关闭连接原始描述符时，也能在关闭
    /// 自己的描述符前发出 EPOLL_CTL_DEL。
    conn_tx_epoll_fds: [limits.MAX_SHARDS][limits.MAX_CONNS_PER_SHARD]i32 = [_][limits.MAX_CONNS_PER_SHARD]i32{[_]i32{-1} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    conn_tx_epoll_registered: [limits.MAX_SHARDS][limits.MAX_CONNS_PER_SHARD]bool = [_][limits.MAX_CONNS_PER_SHARD]bool{[_]bool{false} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,

    tx_epoll_fd_slots: std.AutoHashMap(i32, ConnSlot),

    /// App 连接的 TX eventfd → App 映射（epoll 注册用）。
    /// app 连接的 TX eventfd 原先只存 runtime_conn_tx_eventfds（P0-FIX 2026-08-26）
    /// hashmap，从未注册到 epoll —— daemon 收不到 zlwebserver 的 TX 通知，
    /// tx_work_pending 恒 false，drainTxTraffic 只靠 force_scan(64) 消费 SHM TX
    /// ring（~15/s），响应堆积、客户端超时、系统冻结。
    app_tx_epoll_fd_slots: std.AutoHashMap(i32, *App),

    /// 原始 AppRuntime TX eventfd -> daemon 拥有的 epoll 副本。
    /// 注册阶段由合并后的脏位触发，因此它必须能够
    /// 区分已注册的源 fd 与其副本键。
    app_tx_epoll_source_slots: std.AutoHashMap(i32, i32),
    app_tx_epoll_mutex: app_mod.Mutex,
    tx_epoll_registry_dirty: std.atomic.Value(bool),
};

/// UDS 连接槽与 TX eventfd/epoll 表唯一状态实例（原 11 个模块级变量收敛为单一结构体）。
pub var tables: ConnState = .{
    .conn_apps_locks = [_]app_mod.Mutex{.{}} ** limits.MAX_SHARDS,
    .conn_apps = [_][limits.MAX_CONNS_PER_SHARD]?*App{[_]?*App{null} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    .conn_rx_eventfds = [_][limits.MAX_CONNS_PER_SHARD]i32{[_]i32{-1} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    .conn_tx_eventfds = [_][limits.MAX_CONNS_PER_SHARD]i32{[_]i32{-1} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    .conn_tx_epoll_fds = [_][limits.MAX_CONNS_PER_SHARD]i32{[_]i32{-1} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    .conn_tx_epoll_registered = [_][limits.MAX_CONNS_PER_SHARD]bool{[_]bool{false} ** limits.MAX_CONNS_PER_SHARD} ** limits.MAX_SHARDS,
    .tx_epoll_fd_slots = std.AutoHashMap(i32, ConnSlot).init(std.heap.c_allocator),
    .app_tx_epoll_fd_slots = std.AutoHashMap(i32, *App).init(std.heap.c_allocator),
    .app_tx_epoll_source_slots = std.AutoHashMap(i32, i32).init(std.heap.c_allocator),
    .app_tx_epoll_mutex = app_mod.Mutex{},
    .tx_epoll_registry_dirty = std.atomic.Value(bool).init(false),
};
