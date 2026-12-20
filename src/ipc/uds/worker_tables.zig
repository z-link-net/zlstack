//! UDS worker 运行时 fd 与待处理队列表。
//!
//! 从 state.zig 拆出的 worker 私有资源组：每 worker 的 epoll fd、accept
//! 唤醒 eventfd、跨 worker 待处理客户端 fd 队列及其锁。所有权随本模块，
//! 使用方直接引用对应数组，避免 state.zig 承载 worker 生命周期资源。

const std = @import("std");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");

pub const UDS_WORKER_COUNT = limits.UDS_WORKER_COUNT;

/// 每个 UDS worker 的 epoll_fd，用于跨 worker 的 setClientInterest。
/// 每个 worker 一个 eventfd，用于 Worker 0 通知其他 worker 有新的客户端 fd 到达。
/// 实现 UDS 客户端连接按 fd 哈希分发到不同 worker，使 IPC 消息处理并行化。
/// 每个 worker 一个待处理客户端 fd 队列。Worker 0 accept 后按 fd 哈希推入对应队列。
/// 每个 worker 一个锁，保护 pending_client_fds 的并发访问。
pub const WorkerTables = struct {
    worker_epoll_fds: [UDS_WORKER_COUNT]i32 = [_]i32{-1} ** UDS_WORKER_COUNT,
    accept_wake_fds: [UDS_WORKER_COUNT]i32 = [_]i32{-1} ** UDS_WORKER_COUNT,
    pending_client_fds: [UDS_WORKER_COUNT]std.ArrayList(i32) = [_]std.ArrayList(i32){std.ArrayList(i32).empty} ** UDS_WORKER_COUNT,
    pending_client_locks: [UDS_WORKER_COUNT]app_mod.Mutex = [_]app_mod.Mutex{.{}} ** UDS_WORKER_COUNT,
};

/// UDS worker 运行时 fd/队列表唯一实例（原 4 个模块级变量收敛为单一结构体）。
pub var tables: WorkerTables = .{};
