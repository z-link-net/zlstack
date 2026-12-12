//! worker_ipc_forward.zig — AppRuntimeWorker → App IPC 事件转发（worker_ipc_forward）
//
//! 2026-09-09: 从巨石源文件 app_runtime_worker.zig 拆出的
//! Worker → App IPC 转发关注点：
//! - engine 事件（pollEvents）→ worker 会话状态 → Completion
//! - Completion 批量发布到 SHM RX ring（delivery_flush / publishPending）
//! - publishAndDrain / driveCompletions：驱动引擎并转发 completion 到 App
//
//! 转发机制实现保留在 worker_completion.zig（单一事实来源）；本模块按计划
//! 命名（worker_ipc_forward）承载转发入口并重导出，同时追加一个真实迁移的
//! 转发包装（publishPendingCompletion），使 app_runtime_worker 的转发调用
//! 统一经本模块路由。
const std = @import("std");
const zlink = @import("zlink");
const zabi = @import("zlstack_abi");
const completion = @import("../../core/completion.zig");
const worker_completion = @import("worker_completion.zig");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;

/// 转发一条 Completion 到 App（经 SessionTable 的 SHM RX 投递）。
/// worker_completion.queueCompletion 的命名转发包装。
pub fn forwardCompletion(self: *AppRuntimeWorker, comp: completion.Completion) !void {
    try self.sessionTable().pushCompletion(comp);
}

/// 转发一条 engine 事件：事件 → 会话状态推进 → Completion → App 投递。
pub fn forwardEngineEvent(self: *AppRuntimeWorker, ev: zlink.Event) !void {
    try worker_completion.publishEngineEvent(self, ev);
}

/// 驱动引擎一轮并转发全部 pending completion 到 App（含事件预算）。
pub const publishAndDrain = worker_completion.publishAndDrain;
pub const driveCompletions = worker_completion.driveCompletions;
pub const queueCompletion = worker_completion.queueCompletion;
pub const publishEngineEvent = worker_completion.publishEngineEvent;

/// 重导出 App 侧事件轮询句柄原子（供 lane/uds 调用层按本模块命名使用）。
pub const Event = zabi.Event;
