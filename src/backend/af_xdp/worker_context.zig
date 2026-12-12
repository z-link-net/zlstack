//! Worker 上下文模块
//! 管理 worker 与 AF_XDP 队列的绑定关系，支持队列重绑和停止操作
const std = @import("std");
const types = @import("types.zig");
const lifecycle = @import("lifecycle.zig");

// Worker 上下文，保存 worker 的绑定信息和控制状态
pub const WorkerContext = struct {
    worker_id: usize,
    numa_node: u32,
    queue_id: u32,
    cpu_id: u32,

    real_ctx: *types.RealCtx,
    running: std.atomic.Value(bool),

    // 初始化 Worker 上下文
    pub fn init(
        worker_id: usize,
        numa_node: u32,
        queue_id: u32,
        cpu_id: u32,
        real_ctx: *types.RealCtx,
    ) WorkerContext {
        return .{
            .worker_id = worker_id,
            .numa_node = numa_node,
            .queue_id = queue_id,
            .cpu_id = cpu_id,
            .real_ctx = real_ctx,
            .running = std.atomic.Value(bool).init(true),
        };
    }

    // 将 worker 重新绑定到新队列
    pub fn rebindQueue(self: *WorkerContext, new_queue_id: u32, real_contexts: []types.RealCtx) !void {
        lifecycle.unbindWorkerFromQueue(real_contexts, &self.real_ctx, self.queue_id);
        try lifecycle.bindWorkerToQueue(real_contexts, &self.real_ctx, self.worker_id, @intCast(self.worker_id), new_queue_id, self.numa_node, self.cpu_id);
        self.queue_id = new_queue_id;
    }

    // 停止 worker 的执行
    pub fn stop(self: *WorkerContext) void {
        self.running.store(false, .release);
    }
};
