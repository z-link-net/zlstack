//! AF_XDP 队列管理器
//! 负责队列的分配、释放和负载跟踪
const std = @import("std");

// 队列状态，包含 ID、绑定的 worker、负载和健康状态
pub const QueueState = struct {
    queue_id: u32,
    worker_id: ?usize,
    load: usize,
    is_healthy: bool,
};

pub const QueueManager = struct {
    queues: []QueueState,
    queue_count: u32,
    base_queue: u32,
    allocator: std.mem.Allocator,

    // 初始化队列管理器，创建指定数量的队列
    pub fn init(allocator: std.mem.Allocator, queue_count: u32, base_queue: u32) !QueueManager {
        const queues = try allocator.alloc(QueueState, queue_count);
        for (queues, 0..) |*queue, i| {
            queue.* = .{
                .queue_id = base_queue + @as(u32, @intCast(i)),
                .worker_id = null,
                .load = 0,
                .is_healthy = true,
            };
        }
        return .{
            .queues = queues,
            .queue_count = queue_count,
            .base_queue = base_queue,
            .allocator = allocator,
        };
    }

    // 释放队列管理器资源
    pub fn deinit(self: *QueueManager) void {
        self.allocator.free(self.queues);
    }

    // 根据队列 ID 查找队列状态
    pub fn findByQueueId(self: *QueueManager, queue_id: u32) ?*QueueState {
        for (self.queues) |*queue| {
            if (queue.queue_id == queue_id) return queue;
        }
        return null;
    }

    // 为指定 worker 分配一个空闲的健康队列
    pub fn assignQueue(self: *QueueManager, worker_id: usize) !u32 {
        for (self.queues) |*queue| {
            if (queue.worker_id == null and queue.is_healthy) {
                queue.worker_id = worker_id;
                return queue.queue_id;
            }
        }
        return error.NoAvailableQueue;
    }

    // 释放指定队列，将 worker_id 置空
    pub fn releaseQueue(self: *QueueManager, queue_id: u32) void {
        if (self.findByQueueId(queue_id)) |queue| {
            queue.worker_id = null;
        }
    }

    // 获取指定队列的当前负载
    pub fn getLoad(self: *QueueManager, queue_id: u32) usize {
        if (self.findByQueueId(queue_id)) |queue| {
            return queue.load;
        }
        return 0;
    }

    // 更新指定队列的负载值
    pub fn updateLoad(self: *QueueManager, queue_id: u32, load: usize) void {
        if (self.findByQueueId(queue_id)) |queue| {
            queue.load = load;
        }
    }

    // 获取所有队列的总负载
    pub fn getTotalLoad(self: *QueueManager) usize {
        var total: usize = 0;
        for (self.queues) |queue| {
            total += queue.load;
        }
        return total;
    }

    // 获取所有队列的平均负载
    pub fn getAverageLoad(self: *QueueManager) f32 {
        if (self.queue_count == 0) return 0.0;
        const total = self.getTotalLoad();
        return @as(f32, @floatFromInt(total)) / @as(f32, @floatFromInt(self.queue_count));
    }

    // 计算队列间的负载不均衡度 (变异系数)
    pub fn getLoadImbalance(self: *QueueManager) f32 {
        if (self.queue_count <= 1) return 0.0;

        const avg_load = self.getAverageLoad();
        if (avg_load == 0.0) return 0.0;

        var variance: f32 = 0.0;
        for (self.queues) |queue| {
            const diff = @as(f32, @floatFromInt(queue.load)) - avg_load;
            variance += diff * diff;
        }

        const std_dev = @sqrt(variance / @as(f32, @floatFromInt(self.queue_count)));
        return std_dev / avg_load;
    }
};
