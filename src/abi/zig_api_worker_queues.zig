//! zig_api_worker_queues.zig — Worker 队列绑定、NUMA 与注册接口
//
//! 从 zig_api.zig 拆出：仅包装 runtime / config / af_xdp 访问点，
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。

const std = @import("std");
const bootstrap = @import("../runtime/core/bootstrap.zig");
const runtime = @import("../runtime/core/init.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const swallowed = @import("../common/swallowed.zig");

pub fn bindWorkerToQueue(
    worker_id: usize,
    queue_id: u32,
    numa_node: u32,
    cpu_id: u32,
) !void {
    if (bootstrap.config().backend == .dpdk) {
        const linux = std.os.linux;
        var set: linux.cpu_set_t = std.mem.zeroes(linux.cpu_set_t);
        const cpu_usize: usize = @intCast(cpu_id);
        const word = cpu_usize / @bitSizeOf(usize);
        const bit = cpu_usize % @bitSizeOf(usize);
        if (word < set.len) {
            set[word] |= @as(usize, 1) << @truncate(bit);
            _ = linux.sched_setaffinity(0, &set) catch {
                swallowed.note(.abi_best_effort);
            };
        }
        const dpdk = @import("../backend/dpdk.zig");
        if (dpdk.ops.selectQueue) |select_q| {
            select_q(queue_id);
        }
        std.log.info("bindWorkerToQueue: worker={} dpdk queue={} cpu={} affinity set", .{ worker_id, queue_id, cpu_id });
        return;
    }
    return af_xdp.bindWorkerToQueue(worker_id, @intCast(worker_id), queue_id, numa_node, cpu_id);
}

// 解绑 worker 与指定 AF_XDP 队列
pub fn unbindWorkerFromQueue(queue_id: u32) void {
    return af_xdp.unbindWorkerFromQueue(queue_id);
}

// 获取队列管理器实例
pub fn getQueueManager() ?*af_xdp.queue_manager_mod.QueueManager {
    return af_xdp.getQueueManager();
}

// 获取 NUMA 管理器实例
pub fn getNumaManager() ?*af_xdp.numa_manager_mod.NumaManager {
    return af_xdp.getNumaManager();
}

// 将当前线程绑定到指定 NUMA 节点
pub fn bindToNumaNode(node_id: u32) !void {
    if (af_xdp.getNumaManager()) |nm| {
        try nm.bindToNode(node_id);
    }
}

// Worker 注册配置
pub const WorkerConfig = struct {
    worker_id: u16,
    numa_node: u32,
    cpu_id: u32,
};

// 注册 worker 并分配 AF_XDP/DPDK 队列，返回分配的队列 ID
pub fn registerWorker(config: WorkerConfig) !u32 {
    const rt = runtime.getOrInit();

    if (rt.active_backend == .dpdk) {
        const queue_count = @max(1, @as(u32, @intCast(rt.config.dpdk_queue_count)));
        const queue_id: u32 = @as(u32, @intCast(config.worker_id)) % queue_count;
        std.log.info("registerWorker: worker={} assigned to dpdk queue={}", .{
            config.worker_id,
            queue_id,
        });
        return queue_id;
    }

    if (rt.active_backend != .af_xdp) {
        return 0;
    }

    const base_queue = bootstrap.config().af_xdp_queue;
    const queue_count = bootstrap.config().af_xdp_queue_count;
    var queue_id: u32 = base_queue + @as(u32, @intCast(config.worker_id));
    const max_queue = base_queue + queue_count;
    if (queue_id >= max_queue) queue_id = max_queue - 1;

    if (af_xdp.getQueueManager()) |qm| {
        if (qm.findByQueueId(queue_id)) |queue| {
            if (queue.worker_id == null) {
                queue.worker_id = config.worker_id;
            } else {
                queue_id = qm.assignQueue(config.worker_id) catch @intCast(config.worker_id);
            }
        } else {
            queue_id = qm.assignQueue(config.worker_id) catch @intCast(config.worker_id);
        }
    }

    if (af_xdp.getNumaManager()) |nm| {
        nm.bindToNode(config.numa_node) catch {
            swallowed.note(.abi_best_effort);
        };
    }

    af_xdp.setCurrentQueue(queue_id);

    std.log.info("registerWorker: worker={} assigned to queue={} numa={}", .{
        config.worker_id,
        queue_id,
        config.numa_node,
    });

    return queue_id;
}

// 注销 worker 并释放其占用的 AF_XDP 队列
pub fn unregisterWorker(queue_id: u32) void {
    if (af_xdp.getQueueManager()) |qm| {
        qm.releaseQueue(queue_id);
    }
}
