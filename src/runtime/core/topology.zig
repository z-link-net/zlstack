//! 自适应环形拓扑决策层
//! 根据实际网卡队列数（Q）与用户态工作线程数（W）决定无锁环类型与映射关系。
const std = @import("std");
const ingress_scheduler = @import("../datapath/ingress_scheduler.zig");
const binding = @import("binding_snapshot.zig");

pub const TopologyMode = enum {
    /// W == Q：每个处理 Worker 独占一个 AF_XDP RX/TX 队列，全程 SPSC。
    spsc_one_to_one,
    /// W > Q：RX 单队列 fan-out 到多处理 Worker。
    spmc_fanout,
    /// W > Q：TX 多处理 Worker 聚合到单队列。
    mpsc_aggregate,
};

/// 调度元数据刻意与 QueueOwner 和 AppRuntime 身份分离。
/// 它仅用于选择投递路径。
pub const CpuInfo = struct {
    cpu_id: u32,
    numa_node: u32 = 0,
    core_id: u32 = 0,
};

pub const AffinityPolicy = struct {
    prefer_colocated: bool = true,
    smt_sibling_is_colocated: bool = true,
    allow_oversubscribed_direct: bool = false,
};

/// 产出由绑定快照捕获的不可变亲和决策。
/// 数值化的 CPU/核心/NUMA 值绝不是所有权能力。
pub fn decideAffinity(
    owner: CpuInfo,
    runtime: CpuInfo,
    owner_load: u32,
    owner_capacity: u32,
    policy: AffinityPolicy,
) binding.CoLocationDecision {
    const numa_local = owner.numa_node == runtime.numa_node;
    const smt_sibling = numa_local and owner.core_id == runtime.core_id and owner.cpu_id != runtime.cpu_id;
    const oversubscribed = owner_capacity == 0 or owner_load >= owner_capacity;
    const same_lane = owner.cpu_id == runtime.cpu_id;
    const colocated = policy.prefer_colocated and (same_lane or
        (policy.smt_sibling_is_colocated and smt_sibling)) and
        (policy.allow_oversubscribed_direct or !oversubscribed);
    return .{
        .owner_cpu = owner.cpu_id,
        .runtime_cpu = runtime.cpu_id,
        .co_located = colocated,
        .smt_sibling = smt_sibling,
        .numa_local = numa_local,
        .oversubscribed = oversubscribed,
    };
}

pub const Topology = struct {
    const Self = @This();

    /// 实际探测到的 AF_XDP 队列数。
    queue_count: u32,
    /// 用户配置的处理 Worker 数。
    processing_worker_count: u32,
    /// IO Worker 数，N:M 模式下等于 queue_count。
    io_worker_count: u32,
    /// 当前拓扑模式。
    mode: TopologyMode,
    /// RX 队列 owner 选择处理 worker 的策略。
    scheduler: ingress_scheduler.IngressScheduler = .{},

    /// 每个 RX 队列 fan-out 到的处理 Worker 起始索引（长度为 queue_count+1）。
    queue_proc_offsets: []const u32,
    /// 扁平化的处理 Worker ID 列表（u16，与 worker_pool 保持一致），由 queue_proc_offsets 切片。
    queue_proc_ids: []const u16,

    /// 创建拓扑决策对象。
    /// allocator 用于分配内部映射数组；返回的对象不拥有 allocator。
    pub fn init(allocator: std.mem.Allocator, queue_count: u32, processing_workers: u32) !Self {
        if (queue_count == 0) return error.InvalidQueueCount;
        if (processing_workers == 0) return error.InvalidWorkerCount;

        const mode: TopologyMode = if (processing_workers < queue_count)
            .mpsc_aggregate
        else if (processing_workers == queue_count)
            .spsc_one_to_one
        else
            .spmc_fanout;

        const io_worker_count = queue_count;

        const offsets = try allocator.alloc(u32, queue_count + 1);
        errdefer allocator.free(offsets);

        var total_proc_refs: u32 = 0;
        offsets[0] = 0;
        for (1..queue_count + 1) |i| {
            const qid: u32 = @intCast(i - 1);
            const proc_count = workersForQueue(processing_workers, queue_count, qid);
            total_proc_refs += proc_count;
            offsets[i] = total_proc_refs;
        }

        const proc_ids = try allocator.alloc(u16, total_proc_refs);
        errdefer allocator.free(proc_ids);

        var next_proc: u16 = @intCast(queue_count); // Processing worker ID 从 queue_count 开始
        for (0..queue_count) |qid_usize| {
            const qid: u32 = @intCast(qid_usize);
            const proc_count = workersForQueue(processing_workers, queue_count, qid);
            const base = offsets[qid];
            if (processing_workers < queue_count) {
                // mpsc_aggregate 模式：以轮询方式分配一个 worker
                proc_ids[base] = @intCast(queue_count + (qid % processing_workers));
            } else {
                for (0..proc_count) |j| {
                    proc_ids[base + j] = next_proc;
                    next_proc += 1;
                }
            }
        }
        if (processing_workers >= queue_count) {
            std.debug.assert(next_proc == queue_count + processing_workers);
        }

        return Self{
            .queue_count = queue_count,
            .processing_worker_count = processing_workers,
            .io_worker_count = io_worker_count,
            .mode = mode,
            .scheduler = .{},
            .queue_proc_offsets = offsets,
            .queue_proc_ids = proc_ids,
        };
    }

    /// 释放内部映射数组。
    pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
        allocator.free(self.queue_proc_offsets);
        allocator.free(self.queue_proc_ids);
        self.queue_proc_offsets = &[_]u32{};
        self.queue_proc_ids = &[_]u16{};
    }

    /// 返回服务某个 RX 队列的 IO Worker ID。
    /// 当前实现中 IO Worker 与队列一一对应。
    pub fn ioWorkerForQueue(self: *const Self, queue_id: u32) u32 {
        std.debug.assert(queue_id < self.queue_count);
        return queue_id;
    }

    /// 返回某个处理 Worker 对应的 TX 队列 ID。
    /// 在 N:M 模式下按轮询映射；在 1:1 模式下恒等映射。
    pub fn txQueueForProcessingWorker(self: *const Self, proc_id: u32) u32 {
        std.debug.assert(proc_id < self.processing_worker_count);
        if (self.mode == .spsc_one_to_one) {
            return proc_id;
        }
        return proc_id % self.queue_count;
    }

    /// 返回某个 RX 队列 fan-out 到的所有处理 Worker ID。
    pub fn processingWorkersForQueue(self: *const Self, queue_id: u32) []const u16 {
        std.debug.assert(queue_id < self.queue_count);
        const base = self.queue_proc_offsets[queue_id];
        const end = self.queue_proc_offsets[queue_id + 1];
        return self.queue_proc_ids[base..end];
    }

    /// 根据 5-tuple hash 选择目标处理 Worker。
    /// 保证同一连接始终落到同一个 processing worker。
    pub fn selectProcessingWorker(self: *const Self, queue_id: u32, hash: u32) u16 {
        const workers = self.processingWorkersForQueue(queue_id);
        if (workers.len == 0) {
            std.log.err("selectProcessingWorker: no processing workers for queue_id={}, using fallback", .{queue_id});
            return @intCast(self.queue_count);
        }
        return self.scheduler.choose(hash, queue_id, workers);
    }

    /// 计算某个队列应该分配几个处理 Worker。
    fn workersForQueue(processing_workers: u32, queue_count: u32, queue_id: u32) u32 {
        if (processing_workers < queue_count) {
            return 1;
        }
        const base = processing_workers / queue_count;
        const rem = processing_workers % queue_count;
        const extra: u32 = if (queue_id < rem) 1 else 0;
        return base + extra;
    }
};

const testing = std.testing;

test "Topology 1:1 maps each worker to one queue" {
    var topo = try Topology.init(testing.allocator, 4, 4);
    defer topo.deinit(testing.allocator);

    try testing.expectEqual(.spsc_one_to_one, topo.mode);
    try testing.expectEqual(4, topo.io_worker_count);
    try testing.expectEqual(4, topo.processing_worker_count);

    for (0..4) |q| {
        const procs = topo.processingWorkersForQueue(@intCast(q));
        try testing.expectEqual(@as(usize, 1), procs.len);
        try testing.expectEqual(@as(u16, @intCast(q + 4)), procs[0]);
        try testing.expectEqual(@as(u32, @intCast(q)), topo.txQueueForProcessingWorker(@intCast(q)));
    }
}

test "topology: affinity decision separates colocated, SMT, NUMA, and pressure" {
    const direct = decideAffinity(
        .{ .cpu_id = 4, .numa_node = 1, .core_id = 2 },
        .{ .cpu_id = 4, .numa_node = 1, .core_id = 2 },
        1,
        2,
        .{},
    );
    try testing.expect(direct.direct());
    try testing.expect(direct.numa_local);
    try testing.expect(!direct.smt_sibling);

    const sibling = decideAffinity(
        .{ .cpu_id = 4, .numa_node = 1, .core_id = 2 },
        .{ .cpu_id = 5, .numa_node = 1, .core_id = 2 },
        1,
        2,
        .{},
    );
    try testing.expect(sibling.smt_sibling);
    try testing.expect(sibling.direct());

    const pressured = decideAffinity(
        .{ .cpu_id = 4, .numa_node = 1, .core_id = 2 },
        .{ .cpu_id = 4, .numa_node = 1, .core_id = 2 },
        2,
        2,
        .{},
    );
    try testing.expect(pressured.oversubscribed);
    try testing.expect(!pressured.direct());

    const remote = decideAffinity(
        .{ .cpu_id = 4, .numa_node = 1, .core_id = 2 },
        .{ .cpu_id = 9, .numa_node = 2, .core_id = 9 },
        0,
        2,
        .{},
    );
    try testing.expect(!remote.numa_local);
    try testing.expect(!remote.direct());
}

test "Topology N:M distributes workers across queues" {
    var topo = try Topology.init(testing.allocator, 2, 5);
    defer topo.deinit(testing.allocator);

    try testing.expectEqual(.spmc_fanout, topo.mode);
    try testing.expectEqual(2, topo.io_worker_count);
    try testing.expectEqual(5, topo.processing_worker_count);

    const q0_procs = topo.processingWorkersForQueue(0);
    const q1_procs = topo.processingWorkersForQueue(1);
    try testing.expectEqual(@as(usize, 3), q0_procs.len);
    try testing.expectEqual(@as(usize, 2), q1_procs.len);

    var seen = std.AutoHashMap(u32, void).init(testing.allocator);
    defer seen.deinit();
    for (0..100) |h| {
        const proc = topo.selectProcessingWorker(0, @intCast(h));
        var found = false;
        for (q0_procs) |w| {
            if (w == proc) {
                found = true;
                break;
            }
        }
        try testing.expect(found);
    }
}
