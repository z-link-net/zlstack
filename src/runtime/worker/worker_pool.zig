//! Rx 到处理工作者的分发与处理工作池。
const std = @import("std");
const config_mod = @import("../../config.zig");
const session_mod = @import("../../core/session.zig");
const zlink = @import("zlink");
const mpsc = @import("../core/mpsc_queue.zig");

// 工作池分发项
// 包含连接哈希和报文指针，用于 Rx 到处理工作者的路由
pub const DispatchItem = struct {
    // 连接五元组哈希
    conn_hash: u32,
    // 报文指针
    packet_ptr: usize,
    // 源队列 ID
    queue_id: u32,
};

// 处理工作者
// 负责协议栈处理（TCP/IP 状态机、应用层回调）
pub const ProcessingWorker = struct {
    id: u16,
    cpu: u16,
    numa_node: u16,

    // 该工作者管理的会话表
    sessions: session_mod.SessionTable,
    // zlink 协议栈引擎实例
    engine: ?*zlink.Engine,

    // 无锁分发队列，接收来自 Rx 工作者的报文
    dispatch_queue: mpsc.MpscQueue(DispatchItem),

    // 统计计数
    packets_processed: std.atomic.Value(usize),
    connections_active: std.atomic.Value(usize),

    // 初始化处理工作者
    pub fn init(allocator: std.mem.Allocator, id: u16, cpu: u16, numa_node: u16, queue_capacity: usize) !ProcessingWorker {
        return .{
            .id = id,
            .cpu = cpu,
            .numa_node = numa_node,
            .sessions = try session_mod.SessionTable.init(allocator),
            .engine = null,
            .dispatch_queue = try mpsc.MpscQueue(DispatchItem).init(allocator, queue_capacity),
            .packets_processed = .init(0),
            .connections_active = .init(0),
        };
    }

    // 释放处理工作者资源
    pub fn deinit(self: *ProcessingWorker, allocator: std.mem.Allocator) void {
        self.sessions.deinit();
        if (self.engine) |engine| {
            engine.deinit();
            allocator.destroy(engine);
        }
        self.dispatch_queue.deinit(allocator);
    }

    // 将报文入队到处理工作者的分发队列
    pub fn enqueuePacket(self: *ProcessingWorker, item: DispatchItem) bool {
        return self.dispatch_queue.push(item);
    }

    // 从分发队列取出一个报文
    pub fn dequeuePacket(self: *ProcessingWorker) ?DispatchItem {
        return self.dispatch_queue.pop();
    }

    // 从分发队列批量取出报文
    pub fn dequeueBatch(self: *ProcessingWorker, out: []DispatchItem) usize {
        return self.dispatch_queue.popBatch(out);
    }

    // 返回分发队列当前深度
    pub fn queueDepth(self: *ProcessingWorker) usize {
        return self.dispatch_queue.len();
    }
};

// Rx 工作者
// 负责从后端驱动接收报文，并分发给处理工作者
pub const RxWorker = struct {
    id: u16,
    queue_id: u32,
    cpu: u16,
    numa_node: u16,

    // 关联的处理工作者 ID 列表
    processing_worker_ids: []u16,

    // 是否直接处理（不经过分发队列）
    direct_processing: bool,

    // 统计计数
    packets_received: std.atomic.Value(usize),
    packets_dispatched: std.atomic.Value(usize),

    // 初始化 Rx 工作者
    pub fn init(allocator: std.mem.Allocator, id: u16, queue_id: u32, cpu: u16, numa_node: u16) !RxWorker {
        _ = allocator;
        return .{
            .id = id,
            .queue_id = queue_id,
            .cpu = cpu,
            .numa_node = numa_node,
            .processing_worker_ids = &.{},
            .direct_processing = true,
            .packets_received = .init(0),
            .packets_dispatched = .init(0),
        };
    }

    // 释放 Rx 工作者资源
    pub fn deinit(self: *RxWorker, allocator: std.mem.Allocator) void {
        if (self.processing_worker_ids.len > 0) {
            allocator.free(self.processing_worker_ids);
        }
    }

    // 设置关联的处理工作者列表
    pub fn setProcessingWorkers(self: *RxWorker, allocator: std.mem.Allocator, workers: []const u16) !void {
        if (self.processing_worker_ids.len > 0) {
            allocator.free(self.processing_worker_ids);
        }
        self.processing_worker_ids = try allocator.dupe(u16, workers);
    }

    // 根据哈希选择目标处理工作者
    pub fn selectWorker(self: *const RxWorker, hash: u32) u16 {
        if (self.processing_worker_ids.len == 0) return 0;
        return self.processing_worker_ids[hash % @as(u32, @intCast(self.processing_worker_ids.len))];
    }
};

// 计算连接五元组哈希
// 用于将报文分发到正确的处理工作者
// 优化：合并内存读取，减少访存次数
pub fn computeConnHash(data: []const u8) u32 {
    if (data.len < 34) return 0;

    const ip_start: usize = 14;
    if (data.len < ip_start + 20) return 0;

    const iph = data[ip_start..];
    const version = iph[0] >> 4;

    if (version == 4) {
        const protocol = iph[9];
        // 合并读取：src_ip(4) + dst_ip(4) = 8 字节，一次性读取为 u64
        const ip_pair = std.mem.readInt(u64, iph[12..20], .big);
        const ip_hash: u32 = @truncate(ip_pair ^ (ip_pair >> 32));

        const ihl: usize = @as(usize, iph[0] & 0x0F) * 4;
        const transport_start = ip_start + ihl;

        if (data.len < transport_start + 4) return ip_hash;

        // 合并读取：src_port(2) + dst_port(2) = 4 字节，一次性读取为 u32
        const port_pair = std.mem.readInt(u32, data[transport_start..][0..4], .big);

        if (protocol == 6 or protocol == 17) {
            return ip_hash ^ port_pair;
        }

        return ip_hash;
    }

    if (version == 6) {
        if (data.len < ip_start + 40 + 4) return 0;

        const ip6h = data[ip_start..];
        var hash: u32 = 0;

        hash ^= std.mem.readInt(u32, ip6h[8..12], .big);
        hash ^= std.mem.readInt(u32, ip6h[12..16], .big);
        hash ^= std.mem.readInt(u32, ip6h[16..20], .big);
        hash ^= std.mem.readInt(u32, ip6h[20..24], .big);

        const src_port = std.mem.readInt(u16, data[ip_start + 40 ..][0..2], .big);
        const dst_port = std.mem.readInt(u16, data[ip_start + 40 ..][2..4], .big);
        hash ^= @as(u32, src_port) ^ @as(u32, dst_port);

        return hash;
    }

    return 0;
}

// 根据哈希选择处理工作者索引
pub fn selectProcessingWorkerIdx(hash: u32, worker_count: usize) usize {
    if (worker_count == 0) return 0;
    return @as(usize, hash % @as(u32, @intCast(worker_count)));
}

test "worker_pool: computeConnHash - IPv4 TCP" {
    var pkt: [60]u8 = [_]u8{0} ** 60;

    pkt[12..14].* = [_]u8{ 0x08, 0x00 };

    const iph = pkt[14..34];
    iph[0] = 0x45;
    iph[9] = 6;
    std.mem.writeInt(u32, iph[12..16], 0xC0A80001, .big);
    std.mem.writeInt(u32, iph[16..20], 0xC0A80002, .big);

    const tcph = pkt[34..38];
    std.mem.writeInt(u16, tcph[0..2], 12345, .big);
    std.mem.writeInt(u16, tcph[2..4], 80, .big);

    const hash = computeConnHash(&pkt);
    try std.testing.expect(hash != 0);
}

test "worker_pool: computeConnHash - IPv4 UDP" {
    var pkt: [60]u8 = [_]u8{0} ** 60;

    pkt[12..14].* = [_]u8{ 0x08, 0x00 };

    const iph = pkt[14..34];
    iph[0] = 0x45;
    iph[9] = 17;
    std.mem.writeInt(u32, iph[12..16], 0xC0A80001, .big);
    std.mem.writeInt(u32, iph[16..20], 0xC0A80002, .big);

    const udph = pkt[34..38];
    std.mem.writeInt(u16, udph[0..2], 53, .big);
    std.mem.writeInt(u16, udph[2..4], 12345, .big);

    const hash = computeConnHash(&pkt);
    try std.testing.expect(hash != 0);
}

test "worker_pool: computeConnHash - too short returns 0" {
    const short_pkt: [20]u8 = [_]u8{0} ** 20;
    try std.testing.expectEqual(@as(u32, 0), computeConnHash(&short_pkt));
}

test "worker_pool: selectProcessingWorkerIdx - distributes evenly" {
    var counts: [4]usize = [_]usize{0} ** 4;

    var i: u32 = 0;
    while (i < 1000) : (i += 1) {
        const idx = selectProcessingWorkerIdx(i, 4);
        counts[idx] += 1;
    }

    for (counts) |count| {
        try std.testing.expect(count >= 200 and count <= 300);
    }
}

test "worker_pool: ProcessingWorker - init and deinit" {
    const allocator = std.testing.allocator;

    var worker = try ProcessingWorker.init(allocator, 0, 0, 0, 64);
    defer worker.deinit(allocator);

    try std.testing.expectEqual(@as(u16, 0), worker.id);
    try std.testing.expectEqual(@as(usize, 0), worker.queueDepth());
}

test "worker_pool: ProcessingWorker - enqueue and dequeue" {
    const allocator = std.testing.allocator;

    var worker = try ProcessingWorker.init(allocator, 0, 0, 0, 64);
    defer worker.deinit(allocator);

    const item = DispatchItem{
        .conn_hash = 12345,
        .packet_ptr = 0xDEADBEEF,
        .queue_id = 0,
    };

    try std.testing.expect(worker.enqueuePacket(item));
    try std.testing.expectEqual(@as(usize, 1), worker.queueDepth());

    const dequeued = worker.dequeuePacket();
    try std.testing.expect(dequeued != null);
    try std.testing.expectEqual(@as(u32, 12345), dequeued.?.conn_hash);
    try std.testing.expectEqual(@as(usize, 0), worker.queueDepth());
}

test "worker_pool: RxWorker - init and setProcessingWorkers" {
    const allocator = std.testing.allocator;

    var worker = try RxWorker.init(allocator, 0, 0, 0, 0);
    defer worker.deinit(allocator);

    try std.testing.expectEqual(@as(u16, 0), worker.id);
    try std.testing.expectEqual(@as(usize, 0), worker.processing_worker_ids.len);

    const proc_ids = [_]u16{ 0, 1, 2, 3 };
    try worker.setProcessingWorkers(allocator, &proc_ids);
    try std.testing.expectEqual(@as(usize, 4), worker.processing_worker_ids.len);
}

test "worker_pool: RxWorker - selectWorker distributes by hash" {
    const allocator = std.testing.allocator;

    var worker = try RxWorker.init(allocator, 0, 0, 0, 0);
    defer worker.deinit(allocator);

    const proc_ids = [_]u16{ 10, 20, 30, 40 };
    try worker.setProcessingWorkers(allocator, &proc_ids);

    const w0 = worker.selectWorker(0);
    const w1 = worker.selectWorker(1);
    const w2 = worker.selectWorker(2);
    const w3 = worker.selectWorker(3);

    try std.testing.expectEqual(@as(u16, 10), w0);
    try std.testing.expectEqual(@as(u16, 20), w1);
    try std.testing.expectEqual(@as(u16, 30), w2);
    try std.testing.expectEqual(@as(u16, 40), w3);
}
