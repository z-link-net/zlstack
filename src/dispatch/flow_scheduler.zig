//! 单个 Queue Runtime 内稳定的流到工作线程映射。
//! P0-PERF：64 字节缓存行对齐的 4 路组相联流表。
//! 消除最坏 O(N)=4096 的线性探测循环，保证在单个 64 字节 CPU 缓存行内
//! 完成严格 O(1) 查找（每个桶 4 路）。
const std = @import("std");

pub const FlowError = error{ NoWorkers, TableFull };

pub const FlowScheduler = struct {
    pub const BUCKET_WAYS: usize = 4;
    pub const NUM_BUCKETS: usize = 4096; // 4096 个桶 * 4 路 = 16,384 流容量
    pub const BUCKET_MASK: usize = NUM_BUCKETS - 1;

    pub const Entry = extern struct {
        hash: u64 = 0,
        worker: u16 = 0,
        used: u8 = 0,
        _pad: [5]u8 = [_]u8{0} ** 5,
    }; // sizeof(Entry) == 16 字节

    pub const Bucket = extern struct {
        entries: [BUCKET_WAYS]Entry = [_]Entry{.{}} ** BUCKET_WAYS,
    }; // sizeof(Bucket) == 64 字节（恰好 1 个 CPU 缓存行）

    buckets: [NUM_BUCKETS]Bucket = [_]Bucket{.{}} ** NUM_BUCKETS,

    /// 将流哈希映射到桶。
    ///
    /// 取原始低位会使桶选择仅依赖
    /// 哈希末端保留的字段。对于同一
    /// App（相同目的端口）的 QUIC/TCP 流，这些位对每个客户端
    /// 连接都相同，因此它们都会争用同样的 4 路；伪 LRU
    /// 替换随后会逐出活跃流，导致其工作线程亲和性丢失。
    /// 因此先折叠整个字，让源端口参与。
    fn bucketIndex(flow_hash: u64) usize {
        var h = flow_hash;
        h ^= h >> 32;
        h *%= 0x9E3779B97F4A7C15;
        h ^= h >> 29;
        return @as(usize, @truncate(h >> 32)) & BUCKET_MASK;
    }

    pub fn choose(self: *FlowScheduler, flow_hash: u64, worker_count: u16) FlowError!u16 {
        if (worker_count == 0) return error.NoWorkers;
        const b_idx = bucketIndex(flow_hash);
        const bucket = &self.buckets[b_idx];

        // 1. 快路径：检查流是否已在桶内 4 路中的任意一路（1 个缓存行）
        inline for (0..BUCKET_WAYS) |i| {
            const entry = &bucket.entries[i];
            if (entry.used != 0 and entry.hash == flow_hash) {
                return entry.worker;
            }
        }

        // 2. 流不存在：在桶中寻找空闲槽位
        const target_worker: u16 = @intCast(flow_hash % worker_count);
        inline for (0..BUCKET_WAYS) |i| {
            const entry = &bucket.entries[i];
            if (entry.used == 0) {
                entry.* = .{
                    .hash = flow_hash,
                    .worker = target_worker,
                    .used = 1,
                    ._pad = [_]u8{0} ** 5,
                };
                return target_worker;
            }
        }

        // 3. 桶已满：使用 flow_hash 高位进行伪 LRU 受害者选择
        const victim_idx = @as(usize, @truncate(flow_hash >> 16)) & (BUCKET_WAYS - 1);
        bucket.entries[victim_idx] = .{
            .hash = flow_hash,
            .worker = target_worker,
            .used = 1,
            ._pad = [_]u8{0} ** 5,
        };
        return target_worker;
    }

    /// 使用当前压力快照为新流选择工作线程。
    /// 已有条目始终保留其原始工作线程，因此更改
    /// 快照不会迁移协议状态。
    pub fn chooseWithPressure(self: *FlowScheduler, flow_hash: u64, worker_loads: []const u32) FlowError!u16 {
        if (worker_loads.len == 0) return error.NoWorkers;
        const b_idx = bucketIndex(flow_hash);
        const bucket = &self.buckets[b_idx];

        // 1. 检查已有
        inline for (0..BUCKET_WAYS) |i| {
            const entry = &bucket.entries[i];
            if (entry.used != 0 and entry.hash == flow_hash) {
                return entry.worker;
            }
        }

        // 2. 新流：选择负载最低的工作线程
        var selected: usize = @intCast(flow_hash % worker_loads.len);
        for (worker_loads, 0..) |load, worker| {
            if (load < worker_loads[selected]) selected = worker;
        }
        const target_worker: u16 = @intCast(selected);

        // 找到空闲槽位
        inline for (0..BUCKET_WAYS) |i| {
            const entry = &bucket.entries[i];
            if (entry.used == 0) {
                entry.* = .{
                    .hash = flow_hash,
                    .worker = target_worker,
                    .used = 1,
                    ._pad = [_]u8{0} ** 5,
                };
                return target_worker;
            }
        }

        // 3. 桶已满：伪 LRU 受害者替换
        const victim_idx = @as(usize, @truncate(flow_hash >> 16)) & (BUCKET_WAYS - 1);
        bucket.entries[victim_idx] = .{
            .hash = flow_hash,
            .worker = target_worker,
            .used = 1,
            ._pad = [_]u8{0} ** 5,
        };
        return target_worker;
    }
};

test "flow_scheduler: flow scheduler data structure sizes" {
    try std.testing.expectEqual(@as(usize, 16), @sizeOf(FlowScheduler.Entry));
    try std.testing.expectEqual(@as(usize, 64), @sizeOf(FlowScheduler.Bucket));
}

test "flow_scheduler: flow scheduler preserves affinity" {
    var scheduler = FlowScheduler{};
    const first = try scheduler.choose(1234, 4);
    try std.testing.expectEqual(first, try scheduler.choose(1234, 8));
}

test "flow_scheduler: flow scheduler uses pressure only for new flows" {
    var scheduler = FlowScheduler{};
    const first = try scheduler.chooseWithPressure(11, &[_]u32{ 9, 2, 5 });
    try std.testing.expectEqual(@as(u16, 1), first);

    const existing = try scheduler.chooseWithPressure(11, &[_]u32{ 0, 99, 0 });
    try std.testing.expectEqual(first, existing);

    const next = try scheduler.chooseWithPressure(12, &[_]u32{ 8, 1, 4 });
    try std.testing.expectEqual(@as(u16, 1), next);
}
