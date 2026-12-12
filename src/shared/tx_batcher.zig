//! TX 批量发送批处理器。
const std = @import("std");
const zlink = @import("../adapter/zlink_types.zig");
const cache_line = @import("cache_line.zig");

/// TX 待发送帧元数据
pub const TxFramePending = struct {
    frame: zlink.TxFrameMeta,
    shard_idx: usize,
};

/// TX Doorbell 批量聚合器
/// 由空闲 RX 线程在 poll() 间隙驱动
pub const TxDoorbellBatcher = struct {
    /// 每个 shard 的 TX 待发送队列 (SPSC)
    pending_queues: []TxPendingQueue,
    /// 批量暂存缓冲区
    batch_buf: []zlink.TxFrameMeta,
    /// 批量阈值
    batch_threshold: u32 = 32,
    /// 上次 flush 时间戳
    last_flush_ns: u64 align(64) = 0,
    /// 批量超时 (纳秒)
    batch_timeout_ns: u64 = 50_000, // 50us

    shard_count: usize,

    const TxPendingQueue = struct {
        write_idx: u32 align(64) = 0,
        read_idx: u32 align(64) = 0,
        buffer: []zlink.TxFrameMeta,

        pub fn tryPush(self: *TxPendingQueue, frame: zlink.TxFrameMeta) bool {
            const next = (self.write_idx + 1) & (@as(u32, @intCast(self.buffer.len)) - 1);
            if (next == self.read_idx) return false;
            self.buffer[self.write_idx] = frame;
            self.write_idx = next;
            return true;
        }

        pub fn drain(self: *TxPendingQueue, dst: []zlink.TxFrameMeta) usize {
            var count: usize = 0;
            while (self.read_idx != self.write_idx and count < dst.len) {
                dst[count] = self.buffer[self.read_idx];
                self.read_idx = (self.read_idx + 1) & (@as(u32, @intCast(self.buffer.len)) - 1);
                count += 1;
            }
            return count;
        }
    };
};

/// 初始化 TxDoorbellBatcher
/// 每个 shard 的 pending queue 容量为 256
pub fn initTxBatcher(allocator: std.mem.Allocator, shard_count: usize) !TxDoorbellBatcher {
    const queues = try allocator.alloc(TxDoorbellBatcher.TxPendingQueue, shard_count);
    const batch_buf = try allocator.alloc(zlink.TxFrameMeta, 512);

    for (queues, 0..) |*q, i| {
        q.* = TxDoorbellBatcher.TxPendingQueue{
            .buffer = try allocator.alloc(zlink.TxFrameMeta, 256),
        };
        _ = i;
    }

    return TxDoorbellBatcher{
        .pending_queues = queues,
        .batch_buf = batch_buf,
        .shard_count = shard_count,
    };
}
