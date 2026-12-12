//! mbuf 内存池管理模块。
//! 封装 DPDK rte_mempool 的创建、销毁、分配与归还操作，提供简洁的 MempoolManager 接口。

const std = @import("std");
const c = @import("c.zig");

// mbuf 数据区大小
pub const MBUF_DATA_SIZE: u32 = 4096;
// 每核心缓存大小
pub const MEMPOOL_CACHE_SIZE: u32 = 250;
// 私有数据区大小
pub const MEMPOOL_PRIV_SIZE: u16 = 0;

// 内存池管理器，封装 DPDK rte_mempool 的创建、分配和释放操作
pub const MempoolManager = struct {
    mempool: ?*c.rte_mempool,
    numa_node: u16,

    // 创建一个新的 mbuf 内存池
    pub fn init(name: []const u8, size: u32, numa_node: u16) !MempoolManager {
        const mp = c.rte_pktmbuf_pool_create(
            @ptrCast(name.ptr),
            size,
            MEMPOOL_CACHE_SIZE,
            MEMPOOL_PRIV_SIZE,
            MBUF_DATA_SIZE,
            @intCast(numa_node),
        );

        if (mp == null) {
            std.log.err("DPDK: rte_pktmbuf_pool_create failed", .{});
            return error.MempoolCreateFailed;
        }

        std.log.info("DPDK: mempool created: name={s} size={} numa={}", .{ name, size, numa_node });

        return .{
            .mempool = mp.?,
            .numa_node = numa_node,
        };
    }

    // 释放内存池
    pub fn deinit(self: *MempoolManager) void {
        if (self.mempool) |mp| {
            c.rte_mempool_free(mp);
            self.mempool = null;
        }
    }

    // 从内存池分配一个 mbuf
    pub fn get(self: *MempoolManager) ?*c.rte_mbuf {
        return c.rte_pktmbuf_alloc(self.mempool);
    }

    // 将 mbuf 归还到内存池（通过释放）
    pub fn put(self: *MempoolManager, mbuf: *c.rte_mbuf) void {
        _ = self;
        c.rte_pktmbuf_free(mbuf);
    }

    // 批量将 mbuf 归还到内存池
    pub fn putBulk(self: *MempoolManager, mbufs: []*c.rte_mbuf, count: usize) void {
        if (count == 0) return;
        c.rte_mempool_put_bulk(self.mempool, @ptrCast(mbufs.ptr), @intCast(count));
    }

    // 查询内存池中可用的 mbuf 数量
    pub fn available(self: *const MempoolManager) u32 {
        if (self.mempool) |mp| {
            return @intCast(c.rte_mempool_avail_count(mp));
        }
        return 0;
    }
};
