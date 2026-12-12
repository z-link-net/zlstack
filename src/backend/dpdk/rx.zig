//! DPDK 数据包接收模块。
//! 封装 DPDK rte_eth_rx_burst 接口，提供批量接收、数据提取、mbuf 释放等功能。

const std = @import("std");
const c = @import("c.zig");
const counters = @import("counters.zig");
const types = @import("types.zig");

// 单次 burst 接收的最大数据包数
pub const MAX_RX_BURST: usize = 32;

// 从指定端口/队列 burst 接收一批 mbuf
pub fn rxBurst(port_id: u16, queue_id: u16, mbufs: []*c.rte_mbuf, max_count: usize) usize {
    const nb_rx = c.rte_eth_rx_burst(port_id, queue_id, @ptrCast(mbufs.ptr), @intCast(max_count));
    return @intCast(nb_rx);
}

// 从 mbuf 中提取数据包内容到输出缓冲区
pub fn extractPacketData(mbuf: *c.rte_mbuf, out: []u8) usize {
    const data_ptr: [*]u8 = @ptrCast(@alignCast(c.rte_pktmbuf_mtod(mbuf)));
    const data_len: usize = @intCast(c.rte_pktmbuf_data_len(mbuf));

    const copy_len = @min(data_len, out.len);
    @memcpy(out[0..copy_len], data_ptr[0..copy_len]);

    return copy_len;
}

// 批量释放 mbuf
pub fn freeMbufs(mbufs: []*c.rte_mbuf, count: usize) void {
    for (mbufs[0..count]) |mbuf| {
        c.rte_pktmbuf_free(mbuf);
    }
}

// 预取数据到 CPU 缓存，优化后续读取性能
inline fn prefetchForRead(ptr: *const anyopaque) void {
    @prefetch(ptr, .{ .rw = .read, .cache = .data });
}

// 从一批 mbuf 中批量提取数据包到输出缓冲区，并更新统计计数器
pub fn recvBatchFromMbufs(
    mbufs: []*c.rte_mbuf,
    count: usize,
    out: [][]u8,
    out_lens: []usize,
) usize {
    const batch_size = @min(count, out.len);

    for (0..batch_size) |i| {
        prefetchForRead(mbufs[i]);
    }

    var total_bytes: usize = 0;
    for (0..batch_size) |i| {
        out_lens[i] = extractPacketData(mbufs[i], out[i]);
        total_bytes += out_lens[i];
    }

    freeMbufs(mbufs, batch_size);

    _ = counters.rx_pkts.fetchAdd(batch_size, .monotonic);
    _ = counters.rx_bytes.fetchAdd(total_bytes, .monotonic);

    return batch_size;
}

// 以 DpdkPktBuf 形式批量接收数据包，保留 mbuf 引用以便延迟释放
pub fn recvBatchPkt(
    ctx: *types.DpdkQueueCtx,
    out: []*anyopaque,
) usize {
    const batch_size = @min(out.len, types.RX_BURST_SIZE);
    const n = rxBurst(ctx.port_id, ctx.queue_id, &ctx.mbufs, batch_size);
    if (n == 0) {
        _ = counters.rx_empty_polls.fetchAdd(1, .monotonic);
        return 0;
    }

    _ = counters.rx_batch_calls.fetchAdd(1, .monotonic);
    _ = counters.rx_batch_pkts.fetchAdd(n, .monotonic);

    for (0..n) |i| {
        prefetchForRead(ctx.mbufs[i]);
    }

    var total_bytes: usize = 0;
    for (0..n) |i| {
        const mbuf = ctx.mbufs[i];
        const data_ptr: [*]u8 = @ptrCast(@alignCast(c.rte_pktmbuf_mtod(mbuf)));
        const data_len: usize = @intCast(c.rte_pktmbuf_data_len(mbuf));

        const copy_len = @min(data_len, ctx.rx_pkt_bufs[i].data.len);
        @memcpy(ctx.rx_pkt_bufs[i].data[0..copy_len], data_ptr[0..copy_len]);
        ctx.rx_pkt_bufs[i].data_len = copy_len;
        ctx.rx_pkt_bufs[i].mbuf = mbuf;
        ctx.rx_pkt_bufs[i].refcnt = 1;

        out[i] = @ptrCast(&ctx.rx_pkt_bufs[i]);
        total_bytes += copy_len;
    }

    _ = counters.rx_pkts.fetchAdd(n, .monotonic);
    _ = counters.rx_bytes.fetchAdd(total_bytes, .monotonic);

    return n;
}
