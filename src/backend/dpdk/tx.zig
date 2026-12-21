//! DPDK 数据包发送模块。
//! 封装 DPDK rte_eth_tx_burst 接口，提供数据拷贝到 mbuf、批量发送及计数器更新功能。

const std = @import("std");
const c = @import("c.zig");
const mempool = @import("mempool.zig");
const counters = @import("counters.zig");

// 单次 burst 发送的最大数据包数（增大 TX burst 摊薄 PMD 调用开销；RX burst 保持 32 控制队列上下文大小）
pub const MAX_TX_BURST: usize = 64;

// 将数据拷贝到 mbuf 中并设置长度，返回是否成功
pub fn prepareMbuf(mbuf: *c.rte_mbuf, data: []const u8) bool {
    return prepareMbufWithFlags(mbuf, data, 0, 0, 0);
}

/// 支持硬件卸载标记的 mbuf 准备
pub fn prepareMbufWithFlags(mbuf: *c.rte_mbuf, data: []const u8, zlink_ol_flags: u64, l2_len: u8, l3_len: u8) bool {
    const buf_ptr: [*]u8 = @ptrCast(@alignCast(c.rte_pktmbuf_mtod(mbuf)));

    if (data.len > @as(usize, c.rte_pktmbuf_buf_len(mbuf)) - c.rte_pktmbuf_data_off(mbuf)) {
        return false;
    }

    @memcpy(buf_ptr[0..data.len], data);
    c.rte_pktmbuf_set_len(mbuf, @intCast(data.len));
    c.rte_set_tx_offload_flags(mbuf, zlink_ol_flags, l2_len, l3_len);

    return true;
}

// 从指定端口/队列 burst 发送一批 mbuf
pub fn txBurst(port_id: u16, queue_id: u16, mbufs: []*c.rte_mbuf, count: usize) usize {
    const nb_tx = c.rte_eth_tx_burst(port_id, queue_id, @ptrCast(mbufs.ptr), @intCast(count));
    return @intCast(nb_tx);
}

// 批量发送数据包：从内存池分配 mbuf、拷贝数据、burst 发送并更新统计计数器
pub fn sendBatch(
    port_id: u16,
    queue_id: u16,
    mp: *mempool.MempoolManager,
    bufs: [][]const u8,
) usize {
    var mbufs: [MAX_TX_BURST]*c.rte_mbuf = undefined;
    const batch_size = @min(bufs.len, MAX_TX_BURST);

    var prepared: usize = 0;
    for (0..batch_size) |i| {
        const mbuf = mp.get() orelse break;
        if (prepareMbuf(mbuf, bufs[i])) {
            mbufs[prepared] = mbuf;
            prepared += 1;
        } else {
            mp.put(mbuf);
        }
    }

    if (prepared == 0) return 0;

    const nb_tx = txBurst(port_id, queue_id, &mbufs, prepared);

    for (nb_tx..prepared) |i| {
        c.rte_pktmbuf_free(mbufs[i]);
    }

    if (nb_tx > 0) {
        var tx_bytes: usize = 0;
        for (0..nb_tx) |i| {
            tx_bytes += @intCast(c.rte_pktmbuf_data_len(mbufs[i]));
        }
        _ = counters.tx_pkts.fetchAdd(nb_tx, .monotonic);
        _ = counters.tx_bytes.fetchAdd(tx_bytes, .monotonic);
        _ = counters.tx_batch_calls.fetchAdd(1, .monotonic);
        _ = counters.tx_batch_pkts.fetchAdd(nb_tx, .monotonic);
    }

    return nb_tx;
}
