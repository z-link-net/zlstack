//! DPDK 后端类型定义。
//! 定义 DPDK 后端中使用的常量、配置结构体、端口信息、数据包缓冲区和队列上下文等类型。

const std = @import("std");
const c = @import("c.zig");

// 端口 ID 最大值
pub const MAX_PORT_ID: u16 = 128;
// 队列 ID 最大值
pub const MAX_QUEUE_ID: u16 = 1024;
// 最大内存池数量
pub const MAX_MEMPOOLS: usize = 256;
// 最大队列数量
pub const MAX_QUEUES: usize = 64;
// 每次 burst 接收的最大包数
pub const RX_BURST_SIZE: usize = 32;
// poll() 空闲阻塞期间可预取的待处理 mbuf 上限（供同轮 recvBatchPktEntry drain）
pub const PENDING_CAPACITY: usize = 256;
// poll() 空闲忙轮询的每毫秒迭代预算（替代 clock_gettime 计时）
pub const POLL_ITERS_PER_MS: usize = 512;

// DPDK 后端上下文，记录端口、队列、NUMA 节点及统计信息
pub const DpdkContext = struct {
    port_id: u16,
    queue_id: u16,
    numa_node: u16,
    mempool: ?*anyopaque,
    stats: struct {
        rx_pkts: usize,
        tx_pkts: usize,
        rx_bytes: usize,
        tx_bytes: usize,
    },
};

// DPDK 配置项，包含端口名、接口名、队列数、内存池大小及虚拟设备选项
pub const DpdkConfig = struct {
    port_name: []const u8,
    interface: []const u8,
    queue_count: u32,
    mempool_size: u32,
    use_hugepages: bool,
    auto_detect: bool,
    use_vdev: bool,
    vdev_type: enum { af_packet, virtio_user },
};

// 端口信息，包含端口 ID、NUMA 节点、MAC 地址、MTU 及链路状态
pub const PortInfo = struct {
    port_id: u16,
    numa_node: u16,
    mac_addr: [6]u8,
    mtu: u16,
    link_up: bool,
};

// DPDK 数据包缓冲区，保存从 mbuf 拷贝的包数据和元信息
pub const DpdkPktBuf = struct {
    // 包数据存储区
    data: [2048]u8,
    // 实际数据长度
    data_len: usize,
    // 引用计数
    refcnt: u32,
    // 关联的 mbuf 指针
    mbuf: ?*c.rte_mbuf,

    // 释放关联的 mbuf 并将引用计数置零
    pub fn release(self: *DpdkPktBuf) void {
        if (self.mbuf) |m| {
            c.rte_pktmbuf_free(m);
            self.mbuf = null;
        }
        self.refcnt = 0;
    }
};

// DPDK 队列上下文，保存每个队列的运行时可重用状态
pub const DpdkQueueCtx = struct {
    port_id: u16,
    queue_id: u16,
    numa_node: u16,
    // burst 接收用的 mbuf 数组
    mbufs: [RX_BURST_SIZE]*c.rte_mbuf,
    // 接收数据包缓冲区数组
    rx_pkt_bufs: [RX_BURST_SIZE]DpdkPktBuf,
    // poll() 空闲阻塞期间预取的 mbuf，供同轮 recvBatchPktEntry drain
    pending_mbufs: [PENDING_CAPACITY]*c.rte_mbuf,
    // 当前 pending_mbufs 中有效的 mbuf 数量
    pending_count: usize,

    // 创建并返回一个新的队列上下文
    pub fn init(port_id: u16, queue_id: u16, numa_node: u16) DpdkQueueCtx {
        return .{
            .port_id = port_id,
            .queue_id = queue_id,
            .numa_node = numa_node,
            .mbufs = undefined,
            .rx_pkt_bufs = undefined,
            .pending_mbufs = undefined,
            .pending_count = 0,
        };
    }
};

test "types: DpdkQueueCtx - init sets port/queue/numa" {
    const ctx = DpdkQueueCtx.init(2, 5, 1);
    try std.testing.expectEqual(@as(u16, 2), ctx.port_id);
    try std.testing.expectEqual(@as(u16, 5), ctx.queue_id);
    try std.testing.expectEqual(@as(u16, 1), ctx.numa_node);
}

test "types: DpdkPktBuf - default fields are zero/null" {
    const pb: DpdkPktBuf = .{
        .data = std.mem.zeroes([2048]u8),
        .data_len = 0,
        .refcnt = 0,
        .mbuf = null,
    };
    try std.testing.expectEqual(@as(usize, 0), pb.data_len);
    try std.testing.expectEqual(@as(u32, 0), pb.refcnt);
    try std.testing.expect(pb.mbuf == null);
}

test "types: DpdkPktBuf - data write and read" {
    var pb: DpdkPktBuf = .{
        .data = std.mem.zeroes([2048]u8),
        .data_len = 0,
        .refcnt = 0,
        .mbuf = null,
    };
    const payload = "HELLO";
    @memcpy(pb.data[0..payload.len], payload);
    pb.data_len = payload.len;
    try std.testing.expectEqualStrings("HELLO", pb.data[0..pb.data_len]);
}

test "types: DpdkConfig - field defaults" {
    const cfg = DpdkConfig{
        .port_name = "0000:01:00.0",
        .interface = "eth0",
        .queue_count = 4,
        .mempool_size = 4096,
        .use_hugepages = true,
        .auto_detect = false,
        .use_vdev = false,
        .vdev_type = .af_packet,
    };
    try std.testing.expectEqualStrings("0000:01:00.0", cfg.port_name);
    try std.testing.expectEqual(@as(u32, 4), cfg.queue_count);
    try std.testing.expect(cfg.use_hugepages);
    try std.testing.expect(!cfg.auto_detect);
}
