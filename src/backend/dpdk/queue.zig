//! DPDK 端口队列管理模块。
//! 提供端口配置、RX/TX 队列设置、端口启动/停止等功能的封装。

const std = @import("std");
const c = @import("c.zig");
const mempool = @import("mempool.zig");

// 默认 RX 描述符数量
pub const DEFAULT_RX_DESC: u16 = 2048;
// 默认 TX 描述符数量
// net_af_packet PMD 下 TX ring 必须足够大，防止高并发时 rte_eth_tx_burst 返回 0 锁死
pub const DEFAULT_TX_DESC: u16 = 2048;

// 队列配置，包含端口 ID、队列 ID、NUMA 节点及描述符数量
pub const QueueConfig = struct {
    port_id: u16,
    queue_id: u16,
    numa_node: u16,
    rx_desc: u16,
    tx_desc: u16,
};

// 配置端口的 RX 和 TX 队列数量（使用默认无 RSS 配置）
pub fn configurePort(port_id: u16, rx_queues: u16, tx_queues: u16) !void {
    const rc = c.rte_eth_dev_configure(port_id, rx_queues, tx_queues);
    if (rc < 0) {
        std.log.err("DPDK: rte_eth_dev_configure failed: port={} rx_q={} tx_q={} rc={}", .{
            port_id,
            rx_queues,
            tx_queues,
            rc,
        });
        return error.PortConfigureFailed;
    }
    std.log.info("DPDK: port configured: port={} rx_q={} tx_q={}", .{ port_id, rx_queues, tx_queues });
}

/// 配置端口的 RX/TX 队列并启用 RSS Toeplitz 硬件分流
/// 当队列数 > 1 时自动启用 RSS，使用与 AF_XDP 软件 RSS 一致的标准 Toeplitz 键
pub fn configurePortRss(port_id: u16, rx_queues: u16, tx_queues: u16) !void {
    if (rx_queues <= 1) {
        // 单队列无需 RSS，走普通配置路径
        return configurePort(port_id, rx_queues, tx_queues);
    }

    // 使用默认 Toeplitz 键配置 RSS（与 AF_XDP 软件 RSS 键一致）
    const rc = c.rte_eth_dev_configure_rss(port_id, rx_queues, tx_queues, null, 0);
    if (rc < 0) {
        std.log.warn("DPDK: RSS configure failed (rc={}), falling back to non-RSS", .{rc});
        // RSS 不支持时回退到普通配置
        return configurePort(port_id, rx_queues, tx_queues);
    }

    const key_len = c.rte_get_default_rss_key_len();
    std.log.info("DPDK: port configured with RSS Toeplitz: port={} rx_q={} tx_q={} rss_key_len={}", .{
        port_id, rx_queues, tx_queues, key_len,
    });
}

// 设置指定端口的 RX 队列
pub fn setupRxQueue(cfg: QueueConfig, mp: *mempool.MempoolManager) !void {
    const rc = c.rte_eth_rx_queue_setup(
        cfg.port_id,
        cfg.queue_id,
        cfg.rx_desc,
        @intCast(cfg.numa_node),
        mp.mempool,
    );

    if (rc < 0) {
        std.log.err("DPDK: rte_eth_rx_queue_setup failed: port={} queue={} rc={}", .{
            cfg.port_id,
            cfg.queue_id,
            rc,
        });
        return error.RxQueueSetupFailed;
    }

    std.log.info("DPDK: RX queue setup: port={} queue={}", .{ cfg.port_id, cfg.queue_id });
}

// 设置指定端口的 TX 队列
pub fn setupTxQueue(cfg: QueueConfig) !void {
    const rc = c.rte_eth_tx_queue_setup(
        cfg.port_id,
        cfg.queue_id,
        cfg.tx_desc,
        @intCast(cfg.numa_node),
    );

    if (rc < 0) {
        std.log.err("DPDK: rte_eth_tx_queue_setup failed: port={} queue={} rc={}", .{
            cfg.port_id,
            cfg.queue_id,
            rc,
        });
        return error.TxQueueSetupFailed;
    }

    std.log.info("DPDK: TX queue setup: port={} queue={}", .{ cfg.port_id, cfg.queue_id });
}

// 启动端口并启用混杂模式
pub fn startPort(port_id: u16) !void {
    const rc = c.rte_eth_dev_start(port_id);
    if (rc < 0) {
        std.log.err("DPDK: rte_eth_dev_start failed: port={} rc={}", .{ port_id, rc });
        return error.PortStartFailed;
    }

    c.rte_eth_promiscuous_enable(port_id);
    std.log.info("DPDK: port started: port={}", .{port_id});
}

// 停止端口
pub fn stopPort(port_id: u16) void {
    _ = c.rte_eth_dev_stop(port_id);
    std.log.info("DPDK: port stopped: port={}", .{port_id});
}

// ============================================================================
// 单元测试
// ============================================================================

test "queue: QueueConfig - field assignment" {
    const qcfg = QueueConfig{
        .port_id = 3,
        .queue_id = 7,
        .numa_node = 1,
        .rx_desc = DEFAULT_RX_DESC,
        .tx_desc = DEFAULT_TX_DESC,
    };
    try std.testing.expectEqual(@as(u16, 3), qcfg.port_id);
    try std.testing.expectEqual(@as(u16, 7), qcfg.queue_id);
    try std.testing.expectEqual(@as(u16, 1), qcfg.numa_node);
    try std.testing.expectEqual(DEFAULT_RX_DESC, qcfg.rx_desc);
    try std.testing.expectEqual(DEFAULT_TX_DESC, qcfg.tx_desc);
}

test "queue: QueueConfig - default descriptor counts" {
    try std.testing.expectEqual(@as(u16, 2048), DEFAULT_RX_DESC);
    try std.testing.expectEqual(@as(u16, 2048), DEFAULT_TX_DESC);
}
