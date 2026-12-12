//! DPDK C 语言绑定的 Zig 封装层。
//! 通过 @cImport 导入 DPDK 头文件，并将 C 函数重新导出为 Zig 可调用的函数。
//! 部分函数由 zl_rte_* 包装函数桥接（处理 C ABI 兼容性），其余直接透传。

const c_import = @cImport({
    @cInclude("dpdk_import.h");
});

// EAL（环境抽象层）初始化与清理
extern fn zl_rte_eal_init(argc: c_int, argv: [*]?[*:0]const u8) c_int;
pub const rte_eal_init = zl_rte_eal_init;
pub const rte_eal_cleanup = c_import.rte_eal_cleanup;

// 端口发现与信息查询
pub const rte_eth_dev_count_avail = c_import.rte_eth_dev_count_avail;
pub const rte_eth_dev_info_get = c_import.rte_eth_dev_info_get;
pub const rte_eth_dev_socket_id = c_import.rte_eth_dev_socket_id;
pub const rte_eth_macaddr_get = c_import.rte_eth_macaddr_get;
pub const rte_eth_dev_get_name_by_port = c_import.rte_eth_dev_get_name_by_port;

// 核心与 NUMA 信息
pub const rte_lcore_id = c_import.rte_lcore_id;
pub const rte_lcore_to_socket_id = c_import.rte_lcore_to_socket_id;

// 内存池操作（mbuf 池）
pub const rte_pktmbuf_pool_create = c_import.rte_pktmbuf_pool_create;
pub const rte_mempool_free = c_import.rte_mempool_free;
pub const rte_mempool_get = c_import.rte_mempool_get;
pub const rte_mempool_put = c_import.rte_mempool_put;
pub const rte_mempool_put_bulk = c_import.rte_mempool_put_bulk;
pub const rte_mempool_avail_count = c_import.rte_mempool_avail_count;

// DPDK 类型结构体定义
pub const rte_eth_dev_info = c_import.rte_eth_dev_info;
pub const rte_eth_rxconf = c_import.rte_eth_rxconf;
pub const rte_eth_txconf = c_import.rte_eth_txconf;
pub const rte_mbuf = c_import.rte_mbuf;
pub const rte_mempool = c_import.rte_mempool;

// mbuf 分配与释放
extern fn zl_rte_pktmbuf_alloc(mp: ?*c_import.rte_mempool) ?*c_import.rte_mbuf;
pub const rte_pktmbuf_alloc = zl_rte_pktmbuf_alloc;

// mbuf 数据指针获取
extern fn zl_rte_pktmbuf_mtod(m: ?*c_import.rte_mbuf) ?*anyopaque;
pub const rte_pktmbuf_mtod = zl_rte_pktmbuf_mtod;

// mbuf 数据长度查询
extern fn zl_rte_pktmbuf_data_len(m: ?*c_import.rte_mbuf) u16;
pub const rte_pktmbuf_data_len = zl_rte_pktmbuf_data_len;

// mbuf 包总长度查询
extern fn zl_rte_pktmbuf_pkt_len(m: ?*c_import.rte_mbuf) u32;
pub const rte_pktmbuf_pkt_len = zl_rte_pktmbuf_pkt_len;

// mbuf 缓冲区总长度查询
extern fn zl_rte_pktmbuf_buf_len(m: ?*c_import.rte_mbuf) u16;
pub const rte_pktmbuf_buf_len = zl_rte_pktmbuf_buf_len;

// mbuf 数据偏移量查询
extern fn zl_rte_pktmbuf_data_off(m: ?*c_import.rte_mbuf) u16;
pub const rte_pktmbuf_data_off = zl_rte_pktmbuf_data_off;

// 设置 mbuf 数据长度
extern fn zl_rte_pktmbuf_set_len(m: ?*c_import.rte_mbuf, len: u32) void;
pub const rte_pktmbuf_set_len = zl_rte_pktmbuf_set_len;

// 获取端口链路状态
extern fn zl_rte_eth_link_get_status(port_id: u16) c_int;
pub const rte_eth_link_get_status = zl_rte_eth_link_get_status;

// 释放 mbuf
extern fn zl_rte_pktmbuf_free(m: ?*c_import.rte_mbuf) void;
pub const rte_pktmbuf_free = zl_rte_pktmbuf_free;

extern fn zl_rte_pktmbuf_free_bulk(mbufs: [*c]?*c_import.rte_mbuf, count: c_uint) void;
pub const rte_pktmbuf_free_bulk = zl_rte_pktmbuf_free_bulk;

// 接收/发送批量数据包（burst 模式）
extern fn zl_rte_eth_rx_burst(port_id: u16, queue_id: u16, rx_pkts: [*]?*c_import.rte_mbuf, nb_pkts: u16) u16;
pub const rte_eth_rx_burst = zl_rte_eth_rx_burst;
extern fn zl_rte_eth_tx_burst(port_id: u16, queue_id: u16, tx_pkts: [*]?*c_import.rte_mbuf, nb_pkts: u16) u16;
pub const rte_eth_tx_burst = zl_rte_eth_tx_burst;

// 队列设置
extern fn zl_rte_eth_rx_queue_setup(port_id: u16, rx_queue_id: u16, nb_rx_desc: u16, socket_id: c_uint, mb_pool: ?*c_import.rte_mempool) c_int;
pub const rte_eth_rx_queue_setup = zl_rte_eth_rx_queue_setup;
extern fn zl_rte_eth_tx_queue_setup(port_id: u16, tx_queue_id: u16, nb_tx_desc: u16, socket_id: c_uint) c_int;
pub const rte_eth_tx_queue_setup = zl_rte_eth_tx_queue_setup;

// 端口启停
extern fn zl_rte_eth_dev_start(port_id: u16) c_int;
pub const rte_eth_dev_start = zl_rte_eth_dev_start;
extern fn zl_rte_eth_dev_stop(port_id: u16) c_int;
pub const rte_eth_dev_stop = zl_rte_eth_dev_stop;

// 启用混杂模式
extern fn zl_rte_eth_promiscuous_enable(port_id: u16) void;
pub const rte_eth_promiscuous_enable = zl_rte_eth_promiscuous_enable;

// 配置端口 RX/TX 队列数量
extern fn zl_rte_eth_dev_configure(port_id: u16, nb_rx_q: u16, nb_tx_q: u16) c_int;
pub const rte_eth_dev_configure = zl_rte_eth_dev_configure;

// 配置端口 RX/TX 队列数量并启用 RSS Toeplitz 硬件分流
extern fn zl_rte_eth_dev_configure_rss(
    port_id: u16,
    nb_rx_q: u16,
    nb_tx_q: u16,
    rss_key: ?[*]const u8,
    rss_key_len: u8,
) c_int;
pub const rte_eth_dev_configure_rss = zl_rte_eth_dev_configure_rss;

// 获取默认 RSS Toeplitz 密钥指针
extern fn zl_rte_get_default_rss_key() [*]const u8;
pub const rte_get_default_rss_key = zl_rte_get_default_rss_key;

// 获取默认 RSS 密钥长度
extern fn zl_rte_get_default_rss_key_len() u8;
pub const rte_get_default_rss_key_len = zl_rte_get_default_rss_key_len;

// 获取与设置 mbuf 卸载标志
extern fn zl_rte_pktmbuf_get_ol_flags(m: ?*const c_import.rte_mbuf) u64;
pub const rte_pktmbuf_get_ol_flags = zl_rte_pktmbuf_get_ol_flags;

extern fn zl_rte_pktmbuf_set_ol_flags(m: ?*c_import.rte_mbuf, ol_flags: u64) void;
pub const rte_pktmbuf_set_ol_flags = zl_rte_pktmbuf_set_ol_flags;

// 硬件校验和卸载支持
extern fn zl_rte_set_tx_offload_flags(m: ?*c_import.rte_mbuf, zlink_flags: u64, l2_len: u8, l3_len: u8) void;
pub const rte_set_tx_offload_flags = zl_rte_set_tx_offload_flags;

extern fn zl_rte_check_rx_csum_good(m: ?*const c_import.rte_mbuf) c_int;
pub const rte_check_rx_csum_good = zl_rte_check_rx_csum_good;

// 测试用 Mock mbuf
extern fn zl_rte_pktmbuf_mock_create(buf: ?*anyopaque, buf_len: u16, data_off: u16) ?*c_import.rte_mbuf;
pub const rte_pktmbuf_mock_create = zl_rte_pktmbuf_mock_create;

extern fn zl_rte_pktmbuf_mock_free(m: ?*c_import.rte_mbuf) void;
pub const rte_pktmbuf_mock_free = zl_rte_pktmbuf_mock_free;
