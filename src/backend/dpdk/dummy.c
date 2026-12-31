/*!
 * \file dummy.c
 * \brief DPDK API 包装层
 *
 * 为 Zig 代码提供 DPDK 核心函数的 C 语言包装，
 * 屏蔽 DPDK 头文件的复杂宏定义和类型系统差异。
 * 包括 EAL 初始化、mbuf 管理、RX/TX burst 等接口。
 */

#include <stdlib.h>
#include <string.h>
#include <rte_mbuf.h>
#include <rte_ethdev.h>
#include <rte_eal.h>
#include <rte_flow.h>

/* Toeplitz RSS key (40 bytes) — 与 AF_XDP 软件 RSS 使用的标准 Toeplitz 键一致 */
static const uint8_t zl_default_rss_key[40] = {
    0x6d, 0x5a, 0x56, 0xda, 0x25, 0x5b, 0x0e, 0xc2,
    0x91, 0x5a, 0x7b, 0x8d, 0x3c, 0x2e, 0x3f, 0xfc,
    0x60, 0x35, 0xde, 0x63, 0x87, 0x53, 0x32, 0x7a,
    0x40, 0xa1, 0x1f, 0xf7, 0xaa, 0x7d, 0x4c, 0xe1,
    0x25, 0x32, 0x3e, 0x89, 0x78, 0x91, 0x5e, 0x82,
};

/* 初始化 DPDK EAL（环境抽象层） */
int zl_rte_eal_init(int argc, const char **argv) {
    return rte_eal_init(argc, (char **)argv);
}

/* 从内存池分配一个 mbuf */
struct rte_mbuf *zl_rte_pktmbuf_alloc(struct rte_mempool *mp) {
    return rte_pktmbuf_alloc(mp);
}

/* 释放一个 mbuf */
void zl_rte_pktmbuf_free(struct rte_mbuf *m) {
    rte_pktmbuf_free(m);
}

/* 批量释放 mbuf */
void zl_rte_pktmbuf_free_bulk(struct rte_mbuf **mbufs, unsigned int count) {
    rte_pktmbuf_free_bulk(mbufs, count);
}

/* 批量接收数据包（RX burst） */
uint16_t zl_rte_eth_rx_burst(uint16_t port_id, uint16_t queue_id, struct rte_mbuf **rx_pkts, uint16_t nb_pkts) {
    return rte_eth_rx_burst(port_id, queue_id, rx_pkts, nb_pkts);
}

/* 批量发送数据包（TX burst） */
uint16_t zl_rte_eth_tx_burst(uint16_t port_id, uint16_t queue_id, struct rte_mbuf **tx_pkts, uint16_t nb_pkts) {
    return rte_eth_tx_burst(port_id, queue_id, tx_pkts, nb_pkts);
}

/* 获取 mbuf 数据起始地址 */
void *zl_rte_pktmbuf_mtod(struct rte_mbuf *m) {
    return rte_pktmbuf_mtod(m, void *);
}

/* 获取 mbuf 数据段长度 */
uint16_t zl_rte_pktmbuf_data_len(struct rte_mbuf *m) {
    return m->data_len;
}

/* 获取 mbuf 数据包总长度 */
uint32_t zl_rte_pktmbuf_pkt_len(struct rte_mbuf *m) {
    return m->pkt_len;
}

/* 获取 mbuf 缓冲区总长度 */
uint16_t zl_rte_pktmbuf_buf_len(struct rte_mbuf *m) {
    return m->buf_len;
}

/* 获取 mbuf 数据偏移量 */
uint16_t zl_rte_pktmbuf_data_off(struct rte_mbuf *m) {
    return m->data_off;
}

/* 设置 mbuf 数据长度（同时设置 data_len 和 pkt_len） */
void zl_rte_pktmbuf_set_len(struct rte_mbuf *m, uint32_t len) {
    m->data_len = (uint16_t)len;
    m->pkt_len = len;
}

/* 获取端口链路状态（1=已链接，0=未链接） */
int zl_rte_eth_link_get_status(uint16_t port_id) {
    struct rte_eth_link link;
    rte_eth_link_get_nowait(port_id, &link);
    return link.link_status;
}

/* 设置 RX 队列 */
int zl_rte_eth_rx_queue_setup(uint16_t port_id, uint16_t rx_queue_id,
    uint16_t nb_rx_desc, unsigned int socket_id,
    struct rte_mempool *mb_pool) {
    return rte_eth_rx_queue_setup(port_id, rx_queue_id, nb_rx_desc,
        socket_id, NULL, mb_pool);
}

/* 设置 TX 队列 */
int zl_rte_eth_tx_queue_setup(uint16_t port_id, uint16_t tx_queue_id,
    uint16_t nb_tx_desc, unsigned int socket_id) {
    return rte_eth_tx_queue_setup(port_id, tx_queue_id, nb_tx_desc,
        socket_id, NULL);
}

/* 启动以太网端口 */
int zl_rte_eth_dev_start(uint16_t port_id) {
    return rte_eth_dev_start(port_id);
}

/* 停止以太网端口 */
int zl_rte_eth_dev_stop(uint16_t port_id) {
    return rte_eth_dev_stop(port_id);
}

/* 启用端口的混杂模式 */
void zl_rte_eth_promiscuous_enable(uint16_t port_id) {
    rte_eth_promiscuous_enable(port_id);
}

/* 配置以太网设备（使用默认配置） */
int zl_rte_eth_dev_configure(uint16_t port_id, uint16_t nb_rx_q, uint16_t nb_tx_q) {
    struct rte_eth_conf port_conf;
    memset(&port_conf, 0, sizeof(port_conf));

    /* 获取设备支持的 TX 卸载能力并自适应激活硬件 Checksum 卸载 */
    struct rte_eth_dev_info dev_info;
    if (rte_eth_dev_info_get(port_id, &dev_info) == 0) {
        uint64_t desired = RTE_ETH_TX_OFFLOAD_TCP_CKSUM | RTE_ETH_TX_OFFLOAD_IPV4_CKSUM | RTE_ETH_TX_OFFLOAD_UDP_CKSUM;
        port_conf.txmode.offloads |= (dev_info.tx_offload_capa & desired);
    }

    return rte_eth_dev_configure(port_id, nb_rx_q, nb_tx_q, &port_conf);
}

/* 配置以太网设备并启用 RSS Toeplitz 硬件分流
 * rss_key: RSS 密钥（40 字节），传入 NULL 使用默认 Toeplitz 键
 * rss_key_len: RSS 密钥长度
 * 返回 0 成功，负值失败 */
int zl_rte_eth_dev_configure_rss(uint16_t port_id, uint16_t nb_rx_q, uint16_t nb_tx_q,
    const uint8_t *rss_key, uint8_t rss_key_len) {
    struct rte_eth_conf port_conf;
    memset(&port_conf, 0, sizeof(port_conf));

    /* 启用 RSS：Toeplitz 哈希算法，IPv4+IPv6 TCP+UDP 流分流 */
    port_conf.rxmode.mq_mode = RTE_ETH_MQ_RX_RSS;
    port_conf.rx_adv_conf.rss_conf.rss_key = (uint8_t *)(rss_key ? rss_key : zl_default_rss_key);
    port_conf.rx_adv_conf.rss_conf.rss_key_len = rss_key ? rss_key_len : sizeof(zl_default_rss_key);
    port_conf.rx_adv_conf.rss_conf.rss_hf =
        RTE_ETH_RSS_IP | RTE_ETH_RSS_TCP | RTE_ETH_RSS_UDP |
        RTE_ETH_RSS_IPV6 | RTE_ETH_RSS_NONFRAG_IPV6_TCP | RTE_ETH_RSS_NONFRAG_IPV6_UDP;

    /* 获取设备支持的 TX 卸载与 RSS 能力并自适应激活 */
    struct rte_eth_dev_info dev_info;
    if (rte_eth_dev_info_get(port_id, &dev_info) == 0) {
        port_conf.rx_adv_conf.rss_conf.rss_hf &= dev_info.flow_type_rss_offloads;
        if (dev_info.flow_type_rss_offloads == 0) {
            port_conf.rxmode.mq_mode = RTE_ETH_MQ_RX_NONE;
        }
        uint64_t desired = RTE_ETH_TX_OFFLOAD_TCP_CKSUM | RTE_ETH_TX_OFFLOAD_IPV4_CKSUM | RTE_ETH_TX_OFFLOAD_UDP_CKSUM;
        port_conf.txmode.offloads |= (dev_info.tx_offload_capa & desired);
    }

    return rte_eth_dev_configure(port_id, nb_rx_q, nb_tx_q, &port_conf);
}

/* 获取默认 RSS Toeplitz 密钥指针 */
const uint8_t *zl_rte_get_default_rss_key(void) {
    return zl_default_rss_key;
}

/* 获取默认 RSS 密钥长度 */
uint8_t zl_rte_get_default_rss_key_len(void) {
    return sizeof(zl_default_rss_key);
}

/* 获取与设置 mbuf 卸载标志（ol_flags） */
uint64_t zl_rte_pktmbuf_get_ol_flags(const struct rte_mbuf *m) {
    return m ? m->ol_flags : 0;
}

void zl_rte_pktmbuf_set_ol_flags(struct rte_mbuf *m, uint64_t ol_flags) {
    if (m) m->ol_flags = ol_flags;
}

/* 设置数据包发送硬件卸载标记 */
void zl_rte_set_tx_offload_flags(struct rte_mbuf *m, uint64_t zlink_flags, uint8_t l2_len, uint8_t l3_len) {
    if (!m) return;
    uint64_t dpdk_flags = 0;
    // zlink flags:
    // OL_TX_TCP_CSUM = 1 << 4
    // OL_TX_UDP_CSUM = 1 << 5
    // OL_TX_IP_CSUM  = 1 << 3
    // OL_TX_CSUM     = 1 << 1  (generic L4 checksum: protocol must be inferred)
    const uint8_t l2 = (l2_len != 0) ? l2_len : 14;
    const uint8_t l3_default = (l3_len != 0) ? l3_len : 20;
    const uint8_t *pkt = rte_pktmbuf_mtod(m, const uint8_t *);
    uint32_t pkt_len = m->pkt_len;
    uint8_t l3 = l3_default;
    int proto = 0;
    int is_ipv6 = 0;
    if (pkt && pkt_len >= (uint32_t)l2 + 10) {
        uint8_t ver = pkt[l2] >> 4;
        if (ver == 6 && pkt_len >= (uint32_t)l2 + 40) {
            is_ipv6 = 1;
            l3 = 40;
            proto = pkt[l2 + 6];
        } else if (ver == 4) {
            uint8_t ihl = (uint8_t)((pkt[l2] & 0x0f) * 4);
            if (ihl >= 20 && pkt_len >= (uint32_t)l2 + ihl + 1) {
                l3 = ihl;
                proto = pkt[l2 + 9];
            }
        }
    }
    const int explicit_tcp = (zlink_flags & (1ULL << 4)) != 0;
    const int explicit_udp = (zlink_flags & (1ULL << 5)) != 0;
    const int generic_l4 = (zlink_flags & (1ULL << 1)) != 0;
    const int want_tcp = explicit_tcp || (generic_l4 && !explicit_udp && proto == 6);
    const int want_udp = explicit_udp || (generic_l4 && !explicit_tcp && proto == 17);
    const uint32_t l3_flags = is_ipv6 ? RTE_MBUF_F_TX_IPV6 : (RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_IP_CKSUM);

    if (want_tcp) {
        dpdk_flags |= RTE_MBUF_F_TX_TCP_CKSUM | l3_flags;
    } else if (want_udp) {
        dpdk_flags |= RTE_MBUF_F_TX_UDP_CKSUM | l3_flags;
    } else if (zlink_flags & (1ULL << 3)) {
        dpdk_flags |= l3_flags;
    }

    if (dpdk_flags != 0) {
        m->ol_flags |= dpdk_flags;
        m->l2_len = l2;
        m->l3_len = l3;
        if (want_tcp && pkt && pkt_len >= (uint32_t)l2 + l3 + 13) {
            m->l4_len = (uint8_t)((pkt[l2 + l3 + 12] >> 4) * 4);
        } else if (want_udp) {
            m->l4_len = 8;
        }
    }
}

/* 检查 RX 硬件校验和是否有效 (1=有效或无需软算, 0=未知/需检验) */
int zl_rte_check_rx_csum_good(const struct rte_mbuf *m) {
    if (!m) return 0;
    uint64_t flags = m->ol_flags;
    if ((flags & RTE_MBUF_F_RX_L4_CKSUM_MASK) == RTE_MBUF_F_RX_L4_CKSUM_GOOD) {
        return 1;
    }
    return 0;
}

/* 构造测试用 Mock mbuf 并在退出时释放（必须 64 字节对齐以满足 DPDK cache line 要求） */
struct rte_mbuf *zl_rte_pktmbuf_mock_create(void *buf, uint16_t buf_len, uint16_t data_off) {
    struct rte_mbuf *m = NULL;
    if (posix_memalign((void **)&m, 64, sizeof(struct rte_mbuf)) != 0 || !m) {
        return NULL;
    }
    memset(m, 0, sizeof(struct rte_mbuf));
    m->buf_addr = buf;
    m->buf_len = buf_len;
    m->data_off = data_off;
    return m;
}

void zl_rte_pktmbuf_mock_free(struct rte_mbuf *m) {
    if (m) free(m);
}
