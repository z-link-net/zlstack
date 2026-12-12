/*!
 * \file xdp_af_xdp.c
 * \brief AF_XDP 专用 XDP BPF 程序
 *
 * 对 TCP/UDP 流量进行端口匹配后重定向到 AF_XDP socket，
 * 同时将 ARP 请求也重定向到用户空间处理。
 * 支持多队列 RSS 和软件 RSS 哈希分发。
 */

#include <linux/bpf.h>
#include <linux/if_ether.h>
#include <linux/if_vlan.h>
#include <linux/ip.h>
#include <linux/ipv6.h>
#include <linux/in.h>
#include <linux/tcp.h>
#include <linux/udp.h>
#include <bpf/bpf_endian.h>
#include <bpf/bpf_helpers.h>

/* 统计计数器索引枚举 */
enum {
    STAT_PASS = 0,          /* 放行通过的数据包 */
    STAT_PORT_HIT = 1,      /* 命中目标端口的包 */
    STAT_REDIRECT = 2,      /* 成功重定向到 XSK 的包 */
    STAT_REDIRECT_FAIL = 3, /* 重定向失败的包 */
    STAT_ARP_REDIRECT = 4,  /* ARP 包重定向到用户态 */
    STAT_QUEUE_BASE = 5,    /* 各队列命中统计的起始索引 */
};

/* XDP 配置项索引枚举 */
enum {
    CONFIG_TARGET_PORT = 0,  /* 目标端口号 */
    CONFIG_QUEUE_COUNT = 1,  /* 使用的 RX 队列数量 */
    CONFIG_BASE_QUEUE = 2,   /* 起始队列编号 */
    CONFIG_SOFTWARE_RSS = 3, /* 是否启用软件 RSS 哈希分发 */
};

/* AF_XDP socket 映射表：将队列 ID 映射到 XSK */
struct {
    __uint(type, BPF_MAP_TYPE_XSKMAP);
    __uint(max_entries, 64);
    __type(key, __u32);
    __type(value, __u32);
} xsks_map SEC(".maps");

/* 每 CPU 统计数组：记录各事件计数 */
struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 69);
    __type(key, __u32);
    __type(value, __u64);
} xdp_stats SEC(".maps");

/* 配置数组：存储运行时参数 */
struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 8);
    __type(key, __u32);
    __type(value, __u32);
} xdp_config SEC(".maps");

/* 端口映射表：将端口号映射到处理标志 */
struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u32);
    __type(value, __u32);
} xdp_ports SEC(".maps");

/* 端口所有者状态结构 */
struct port_owner_state {
    __s32 pid;           /* 拥有该端口的进程 ID */
    __u32 generation;    /* 状态代数，用于检测过期 */
    __u32 listen_refs;   /* 监听引用计数 */
    __u32 explicit_refs; /* 显式绑定引用计数 */
    __u32 protocol_mask; /* TCP=1, UDP=2 */
};

/* 端口所有者映射表：跟踪各端口的归属状态 */
struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u32);
    __type(value, struct port_owner_state);
} xdp_port_owners SEC(".maps");

struct zl_vlan_hdr {
    __be16 h_vlan_TCI;
    __be16 h_vlan_encapsulated_proto;
};

/* 递增指定统计计数器的值 */
static __always_inline void stats_inc(__u32 key) {
    __u64 *value = bpf_map_lookup_elem(&xdp_stats, &key);
    if (value)
        __sync_fetch_and_add(value, 1);
}

/* 获取 XDP 配置项，若未设置则返回默认值 */
static __always_inline __u32 get_config(__u32 key, __u32 default_val) {
    __u32 *val = bpf_map_lookup_elem(&xdp_config, &key);
    if (val && *val != 0)
        return *val;
    return default_val;
}

static __always_inline __u32 target_queue(__u32 rx_qid, __u32 base_queue, __u32 queue_count) {
    if (queue_count == 0 || base_queue >= 64 || queue_count > 64 - base_queue)
        return 64;
    if (rx_qid >= base_queue && rx_qid < base_queue + queue_count)
        return rx_qid;
    return base_queue + (rx_qid % queue_count);
}

/* P0-RSS 2026-09-08: 对称流哈希（双向流映射同一队列）。
 * 对包头 {src_ip, dst_ip, src_port, dst_port} 做大小序归一化排序，
 * 使反向流（saddr<->daddr, sport<->dport 互换）哈希与正向完全一致，
 * 消除网卡固件 RETA 表哈希不对称导致的单队列倾斜；
 * 同时保证同一 TCP 流全部包落同一 RX 队列（tcp_flow_rx_queue_affinity）。
 * 基于规范化的 8 字节 key 做两轮整数乘法混淆，8-queue 均匀度 ~1/n。
 */
static __always_inline __u32 flow_hash(__u32 saddr, __u32 daddr, __u16 sport, __u16 dport) {
    __u32 ip_hi = saddr > daddr ? saddr : daddr;
    __u32 ip_lo = saddr < daddr ? saddr : daddr;
    __u32 port_hi = sport > dport ? sport : dport;
    __u32 port_lo = sport < dport ? sport : dport;

    __u64 key = ((__u64)ip_hi << 32) | ip_lo;
    __u32 h = (__u32)(key) ^ (__u32)(key >> 32);
    h = (h ^ (h >> 16)) * 0x85ebca6b;
    h = (h ^ (h >> 13)) * 0xc2b2ae35;
    h ^= h >> 16;
    h ^= (port_hi << 16) | (port_lo & 0xffff);
    h ^= h >> 4;
    h = (h ^ (h >> 8)) * 0x27d4eb2d;
    h ^= h >> 15;
    return h;
}

SEC("xdp_af_xdp")
int xdp_af_xdp_prog(struct xdp_md *ctx) {
    void *data = (void *)(long)ctx->data;
    void *data_end = (void *)(long)ctx->data_end;

    /* 解析以太网头 */
    struct ethhdr *eth = data;
    if ((void *)(eth + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

    __be16 proto = eth->h_proto;
    void *l3_hdr = eth + 1;

    /* 解析 VLAN 标签（支持 Q-in-Q） */
    #pragma unroll
    for (int i = 0; i < 2; i++) {
        if (proto == bpf_htons(ETH_P_8021Q) || proto == bpf_htons(ETH_P_8021AD)) {
            struct zl_vlan_hdr *vlan = l3_hdr;
            if ((void *)(vlan + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }
            proto = vlan->h_vlan_encapsulated_proto;
            l3_hdr = vlan + 1;
        }
    }

    /* ARP 包 redirect 到用户态，让 zlink 协议栈处理 ARP request/reply
     * 修复：之前 XDP_PASS 导致 zlink 收不到 ARP reply，网关 MAC 过期后断网
     */
    if (proto == bpf_htons(ETH_P_ARP)) {
        __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
        __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
        __u32 rx_qid = target_queue(ctx->rx_queue_index, base_queue, queue_count);
        if (rx_qid < 64) {
            long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_DROP);
            if (rc == XDP_REDIRECT) {
                stats_inc(STAT_ARP_REDIRECT);
                return XDP_REDIRECT;
            }
        }
        /* redirect 失败则 PASS 到内核作为回退 */
        stats_inc(STAT_PASS);
        return XDP_PASS;
    }

    /* 处理 IPv4 数据包 */
    if (proto == bpf_htons(ETH_P_IP)) {
        struct iphdr *iph = l3_hdr;
        if ((void *)(iph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

        /* IP 分片包直接交给内核处理，避免分片重组问题 */
#ifndef IP_MF
#define IP_MF 0x2000
#endif
#ifndef IP_OFFMASK
#define IP_OFFMASK 0x1fff
#endif
        __u16 frag_off = bpf_ntohs(iph->frag_off);
        if (frag_off & (IP_OFFMASK | IP_MF)) {
            stats_inc(STAT_PASS);
            return XDP_PASS;
        }

        /* 仅处理 TCP 协议 */
        if (iph->protocol == IPPROTO_TCP) {
            int ihl = iph->ihl * 4;
            if (ihl < sizeof(*iph)) { stats_inc(STAT_PASS); return XDP_PASS; }
            struct tcphdr *tcph = (void *)iph + ihl;
            if ((void *)(tcph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

            __u16 dport = bpf_ntohs(tcph->dest);
            __u32 key = dport;
            __u32 *val = bpf_map_lookup_elem(&xdp_ports, &key);

            /* 仅匹配动态注册的 TCP 端口；0 是旧 map 的 TCP-only 编码。 */
            if (val && (*val == 0 || (*val & 1) != 0)) {
                stats_inc(STAT_PORT_HIT);
                __u32 rx_qid = ctx->rx_queue_index;
                if (STAT_QUEUE_BASE + rx_qid < 68)
                    stats_inc(STAT_QUEUE_BASE + rx_qid);

                __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
                __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
                __u32 software_rss = get_config(CONFIG_SOFTWARE_RSS, 0);

                /* 计算目标队列 ID */
                if (queue_count > 0) {
                    if (software_rss != 0) {
                        /* 软件 RSS：对称流哈希均匀分发（双向流同队列） */
                        __u32 hash = flow_hash(iph->saddr, iph->daddr, tcph->source, tcph->dest);
                        __u32 queue_offset = hash % queue_count;
                        rx_qid = base_queue + queue_offset;
                    } else {
                        /* 硬件 RSS：直接使用硬件分发的队列号取模 */
                        rx_qid = target_queue(rx_qid, base_queue, queue_count);
                    }
                }

                /* 确保 rx_qid 没超出 xsks_map 的最大限制 (64) */
                if (rx_qid >= 64) {
                    stats_inc(STAT_REDIRECT_FAIL);
                    return XDP_DROP;
                }

                /* 执行 XSK 重定向 */
                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_DROP);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                stats_inc(STAT_REDIRECT_FAIL);
                return XDP_DROP;
            }
        }

        /* UDP uses the protocol bit in xdp_ports.  A zero value remains the
         * legacy TCP-only map encoding, so old pinned maps are safe. */
        if (iph->protocol == IPPROTO_UDP) {
            int ihl = iph->ihl * 4;
            if (ihl < sizeof(*iph)) { stats_inc(STAT_PASS); return XDP_PASS; }
            struct udphdr *udph = (void *)iph + ihl;
            if ((void *)(udph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }
            __u16 ip_len = bpf_ntohs(iph->tot_len);
            if (ip_len < ihl + sizeof(*udph) || ip_len > (void *)data_end - (void *)iph) { stats_inc(STAT_PASS); return XDP_PASS; }
            __u16 udp_len = bpf_ntohs(udph->len);
            if (udp_len < sizeof(*udph) || udp_len > ip_len - ihl) { stats_inc(STAT_PASS); return XDP_PASS; }

            __u32 key = bpf_ntohs(udph->dest);
            __u32 *val = bpf_map_lookup_elem(&xdp_ports, &key);
            if (val && (*val & 2) != 0) {
                stats_inc(STAT_PORT_HIT);
                __u32 rx_qid = ctx->rx_queue_index;
                __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
                __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
                __u32 software_rss = get_config(CONFIG_SOFTWARE_RSS, 0);
                if (queue_count > 0) {
                    if (software_rss != 0) {
                        __u32 hash = flow_hash(iph->saddr, iph->daddr, udph->source, udph->dest);
                        rx_qid = base_queue + (hash % queue_count);
                    } else {
                        /* 遵循物理硬件队列亲和 (P0.2 规约)：
                         * AF_XDP 要求 bpf_redirect_map 必须与入站硬件 rx_queue_index 一致；
                         * QUIC 跨 Worker 的 DCID 路由统一由用户态 worker.zig 中的 udp_peer_ring 接管，
                         * 严禁在此处跨硬件队列 redirect 导致内核静默 XDP_DROP。
                         */
                        rx_qid = target_queue(rx_qid, base_queue, queue_count);
                    }
                }
                if (rx_qid >= 64) {
                    stats_inc(STAT_REDIRECT_FAIL);
                    return XDP_DROP;
                }
                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_DROP);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                stats_inc(STAT_REDIRECT_FAIL);
            }
        }
    }

    if (proto == bpf_htons(ETH_P_IPV6)) {
        struct ipv6hdr *ip6h = l3_hdr;
        if ((void *)(ip6h + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

        __u8 nexthdr = ip6h->nexthdr;
        void *l4_hdr = ip6h + 1;

        if (nexthdr == IPPROTO_ICMPV6) {
            __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
            __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
            __u32 rx_qid = target_queue(ctx->rx_queue_index, base_queue, queue_count);
            if (rx_qid < 64) {
                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_DROP);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_ARP_REDIRECT);
                    return XDP_REDIRECT;
                }
            }
            stats_inc(STAT_PASS);
            return XDP_PASS;
        }

        if (nexthdr == IPPROTO_TCP) {
            struct tcphdr *tcph = l4_hdr;
            if ((void *)(tcph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

            __u16 dport = bpf_ntohs(tcph->dest);
            __u32 key = dport;
            __u32 *val = bpf_map_lookup_elem(&xdp_ports, &key);

            if (val && (*val == 0 || (*val & 1) != 0)) {
                stats_inc(STAT_PORT_HIT);
                __u32 rx_qid = ctx->rx_queue_index;
                __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
                __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
                __u32 software_rss = get_config(CONFIG_SOFTWARE_RSS, 0);

                if (queue_count > 0) {
                    if (software_rss != 0) {
                        __u32 s_lo = *(__u32 *)&ip6h->saddr.s6_addr[12];
                        __u32 d_lo = *(__u32 *)&ip6h->daddr.s6_addr[12];
                        __u32 hash = flow_hash(s_lo, d_lo, tcph->source, tcph->dest);
                        rx_qid = base_queue + (hash % queue_count);
                    } else {
                        rx_qid = target_queue(rx_qid, base_queue, queue_count);
                    }
                }

                if (rx_qid >= 64) {
                    stats_inc(STAT_REDIRECT_FAIL);
                    return XDP_DROP;
                }

                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_DROP);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                stats_inc(STAT_REDIRECT_FAIL);
                return XDP_DROP;
            }
        }

        if (nexthdr == IPPROTO_UDP) {
            struct udphdr *udph = l4_hdr;
            if ((void *)(udph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

            __u32 key = bpf_ntohs(udph->dest);
            __u32 *val = bpf_map_lookup_elem(&xdp_ports, &key);
            if (val && (*val & 2) != 0) {
                stats_inc(STAT_PORT_HIT);
                __u32 rx_qid = ctx->rx_queue_index;
                __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
                __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
                __u32 software_rss = get_config(CONFIG_SOFTWARE_RSS, 0);

                if (queue_count > 0) {
                    if (software_rss != 0) {
                        __u32 s_lo = *(__u32 *)&ip6h->saddr.s6_addr[12];
                        __u32 d_lo = *(__u32 *)&ip6h->daddr.s6_addr[12];
                        __u32 hash = flow_hash(s_lo, d_lo, udph->source, udph->dest);
                        rx_qid = base_queue + (hash % queue_count);
                    } else {
                        /* 遵循物理硬件队列亲和 (P0.2 规约)：
                         * AF_XDP 要求 bpf_redirect_map 必须与入站硬件 rx_queue_index 一致；
                         * QUIC 跨 Worker 的 DCID 路由统一由用户态 worker.zig 中的 udp_peer_ring 接管。
                         */
                        rx_qid = target_queue(rx_qid, base_queue, queue_count);
                    }
                }

                if (rx_qid >= 64) {
                    stats_inc(STAT_REDIRECT_FAIL);
                    return XDP_DROP;
                }

                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_DROP);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                stats_inc(STAT_REDIRECT_FAIL);
                return XDP_DROP;
            }
        }
    }

    stats_inc(STAT_PASS);
    return XDP_PASS;
}

char LICENSE[] SEC("license") = "GPL";
