/*!
 * \file xdp.c
 * \brief XDP 重定向 BPF 程序
 *
 * 用于将匹配端口的 TCP/UDP 流量以及 ARP 重定向到 AF_XDP socket。
 * 支持基于端口的过滤、多队列 RSS、软件 RSS 哈希分发。
 * 包含统计收集、端口映射、所有者状态追踪。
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
    STAT_REASON_BASE = 69,  /* 放行原因统计起始索引 / PASS reason counters base */
    STAT_PASS_ARP = 69,     /* ARP 包放行 / ARP packets passed */
    STAT_PASS_NON_IPV4 = 70, /* 非 IPv4 包放行 / non-IPv4 packets passed */
    STAT_PASS_IPV4_FRAG = 71, /* IPv4 分片包放行 / IPv4 fragments passed */
    STAT_PASS_NON_TCP = 72, /* 非 TCP IPv4 包放行 / non-TCP IPv4 packets passed */
    STAT_PASS_PORT_MISS = 73, /* TCP 端口未命中 / TCP port lookup miss */
    STAT_PASS_QID_OOB = 74, /* 队列号越界放行 / queue id out-of-bounds fallback */
    STAT_PASS_REDIRECT_FALLBACK = 75, /* redirect 未生效回落 / redirect fallback */
};

/* XDP 配置项索引枚举 */
enum {
    CONFIG_TARGET_PORT = 0,  /* 目标端口号 */
    CONFIG_QUEUE_COUNT = 1,  /* 使用的 RX 队列数量 */
    CONFIG_BASE_QUEUE = 2,   /* 起始队列编号 */
    CONFIG_SOFTWARE_RSS = 3, /* 是否启用软件 RSS 哈希分发 */
    /* QUIC 1-RTT 短头的 redirect 目标选择策略（方案 B，见 rx_ingress.zig 注释）。
     * get_config 对 0 值返回默认，因此可用位只需区分 1（旧公式）与其他。 */
    CONFIG_QUIC_SHORT_STEERING = 4,
};

#define QUIC_SHORT_STEERING_HW_RSS 2 /* 默认：沿用硬件 RSS 队列，与建连包同源 */
#define QUIC_SHORT_STEERING_LEGACY 1 /* 旧公式：DCID[0]&1 + 端口奇偶（仅供 A/B 回退） */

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
    __uint(max_entries, 76);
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

/* Tail call 跳转表：允许链接多个 XDP 程序 */
struct {
    __uint(type, BPF_MAP_TYPE_PROG_ARRAY);
    __uint(max_entries, 16);
    __type(key, __u32);
    __type(value, __u32);
} jmp_table SEC(".maps");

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

/* 记录总量 PASS 和具体原因 / Record aggregate PASS plus specific reason */
static __always_inline int pass_with_reason(__u32 reason) {
    stats_inc(STAT_PASS);
    stats_inc(reason);
    return XDP_PASS;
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

SEC("xdp")
int xdp_redirect(struct xdp_md *ctx) {
    /* 尝试 tail call 到注册的后续程序（模式 2 扩展） */
    bpf_tail_call(ctx, &jmp_table, 0);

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

    /* ARP 包重定向到用户态，让 zlink 协议栈处理 ARP request/reply
     * zlink 维护自己的 ARP 缓存，必须看到 ARP 包才能更新。
     * 之前 XDP_PASS 到内核导致 zlink 收不到 ARP reply，网关 MAC 过期后断网。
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
        return pass_with_reason(STAT_PASS_ARP);
    }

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
            return pass_with_reason(STAT_PASS_IPV4_FRAG);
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
            
            if (val && (*val == 0 || (*val & 1) != 0)) {
                stats_inc(STAT_PORT_HIT);
                /* Keep the hardware RSS queue as the default XSK target.
                 * TCP flow affinity is provided by the NIC RSS mapping. */
                __u32 rx_qid = ctx->rx_queue_index;
                if (STAT_QUEUE_BASE + rx_qid < STAT_REASON_BASE)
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
                    return pass_with_reason(STAT_PASS_QID_OOB);
                }

                /* 执行 XSK 重定向 */
                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_PASS);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                /* 队列无 XSK 绑定：放行到内核，避免静默丢包 */
                return pass_with_reason(STAT_PASS_REDIRECT_FALLBACK);
            }

            return pass_with_reason(STAT_PASS_PORT_MISS);
        }

        /* UDP shares the same registered-port map and RSS target policy as
         * TCP.  The value is a protocol mask in new maps; value 0 remains the
         * legacy TCP-only encoding. */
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
                if (STAT_QUEUE_BASE + rx_qid < STAT_REASON_BASE)
                    stats_inc(STAT_QUEUE_BASE + rx_qid);
                __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
                __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
                __u32 software_rss = get_config(CONFIG_SOFTWARE_RSS, 0);
                __u32 steering = get_config(CONFIG_QUIC_SHORT_STEERING, QUIC_SHORT_STEERING_HW_RSS);
                if (queue_count > 0) {
                    void *payload = (void *)(udph + 1);
                    if (steering == QUIC_SHORT_STEERING_LEGACY &&
                        payload + 2 <= data_end && (*((__u8 *)payload) & 0xc0) == 0x40) {
                        /* QUIC 1-RTT Short Header: payload[0] is header byte, payload[1] is DCID[0] (worker_id) */
                        __u8 worker_id = *((__u8 *)payload + 1);
                        __u16 dport = bpf_ntohs(udph->dest);
                        __u32 base = ((dport & 1) << 1);
                        rx_qid = base_queue + ((base + (worker_id & 1)) % queue_count);
                    } else if (software_rss != 0) {
                        __u32 hash = flow_hash(iph->saddr, iph->daddr, udph->source, udph->dest);
                        rx_qid = base_queue + (hash % queue_count);
                    } else {
                        rx_qid = target_queue(rx_qid, base_queue, queue_count);
                    }
                }
                if (rx_qid >= 64) return pass_with_reason(STAT_PASS_QID_OOB);
                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_PASS);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                return pass_with_reason(STAT_PASS_REDIRECT_FALLBACK);
            }
            return pass_with_reason(STAT_PASS_PORT_MISS);
        }

        return pass_with_reason(STAT_PASS_NON_TCP);
    }

    if (proto == bpf_htons(ETH_P_IPV6)) {
        struct ipv6hdr *ip6h = l3_hdr;
        if ((void *)(ip6h + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

        __u8 nexthdr = ip6h->nexthdr;
        void *l4_hdr = ip6h + 1;

        /* ICMPv6 (58): 将 NDP（NS/NA）报文重定向到用户态进行邻居表学习 */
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
            return pass_with_reason(STAT_PASS_ARP);
        }

        /* IPv6 TCP 处理 */
        if (nexthdr == IPPROTO_TCP) {
            struct tcphdr *tcph = l4_hdr;
            if ((void *)(tcph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

            __u16 dport = bpf_ntohs(tcph->dest);
            __u32 key = dport;
            __u32 *val = bpf_map_lookup_elem(&xdp_ports, &key);

            if (val && (*val == 0 || (*val & 1) != 0)) {
                stats_inc(STAT_PORT_HIT);
                __u32 rx_qid = ctx->rx_queue_index;
                if (STAT_QUEUE_BASE + rx_qid < STAT_REASON_BASE)
                    stats_inc(STAT_QUEUE_BASE + rx_qid);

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

                if (rx_qid >= 64) return pass_with_reason(STAT_PASS_QID_OOB);

                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_PASS);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                return pass_with_reason(STAT_PASS_REDIRECT_FALLBACK);
            }
            return pass_with_reason(STAT_PASS_PORT_MISS);
        }

        /* IPv6 UDP 处理 */
        if (nexthdr == IPPROTO_UDP) {
            struct udphdr *udph = l4_hdr;
            if ((void *)(udph + 1) > data_end) { stats_inc(STAT_PASS); return XDP_PASS; }

            __u32 key = bpf_ntohs(udph->dest);
            __u32 *val = bpf_map_lookup_elem(&xdp_ports, &key);
            if (val && (*val & 2) != 0) {
                stats_inc(STAT_PORT_HIT);
                __u32 rx_qid = ctx->rx_queue_index;
                if (STAT_QUEUE_BASE + rx_qid < STAT_REASON_BASE)
                    stats_inc(STAT_QUEUE_BASE + rx_qid);

                __u32 queue_count = get_config(CONFIG_QUEUE_COUNT, 4);
                __u32 base_queue = get_config(CONFIG_BASE_QUEUE, 0);
                __u32 software_rss = get_config(CONFIG_SOFTWARE_RSS, 0);
                __u32 steering = get_config(CONFIG_QUIC_SHORT_STEERING, QUIC_SHORT_STEERING_HW_RSS);

                if (queue_count > 0) {
                    void *payload = (void *)(udph + 1);
                    /* 与上方 IPv4 UDP 分支保持同一判据（两处必须同步修改，否则
                     * 仅一个地址族受益）：默认不按 DCID 选片，只有显式回退时才用。 */
                    if (steering == QUIC_SHORT_STEERING_LEGACY &&
                        payload + 2 <= data_end && (*((__u8 *)payload) & 0xc0) == 0x40) {
                        /* QUIC 1-RTT Short Header: payload[0] is header byte, payload[1] is DCID[0] (worker_id) */
                        __u8 worker_id = *((__u8 *)payload + 1);
                        __u16 dport = bpf_ntohs(udph->dest);
                        __u32 base = ((dport & 1) << 1);
                        rx_qid = base_queue + ((base + (worker_id & 1)) % queue_count);
                    } else if (software_rss != 0) {
                        __u32 s_lo = *(__u32 *)&ip6h->saddr.s6_addr[12];
                        __u32 d_lo = *(__u32 *)&ip6h->daddr.s6_addr[12];
                        __u32 hash = flow_hash(s_lo, d_lo, udph->source, udph->dest);
                        rx_qid = base_queue + (hash % queue_count);
                    } else {
                        rx_qid = target_queue(rx_qid, base_queue, queue_count);
                    }
                }

                if (rx_qid >= 64) return pass_with_reason(STAT_PASS_QID_OOB);

                long rc = bpf_redirect_map(&xsks_map, rx_qid, XDP_PASS);
                if (rc == XDP_REDIRECT) {
                    stats_inc(STAT_REDIRECT);
                    return XDP_REDIRECT;
                }
                return pass_with_reason(STAT_PASS_REDIRECT_FALLBACK);
            }
            return pass_with_reason(STAT_PASS_PORT_MISS);
        }

        return pass_with_reason(STAT_PASS_NON_TCP);
    }

    return pass_with_reason(STAT_PASS_NON_IPV4);
}

char LICENSE[] SEC("license") = "GPL";
