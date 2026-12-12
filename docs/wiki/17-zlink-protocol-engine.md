# 17 zlink 协议引擎深度

> zlink 是 zlstack 的协议引擎依赖，负责 TCP/UDP/IP 协议状态机。本页基于 [zlink/src/lib.zig](../../../zlink/src/lib.zig) 头注释与源码结构（2026-10-30 核查）。
> 与代码冲突时以代码为准。

## 1. 定位与边界

`zlink` 是**事件驱动的 L2-L4 协议处理引擎**，设计原则：

- **后端无关**：不依赖 AF_XDP / TAP / DPDK 等具体 I/O 后端，无内置事件循环，由调用方（zlstack worker）控制时间推进
- **零拷贝**：引用计数缓冲区（`PacketBuf`），避免数据包拷贝
- **O(1) 查找**：三层哈希索引的会话表
- **单线程假设**：`Config.single_threaded` 默认 `true`，内部 `SpscRing` 移除原子操作；每个 `Engine` 实例绑定一个 worker shard，禁止跨线程共享

## 2. 模块分层

[zlink/src/](../../../zlink/src/) 目录结构：

| 目录 | 文件 | 职责 |
|------|------|------|
| `core/` | `engine.zig`、`engine_init.zig`、`engine_tcp.zig`、`engine_session_api.zig`、`engine_event.zig`、`engine_event_q.zig`、`engine_flow_cache.zig`、`engine_helpers.zig`、`engine_icmp.zig`、`batch.zig`、`config.zig`、`deadline.zig`、`dos_protection.zig`、`flow_ctrl.zig`、`resource.zig`、`traits.zig`、`types.zig`、`validation.zig` | 核心引擎：事件驱动状态机、批量处理、配置、DoS 防护、流控、资源管理 |
| `l2/` | `ethernet.zig`、`arp.zig` | 以太网帧解析/构建、ARP 协议处理 |
| `l3/` | `ipv4.zig`、`ipv6.zig`、`icmpv4.zig`、`icmpv6.zig`、`ndp.zig`、`iface.zig`、`route.zig`、`ipv4_reassembly.zig`、`ipv6_reassembly.zig` | 网络层：IPv4/IPv6 分片重组、ICMP、NDP 邻居发现、路由、接口管理 |
| `l4/` | `tcp/tcp.zig`、`tcp_state.zig`、`tcp_rtx.zig`、`tcp_scoreboard.zig`、`tcp_dsack.zig`、`tcp_ooo.zig`、`tcp_syn_cookie.zig`、`cc_newreno.zig`、`checksum.zig`；`udp/udp.zig` | 传输层：TCP 状态机/重传/SACK/乱序/SYN Cookie + UDP |
| `cc/` | `bbr.zig`、`bbr2.zig`、`bbr_types.zig`、`estimator.zig`、`pacer.zig` | 拥塞控制：BBR / BBRv2 / NewReno + 带宽估计 + Pacer |
| `session/` | `table.zig`、`tcp_table.zig`、`udp_table.zig`、`types.zig`、`common.zig`、`deliver.zig` | 会话管理：三层哈希会话表、TCP/UDP 连接表、事件投递 |
| `mem/` | `buffer.zig`、`pool.zig`、`spsc_ring.zig` | 内存管理：引用计数 PacketBuf、内存池、SPSC 环 |
| `timer/` | `timer.zig` | 分层定时器（TCP RTO/keepalive/MSL） |

## 3. 核心引擎 API（Engine）

```zig
pub const Engine = struct {
    pub fn init(allocator, config) !Engine;
    pub fn deinit(self) void;

    // 批量收包（由 zlstack worker 调用）
    pub fn ingestBatch(self, frames: []const PacketView) usize;

    // 推进协议状态（由 worker 按时间驱动）
    pub fn advance(self, now_ns: u64) void;

    // 取发送队列帧（由 worker 写回 backend）
    pub fn flushTx(self, out: []PacketView) usize;

    // 事件轮询（协议事件 → zlstack completion）
    pub fn pollEvent(self) ?Event;
};
```

> 关键约束：`ingestBatch / advance / flushTx` 只能由绑定该 Engine 的 worker shard 线程调用。Engine 内部的 session 表、buffer pool、timer 结构**没有跨线程锁保护**。

## 4. TCP 协议特性

| 特性 | 实现文件 | 说明 |
|------|----------|------|
| TCP 状态机 | `tcp_state.zig` | 完整 RFC 793 状态机（CLOSED→SYN_SENT→ESTABLISHED→...→CLOSED） |
| 重传机制 | `tcp_rtx.zig` | RTO 计算 + 指数退避 + 快速重传 |
| SACK | `tcp_scoreboard.zig`、`tcp_dsack.zig` | 选择性确认（RFC 2018）+ DSACK（RFC 2883） |
| 乱序处理 | `tcp_ooo.zig` | 乱序段缓存与合并（bitmap_segmented 模式） |
| SYN Cookie | `tcp_syn_cookie.zig` | SYN flood 防护 |
| 拥塞控制 | `cc_newreno.zig` / `cc_cubic.zig` / `cc/bbr.zig` / `cc/bbr2.zig` | BBR（默认）/ BBRv2 / CUBIC / NewReno / noop |
| 带宽估计 | `cc/estimator.zig` | RTT 采样 + 带宽估计 |
| Pacer | `cc/pacer.zig` | BBR 配套 pacing |

拥塞控制算法由 [zlstack/src/runtime/core/protocol_engine_factory.zig](../../src/runtime/core/protocol_engine_factory.zig) 按配置注入（`Config.tcp_congestion_control = bbr | bbr2 | cubic | newreno | noop`）。

## 5. UDP 协议

`udp/udp.zig` 实现无连接数据报服务：

- `udpOpen(local_port) !UdpHandle`
- `udpSendTo(conn_id, dst_ip, dst_port, buf) !usize`
- `udpRecv(conn_id, out) !UdpRecv`
- 事件：`udp_recv_ready`

UDP 是 QUIC/HTTP3 的传输底座（见 [zlquic](../../../zlquic/) 与 [19 生态项目](19-ecosystem-projects.md)）。

## 6. L2-L3 协议栈

### L2

| 协议 | 文件 | 说明 |
|------|------|------|
| Ethernet | `l2/ethernet.zig` | 帧解析/构建、VLAN |
| ARP | `l2/arp.zig` | ARP 请求/应答/缓存/GC；ARP pending queue 无界增长防护（MAX_PENDING_PACKETS=64） |

### L3

| 协议 | 文件 | 说明 |
|------|------|------|
| IPv4 | `l3/ipv4.zig` | 分组转发、TTL、校验和 |
| IPv6 | `l3/ipv6.zig` | IPv6 基本头/扩展头 |
| ICMPv4/v6 | `l3/icmpv4.zig`、`l3/icmpv6.zig` | Ping/Echo、错误报告 |
| NDP | `l3/ndp.zig` | IPv6 邻居发现（RS/RA/NS/NA） |
| 分片重组 | `l3/ipv4_reassembly.zig`、`l3/ipv6_reassembly.zig` | IP 分片重组 |
| 路由 | `l3/route.zig` | 路由表查找 |
| 接口 | `l3/iface.zig` | 网络接口管理（IP/MAC/MTU） |

## 7. 内存管理

| 组件 | 文件 | 说明 |
|------|------|------|
| PacketBuf | `mem/buffer.zig` | 引用计数的数据包缓冲区，零拷贝传递 |
| 内存池 | `mem/pool.zig` | 预分配池化，O(1) alloc/free |
| SPSC 环 | `mem/spsc_ring.zig` | 无锁单生产者-单消费者环形缓冲（`single_threaded=true` 时移除原子操作） |

## 8. 定时器

`timer/timer.zig` 实现分层时间轮定时器，用于：

- TCP RTO（重传超时）
- TCP keepalive
- TCP MSL（2MSL 等待）
- TCP delayed ACK
- ARP cache 过期

## 9. 配置

`core/config.zig` 定义 `Config` 结构体，关键字段：

| 字段 | 默认值 | 说明 |
|------|--------|------|
| `single_threaded` | `true` | 单线程模式（SPSC 无原子操作） |
| `max_tcp_conn` | 1024 | TCP 最大连接数（测试态） |
| `max_udp_conn` | 1024 | UDP 最大连接数 |
| `tcp_congestion_control` | `newreno` | 拥塞控制算法 |
| `tables.max_events` | 1024 | 事件队列容量 |
| `batch_size` | 512 | 批处理大小 |

## 10. 共享引擎（跨 shard 查找）

zlink 1.x+ 支持跨 shard 流缓存查找（`SharedFlowResult`、`SharedFlowLookupFn`、`SharedSessionLookupFn`），允许 zlstack 在多 AppShard 场景下跨 shard 路由已知流。

## 编写依据

- 模块分层对照 [zlink/src/lib.zig](../../../zlink/src/lib.zig) pub const 声明
- TCP 特性对照 `l4/tcp/` 各文件存在性与 `lib.zig` 导出
- Engine API 对照 `core/engine.zig` 公开方法
- 配置字段对照 `core/config.zig` Config 结构体

---

[← 16 从 POSIX 迁移](16-posix-migration.md) · [Wiki 首页](Home.md) · [18 安全与 TLS 加密 →](18-security-tls-crypto.md)
