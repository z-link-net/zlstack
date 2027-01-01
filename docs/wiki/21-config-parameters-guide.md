# 21 配置参数逐项详解

> 本页对 `zlstack.toml` 中**可调整的参数逐项说明**：默认值、合法取值、作用与调优建议。
> 三个互补文档的分工：[10 配置体系](10-configuration.md)（加载顺序与机制）、
> [docs/CONFIG_REFERENCE.md](../CONFIG_REFERENCE.md)（内部字段自动生成表，`ZLSTACK_<字段大写>` 环境变量口径）、
> 本页（**面向 TOML 键**的逐项详解）。默认值均对照 [src/config_types.zig](../../src/config_types.zig) 源码实测（CURRENT，2026-12-31；`CONFIG_REFERENCE.md` 共 276 字段）。

## 0. 阅读约定

- **TOML 键**：写在 `zlstack.toml` 对应节下的键名；**内部字段**：`Config` 结构体字段名（决定通用环境变量 `ZLSTACK_<字段大写>` 的名字）。
- 表中"默认"为**代码默认值**（不写 TOML 时的生效值）；发行版 [zlstack.toml](../../zlstack.toml) 会显式覆盖部分参数，部署时以实际文件为准。
- 优先级：**环境变量 > TOML > 代码默认值**。同名字段跨节重复时，**后应用的节覆盖先应用的节**。
- `ZLSTACK_<字段大写>` 只对**内部字段**生效，且与节名无关（例如设 `ZLSTACK_MAX_TCP_CONN` 等价于覆盖 `[zlink].max_tcp_conn` 与 `[ipc].max_tcp_conn` 指向的同一字段）。

**节应用顺序**（`parseToml`，[src/config.zig](../../src/config.zig)）：
`[debug]` → `[global]` → `[network]` → `[mem]` → `[af_xdp]` → `[dpdk]` → `[zlink]` → `[ipc]` → `[queues]` / `[apps]`。
即 `[ipc]` 覆盖 `[zlink]`，`[zlink]` 覆盖 `[global]`；`[global]` 覆盖 `[debug]`。

## 1. `[global]` — 服务行为与后端选择

| TOML 键 | 内部字段 | 类型 | 默认 | 说明与调优 |
|---------|---------|------|------|-----------|
| `enabled` | `enabled` | bool | `true` | 协议栈总开关，`false` 时 daemon 不启用栈 |
| `backend` | `backend` | 枚举 | `af_xdp`（测试构建 `tap`） | 后端选择：`tap` / `af_xdp` / `dpdk`，三选一互斥；TOML 中也可写在 `[network].backend`（后者优先） |
| `workers` | `workers` | u16 | `1` | IO worker 基准数；实际有效 worker 数 = `max(workers, queue_count) + max_apps`（见 `runtime/core/bootstrap.zig`）。多队列部署按队列数设置 |
| `max_apps` | `max_apps` | u16 | `4` | 为 App Runtime 预留的非 IO worker 分片数；加载时箝位到 `1..=16`（超出静默截断，不报错） |
| `processing_workers` | `processing_workers` | u16 | `0`（auto） | Layer 2 处理 worker 总数，`0` 表示按拓扑自动推导；`many_to_many` 模式下必须 `> queue_count × rx_workers_per_queue`，否则启动 `BadFd` |
| `rx_workers_per_queue` | `rx_workers_per_queue` | u16 | `1` | 每队列 RX worker 数（Layer 1） |
| `worker_mode` | `worker_mode` | 枚举 | `one_to_one` | 队列↔worker 映射：`one_to_one` / `many_to_many` / `adaptive` |
| `app_shard_count` | `app_shard_count` | u16 | `1` | 每 App 逻辑 AppShard 数，每 shard 独立 Engine/SessionTable/worker 线程；`>=2` 实测约 1.5-2x QPS。约束：`app_shard_count <= queue_count / app_count`，超出只会在同一 CPU 配额内互相抢占（加载时告警）；`0` 自动回 `1` |
| `app_shard_protocol_owner` | `app_shard_protocol_owner` | bool | `true` | P5 架构门禁：开启后 QueueOwner 仅做物理 IO，typed App 流量由 AppShard worker 驱动 |
| `typed_tx_descriptor` | `typed_tx_descriptor` | bool | `true` | P7 架构门禁：Typed TX 描述符替代 AppTxCopy 兼容路径 |
| `app_descriptor_output` | `app_descriptor_output` | bool | `false` | 预留：App 描述符/租约跨进程输出，需消费方与崩溃恢复协议，保持关闭 |
| `affinity` | `affinity` | 枚举 | `flow_hash` | worker CPU 亲和：`none`（不绑）/ `flow_hash`（按流哈希）/ `core_local`（核本地） |
| `fail_fast` | `fail_fast` | bool | `true` | 启动/配置错误即退出。影响所有配置解析错误与校验失败的处理方式（退出 vs 告警+回默认） |
| `diag_path` | `diag_path` | string | `/tmp/zlstack.diag` | 诊断输出文件路径 |
| `af_xdp_fail_reason_path` | `af_xdp_fail_reason_path` | string | `null`（生效默认 `/tmp/af_xdp_fail_reason.txt`） | AF_XDP 启动失败原因落盘路径；配置值（TOML 或 `ZLSTACK_AF_XDP_FAIL_REASON_PATH`）> `ZLSTACK_XDP_FAIL_REASON_FILE` > 默认，见 [05](05-backend-af-xdp.md) §9 |
| `tx_zero_copy_mode` | `tx_zero_copy_mode` | 枚举 | `auto` | TX 零拷贝混合模式：`auto`（按 UMEM 空闲水位迟滞切换）/ `forced_off`（纯拷贝） |
| `lend_high_watermark` | `lend_high_watermark` | u32 | `75` | UMEM 直借高水位（%）：空闲 chunk ≥ 此值时 TX 走零拷贝借出 |
| `lend_low_watermark` | `lend_low_watermark` | u32 | `25` | UMEM 直借低水位（%）：空闲 chunk ≤ 此值时 TX 回退拷贝 |
| `so_reuseport` | `so_reuseport` | bool | `true`（测试构建 `false`） | 用户态 SO_REUSEPORT：多实例共享同端口、按对称四元组哈希分流；TOML 键在 `[zlink]` 节 |

**双水位约束**（`applyDefaultsValidation`，fail-closed）：必须满足 `0 < low < high <= 100`，
否则 `fail_fast=true` 直接退出，否则回默认 75/25 并报错日志。

## 2. `[global]` — 队列深度与容量

| TOML 键 | 类型 | 默认 | 说明与调优 |
|---------|------|------|-----------|
| `rx_spsc_capacity` | usize | `16384` | 每条 SPSC lane 容量，**必须 2 的幂**。太小高并发溢出，太大驻留内存（每 lane 独立） |
| `rx_ingress_deferred_capacity` | usize | `8192` | ingress 回退时非头部已准入描述符的最大扫描容量 |
| `deferred_backlog_capacity` | usize | `16384` | 阶段回退/溢出队列容量，针对 50k+ 瞬发。注意 `[ipc].deferred_backlog_capacity` 会**同时写入**本字段和 `rx_ingress_deferred_capacity`（见 §8） |
| `flow_table_capacity` | usize | `65536` | IngressRouter 流表总容量（32 shards 均分）。65536 满足 48k~50k 并发（装载率 ~75%） |
| `listener_table_capacity` | usize | `1024` | IngressRouter 监听器哈希表容量（开放寻址）。1024 槽满足 >500 监听器并省约 17.5MB 内存 |
| `app_tx_mailbox_capacity` | usize | `2048` | App→QueueOwner TX 描述符投递队列深度 |
| `lent_tx_mailbox_capacity` | usize | `16384` | UMEM 借出 TX 投递队列深度（大并发突发投递） |
| `typed_rx_zero_copy` | bool | `true` | Typed RX 零拷贝采纳：物理 QueueOwner 缓冲区直接交给 App Engine 而非克隆进其池；依赖 `zero_copy=true` |

## 3. `[global]` — 分阶段预算与自适应批处理

热路径每个阶段有独立服务配额，防止单阶段独占 worker（"A hot RX, event, TX, or reclaim stage must not inherit one shared unbounded service quota"）：

| TOML 键 | 默认 | 说明 |
|---------|------|------|
| `rx_poll_budget` | `256` | RX 抓取阶段每轮预算 |
| `rx_route_budget` | `256` | RX 路由分发阶段预算 |
| `protocol_ingest_budget` | `512` | 协议引擎摄入预算 |
| `engine_event_budget` | `128` | 引擎事件处理预算 |
| `timer_budget` | `128` | 定时器轮扫描预算 |
| `shm_delivery_budget` | `256` | SHM 投递预算 |
| `tx_submit_budget` | `256` | TX 描述符派发预算（发行版调至 `1024` 提升高吞吐） |
| `reclaim_budget` | `256` | 缓冲区回收预算 |
| `advance_time_budget_us` | `50` | 单轮推进虚拟时间上限（µs） |
| `tx_flush_poll_interval` | `8` | worker TX flush 每 N 轮调用一次 `backend.poll(0)`（`1` = 每轮；发行版调 `2` 消除排队延迟） |
| `completion_poll_interval` | `1` | `driveCompletions` 每 N 轮调用一次 `backend.poll()` |
| `adaptive_batching` | `true`（测试构建 `false`） | EWMA 自适应批处理开关 |
| `adaptive_min_budget` | `64` | 自适应预算下限 |
| `adaptive_max_budget` | `2048` | 自适应预算上限 |
| `adaptive_ewma_alpha` | `0.2` | EWMA 平滑系数（越大对突发越敏感） |

> SHM 单轮转发预算由环境变量 `ZLSTACK_SHM_FWD_BUDGET` 控制（默认 `512`，无 TOML 键），见 §13。

## 4. `[global]` — Worker 空闲与功耗

三级休眠梯度（自旋 → 微休眠 → 中休眠 → 深休眠），在延迟与 CPU 占用间折中：

| TOML 键 | 默认 | 说明 |
|---------|------|------|
| `worker_idle_spin_count` | `16` | App worker 休眠前自旋空转轮数：`0` 无工作立即休眠，`16~32` 平滑防抖，`>1000` 偏向忙轮询 |
| `worker_idle_sleep_min_us` | `100` | 一级空闲（短间隙/轻突发）微休眠 µs，`0` = 纯忙轮询 |
| `worker_idle_sleep_med_us` | `1000` | 二级空闲（请求稀疏）休眠 µs |
| `worker_idle_sleep_max_ms` | `10` | 三级空闲（无流量时）深度休眠 ms，降低空闲 CPU 占用 |
| `io_idle_block_us` | `1000` | IO worker 空闲超过该时长后进入阻塞 poll（1ms 超时）而非忙轮询；`0` 回退纯忙轮询。低 QPS 场景降低 CPU 占用 |
| `io_idle_poll_timeout_us` | `250` | AF_XDP 睡眠态阻塞 poll 的 ppoll µs 超时（常规档）；`poll(xsk_fd)` 不按包唤醒，µs 档压低首包延迟；`0` 禁用回退毫秒档 |
| `io_idle_deep_poll_timeout_us` | `0` | AF_XDP 深空闲 ppoll µs 超时；`0` 沿用 5ms 深档（默认禁用，避免空闲高频唤醒耗 CPU） |

> 兼容别名键：`idle_streak_threshold` → `worker_idle_spin_count`，`idle_sleep_min_us` / `idle_sleep_med_us` / `idle_sleep_max_ms` → 对应 `worker_idle_*`（历史键名，新配置请用 `worker_idle_*`）。

## 5. `[network]` 与接口参数

| TOML 键（`[network]`） | 内部字段 | 默认 | 说明 |
|------------------------|---------|------|------|
| `backend` | `backend` | — | 与 `[global].backend` 同字段，`[network]` 后应用故以其为准；`tap` / `af_xdp` / `dpdk` |
| `interface` | `af_xdp_iface` + `dpdk_interface` | `null` / `null` | 一个键同时写入两个后端字段；未设置时可自动探测 |
| `ip` | `iface_ip` | `""` | 本机 IP；显式配置后禁用该参数的 auto-discovery；生产环境必须显式配置或探测成功 |
| `netmask` | `iface_netmask` | `255.255.255.0` | 子网掩码 |
| `mac` | `iface_mac` | `""` | MAC 地址；生产环境必须显式配置或探测成功 |
| `mtu` | `iface_mtu` | `1500` | MTU |
| `gateway` | `iface_gateway` | `null` | 默认网关 IP |
| `ipv6` | `iface_ipv6` | `null` | 设置后（如 `fd00::1`）引擎启用 IPv6 双栈：IPv6 TCP/UDP 监听、ICMPv6/NDP 全路径可用 |

**Auto-Discovery**：未显式配置 ip/netmask/mac/mtu/gateway 时，`applyDefaultsValidation`
从内核/sysfs 自动探测目标网卡（取 `af_xdp_iface`，否则 DPDK 接口）补全，探测目标由
`explicit_iface_*` 内部标记判断（见 §11）。生产模式（非测试）下若探测后 `iface_ip` 或
`iface_mac` 仍为空，`fail_fast=true` 时直接拒绝启动，避免静默使用示例地址。

## 6. `[mem]` 与零拷贝/内存

| TOML 键 | 落到的内部字段 | 默认 | 说明与调优 |
|---------|----------------|------|-----------|
| `umem_size_mb` | `af_xdp_umem_bytes` | `64`（代码默认 64MiB） | **每队列** UMEM 大小（MB），写入时 ×1024×1024。4096B/chunk，256MB = 65,536 chunks；需与 `lend_chunks` 水位匹配（发行版 256MB 对齐 lend=16384） |
| `zero_copy` | `zero_copy` | `true` | XDP_ZEROCOPY 总开关（RX/TX），参见本节配置说明 |
| `typed_rx_zero_copy` | `typed_rx_zero_copy` | `true` | 与 `[global]` 同字段（`[mem]` 后应用为准） |
| `packet_headroom` | `packet_headroom` | `256` | 包前置预留空间（字节），**必须匹配内核 XDP headroom**（`af_xdp_umem_headroom`，均 256），不一致会破坏 XDP 帧校验 |

## 7. `[af_xdp]` — AF_XDP 后端参数

| TOML 键 | 内部字段 | 默认 | 说明与调优 |
|---------|---------|------|-----------|
| `queue` | `af_xdp_queue` | `0` | 起始硬件队列 ID |
| `queue_count` | `af_xdp_queue_count` | `1` | 使用的 RX/TX 队列对数；决定数据面并行上界，`app_shard_count` 不应超过 `queue_count / app_count` |
| `rx_entries` | `af_xdp_rx_entries` | `2048` | RX ring 条目数（须 ≤ 网卡硬件环，如 ixgbe 8192） |
| `tx_entries` | `af_xdp_tx_entries` | `2048` | TX ring 条目数 |
| `fill_entries` | `af_xdp_fill_entries` | `4096` | Fill ring 条目数（50k 并发突发建议加大到 16384） |
| `comp_entries` | `af_xdp_comp_entries` | `4096` | Completion ring 条目数（过小产生 completion backlog） |
| `umem_bytes` | `af_xdp_umem_bytes` | `64MiB` | 与 `[mem].umem_size_mb` 同一字段，**字节**口径；两者都写时以 `[mem]` 之后的应用顺序为准（`[mem]` 先于 `[af_xdp]`，故 `[af_xdp].umem_bytes` 覆盖 `[mem].umem_size_mb`） |
| `umem_headroom` | `af_xdp_umem_headroom` | `256` | UMEM headroom（字节），与内核 XDP HR 及 `packet_headroom` 三方一致 |
| `wakeup_us` | `af_xdp_wakeup_us` | `0` | 空闲休眠间隔 µs（`10` = 无包时短暂让出 CPU） |
| `bind_flags` | `af_xdp_bind_flags` | `0` | bind 标志：`0` 自动（先试 zerocopy 失败回退 copy）/ `2` XDP_COPY 强制拷贝（性能 -2~3x）/ `4` XDP_ZEROCOPY 强制零拷贝 |
| `hugepages` | `af_xdp_hugepages` | `true` | UMEM 使用大页内存；需预留 `nr_hugepages`，不足时启动失败 |
| `use_need_wakeup` | `af_xdp_use_need_wakeup` | `false` | need_wakeup 机制；已验证有 NAPI 唤醒时序问题（fill ring 满时 stall），当前选择 busy-poll，参见源码和当前测试 |
| `tx_kick_threshold` | `af_xdp_tx_kick_threshold` | `32` | 累积 N 个 TX 描述符再触发 poll+sendto 唤醒；降低小包场景系统调用次数（发行版黄金值 `16`） |
| `software_rss` | `af_xdp_software_rss` | `true` | 软件 RSS（对称流哈希，大小序归一化 4 元组）多队列分发；硬件 RSS 因 `ctx->rx_queue_index` 与 XSK 绑定索引不一致会冻结，按网卡能力选择 |
| `enable_af_xdp` | `enable_af_xdp` | `true` | AF_XDP 逻辑主开关，`false` 用于 TAP 联调 |
| `zc_policy` | `af_xdp_zc_policy` | `prefer` | 零拷贝策略：`require`（绑定失败拒回退、fail-closed 退出）/ `prefer`（先试 zerocopy，不支持回退 copy 并告警）/ `allow_copy`（直接允许拷贝） |
| `lend_chunks` | `af_xdp_lend_chunks` | `4096` | UMEM 直借池 chunk 数（4KB/chunk），从 queue-0 UMEM 顶部切分、位于 RX/TX 区之外，借出缓冲永不回收入 Fill Ring；`0` 禁用零拷贝 TX 借出路径（全部回退拷贝） |
| `disable_checksum` | `af_xdp_disable_checksum` | `true` | 禁用硬件校验和卸载、软件不做 RX 校验；**必须与 `[zlink].offload_rx_checksum=true` 配对**，否则正常包被误判 checksum_fail 丢弃 |
| `sim` | `af_xdp_sim` | `false` | 仿真模式（无需真实网卡），仅开发用 |
| `fake_xsk` | `af_xdp_fake_xsk` | `false` | 测试夹具：伪造 XSK，生产禁用 |
| `pin_cores` | `af_xdp_pin_cores` | `true` | worker 线程绑核 |
| `xskmap_pin` | `af_xdp_xskmap_pin` | `null` | XSKMAP 在 BPF fs 的 pin 路径（如 `/sys/fs/bpf/zlstack/xsks_map`），**必须与外部 XDP 加载器一致** |
| `portsmap_pin` | `af_xdp_portsmap_pin` | `null` | XDP_PORTSMAP pin 路径，同上 |
| `port_owners_pin` | `af_xdp_port_owners_pin` | `null` | owner-state map pin 路径，同上 |

## 8. `[dpdk]` 与 `[ipc]`

### `[dpdk]`（仅 `backend = "dpdk"` 时生效）

网卡按 `[network].interface`、`[dpdk].interface`、`ZLSTACK_DPDK_INTERFACE`、
兼容变量 `DPDK_INTERFACE` 的顺序覆盖；后者优先级最高。空值表示未设置，DPDK 后端
优先探测其显式网卡，否则使用 `[network].interface` 或自动探测。原有显式配置
`ens18` 仍按实际网卡使用，不再被当作未配置。
直接访问 Zig `Config.dpdk_interface` 的调用方需适配其新类型 `?[]const u8`，并处理 `null`；
TOML 键和上述环境变量名称保持不变。

| TOML 键 | 内部字段 | 默认 | 说明 |
|---------|---------|------|------|
| `port` | `dpdk_port` | `"eth0"` | DPDK 端口名（如 `net_af_packet0`） |
| `interface` | `dpdk_interface` | `null` | 内核侧接口名（vdev af_packet 绑定用）；未设置时自动探测，探测失败则 af_packet 初始化失败 |
| `queue_count` | `dpdk_queue_count` | `1` | 收发队列数 |
| `mempool_size` | `dpdk_mempool_size` | `8192` | mempool 缓冲区数量 |
| `use_hugepages` | `dpdk_use_hugepages` | `true` | 大页内存 |
| `auto_detect` | `dpdk_auto_detect` | `true` | 自动探测配置 |
| `use_vdev` | `dpdk_use_vdev` | `true` | 使用虚拟设备替代原生 PMD |
| `vdev_type` | `dpdk_vdev_type` | `"af_packet"` | vdev 类型：`af_packet` / `virtio_user` |

> DPDK 批量回收回退开关为环境变量 `ZLSTACK_DISABLE_BULK_FREE=1`（无 TOML 键）：设置后不注册批量释放钩子，回退逐包回收。仅 DPDK 后端适用，AF_XDP 不适用，见 [06](06-backend-tap-dpdk.md) §2.5。

### `[ipc]`（控制面路径与跨进程容量；后应用，覆盖同名字段）

| TOML 键 | 内部字段 | 默认 | 说明 |
|---------|---------|------|------|
| `mgmt_path` | `mgmt_path` | `/var/run/zlstack-mgmt.sock` | 管理面 UDS（zlstack-cli / 健康视图消费） |
| `ipc_path` | `ipc_path` | `/var/run/zlstack.sock` | App 面向的 IPC UDS；**必须与 zlcore 侧 `ZLSTACK_IPC_PATH` 一致** |
| `proc_path` | `proc_path` | `/var/run/zlstack/` | 虚拟 proc 目录（文件式观测） |
| `max_tcp_conn` | `max_tcp_conn` | `16384` | 与 `[zlink].max_tcp_conn` 同字段 |
| `max_pending_accepts` | `max_pending_accepts` | `16384` | 与 `[zlink]` 同字段 |
| `max_udp_sessions` | `max_udp_sessions` | `4096` | 与 `[zlink]` 同字段 |
| `max_events` | `max_events` | `65536` | 与 `[zlink]` 同字段（须 2 的幂） |
| `max_pending_tx` | `max_pending_tx` | `131072` | 与 `[zlink]` 同字段（须 2 的幂） |
| `default_ring_capacity` | `default_ring_capacity` | `64` | 与 `[zlink]` 同字段 |
| `max_rx_frames_per_conn` | `max_rx_frames_per_conn` | `64` | 与 `[zlink]` 同字段 |
| `deferred_backlog_capacity` | `deferred_backlog_capacity` + `rx_ingress_deferred_capacity` | `16384` / 被同写 `8192→v` | **特殊：一个键同时写入两个字段**（覆盖 `[global]` 的两者） |

## 9. `[debug]` 与可观测性

`[debug]` 节历史上曾被静默丢弃，现由 `TomlConfig.Debug` 显式承接；与 `[global]` 同名字段并存时**以 `[global]` 为准**（global 后应用）。

| TOML 键 | 默认 | 说明 |
|---------|------|------|
| `debug` | `false` | 高频追踪与诊断日志；开启会增加 CPU 开销，压测时保持关闭 |
| `pcap` | `false` | PCAP 报文捕获（后端相关），有较高性能开销，仅排障临时开启 |
| `prometheus_enabled` | `true` | 原生 Prometheus HTTP `/metrics` 导出器 |
| `prometheus_bind` | `127.0.0.1` | 默认仅回环；对外抓取需显式 `"0.0.0.0"`（**端点无鉴权，慎用**） |
| `prometheus_port` | `9100` | 端口占用即启动失败，不漂移 |

## 10. `[zlink]` — 协议引擎参数

### 10.1 连接与队列容量

| TOML 键 | 默认 | 说明与调优 |
|---------|------|-----------|
| `max_tcp_conn` | `16384` | **每 shard** 最大 TCP 连接数。会话表按槽预分配 Conn，直接线性放大基准 RSS；确需数万并发/分片再上调 |
| `max_pending_accepts` | `16384` | 待 accept 队列上限 |
| `max_udp_sessions` | `4096` | 每 shard UDP 会话上限 |
| `max_listeners` | `4096` | 每 shard 监听器上限（代码默认 4096） |
| `max_rx_frames_per_conn` | `64` | 每连接 RX 帧缓冲上限（控制物理 ConnRxQueue 项数，64 项省 2.4GB+） |
| `default_ring_capacity` | `64` | 连接默认 RX 环容量，建议与上项对齐 |
| `timer_capacity` | `65536` | 定时器轮容量（**须 2 的幂**），高连接数场景加大（发行版单分片 16384） |
| `max_events` | `65536` | 事件队列长度（**须 2 的幂**） |
| `max_pending_tx` | `131072` | 挂起 TX 条目上限（**须 2 的幂**） |
| `batch_size` | `512` | 单批处理包数。⚠️ 修改需重新编译以对齐 zlink 内部数组（发行版 1024） |
| `worker_budget` | `32768` | 每 worker 循环最大包处理预算 |

### 10.2 校验和与卸载

| TOML 键 | 默认 | 说明 |
|---------|------|------|
| `offload_rx_checksum` | `true` | RX 校验和卸载：引擎看到 `OL_RX_CSUM_OK` 标志即跳过软件校验。**必须与 `[af_xdp].disable_checksum=true` 配对** |
| `offload_tx_ip_checksum` | `false` | TX IP 校验和硬件计算（AF_XDP 无元数据通道，保持软件算） |
| `offload_tx_tcp_checksum` | `false` | TX TCP 校验和卸载 |
| `offload_tx_udp_checksum` | `false` | TX UDP 校验和卸载 |
| `offload_tx_tso` | `false` | 用户态 TSO：zlink 引擎侧 MSS 分段，大逻辑发送批量生成 N 个 TCP 帧，破除 1500B inline cap（AF_XDP 无硬件 TSO 通道，靠引擎分段） |
| `offload_rx_gro` | `false` | RX 聚合卸载（P2）：阶段 A 网卡 RSC/GRO（需先 `ethtool -K <iface> rx-gro-hw on rx-checksum on`），阶段 B 栈内软聚合；默认关，A/B 达标后开启 |
| `ooo_mode` | `list` | 乱序包处理模式：`list` / `fast_slots` / `bitmap_segmented`（高并发建议 `bitmap_segmented`） |

### 10.3 TCP 行为、定时器与缓存

| TOML 键 | 默认 | 说明与调优 |
|---------|------|-----------|
| `tcp_msl_ms` | `100` | MSL（TIME_WAIT = 2MSL）；高并发压测保持 100ms 快速释放槽位。运行时可经管理面变更（`rt_tcp_msl_ms` 原子字段） |
| `tcp_tw_reuse` | `true` | TIME_WAIT 端口快速复用 |
| `tcp_init_rto_ms` | `200` | 初始 RTO；数据中心建议 50ms 消除建连排队 P99 抖动 |
| `tcp_persist_interval_ms` | `1000` | 零窗持续探测间隔 |
| `tcp_congestion_control` | `bbr` | 拥塞控制算法：`bbr` / `bbr2` / `cubic` / `newreno` / `noop`（默认 `bbr`，微秒级 pacing 用于平滑微突发；支持 RFC 8312 CUBIC 三次曲线） |
| `tcp_init_cwnd_segments` | `10` | 初始拥塞窗口（MSS 倍数） |
| `tcp_rcv_wscale` | `7` | 接收窗口缩放因子 |
| `tcp_enable_sack` | `true` | SACK 精确重传（弱网友好） |
| `tcp_enable_nagle` | `false` | Nagle；关闭等价 TCP_NODELAY，低延迟场景保持关 |
| `tcp_enable_delayed_ack` | `true` | 自适应延迟/捎带 ACK，可消除约 50% 纯 ACK 报文 |
| `tcp_defer_pure_ack` | `false` | 强化捎带确认：跳过“TX 环空即立即纯 ACK”启发式（跨进程部署专用，映射 zlink `tcp.defer_pure_ack`；env `ZLSTACK_TCP_DEFER_PURE_ACK`） |
| `tcp_max_retrans` | `5` | 最大重传次数（u8）；极端并发可提高（发行版 8） |
| `tcp_default_ctrl_window` | `65535` | 控制报文（SYN/RST 等）通告窗口 |
| `tcp_max_rx_window_bytes` | `1048576` | TCP 接收窗口上限（1MB），与 `max_rx_frames_per_conn` 解耦、按队列占用率动态缩放 |
| `tcp_rx_fastpath_enabled` | `true` | RX 快路径 |
| `tcp_tx_inline_payload_cap` | `1500` | 发送内联载荷上限（字节） |
| `tcp_icmp_rate_window_frames` | `1024` | ICMP Echo 回复限速采样窗口（帧数） |
| `tcp_icmp_rate_budget_frames` | `512` | ICMP Echo 回复预算帧数 |
| `flow_ctrl_sample_interval_ms` | `10` | Ring 水位采样间隔，`0` 禁用全局流控 |
| `flow_ctrl_enabled` | `true` | 全局 Ring 水位感知流控 |
| `arp_cache_timeout_ms` | `60000` | ARP 缓存过期（ms） |
| `ndp_cache_timeout_ms` | `60000` | NDP 邻居缓存过期（ms） |
| `max_arp_entries` | `1024` | ARP 缓存条目上限 |
| `max_ndp_entries` | `1024` | NDP 缓存条目上限 |
| `tcp_syn_cookie_slot_sec` | `64` | SYN Cookie 时间槽大小（秒），抗 SYN 泛洪 |
| `tcp_syn_cookie_accepted_slots` | `2` | 可接受的历史时间槽深度 |
| `ipv4_reassembly_max` / `ipv6_reassembly_max` | `1024` | 分片并发重组上限 |
| `ipv4_reassembly_timeout_ms` / `ipv6_reassembly_timeout_ms` | `30000` | 分片重组超时（ms） |
| `pool_size_2048` / `pool_size_512` / `pool_size_256` | `8192` / `4096` / `4096` | Slab 内存池各级缓冲数（2048B 数据 / 512B 小包 / 256B 控制报文）。AF_XDP 零拷贝走 UMEM，Slab 是 per-engine 兜底，按 shard 数线性乘算，缩容可省 GB 级 RSS |
| `single_threaded` | `true` | 引擎单线程模式（移除 SpscRing 原子操作提速）；**workers > 1 时加载逻辑强制置 `false`**，无需手工改 |
| `so_reuseport` | `true` | 见 §1，本节是其主推 TOML 位置 |
| `shared_net_cache` / `shared_flow_cache` / `shared_session_table` | `true` | 跨组件共享缓存开关（Phase 1/2/3），无对应 TOML 节键，仅通用环境变量 `ZLSTACK_SHARED_*` 可调（见 §12） |

### 10.4 Shard-Direct、公平调度与 RX/TX 预算（2026-12 新增）

| TOML/字段键 | 默认 | 说明 |
|-------------|------|------|
| ~~`shard_direct_enabled`~~ / ~~`lent_async_tx`~~ | 已删除 | 2026-12-31 起 Shard-Direct 为唯一数据面；`ZLSTACK_SHARD_DIRECT` / `ZLSTACK_LENT_TX_ASYNC` 不再识别（严格模式按未知键拒绝） |
| `shard_direct_pending_retry_us` | `50` | Shard-Direct pending 重试退避（微秒，0 按 1us 处理） |
| `app_tx_quantum_bytes` / `app_tx_deficit_cap_bytes` / `app_tx_max_burst_bytes` | `4096` / `16384` / `8192` | per-App 字节 DRR 量子、deficit 上限、单轮突发上限 |
| `app_tx_default_weight` | `1` | Typed TX 默认相对权重（注册后可由 owner API 调整单 App 权重） |
| `app_tx_{control,reclaim,lent}_reserved_{packets,bytes}` | `8` / `16384` | QueueOwner 单轮控制/reclaim/lent 保留额度；数据型 TX 不得消耗 |
| `tx_submit_budget` / `tx_submit_budget_bytes` / `tx_submit_budget_time_us` | `256` / `262144` / `200` | Shard-Direct copy TX 单轮数量/字节/时间预算（0 表示不额外限制） |
| `rx_owner_command_budget` | `64` | RX 源属主命令单轮数量预算；耗尽保留 pending 下一轮继续 |
| `rx_pull_short_idle_us` / `rx_pull_deep_idle_ms` | `250` / `1` | pull-only RX 空闲退避；deep 由 5ms 降为 1ms 降低低载首包尾延迟 |
| `app_shard_engine_probe_interval_rounds` | `8` | AppShard 空轮中完整 engine 探针间隔 |
| `worker_idle_medium_rounds` / `worker_idle_deep_rounds` | `16` / `64` | app worker 进入中度/深度空闲退避前增加的空轮数 |
| `af_xdp_sched_yield_enabled` / `af_xdp_sched_yield_quiet_streak` / `af_xdp_sched_yield_quiet_interval` / `af_xdp_sched_yield_active_interval` | `true` / `64` / `256` / `1024` | AF_XDP poll 循环让出 CPU 的档位与间隔（0 禁用对应档位） |
| `af_xdp_napi_kick_interval_rounds` / `af_xdp_napi_kick_min_interval_us` / `af_xdp_idle_wakeup_interval_us` | `32` / `1000` / `100000` | NAPI kick 候选轮间隔、最小 sendto 间隔、阻塞态安全网唤醒间隔 |

> 完整字段与默认值以机器生成的 [docs/CONFIG_REFERENCE.md](../CONFIG_REFERENCE.md) 为准；
> 以上为按源码核对的常用项速查。

## 11. `[queues]` / `[apps]` 表数组与 `[topology]`

```toml
[[queues]]           # QueueConfig：逐队列覆盖 ring/UMEM 尺寸
queue_id = 0         # 必需，u32
umem_bytes = 268435456   # 可选，null 时用全局 af_xdp_umem_bytes
rx_entries = 8192    # 可选，null 时用全局 af_xdp_rx_entries
tx_entries = 8192    # 可选

[[apps]]             # AppConfig：App 注册与内存配额
app_id = "web"       # 必需，字符串
mempool_quota = 33554432  # 可选，该 App 的 SHM mempool 配额（字节）
```

- `[topology]` 节（`daemon_cpus` / `app_cpus` / `numa_node`）**不参与运行时配置**：仅供 `scripts/ops/start_af_xdp.sh` awk 读取做绑核与 NUMA 布局。
- `[global].optimize` 同理是部署脚本专用键（构建模式解析，白名单不告警），zlstackd 运行时不读。

## 12. 内部专用字段（不可写 TOML，环境变量可调）

以下字段无 TOML 键，仅能通过 `ZLSTACK_<字段大写>` 通用覆盖设置（`applyEnvFieldOverrides` 对全部 `Config` 字段 inline 遍历），**运维场景应视为只读**：

| 内部字段 | 默认 | 说明 |
|----------|------|------|
| `explicit_iface_ip` / `_netmask` / `_mac` / `_mtu` / `_gateway` | `false` | 网络参数是否显式配置的标记（TOML/env 写入 ip/mac 等会自动置位）；全部显式时跳过 auto-discovery。不建议手工设置 |
| `proc_path` | `/var/run/zlstack/` | 有 `[ipc].proc_path` TOML 键（§8），此处指无 `[global]` 键 |
| `frozen` | `false`（原子） | init 完成后置 `true`，禁止再改热路径字段；管理面经 `runtimeMutable()` 写允许运行时变更的字段 |
| `rt_max_tcp_conn` / `rt_tcp_msl_ms` | `16384` / `100`（原子） | 运行时可变投影：load 末尾从 `max_tcp_conn` / `tcp_msl_ms` 同步，worker 侧经原子读避免竞态 |
| `rt_stats_*` / `rt_heap_trim_interval_ms` / `rt_flow_ctrl_*` | 与对应字段默认值一致（原子） | 采样/流控热路径运行时旋钮，`sysctl set` 经 `rtSetXxx()` 带范围校验写入 |
| `rt_reclaim_*` / `rt_time_wait_reclaim_timeout_ms` / `rt_ingress_pressure_*` / `rt_cid_route_*` | 与对应字段默认值一致（原子） | 回收/ingress 热路径运行时旋钮；worker 热路径直接 `rt*()` 读取，不需要重建组件 |
| 配置读取注入 | `config_access` | 主进程 `install(&cfg)` 注入；各域经 `config_access.get()/getMut()` 读取，不再直读 `bootstrap.config()`（CI 审计 `audit_config_boundary` 强制） |

## 13. 通用环境变量覆盖规则

`applyEnvFieldOverrides` 按 `ZLSTACK_<内部字段名大写>` 覆盖**所有标量与枚举字段**：

- 布尔：`1` / `true` / `yes` / `0` / `false` / `no`（大小写不敏感）；非法值报错，`fail_fast` 时退出。
- 整数：十进制解析，按字段类型溢出校验（u8/u16/u32/usize/u64/f32/string）。
- 枚举（`backend` / `affinity` / `worker_mode` / `tx_zero_copy_mode` / `ZcPolicy` 等）：按枚举名解析。
- 与 TOML 节键的关系：env 以**内部字段名**为锚点、与节无关，且最后应用（优先级最高）。
  注意口径差异：`[mem].umem_size_mb` 是 MB 口径，而 env `ZLSTACK_AF_XDP_UMEM_BYTES` 与 `[af_xdp].umem_bytes` 是字节口径，指向同一字段。
- 配置层专用 env：`ZLSTACK_CONFIG_FILE`（文件路径，默认 `zlstack.toml`）、`ZLSTACK_CONFIG_STRICT`（未知键 fail-closed），见 [10 配置体系](10-configuration.md) §2/§4。
- 功能开关类 env（无 TOML 键）：
  - `ZLSTACK_SHM_FWD_BUDGET`（默认 `512`）：SHM 单轮转发预算，进程内首次读取后原子缓存；`0` 或非法值回落 `512`。
  - `ZLSTACK_DISABLE_BULK_FREE`（`1` 启用回退）：DPDK 批量回收回退为逐包回收。
  - `ZLSTACK_XDP_FAIL_REASON_FILE`：AF_XDP 失败原因落盘路径，仅在 `[global].af_xdp_fail_reason_path` 未设置时生效。

## 14. 校验、箝位与 fail-closed 汇总

加载末尾 `applyDefaultsValidation` 执行的显式规则（[src/config.zig](../../src/config.zig) L1189 起）：

| 参数 | 规则 | 违例处理 |
|------|------|----------|
| `workers` | `0` → `1` | 自动修正 |
| `app_shard_count` | `0` → `1`；`> queue_count`（且 queue_count>0）告警 | 自动修正 / warn |
| `max_apps` | 在 `[global]`/env 应用时即 `clampMaxApps` 到 `1..=16` | 静默箝位 |
| `lend_low/high_watermark` | 必须 `0 < low < high <= 100` | fail_fast 退出，否则回 75/25 |
| 网络五元组参数 | 未显式配置触发 auto-discovery | 探测失败保留默认 + warn |
| 任意类型解析错误 | env 解析失败 / TOML 语法错误 / 未知键（strict） | fail_fast 退出（unknown key 恒 `error.UnknownConfigKey`） |

## 编写依据

- 全部默认值、类型、合法枚举取值逐项对照 [src/config_types.zig](../../src/config_types.zig)：`Config` 结构体（235 字段）、`TomlConfig` 各节结构体；解析与应用逻辑（`parseToml`、`applyToml*`、`applyEnvFieldOverrides`、`applyDefaultsValidation`）在 [src/config.zig](../../src/config.zig)
- 节/键落位与覆盖关系对照 `applyTomlDebug`/`applyTomlGlobal`/`applyTomlNetwork`/`applyTomlMemory`/`applyTomlAfXdp`/`applyTomlDpdk`/`applyTomlZlink`/`applyTomlIpc` 逐函数核实
- `QueueConfig` 定义对照 [src/config/backend_config.zig](../../src/config/backend_config.zig)；`AppConfig` 对照 [src/config_types.zig](../../src/config_types.zig)
- 发行版实际取值与调优注释对照 [zlstack.toml](../../zlstack.toml)；字段全集与默认值以 [配置字段参考](../CONFIG_REFERENCE.md) 为准
- zero-copy、need_wakeup、software_rss 和 bind_flags 以当前源码与测试为准。
- `[ipc].eventfd_debounce_us` 已从 `TomlConfig.Ipc` 与 `IpcConfig` 删除：该键从未有 `Config` 字段承接，继续出现会按未知键告警（`ZLSTACK_CONFIG_STRICT=1` 时直接失败）

---

[← 20 开发指南与贡献规范](20-development-guide.md) · [Wiki 首页](Home.md) · [10 配置体系](10-configuration.md)
