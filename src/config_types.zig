//! zlstack 配置类型定义
//! 纯数据类型：枚举、App/DNS 子结构与全局 Config；解析与加载逻辑保留在 config.zig。
//! config.zig 对本模块做逐名 re-export，调用方仍通过 `config.<name>` 访问。

const std = @import("std");
const zabi = @import("zlstack_abi");
const builtin = @import("builtin");

const net_defaults = @import("common/net_defaults.zig");

// 兼容导出：实现集中在 common/net_defaults.zig。
pub const sample_iface_ip = net_defaults.sample_iface_ip;
pub const sample_iface_ip_u32 = net_defaults.sample_iface_ip_u32;
pub const sample_iface_mac = net_defaults.sample_iface_mac;
pub const sample_iface_mac_bytes = net_defaults.sample_iface_mac_bytes;

pub const DEFAULT_MGMT_PATH = zabi.contract.paths.mgmt;
pub const DEFAULT_IPC_PATH = zabi.contract.paths.app_ipc;
pub const DEFAULT_PROC_PATH = zabi.contract.paths.proc;

const backend_config = @import("config/backend_config.zig");
pub const BackendKind = backend_config.BackendKind;
pub const QueueConfig = backend_config.QueueConfig;
pub const BackendConfig = backend_config.BackendConfig;

const worker_config = @import("config/worker_config.zig");
pub const AffinityMode = worker_config.AffinityMode;
pub const WorkerMode = worker_config.WorkerMode;
pub const WorkerConfig = worker_config.WorkerConfig;

const ipc_config = @import("config/ipc_config.zig");
pub const IpcConfig = ipc_config.IpcConfig;

const obs_config = @import("config/obs_config.zig");
pub const ObservabilityConfig = obs_config.ObservabilityConfig;

pub const CongestionControlAlgo = enum {
    newreno,
    bbr,
    /// BBRv2（M4）：需显式 tcp_congestion_control=bbr2 启用，默认仍走 bbr。
    bbr2,
    cubic,
    noop,
};

pub const ZcPolicy = enum {
    require,
    prefer,
    allow_copy,
};

pub const TxZeroCopyMode = enum {
    auto,
    forced_off,
};

/// 立项 20261106 特性一：新建 QUIC 连接（Initial 长头）的分片 placement 策略。
/// `flow_hash` 为默认值，完全等价于今天的行为（五元组 Wyhash）——特性一整体处于关闭态。
pub const QuicNewConnPlacement = enum {
    flow_hash,
    round_robin,
    least_loaded,
};

// zlstack 全局配置
// 可从环境变量（ZLSTACK_ 前缀）或 TOML 文件加载
pub const AppConfig = struct {
    app_id: []const u8,
    mempool_quota: ?usize = null,
};

pub const DnsServer = struct {
    ipv4: [4]u8 = .{ 0, 0, 0, 0 },
    port: u16 = 53,
};

pub const DnsConfig = struct {
    servers: [2]DnsServer = .{ .{}, .{} },
    server_count: u8 = 0,
    timeout_ms: u32 = 1000,
    attempts: u8 = 2,
};

pub const Config = struct {
    /// 在 [dns] TOML 段中配置的 DNS 上游；不支持环境变量覆盖。
    dns: DnsConfig = .{},
    /// 是否启用协议栈。
    enabled: bool = true,
    /// 工作线程数量。实际数量为
    /// `max(workers, queue_count) + max_apps`（见 runtime/core/bootstrap.zig）。
    workers: u16 = 1,
    /// 为 App 运行时预留的非 IO 工作分片。每个已注册 App 会映射到
    /// `io_worker_count + (app_id - 1) % max_apps`；加载时会将该值
    /// 限制在 `1..=max_apps_limit` 范围内。
    max_apps: u16 = 4,
    /// 启用调试日志与采样。
    debug: bool = false,
    /// 启用 PCAP 抓包（取决于后端）。
    pcap: bool = false,
    /// 使用的网络后端。
    backend: BackendKind = if (builtin.is_test) .tap else .af_xdp,
    /// 诊断输出文件路径。
    diag_path: ?[]const u8 = obs_config.DEFAULT_DIAG_PATH,
    /// AF_XDP 启动失败原因落盘路径；null 时回退环境变量/内置默认。
    af_xdp_fail_reason_path: ?[]const u8 = null,
    /// 启动错误时立即退出。
    fail_fast: bool = true,
    /// 启用 Prometheus HTTP 指标导出器。
    prometheus_enabled: bool = true,
    /// Prometheus HTTP 指标导出器绑定地址。默认仅回环；
    /// 显式设置 "0.0.0.0" 可向网络暴露该端点。
    prometheus_bind: []const u8 = obs_config.DEFAULT_PROMETHEUS_BIND,
    /// Prometheus HTTP 指标导出器监听端口。
    prometheus_port: u16 = 9100,
    /// 在支持时使用零拷贝 RX/TX。
    zero_copy: bool = true,
    /// 类型化 RX 零拷贝接管：把物理 QueueOwner 缓冲区直接交给
    /// App 引擎，而不是将载荷复制到其池中。需要基础
    /// 零拷贝姿态；此时源提交仅关闭自身账本，由
    /// 缓冲区自身的物理回收回调将最终的 pool.free 路由
    /// 回 QueueOwner。零拷贝（true）是默认生产姿态。
    typed_rx_zero_copy: bool = true,
    /// Stage1 LENT TX 异步提交（SHM Ring Dataplane V2 方案）：true 时
    /// send_lent_batch 提交即返回，结果经 App done 队列批量收割，
    /// 不再逐批 waitProtocolCommand 同步往返；false 回退既有同步路径。
    /// 仅 AF_XDP 后端生效；需重启生效。
    /// 环境变量 ZLSTACK_LENT_TX_ASYNC 可覆盖。
    lent_async_tx: bool = true,
    /// 独立 Shard-Direct 数据面 region：可在 TOML [global] 中配置
    /// shard_direct_enabled（默认 false）；开启后 register_app 可回置
    /// NEG_CAP_SHARD_DIRECT 并按 shard_direct_attach 分配 region。
    /// 环境变量 ZLSTACK_SHARD_DIRECT 优先级更高，可覆盖并回退旧路径（=0）。
    shard_direct_enabled: bool = false,
    /// TX 零拷贝混合模式：auto（基于水位的滞回）或 forced_off（纯复制）。
    tx_zero_copy_mode: TxZeroCopyMode = .auto,
    /// 直接 UMEM 块借出高水位百分比（0..100）。空闲块 >= high 时切换到 zero_copy。
    lend_high_watermark: u32 = 75,
    /// 直接 UMEM 块借出低水位百分比（0..100）。空闲块 <= low 时切换到复制。
    lend_low_watermark: u32 = 25,
    /// 工作线程的 CPU 亲和模式。
    affinity: AffinityMode = .flow_hash,

    /// 队列到工作线程映射的工作模式。
    worker_mode: WorkerMode = .one_to_one,
    /// 每个队列的 Rx 工作线程数（第 1 层）。
    rx_workers_per_queue: u16 = 1,
    /// 每条 SPSC RX lane 的容量（必须为 2 的幂）。
    /// 默认 16384，用于在高并发下吸收突发流量并保持内存有界。
    rx_spsc_capacity: usize = 16384,
    /// popAdmittedRxDescriptor 兜底路径中恢复非队首已准入 RX 描述符的最大扫描容量。
    /// 在 zlstack.toml [global] rx_ingress_deferred_capacity 中配置。
    rx_ingress_deferred_capacity: usize = 8192,
    /// 阶段回退/溢出队列容量（针对 50k+ 瞬发），默认 16384
    deferred_backlog_capacity: usize = 16384,
    /// IngressRouter 流表总容量（32 shards 均分；65536 满足 48k~50k 并发，装载率 ~75%）
    flow_table_capacity: usize = 65536,
    /// App-to-QueueOwner TX 描述符投递队列深度
    app_tx_mailbox_capacity: usize = 2048,
    /// Typed TX per-App 字节 DRR 的量子、deficit 上限和单轮突发上限。
    app_tx_quantum_bytes: u32 = 4096,
    app_tx_deficit_cap_bytes: u32 = 16384,
    app_tx_max_burst_bytes: u32 = 8192,
    /// Typed TX 默认相对权重。注册后可由 owner API 调整单个 App 权重。
    app_tx_default_weight: u16 = 1,
    /// 为控制、reclaim 和 lent TX 保留的 QueueOwner 单轮额度。
    /// 数据型 TX 不得消耗这些包数或字节数。
    app_tx_control_reserved_packets: u32 = 8,
    app_tx_control_reserved_bytes: u32 = 16 * 1024,
    app_tx_reclaim_reserved_packets: u32 = 8,
    app_tx_reclaim_reserved_bytes: u32 = 16 * 1024,
    app_tx_lent_reserved_packets: u32 = 8,
    app_tx_lent_reserved_bytes: u32 = 16 * 1024,
    /// UMEM 借出 TX 投递队列深度
    lent_tx_mailbox_capacity: usize = 16384,
    /// IngressRouter 监听器哈希表容量（开放寻址，1024 槽位满足 >500 监听器，节省 ~17.5MB 内存）
    listener_table_capacity: usize = 1024,

    /// 控制收敛后的协议 owner 边界。启用时，QueueOwner
    /// 仅驱动显式观测到的遗留流量；类型化 App 流量由
    /// AppRuntime/AppShard 工作线程推进。
    app_shard_protocol_owner: bool = true,
    /// AppRuntime 工厂预留的逻辑 AppShard 数量。每个分片
    /// 拥有独立的 Engine/SessionTable/锁和一个工作线程（P6）。
    /// 默认 1，以兼容单工作线程基线；可在 zlstack.toml 中设置 >= 2
    /// 以进行多工作线程扩展（实测相较单分片约 1.5-2 倍 QPS）。
    app_shard_count: u16 = 1,
    /// QUIC 1-RTT 短头包的 DCID 定长（CID 路由表键长）。短头不携带 DCID 长度
    /// 字段，因此必须与 App 侧 SCID 生成长度严格一致（zlquic native 引擎默认 8）。
    /// 配 0 表示关闭 CID 路由表，纯走五元组路由。
    quic_dcid_len: u8 = 8,
    /// 新建 QUIC 连接（Initial 长头且表 miss）时的分片选择策略（设计 20261106 §4.1.3）。
    /// 默认 `.flow_hash` 即完全沿用五元组路由（特性一关闭态）；`.round_robin`/`.least_loaded`
    /// 才启用显式 placement，配合出向 SCID 学习（f1d）才能保 same-source 不变量。
    quic_new_conn_placement: QuicNewConnPlacement = .flow_hash,
    /// 类型化 TX 描述符开关。兼容性 AppTxCopy 仍可用，
    /// 直到该开关具备独立的计量与回滚验证。
    typed_tx_descriptor: bool = true,
    /// 处理工作线程总数（第 2 层），0 表示自动。
    processing_workers: u16 = 0,
    /// 显式启用新流的压力感知放置。即使启用，
    /// 能力/健康门禁仍然强制生效。
    /// 已有流永不迁移。
    pressure_aware_rebalance: bool = false,
    /// 压力感知放置的显式生产开关。这是一个
    /// 独立开关，避免生产环境仅凭实验性再平衡开关
    /// 被误开启。
    pressure_aware_production_enable: bool = false,
    /// 新流放置启用前，运行时必须在该时间窗内保持健康。
    /// 零值非法，按 fail-closed 处理。
    pressure_aware_health_window_ms: u32 = 1000,
    /// 未来的 App 描述符/租约输出。在具备跨进程
    /// 消费方、回收协议与崩溃恢复之前保持禁用。
    app_descriptor_output: bool = false,
    /// IO 工作线程空闲阻塞阈值（微秒）。当 IO 工作线程
    /// 空闲（无 RX 报文）达到该时长后，进入阻塞
    /// poll（1ms 超时）而非忙轮询。0 禁用阻塞并
    /// 保留旧的忙轮询行为。默认 1000µs 在约 100 QPS、
    /// 包间隔超过 1ms 时可节省约 400% CPU。
    io_idle_block_us: u64 = 1000,
    /// App worker 进入休眠前自旋空转轮数 (0=无工作立即休眠, 16=平滑防抖自旋)
    worker_idle_spin_count: u32 = 16,
    /// App worker 一级空闲 (短间歇/轻突发) 微休眠时长 (微秒, 0=纯忙轮询)
    worker_idle_sleep_min_us: u32 = 100,
    /// App worker 二级空闲 (请求稀疏) 休眠时长 (微秒)
    worker_idle_sleep_med_us: u32 = 1000,
    /// App worker 三级空闲 (完全无流量) 深度休眠时长 (毫秒)
    worker_idle_sleep_max_ms: u32 = 10,
    /// pull-only 模式短暂空闲的定时退避上限（微秒）。
    rx_pull_short_idle_us: u32 = 250,
    /// pull-only 模式深度空闲的定时退避上限（毫秒）。
    /// 1ms 降低低载首包尾延迟，高载时不会进入该档位。
    rx_pull_deep_idle_ms: u32 = 1,
    /// AppShard 空轮中完整 engine 探针的间隔。廉价工作信号出现时仍立即探针。
    app_shard_engine_probe_interval_rounds: u32 = 8,
    /// App worker 进入中度空闲退避前，除自旋轮数外增加的空轮数。
    worker_idle_medium_rounds: u32 = 16,
    /// App worker 进入深度空闲退避前，除自旋轮数外增加的空轮数。
    worker_idle_deep_rounds: u32 = 64,

    /// 管理用 Unix Domain Socket 路径。
    mgmt_path: []const u8 = DEFAULT_MGMT_PATH,
    /// 面向应用的 IPC UDS 路径。必须与客户端侧
    /// （zlcore 中的 `ZLSTACK_IPC_PATH`）一致；systemd 单元会将其移至
    /// `/run/zlstack/` 下，以便非 root 守护进程绑定。
    ipc_path: []const u8 = DEFAULT_IPC_PATH,
    /// 用于基于文件观测的虚拟 'proc' 目录路径。
    proc_path: []const u8 = DEFAULT_PROC_PATH,
    /// 接口的本地 IP 地址。
    iface_ip: []const u8 = "",
    /// 接口的子网掩码。
    iface_netmask: []const u8 = backend_config.DEFAULT_IFACE_NETMASK,
    /// 接口的 MAC 地址。
    iface_mac: []const u8 = "",
    /// 接口的 MTU。
    iface_mtu: u16 = 1500,
    /// 接口的默认网关 IP 地址。
    iface_gateway: ?[]const u8 = null,
    /// 接口的本地 IPv6 地址（例如 "fd00::1"）。
    /// 设置后，zlink 引擎使用该 IPv6 地址配置，
    /// 并启用 IPv6 TCP/UDP 监听。
    iface_ipv6: ?[]const u8 = null,
    /// 内部标记：网络参数是否显式配置（若未显式配置，允许后置 auto-discovery 覆盖）
    explicit_iface_ip: bool = false,
    explicit_iface_netmask: bool = false,
    explicit_iface_mac: bool = false,
    explicit_iface_mtu: bool = false,
    explicit_iface_gateway: bool = false,
    /// zlink 引擎中的乱序报文处理模式。
    ooo_mode: @import("zlink").config.OooMode = .list,

    /// AF_XDP：网络接口名。
    af_xdp_iface: ?[]const u8 = null,
    /// AF_XDP：硬件队列 ID。
    af_xdp_queue: u32 = 0,
    /// AF_XDP：使用的队列数量。
    af_xdp_queue_count: u32 = 1,
    /// AF_XDP：UMEM 大小（字节）。
    af_xdp_umem_bytes: usize = 64 * 1024 * 1024,
    /// AF_XDP：RX 环大小（条目数）。
    af_xdp_rx_entries: u32 = 2048,
    /// AF_XDP：TX 环大小（条目数）。
    af_xdp_tx_entries: u32 = 2048,
    /// AF_XDP：Fill 环大小（条目数）。
    af_xdp_fill_entries: u32 = 4096,
    /// AF_XDP：Completion 环大小（条目数）。
    af_xdp_comp_entries: u32 = 4096,
    /// AF_XDP：UMEM 预留头空间大小（字节）。
    af_xdp_umem_headroom: u32 = 256,
    /// AF_XDP：唤醒超时（微秒）。
    af_xdp_wakeup_us: u32 = 0,
    /// AF_XDP：绑定标志（XDP_COPY、XDP_ZEROCOPY 等）。
    af_xdp_bind_flags: u16 = 0,
    /// AF_XDP：UMEM 使用大页。
    af_xdp_hugepages: bool = true,
    af_xdp_use_need_wakeup: bool = false,
    /// AF_XDP：TX 触发批量阈值（默认 32）。
    af_xdp_tx_kick_threshold: u32 = 32,
    /// AF_XDP IO worker 是否周期性让出 CPU以协助 NAPI/softirq。
    af_xdp_sched_yield_enabled: bool = true,
    /// RX ring 静默达到该轮数后使用 quiet yield 间隔。
    af_xdp_sched_yield_quiet_streak: u32 = 64,
    /// RX 静默时 sched_yield 的 poll 轮间隔，0 表示禁用该档位。
    af_xdp_sched_yield_quiet_interval: u32 = 256,
    /// RX 活跃时 sched_yield 的 poll 轮间隔，0 表示禁用该档位。
    af_xdp_sched_yield_active_interval: u32 = 1024,
    /// NAPI kick 的候选 poll 轮间隔，0 表示关闭候选 kick。
    af_xdp_napi_kick_interval_rounds: u32 = 32,
    /// NAPI kick 两次 sendto 之间的最小时间间隔，单位微秒。
    af_xdp_napi_kick_min_interval_us: u32 = 1000,
    /// 阻塞态 NAPI 安全网唤醒间隔，单位微秒。
    af_xdp_idle_wakeup_interval_us: u32 = 100000,
    af_xdp_fake_xsk: bool = false,
    af_xdp_pin_cores: bool = true,
    /// AF_XDP：在 BPF 文件系统中固定 XSKMAP 的路径。
    af_xdp_xskmap_pin: ?[]const u8 = null,
    /// AF_XDP：在 BPF 文件系统中固定 ports map 的路径。
    af_xdp_portsmap_pin: ?[]const u8 = null,
    /// AF_XDP：在 BPF 文件系统中固定 owner-state map 的路径。
    af_xdp_port_owners_pin: ?[]const u8 = null,
    /// AF_XDP：在 BPF 文件系统中固定运行时 xdp_config map 的路径。
    af_xdp_config_pin: ?[]const u8 = null,
    /// AF_XDP：启用 AF_XDP 逻辑（总开关）。
    enable_af_xdp: bool = true,
    af_xdp_software_rss: bool = true,
    /// AF_XDP 零拷贝策略：require、prefer、allow_copy。
    /// - require：必须使用 XDP_ZEROCOPY 绑定。若内核返回 EBUSY/EOPNOTSUPP，拒绝回退到 XDP_COPY 并以 fail-closed 退出。
    /// - prefer：优先尝试 XDP_ZEROCOPY，不支持/繁忙时回退到 XDP_COPY（记录警告日志）。
    /// - allow_copy：直接绑定或允许回退到 XDP_COPY。
    af_xdp_zc_policy: ZcPolicy = .prefer,

    /// DPDK：网络端口名。
    dpdk_port: []const u8 = "eth0",
    /// DPDK 网卡；null 表示由网络探测确定。
    dpdk_interface: ?[]const u8 = null,
    /// DPDK：使用的队列数量。
    dpdk_queue_count: u32 = 1,
    /// DPDK：内存池大小。
    dpdk_mempool_size: u32 = 8192,
    /// DPDK：使用大页。
    dpdk_use_hugepages: bool = true,
    /// DPDK：自动探测配置。
    dpdk_auto_detect: bool = true,
    /// DPDK：使用虚拟设备（net_af_packet）而非原生 PMD。
    dpdk_use_vdev: bool = true,
    /// DPDK：Vdev 类型（af_packet 或 virtio_user）。
    dpdk_vdev_type: []const u8 = "af_packet",
    /// AF_XDP：模拟模式（无需真实硬件）。
    af_xdp_sim: bool = false,
    /// AF_XDP：禁用硬件校验和卸载。
    af_xdp_disable_checksum: bool = true,
    /// AF_XDP：直接 UMEM 块借出池大小（块大小为 4KB）。
    /// 这些块从 queue-0 UMEM 顶部切出，位于 RX 与 TX
    /// 区域之外，因此借出的缓冲区不会被回收进 Fill 环。0 禁用
    /// 零拷贝 TX 借出路径（所有 App TX 回退到复制路径）。
    af_xdp_lend_chunks: u32 = 4096,

    /// ZLink：每个分片的最大 TCP 连接数。
    ///
    /// 会话表会在每个 app 分片上为每个槽位预分配一个 `Conn`，因此
    /// 该值会直接放大基线 RSS。16384 与随附的
    /// `zlstack.toml` 一致；仅当部署确实需要每个分片数万并发连接时，
    /// 才通过 TOML/环境变量提高该值。
    max_tcp_conn: u32 = 16384,
    /// ZLink：队列中最大待处理 accept 数。
    max_pending_accepts: u32 = 16384,
    /// ZLink：每个分片的最大 UDP 会话数。
    max_udp_sessions: u32 = 4096,
    /// ZLink：每个分片的最大监听器数。
    max_listeners: u32 = 4096,
    /// ZLink：每个连接缓存的最大 RX 帧数。
    max_rx_frames_per_conn: u32 = 64,
    /// ZLink：每个连接的默认 RX 环容量。
    default_ring_capacity: u32 = 64,
    /// ZLink：单批次处理的报文数量。
    batch_size: u32 = 512,
    /// ZLink：每个工作线程循环迭代的最大报文处理预算。
    worker_budget: u32 = 32768,
    /// 独立的分阶段预算。热点 RX、事件、TX 或回收阶段
    /// 不得继承同一个共享的无界服务配额。
    rx_poll_budget: u32 = 256,
    rx_route_budget: u32 = 256,
    /// RX 源属主命令单轮数量预算；耗尽后保留 pending 并在下一轮继续。
    rx_owner_command_budget: u32 = 64,
    protocol_ingest_budget: u32 = 512,
    engine_event_budget: u32 = 128,
    timer_budget: u32 = 128,
    shm_delivery_budget: u32 = 256,
    tx_submit_budget: u32 = 256,
    /// Shard-Direct copy TX 单轮字节预算（D2.6/D3.7；0 表示不额外限制）。
    tx_submit_budget_bytes: u32 = 256 * 1024,
    /// Shard-Direct copy TX 单轮时间预算（微秒；0 表示不额外限制）。
    tx_submit_budget_time_us: u32 = 200,
    /// Shard-Direct pending 重试退避（微秒；0 按 1us 处理）。
    shard_direct_pending_retry_us: u32 = 50,
    reclaim_budget: u32 = 256,
    advance_time_budget_us: u32 = 50,
    /// App worker 全量兜底回收间隔（毫秒）。
    reclaim_full_interval_ms: u32 = 100,
    /// App worker 轻量增量回收间隔（毫秒）。
    reclaim_micro_interval_ms: u32 = 2,
    /// App worker 轻量增量回收单次预算。
    reclaim_micro_budget: u32 = 64,
    /// App worker 全量兜底回收单次最小预算。
    reclaim_full_budget: u32 = 4096,
    /// 连接 GC 单轮清理预算。
    reclaim_gc_budget: u32 = 512,
    /// 连接 GC 单轮扫描上限。
    reclaim_gc_scan_limit: u32 = 4096,
    /// terminal 事件投递超时（毫秒），超时后允许回收连接槽。
    reclaim_terminal_timeout_ms: u32 = 1000,
    /// 已关闭连接强制回收超时（毫秒）。
    reclaim_closed_force_timeout_ms: u32 = 2000,
    /// 引擎未产生 close 事件时的陈旧连接超时（毫秒）。
    reclaim_stale_conn_timeout_ms: u32 = 2000,
    /// 协议层关闭连接排水等待（毫秒），确保数据与 FIN 发送完成。
    protocol_reclaim_terminal_drain_ms: u32 = 10,
    /// 协议层 stale 连接判定超时（毫秒）。
    protocol_reclaim_stale_timeout_ms: u32 = 100,
    /// Ingress 流表空闲过期扫描间隔（毫秒）。
    ingress_flow_expire_interval_ms: u32 = 10,
    /// Ingress 流表空闲过期时间（毫秒）。
    ingress_flow_idle_ms: u32 = 60000,
    /// Ingress 流表空闲过期单次扫描预算。
    ingress_flow_expire_budget: u32 = 64,
    /// 流表满时压力淘汰的空闲判定时间（毫秒）。
    ingress_pressure_idle_ms: u32 = 10000,
    /// 流表满时压力淘汰的单次扫描预算。
    ingress_pressure_expire_budget: u32 = 128,
    /// CID 路由表空闲过期时间（毫秒）。
    cid_route_idle_ms: u32 = 10000,
    /// CID 路由表单次过期扫描预算。
    cid_route_expire_budget: u32 = 128,
    /// App worker 单轮 RX 排空最大轮次。
    app_rx_drain_max_passes: u32 = 8,
    /// App worker 单轮 RX 排空时间预算（微秒）。
    app_rx_drain_budget_us: u32 = 500,
    /// UDP ARP 解析重试间隔（毫秒）。
    udp_arp_retry_interval_ms: u32 = 100,
    /// UDP ARP 解析重试总超时（毫秒）。
    udp_arp_retry_timeout_ms: u32 = 2000,
    /// ARP 探测超时（毫秒）。
    arp_probe_timeout_ms: u32 = 250,
    /// 控制面维护周期任务 tick（微秒）。
    control_plane_tick_us: u32 = 10000,
    /// stale runtime 心跳窗口（毫秒）。
    stale_runtime_timeout_ms: u32 = 5000,
    /// 采样器触发的堆内存修剪间隔（毫秒）。
    heap_trim_interval_ms: u32 = 15000,
    /// IO worker 深空闲判定阈值（毫秒），超过后使用深空闲阻塞 poll。
    io_idle_deep_block_ms: u32 = 5000,
    /// IO worker 常规空闲阻塞 poll 超时（注意：历史命名为 _s，实际以毫秒传给
    /// poll()；µs 粒度见 io_idle_poll_timeout_us）。
    io_idle_poll_timeout_s: u32 = 1,
    /// IO worker 深空闲阻塞 poll 超时（同上，毫秒语义），同时作为非 AF_XDP
    /// 后端的超时上限。
    io_idle_deep_poll_timeout_s: u32 = 5,
    /// AF_XDP 常规空闲阻塞 poll 的 µs 超时（ppoll）。实测内核 zero-copy 路径
    /// poll(xsk_fd) 不按包早唤醒，睡眠唤醒靠超时；µs 档把低中载首包延迟从
    /// ~0.5-1ms 压到 ≤250µs。被毫秒档钳制（只提前不推迟）；0=禁用回退毫秒档。
    io_idle_poll_timeout_us: u32 = 250,
    /// AF_XDP 深空闲阻塞 poll 的 µs 超时（ppoll）；0=沿用 5ms 深档。
    /// 默认禁用：深空闲在 5s 之后，每 µs 级唤醒仍要走一整轮 poll 簿记
    /// （实测空闲 IO worker 8-19% CPU/线程 @1ms），冷启动 5ms 首包延迟可接受。
    io_idle_deep_poll_timeout_us: u32 = 0,
    /// IO worker 已关闭连接清理间隔（毫秒）。
    io_cleanup_interval_ms: u32 = 100,
    /// processing worker 已关闭连接清理间隔（毫秒）。
    processing_cleanup_interval_ms: u32 = 5,
    /// processing worker 每轮空闲休眠时长（微秒）。
    processing_idle_sleep_us: u32 = 1000,
    /// XSK map 健康检查周期（按 waitOn 调用次数计）。
    xsk_health_check_interval_calls: u32 = 5000,
    /// 管理面 proc 文件导出刷新间隔（毫秒）。
    mgmt_export_interval_ms: u32 = 1000,
    /// 管理面 poll 超时（毫秒）。
    mgmt_poll_timeout_ms: u32 = 50,
    /// 管理面无监听 fd 时的空转休眠（毫秒）。
    mgmt_idle_sleep_ms: u32 = 100,
    /// UDS 注册等待物理队列 UMEM 就绪的超时（毫秒）。
    uds_umem_ready_timeout_ms: u32 = 5000,
    /// App 入向队列容量。
    app_ingress_queue_capacity: u32 = 16384,
    /// App completion/accept/runtime 等辅助队列容量。
    app_aux_queue_capacity: u32 = 8192,
    /// UDP 关闭栅栏等待上限（毫秒）。
    udp_close_gate_timeout_ms: u32 = 100,
    /// 协议命令 lane futex 等待超时（微秒）。
    protocol_command_wait_us: u32 = 100,
    /// App worker 空闲 backoff 单次休眠上限（微秒）。
    worker_backoff_cap_us: u32 = 100,
    /// 数据面就绪等待超时（毫秒），用于监听/绑定路径。
    data_plane_ready_timeout_ms: u32 = 5000,
    /// 数据面就绪短等待超时（毫秒），用于已启动后的快速确认。
    data_plane_ready_short_timeout_ms: u32 = 1000,
    /// AF_XDP 初始化失败后的重试冷却（毫秒）。
    af_xdp_init_retry_cooldown_ms: u32 = 1000,
    /// UDS 控制面 epoll_wait 周期（毫秒）。
    uds_control_poll_timeout_ms: u32 = 1000,
    /// UDS listener 重试定时器心跳间隔（毫秒）。
    uds_retry_timer_interval_ms: u32 = 20,
    /// UDS completion/runtime-data 单轮扫描预算。
    completion_scan_budget: u32 = 1024,
    /// delivery 存在重试积压时的休眠时长（微秒）。
    delivery_retry_sleep_us: u32 = 1000,
    /// delivery 轻度排队时的休眠时长（微秒）。
    delivery_idle_sleep_us: u32 = 10,
    /// closing 连接 TIME_WAIT 快速回收阈值（毫秒）。
    time_wait_reclaim_timeout_ms: u32 = 1000,
    /// AppRuntime 关停时等待 TX inflight 排空的预算（毫秒）。
    shutdown_tx_drain_budget_ms: u32 = 30000,
    /// stale 积压时协议回收的自适应预算上限。
    protocol_reclaim_budget_cap: u32 = 2048,
    /// 协议未接入连接积压哈希表的预分配容量。
    deferred_event_capacity: u32 = 65536,
    /// 统计采样间隔（毫秒）。
    stats_sample_interval_ms: u32 = 1000,
    /// 统计采样线程空闲休眠（微秒）。
    stats_idle_sleep_us: u32 = 10000,
    /// TX kick 间隔环境变量的上限（微秒）。
    tx_kick_interval_us_cap: u32 = 10000,
    /// 单 App 持有包池字节上限。
    app_owned_packet_max_bytes: u32 = 8388608,
    adaptive_batching: bool = if (builtin.is_test) false else true,
    adaptive_min_budget: u32 = 64,
    adaptive_max_budget: u32 = 2048,
    adaptive_ewma_alpha: f32 = 0.2,
    /// ZLink：定时轮容量（必须为 2 的幂，连接数高时应更大）。
    timer_capacity: u32 = 65536,
    /// ZLink：最大事件队列长度（必须为 2 的幂）。
    max_events: u32 = 65536,
    /// ZLink：最大待处理 TX 条目数（必须为 2 的幂）。
    max_pending_tx: u32 = 131072,

    // ZLink 卸载项：
    offload_rx_checksum: bool = true,
    offload_tx_ip_checksum: bool = false,
    offload_tx_tcp_checksum: bool = false,
    offload_tx_udp_checksum: bool = false,
    offload_tx_tso: bool = false,
    /// RX 聚合卸载（P2 阶段 A：网卡 RSC/GRO；阶段 B：栈内软聚合开关），默认关，经 A/B 后开启
    offload_rx_gro: bool = false,

    // ZLink 定时器：
    tcp_msl_ms: u32 = 100,
    tcp_tw_reuse: bool = true,
    tcp_init_rto_ms: u32 = 200,
    arp_cache_timeout_ms: u32 = 60000,
    ndp_cache_timeout_ms: u32 = 60000,
    tcp_persist_interval_ms: u32 = 1000,

    // ZLink TCP 选项：
    tcp_congestion_control: CongestionControlAlgo = .bbr,
    tcp_init_cwnd_segments: u32 = 10,
    tcp_rcv_wscale: u8 = 7,
    tcp_enable_sack: bool = true,
    tcp_enable_nagle: bool = false,
    tcp_enable_delayed_ack: bool = true,
    /// 强化捎带确认：抑制"TX 环空即立即发独立纯 ACK"启发式（跨进程部署专用）。
    /// 详见 zlink config.tcp.defer_pure_ack。env: ZLSTACK_TCP_DEFER_PURE_ACK。
    tcp_defer_pure_ack: bool = false,
    tcp_max_retrans: u8 = 5,
    tcp_default_ctrl_window: u16 = 65535,
    /// TCP 最大接收窗口上限（字节），默认 1MB (1048576)，解耦于 max_rx_frames_per_conn
    tcp_max_rx_window_bytes: u32 = 1048576,
    tcp_rx_fastpath_enabled: bool = true,
    tcp_tx_inline_payload_cap: u16 = 1500,
    tcp_icmp_rate_window_frames: u32 = 1024,
    tcp_icmp_rate_budget_frames: u32 = 512,
    flow_ctrl_sample_interval_ms: u32 = 10,
    flow_ctrl_enabled: bool = true,
    /// 启用共享 net cache（阶段 1）。默认 true，以提升性能。
    shared_net_cache: bool = true,
    /// 启用共享 flow cache（阶段 2）。默认 true，以提升性能。
    shared_flow_cache: bool = true,
    /// 启用共享 session table（阶段 3）。默认 true，以提升性能。
    shared_session_table: bool = true,
    single_threaded: bool = true,
    /// 工作线程 TX 刷新：每 N 次刷新迭代调用一次 backend.poll(0)（1 表示每次迭代）。
    tx_flush_poll_interval: u32 = 8,
    /// 完成轮询间隔：每 N 次 driveCompletions 迭代调用一次 backend.poll()（1 表示每次迭代）。
    completion_poll_interval: u32 = 1,
    /// 启用用户态 SO_REUSEPORT (允许多实例绑定同一端口，并按四元组对称哈希分流)
    so_reuseport: bool = if (builtin.is_test) false else true,

    // ZLink 内存配置：
    pool_size_2048: u32 = 8192,
    pool_size_512: u32 = 4096,
    pool_size_256: u32 = 4096,
    packet_headroom: u16 = 256,

    // ZLink L2 与 L3 限制：
    max_arp_entries: u32 = 1024,
    max_ndp_entries: u32 = 1024,
    ipv4_reassembly_max: usize = 1024,
    ipv4_reassembly_timeout_ms: u64 = 30000,
    ipv6_reassembly_max: usize = 1024,
    ipv6_reassembly_timeout_ms: u64 = 30000,

    // ZLink TCP SYN Cookie：
    tcp_syn_cookie_slot_sec: u64 = 64,
    tcp_syn_cookie_accepted_slots: u32 = 2,

    // ZLink DoS 防护（映射到 zlink Config.dos）：
    // allow-hardcoded: 镜像 zlink DosProtectionConfig 默认阈值
    dos_max_syn_per_sec: u32 = 200_000,
    // allow-hardcoded: 镜像 zlink RateLimitConfig 默认阈值
    dos_max_udp_per_sec: u32 = 100_000,
    // allow-hardcoded: 镜像 zlink RateLimitConfig 默认阈值
    dos_max_icmp_per_sec: u32 = 10_000,
    // allow-hardcoded: 镜像 zlink DosProtectionConfig 默认阈值
    dos_max_half_open_connections: u32 = 1024,
    // allow-hardcoded: 镜像 zlink DosProtectionConfig 默认阈值
    dos_max_connections_per_ip: u32 = 100,
    dos_enable_syn_cookie: bool = true,
    dos_enable_udp_limit: bool = true,
    dos_enable_icmp_limit: bool = true,

    queues: ?[]const QueueConfig = null,
    apps: ?[]const AppConfig = null,

    /// 冻结标志：init 完成后置为 true，之后禁止修改热路径字段
    /// 管理 API 可通过 runtimeMutable() 写入允许运行时变更的字段
    frozen: std.atomic.Value(bool) = .init(false),

    /// 运行时可变字段：通过原子操作访问，避免与 worker 热路径读竞态
    /// 这些字段不在 worker 热路径中直接读取（仅在 init 阶段拷贝到 worker 本地配置）
    rt_max_tcp_conn: std.atomic.Value(u32) = .init(16384),
    rt_tcp_msl_ms: std.atomic.Value(u32) = .init(100),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_stats_sample_interval_ms: std.atomic.Value(u32) = .init(1000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_stats_idle_sleep_us: std.atomic.Value(u32) = .init(10000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_heap_trim_interval_ms: std.atomic.Value(u32) = .init(15000),
    rt_flow_ctrl_enabled: std.atomic.Value(u8) = .init(1),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_flow_ctrl_sample_interval_ms: std.atomic.Value(u32) = .init(10),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_reclaim_gc_budget: std.atomic.Value(u32) = .init(512),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_reclaim_gc_scan_limit: std.atomic.Value(u32) = .init(4096),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_reclaim_terminal_timeout_ms: std.atomic.Value(u32) = .init(1000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_reclaim_closed_force_timeout_ms: std.atomic.Value(u32) = .init(2000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_time_wait_reclaim_timeout_ms: std.atomic.Value(u32) = .init(1000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_ingress_pressure_idle_ms: std.atomic.Value(u32) = .init(10000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_ingress_pressure_expire_budget: std.atomic.Value(u32) = .init(128),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_cid_route_idle_ms: std.atomic.Value(u32) = .init(10000),
    // allow-hardcoded: 运行时原子镜像默认值，与字段默认值保持一致
    rt_cid_route_expire_budget: std.atomic.Value(u32) = .init(128),

    /// 提取结构化后端配置
    pub fn getBackendConfig(self: Config) BackendConfig {
        return .{
            .kind = self.backend,
            .enable_af_xdp = self.enable_af_xdp,
            .af_xdp_iface = self.af_xdp_iface,
            .af_xdp_queue = self.af_xdp_queue,
            .af_xdp_queue_count = self.af_xdp_queue_count,
            .af_xdp_umem_bytes = self.af_xdp_umem_bytes,
            .af_xdp_rx_entries = self.af_xdp_rx_entries,
            .af_xdp_tx_entries = self.af_xdp_tx_entries,
            .af_xdp_fill_entries = self.af_xdp_fill_entries,
            .af_xdp_comp_entries = self.af_xdp_comp_entries,
            .af_xdp_umem_headroom = self.af_xdp_umem_headroom,
            .af_xdp_wakeup_us = self.af_xdp_wakeup_us,
            .af_xdp_bind_flags = self.af_xdp_bind_flags,
            .af_xdp_hugepages = self.af_xdp_hugepages,
            .af_xdp_use_need_wakeup = self.af_xdp_use_need_wakeup,
            .af_xdp_tx_kick_threshold = self.af_xdp_tx_kick_threshold,
            .zero_copy = self.zero_copy,
            .af_xdp_sim = self.af_xdp_sim,
            .af_xdp_disable_checksum = self.af_xdp_disable_checksum,
            .af_xdp_software_rss = self.af_xdp_software_rss,
            .iface_ip = self.iface_ip,
            .iface_netmask = self.iface_netmask,
            .iface_mac = self.iface_mac,
            .iface_mtu = self.iface_mtu,
            .iface_gateway = self.iface_gateway,
            .iface_ipv6 = self.iface_ipv6,
        };
    }

    /// 提取结构化工作线程与拓扑调度配置
    pub fn getWorkerConfig(self: Config) WorkerConfig {
        return .{
            .workers = self.workers,
            .processing_workers = self.processing_workers,
            .affinity = self.affinity,
            .worker_mode = self.worker_mode,
            .rx_workers_per_queue = self.rx_workers_per_queue,
            .app_shard_protocol_owner = self.app_shard_protocol_owner,
            .app_shard_count = self.app_shard_count,
            .typed_tx_descriptor = self.typed_tx_descriptor,
            .io_idle_block_us = self.io_idle_block_us,
            .worker_idle_spin_count = self.worker_idle_spin_count,
            .worker_idle_sleep_min_us = self.worker_idle_sleep_min_us,
            .worker_idle_sleep_med_us = self.worker_idle_sleep_med_us,
            .worker_idle_sleep_max_ms = self.worker_idle_sleep_max_ms,
            .pressure_aware_rebalance = self.pressure_aware_rebalance,
            .pressure_aware_production_enable = self.pressure_aware_production_enable,
            .pressure_aware_health_window_ms = self.pressure_aware_health_window_ms,
        };
    }

    /// 获取当前生效的硬件/驱动物理队列数量（按 backend 自动适配）
    pub fn effectiveQueueCount(self: Config) u32 {
        return switch (self.backend) {
            .tap => 1,
            .dpdk => if (self.dpdk_queue_count > 0) self.dpdk_queue_count else 1,
            else => self.af_xdp_queue_count,
        };
    }

    /// 非 App（IO + processing）worker shard 数，与 `bootstrap.getOrInit`
    /// 的 `max(workers, queue_count)` 分配一致。App shard 投影必须以它为
    /// 基数，否则 `workers > queue_count` 时会退回 IO worker 区间。
    pub fn ioWorkerShardCount(self: Config) u16 {
        const queue_count: u16 = @intCast(@min(self.effectiveQueueCount(), @as(u32, std.math.maxInt(u16))));
        return @max(@max(self.workers, queue_count), 1);
    }

    /// 提取结构化跨进程 IPC 配置
    pub fn getIpcConfig(self: Config) IpcConfig {
        return .{
            .mgmt_path = self.mgmt_path,
            .proc_path = self.proc_path,
            .max_events = self.max_events,
            .max_pending_tx = self.max_pending_tx,
            .default_ring_capacity = self.default_ring_capacity,
            .max_rx_frames_per_conn = self.max_rx_frames_per_conn,
            .max_tcp_conn = self.max_tcp_conn,
            .max_pending_accepts = self.max_pending_accepts,
            .max_udp_sessions = self.max_udp_sessions,
            .deferred_backlog_capacity = self.deferred_backlog_capacity,
        };
    }

    /// 提取结构化可观测性配置
    pub fn getObservabilityConfig(self: Config) ObservabilityConfig {
        return .{
            .debug = self.debug,
            .pcap = self.pcap,
            .diag_path = self.diag_path,
            .fail_fast = self.fail_fast,
            .prometheus_enabled = self.prometheus_enabled,
            .prometheus_bind = self.prometheus_bind,
            .prometheus_port = self.prometheus_port,
        };
    }
};
