//! zlstack 配置系统
//! 支持通过 TOML 文件和环境变量（ZLSTACK_* 前缀）两种方式加载配置
//! 包含后端选择、网络接口、AF_XDP/DPDK 参数、ZLink 协议引擎等所有运行时参数

const std = @import("std");

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;
const build_options = @import("build_options");
const builtin = @import("builtin");
pub const GLOBAL_BATCH_SIZE = build_options.batch_size;

const config_types = @import("config_types.zig");
pub const DEFAULT_MGMT_PATH = config_types.DEFAULT_MGMT_PATH;
pub const DEFAULT_IPC_PATH = config_types.DEFAULT_IPC_PATH;
pub const DEFAULT_PROC_PATH = config_types.DEFAULT_PROC_PATH;
/// 每个 AppIoLane 的 RX 描述符 lane / TX mailbox 容量（2 的幂）。
/// 二者都是瞬时有界队列（消费者是 App worker），65536 意味着每 lane
/// 固定占用 ~7.3MB；16384 已能吸收毫秒级突发，同时把内存降为 1/4。
/// 注意：调大只能缓解突发丢包，不提升稳态吞吐。
pub const LANE_CAPACITY: usize = 16384;
/// 每个 AppIoLane 的 lease 表槽位（2 的幂）。每槽 ~288B，32768 槽 ~9.4MB。
/// 该表按 buffer_id 开放寻址，容纳的是“在途 RX buffer”而非连接数。
pub const LEASE_TABLE_CAPACITY: usize = 32768;
/// 每个 AppIoLane 的 pending RX handoff ledger 槽位（2 的幂）。
pub const RX_HANDOFF_LEDGER_CAPACITY: usize = 8192;
/// 每个 AppIoLane 的 detached TX 槽位（2 的幂）。
pub const DETACHED_TX_CAPACITY: usize = 8192;
/// 每个 AppIoLane 的 RX owner command 邮箱槽位（2 的幂）。
pub const RX_OWNER_COMMAND_CAPACITY: usize = 8192;
/// 支持的最大 App 数（与 UDS 层 `state.MAX_APPS` 同一真值）。
pub const max_apps_limit: u16 = 16;

/// 将 `max_apps` 约束到可用区间：至少 1 个应用 shard，最多 `max_apps_limit`。
pub fn clampMaxApps(raw: u16) u16 {
    return @min(@max(raw, 1), max_apps_limit);
}

pub const backend_config = @import("config/backend_config.zig");
pub const BackendKind = backend_config.BackendKind;
pub const QueueConfig = backend_config.QueueConfig;
pub const BackendConfig = backend_config.BackendConfig;

pub const worker_config = @import("config/worker_config.zig");
pub const AffinityMode = worker_config.AffinityMode;
pub const WorkerMode = worker_config.WorkerMode;
pub const WorkerConfig = worker_config.WorkerConfig;

pub const ipc_config = @import("config/ipc_config.zig");
pub const IpcConfig = ipc_config.IpcConfig;

pub const obs_config = @import("config/obs_config.zig");
pub const ObservabilityConfig = obs_config.ObservabilityConfig;

pub const CongestionControlAlgo = config_types.CongestionControlAlgo;
pub const ZcPolicy = config_types.ZcPolicy;
pub const TxZeroCopyMode = config_types.TxZeroCopyMode;
pub const QuicNewConnPlacement = config_types.QuicNewConnPlacement;
pub const AppConfig = config_types.AppConfig;
pub const DnsServer = config_types.DnsServer;
pub const DnsConfig = config_types.DnsConfig;
pub const Config = config_types.Config;

// 全局配置实例
pub var global: Config = .{};

/// 冻结全局配置：在 runtime init 完成后调用
/// 冻结后，热路径字段（workers, backend, af_xdp_queue_count 等）不可再修改
/// 运行时可变字段（max_tcp_conn, tcp_msl_ms）通过 rt_* 原子字段修改
pub fn freeze() void {
    global.frozen.store(true, .release);
}

/// 断言配置尚未冻结（用于 init 阶段的写操作）
pub fn assertNotFrozen() void {
    if (global.frozen.load(.acquire)) {
        // panic-proof：写入冻结的全局变量属于编程错误；运行时修改使用 rt_* 原子操作。
        @panic("config: attempted to modify frozen global config (use rt_* atomic fields for runtime mutations)");
    }
}

/// 运行时安全地读取 max_tcp_conn（原子操作）
pub fn rtMaxTcpConn() u32 {
    return global.rt_max_tcp_conn.load(.acquire);
}

/// 运行时安全地写入 max_tcp_conn（仅允许缩小）
pub fn rtSetMaxTcpConn(v: u32) u32 {
    const current = global.rt_max_tcp_conn.load(.acquire);
    if (v < current) {
        global.rt_max_tcp_conn.store(v, .release);
        return v;
    }
    return current;
}

/// 运行时安全地读取 tcp_msl_ms（原子操作）
pub fn rtTcpMslMs() u32 {
    return global.rt_tcp_msl_ms.load(.acquire);
}

/// 运行时安全地写入 tcp_msl_ms
pub fn rtSetTcpMslMs(v: u32) void {
    global.rt_tcp_msl_ms.store(v, .release);
}

pub fn rtStatsSampleIntervalMs() u32 {
    return global.rt_stats_sample_interval_ms.load(.acquire);
}
pub fn rtSetStatsSampleIntervalMs(v: u32) bool {
    if (v < 10 or v > 60_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_stats_sample_interval_ms.store(v, .release);
    return true;
}
pub fn rtStatsIdleSleepUs() u32 {
    return global.rt_stats_idle_sleep_us.load(.acquire);
}
pub fn rtSetStatsIdleSleepUs(v: u32) bool {
    if (v < 100 or v > 1_000_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_stats_idle_sleep_us.store(v, .release);
    return true;
}
pub fn rtHeapTrimIntervalMs() u32 {
    return global.rt_heap_trim_interval_ms.load(.acquire);
}
pub fn rtSetHeapTrimIntervalMs(v: u32) bool {
    if (v < 100 or v > 600_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_heap_trim_interval_ms.store(v, .release);
    return true;
}
pub fn rtFlowCtrlEnabled() bool {
    return global.rt_flow_ctrl_enabled.load(.acquire) != 0;
}
pub fn rtSetFlowCtrlEnabled(v: bool) void {
    global.rt_flow_ctrl_enabled.store(if (v) 1 else 0, .release);
}
pub fn rtFlowCtrlSampleIntervalMs() u32 {
    return global.rt_flow_ctrl_sample_interval_ms.load(.acquire);
}
pub fn rtSetFlowCtrlSampleIntervalMs(v: u32) bool {
    if (v < 1 or v > 10_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_flow_ctrl_sample_interval_ms.store(v, .release);
    return true;
}
pub fn rtReclaimGcBudget() u32 {
    return global.rt_reclaim_gc_budget.load(.acquire);
}
pub fn rtSetReclaimGcBudget(v: u32) bool {
    if (v < 1 or v > 65_536) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_reclaim_gc_budget.store(v, .release);
    return true;
}
pub fn rtReclaimGcScanLimit() u32 {
    return global.rt_reclaim_gc_scan_limit.load(.acquire);
}
pub fn rtSetReclaimGcScanLimit(v: u32) bool {
    if (v < 1 or v > 1_000_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_reclaim_gc_scan_limit.store(v, .release);
    return true;
}
pub fn rtReclaimTerminalTimeoutMs() u32 {
    return global.rt_reclaim_terminal_timeout_ms.load(.acquire);
}
pub fn rtSetReclaimTerminalTimeoutMs(v: u32) bool {
    if (v < 10 or v > 600_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_reclaim_terminal_timeout_ms.store(v, .release);
    return true;
}
pub fn rtReclaimClosedForceTimeoutMs() u32 {
    return global.rt_reclaim_closed_force_timeout_ms.load(.acquire);
}
pub fn rtSetReclaimClosedForceTimeoutMs(v: u32) bool {
    if (v < 10 or v > 600_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_reclaim_closed_force_timeout_ms.store(v, .release);
    return true;
}
pub fn rtTimeWaitReclaimTimeoutMs() u32 {
    return global.rt_time_wait_reclaim_timeout_ms.load(.acquire);
}
pub fn rtSetTimeWaitReclaimTimeoutMs(v: u32) bool {
    if (v < 10 or v > 600_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_time_wait_reclaim_timeout_ms.store(v, .release);
    return true;
}
pub fn rtIngressPressureIdleMs() u32 {
    return global.rt_ingress_pressure_idle_ms.load(.acquire);
}
pub fn rtSetIngressPressureIdleMs(v: u32) bool {
    if (v < 10 or v > 600_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_ingress_pressure_idle_ms.store(v, .release);
    return true;
}
pub fn rtIngressPressureExpireBudget() u32 {
    return global.rt_ingress_pressure_expire_budget.load(.acquire);
}
pub fn rtSetIngressPressureExpireBudget(v: u32) bool {
    if (v < 1 or v > 65_536) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_ingress_pressure_expire_budget.store(v, .release);
    return true;
}
pub fn rtCidRouteIdleMs() u32 {
    return global.rt_cid_route_idle_ms.load(.acquire);
}
pub fn rtSetCidRouteIdleMs(v: u32) bool {
    if (v < 10 or v > 600_000) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_cid_route_idle_ms.store(v, .release);
    return true;
}
pub fn rtCidRouteExpireBudget() u32 {
    return global.rt_cid_route_expire_budget.load(.acquire);
}
pub fn rtSetCidRouteExpireBudget(v: u32) bool {
    if (v < 1 or v > 65_536) return false; // allow-hardcoded: mgmt sysctl 合法范围
    global.rt_cid_route_expire_budget.store(v, .release);
    return true;
}

// 解析布尔值字符串（1/true/yes 为真，0/false/no 为假）
pub fn parseBool(v: []const u8, default: bool) bool {
    if (std.mem.eql(u8, v, "1") or std.ascii.eqlIgnoreCase(v, "true") or std.ascii.eqlIgnoreCase(v, "yes")) return true;
    if (std.mem.eql(u8, v, "0") or std.ascii.eqlIgnoreCase(v, "false") or std.ascii.eqlIgnoreCase(v, "no")) return false;
    return default;
}

pub fn parseUnsignedOrDefault(v: []const u8, default: u32) u32 {
    return std.fmt.parseUnsigned(u32, v, 10) catch default;
}

// 获取环境变量值（返回切片或 null）
pub fn getEnv(name: [:0]const u8) ?[]const u8 {
    const p = std.c.getenv(name) orelse return null;
    return std.mem.span(p);
}

// TOML 配置文件根结构（映射 [global]、[network]、[mem]、[af_xdp]、[dpdk]、[zlink] 等节）
pub const TomlConfig = struct {
    dns: ?Dns = null,
    global: ?Global = null,
    network: ?Network = null,
    mem: ?Mem = null,
    af_xdp: ?AfXdp = null,
    dpdk: ?Dpdk = null,
    zlink: ?Zlink = null,
    ipc: ?Ipc = null,
    // 历史配置分组：`[debug]` 承载 debug/pcap/Prometheus 开关。
    // 该节长期未被 TomlConfig 声明，键值被静默丢弃；现显式承接。
    debug: ?Debug = null,
    queues: ?[]const QueueConfig = null,
    apps: ?[]const AppConfig = null,

    pub const Dns = struct {
        servers: ?[]const []const u8 = null,
        timeout_ms: ?u32 = null,
        attempts: ?u8 = null,
    };

    pub const Global = struct {
        enabled: ?bool = null,
        workers: ?u16 = null,
        max_apps: ?u16 = null,
        batch_size: ?u32 = null,
        debug: ?bool = null,
        pcap: ?bool = null,
        backend: ?[]const u8 = null,
        diag_path: ?[]const u8 = null,
        af_xdp_fail_reason_path: ?[]const u8 = null,
        fail_fast: ?bool = null,
        prometheus_enabled: ?bool = null,
        prometheus_bind: ?[]const u8 = null,
        prometheus_port: ?u16 = null,
        zero_copy: ?bool = null,
        typed_rx_zero_copy: ?bool = null,
        tx_zero_copy_mode: ?[]const u8 = null,
        lend_high_watermark: ?u32 = null,
        lend_low_watermark: ?u32 = null,
        affinity: ?[]const u8 = null,
        worker_mode: ?[]const u8 = null,
        rx_workers_per_queue: ?u16 = null,
        rx_spsc: ?bool = null,
        rx_spsc_capacity: ?usize = null,
        rx_ingress_deferred_capacity: ?usize = null,
        deferred_backlog_capacity: ?usize = null,
        flow_table_capacity: ?usize = null,
        app_tx_mailbox_capacity: ?usize = null,
        lent_tx_mailbox_capacity: ?usize = null,
        listener_table_capacity: ?usize = null,
        app_shard_protocol_owner: ?bool = null,
        app_shard_count: ?u16 = null,
        quic_dcid_len: ?u8 = null,
        quic_new_conn_placement: ?[]const u8 = null,
        typed_tx_descriptor: ?bool = null,
        processing_workers: ?u16 = null,
        pressure_aware_rebalance: ?bool = null,
        pressure_aware_production_enable: ?bool = null,
        pressure_aware_health_window_ms: ?u32 = null,
        app_descriptor_output: ?bool = null,
        mgmt_path: ?[]const u8 = null,
        ipc_path: ?[]const u8 = null,
        proc_path: ?[]const u8 = null,
        tx_flush_poll_interval: ?u32 = null,
        completion_poll_interval: ?u32 = null,
        rx_poll_budget: ?u32 = null,
        rx_route_budget: ?u32 = null,
        protocol_ingest_budget: ?u32 = null,
        engine_event_budget: ?u32 = null,
        timer_budget: ?u32 = null,
        shm_delivery_budget: ?u32 = null,
        tx_submit_budget: ?u32 = null,
        reclaim_budget: ?u32 = null,
        advance_time_budget_us: ?u32 = null,
        reclaim_full_interval_ms: ?u32 = null,
        reclaim_micro_interval_ms: ?u32 = null,
        reclaim_micro_budget: ?u32 = null,
        reclaim_full_budget: ?u32 = null,
        reclaim_gc_budget: ?u32 = null,
        reclaim_gc_scan_limit: ?u32 = null,
        reclaim_terminal_timeout_ms: ?u32 = null,
        reclaim_closed_force_timeout_ms: ?u32 = null,
        reclaim_stale_conn_timeout_ms: ?u32 = null,
        protocol_reclaim_terminal_drain_ms: ?u32 = null,
        protocol_reclaim_stale_timeout_ms: ?u32 = null,
        ingress_flow_expire_interval_ms: ?u32 = null,
        ingress_flow_idle_ms: ?u32 = null,
        ingress_flow_expire_budget: ?u32 = null,
        ingress_pressure_idle_ms: ?u32 = null,
        ingress_pressure_expire_budget: ?u32 = null,
        cid_route_idle_ms: ?u32 = null,
        cid_route_expire_budget: ?u32 = null,
        app_rx_drain_max_passes: ?u32 = null,
        app_rx_drain_budget_us: ?u32 = null,
        udp_arp_retry_interval_ms: ?u32 = null,
        udp_arp_retry_timeout_ms: ?u32 = null,
        arp_probe_timeout_ms: ?u32 = null,
        control_plane_tick_us: ?u32 = null,
        stale_runtime_timeout_ms: ?u32 = null,
        heap_trim_interval_ms: ?u32 = null,
        io_idle_deep_block_ms: ?u32 = null,
        io_idle_poll_timeout_s: ?u32 = null,
        io_idle_deep_poll_timeout_s: ?u32 = null,
        io_cleanup_interval_ms: ?u32 = null,
        processing_cleanup_interval_ms: ?u32 = null,
        processing_idle_sleep_us: ?u32 = null,
        xsk_health_check_interval_calls: ?u32 = null,
        mgmt_export_interval_ms: ?u32 = null,
        mgmt_poll_timeout_ms: ?u32 = null,
        mgmt_idle_sleep_ms: ?u32 = null,
        uds_umem_ready_timeout_ms: ?u32 = null,
        app_ingress_queue_capacity: ?u32 = null,
        app_aux_queue_capacity: ?u32 = null,
        udp_close_gate_timeout_ms: ?u32 = null,
        protocol_command_wait_us: ?u32 = null,
        worker_backoff_cap_us: ?u32 = null,
        data_plane_ready_timeout_ms: ?u32 = null,
        data_plane_ready_short_timeout_ms: ?u32 = null,
        af_xdp_init_retry_cooldown_ms: ?u32 = null,
        uds_control_poll_timeout_ms: ?u32 = null,
        uds_retry_timer_interval_ms: ?u32 = null,
        completion_scan_budget: ?u32 = null,
        delivery_retry_sleep_us: ?u32 = null,
        delivery_idle_sleep_us: ?u32 = null,
        time_wait_reclaim_timeout_ms: ?u32 = null,
        shutdown_tx_drain_budget_ms: ?u32 = null,
        protocol_reclaim_budget_cap: ?u32 = null,
        deferred_event_capacity: ?u32 = null,
        stats_sample_interval_ms: ?u32 = null,
        stats_idle_sleep_us: ?u32 = null,
        tx_kick_interval_us_cap: ?u32 = null,
        app_owned_packet_max_bytes: ?u32 = null,
        adaptive_batching: ?bool = null,
        adaptive_min_budget: ?u32 = null,
        adaptive_max_budget: ?u32 = null,
        adaptive_ewma_alpha: ?f32 = null,
        max_listeners: ?u32 = null,
        io_idle_block_us: ?u64 = null,
        worker_idle_spin_count: ?u32 = null,
        worker_idle_sleep_min_us: ?u32 = null,
        worker_idle_sleep_med_us: ?u32 = null,
        worker_idle_sleep_max_ms: ?u32 = null,
        idle_streak_threshold: ?u32 = null,
        idle_sleep_min_us: ?u32 = null,
        idle_sleep_med_us: ?u32 = null,
        idle_sleep_max_ms: ?u32 = null,
    };
    pub const Network = struct {
        backend: ?[]const u8 = null,
        ip: ?[]const u8 = null,
        netmask: ?[]const u8 = null,
        mac: ?[]const u8 = null,
        interface: ?[]const u8 = null,
        mtu: ?u16 = null,
        gateway: ?[]const u8 = null,
        ipv6: ?[]const u8 = null,
    };
    pub const Mem = struct {
        umem_size_mb: ?usize = null,
        zero_copy: ?bool = null,
        typed_rx_zero_copy: ?bool = null,
        packet_headroom: ?u16 = null,
    };
    pub const AfXdp = struct {
        queue: ?u32 = null,
        queue_count: ?u32 = null,
        rx_entries: ?u32 = null,
        tx_entries: ?u32 = null,
        fill_entries: ?u32 = null,
        comp_entries: ?u32 = null,
        umem_headroom: ?u32 = null,
        wakeup_us: ?u32 = null,
        bind_flags: ?u16 = null,
        hugepages: ?bool = null,
        use_need_wakeup: ?bool = null,
        tx_kick_threshold: ?u32 = null,
        fake_xsk: ?bool = null,
        pin_cores: ?bool = null,
        xskmap_pin: ?[]const u8 = null,
        portsmap_pin: ?[]const u8 = null,
        port_owners_pin: ?[]const u8 = null,
        config_pin: ?[]const u8 = null,
        enable_af_xdp: ?bool = null,
        sim: ?bool = null,
        disable_checksum: ?bool = null,
        umem_bytes: ?usize = null,
        software_rss: ?bool = null,
        lend_chunks: ?u32 = null,
        zc_policy: ?[]const u8 = null,
    };
    pub const Dpdk = struct {
        port: ?[]const u8 = null,
        interface: ?[]const u8 = null,
        queue_count: ?u32 = null,
        mempool_size: ?u32 = null,
        use_hugepages: ?bool = null,
        auto_detect: ?bool = null,
        use_vdev: ?bool = null,
        vdev_type: ?[]const u8 = null,
    };
    pub const Zlink = struct {
        max_tcp_conn: ?u32 = null,
        max_pending_accepts: ?u32 = null,
        max_udp_sessions: ?u32 = null,
        max_listeners: ?u32 = null,
        max_rx_frames_per_conn: ?u32 = null,
        default_ring_capacity: ?u32 = null,
        batch_size: ?u32 = null,
        worker_budget: ?u32 = null,
        ooo_mode: ?[]const u8 = null,
        offload_rx_checksum: ?bool = null,
        offload_tx_ip_checksum: ?bool = null,
        offload_tx_tcp_checksum: ?bool = null,
        offload_tx_udp_checksum: ?bool = null,
        offload_tx_tso: ?bool = null,
        offload_rx_gro: ?bool = null,
        tcp_msl_ms: ?u32 = null,
        tcp_tw_reuse: ?bool = null,
        tcp_init_rto_ms: ?u32 = null,
        arp_cache_timeout_ms: ?u32 = null,
        ndp_cache_timeout_ms: ?u32 = null,
        tcp_persist_interval_ms: ?u32 = null,
        tcp_congestion_control: ?[]const u8 = null,
        tcp_init_cwnd_segments: ?u32 = null,
        tcp_rcv_wscale: ?u8 = null,
        tcp_enable_sack: ?bool = null,
        tcp_enable_nagle: ?bool = null,
        tcp_enable_delayed_ack: ?bool = null,
        tcp_max_retrans: ?u8 = null,
        tcp_default_ctrl_window: ?u16 = null,
        tcp_max_rx_window_bytes: ?u32 = null,
        tcp_rx_fastpath_enabled: ?bool = null,
        tcp_tx_inline_payload_cap: ?u16 = null,
        tcp_icmp_rate_window_frames: ?u32 = null,
        tcp_icmp_rate_budget_frames: ?u32 = null,
        dos_max_syn_per_sec: ?u32 = null,
        dos_max_udp_per_sec: ?u32 = null,
        dos_max_icmp_per_sec: ?u32 = null,
        dos_max_half_open_connections: ?u32 = null,
        dos_max_connections_per_ip: ?u32 = null,
        dos_enable_syn_cookie: ?bool = null,
        dos_enable_udp_limit: ?bool = null,
        dos_enable_icmp_limit: ?bool = null,
        flow_ctrl_sample_interval_ms: ?u32 = null,
        flow_ctrl_enabled: ?bool = null,
        single_threaded: ?bool = null,
        pool_size_2048: ?u32 = null,
        pool_size_512: ?u32 = null,
        pool_size_256: ?u32 = null,
        packet_headroom: ?u16 = null,
        max_arp_entries: ?u32 = null,
        max_ndp_entries: ?u32 = null,
        ipv4_reassembly_max: ?usize = null,
        ipv4_reassembly_timeout_ms: ?u64 = null,
        ipv6_reassembly_max: ?usize = null,
        ipv6_reassembly_timeout_ms: ?u64 = null,
        tcp_syn_cookie_slot_sec: ?u64 = null,
        tcp_syn_cookie_accepted_slots: ?u32 = null,
        timer_capacity: ?u32 = null,
        max_events: ?u32 = null,
        max_pending_tx: ?u32 = null,
        tx_flush_poll_interval: ?u32 = null,
        completion_poll_interval: ?u32 = null,
        so_reuseport: ?bool = null,
    };
    pub const Debug = struct {
        debug: ?bool = null,
        pcap: ?bool = null,
        prometheus_enabled: ?bool = null,
        prometheus_bind: ?[]const u8 = null,
        prometheus_port: ?u16 = null,
    };
    pub const Ipc = struct {
        mgmt_path: ?[]const u8 = null,
        ipc_path: ?[]const u8 = null,
        proc_path: ?[]const u8 = null,
        max_events: ?u32 = null,
        max_pending_tx: ?u32 = null,
        default_ring_capacity: ?u32 = null,
        max_rx_frames_per_conn: ?u32 = null,
        max_tcp_conn: ?u32 = null,
        max_pending_accepts: ?u32 = null,
        max_udp_sessions: ?u32 = null,
        deferred_backlog_capacity: ?usize = null,
    };
};

const toml = @import("toml");
const toml_validate = @import("config/toml_validate.zig");

/// 未知 TOML 键校验入口：strict 由 `ZLSTACK_CONFIG_STRICT` 决定，schema 类型与
/// 环境变量读取留在本模块，纯比对逻辑委托给 config/toml_validate.zig。
fn reportUnknownTomlKeys(alloc: std.mem.Allocator, data: []const u8) !void {
    const strict = if (getEnv("ZLSTACK_CONFIG_STRICT")) |raw|
        std.mem.eql(u8, raw, "1") or std.ascii.eqlIgnoreCase(raw, "true")
    else
        false;
    try toml_validate.reportUnknownKeys(alloc, data, TomlConfig, strict);
}

// 解析 TOML 配置数据并更新 Config 实例
pub fn parseToml(alloc: std.mem.Allocator, data: []const u8, cfg: *Config) !void {
    try reportUnknownTomlKeys(alloc, data);

    var parser = toml.Parser(TomlConfig).init(alloc);
    defer parser.deinit();

    var result = parser.parseString(data) catch |err| {
        std.log.err("TOML syntax error: {}", .{err});
        return err;
    };
    defer result.deinit();

    const root = result.value;

    if (root.dns) |dns| cfg.dns = try parseDnsConfig(dns);

    // 先应用 `[debug]`，再应用 `[global]`：历史上只有 `[global]` 生效，
    // 保持其优先级可避免旧配置因新增 `[debug]` 承接而改变行为。
    if (root.debug) |d| applyTomlDebug(alloc, cfg, d);

    if (root.global) |g| applyTomlGlobal(alloc, cfg, g);

    if (root.network) |n| applyTomlNetwork(alloc, cfg, n);

    if (root.mem) |m| applyTomlMemory(cfg, m);

    if (root.af_xdp) |x| applyTomlAfXdp(alloc, cfg, x);

    if (root.dpdk) |d| applyTomlDpdk(alloc, cfg, d);

    if (root.zlink) |z| applyTomlZlink(cfg, z);

    if (root.ipc) |ipc| applyTomlIpc(alloc, cfg, ipc);

    if (root.queues) |qs| {
        var new_queues = alloc.alloc(QueueConfig, qs.len) catch |err| {
            std.log.err("config: failed to allocate queues: {}", .{err});
            return;
        };
        for (qs, 0..) |q, i| {
            new_queues[i] = q;
        }
        cfg.queues = new_queues;
    }

    if (root.apps) |apps_cfg| {
        var new_apps = alloc.alloc(AppConfig, apps_cfg.len) catch |err| {
            std.log.err("config: failed to allocate apps: {}", .{err});
            return;
        };
        for (apps_cfg, 0..) |a, i| {
            new_apps[i] = .{
                .app_id = alloc.dupe(u8, a.app_id) catch |err| blk: {
                    std.log.warn("config: failed to duplicate app_id: {}", .{err});
                    break :blk "";
                },
                .mempool_quota = a.mempool_quota,
            };
        }
        cfg.apps = new_apps;
    }
}
fn parseDnsConfig(input: TomlConfig.Dns) !DnsConfig {
    var result: DnsConfig = .{};
    if (input.timeout_ms) |value| {
        if (value < 100 or value > 5000) return error.InvalidDnsConfig;
        result.timeout_ms = value;
    }
    if (input.attempts) |value| {
        if (value == 0 or value > 3) return error.InvalidDnsConfig;
        result.attempts = value;
    }
    if (input.servers) |servers| {
        if (servers.len > result.servers.len) return error.InvalidDnsConfig;
        for (servers, 0..) |server, i| {
            const separator = std.mem.lastIndexOfScalar(u8, server, ':') orelse return error.InvalidDnsConfig;
            const address = std.Io.net.Ip4Address.parse(server[0..separator], 0) catch return error.InvalidDnsConfig;
            const port = std.fmt.parseUnsigned(u16, server[separator + 1 ..], 10) catch return error.InvalidDnsConfig;
            const bytes = address.bytes;
            if (port == 0 or bytes[0] == 0 or bytes[0] == 127 or bytes[0] >= 224) return error.InvalidDnsConfig;
            result.servers[i] = .{ .ipv4 = bytes, .port = port };
        }
        result.server_count = @intCast(servers.len);
    }
    return result;
}

/// 由 parseToml 抽取：应用 [debug] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlDebug(alloc: std.mem.Allocator, cfg: *Config, d: anytype) void {
    if (d.debug) |v| cfg.debug = v;
    if (d.pcap) |v| cfg.pcap = v;
    if (d.prometheus_enabled) |v| cfg.prometheus_enabled = v;
    if (d.prometheus_bind) |v| cfg.prometheus_bind = alloc.dupe(u8, v) catch cfg.prometheus_bind;
    if (d.prometheus_port) |v| cfg.prometheus_port = v;
}

/// 由 parseToml 抽取：应用 [global] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlGlobal(alloc: std.mem.Allocator, cfg: *Config, g: anytype) void {
    if (g.batch_size) |v| cfg.batch_size = v;
    if (g.enabled) |v| cfg.enabled = v;
    if (g.workers) |v| cfg.workers = v;
    if (g.max_apps) |v| cfg.max_apps = clampMaxApps(v);
    if (g.debug) |v| cfg.debug = v;
    if (g.pcap) |v| cfg.pcap = v;
    if (g.diag_path) |v| cfg.diag_path = alloc.dupe(u8, v) catch cfg.diag_path;
    if (g.af_xdp_fail_reason_path) |v| cfg.af_xdp_fail_reason_path = alloc.dupe(u8, v) catch cfg.af_xdp_fail_reason_path;
    if (g.fail_fast) |v| cfg.fail_fast = v;
    if (g.prometheus_enabled) |v| cfg.prometheus_enabled = v;
    if (g.prometheus_bind) |v| cfg.prometheus_bind = alloc.dupe(u8, v) catch cfg.prometheus_bind;
    if (g.prometheus_port) |v| cfg.prometheus_port = v;
    if (g.zero_copy) |v| cfg.zero_copy = v;
    if (g.typed_rx_zero_copy) |v| cfg.typed_rx_zero_copy = v;
    if (g.tx_zero_copy_mode) |v| {
        if (std.ascii.eqlIgnoreCase(v, "auto")) cfg.tx_zero_copy_mode = .auto;
        if (std.ascii.eqlIgnoreCase(v, "forced_off")) cfg.tx_zero_copy_mode = .forced_off;
    }
    if (g.lend_high_watermark) |v| cfg.lend_high_watermark = v;
    if (g.lend_low_watermark) |v| cfg.lend_low_watermark = v;
    if (g.rx_workers_per_queue) |v| cfg.rx_workers_per_queue = v;
    if (g.rx_spsc) |v| cfg.rx_spsc = v;
    if (g.rx_spsc_capacity) |v| cfg.rx_spsc_capacity = v;
    if (g.rx_ingress_deferred_capacity) |v| cfg.rx_ingress_deferred_capacity = v;
    if (g.deferred_backlog_capacity) |v| cfg.deferred_backlog_capacity = v;
    if (g.flow_table_capacity) |v| cfg.flow_table_capacity = v;
    if (g.app_tx_mailbox_capacity) |v| cfg.app_tx_mailbox_capacity = v;
    if (g.lent_tx_mailbox_capacity) |v| cfg.lent_tx_mailbox_capacity = v;
    if (g.listener_table_capacity) |v| cfg.listener_table_capacity = v;
    if (g.app_shard_protocol_owner) |v| cfg.app_shard_protocol_owner = v;
    if (g.app_shard_count) |v| cfg.app_shard_count = v;
    if (g.quic_dcid_len) |v| cfg.quic_dcid_len = v;
    if (g.quic_new_conn_placement) |v| {
        if (std.ascii.eqlIgnoreCase(v, "flow_hash")) {
            cfg.quic_new_conn_placement = .flow_hash;
        } else if (std.ascii.eqlIgnoreCase(v, "round_robin")) {
            cfg.quic_new_conn_placement = .round_robin;
        } else if (std.ascii.eqlIgnoreCase(v, "least_loaded")) {
            cfg.quic_new_conn_placement = .least_loaded;
        } else {
            std.log.warn("[config] invalid quic_new_conn_placement='{s}', fallback to flow_hash", .{v});
        }
    }
    if (g.typed_tx_descriptor) |v| cfg.typed_tx_descriptor = v;
    if (g.processing_workers) |v| cfg.processing_workers = v;
    if (g.pressure_aware_rebalance) |v| cfg.pressure_aware_rebalance = v;
    if (g.pressure_aware_production_enable) |v| cfg.pressure_aware_production_enable = v;
    if (g.pressure_aware_health_window_ms) |v| cfg.pressure_aware_health_window_ms = v;
    if (g.app_descriptor_output) |v| cfg.app_descriptor_output = v;
    if (g.mgmt_path) |v| cfg.mgmt_path = alloc.dupe(u8, v) catch cfg.mgmt_path;
    if (g.ipc_path) |v| cfg.ipc_path = alloc.dupe(u8, v) catch cfg.ipc_path;
    if (g.proc_path) |v| cfg.proc_path = alloc.dupe(u8, v) catch cfg.proc_path;
    if (g.tx_flush_poll_interval) |v| cfg.tx_flush_poll_interval = v;
    if (g.completion_poll_interval) |v| cfg.completion_poll_interval = v;
    if (g.rx_poll_budget) |v| cfg.rx_poll_budget = v;
    if (g.rx_route_budget) |v| cfg.rx_route_budget = v;
    if (g.protocol_ingest_budget) |v| cfg.protocol_ingest_budget = v;
    if (g.engine_event_budget) |v| cfg.engine_event_budget = v;
    if (g.timer_budget) |v| cfg.timer_budget = v;
    if (g.shm_delivery_budget) |v| cfg.shm_delivery_budget = v;
    if (g.tx_submit_budget) |v| cfg.tx_submit_budget = v;
    if (g.reclaim_budget) |v| cfg.reclaim_budget = v;
    if (g.advance_time_budget_us) |v| cfg.advance_time_budget_us = v;
    if (g.reclaim_full_interval_ms) |v| cfg.reclaim_full_interval_ms = v;
    if (g.reclaim_micro_interval_ms) |v| cfg.reclaim_micro_interval_ms = v;
    if (g.reclaim_micro_budget) |v| cfg.reclaim_micro_budget = v;
    if (g.reclaim_full_budget) |v| cfg.reclaim_full_budget = v;
    if (g.reclaim_gc_budget) |v| cfg.reclaim_gc_budget = v;
    if (g.reclaim_gc_scan_limit) |v| cfg.reclaim_gc_scan_limit = v;
    if (g.reclaim_terminal_timeout_ms) |v| cfg.reclaim_terminal_timeout_ms = v;
    if (g.reclaim_closed_force_timeout_ms) |v| cfg.reclaim_closed_force_timeout_ms = v;
    if (g.reclaim_stale_conn_timeout_ms) |v| cfg.reclaim_stale_conn_timeout_ms = v;
    if (g.protocol_reclaim_terminal_drain_ms) |v| cfg.protocol_reclaim_terminal_drain_ms = v;
    if (g.protocol_reclaim_stale_timeout_ms) |v| cfg.protocol_reclaim_stale_timeout_ms = v;
    if (g.ingress_flow_expire_interval_ms) |v| cfg.ingress_flow_expire_interval_ms = v;
    if (g.ingress_flow_idle_ms) |v| cfg.ingress_flow_idle_ms = v;
    if (g.ingress_flow_expire_budget) |v| cfg.ingress_flow_expire_budget = v;
    if (g.ingress_pressure_idle_ms) |v| cfg.ingress_pressure_idle_ms = v;
    if (g.ingress_pressure_expire_budget) |v| cfg.ingress_pressure_expire_budget = v;
    if (g.cid_route_idle_ms) |v| cfg.cid_route_idle_ms = v;
    if (g.cid_route_expire_budget) |v| cfg.cid_route_expire_budget = v;
    if (g.app_rx_drain_max_passes) |v| cfg.app_rx_drain_max_passes = v;
    if (g.app_rx_drain_budget_us) |v| cfg.app_rx_drain_budget_us = v;
    if (g.udp_arp_retry_interval_ms) |v| cfg.udp_arp_retry_interval_ms = v;
    if (g.udp_arp_retry_timeout_ms) |v| cfg.udp_arp_retry_timeout_ms = v;
    if (g.arp_probe_timeout_ms) |v| cfg.arp_probe_timeout_ms = v;
    if (g.control_plane_tick_us) |v| cfg.control_plane_tick_us = v;
    if (g.stale_runtime_timeout_ms) |v| cfg.stale_runtime_timeout_ms = v;
    if (g.heap_trim_interval_ms) |v| cfg.heap_trim_interval_ms = v;
    if (g.io_idle_deep_block_ms) |v| cfg.io_idle_deep_block_ms = v;
    if (g.io_idle_poll_timeout_s) |v| cfg.io_idle_poll_timeout_s = v;
    if (g.io_idle_deep_poll_timeout_s) |v| cfg.io_idle_deep_poll_timeout_s = v;
    if (g.io_cleanup_interval_ms) |v| cfg.io_cleanup_interval_ms = v;
    if (g.processing_cleanup_interval_ms) |v| cfg.processing_cleanup_interval_ms = v;
    if (g.processing_idle_sleep_us) |v| cfg.processing_idle_sleep_us = v;
    if (g.xsk_health_check_interval_calls) |v| cfg.xsk_health_check_interval_calls = v;
    if (g.mgmt_export_interval_ms) |v| cfg.mgmt_export_interval_ms = v;
    if (g.mgmt_poll_timeout_ms) |v| cfg.mgmt_poll_timeout_ms = v;
    if (g.mgmt_idle_sleep_ms) |v| cfg.mgmt_idle_sleep_ms = v;
    if (g.uds_umem_ready_timeout_ms) |v| cfg.uds_umem_ready_timeout_ms = v;
    if (g.app_ingress_queue_capacity) |v| cfg.app_ingress_queue_capacity = v;
    if (g.app_aux_queue_capacity) |v| cfg.app_aux_queue_capacity = v;
    if (g.udp_close_gate_timeout_ms) |v| cfg.udp_close_gate_timeout_ms = v;
    if (g.protocol_command_wait_us) |v| cfg.protocol_command_wait_us = v;
    if (g.worker_backoff_cap_us) |v| cfg.worker_backoff_cap_us = v;
    if (g.data_plane_ready_timeout_ms) |v| cfg.data_plane_ready_timeout_ms = v;
    if (g.data_plane_ready_short_timeout_ms) |v| cfg.data_plane_ready_short_timeout_ms = v;
    if (g.af_xdp_init_retry_cooldown_ms) |v| cfg.af_xdp_init_retry_cooldown_ms = v;
    if (g.uds_control_poll_timeout_ms) |v| cfg.uds_control_poll_timeout_ms = v;
    if (g.uds_retry_timer_interval_ms) |v| cfg.uds_retry_timer_interval_ms = v;
    if (g.completion_scan_budget) |v| cfg.completion_scan_budget = v;
    if (g.delivery_retry_sleep_us) |v| cfg.delivery_retry_sleep_us = v;
    if (g.delivery_idle_sleep_us) |v| cfg.delivery_idle_sleep_us = v;
    if (g.time_wait_reclaim_timeout_ms) |v| cfg.time_wait_reclaim_timeout_ms = v;
    if (g.shutdown_tx_drain_budget_ms) |v| cfg.shutdown_tx_drain_budget_ms = v;
    if (g.protocol_reclaim_budget_cap) |v| cfg.protocol_reclaim_budget_cap = v;
    if (g.deferred_event_capacity) |v| cfg.deferred_event_capacity = v;
    if (g.stats_sample_interval_ms) |v| cfg.stats_sample_interval_ms = v;
    if (g.stats_idle_sleep_us) |v| cfg.stats_idle_sleep_us = v;
    if (g.tx_kick_interval_us_cap) |v| cfg.tx_kick_interval_us_cap = v;
    if (g.app_owned_packet_max_bytes) |v| cfg.app_owned_packet_max_bytes = v;
    if (g.adaptive_batching) |v| cfg.adaptive_batching = v;
    if (g.adaptive_min_budget) |v| cfg.adaptive_min_budget = v;
    if (g.adaptive_max_budget) |v| cfg.adaptive_max_budget = v;
    if (g.adaptive_ewma_alpha) |v| cfg.adaptive_ewma_alpha = v;
    if (g.max_listeners) |v| cfg.max_listeners = v;
    if (g.io_idle_block_us) |v| cfg.io_idle_block_us = v;
    if (g.worker_idle_spin_count) |v| cfg.worker_idle_spin_count = v;
    if (g.idle_streak_threshold) |v| cfg.worker_idle_spin_count = v;
    if (g.worker_idle_sleep_min_us) |v| cfg.worker_idle_sleep_min_us = v;
    if (g.idle_sleep_min_us) |v| cfg.worker_idle_sleep_min_us = v;
    if (g.worker_idle_sleep_med_us) |v| cfg.worker_idle_sleep_med_us = v;
    if (g.idle_sleep_med_us) |v| cfg.worker_idle_sleep_med_us = v;
    if (g.worker_idle_sleep_max_ms) |v| cfg.worker_idle_sleep_max_ms = v;
    if (g.idle_sleep_max_ms) |v| cfg.worker_idle_sleep_max_ms = v;

    if (g.backend) |v| {
        if (std.ascii.eqlIgnoreCase(v, "tap")) cfg.backend = .tap;
        if (std.ascii.eqlIgnoreCase(v, "af_xdp")) cfg.backend = .af_xdp;
        if (std.ascii.eqlIgnoreCase(v, "dpdk")) cfg.backend = .dpdk;
    }
    if (g.affinity) |v| {
        if (std.ascii.eqlIgnoreCase(v, "none")) cfg.affinity = .none;
        if (std.ascii.eqlIgnoreCase(v, "flow_hash")) cfg.affinity = .flow_hash;
        if (std.ascii.eqlIgnoreCase(v, "core_local")) cfg.affinity = .core_local;
    }
    if (g.worker_mode) |v| {
        if (std.ascii.eqlIgnoreCase(v, "one_to_one")) cfg.worker_mode = .one_to_one;
        if (std.ascii.eqlIgnoreCase(v, "many_to_many")) cfg.worker_mode = .many_to_many;
        if (std.ascii.eqlIgnoreCase(v, "adaptive")) cfg.worker_mode = .adaptive;
    }
}

/// 由 parseToml 抽取：应用 [network] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlNetwork(alloc: std.mem.Allocator, cfg: *Config, n: anytype) void {
    if (n.backend) |v| {
        if (std.ascii.eqlIgnoreCase(v, "tap")) cfg.backend = .tap;
        if (std.ascii.eqlIgnoreCase(v, "af_xdp")) cfg.backend = .af_xdp;
        if (std.ascii.eqlIgnoreCase(v, "dpdk")) cfg.backend = .dpdk;
    }
    if (n.ip) |v| {
        cfg.iface_ip = alloc.dupe(u8, v) catch cfg.iface_ip;
        cfg.explicit_iface_ip = true;
    }
    if (n.netmask) |v| {
        cfg.iface_netmask = alloc.dupe(u8, v) catch cfg.iface_netmask;
        cfg.explicit_iface_netmask = true;
    }
    if (n.mac) |v| {
        cfg.iface_mac = alloc.dupe(u8, v) catch cfg.iface_mac;
        cfg.explicit_iface_mac = true;
    }
    if (n.interface) |v| {
        cfg.af_xdp_iface = if (v.len == 0) null else alloc.dupe(u8, v) catch cfg.af_xdp_iface;
        cfg.dpdk_interface = if (v.len == 0) null else alloc.dupe(u8, v) catch cfg.dpdk_interface;
    }
    if (n.mtu) |v| {
        cfg.iface_mtu = v;
        cfg.explicit_iface_mtu = true;
    }
    if (n.gateway) |v| {
        cfg.iface_gateway = alloc.dupe(u8, v) catch cfg.iface_gateway;
        cfg.explicit_iface_gateway = true;
    }
    if (n.ipv6) |v| {
        cfg.iface_ipv6 = alloc.dupe(u8, v) catch cfg.iface_ipv6;
    }
}

/// 由 parseToml 抽取：应用 [mem] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlMemory(cfg: *Config, m: anytype) void {
    if (m.umem_size_mb) |v| cfg.af_xdp_umem_bytes = v * 1024 * 1024;
    if (m.zero_copy) |v| cfg.zero_copy = v;
    if (m.typed_rx_zero_copy) |v| cfg.typed_rx_zero_copy = v;
    if (m.packet_headroom) |v| cfg.packet_headroom = v;
}

/// 由 parseToml 抽取：应用 [af_xdp] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlAfXdp(alloc: std.mem.Allocator, cfg: *Config, x: anytype) void {
    if (x.queue) |v| cfg.af_xdp_queue = v;
    if (x.queue_count) |v| cfg.af_xdp_queue_count = v;
    if (x.rx_entries) |v| cfg.af_xdp_rx_entries = v;
    if (x.tx_entries) |v| cfg.af_xdp_tx_entries = v;
    if (x.fill_entries) |v| cfg.af_xdp_fill_entries = v;
    if (x.comp_entries) |v| cfg.af_xdp_comp_entries = v;
    if (x.umem_headroom) |v| cfg.af_xdp_umem_headroom = v;
    if (x.wakeup_us) |v| cfg.af_xdp_wakeup_us = v;
    if (x.bind_flags) |v| cfg.af_xdp_bind_flags = v;
    if (x.hugepages) |v| cfg.af_xdp_hugepages = v;
    if (x.use_need_wakeup) |v| cfg.af_xdp_use_need_wakeup = v;
    if (x.tx_kick_threshold) |v| cfg.af_xdp_tx_kick_threshold = v;
    if (x.fake_xsk) |v| cfg.af_xdp_fake_xsk = v;
    if (x.pin_cores) |v| cfg.af_xdp_pin_cores = v;
    if (x.xskmap_pin) |v| cfg.af_xdp_xskmap_pin = alloc.dupe(u8, v) catch cfg.af_xdp_xskmap_pin;
    if (x.portsmap_pin) |v| cfg.af_xdp_portsmap_pin = alloc.dupe(u8, v) catch cfg.af_xdp_portsmap_pin;
    if (x.port_owners_pin) |v| cfg.af_xdp_port_owners_pin = alloc.dupe(u8, v) catch cfg.af_xdp_port_owners_pin;
    if (x.config_pin) |v| cfg.af_xdp_config_pin = alloc.dupe(u8, v) catch cfg.af_xdp_config_pin;
    if (x.enable_af_xdp) |v| cfg.enable_af_xdp = v;
    if (x.sim) |v| cfg.af_xdp_sim = v;
    if (x.disable_checksum) |v| cfg.af_xdp_disable_checksum = v;
    if (x.umem_bytes) |v| cfg.af_xdp_umem_bytes = v;
    if (x.software_rss) |v| cfg.af_xdp_software_rss = v;
    if (x.lend_chunks) |v| cfg.af_xdp_lend_chunks = v;
    if (x.zc_policy) |v| {
        if (std.ascii.eqlIgnoreCase(v, "require")) cfg.af_xdp_zc_policy = .require;
        if (std.ascii.eqlIgnoreCase(v, "prefer")) cfg.af_xdp_zc_policy = .prefer;
        if (std.ascii.eqlIgnoreCase(v, "allow_copy")) cfg.af_xdp_zc_policy = .allow_copy;
    }
}

/// 由 parseToml 抽取：应用 [dpdk] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlDpdk(alloc: std.mem.Allocator, cfg: *Config, d: anytype) void {
    if (d.port) |v| cfg.dpdk_port = alloc.dupe(u8, v) catch cfg.dpdk_port;
    if (d.interface) |v| cfg.dpdk_interface = if (v.len == 0) null else alloc.dupe(u8, v) catch cfg.dpdk_interface;
    if (d.queue_count) |v| cfg.dpdk_queue_count = v;
    if (d.mempool_size) |v| cfg.dpdk_mempool_size = v;
    if (d.use_hugepages) |v| cfg.dpdk_use_hugepages = v;
    if (d.auto_detect) |v| cfg.dpdk_auto_detect = v;
    if (d.use_vdev) |v| cfg.dpdk_use_vdev = v;
    if (d.vdev_type) |v| cfg.dpdk_vdev_type = alloc.dupe(u8, v) catch cfg.dpdk_vdev_type;
}

/// 由 parseToml 抽取：应用 [zlink] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlZlink(cfg: *Config, z: anytype) void {
    if (z.max_tcp_conn) |v| cfg.max_tcp_conn = v;
    if (z.max_pending_accepts) |v| cfg.max_pending_accepts = v;
    if (z.max_udp_sessions) |v| cfg.max_udp_sessions = v;
    if (z.max_listeners) |v| cfg.max_listeners = v;
    if (z.max_rx_frames_per_conn) |v| cfg.max_rx_frames_per_conn = v;
    if (z.default_ring_capacity) |v| cfg.default_ring_capacity = v;
    if (z.batch_size) |v| cfg.batch_size = v;
    if (z.worker_budget) |v| cfg.worker_budget = v;
    if (z.ooo_mode) |v| {
        if (std.ascii.eqlIgnoreCase(v, "list")) cfg.ooo_mode = .list;
        if (std.ascii.eqlIgnoreCase(v, "fast_slots")) cfg.ooo_mode = .fast_slots;
        if (std.ascii.eqlIgnoreCase(v, "bitmap_segmented")) cfg.ooo_mode = .bitmap_segmented;
    }
    if (z.offload_rx_checksum) |v| cfg.offload_rx_checksum = v;
    if (z.offload_tx_ip_checksum) |v| cfg.offload_tx_ip_checksum = v;
    if (z.offload_tx_tcp_checksum) |v| cfg.offload_tx_tcp_checksum = v;
    if (z.offload_tx_udp_checksum) |v| cfg.offload_tx_udp_checksum = v;
    if (z.offload_tx_tso) |v| cfg.offload_tx_tso = v;
    if (z.offload_rx_gro) |v| cfg.offload_rx_gro = v;
    if (z.tcp_msl_ms) |v| cfg.tcp_msl_ms = v;
    if (z.tcp_tw_reuse) |v| cfg.tcp_tw_reuse = v;
    if (z.tcp_init_rto_ms) |v| cfg.tcp_init_rto_ms = v;
    if (z.arp_cache_timeout_ms) |v| cfg.arp_cache_timeout_ms = v;
    if (z.ndp_cache_timeout_ms) |v| cfg.ndp_cache_timeout_ms = v;
    if (z.tcp_persist_interval_ms) |v| cfg.tcp_persist_interval_ms = v;
    if (z.tcp_congestion_control) |v| {
        if (std.mem.eql(u8, v, "bbr") or std.mem.eql(u8, v, "BBR")) {
            cfg.tcp_congestion_control = .bbr;
        } else if (std.mem.eql(u8, v, "bbr2") or std.mem.eql(u8, v, "BBR2")) {
            cfg.tcp_congestion_control = .bbr2;
        } else if (std.mem.eql(u8, v, "cubic") or std.mem.eql(u8, v, "CUBIC")) {
            cfg.tcp_congestion_control = .cubic;
        } else if (std.mem.eql(u8, v, "newreno") or std.mem.eql(u8, v, "NEWRENO")) {
            cfg.tcp_congestion_control = .newreno;
        } else if (std.mem.eql(u8, v, "noop") or std.mem.eql(u8, v, "NOOP") or std.mem.eql(u8, v, "none") or std.mem.eql(u8, v, "NONE")) {
            cfg.tcp_congestion_control = .noop;
        }
    }
    if (z.tcp_init_cwnd_segments) |v| cfg.tcp_init_cwnd_segments = v;
    if (z.tcp_rcv_wscale) |v| cfg.tcp_rcv_wscale = v;
    if (z.tcp_enable_sack) |v| cfg.tcp_enable_sack = v;
    if (z.tcp_enable_nagle) |v| cfg.tcp_enable_nagle = v;
    if (z.tcp_enable_delayed_ack) |v| cfg.tcp_enable_delayed_ack = v;
    if (z.tcp_max_retrans) |v| cfg.tcp_max_retrans = v;
    if (z.tcp_default_ctrl_window) |v| cfg.tcp_default_ctrl_window = v;
    if (z.tcp_max_rx_window_bytes) |v| cfg.tcp_max_rx_window_bytes = v;
    if (z.tcp_rx_fastpath_enabled) |v| cfg.tcp_rx_fastpath_enabled = v;
    if (z.tcp_tx_inline_payload_cap) |v| cfg.tcp_tx_inline_payload_cap = v;
    if (z.tcp_icmp_rate_window_frames) |v| cfg.tcp_icmp_rate_window_frames = v;
    if (z.tcp_icmp_rate_budget_frames) |v| cfg.tcp_icmp_rate_budget_frames = v;
    if (z.dos_max_syn_per_sec) |v| cfg.dos_max_syn_per_sec = v;
    if (z.dos_max_udp_per_sec) |v| cfg.dos_max_udp_per_sec = v;
    if (z.dos_max_icmp_per_sec) |v| cfg.dos_max_icmp_per_sec = v;
    if (z.dos_max_half_open_connections) |v| cfg.dos_max_half_open_connections = v;
    if (z.dos_max_connections_per_ip) |v| cfg.dos_max_connections_per_ip = v;
    if (z.dos_enable_syn_cookie) |v| cfg.dos_enable_syn_cookie = v;
    if (z.dos_enable_udp_limit) |v| cfg.dos_enable_udp_limit = v;
    if (z.dos_enable_icmp_limit) |v| cfg.dos_enable_icmp_limit = v;
    if (z.flow_ctrl_sample_interval_ms) |v| cfg.flow_ctrl_sample_interval_ms = v;
    if (z.flow_ctrl_enabled) |v| cfg.flow_ctrl_enabled = v;
    if (z.single_threaded) |v| cfg.single_threaded = v;
    if (z.pool_size_2048) |v| cfg.pool_size_2048 = v;
    if (z.pool_size_512) |v| cfg.pool_size_512 = v;
    if (z.pool_size_256) |v| cfg.pool_size_256 = v;
    if (z.packet_headroom) |v| cfg.packet_headroom = v;
    if (z.max_arp_entries) |v| cfg.max_arp_entries = v;
    if (z.max_ndp_entries) |v| cfg.max_ndp_entries = v;
    if (z.ipv4_reassembly_max) |v| cfg.ipv4_reassembly_max = v;
    if (z.ipv4_reassembly_timeout_ms) |v| cfg.ipv4_reassembly_timeout_ms = v;
    if (z.ipv6_reassembly_max) |v| cfg.ipv6_reassembly_max = v;
    if (z.ipv6_reassembly_timeout_ms) |v| cfg.ipv6_reassembly_timeout_ms = v;
    if (z.tcp_syn_cookie_slot_sec) |v| cfg.tcp_syn_cookie_slot_sec = v;
    if (z.tcp_syn_cookie_accepted_slots) |v| cfg.tcp_syn_cookie_accepted_slots = v;
    if (z.timer_capacity) |v| cfg.timer_capacity = v;
    if (z.max_events) |v| cfg.max_events = v;
    if (z.max_pending_tx) |v| cfg.max_pending_tx = v;
    if (z.tx_flush_poll_interval) |v| cfg.tx_flush_poll_interval = v;
    if (z.completion_poll_interval) |v| cfg.completion_poll_interval = v;
    if (z.so_reuseport) |v| cfg.so_reuseport = v;
}

/// 由 parseToml 抽取：应用 [ipc] 段字段（纯搬移，行为逐字节一致）。
fn applyTomlIpc(alloc: std.mem.Allocator, cfg: *Config, ipc: anytype) void {
    if (ipc.mgmt_path) |v| cfg.mgmt_path = alloc.dupe(u8, v) catch cfg.mgmt_path;
    if (ipc.ipc_path) |v| cfg.ipc_path = alloc.dupe(u8, v) catch cfg.ipc_path;
    if (ipc.proc_path) |v| cfg.proc_path = alloc.dupe(u8, v) catch cfg.proc_path;
    if (ipc.max_events) |v| cfg.max_events = v;
    if (ipc.max_pending_tx) |v| cfg.max_pending_tx = v;
    if (ipc.default_ring_capacity) |v| cfg.default_ring_capacity = v;
    if (ipc.max_rx_frames_per_conn) |v| cfg.max_rx_frames_per_conn = v;
    if (ipc.max_tcp_conn) |v| cfg.max_tcp_conn = v;
    if (ipc.max_pending_accepts) |v| cfg.max_pending_accepts = v;
    if (ipc.max_udp_sessions) |v| cfg.max_udp_sessions = v;
    if (ipc.deferred_backlog_capacity) |v| {
        cfg.deferred_backlog_capacity = v;
        cfg.rx_ingress_deferred_capacity = v;
    }
}

// 加载配置（从 TOML 文件和环境变量合并读取，优先级：环境变量 > TOML 文件 > 默认值）
/// 由 load() 抽取：测试模式下的环境变量覆盖（纯搬移；原 `return cfg;` 改为 `return;`，
/// 提前返回语义由 load() 的 `if (builtin.is_test)` 守卫保持）。
fn applyTestEnvOverrides(cfg: *Config) void {
    cfg.packet_headroom = 128;
    cfg.offload_rx_checksum = false;
    cfg.offload_tx_ip_checksum = false;
    cfg.offload_tx_tcp_checksum = false;
    cfg.offload_tx_udp_checksum = false;
    cfg.offload_rx_gro = false; // 聚合卸载默认关，确定性回归不依赖 NIC/栈内 GRO
    if (getEnv("ZLSTACK_BACKEND")) |v| {
        if (std.ascii.eqlIgnoreCase(v, "tap")) cfg.backend = .tap;
        if (std.ascii.eqlIgnoreCase(v, "af_xdp")) cfg.backend = .af_xdp;
        if (std.ascii.eqlIgnoreCase(v, "dpdk")) cfg.backend = .dpdk;
    }
    if (getEnv("ZLSTACK_WORKER_MODE")) |v| {
        if (std.ascii.eqlIgnoreCase(v, "one_to_one")) cfg.worker_mode = .one_to_one;
        if (std.ascii.eqlIgnoreCase(v, "many_to_many")) cfg.worker_mode = .many_to_many;
        if (std.ascii.eqlIgnoreCase(v, "adaptive")) cfg.worker_mode = .adaptive;
    }
    if (getEnv("ZLSTACK_RX_WORKERS_PER_QUEUE")) |v| {
        cfg.rx_workers_per_queue = std.fmt.parseUnsigned(u16, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.rx_workers_per_queue;
    }
    if (getEnv("ZLSTACK_RX_SPSC")) |v| cfg.rx_spsc = parseBool(v, cfg.rx_spsc);
    if (getEnv("ZLSTACK_RX_SPSC_CAPACITY")) |v| {
        cfg.rx_spsc_capacity = std.fmt.parseUnsigned(usize, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.rx_spsc_capacity;
    }
    if (getEnv("ZLSTACK_FLOW_TABLE_CAPACITY")) |v| {
        cfg.flow_table_capacity = std.fmt.parseUnsigned(usize, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.flow_table_capacity;
    }
    if (getEnv("ZLSTACK_APP_TX_MAILBOX_CAPACITY")) |v| {
        cfg.app_tx_mailbox_capacity = std.fmt.parseUnsigned(usize, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.app_tx_mailbox_capacity;
    }
    if (getEnv("ZLSTACK_LENT_TX_MAILBOX_CAPACITY")) |v| {
        cfg.lent_tx_mailbox_capacity = std.fmt.parseUnsigned(usize, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.lent_tx_mailbox_capacity;
    }
    if (getEnv("ZLSTACK_LISTENER_TABLE_CAPACITY")) |v| {
        cfg.listener_table_capacity = std.fmt.parseUnsigned(usize, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.listener_table_capacity;
    }
    if (getEnv("ZLSTACK_TYPED_RX_ZERO_COPY")) |v| cfg.typed_rx_zero_copy = parseBool(v, cfg.typed_rx_zero_copy);
    if (getEnv("ZLSTACK_APP_SHARD_PROTOCOL_OWNER")) |v| cfg.app_shard_protocol_owner = parseBool(v, cfg.app_shard_protocol_owner);
    if (getEnv("ZLSTACK_TYPED_TX_DESCRIPTOR")) |v| cfg.typed_tx_descriptor = parseBool(v, cfg.typed_tx_descriptor);
    if (getEnv("ZLSTACK_PROCESSING_WORKERS")) |v| {
        cfg.processing_workers = std.fmt.parseUnsigned(u16, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.processing_workers;
    }
    if (getEnv("ZLSTACK_PRESSURE_AWARE_REBALANCE")) |v| {
        cfg.pressure_aware_rebalance = parseBool(v, cfg.pressure_aware_rebalance);
    }
    if (getEnv("ZLSTACK_PRESSURE_AWARE_PRODUCTION_ENABLE")) |v| {
        cfg.pressure_aware_production_enable = parseBool(v, cfg.pressure_aware_production_enable);
    }
    if (getEnv("ZLSTACK_PRESSURE_AWARE_HEALTH_WINDOW_MS")) |v| {
        cfg.pressure_aware_health_window_ms = parseUnsignedOrDefault(std.mem.trim(u8, v, " \t\r\n"), cfg.pressure_aware_health_window_ms);
    }
    if (getEnv("ZLSTACK_WORKERS")) |v| {
        cfg.workers = std.fmt.parseUnsigned(u16, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.workers;
        if (cfg.workers == 0) cfg.workers = 1;
    }
    if (getEnv("ZLSTACK_MAX_APPS")) |v| {
        const raw = std.fmt.parseUnsigned(u16, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.max_apps;
        cfg.max_apps = clampMaxApps(raw);
    }
    if (getEnv("ZLSTACK_ENABLE_AF_XDP")) |v| cfg.enable_af_xdp = parseBool(v, cfg.enable_af_xdp);
    if (getEnv("ZLSTACK_AF_XDP_SIM")) |v| cfg.af_xdp_sim = parseBool(v, cfg.af_xdp_sim);
    if (getEnv("ZLSTACK_AF_XDP_IFACE")) |v| cfg.af_xdp_iface = std.mem.trim(u8, v, " \t\r\n");
    if (getEnv("ZLSTACK_AF_XDP_QUEUE")) |v| cfg.af_xdp_queue = std.fmt.parseUnsigned(u32, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.af_xdp_queue;
    if (getEnv("ZLSTACK_AF_XDP_QUEUE_COUNT")) |v| cfg.af_xdp_queue_count = std.fmt.parseUnsigned(u32, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.af_xdp_queue_count;
    if (getEnv("ZLSTACK_AF_XDP_SOFTWARE_RSS")) |v| cfg.af_xdp_software_rss = parseBool(v, cfg.af_xdp_software_rss);
    if (getEnv("ZLSTACK_AF_XDP_XSKMAP_PIN")) |v| cfg.af_xdp_xskmap_pin = std.mem.trim(u8, v, " \t\r\n");
    if (getEnv("ZLSTACK_AF_XDP_PORTSMAP_PIN")) |v| cfg.af_xdp_portsmap_pin = std.mem.trim(u8, v, " \t\r\n");
    if (getEnv("ZLSTACK_AF_XDP_PORT_OWNERS_PIN")) |v| cfg.af_xdp_port_owners_pin = std.mem.trim(u8, v, " \t\r\n");
    if (getEnv("ZLSTACK_AF_XDP_CONFIG_PIN")) |v| cfg.af_xdp_config_pin = std.mem.trim(u8, v, " \t\r\n");
    if (getEnv("ZLSTACK_AF_XDP_LEND_CHUNKS")) |v| cfg.af_xdp_lend_chunks = std.fmt.parseUnsigned(u32, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.af_xdp_lend_chunks;
    if (getEnv("ZLSTACK_AF_XDP_ZC_POLICY")) |v| {
        const trimmed = std.mem.trim(u8, v, " \t\r\n");
        if (std.ascii.eqlIgnoreCase(trimmed, "require")) cfg.af_xdp_zc_policy = .require;
        if (std.ascii.eqlIgnoreCase(trimmed, "prefer")) cfg.af_xdp_zc_policy = .prefer;
        if (std.ascii.eqlIgnoreCase(trimmed, "allow_copy")) cfg.af_xdp_zc_policy = .allow_copy;
    }
    if (getEnv("ZLSTACK_TX_ZERO_COPY_MODE")) |v| {
        const trimmed = std.mem.trim(u8, v, " \t\r\n");
        if (std.ascii.eqlIgnoreCase(trimmed, "auto")) cfg.tx_zero_copy_mode = .auto;
        if (std.ascii.eqlIgnoreCase(trimmed, "forced_off")) cfg.tx_zero_copy_mode = .forced_off;
    }
    if (getEnv("ZLSTACK_LEND_HIGH_WATERMARK")) |v| {
        cfg.lend_high_watermark = std.fmt.parseUnsigned(u32, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.lend_high_watermark;
    }
    if (getEnv("ZLSTACK_LEND_LOW_WATERMARK")) |v| {
        cfg.lend_low_watermark = std.fmt.parseUnsigned(u32, std.mem.trim(u8, v, " \t\r\n"), 10) catch cfg.lend_low_watermark;
    }
    if (getEnv("ZLSTACK_OOO_MODE")) |v| {
        if (std.ascii.eqlIgnoreCase(v, "list")) cfg.ooo_mode = .list;
        if (std.ascii.eqlIgnoreCase(v, "fast_slots")) cfg.ooo_mode = .fast_slots;
        if (std.ascii.eqlIgnoreCase(v, "bitmap_segmented")) cfg.ooo_mode = .bitmap_segmented;
    }
    return;
}

/// 由 load() 抽取：读取并解析 TOML 配置文件（含 fail-fast 退出逻辑，纯搬移）。
fn loadTomlFile(alloc: std.mem.Allocator, cfg: *Config) void {
    const config_path = getEnv("ZLSTACK_CONFIG_FILE") orelse "zlstack.toml";
    const io = std.Io.Threaded.global_single_threaded.io();

    var file_data: ?[]u8 = null;
    if (std.Io.Dir.cwd().readFileAlloc(io, config_path, alloc, .limited(1024 * 1024))) |data| {
        file_data = data;
    } else |err| {
        if (getEnv("ZLSTACK_CONFIG_FILE")) |_| {
            std.log.err("Explicitly set config file {s} not found: {}", .{ config_path, err });
            if (cfg.fail_fast and !builtin.is_test) {
                std.process.exit(1);
            }
        }
    }
    defer if (file_data) |data| alloc.free(data);

    if (file_data) |data| {
        parseToml(alloc, data, cfg) catch |err| {
            std.log.err("Failed to parse config file {s}: {}", .{ config_path, err });
            if (cfg.fail_fast and !builtin.is_test) {
                std.process.exit(1);
            }
        };
    }
}

/// 由 load() 抽取：全部 Config 字段的环境变量覆盖循环（纯搬移）。
fn applyEnvFieldOverrides(cfg: *Config) void {
    // 环境变量统一通过 inline for 加载（支持所有标量字段和枚举类型）
    // 优先级：环境变量 > TOML 文件 > 默认值
    inline for (std.meta.fields(Config)) |f| {
        var env_name_buf: [128]u8 = undefined;
        var len: usize = 0;
        const prefix = "ZLSTACK_";
        @memcpy(env_name_buf[0..prefix.len], prefix);
        len += prefix.len;
        for (f.name) |c| {
            env_name_buf[len] = std.ascii.toUpper(c);
            len += 1;
        }
        env_name_buf[len] = 0;
        const env_name: [:0]const u8 = env_name_buf[0..len :0];

        if (getEnv(env_name)) |v| {
            if (std.mem.eql(u8, f.name, "iface_ip")) cfg.explicit_iface_ip = true;
            if (std.mem.eql(u8, f.name, "iface_mac")) cfg.explicit_iface_mac = true;
            if (std.mem.eql(u8, f.name, "iface_netmask")) cfg.explicit_iface_netmask = true;
            if (std.mem.eql(u8, f.name, "iface_mtu")) cfg.explicit_iface_mtu = true;
            if (std.mem.eql(u8, f.name, "iface_gateway")) cfg.explicit_iface_gateway = true;

            const trimmed = std.mem.trim(u8, v, " \t\r\n");
            if (f.type == bool) {
                if (std.mem.eql(u8, trimmed, "1") or std.ascii.eqlIgnoreCase(trimmed, "true") or std.ascii.eqlIgnoreCase(trimmed, "yes")) {
                    @field(cfg, f.name) = true;
                } else if (std.mem.eql(u8, trimmed, "0") or std.ascii.eqlIgnoreCase(trimmed, "false") or std.ascii.eqlIgnoreCase(trimmed, "no")) {
                    @field(cfg, f.name) = false;
                } else {
                    std.log.err("[config] Invalid boolean for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == u8) {
                if (std.fmt.parseUnsigned(u8, trimmed, 10)) |val| {
                    @field(cfg, f.name) = val;
                } else |err| {
                    std.log.err("[config] Invalid u8 for {s}='{s}': {}", .{ f.name, v, err });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == u16) {
                if (std.fmt.parseUnsigned(u16, trimmed, 10)) |val| {
                    @field(cfg, f.name) = val;
                } else |err| {
                    std.log.err("[config] Invalid u16 for {s}='{s}': {}", .{ f.name, v, err });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == u32) {
                if (std.fmt.parseUnsigned(u32, trimmed, 10)) |val| {
                    @field(cfg, f.name) = val;
                } else |err| {
                    std.log.err("[config] Invalid u32 for {s}='{s}': {}", .{ f.name, v, err });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == usize) {
                if (std.fmt.parseUnsigned(usize, trimmed, 10)) |val| {
                    @field(cfg, f.name) = val;
                } else |err| {
                    std.log.err("[config] Invalid usize for {s}='{s}': {}", .{ f.name, v, err });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == u64) {
                if (std.fmt.parseUnsigned(u64, trimmed, 10)) |val| {
                    @field(cfg, f.name) = val;
                } else |err| {
                    std.log.err("[config] Invalid u64 for {s}='{s}': {}", .{ f.name, v, err });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == []const u8) {
                @field(cfg, f.name) = trimmed;
            } else if (f.type == ?[]const u8) {
                @field(cfg, f.name) = trimmed;
            } else if (f.type == ?u16) {
                if (std.fmt.parseUnsigned(u16, trimmed, 10)) |val| {
                    @field(cfg, f.name) = val;
                } else |err| {
                    std.log.err("[config] Invalid ?u16 for {s}='{s}': {}", .{ f.name, v, err });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == BackendKind) {
                if (std.ascii.eqlIgnoreCase(trimmed, "tap")) {
                    @field(cfg, f.name) = .tap;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "af_xdp")) {
                    @field(cfg, f.name) = .af_xdp;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "dpdk")) {
                    @field(cfg, f.name) = .dpdk;
                } else {
                    std.log.err("[config] Invalid BackendKind for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == AffinityMode) {
                if (std.ascii.eqlIgnoreCase(trimmed, "none")) {
                    @field(cfg, f.name) = .none;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "flow_hash")) {
                    @field(cfg, f.name) = .flow_hash;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "core_local")) {
                    @field(cfg, f.name) = .core_local;
                } else {
                    std.log.err("[config] Invalid AffinityMode for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == WorkerMode) {
                if (std.ascii.eqlIgnoreCase(trimmed, "one_to_one")) {
                    @field(cfg, f.name) = .one_to_one;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "many_to_many")) {
                    @field(cfg, f.name) = .many_to_many;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "adaptive")) {
                    @field(cfg, f.name) = .adaptive;
                } else {
                    std.log.err("[config] Invalid WorkerMode for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == @import("zlink").config.OooMode) {
                if (std.ascii.eqlIgnoreCase(trimmed, "list")) {
                    @field(cfg, f.name) = .list;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "fast_slots")) {
                    @field(cfg, f.name) = .fast_slots;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "bitmap_segmented")) {
                    @field(cfg, f.name) = .bitmap_segmented;
                } else {
                    std.log.err("[config] Invalid OooMode for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == ZcPolicy) {
                if (std.ascii.eqlIgnoreCase(trimmed, "require")) {
                    @field(cfg, f.name) = .require;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "prefer")) {
                    @field(cfg, f.name) = .prefer;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "allow_copy")) {
                    @field(cfg, f.name) = .allow_copy;
                } else {
                    std.log.err("[config] Invalid ZcPolicy for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == TxZeroCopyMode) {
                if (std.ascii.eqlIgnoreCase(trimmed, "auto")) {
                    @field(cfg, f.name) = .auto;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "forced_off")) {
                    @field(cfg, f.name) = .forced_off;
                } else {
                    std.log.err("[config] Invalid TxZeroCopyMode for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            } else if (f.type == CongestionControlAlgo) {
                if (std.ascii.eqlIgnoreCase(trimmed, "bbr")) {
                    @field(cfg, f.name) = .bbr;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "bbr2")) {
                    @field(cfg, f.name) = .bbr2;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "cubic")) {
                    @field(cfg, f.name) = .cubic;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "newreno")) {
                    @field(cfg, f.name) = .newreno;
                } else if (std.ascii.eqlIgnoreCase(trimmed, "noop") or std.ascii.eqlIgnoreCase(trimmed, "none")) {
                    @field(cfg, f.name) = .noop;
                } else {
                    std.log.err("[config] Invalid CongestionControlAlgo for {s}='{s}'", .{ f.name, v });
                    if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
                }
            }
        }
    }
    // 旧版 DPDK_INTERFACE 在后端解析中优先级最高，探测时也必须使用同一值。
    if (getEnv("DPDK_INTERFACE")) |v| {
        const trimmed = std.mem.trim(u8, v, " \t\r\n");
        cfg.dpdk_interface = if (trimmed.len == 0) null else trimmed;
    } else if (cfg.dpdk_interface) |iface| {
        if (iface.len == 0) cfg.dpdk_interface = null;
    }
}

fn networkDetectionTarget(cfg: *const Config) ?[]const u8 {
    if (cfg.backend == .dpdk) return cfg.dpdk_interface orelse cfg.af_xdp_iface;
    return cfg.af_xdp_iface orelse cfg.dpdk_interface;
}

fn applyDetectedNetwork(cfg: *Config, detected: @import("common/net_detect.zig").DetectedNetInfo) void {
    if (cfg.af_xdp_iface == null) cfg.af_xdp_iface = detected.iface;
    if (cfg.dpdk_interface == null) cfg.dpdk_interface = detected.iface;
    if (!cfg.explicit_iface_ip) cfg.iface_ip = detected.ip;
    if (!cfg.explicit_iface_mac) cfg.iface_mac = detected.mac;
    if (!cfg.explicit_iface_netmask) cfg.iface_netmask = detected.netmask;
    if (!cfg.explicit_iface_mtu) cfg.iface_mtu = detected.mtu;
    if (!cfg.explicit_iface_gateway and detected.gateway != null) cfg.iface_gateway = detected.gateway;
}

test "config: DPDK interface discovery preserves explicit names and legacy TOML" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const detected: @import("common/net_detect.zig").DetectedNetInfo = .{
        .iface = "detected0",
        .mac = "02:00:00:00:00:02",
        .ip = "192.0.2.1",
        .netmask = "255.255.255.0",
        .mtu = 1500,
        .gateway = null,
    };

    var automatic = Config{ .backend = .dpdk };
    try std.testing.expect(automatic.dpdk_interface == null);
    try std.testing.expect(networkDetectionTarget(&automatic) == null);
    applyDetectedNetwork(&automatic, detected);
    try std.testing.expectEqualStrings("detected0", automatic.dpdk_interface.?);

    var configured = Config{ .backend = .dpdk };
    try parseToml(alloc, "[network]\ninterface = \"net0\"\n[dpdk]\ninterface = \"ens18\"\n", &configured);
    try std.testing.expectEqualStrings("ens18", networkDetectionTarget(&configured).?);
    applyDetectedNetwork(&configured, detected);
    try std.testing.expectEqualStrings("ens18", configured.dpdk_interface.?);
    try std.testing.expectEqualStrings("net0", configured.af_xdp_iface.?);

    var legacy = Config{ .backend = .dpdk };
    try parseToml(alloc, "[network]\ninterface = \"ens18\"\n", &legacy);
    try std.testing.expectEqualStrings("ens18", networkDetectionTarget(&legacy).?);
    applyDetectedNetwork(&legacy, detected);
    try std.testing.expectEqualStrings("ens18", legacy.dpdk_interface.?);
}

test "config: DPDK environment overrides TOML including legacy variable" {
    const allocator = std.testing.allocator;
    const old_new = if (getEnv("ZLSTACK_DPDK_INTERFACE")) |v| try allocator.dupeZ(u8, v) else null;
    const old_legacy = if (getEnv("DPDK_INTERFACE")) |v| try allocator.dupeZ(u8, v) else null;
    defer {
        if (old_new) |v| {
            _ = setenv("ZLSTACK_DPDK_INTERFACE", v, 1);
            allocator.free(v);
        } else {
            _ = unsetenv("ZLSTACK_DPDK_INTERFACE");
        }
        if (old_legacy) |v| {
            _ = setenv("DPDK_INTERFACE", v, 1);
            allocator.free(v);
        } else {
            _ = unsetenv("DPDK_INTERFACE");
        }
    }
    _ = unsetenv("DPDK_INTERFACE");
    _ = setenv("ZLSTACK_DPDK_INTERFACE", "ens18", 1);
    var cfg = Config{ .backend = .dpdk, .dpdk_interface = "toml0" };
    applyEnvFieldOverrides(&cfg);
    try std.testing.expectEqualStrings("ens18", networkDetectionTarget(&cfg).?);
    _ = setenv("DPDK_INTERFACE", "legacy0", 1);
    applyEnvFieldOverrides(&cfg);
    try std.testing.expectEqualStrings("legacy0", networkDetectionTarget(&cfg).?);
    _ = setenv("DPDK_INTERFACE", "", 1);
    applyEnvFieldOverrides(&cfg);
    try std.testing.expect(cfg.dpdk_interface == null);
    applyDetectedNetwork(&cfg, .{ .iface = "detected0", .mac = "02:00:00:00:00:02", .ip = "192.0.2.1", .netmask = "255.255.255.0", .mtu = 1500, .gateway = null });
    try std.testing.expectEqualStrings("detected0", cfg.dpdk_interface.?);
}

/// 由 load() 抽取：加载后校验与补全（钳位、迟滞水位 fail-closed、网络参数自动探测）。
/// AF_XDP UMEM 数据块大小（必须与 backend/af_xdp/umem.zig 的 UMEM_CHUNK_SIZE 一致，
/// 由 backend/af_xdp/main.zig 的 comptime 断言保证）。
pub const AF_XDP_UMEM_CHUNK_SIZE: u64 = 4096;
/// TX 批处理区的最小期望值（必须与 backend/af_xdp/umem.zig 的 TX_BATCH_SIZE 一致）。
pub const AF_XDP_TX_BATCH_SIZE: u64 = 32768;

pub const AfXdpPreflightError = error{
    InvalidQueueCount,
    InvalidUmemSize,
    InvalidRingEntries,
    UmemTooSmallForFillRing,
};

pub const AfXdpRingBudget = struct {
    num_chunks: u64,
    lend_chunks: u64,
    tx_region_chunks: u64,
    rx_region_chunks: u64,
};

/// 启动前预检：按 backend/af_xdp/main.zig setupXskRings 的同一套切分公式，
/// 计算 UMEM 的 lend/TX/RX 区域并校验 Fill Ring 能否被 RX region 容纳。
/// 纯函数，不访问系统或全局状态，供配置加载与单元测试使用。
pub fn checkAfXdpRingBudget(cfg: Config) AfXdpPreflightError!AfXdpRingBudget {
    if (cfg.af_xdp_queue_count == 0 or cfg.af_xdp_queue_count > 64) return error.InvalidQueueCount;

    const rings = [_]u32{
        cfg.af_xdp_rx_entries,
        cfg.af_xdp_tx_entries,
        cfg.af_xdp_fill_entries,
        cfg.af_xdp_comp_entries,
    };
    for (rings) |v| {
        if (v == 0 or !std.math.isPowerOfTwo(v)) return error.InvalidRingEntries;
    }

    const num_chunks: u64 = @as(u64, cfg.af_xdp_umem_bytes) / AF_XDP_UMEM_CHUNK_SIZE;
    if (num_chunks == 0) return error.InvalidUmemSize;

    const lend_chunks = @min(@as(u64, cfg.af_xdp_lend_chunks), num_chunks / 2);
    const remaining = num_chunks - lend_chunks;
    const original = @min(AF_XDP_TX_BATCH_SIZE, remaining / 4);
    const desired = @max(@as(u64, cfg.af_xdp_tx_entries), original);
    const tx_region_chunks = @min(desired, remaining / 2);
    const rx_region_chunks = remaining - tx_region_chunks;

    if (rx_region_chunks < @as(u64, cfg.af_xdp_fill_entries)) return error.UmemTooSmallForFillRing;
    return .{
        .num_chunks = num_chunks,
        .lend_chunks = lend_chunks,
        .tx_region_chunks = tx_region_chunks,
        .rx_region_chunks = rx_region_chunks,
    };
}

fn applyDefaultsValidation(alloc: std.mem.Allocator, cfg: *Config) void {
    if (cfg.workers == 0) cfg.workers = 1;
    if (cfg.app_shard_count == 0) cfg.app_shard_count = 1;

    // AF_XDP 启动前预检：队列范围、环大小幂等、UMEM 切分与 Fill Ring 容量。
    // 这类配置错误若拖到懒初始化才暴露，会出现 App 回退内核栈却仍显示高 QPS 的
    // 假象（2026-12-05 8-queue A/B 实测），因此必须在启动阶段 fail-closed。
    if (cfg.backend == .af_xdp) {
        if (cfg.dpdk_queue_count != cfg.af_xdp_queue_count) {
            std.log.warn(
                "[config] [dpdk].queue_count={d} differs from [af_xdp].queue_count={d}: AF_XDP runtime uses [af_xdp], start script/config must align NIC combined queues",
                .{ cfg.dpdk_queue_count, cfg.af_xdp_queue_count },
            );
        }
        _ = checkAfXdpRingBudget(cfg.*) catch |err| {
            std.log.err(
                "[config] AF_XDP preflight failed: {s} | queue_count={d} umem={d}MiB lend_chunks={d} fill_entries={d} tx_entries={d} rx_entries={d}",
                .{
                    @errorName(err),
                    cfg.af_xdp_queue_count,
                    cfg.af_xdp_umem_bytes / (1024 * 1024),
                    cfg.af_xdp_lend_chunks,
                    cfg.af_xdp_fill_entries,
                    cfg.af_xdp_tx_entries,
                    cfg.af_xdp_rx_entries,
                },
            );
            if (cfg.fail_fast and !builtin.is_test) std.process.exit(1);
        };
    }
    // CID 路由表键长必须是 RFC 9000 合法 CID 长度；超长一律钳到 20，避免查表永不命中。
    if (cfg.quic_dcid_len > 20) {
        std.log.warn("[config] quic_dcid_len={d} exceeds RFC 9000 max CID length 20, clamped", .{cfg.quic_dcid_len});
        cfg.quic_dcid_len = 20;
    }
    if (cfg.workers > 1) {
        cfg.single_threaded = false;
    }

    // 数据面并行度契约：AppStackManager 按 app_shard_count 为每个 App 生成等量的
    // worker 线程，但真实并行度上界由网卡 RX 队列数决定。shard 数超过队列数时，
    // 多出的 shard 拿不到独立数据源，只会在同一份 CPU 亲和配额内互相抢占，
    // 反而降低吞吐（双峰现象即由此产生）。
    if (cfg.app_shard_count > cfg.af_xdp_queue_count and cfg.af_xdp_queue_count > 0) {
        std.log.warn(
            "[config] app_shard_count={d} exceeds af_xdp queue_count={d}: excess shards have no independent RX queue and will oversubscribe worker threads. Prefer app_shard_count <= queue_count / app_count.",
            .{ cfg.app_shard_count, cfg.af_xdp_queue_count },
        );
    }

    // Phase 8 / Task 12.1: 借出池双水位迟滞参数校验 (fail-closed)
    if (cfg.lend_low_watermark >= cfg.lend_high_watermark or cfg.lend_high_watermark > 100 or cfg.lend_low_watermark == 0) {
        std.log.err("[config] Invalid lend watermarks: low={} high={} (must satisfy 0 < low < high <= 100)", .{
            cfg.lend_low_watermark, cfg.lend_high_watermark,
        });
        if (cfg.fail_fast and !builtin.is_test) {
            std.process.exit(1);
        } else {
            cfg.lend_high_watermark = 75;
            cfg.lend_low_watermark = 25;
        }
    }

    // 自动网络接口参数探测（Auto-Discovery）
    // 若未在 TOML 或环境变量中显式指定网络参数，自动从 Linux 内核/sysfs 探测补全
    if (!builtin.is_test and (!cfg.explicit_iface_ip or !cfg.explicit_iface_mac or !cfg.explicit_iface_gateway or !cfg.explicit_iface_mtu or !cfg.explicit_iface_netmask or (cfg.backend == .dpdk and cfg.dpdk_interface == null))) {
        const target_iface = networkDetectionTarget(cfg);
        const net_detect = @import("common/net_detect.zig");
        if (net_detect.autoDetectInterface(alloc, target_iface)) |detected| {
            applyDetectedNetwork(cfg, detected);

            std.log.info("[config] Auto-detected network for interface '{s}': ip={s}, mac={s}, netmask={s}, mtu={}, gateway={s}", .{
                detected.iface,
                cfg.iface_ip,
                cfg.iface_mac,
                cfg.iface_netmask,
                cfg.iface_mtu,
                cfg.iface_gateway orelse "none",
            });
        } else |err| {
            std.log.warn("[config] Auto network detection failed for target iface '{?s}': {}", .{ target_iface, err });
        }
    }

    // 生产环境要求明确的网络身份：显式配置或自动探测至少有一个来源。
    // 测试模式跳过（大量单测直接构造 Config{}，不使用真实网卡）。
    if (!builtin.is_test and (cfg.iface_ip.len == 0 or cfg.iface_mac.len == 0)) {
        std.log.err(
            "[config] Missing network identity: iface_ip='{s}' iface_mac='{s}'. " ++
                "Set [network] ip/mac or ZLSTACK_IFACE_IP/ZLSTACK_IFACE_MAC, or ensure interface auto-detection succeeds.",
            .{ cfg.iface_ip, cfg.iface_mac },
        );
        if (cfg.fail_fast) std.process.exit(1);
    }
}

pub fn load(alloc: std.mem.Allocator) Config {
    var cfg = Config{};
    if (builtin.is_test) {
        applyTestEnvOverrides(&cfg);
        return cfg;
    }
    loadTomlFile(alloc, &cfg);
    applyEnvFieldOverrides(&cfg);
    applyDefaultsValidation(alloc, &cfg);

    // 同步运行时可变字段的初始值
    cfg.rt_max_tcp_conn = .init(cfg.max_tcp_conn);
    cfg.rt_tcp_msl_ms = .init(cfg.tcp_msl_ms);
    cfg.rt_stats_sample_interval_ms = .init(cfg.stats_sample_interval_ms);
    cfg.rt_stats_idle_sleep_us = .init(cfg.stats_idle_sleep_us);
    cfg.rt_heap_trim_interval_ms = .init(cfg.heap_trim_interval_ms);
    cfg.rt_flow_ctrl_enabled = .init(if (cfg.flow_ctrl_enabled) 1 else 0);
    cfg.rt_flow_ctrl_sample_interval_ms = .init(cfg.flow_ctrl_sample_interval_ms);
    cfg.rt_reclaim_gc_budget = .init(cfg.reclaim_gc_budget);
    cfg.rt_reclaim_gc_scan_limit = .init(cfg.reclaim_gc_scan_limit);
    cfg.rt_reclaim_terminal_timeout_ms = .init(cfg.reclaim_terminal_timeout_ms);
    cfg.rt_reclaim_closed_force_timeout_ms = .init(cfg.reclaim_closed_force_timeout_ms);
    cfg.rt_time_wait_reclaim_timeout_ms = .init(cfg.time_wait_reclaim_timeout_ms);
    cfg.rt_ingress_pressure_idle_ms = .init(cfg.ingress_pressure_idle_ms);
    cfg.rt_ingress_pressure_expire_budget = .init(cfg.ingress_pressure_expire_budget);
    cfg.rt_cid_route_idle_ms = .init(cfg.cid_route_idle_ms);
    cfg.rt_cid_route_expire_budget = .init(cfg.cid_route_expire_budget);
    global = cfg;
    return cfg;
}
