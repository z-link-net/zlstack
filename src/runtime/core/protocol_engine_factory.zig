//! 独立于 AppRuntimeWorker 的 Protocol Engine 构造。
const std = @import("std");
const config = @import("../../config.zig");
const config_types = @import("../../config_types.zig");
const runtime_context = @import("runtime_context.zig");
const sched = @import("../worker/worker_sched.zig");
const zlink = @import("zlink");

const arp_preload = @import("arp_preload.zig");
const dos_mapping = @import("dos_mapping.zig");

pub fn create(allocator: std.mem.Allocator, cfg: config.Config, context: *runtime_context.RuntimeContext) !*zlink.Engine {
    var zcfg = zlink.defaultConfig();
    zcfg.debug_mode = cfg.debug;
    zcfg.iface.ip = sched.parseIpv4(cfg.iface_ip, config_types.sample_iface_ip_u32);
    zcfg.iface.netmask = sched.parseIpv4(cfg.iface_netmask, 0xFFFFFF00);
    zcfg.iface.mtu = cfg.iface_mtu;
    zcfg.iface.mac = sched.parseMac(cfg.iface_mac, config_types.sample_iface_mac_bytes);
    zcfg.iface.gw = if (cfg.iface_gateway) |gateway| sched.parseIpv4(gateway, 0) else null;
    // IPv6：解析文本地址并传给 zlink 引擎。
    if (cfg.iface_ipv6) |ipv6_text| {
        if (sched.parseIpv6(ipv6_text)) |ipv6_bytes| {
            zcfg.ipv6_addr = ipv6_bytes;
        }
    }
    zcfg.tcp.ooo_mode = cfg.ooo_mode;
    zcfg.tables.max_tcp_conn = cfg.max_tcp_conn;
    zcfg.tables.max_udp_sessions = cfg.max_udp_sessions;
    zcfg.tables.max_listeners = cfg.max_listeners;
    zcfg.tables.max_pending_accepts = cfg.max_pending_accepts;
    // zlink 的 validate() 拒绝 > 32768（ConnRxQueue 的容量形参是 u16）；
    // 在映射层就钳制并告警，避免错误发生在远离配置来源的引擎初始化处（fix-plan ZL-14）
    if (cfg.max_rx_frames_per_conn > 32768) {
        std.log.warn("max_rx_frames_per_conn={d} exceeds zlink limit 32768, clamping", .{cfg.max_rx_frames_per_conn});
    }
    zcfg.tables.max_rx_frames_per_conn = @min(cfg.max_rx_frames_per_conn, 32768);
    zcfg.tables.default_ring_capacity = cfg.default_ring_capacity;
    zcfg.tables.timer_capacity = @min(cfg.timer_capacity, 65536);
    zcfg.tables.max_events = cfg.max_events;
    zcfg.tables.max_pending_tx = cfg.max_pending_tx;
    zcfg.memory.pool_size_2048 = cfg.pool_size_2048;
    zcfg.memory.pool_size_512 = cfg.pool_size_512;
    zcfg.memory.pool_size_256 = cfg.pool_size_256;
    zcfg.memory.max_buffers = cfg.pool_size_2048 + cfg.pool_size_512 + cfg.pool_size_256;
    zcfg.memory.prealloc_buffers = zcfg.memory.max_buffers;
    zcfg.memory.packet_headroom = cfg.packet_headroom;
    zcfg.tables.max_arp_entries = cfg.max_arp_entries;
    zcfg.tables.max_ndp_entries = cfg.max_ndp_entries;
    zcfg.reassembly.ipv4_max_entries = cfg.ipv4_reassembly_max;
    zcfg.reassembly.ipv4_timeout_ns = cfg.ipv4_reassembly_timeout_ms * 1_000_000;
    zcfg.reassembly.ipv6_max_entries = cfg.ipv6_reassembly_max;
    zcfg.reassembly.ipv6_timeout_ns = cfg.ipv6_reassembly_timeout_ms * 1_000_000;
    zcfg.tcp.syn_cookie_slot_seconds = cfg.tcp_syn_cookie_slot_sec;
    zcfg.tcp.syn_cookie_accepted_slots = cfg.tcp_syn_cookie_accepted_slots;
    zcfg.offload.rx_checksum = cfg.offload_rx_checksum;
    zcfg.offload.tx_ip_checksum = cfg.offload_tx_ip_checksum;
    zcfg.offload.tx_tcp_checksum = cfg.offload_tx_tcp_checksum;
    zcfg.offload.tx_udp_checksum = cfg.offload_tx_udp_checksum;
    zcfg.offload.tx_tso = cfg.offload_tx_tso;
    zcfg.offload.rx_gro = cfg.offload_rx_gro;
    zcfg.timers.tcp_msl_ms = cfg.tcp_msl_ms;
    zcfg.timers.tcp_tw_reuse = cfg.tcp_tw_reuse;
    zcfg.timers.tcp_init_rto_ms = cfg.tcp_init_rto_ms;
    zcfg.timers.arp_cache_timeout_ms = cfg.arp_cache_timeout_ms;
    zcfg.timers.ndp_cache_timeout_ms = cfg.ndp_cache_timeout_ms;
    zcfg.timers.tcp_persist_interval_ms = cfg.tcp_persist_interval_ms;
    zcfg.tcp.init_cwnd_segments = cfg.tcp_init_cwnd_segments;
    zcfg.tcp.rcv_wscale = cfg.tcp_rcv_wscale;
    zcfg.tcp.enable_sack = cfg.tcp_enable_sack;
    // zlink 未实现 Nagle：发送路径总是立即发送（等价 TCP_NODELAY）。
    // 保留直传，让 zlink validate() 以 NotSupported 硬失败，而不是静默无效
    if (cfg.tcp_enable_nagle) {
        std.log.warn("tcp_enable_nagle=true is not supported by zlink (no Nagle implementation)", .{});
    }
    zcfg.tcp.enable_nagle = cfg.tcp_enable_nagle;
    zcfg.tcp.enable_delayed_ack = cfg.tcp_enable_delayed_ack;
    zcfg.tcp.defer_pure_ack = cfg.tcp_defer_pure_ack;
    zcfg.tcp.max_retrans = cfg.tcp_max_retrans;
    zcfg.tcp.default_ctrl_window = cfg.tcp_default_ctrl_window;
    zcfg.tcp.max_rx_window_bytes = cfg.tcp_max_rx_window_bytes;
    zcfg.tcp.rx_fastpath_enabled = cfg.tcp_rx_fastpath_enabled;
    zcfg.tcp.tx_inline_payload_cap = cfg.tcp_tx_inline_payload_cap;
    zcfg.tcp.icmp_rate_window_frames = cfg.tcp_icmp_rate_window_frames;
    zcfg.tcp.icmp_rate_budget_frames = cfg.tcp_icmp_rate_budget_frames;
    zcfg.single_threaded = true;
    zcfg.zero_copy = cfg.zero_copy;
    dos_mapping.apply(&zcfg, cfg);

    const engine = try allocator.create(zlink.Engine);
    errdefer allocator.destroy(engine);
    context.setCongestionControl(cfg.tcp_congestion_control);
    engine.* = try zlink.Engine.initWithFull(allocator, zcfg, context.cc.interface(), zlink.traits.defaultPlatform());
    context.setEngine(engine);
    engine.setFlowCtrl(&context.flow_ctrl.inner);
    arp_preload.preloadFromKernel(engine, arp_preload.boundInterface(cfg));
    return engine;
}
