//! config.zig 内联测试外迁（批次 1）
const std = @import("std");
const config = @import("../config.zig");

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;

const Config = config.Config;
const DEFAULT_MGMT_PATH = config.DEFAULT_MGMT_PATH;
const DEFAULT_PROC_PATH = config.DEFAULT_PROC_PATH;
const parseToml = config.parseToml;
const parseBool = config.parseBool;
const parseUnsignedOrDefault = config.parseUnsignedOrDefault;
const load = config.load;
test "config_defaults: default management path stays separate from app IPC" {
    const cfg = Config{};
    try std.testing.expectEqualStrings(DEFAULT_MGMT_PATH, cfg.mgmt_path);
    try std.testing.expectEqualStrings(DEFAULT_PROC_PATH, cfg.proc_path);
    try std.testing.expect(!std.mem.eql(u8, cfg.mgmt_path, "/var/run/zlstack.sock"));
}

test "config_defaults: stage budgets are independent bounded defaults" {
    const cfg = Config{};
    try std.testing.expectEqual(@as(u32, 256), cfg.rx_poll_budget);
    try std.testing.expectEqual(@as(u32, 256), cfg.rx_route_budget);
    try std.testing.expectEqual(@as(u32, 64), cfg.rx_owner_command_budget);
    try std.testing.expectEqual(@as(u32, 512), cfg.protocol_ingest_budget);
    try std.testing.expectEqual(@as(u32, 128), cfg.engine_event_budget);
    try std.testing.expectEqual(@as(u32, 256), cfg.tx_submit_budget);
    try std.testing.expectEqual(@as(u32, 256 * 1024), cfg.tx_submit_budget_bytes);
    try std.testing.expectEqual(@as(u32, 200), cfg.tx_submit_budget_time_us);
    try std.testing.expectEqual(@as(u32, 50), cfg.shard_direct_pending_retry_us);
    // D7.6 回滚默认：Shard-Direct 默认关闭，显式环境变量才启用。
    try std.testing.expect(!cfg.shard_direct_enabled);
    try std.testing.expectEqual(@as(u32, 256), cfg.reclaim_budget);
    // D1.7 冻结的 per-owner 默认预算。
    try std.testing.expectEqual(@as(u32, 32768), cfg.worker_budget);
    try std.testing.expectEqual(@as(u32, 256), cfg.rx_poll_budget);
    try std.testing.expectEqual(@as(u32, 256), cfg.rx_route_budget);
    try std.testing.expectEqual(@as(u32, 64), cfg.rx_owner_command_budget);
    try std.testing.expectEqual(@as(u32, 512), cfg.protocol_ingest_budget);
    try std.testing.expectEqual(@as(u32, 128), cfg.engine_event_budget);
    try std.testing.expectEqual(@as(u32, 128), cfg.timer_budget);
    try std.testing.expectEqual(@as(u32, 256), cfg.shm_delivery_budget);
    try std.testing.expectEqual(@as(u32, 50), cfg.advance_time_budget_us);
    try std.testing.expectEqual(@as(u32, 64), cfg.reclaim_micro_budget);
    try std.testing.expectEqual(@as(u32, 4096), cfg.reclaim_full_budget);
    try std.testing.expectEqual(@as(u32, 512), cfg.reclaim_gc_budget);
    try std.testing.expectEqual(@as(u32, 500), cfg.app_rx_drain_budget_us);
    try std.testing.expectEqual(@as(u32, 1024), cfg.completion_scan_budget);
    try std.testing.expectEqual(@as(u32, 64), cfg.adaptive_min_budget);
    try std.testing.expectEqual(@as(u32, 2048), cfg.adaptive_max_budget);
    try std.testing.expect(cfg.advance_time_budget_us > 0);
}

test "config_defaults: stage budgets load from global TOML" {
    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        "[global]\nrx_poll_budget = 17\nrx_owner_command_budget = 19\nprotocol_ingest_budget = 23\nadvance_time_budget_us = 7\n",
        &cfg,
    );
    try std.testing.expectEqual(@as(u32, 17), cfg.rx_poll_budget);
    try std.testing.expectEqual(@as(u32, 19), cfg.rx_owner_command_budget);
    try std.testing.expectEqual(@as(u32, 23), cfg.protocol_ingest_budget);
    try std.testing.expectEqual(@as(u32, 7), cfg.advance_time_budget_us);
}

test "config_defaults: runtime timeout and backoff knobs are configurable" {
    const cfg_default = Config{};
    try std.testing.expectEqual(@as(u32, 100), cfg_default.reclaim_full_interval_ms);
    try std.testing.expectEqual(@as(u32, 2), cfg_default.reclaim_micro_interval_ms);
    try std.testing.expectEqual(@as(u32, 64), cfg_default.reclaim_micro_budget);
    try std.testing.expectEqual(@as(u32, 4096), cfg_default.reclaim_full_budget);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.reclaim_terminal_timeout_ms);
    try std.testing.expectEqual(@as(u32, 60000), cfg_default.ingress_flow_idle_ms);
    try std.testing.expectEqual(@as(u32, 10000), cfg_default.cid_route_idle_ms);
    try std.testing.expectEqual(@as(u32, 100), cfg_default.udp_arp_retry_interval_ms);
    try std.testing.expectEqual(@as(u32, 2000), cfg_default.udp_arp_retry_timeout_ms);
    try std.testing.expectEqual(@as(u32, 5000), cfg_default.stale_runtime_timeout_ms);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\reclaim_full_interval_ms = 250
        \\reclaim_micro_interval_ms = 5
        \\reclaim_micro_budget = 32
        \\reclaim_full_budget = 2048
        \\reclaim_gc_budget = 256
        \\reclaim_gc_scan_limit = 8192
        \\reclaim_terminal_timeout_ms = 1500
        \\reclaim_closed_force_timeout_ms = 3000
        \\reclaim_stale_conn_timeout_ms = 4000
        \\protocol_reclaim_terminal_drain_ms = 20
        \\protocol_reclaim_stale_timeout_ms = 200
        \\ingress_flow_expire_interval_ms = 20
        \\ingress_flow_idle_ms = 30000
        \\ingress_flow_expire_budget = 128
        \\ingress_pressure_idle_ms = 5000
        \\ingress_pressure_expire_budget = 256
        \\cid_route_idle_ms = 20000
        \\cid_route_expire_budget = 64
        \\app_rx_drain_max_passes = 4
        \\app_rx_drain_budget_us = 250
        \\udp_arp_retry_interval_ms = 50
        \\udp_arp_retry_timeout_ms = 1000
        \\arp_probe_timeout_ms = 100
        \\control_plane_tick_us = 20000
        \\stale_runtime_timeout_ms = 8000
        \\heap_trim_interval_ms = 30000
        \\
    ,
        &cfg,
    );
    try std.testing.expectEqual(@as(u32, 250), cfg.reclaim_full_interval_ms);
    try std.testing.expectEqual(@as(u32, 8192), cfg.reclaim_gc_scan_limit);
    try std.testing.expectEqual(@as(u32, 1500), cfg.reclaim_terminal_timeout_ms);
    try std.testing.expectEqual(@as(u32, 4000), cfg.reclaim_stale_conn_timeout_ms);
    try std.testing.expectEqual(@as(u32, 20), cfg.protocol_reclaim_terminal_drain_ms);
    try std.testing.expectEqual(@as(u32, 30000), cfg.ingress_flow_idle_ms);
    try std.testing.expectEqual(@as(u32, 20000), cfg.cid_route_idle_ms);
    try std.testing.expectEqual(@as(u32, 4), cfg.app_rx_drain_max_passes);
    try std.testing.expectEqual(@as(u32, 50), cfg.udp_arp_retry_interval_ms);
    try std.testing.expectEqual(@as(u32, 100), cfg.arp_probe_timeout_ms);
    try std.testing.expectEqual(@as(u32, 20000), cfg.control_plane_tick_us);
    try std.testing.expectEqual(@as(u32, 30000), cfg.heap_trim_interval_ms);
}

test "config_defaults: pull-only idle bounds are configurable" {
    const defaults = Config{};
    try std.testing.expectEqual(@as(u32, 250), defaults.rx_pull_short_idle_us);
    try std.testing.expectEqual(@as(u32, 1), defaults.rx_pull_deep_idle_ms);
    try std.testing.expectEqual(@as(u32, 8), defaults.app_shard_engine_probe_interval_rounds);
    try std.testing.expectEqual(@as(u32, 16), defaults.worker_idle_medium_rounds);
    try std.testing.expectEqual(@as(u32, 64), defaults.worker_idle_deep_rounds);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        "[global]\nrx_pull_short_idle_us = 125\nrx_pull_deep_idle_ms = 3\n",
        &cfg,
    );
    try std.testing.expectEqual(@as(u32, 125), cfg.rx_pull_short_idle_us);
    try std.testing.expectEqual(@as(u32, 3), cfg.rx_pull_deep_idle_ms);

    var tuned = Config{};
    try parseToml(
        std.testing.allocator,
        "[global]\napp_shard_engine_probe_interval_rounds = 4\nworker_idle_medium_rounds = 8\nworker_idle_deep_rounds = 32\n",
        &tuned,
    );
    try std.testing.expectEqual(@as(u32, 4), tuned.app_shard_engine_probe_interval_rounds);
    try std.testing.expectEqual(@as(u32, 8), tuned.worker_idle_medium_rounds);
    try std.testing.expectEqual(@as(u32, 32), tuned.worker_idle_deep_rounds);
}

test "config_defaults: af_xdp scheduling knobs are configurable" {
    const defaults = Config{};
    try std.testing.expect(defaults.af_xdp_sched_yield_enabled);
    try std.testing.expectEqual(@as(u32, 64), defaults.af_xdp_sched_yield_quiet_streak);
    try std.testing.expectEqual(@as(u32, 256), defaults.af_xdp_sched_yield_quiet_interval);
    try std.testing.expectEqual(@as(u32, 1024), defaults.af_xdp_sched_yield_active_interval);
    try std.testing.expectEqual(@as(u32, 32), defaults.af_xdp_napi_kick_interval_rounds);
    try std.testing.expectEqual(@as(u32, 1000), defaults.af_xdp_napi_kick_min_interval_us);
    try std.testing.expectEqual(@as(u32, 100000), defaults.af_xdp_idle_wakeup_interval_us);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        "[af_xdp]\nsched_yield_enabled = false\nsched_yield_quiet_streak = 128\nsched_yield_quiet_interval = 512\nsched_yield_active_interval = 2048\nnapi_kick_interval_rounds = 64\nnapi_kick_min_interval_us = 2000\nidle_wakeup_interval_us = 200000\n",
        &cfg,
    );
    try std.testing.expect(!cfg.af_xdp_sched_yield_enabled);
    try std.testing.expectEqual(@as(u32, 128), cfg.af_xdp_sched_yield_quiet_streak);
    try std.testing.expectEqual(@as(u32, 512), cfg.af_xdp_sched_yield_quiet_interval);
    try std.testing.expectEqual(@as(u32, 2048), cfg.af_xdp_sched_yield_active_interval);
    try std.testing.expectEqual(@as(u32, 64), cfg.af_xdp_napi_kick_interval_rounds);
    try std.testing.expectEqual(@as(u32, 2000), cfg.af_xdp_napi_kick_min_interval_us);
    try std.testing.expectEqual(@as(u32, 200000), cfg.af_xdp_idle_wakeup_interval_us);
}

test "config_defaults: hot path knobs load from environment" {
    _ = setenv("ZLSTACK_APP_SHARD_ENGINE_PROBE_INTERVAL_ROUNDS", "12", 1);
    _ = setenv("ZLSTACK_WORKER_IDLE_MEDIUM_ROUNDS", "24", 1);
    _ = setenv("ZLSTACK_WORKER_IDLE_DEEP_ROUNDS", "96", 1);
    _ = setenv("ZLSTACK_AF_XDP_SCHED_YIELD_ENABLED", "false", 1);
    _ = setenv("ZLSTACK_AF_XDP_SCHED_YIELD_QUIET_STREAK", "96", 1);
    _ = setenv("ZLSTACK_AF_XDP_SCHED_YIELD_QUIET_INTERVAL", "512", 1);
    _ = setenv("ZLSTACK_AF_XDP_SCHED_YIELD_ACTIVE_INTERVAL", "2048", 1);
    _ = setenv("ZLSTACK_AF_XDP_NAPI_KICK_INTERVAL_ROUNDS", "64", 1);
    _ = setenv("ZLSTACK_AF_XDP_NAPI_KICK_MIN_INTERVAL_US", "2000", 1);
    _ = setenv("ZLSTACK_AF_XDP_IDLE_WAKEUP_INTERVAL_US", "200000", 1);
    defer {
        _ = unsetenv("ZLSTACK_APP_SHARD_ENGINE_PROBE_INTERVAL_ROUNDS");
        _ = unsetenv("ZLSTACK_WORKER_IDLE_MEDIUM_ROUNDS");
        _ = unsetenv("ZLSTACK_WORKER_IDLE_DEEP_ROUNDS");
        _ = unsetenv("ZLSTACK_AF_XDP_SCHED_YIELD_ENABLED");
        _ = unsetenv("ZLSTACK_AF_XDP_SCHED_YIELD_QUIET_STREAK");
        _ = unsetenv("ZLSTACK_AF_XDP_SCHED_YIELD_QUIET_INTERVAL");
        _ = unsetenv("ZLSTACK_AF_XDP_SCHED_YIELD_ACTIVE_INTERVAL");
        _ = unsetenv("ZLSTACK_AF_XDP_NAPI_KICK_INTERVAL_ROUNDS");
        _ = unsetenv("ZLSTACK_AF_XDP_NAPI_KICK_MIN_INTERVAL_US");
        _ = unsetenv("ZLSTACK_AF_XDP_IDLE_WAKEUP_INTERVAL_US");
    }
    const cfg = load(std.testing.allocator);
    try std.testing.expectEqual(@as(u32, 12), cfg.app_shard_engine_probe_interval_rounds);
    try std.testing.expectEqual(@as(u32, 24), cfg.worker_idle_medium_rounds);
    try std.testing.expectEqual(@as(u32, 96), cfg.worker_idle_deep_rounds);
    try std.testing.expect(!cfg.af_xdp_sched_yield_enabled);
    try std.testing.expectEqual(@as(u32, 96), cfg.af_xdp_sched_yield_quiet_streak);
    try std.testing.expectEqual(@as(u32, 512), cfg.af_xdp_sched_yield_quiet_interval);
    try std.testing.expectEqual(@as(u32, 2048), cfg.af_xdp_sched_yield_active_interval);
    try std.testing.expectEqual(@as(u32, 64), cfg.af_xdp_napi_kick_interval_rounds);
    try std.testing.expectEqual(@as(u32, 2000), cfg.af_xdp_napi_kick_min_interval_us);
    try std.testing.expectEqual(@as(u32, 200000), cfg.af_xdp_idle_wakeup_interval_us);
}

test "config_defaults: io/mgmt/queue runtime knobs are configurable" {
    const cfg_default = Config{};
    try std.testing.expectEqual(@as(u32, 5000), cfg_default.io_idle_deep_block_ms);
    try std.testing.expectEqual(@as(u32, 1), cfg_default.io_idle_poll_timeout_s);
    try std.testing.expectEqual(@as(u32, 5), cfg_default.io_idle_deep_poll_timeout_s);
    try std.testing.expectEqual(@as(u32, 250), cfg_default.io_idle_poll_timeout_us);
    try std.testing.expectEqual(@as(u32, 0), cfg_default.io_idle_deep_poll_timeout_us);
    try std.testing.expectEqual(@as(u32, 100), cfg_default.io_cleanup_interval_ms);
    try std.testing.expectEqual(@as(u32, 5), cfg_default.processing_cleanup_interval_ms);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.processing_idle_sleep_us);
    try std.testing.expectEqual(@as(u32, 5000), cfg_default.xsk_health_check_interval_calls);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.mgmt_export_interval_ms);
    try std.testing.expectEqual(@as(u32, 16384), cfg_default.app_ingress_queue_capacity);
    try std.testing.expectEqual(@as(u32, 8192), cfg_default.app_aux_queue_capacity);
    try std.testing.expectEqual(@as(u32, 100), cfg_default.udp_close_gate_timeout_ms);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\io_idle_deep_block_ms = 3000
        \\io_idle_poll_timeout_s = 2
        \\io_idle_deep_poll_timeout_s = 4
        \\io_idle_poll_timeout_us = 300
        \\io_idle_deep_poll_timeout_us = 0
        \\io_cleanup_interval_ms = 50
        \\processing_cleanup_interval_ms = 8
        \\processing_idle_sleep_us = 500
        \\xsk_health_check_interval_calls = 2000
        \\mgmt_export_interval_ms = 500
        \\mgmt_poll_timeout_ms = 20
        \\mgmt_idle_sleep_ms = 50
        \\uds_umem_ready_timeout_ms = 3000
        \\app_ingress_queue_capacity = 4096
        \\app_aux_queue_capacity = 2048
        \\udp_close_gate_timeout_ms = 50
        \\protocol_command_wait_us = 50
        \\worker_backoff_cap_us = 200
        \\
    ,
        &cfg,
    );
    try std.testing.expectEqual(@as(u32, 3000), cfg.io_idle_deep_block_ms);
    try std.testing.expectEqual(@as(u32, 2), cfg.io_idle_poll_timeout_s);
    try std.testing.expectEqual(@as(u32, 4), cfg.io_idle_deep_poll_timeout_s);
    try std.testing.expectEqual(@as(u32, 300), cfg.io_idle_poll_timeout_us);
    try std.testing.expectEqual(@as(u32, 0), cfg.io_idle_deep_poll_timeout_us);
    try std.testing.expectEqual(@as(u32, 50), cfg.io_cleanup_interval_ms);
    try std.testing.expectEqual(@as(u32, 8), cfg.processing_cleanup_interval_ms);
    try std.testing.expectEqual(@as(u32, 500), cfg.processing_idle_sleep_us);
    try std.testing.expectEqual(@as(u32, 2000), cfg.xsk_health_check_interval_calls);
    try std.testing.expectEqual(@as(u32, 500), cfg.mgmt_export_interval_ms);
    try std.testing.expectEqual(@as(u32, 20), cfg.mgmt_poll_timeout_ms);
    try std.testing.expectEqual(@as(u32, 50), cfg.mgmt_idle_sleep_ms);
    try std.testing.expectEqual(@as(u32, 3000), cfg.uds_umem_ready_timeout_ms);
    try std.testing.expectEqual(@as(u32, 4096), cfg.app_ingress_queue_capacity);
    try std.testing.expectEqual(@as(u32, 2048), cfg.app_aux_queue_capacity);
    try std.testing.expectEqual(@as(u32, 50), cfg.udp_close_gate_timeout_ms);
    try std.testing.expectEqual(@as(u32, 50), cfg.protocol_command_wait_us);
    try std.testing.expectEqual(@as(u32, 200), cfg.worker_backoff_cap_us);
}

test "config_defaults: startup/uds/lifecycle runtime knobs are configurable" {
    const cfg_default = Config{};
    try std.testing.expectEqual(@as(u32, 5000), cfg_default.data_plane_ready_timeout_ms);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.data_plane_ready_short_timeout_ms);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.af_xdp_init_retry_cooldown_ms);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.uds_control_poll_timeout_ms);
    try std.testing.expectEqual(@as(u32, 20), cfg_default.uds_retry_timer_interval_ms);
    try std.testing.expectEqual(@as(u32, 1024), cfg_default.completion_scan_budget);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.time_wait_reclaim_timeout_ms);
    try std.testing.expectEqual(@as(u32, 30000), cfg_default.shutdown_tx_drain_budget_ms);
    try std.testing.expectEqual(@as(u32, 65536), cfg_default.deferred_event_capacity);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.stats_sample_interval_ms);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\data_plane_ready_timeout_ms = 8000
        \\data_plane_ready_short_timeout_ms = 500
        \\af_xdp_init_retry_cooldown_ms = 500
        \\uds_control_poll_timeout_ms = 250
        \\uds_retry_timer_interval_ms = 10
        \\completion_scan_budget = 512
        \\delivery_retry_sleep_us = 2000
        \\delivery_idle_sleep_us = 20
        \\time_wait_reclaim_timeout_ms = 500
        \\shutdown_tx_drain_budget_ms = 10000
        \\protocol_reclaim_budget_cap = 1024
        \\deferred_event_capacity = 32768
        \\stats_sample_interval_ms = 500
        \\stats_idle_sleep_us = 5000
        \\tx_kick_interval_us_cap = 5000
        \\app_owned_packet_max_bytes = 4194304
        \\
    ,
        &cfg,
    );
    try std.testing.expectEqual(@as(u32, 8000), cfg.data_plane_ready_timeout_ms);
    try std.testing.expectEqual(@as(u32, 500), cfg.data_plane_ready_short_timeout_ms);
    try std.testing.expectEqual(@as(u32, 500), cfg.af_xdp_init_retry_cooldown_ms);
    try std.testing.expectEqual(@as(u32, 250), cfg.uds_control_poll_timeout_ms);
    try std.testing.expectEqual(@as(u32, 10), cfg.uds_retry_timer_interval_ms);
    try std.testing.expectEqual(@as(u32, 512), cfg.completion_scan_budget);
    try std.testing.expectEqual(@as(u32, 2000), cfg.delivery_retry_sleep_us);
    try std.testing.expectEqual(@as(u32, 20), cfg.delivery_idle_sleep_us);
    try std.testing.expectEqual(@as(u32, 500), cfg.time_wait_reclaim_timeout_ms);
    try std.testing.expectEqual(@as(u32, 10000), cfg.shutdown_tx_drain_budget_ms);
    try std.testing.expectEqual(@as(u32, 1024), cfg.protocol_reclaim_budget_cap);
    try std.testing.expectEqual(@as(u32, 32768), cfg.deferred_event_capacity);
    try std.testing.expectEqual(@as(u32, 500), cfg.stats_sample_interval_ms);
    try std.testing.expectEqual(@as(u32, 5000), cfg.stats_idle_sleep_us);
    try std.testing.expectEqual(@as(u32, 5000), cfg.tx_kick_interval_us_cap);
    try std.testing.expectEqual(@as(u32, 4194304), cfg.app_owned_packet_max_bytes);
}

test "config_defaults: pressure-aware rebalance stays opt-in and requires the runtime gate" {
    const cfg = Config{};
    try std.testing.expect(!cfg.pressure_aware_rebalance);
    try std.testing.expect(!cfg.pressure_aware_production_enable);
    try std.testing.expectEqual(@as(u32, 1000), cfg.pressure_aware_health_window_ms);
}

test "config_defaults: pressure-aware configuration fails closed for invalid values" {
    var cfg = Config{};
    try parseToml(std.testing.allocator, "[global]\npressure_aware_rebalance = true\npressure_aware_production_enable = true\npressure_aware_health_window_ms = 2500\n", &cfg);
    try std.testing.expect(cfg.pressure_aware_rebalance);
    try std.testing.expect(cfg.pressure_aware_production_enable);
    try std.testing.expectEqual(@as(u32, 2500), cfg.pressure_aware_health_window_ms);
    try std.testing.expectEqual(@as(u32, 1000), parseUnsignedOrDefault("invalid", 1000));
    try std.testing.expect(!parseBool("invalid", false));
    try std.testing.expect(parseBool("invalid", true));
}

test "config_defaults: pressure-aware production enable loads from environment" {
    _ = setenv("ZLSTACK_PRESSURE_AWARE_PRODUCTION_ENABLE", "true", 1);
    defer _ = unsetenv("ZLSTACK_PRESSURE_AWARE_PRODUCTION_ENABLE");
    const cfg = load(std.testing.allocator);
    try std.testing.expect(cfg.pressure_aware_production_enable);
}

test "config_defaults: network identity defaults empty for production override" {
    const cfg = Config{};
    try std.testing.expectEqualStrings("", cfg.iface_ip);
    try std.testing.expectEqualStrings("", cfg.iface_mac);
    try std.testing.expect(!cfg.explicit_iface_ip);
    try std.testing.expect(!cfg.explicit_iface_mac);
}

test "config_defaults: AF_XDP pin paths load from TOML" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var cfg = Config{};
    try parseToml(arena.allocator(),
        \\[af_xdp]
        \\portsmap_pin = "/tmp/zlstack/pins/ports"
        \\port_owners_pin = "/tmp/zlstack/pins/owners"
        \\config_pin = "/tmp/zlstack/pins/config"
    , &cfg);
    try std.testing.expectEqualStrings("/tmp/zlstack/pins/ports", cfg.af_xdp_portsmap_pin.?);
    try std.testing.expectEqualStrings("/tmp/zlstack/pins/owners", cfg.af_xdp_port_owners_pin.?);
    try std.testing.expectEqualStrings("/tmp/zlstack/pins/config", cfg.af_xdp_config_pin.?);
}

test "config_defaults: App descriptor output is fail-closed by default" {
    const cfg = Config{};
    try std.testing.expect(!cfg.app_descriptor_output);
}

test "config_defaults: config parse is idempotent (round-trip consistency)" {
    // 样例使用真实存在的节/键，确保该用例实际覆盖 TOML→Config 映射，
    // 而不是在未知节上做空比较。
    const sample =
        \\[global]
        \\workers = 4
        \\processing_workers = 2
        \\app_shard_count = 2
        \\zero_copy = true
        \\
        \\[af_xdp]
        \\queue_count = 4
        \\rx_entries = 4096
        \\tx_entries = 4096
        \\use_need_wakeup = false
        \\
        \\[zlink]
        \\max_tcp_conn = 8192
        \\ooo_mode = "fast_slots"
    ;
    var a = Config{};
    var b = Config{};
    try parseToml(std.testing.allocator, sample, &a);
    try parseToml(std.testing.allocator, sample, &b);

    // 同一文档两次解析结果必须完全一致（无状态/无环境泄漏）。
    // 仅比较非 allocator 所有权字段，避免释放 parseToml 未 dupe 的默认常量。
    try std.testing.expectEqual(a.workers, b.workers);
    try std.testing.expectEqual(a.processing_workers, b.processing_workers);
    try std.testing.expectEqual(a.app_shard_count, b.app_shard_count);
    try std.testing.expectEqual(a.af_xdp_queue_count, b.af_xdp_queue_count);
    try std.testing.expectEqual(a.zero_copy, b.zero_copy);
    try std.testing.expectEqual(a.max_tcp_conn, b.max_tcp_conn);
    try std.testing.expectEqual(a.ooo_mode, b.ooo_mode);
    try std.testing.expectEqual(a.backend, b.backend);
}

test "config_defaults: debug section and global batch_size are applied" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var cfg = Config{};
    try parseToml(alloc,
        \\[debug]
        \\debug = true
        \\pcap = true
        \\prometheus_enabled = false
        \\prometheus_bind = "127.0.0.1"
        \\prometheus_port = 9201
        \\[global]
        \\batch_size = 1024
        \\diag_path = "/tmp/zlstack-test.diag"
        \\af_xdp_fail_reason_path = "/tmp/af_xdp-test-reason.txt"
        \\
    , &cfg);

    try std.testing.expect(cfg.debug);
    try std.testing.expect(cfg.pcap);
    try std.testing.expect(!cfg.prometheus_enabled);
    try std.testing.expectEqualStrings("127.0.0.1", cfg.prometheus_bind);
    try std.testing.expectEqual(@as(u16, 9201), cfg.prometheus_port);
    try std.testing.expectEqual(@as(u32, 1024), cfg.batch_size);
    try std.testing.expectEqualStrings("/tmp/zlstack-test.diag", cfg.diag_path.?);
    try std.testing.expectEqualStrings("/tmp/af_xdp-test-reason.txt", cfg.af_xdp_fail_reason_path.?);
}

test "config_defaults: unknown TOML keys warn but do not abort the parse" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var cfg = Config{};
    try parseToml(alloc, "[global]\nworkers = 6\nno_such_knob = 1\n", &cfg);
    try std.testing.expectEqual(@as(u16, 6), cfg.workers);
}

test "config_defaults: removed ipc eventfd_debounce_us leaves the schema" {
    // 死键已删除：schema 与结构化配置都不应再声明它，重新出现会走未知键告警路径。
    inline for (std.meta.fields(config.TomlConfig.Ipc)) |f| {
        try std.testing.expect(!std.mem.eql(u8, f.name, "eventfd_debounce_us"));
    }
    inline for (std.meta.fields(config.IpcConfig)) |f| {
        try std.testing.expect(!std.mem.eql(u8, f.name, "eventfd_debounce_us"));
    }
}

test "config_defaults: network explicit configuration flags and auto detection" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var cfg = Config{};
    const sample =
        \\[network]
        \\interface = "ens16f0"
        \\ip = "192.168.2.200"
    ;
    try parseToml(alloc, sample, &cfg);
    try std.testing.expect(cfg.explicit_iface_ip);
    try std.testing.expect(!cfg.explicit_iface_mac);
    try std.testing.expect(!cfg.explicit_iface_gateway);
    try std.testing.expect(!cfg.explicit_iface_mtu);
    try std.testing.expectEqualStrings("192.168.2.200", cfg.iface_ip);
    try std.testing.expectEqualStrings("ens16f0", cfg.af_xdp_iface.?);

    // 针对 net_detect 模块的测试
    const net_detect = @import("../common/net_detect.zig");
    if (net_detect.autoDetectInterface(alloc, "ens16f0")) |detected| {
        try std.testing.expect(detected.mac.len > 0);
        try std.testing.expect(detected.ip.len > 0);
        try std.testing.expect(detected.mtu > 0);
    } else |_| {}
}

test "config_defaults: resource capacity defaults and TOML parsing" {
    const cfg_default = Config{};
    try std.testing.expectEqual(@as(usize, 65536), cfg_default.flow_table_capacity);
    try std.testing.expectEqual(@as(usize, 2048), cfg_default.app_tx_mailbox_capacity);
    try std.testing.expectEqual(@as(u32, 4096), cfg_default.app_tx_quantum_bytes);
    try std.testing.expectEqual(@as(u32, 16384), cfg_default.app_tx_deficit_cap_bytes);
    try std.testing.expectEqual(@as(u32, 8192), cfg_default.app_tx_max_burst_bytes);
    try std.testing.expectEqual(@as(u16, 1), cfg_default.app_tx_default_weight);
    try std.testing.expectEqual(@as(u32, 8), cfg_default.app_tx_control_reserved_packets);
    try std.testing.expectEqual(@as(u32, 16 * 1024), cfg_default.app_tx_control_reserved_bytes);
    try std.testing.expectEqual(@as(usize, 16384), cfg_default.lent_tx_mailbox_capacity);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        "[global]\nflow_table_capacity = 32768\napp_tx_mailbox_capacity = 1024\napp_tx_quantum_bytes = 2048\napp_tx_default_weight = 3\napp_tx_control_reserved_packets = 4\nlent_tx_mailbox_capacity = 8192\n",
        &cfg,
    );
    try std.testing.expectEqual(@as(usize, 32768), cfg.flow_table_capacity);
    try std.testing.expectEqual(@as(usize, 1024), cfg.app_tx_mailbox_capacity);
    try std.testing.expectEqual(@as(u32, 2048), cfg.app_tx_quantum_bytes);
    try std.testing.expectEqual(@as(u16, 3), cfg.app_tx_default_weight);
    try std.testing.expectEqual(@as(u32, 4), cfg.app_tx_control_reserved_packets);
    try std.testing.expectEqual(@as(usize, 8192), cfg.lent_tx_mailbox_capacity);
}

test "config_defaults: idle sleep defaults and TOML parsing" {
    const cfg_default = Config{};
    try std.testing.expectEqual(@as(u32, 16), cfg_default.worker_idle_spin_count);
    try std.testing.expectEqual(@as(u32, 100), cfg_default.worker_idle_sleep_min_us);
    try std.testing.expectEqual(@as(u32, 1000), cfg_default.worker_idle_sleep_med_us);
    try std.testing.expectEqual(@as(u32, 10), cfg_default.worker_idle_sleep_max_ms);
    try std.testing.expectEqual(@as(u64, 1000), cfg_default.io_idle_block_us);

    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\worker_idle_spin_count = 32
        \\worker_idle_sleep_min_us = 50
        \\worker_idle_sleep_med_us = 500
        \\worker_idle_sleep_max_ms = 25
        \\io_idle_block_us = 2000
        \\
    ,
        &cfg,
    );
    try std.testing.expectEqual(@as(u32, 32), cfg.worker_idle_spin_count);
    try std.testing.expectEqual(@as(u32, 50), cfg.worker_idle_sleep_min_us);
    try std.testing.expectEqual(@as(u32, 500), cfg.worker_idle_sleep_med_us);
    try std.testing.expectEqual(@as(u32, 25), cfg.worker_idle_sleep_max_ms);
    try std.testing.expectEqual(@as(u64, 2000), cfg.io_idle_block_us);

    // 兼容别名测试
    var cfg_alias = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\idle_streak_threshold = 8
        \\idle_sleep_min_us = 200
        \\idle_sleep_med_us = 2000
        \\idle_sleep_max_ms = 5
        \\
    ,
        &cfg_alias,
    );
    try std.testing.expectEqual(@as(u32, 8), cfg_alias.worker_idle_spin_count);
    try std.testing.expectEqual(@as(u32, 200), cfg_alias.worker_idle_sleep_min_us);
    try std.testing.expectEqual(@as(u32, 2000), cfg_alias.worker_idle_sleep_med_us);
    try std.testing.expectEqual(@as(u32, 5), cfg_alias.worker_idle_sleep_max_ms);
}

test "config_defaults: typed_rx_zero_copy default is true and configurable" {
    const cfg_default = Config{};
    try std.testing.expect(cfg_default.typed_rx_zero_copy);

    var cfg_disabled = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\typed_rx_zero_copy = false
        \\
    ,
        &cfg_disabled,
    );
    try std.testing.expect(!cfg_disabled.typed_rx_zero_copy);
}

test "config_defaults: af_xdp_zc_policy defaults to prefer and honors toml and env" {
    const cfg_default = Config{};
    try std.testing.expectEqual(config.ZcPolicy.prefer, cfg_default.af_xdp_zc_policy);

    var cfg_req = Config{};
    try parseToml(
        std.testing.allocator,
        \\[af_xdp]
        \\zc_policy = "require"
        \\
    ,
        &cfg_req,
    );
    try std.testing.expectEqual(config.ZcPolicy.require, cfg_req.af_xdp_zc_policy);

    var cfg_allow = Config{};
    try parseToml(
        std.testing.allocator,
        \\[af_xdp]
        \\zc_policy = "allow_copy"
        \\
    ,
        &cfg_allow,
    );
    try std.testing.expectEqual(config.ZcPolicy.allow_copy, cfg_allow.af_xdp_zc_policy);

    _ = setenv("ZLSTACK_AF_XDP_ZC_POLICY", "require", 1);
    defer _ = unsetenv("ZLSTACK_AF_XDP_ZC_POLICY");
    const cfg_env = load(std.testing.allocator);
    try std.testing.expectEqual(config.ZcPolicy.require, cfg_env.af_xdp_zc_policy);
}

test "config_defaults: max_apps defaults to 4 and is clamped to 1..=16" {
    const cfg_default = Config{};
    try std.testing.expectEqual(@as(u16, 4), cfg_default.max_apps);

    var cfg_toml = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\max_apps = 8
        \\
    ,
        &cfg_toml,
    );
    try std.testing.expectEqual(@as(u16, 8), cfg_toml.max_apps);

    var cfg_low = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\max_apps = 0
        \\
    ,
        &cfg_low,
    );
    try std.testing.expectEqual(@as(u16, 1), cfg_low.max_apps);

    var cfg_high = Config{};
    try parseToml(
        std.testing.allocator,
        \\[global]
        \\max_apps = 99
        \\
    ,
        &cfg_high,
    );
    try std.testing.expectEqual(config.max_apps_limit, cfg_high.max_apps);

    _ = setenv("ZLSTACK_MAX_APPS", "6", 1);
    defer _ = unsetenv("ZLSTACK_MAX_APPS");
    const cfg_env = load(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 6), cfg_env.max_apps);
}

test "config_defaults: ioWorkerShardCount tracks max(workers, queue_count)" {
    // App shard 投影基数必须是非 App shard 数，而不是物理队列数：
    // workers > queue_count 时用 queue_count 做基数会让 App 落回 IO 区间。
    var cfg = Config{};
    cfg.backend = .af_xdp;
    cfg.af_xdp_queue_count = 4;

    cfg.workers = 8;
    try std.testing.expectEqual(@as(u16, 8), cfg.ioWorkerShardCount());

    cfg.workers = 2;
    try std.testing.expectEqual(@as(u16, 4), cfg.ioWorkerShardCount());

    cfg.workers = 0;
    try std.testing.expectEqual(@as(u16, 4), cfg.ioWorkerShardCount());

    // 非 AF_XDP/DPDK 后端恒为单队列。
    cfg.backend = .tap;
    cfg.workers = 3;
    try std.testing.expectEqual(@as(u16, 3), cfg.ioWorkerShardCount());
}

test "config_defaults: tcp_congestion_control parses all algorithms from toml and env" {
    var cfg_bbr = Config{};
    try parseToml(std.testing.allocator, "[zlink]\ntcp_congestion_control = \"bbr\"\n", &cfg_bbr);
    try std.testing.expectEqual(config.CongestionControlAlgo.bbr, cfg_bbr.tcp_congestion_control);

    var cfg_bbr2 = Config{};
    try parseToml(std.testing.allocator, "[zlink]\ntcp_congestion_control = \"bbr2\"\n", &cfg_bbr2);
    try std.testing.expectEqual(config.CongestionControlAlgo.bbr2, cfg_bbr2.tcp_congestion_control);

    var cfg_cubic = Config{};
    try parseToml(std.testing.allocator, "[zlink]\ntcp_congestion_control = \"cubic\"\n", &cfg_cubic);
    try std.testing.expectEqual(config.CongestionControlAlgo.cubic, cfg_cubic.tcp_congestion_control);

    var cfg_newreno = Config{};
    try parseToml(std.testing.allocator, "[zlink]\ntcp_congestion_control = \"newreno\"\n", &cfg_newreno);
    try std.testing.expectEqual(config.CongestionControlAlgo.newreno, cfg_newreno.tcp_congestion_control);

    var cfg_noop = Config{};
    try parseToml(std.testing.allocator, "[zlink]\ntcp_congestion_control = \"noop\"\n", &cfg_noop);
    try std.testing.expectEqual(config.CongestionControlAlgo.noop, cfg_noop.tcp_congestion_control);
}

test "config_defaults: DNS configuration is bounded and rejects loopback" {
    var cfg = Config{};
    try std.testing.expectEqual(@as(u8, 0), cfg.dns.server_count);
    try parseToml(std.testing.allocator, "[dns]\nservers = [\"192.0.2.53:53\", \"198.51.100.1:5353\"]\ntimeout_ms = 250\nattempts = 3\n", &cfg);
    try std.testing.expectEqual(@as(u8, 2), cfg.dns.server_count);
    try std.testing.expectEqualSlices(u8, &.{ 192, 0, 2, 53 }, &cfg.dns.servers[0].ipv4);
    try std.testing.expectEqual(@as(u16, 5353), cfg.dns.servers[1].port);
    try std.testing.expectEqual(@as(u32, 250), cfg.dns.timeout_ms);
    try std.testing.expectError(error.InvalidDnsConfig, parseToml(std.testing.allocator, "[dns]\nservers = [\"127.0.0.1:53\"]\n", &cfg));
    try std.testing.expectError(error.InvalidDnsConfig, parseToml(std.testing.allocator, "[dns]\ntimeout_ms = 1\n", &cfg));
    try std.testing.expectEqual(@as(u8, 2), cfg.dns.server_count);
}

test "config_defaults: DNS rejects malformed and unsupported servers" {
    const invalid = [_][]const u8{
        "[dns]\nservers = [\"localhost:53\"]\n",
        "[dns]\nservers = [\"0.0.0.0:53\"]\n",
        "[dns]\nservers = [\"224.0.0.1:53\"]\n",
        "[dns]\nservers = [\"192.0.2.1:0\"]\n",
        "[dns]\nservers = [\"192.0.2.1:53\", \"192.0.2.2:53\", \"192.0.2.3:53\"]\n",
        "[dns]\nattempts = 4\n",
    };
    for (invalid) |input| {
        var cfg = Config{};
        try std.testing.expectError(error.InvalidDnsConfig, parseToml(std.testing.allocator, input, &cfg));
        try std.testing.expectEqual(@as(u8, 0), cfg.dns.server_count);
    }
}

test "config_defaults: af_xdp ring budget accepts the shipped 4-queue profile" {
    var cfg = Config{};
    cfg.af_xdp_queue_count = 4;
    cfg.af_xdp_umem_bytes = 256 * 1024 * 1024;
    cfg.af_xdp_lend_chunks = 16384;
    cfg.af_xdp_rx_entries = 8192;
    cfg.af_xdp_tx_entries = 8192;
    cfg.af_xdp_fill_entries = 16384;
    cfg.af_xdp_comp_entries = 16384;

    const budget = try config.checkAfXdpRingBudget(cfg);
    try std.testing.expectEqual(@as(u64, 65536), budget.num_chunks);
    try std.testing.expect(budget.rx_region_chunks >= 16384);
}

test "config_defaults: af_xdp preflight rejects fill ring larger than RX region" {
    var cfg = Config{};
    cfg.af_xdp_queue_count = 8;
    cfg.af_xdp_umem_bytes = 128 * 1024 * 1024;
    cfg.af_xdp_lend_chunks = 16384;
    cfg.af_xdp_rx_entries = 8192;
    cfg.af_xdp_tx_entries = 8192;
    cfg.af_xdp_fill_entries = 16384;
    cfg.af_xdp_comp_entries = 16384;

    // 8 队列 × 128MiB 时 RX region 只有 8192 chunks，16384 的 Fill Ring 放不下。
    try std.testing.expectError(error.UmemTooSmallForFillRing, config.checkAfXdpRingBudget(cfg));

    cfg.af_xdp_fill_entries = 8192;
    const budget = try config.checkAfXdpRingBudget(cfg);
    try std.testing.expectEqual(@as(u64, 8192), budget.rx_region_chunks);
}

test "config_defaults: af_xdp preflight validates queue count and ring power-of-two" {
    var cfg = Config{};
    cfg.af_xdp_queue_count = 0;
    try std.testing.expectError(error.InvalidQueueCount, config.checkAfXdpRingBudget(cfg));

    cfg.af_xdp_queue_count = 65;
    try std.testing.expectError(error.InvalidQueueCount, config.checkAfXdpRingBudget(cfg));

    cfg.af_xdp_queue_count = 4;
    cfg.af_xdp_fill_entries = 4095; // 非 2 的幂
    try std.testing.expectError(error.InvalidRingEntries, config.checkAfXdpRingBudget(cfg));

    cfg.af_xdp_fill_entries = 0;
    try std.testing.expectError(error.InvalidRingEntries, config.checkAfXdpRingBudget(cfg));
}

test "config_defaults: tcp_defer_pure_ack 默认关闭" {
    // 默认必须 false：保持既有"TX 环为空即立即发独立纯 ACK"的行为不变。
    const cfg_default = Config{};
    try std.testing.expectEqual(false, cfg_default.tcp_defer_pure_ack);
    try std.testing.expectEqual(true, cfg_default.tcp_enable_delayed_ack);
}

test "config_defaults: tcp_defer_pure_ack 可经 [zlink] TOML 双向设置" {
    var cfg = Config{};
    try parseToml(
        std.testing.allocator,
        \\[zlink]
        \\tcp_defer_pure_ack = true
        \\
    ,
        &cfg,
    );
    try std.testing.expectEqual(true, cfg.tcp_defer_pure_ack);

    // 也能显式关闭（覆盖先前已为 true 的值）。
    var cfg_off = Config{};
    cfg_off.tcp_defer_pure_ack = true;
    try parseToml(
        std.testing.allocator,
        \\[zlink]
        \\tcp_defer_pure_ack = false
        \\
    ,
        &cfg_off,
    );
    try std.testing.expectEqual(false, cfg_off.tcp_defer_pure_ack);
}

test "config_defaults: tcp_defer_pure_ack 可经 ZLSTACK_TCP_DEFER_PURE_ACK 覆盖" {
    // 环境变量优先级高于 TOML：applyEnvFieldOverrides 按字段名程序化拼出
    // ZLSTACK_<字段名大写>，因此新增字段无需手写 env 解析即自动可覆盖。
    _ = setenv("ZLSTACK_TCP_DEFER_PURE_ACK", "1", 1);
    defer _ = unsetenv("ZLSTACK_TCP_DEFER_PURE_ACK");
    const cfg_env = load(std.testing.allocator);
    try std.testing.expectEqual(true, cfg_env.tcp_defer_pure_ack);
}

test "config_defaults: ZLSTACK_SHARD_DIRECT enables shard_direct explicitly" {
    _ = setenv("ZLSTACK_SHARD_DIRECT", "1", 1);
    defer _ = unsetenv("ZLSTACK_SHARD_DIRECT");
    const cfg_env = load(std.testing.allocator);
    try std.testing.expect(cfg_env.shard_direct_enabled);
}

test "config_defaults: shard_direct_enabled 可由 TOML [global] 配置" {
    var cfg_on = Config{};
    try parseToml(std.testing.allocator, "[global]\nshard_direct_enabled = true\n", &cfg_on);
    try std.testing.expect(cfg_on.shard_direct_enabled);
    var cfg_off = Config{};
    try parseToml(std.testing.allocator, "[global]\nshard_direct_enabled = false\n", &cfg_off);
    try std.testing.expect(!cfg_off.shard_direct_enabled);
}
