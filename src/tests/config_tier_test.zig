//! 配置分层测试模块
const std = @import("std");
const testing = std.testing;
const config = @import("../config.zig");

test "config_tier: config tiering and modularization - extract sub-configs" {
    var cfg = config.Config{};
    cfg.workers = 4;
    cfg.processing_workers = 4;
    cfg.affinity = .core_local;
    cfg.worker_mode = .one_to_one;
    cfg.af_xdp_queue_count = 4;
    cfg.iface_ip = "192.168.2.148";

    const backend = cfg.getBackendConfig();
    try testing.expectEqual(config.BackendKind.tap, backend.kind); // in test mode defaults to .tap
    try testing.expectEqual(@as(u32, 4), backend.af_xdp_queue_count);
    try testing.expectEqualStrings("192.168.2.148", backend.iface_ip);

    const worker = cfg.getWorkerConfig();
    try testing.expectEqual(@as(u16, 4), worker.workers);
    try testing.expectEqual(@as(u16, 4), worker.processing_workers);
    try testing.expectEqual(config.AffinityMode.core_local, worker.affinity);
    try testing.expectEqual(config.WorkerMode.one_to_one, worker.worker_mode);

    const ipc = cfg.getIpcConfig();
    try testing.expect(ipc.max_events > 0);
    try testing.expect(ipc.max_tcp_conn > 0);

    const obs = cfg.getObservabilityConfig();
    try testing.expect(obs.fail_fast);
    try testing.expect(obs.prometheus_enabled);
    try testing.expectEqual(@as(u16, 9100), obs.prometheus_port);
}
