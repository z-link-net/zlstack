//! 测试套件总入口
//! 编译时导入所有单元测试、集成测试和冒烟测试模块，
//! 确保所有测试在构建时被注册到 Zig 测试运行器中。
//!
//! 批次 1 外迁的测试文件按原内联测试的执行相对顺序注册（HEAD 基线
//! config → app_context → app_runtime → app_protocol_runtime → lanes →
//! lease_state → detached_tx_ledger → app_runtime_worker → ingress_router →
//! uds_server），避免共享全局状态（配置单例、UDS 状态等）因顺序改变泄漏。

comptime {
    _ = @import("support/frames.zig");
    _ = @import("support/runtime_probe.zig");
    _ = @import("support/assertions.zig");
    _ = @import("support/af_xdp_probe.zig");
    _ = @import("support/app_probe.zig");
    _ = @import("support/app_runtime_probe.zig");
    _ = @import("unit.zig");
    _ = @import("integration.zig");
    _ = @import("smoke.zig");
    _ = @import("smoke_af_xdp.zig");
    _ = @import("backend_tap_test.zig");
    _ = @import("backend_trait_test.zig");
    // Task 6.2: 软件 RSS Toeplitz 一致性验证
    _ = @import("rss_toeplitz_test.zig");
    // Task 4.3: IPv6 双栈端到端集成测试
    _ = @import("ipv6_dualstack_test.zig");
    _ = @import("core_buffer_test.zig");
    _ = @import("core_completion_test.zig");
    _ = @import("core_scheduler_test.zig");
    _ = @import("fd_table_test.zig");
    _ = @import("dpdk_test.zig");
    _ = @import("runtime_rx_handoff_test.zig");
    _ = @import("rx_production_path_test.zig");
    _ = @import("../io/buffer_lease.zig");
    _ = @import("../io/lease_state.zig");
    _ = @import("../io/detached_tx_ledger.zig");
    _ = @import("detached_tx_lifecycle_test.zig");
    _ = @import("../io/rx_envelope.zig");
    _ = @import("../io/rx_spsc_lane.zig");
    _ = @import("../io/tx_mailbox.zig");
    _ = @import("../io/owner_mailbox.zig");
    _ = @import("../io/tx_envelope.zig");
    _ = @import("../io/shard_direct_primitives.zig");
    _ = @import("../io/shm_buffer_cache.zig");
    _ = @import("../io/app_drr_scheduler.zig");
    _ = @import("../io/queue_owner_drr.zig");
    _ = @import("../io/shard_direct_route.zig");
    _ = @import("../runtime/core/object_identity.zig");
    _ = @import("../runtime/app/app_handle.zig");
    _ = @import("../runtime/datapath/ingress_router.zig");
    _ = @import("../runtime/datapath/udp_route_gate.zig");
    _ = @import("../runtime/app/app_protocol_runtime.zig");
    _ = @import("../runtime/core/stage_scheduler.zig");
    _ = @import("../runtime/app/app_shard.zig");
    _ = @import("../runtime/app/app_runtime_lanes.zig");
    _ = @import("../runtime/app/app_runtime_registry.zig");
    _ = @import("app_runtime_adapter_test.zig");
    _ = @import("app_binding_test.zig");
    _ = @import("lease_accounting_test.zig");
    _ = @import("shard_direct_model_test.zig");
    _ = @import("shard_direct_actor_test.zig");
    _ = @import("output_sink_test.zig");
    _ = @import("../dispatch/descriptor_dispatch.zig");
    _ = @import("../dispatch/flow_scheduler.zig");
    _ = @import("../runtime/app/app_io_lane.zig");
    _ = @import("app_io_lane_test.zig");
    _ = @import("../runtime/core/binding_snapshot.zig");
    _ = @import("../runtime/datapath/rx_owner_command.zig");
    _ = @import("../runtime/datapath/tx_owner_command.zig");
    _ = @import("../ipc/uds/delivery_route.zig");
    // 将服务器级完成/重试回归保留在生产测试图中。
    _ = @import("../ipc/uds/server.zig");
    _ = @import("../ipc/uds/register.zig");
    _ = @import("../ipc/uds/io.zig");
    _ = @import("../ipc/uds/bind.zig");
    _ = @import("../ipc/uds/close_conn.zig");
    _ = @import("../ipc/uds/shard_direct_attach.zig");
    _ = @import("../runtime/app/shard_direct_consume.zig");
    _ = @import("../runtime/app/shard_direct_cleanup.zig");
    _ = @import("../runtime/datapath/lent_tx_accounting.zig");
    _ = @import("config_tier_test.zig");
    _ = @import("../observability/capacity_model.zig");
    _ = @import("../observability/mgmt_writer.zig");
    _ = @import("../runtime/core/shard_gc.zig");
    _ = @import("app_crash_test.zig");
    _ = @import("phase1_perf_test.zig");
    _ = @import("phase2_perf_test.zig");
    // 日志层：RateLimiter 限频语义 + 单调时基契约（item 2 回归守护）。
    _ = @import("../common/log.zig");
    // 数据面热路径日志限流（P2-3）。
    _ = @import("../common/rate_limit_log.zig");
    // 跨仓契约身份（show info 的 Version/MgmtSchema 键名锁定）。
    _ = @import("../common/version.zig");
}
