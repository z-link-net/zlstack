//! 运行时调试快照与只读诊断信息结构。
const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");
const rx_batch_mod = @import("../datapath/rx_batch.zig");
const lock_metrics = @import("protocol_lock_metrics.zig");

pub const DebugCompletionInfo = struct {
    typ: @import("zlstack_abi").EventType,
    worker: u16,
    conn_id: ?u64,
    listener_id: ?u64,
};

pub const DebugListenerInfo = struct {
    listener_id: u64,
    worker: u16,
    port: u16,
    active: bool,
    zlink_bound: bool,
    backend_queue_bound: bool,
    xskmap_registered: bool,
    ingress_ready: bool,
    last_error: ?@import("../../core/listener.zig").ListenerRuntimeError,
};

pub const DebugConnInfo = struct {
    conn_id: u64,
    worker: u16,
    listener_id: ?u64,
    local_port: ?u16,
    zlink_bound: bool,
    session_state: @import("../../common/types.zig").SocketState,
    rx_ready: bool,
    tx_ready: bool,
    rx_bytes: usize,
    tx_bytes: usize,
    tcp_state: ?zlink.TcpState,
    remote_ip: u32,
    remote_port: u16,
    local_ip: u32,
};

pub const DebugAfXdpInfo = struct {
    stage_name: []const u8,
    wakeup_count: usize,
    has_open_xsk: bool,
    xsk_fd: i32,
    ifindex: u32,
    bind_attempted: bool,
    bind_ok: bool,
    map_registered: bool,
    queue_id: u32,
    umem_bytes: usize,
    umem_allocated: bool,
    rx_ring_ready: bool,
    tx_ring_ready: bool,
    rx_entries: u32,
    tx_entries: u32,
    poll_fd_calls: usize,
    poll_fd_last_errno: u16,
    bind_last_errno: u16,
    bind_last_flags: u16,
    bind_calls: u32,
    need_wakeup: bool,
    fill_level: usize,
    comp_level: usize,
    rx_seen_packets: usize,
    rx_dropped: usize,
    tx_invalid: usize,
    tx_wakeup_sendto_calls: u64,
    completion_reclaimed: u64,
    tx_ring_full: u64,
    free_ring_full: u64,
    free_ring_deferred_overflow: u64,
    free_ring_reclaim_retries: u64,
    free_ring_reclaim_terminal_fail: u64,
    rx_dropped_sys: u64,
    poll_sys_calls: u64,
    poll_sys_time_total_ns: u64,
    poll_sys_time_max_ns: u64,
    rx_chunk_claim_fail: u64,
    rx_chunk_duplicate: u64,
    rx_chunk_fill_return: u64,
    poll_calls: u64,
};

pub const DebugAppRuntimeSnapshot = struct {
    copied_count: usize = 0,
    total_count: usize = 0,

    pub fn truncated(self: DebugAppRuntimeSnapshot) bool {
        return self.copied_count < self.total_count;
    }
};

pub const APP_SHARD_DIAG_BUCKETS: usize = 16;
pub const LOCK_CALLER_ROLES: usize = lock_metrics.CALLER_COUNT;

pub const DebugAppRuntimeInfo = struct {
    pub const MAX_PHYSICAL_OWNERS: usize = 64;

    /// App 身份始终是逻辑槽位加上其重启代次。
    app_id: u32 = 0,
    runtime_slot: u16 = 0,
    generation: u64 = 0,
    running: bool = false,
    ingress_running: bool = false,
    port_count: usize = 0,
    flow_count: usize = 0,
    ingress_depth: usize = 0,
    completion_depth: usize = 0,
    runtime_data_depth: usize = 0,
    runtime_release_depth: usize = 0,
    pending_accept_depth: usize = 0,
    deferred_completion: bool = false,
    app_runtime_io_lane_count: usize = 0,
    rx_adoptions: u64 = 0,
    rx_spsc_reserve_ok: u64 = 0,
    rx_spsc_reserve_fail: u64 = 0,
    rx_spsc_commit_ok: u64 = 0,
    rx_spsc_commit_fail: u64 = 0,
    rx_spsc_source_detach: u64 = 0,
    rx_spsc_target_consume: u64 = 0,
    rx_spsc_reserved: u64 = 0,
    rx_spsc_committed: u64 = 0,
    rx_spsc_canceled: u64 = 0,
    rx_spsc_pending: u64 = 0,
    rx_spsc_lane_count: usize = 0,
    rx_spsc_ready_lane_count: usize = 0,
    rx_spsc_total_depth: usize = 0,
    rx_spsc_max_depth: usize = 0,
    rx_spsc_total_pops: u64 = 0,
    rx_spsc_schedule_rounds: u64 = 0,
    rx_spsc_scheduled_picks: u64 = 0,
    rx_spsc_rotated_picks: u64 = 0,
    rx_spsc_max_ready_wait_rounds: u64 = 0,
    rx_spsc_ready_wait_violations: u64 = 0,
    rx_spsc_lane_queue_ids: [MAX_PHYSICAL_OWNERS]u32 = [_]u32{0} ** MAX_PHYSICAL_OWNERS,
    rx_spsc_lane_depths: [MAX_PHYSICAL_OWNERS]usize = [_]usize{0} ** MAX_PHYSICAL_OWNERS,
    rx_spsc_lane_capacities: [MAX_PHYSICAL_OWNERS]usize = [_]usize{0} ** MAX_PHYSICAL_OWNERS,
    rx_spsc_lane_pops: [MAX_PHYSICAL_OWNERS]u64 = [_]u64{0} ** MAX_PHYSICAL_OWNERS,
    rx_spsc_lane_max_depths: [MAX_PHYSICAL_OWNERS]usize = [_]usize{0} ** MAX_PHYSICAL_OWNERS,
    protocol_rx_frames: u64 = 0,
    protocol_tx_frames: u64 = 0,
    protocol_tcp_segments: u64 = 0,
    protocol_stage_rx_tcp_payload: u64 = 0,
    protocol_dropped_frames: u64 = 0,
    protocol_rx_dropped_unsupported_proto: u64 = 0,
    protocol_rx_dropped_invalid_frame: u64 = 0,
    protocol_rx_dropped_checksum_fail: u64 = 0,
    protocol_tx_dropped_queue_full: u64 = 0,
    protocol_rx_dropped_batch_fail: u64 = 0,
    protocol_rx_dropped_frame_fail: u64 = 0,
    protocol_rx_dropped_udp_deliver: u64 = 0,
    protocol_listener_lookup_hits: u64 = 0,
    protocol_listener_lookup_misses: u64 = 0,
    protocol_session_lookup_hits: u64 = 0,
    protocol_session_lookup_misses: u64 = 0,
    protocol_stage_rx_tcp_input: u64 = 0,
    protocol_stage_rx_tcp_syn: u64 = 0,
    protocol_stage_tx_push_ok: u64 = 0,
    protocol_stage_tx_push_fail: u64 = 0,
    protocol_tcp_flow_cache_hits: u64 = 0,
    protocol_tcp_flow_cache_misses: u64 = 0,
    protocol_tcp_flow_cache_cross_shard_drops: u64 = 0,
    protocol_tcp_rx_unknown_data_drops: u64 = 0,
    protocol_tcp_last_flow_hits: u64 = 0,
    protocol_event_queue_depth: u64 = 0,
    protocol_event_queue_dropped: u64 = 0,
    protocol_tx_ring_depth: u64 = 0,
    // App 侧数据投递信号：UDS server 实际交付给 App 的 recv_ready 事件数
    // （AppRuntime 架构下 request_begin 在客户端进程递增，服务端不可见；
    // path_event_recv_ready 是服务端唯一可见的 App 数据到达代理）
    path_event_recv_ready: u64 = 0,
    path_event_accept_ready: u64 = 0,
    protocol_lock_sampled_acquires: u64 = 0,
    protocol_lock_contended_acquires: u64 = 0,
    protocol_lock_wait_ns: u64 = 0,
    protocol_lock_sampled_holds: u64 = 0,
    protocol_lock_hold_ns: u64 = 0,
    /// 上述 5 个量的按调用方角色细分（下标序＝lock_metrics.caller_names）。
    /// 聚合字段口径不变，所以历史读数仍可比；本数组只用于定量“观测面取锁占比”。
    protocol_lock_by_caller: [lock_metrics.CALLER_COUNT]lock_metrics.CallerStats =
        std.mem.zeroes([lock_metrics.CALLER_COUNT]lock_metrics.CallerStats),
    /// 跳线程释放或配对失衡导致的不可归因持有量（应常年为 0）。
    protocol_lock_hold_unattributed: u64 = 0,
    protocol_commands_enqueued: u64 = 0,
    protocol_commands_executed: u64 = 0,
    protocol_commands_rejected: u64 = 0,
    protocol_send_batch_commands: u64 = 0,
    protocol_send_batch_items: u64 = 0,
    worker_rounds: u64 = 0,
    worker_busy_rounds: u64 = 0,
    worker_idle_rounds: u64 = 0,
    worker_typed_items: u64 = 0,
    worker_raw_items: u64 = 0,
    worker_drive_calls: u64 = 0,
    worker_effective_drive_calls: u64 = 0,
    worker_timer_late_max_ns: u64 = 0,
    worker_rx_budget_yields: u64 = 0,
    worker_route_budget_yields: u64 = 0,
    worker_event_pressure_yields: u64 = 0,
    worker_rx_ns: u64 = 0,
    worker_route_ns: u64 = 0,
    worker_drive_ns: u64 = 0,
    worker_reclaim_ns: u64 = 0,
    worker_tx_ns: u64 = 0,
    worker_pull_rounds: u64 = 0,
    worker_pull_empty_rounds: u64 = 0,
    worker_pull_nonempty_rounds: u64 = 0,
    worker_pull_lane_scans: u64 = 0,
    worker_pull_items: u64 = 0,
    worker_pull_wait_ns: u64 = 0,
    worker_pull_wake_suppressed: u64 = 0,
    /// D3.7 Shard-Direct copy TX 直消费观测。
    direct_tx_consumed: u64 = 0,
    direct_tx_bytes: u64 = 0,
    direct_tx_dropped: u64 = 0,
    direct_tx_retries: u64 = 0,
    direct_tx_lane_age_ns_sum: u64 = 0,
    direct_tx_lane_age_ns_max: u64 = 0,
    direct_tx_send_ns_sum: u64 = 0,
    direct_tx_send_ns_max: u64 = 0,
    direct_tx_budget_yields: u64 = 0,
    direct_tx_pending_full: u64 = 0,
    direct_tx_pending_max: u64 = 0,
    /// D4.6 RX buffer 本地缓存观测。
    rx_buf_cache_local_hits: u64 = 0,
    rx_buf_cache_refill_batches: u64 = 0,
    rx_buf_cache_refill_starvation: u64 = 0,
    rx_buf_cache_remote_return_batches: u64 = 0,
    rx_buf_cache_remote_return_buffers: u64 = 0,
    rx_buf_cache_occupancy_max: u64 = 0,
    /// P0 所有权/背压观测：执行权冲突按 App 汇总并保留每 shard 分桶。
    exec_owner_busy_total: u64 = 0,
    exec_owner_busy_shards: [APP_SHARD_DIAG_BUCKETS]u64 = [_]u64{0} ** APP_SHARD_DIAG_BUCKETS,
    exec_owner_mismatch_total: u64 = 0,
    exec_mode_mismatch_total: u64 = 0,
    exec_last_busy_callsite: u64 = 0,
    exec_last_busy_entry: u8 = 0,
    exec_last_busy_other_thread: u32 = 0,
    exec_last_busy_this_thread: u32 = 0,
    lock_without_owner_total: u64 = 0,
    last_lock_without_owner_callsite: u64 = 0,
    last_lock_without_owner_role: u8 = 0,
    lock_without_owner_by_role: [lock_metrics.CALLER_COUNT]u64 = [_]u64{0} ** lock_metrics.CALLER_COUNT,
    drain_busy_total: u64 = 0,
    drain_busy_shards: [APP_SHARD_DIAG_BUCKETS]u64 = [_]u64{0} ** APP_SHARD_DIAG_BUCKETS,
    rx_backlog_total: u64 = 0,
    rx_backlog_max_shard: u64 = 0,
    runtime_rx_event_depth: usize = 0,
    rx_ring_age_max_ns: u64 = 0,
    rx_ring_age_samples: u64 = 0,
    tx_retry_count: u64 = 0,
    tx_retry_exhausted: u64 = 0,
    tx_retry_stall_rounds: u64 = 0,
    tx_retry_oldest_age_ns: u64 = 0,
    lent_async_pending: u64 = 0,
    lent_gate_backpressure: u64 = 0,
    lent_slot_backpressure: u64 = 0,
    lent_submitted_batches: u64 = 0,
    lent_reaped_batches: u64 = 0,
    lent_oldest_inflight_ns: u64 = 0,
    lent_inflight_bytes: u64 = 0,
    physical_owner_count: usize = 0,
    physical_owner_queue_ids: [MAX_PHYSICAL_OWNERS]u32 = [_]u32{0} ** MAX_PHYSICAL_OWNERS,
    physical_owner_ids: [MAX_PHYSICAL_OWNERS]u64 = [_]u64{0} ** MAX_PHYSICAL_OWNERS,
    failure_reason: rx_batch_mod.Reason = .none,
};

pub const DebugIoPlaneInfo = struct {
    pub const MAX_PHYSICAL_OWNERS: usize = 64;

    running: bool = false,
    queue_count: u16 = 0,
    physical_owner_count: usize = 0,
    physical_owner_queue_ids: [MAX_PHYSICAL_OWNERS]u32 = [_]u32{0} ** MAX_PHYSICAL_OWNERS,
    physical_owner_ids: [MAX_PHYSICAL_OWNERS]u64 = [_]u64{0} ** MAX_PHYSICAL_OWNERS,
    flow_route_count: usize = 0,
    listener_route_count: usize = 0,
    runtime_count: usize = 0,
    /// QUIC CID 路由表（方案 B，设计评审 20261105）观测面：当前驻留条目数、
    /// 命中/未命中与归属覆盖计数。hits 不涨而 misses 涨说明 dcid_len 配错。
    cid_route_count: usize = 0,
    cid_route_capacity: usize = 0,
    cid_route_hits: u64 = 0,
    cid_route_misses: u64 = 0,
    cid_route_overwritten: u64 = 0,
    failure_reason: rx_batch_mod.Reason = .none,
};

pub const DebugRuntimeInfo = struct {
    requested_backend: config_mod.BackendKind,
    active_backend: config_mod.BackendKind,
    worker_count: usize,
    shard_count: usize,
    conn_count: usize,
    listener_count: usize,
    ingress_ready_listener_count: usize,
    backend_tx_pkts: usize,
    backend_rx_pkts: usize,
    runtime_pending_depth: usize,
    runtime_completion_depth: usize,
    queue_schedule_rounds: u64 = 0,
    queue_schedule_ready_picks: u64 = 0,
    queue_schedule_fallback_picks: u64 = 0,
    queue_schedule_backlog_samples: u64 = 0,
    queue_schedule_backlog_peak: u64 = 0,
    app_runtime_io_rx_batches: u64,
    app_runtime_io_tx_batches: u64,
    pressure_aware_configured: bool,
    pressure_aware_production_enabled: bool,
    pressure_aware_enabled: bool,
    pressure_aware_reason: []const u8,
    detached_pending: usize = 0,
    detached_adopted: usize = 0,
    detached_in_flight: usize = 0,
    detached_done: usize = 0,
    detached_aborted: usize = 0,
    detached_terminal_duplicate: u64 = 0,
    detached_source_unavailable: u64 = 0,
    detached_rebind_blocked: u64 = 0,
};

test "runtime_debug: debug snapshots expose app identity and physical owner without pointers" {
    const app = DebugAppRuntimeInfo{
        .app_id = 7,
        .runtime_slot = 0x8003,
        .generation = 11,
        .physical_owner_count = 1,
        .physical_owner_queue_ids = .{3} ++ [_]u32{0} ** (DebugAppRuntimeInfo.MAX_PHYSICAL_OWNERS - 1),
        .failure_reason = @import("../datapath/rx_batch.zig").Reason.mailbox_full,
    };
    try std.testing.expectEqual(@as(u32, 7), app.app_id);
    try std.testing.expectEqual(@as(u16, 0x8003), app.runtime_slot);
    try std.testing.expectEqual(@as(u64, 11), app.generation);
    try std.testing.expectEqual(@import("../datapath/rx_batch.zig").Reason.mailbox_full, app.failure_reason);
    try std.testing.expectEqual(@as(u32, 3), app.physical_owner_queue_ids[0]);
}

test "runtime_debug: debug io plane snapshot has explicit physical owner count" {
    const plane = DebugIoPlaneInfo{ .running = true, .physical_owner_count = 2, .physical_owner_queue_ids = .{ 4, 5 } ++ [_]u32{0} ** (DebugIoPlaneInfo.MAX_PHYSICAL_OWNERS - 2) };
    try std.testing.expect(plane.running);
    try std.testing.expectEqual(@as(usize, 2), plane.physical_owner_count);
    try std.testing.expectEqual(@as(u32, 5), plane.physical_owner_queue_ids[1]);
}
