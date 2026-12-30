//! 管理面输出写出器：App/队列/运行时统计的文本与 JSON 渲染。
const std = @import("std");
const config_access = @import("../config_access.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const stats_mod = @import("stats.zig");
const os_compat = @import("../common/os_compat.zig");
const lock_metrics = @import("../runtime/core/protocol_lock_metrics.zig");
const swallowed = @import("../common/swallowed.zig");
const tx_extra_mod = @import("mgmt_writer_tx_extra.zig");
const lend_queue_mod = @import("../backend/af_xdp/lend_queue.zig");
const mgmt_writer_prometheus_mod = @import("mgmt_writer_prometheus.zig");
const state_obs = @import("../ipc/uds/state_observability.zig");

const DropDiag = struct {
    event_queue_depth: u64,
    event_queue_drop: u64,
    rx_queue_drop: u64,
};

pub fn runtimeDropDiag() DropDiag {
    const runtime = @import("../runtime/core/init.zig");
    const rt = runtime.getOrInit();
    var event_queue_depth: u64 = 0;
    var event_queue_drop: u64 = 0;
    var rx_queue_drop: u64 = 0;
    for (rt.shards) |*shard| {
        if (shard.protocolEngine()) |e| {
            event_queue_depth +%= e.stats.event_queue_depth;
            event_queue_drop +%= e.stats.event_queue_dropped;
            rx_queue_drop +%= e.stats.rx_queue_dropped;
        }
    }
    return .{
        .event_queue_depth = event_queue_depth,
        .event_queue_drop = event_queue_drop,
        .rx_queue_drop = rx_queue_drop,
    };
}

pub fn writeFlowText(writer: anytype) void {
    const s = stats_mod.globalStats().snapshot();
    const dropped = af_xdp.debugDropCount() + af_xdp.debugRxDropped() + af_xdp.debugTxInvalid() + s.errors;
    writer.print(
        "ingress_packets={d}\nprocessing_packets={d}\negress_packets={d}\ndropped_packets={d}\n",
        .{ s.rx_packets, s.stage.app_handler_calls, s.tx_packets, dropped },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeQueueText(writer: anytype) void {
    const q = af_xdp.debugQueueTelemetry(config_access.get().af_xdp_queue);
    // capacity 字段与 occupancy 同帧下发：CLI 侧禁止再用假设容量计算水位百分比
    // （假设值与 TOML af_xdp.rx_entries 等覆盖值可能差 16 倍以上）。
    writer.print(
        "rx_ring_occupancy={d}\ntx_ring_occupancy={d}\nfill_ring_occupancy={d}\ncompletion_ring_occupancy={d}\nmirror_ring_occupancy={d}\nfree_ring_occupancy={d}\nrx_capacity={d}\ntx_capacity={d}\nfill_capacity={d}\ncomp_capacity={d}\n",
        .{
            q.rx_ring_occupancy,
            q.tx_ring_occupancy,
            q.fill_ring_occupancy,
            q.completion_ring_occupancy,
            q.mirror_ring_occupancy,
            q.free_ring_occupancy,
            config_access.get().af_xdp_rx_entries,
            config_access.get().af_xdp_tx_entries,
            config_access.get().af_xdp_fill_entries,
            config_access.get().af_xdp_comp_entries,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeBatchText(writer: anytype) void {
    const b = stats_mod.globalBatchStats().snapshot();
    const avg: u64 = if (b.rx_samples > 0) b.rx_total / b.rx_samples else 0;
    const p95: u64 = estimateRxBatchP95(b);
    writer.print(
        "avg_batch={d}\np95_batch={d}\nmax_batch={d}\nsamples={d}\n",
        .{ avg, p95, b.rx_max, b.rx_samples },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeWakeupText(writer: anytype) void {
    writer.print(
        "poll_calls={d}\npoll_wake_count={d}\nempty_wakeup_count={d}\nfutex_wake_count={d}\n",
        .{
            af_xdp.debugPollCalls(),
            af_xdp.debugPollWakeCount(),
            af_xdp.debugEmptyWakeupCount(),
            @as(u64, 0),
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeDropText(writer: anytype) void {
    const s = stats_mod.globalStats().snapshot();
    const drop_diag = runtimeDropDiag();
    writer.print(
        "drop_total={d}\nrx_drop={d}\ntx_drop={d}\nerrors={d}\nevent_queue_depth={d}\nevent_queue_drop={d}\nrx_queue_drop={d}\n",
        .{
            af_xdp.debugDropCount() + af_xdp.debugRxDropped() + af_xdp.debugTxInvalid() + s.errors,
            af_xdp.debugRxDropped(),
            af_xdp.debugTxInvalid() + af_xdp.debugDropCount(),
            s.errors,
            drop_diag.event_queue_depth,
            drop_diag.event_queue_drop,
            drop_diag.rx_queue_drop,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeStageText(writer: anytype) void {
    const st = stats_mod.globalStats().snapshot().stage;
    writer.print(
        "poll_calls={d}\npoll_ns={d}\nbackend_rx_calls={d}\nbackend_rx_ns={d}\nzlink_ingest_calls={d}\nzlink_ingest_ns={d}\napp_recv_calls={d}\napp_recv_ns={d}\napp_parse_calls={d}\napp_parse_ns={d}\napp_handler_calls={d}\napp_handler_ns={d}\napp_pipeline_steps={d}\nforward_shm_control_events={d}\nforward_shm_data_events={d}\nrx_poll_yields={d}\ningest_budget_yields={d}\nadvance_budget_yields={d}\nevent_budget_yields={d}\ntx_budget_yields={d}\nreclaim_budget_yields={d}\nadvance_time_budget_exceeded={d}\nstage_consecutive_rounds={d}\nstage_backlog_on_yield={d}\nstage_rx_inclusive_ns={d}\nstage_protocol_inclusive_ns={d}\nstage_event_inclusive_ns={d}\nstage_tx_inclusive_ns={d}\nprotocol_progress_stall={d}\nevent_starvation={d}\ntx_starvation={d}\n",
        .{
            st.poll_calls,               st.poll_ns,
            st.backend_rx_calls,         st.backend_rx_ns,
            st.zlink_ingest_calls,       st.zlink_ingest_ns,
            st.app_recv_calls,           st.app_recv_ns,
            st.app_parse_calls,          st.app_parse_ns,
            st.app_handler_calls,        st.app_handler_ns,
            st.app_pipeline_steps,       st.forward_shm_control_events,
            st.forward_shm_data_events,  st.rx_poll_yields,
            st.ingest_budget_yields,     st.advance_budget_yields,
            st.event_budget_yields,      st.tx_budget_yields,
            st.reclaim_budget_yields,    st.advance_time_budget_exceeded,
            st.stage_consecutive_rounds, st.stage_backlog_on_yield,
            st.stage_rx_inclusive_ns,    st.stage_protocol_inclusive_ns,
            st.stage_event_inclusive_ns, st.stage_tx_inclusive_ns,
            st.protocol_progress_stall,  st.event_starvation,
            st.tx_starvation,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "pending_replay_hits={d}\npending_replay_requeues={d}\npending_replay_clears={d}\npending_replay_duplicates={d}\napp_send_attempts={d}\napp_send_wouldblock={d}\ncompletion_send_ready_calls={d}\napp_send_calls={d}\napp_send_ns={d}\nzig_api_send_calls={d}\nzig_api_recv_calls={d}\ntx_flush_iterations={d}\ntx_flush_empty_breaks={d}\ntx_flush_poll_calls={d}\ntx_flush_poll_ns={d}\ntx_flush_engine_ns={d}\n",
        .{
            st.pending_replay_hits,         st.pending_replay_requeues,
            st.pending_replay_clears,       st.pending_replay_duplicates,
            st.app_send_attempts,           st.app_send_wouldblock,
            st.completion_send_ready_calls, st.app_send_calls,
            st.app_send_ns,                 st.zig_api_send_calls,
            st.zig_api_recv_calls,          st.tx_flush_iterations,
            st.tx_flush_empty_breaks,       st.tx_flush_poll_calls,
            st.tx_flush_poll_ns,            st.tx_flush_engine_ns,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "tx_backend_send_calls={d}\ntx_backend_send_ns={d}\ntx_backend_send_pkts={d}\ntx_backend_send_partial={d}\n",
        .{ st.tx_backend_send_calls, st.tx_backend_send_ns, st.tx_backend_send_pkts, st.tx_backend_send_partial },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

/// 类型化 AppRuntime 与兼容路径的只读端到端计数器。
pub fn writePipelineText(writer: anytype) void {
    const p = @import("pipeline_counters.zig").snapshot();
    writePipelineField(writer, "rx_packets", p.rx_packets);
    writePipelineField(writer, "rx_ipv4", p.rx_ipv4);
    writePipelineField(writer, "rx_tcp", p.rx_tcp);
    writePipelineField(writer, "tcp_syn", p.tcp_syn);
    writePipelineField(writer, "listener_match", p.listener_match);
    writePipelineField(writer, "socket_create", p.socket_create);
    writePipelineField(writer, "accept_ready_drained", p.accept_ready_drained);
    writePipelineField(writer, "accept_completion_pushed", p.accept_completion_pushed);
    writePipelineField(writer, "accept_ipc_pop", p.accept_ipc_pop);
    writePipelineField(writer, "accept_publish", p.accept_publish);
    writePipelineField(writer, "accept_consume", p.accept_consume);
    writePipelineField(writer, "connected_drained", p.connected_drained);
    writePipelineField(writer, "connected_completion_pushed", p.connected_completion_pushed);
    writePipelineField(writer, "connected_forwarded", p.connected_forwarded);
    writePipelineField(writer, "connected_consumed", p.connected_consumed);
    writePipelineField(writer, "recv_ready_drained", p.recv_ready_drained);
    writePipelineField(writer, "recv_ready_forwarded", p.recv_ready_forwarded);
    writePipelineField(writer, "recv_ready_consumed", p.recv_ready_consumed);
    writePipelineField(writer, "closed_drained", p.closed_drained);
    writePipelineField(writer, "closed_forwarded", p.closed_forwarded);
    writePipelineField(writer, "closed_consumed", p.closed_consumed);
    writePipelineField(writer, "completion_push_ok", p.completion_push_ok);
    writePipelineField(writer, "completion_push_full", p.completion_push_full);
    writePipelineField(writer, "shm_push_ok", p.shm_push_ok);
    writePipelineField(writer, "shm_push_fail", p.shm_push_fail);
    writePipelineField(writer, "request_begin", p.request_begin);
    writePipelineField(writer, "response_send", p.response_send);
    writePipelineField(writer, "tx_kick", p.tx_kick);
    writePipelineField(writer, "tx_enqueue", p.tx_enqueue);
    writePipelineField(writer, "tx_alloc", p.tx_alloc);
    writePipelineField(writer, "tx_submit", p.tx_submit);
    writePipelineField(writer, "cq_completion", p.cq_completion);
    writePipelineField(writer, "tx_recycled", p.tx_recycled);
    writePipelineField(writer, "tx_free", p.tx_free);
    writePipelineField(writer, "tx_invalid", p.tx_invalid);
    writePipelineField(writer, "tx_ring_full", p.tx_ring_full);
    writePipelineField(writer, "rx_recycled", p.rx_recycled);
    writePipelineField(writer, "conn_alloc", p.conn_alloc);
    writePipelineField(writer, "conn_established", p.conn_established);
    writePipelineField(writer, "conn_close", p.conn_close);
    writePipelineField(writer, "conn_destroy", p.conn_destroy);
    writePipelineField(writer, "ctrl_accept_received", p.ctrl_accept_received);
    writePipelineField(writer, "ctrl_accept_processed", p.ctrl_accept_processed);
    writePipelineField(writer, "ctrl_accept_failed", p.ctrl_accept_failed);
    writePipelineField(writer, "ctrl_accept_would_block", p.ctrl_accept_would_block);
    writePipelineField(writer, "ctrl_accept_bad_fd", p.ctrl_accept_bad_fd);
    writePipelineField(writer, "ctrl_accept_stale_generation", p.ctrl_accept_stale_generation);
    writePipelineField(writer, "ctrl_accept_listener_not_found", p.ctrl_accept_listener_not_found);
    writePipelineField(writer, "ctrl_accept_other", p.ctrl_accept_other);
    writePipelineField(writer, "ctrl_close_received", p.ctrl_close_received);
    writePipelineField(writer, "ctrl_close_processed", p.ctrl_close_processed);
    writePipelineField(writer, "delivery_batch_calls", p.delivery_batch_calls);
    writePipelineField(writer, "delivery_batch_items", p.delivery_batch_items);
    writePipelineField(writer, "delivery_batch_max", p.delivery_batch_max);
    writePipelineField(writer, "delivery_retry_items", p.delivery_retry_items);
    writePipelineField(writer, "delivery_pending_items", p.delivery_pending_items);

    // 上方的遗留全局计数器不包含类型化 AppRuntime
    // 协议 owner。导出一个显式命名空间化的聚合，避免
    // 兼容路径中的零被误认为类型化路径停滞。
    const rt = @import("../runtime/core/init.zig").getOrInit();
    var infos: [16]@import("../runtime/core/runtime_debug.zig").DebugAppRuntimeInfo = undefined;
    const snapshot = rt.debugAppRuntimeSnapshot(infos[0..]);
    var protocol_rx: u64 = 0;
    var protocol_tx: u64 = 0;
    var protocol_tcp: u64 = 0;
    var protocol_drop: u64 = 0;
    var drop_unsupported: u64 = 0;
    var drop_invalid: u64 = 0;
    var drop_checksum: u64 = 0;
    var drop_tx_full: u64 = 0;
    var drop_batch: u64 = 0;
    var drop_frame: u64 = 0;
    var drop_udp: u64 = 0;
    var listener_hits: u64 = 0;
    var listener_misses: u64 = 0;
    var tx_push_ok: u64 = 0;
    var tx_push_fail: u64 = 0;
    var worker_rounds: u64 = 0;
    var worker_typed: u64 = 0;
    var worker_raw: u64 = 0;
    var worker_drive: u64 = 0;
    var ingress_depth: u64 = 0;
    var completion_depth: u64 = 0;
    var event_queue_depth: u64 = 0;
    var event_queue_dropped: u64 = 0;
    var tx_ring_depth: u64 = 0;
    for (infos[0..snapshot.copied_count]) |info| {
        protocol_rx +%= info.protocol_rx_frames;
        protocol_tx +%= info.protocol_tx_frames;
        protocol_tcp +%= info.protocol_tcp_segments;
        protocol_drop +%= info.protocol_dropped_frames;
        drop_unsupported +%= info.protocol_rx_dropped_unsupported_proto;
        drop_invalid +%= info.protocol_rx_dropped_invalid_frame;
        drop_checksum +%= info.protocol_rx_dropped_checksum_fail;
        drop_tx_full +%= info.protocol_tx_dropped_queue_full;
        drop_batch +%= info.protocol_rx_dropped_batch_fail;
        drop_frame +%= info.protocol_rx_dropped_frame_fail;
        drop_udp +%= info.protocol_rx_dropped_udp_deliver;
        listener_hits +%= info.protocol_listener_lookup_hits;
        listener_misses +%= info.protocol_listener_lookup_misses;
        tx_push_ok +%= info.protocol_stage_tx_push_ok;
        tx_push_fail +%= info.protocol_stage_tx_push_fail;
        worker_rounds +%= info.worker_rounds;
        worker_typed +%= info.worker_typed_items;
        worker_raw +%= info.worker_raw_items;
        worker_drive +%= info.worker_drive_calls;
        ingress_depth +%= info.ingress_depth;
        completion_depth +%= info.completion_depth;
        event_queue_depth +%= info.protocol_event_queue_depth;
        event_queue_dropped +%= info.protocol_event_queue_dropped;
        tx_ring_depth +%= info.protocol_tx_ring_depth;
    }
    writePipelineField(writer, "app_runtime_count", snapshot.copied_count);
    writePipelineField(writer, "app_runtime_protocol_rx", protocol_rx);
    writePipelineField(writer, "app_runtime_protocol_tx", protocol_tx);
    writePipelineField(writer, "app_runtime_protocol_tcp", protocol_tcp);
    writePipelineField(writer, "app_runtime_protocol_drop", protocol_drop);
    writePipelineField(writer, "app_runtime_drop_unsupported_proto", drop_unsupported);
    writePipelineField(writer, "app_runtime_drop_invalid_frame", drop_invalid);
    writePipelineField(writer, "app_runtime_drop_checksum_fail", drop_checksum);
    writePipelineField(writer, "app_runtime_drop_tx_queue_full", drop_tx_full);
    writePipelineField(writer, "app_runtime_drop_batch_fail", drop_batch);
    writePipelineField(writer, "app_runtime_drop_frame_fail", drop_frame);
    writePipelineField(writer, "app_runtime_drop_udp_deliver", drop_udp);
    writePipelineField(writer, "app_runtime_listener_hits", listener_hits);
    writePipelineField(writer, "app_runtime_listener_misses", listener_misses);
    writePipelineField(writer, "app_runtime_tx_push_ok", tx_push_ok);
    writePipelineField(writer, "app_runtime_tx_push_fail", tx_push_fail);
    writePipelineField(writer, "app_runtime_worker_rounds", worker_rounds);
    writePipelineField(writer, "app_runtime_worker_typed", worker_typed);
    writePipelineField(writer, "app_runtime_worker_raw", worker_raw);
    writePipelineField(writer, "app_runtime_worker_drive", worker_drive);
    writePipelineField(writer, "app_runtime_ingress_depth", ingress_depth);
    writePipelineField(writer, "app_runtime_completion_depth", completion_depth);
    writePipelineField(writer, "app_runtime_event_queue_depth", event_queue_depth);
    writePipelineField(writer, "app_runtime_event_queue_dropped", event_queue_dropped);
    writePipelineField(writer, "app_runtime_tx_ring_depth", tx_ring_depth);
    writePipelineField(writer, "app_runtime_event_queue_depth", event_queue_depth);
    writePipelineField(writer, "app_runtime_event_queue_dropped", event_queue_dropped);
    writePipelineField(writer, "app_runtime_tx_ring_depth", tx_ring_depth);
    const execution = @import("execution_path_counters.zig").snapshot();
    writePipelineField(writer, "execution_typed", execution.typed);
    writePipelineField(writer, "execution_raw", execution.raw);
    writePipelineField(writer, "execution_legacy", execution.legacy);
    writePipelineField(writer, "execution_protocol_owner_queue", execution.queue_owner);
    writePipelineField(writer, "execution_protocol_owner_app_runtime", execution.app_runtime);
    writePipelineField(writer, "execution_protocol_owner_compatibility", execution.compatibility);
    writePipelineField(writer, "execution_queue_owner_protocol_drives", execution.queue_owner_protocol_drives);
    writePipelineField(writer, "execution_app_shard_protocol_drives", execution.app_shard_protocol_drives);
    writePipelineField(writer, "execution_protocol_owner_mismatch", execution.protocol_owner_mismatch);
    writePipelineField(writer, "execution_duplicate_ingest", execution.duplicate_ingest);
    writePipelineField(writer, "execution_unaccounted_release", execution.unaccounted_release);
    writePipelineField(writer, "execution_tx_capability_degraded", execution.tx_capability_degraded);
    writePipelineField(writer, "config_rx_spsc", if (config_access.get().rx_spsc) 1 else 0);
    writePipelineField(writer, "config_app_shard_protocol_owner", if (config_access.get().app_shard_protocol_owner) 1 else 0);
    writePipelineField(writer, "config_typed_tx_descriptor", if (config_access.get().typed_tx_descriptor) 1 else 0);
    const schedule = rt.queueScheduleAccounting();
    writePipelineField(writer, "queue_schedule_rounds", schedule.rounds);
    writePipelineField(writer, "queue_schedule_ready_picks", schedule.ready_picks);
    writePipelineField(writer, "queue_schedule_fallback_picks", schedule.fallback_picks);
    writePipelineField(writer, "queue_schedule_backlog_samples", schedule.backlog_samples);
    writePipelineField(writer, "queue_schedule_backlog_peak", schedule.backlog_peak);
    // B5 NUMA 观测：NIC node/probe 降级原因/绑定节点/UMEM 实际页位置（cli --raw conn-stats 可读）。
    const numa = af_xdp.numaTopology();
    writer.print("numa_nic_node={d}\nnuma_probe={d}\nnuma_bound_node={d}\n", .{ numa.nic_node, @intFromEnum(numa.probe), numa.bound_node }) catch {
        swallowed.note(.mgmt_io);
    };
    writePipelineField(writer, "numa_pages_sampled", numa.pages.sampled);
    writePipelineField(writer, "numa_pages_node0", numa.pages.node0);
    writePipelineField(writer, "numa_pages_node1", numa.pages.node1);
    writePipelineField(writer, "numa_pages_other", numa.pages.other);
    writePipelineField(writer, "numa_pages_errors", numa.pages.errors);
    writePipelineField(writer, "numa_query_status", @intFromEnum(numa.pages.status));
}

fn writePipelineField(writer: anytype, name: []const u8, value: u64) void {
    writer.print("{s}={d}\n", .{ name, value }) catch {
        swallowed.note(.mgmt_io);
    };
}

/// UMEM lend 池聚合快照（跨 queue 求和）。无仲裁器时返回 null = 借出池未启用，
/// 此时不得下发零值，否则观测端会把“未启用”误读为“已启用但健康”。
const LendSnapshot = struct {
    active: bool,
    zero_copy: bool,
    free: u64,
    count: u64,
    high: u64,
    low: u64,
    switches: u64,
};

fn lendSnapshot() ?LendSnapshot {
    var have = false;
    var snap: LendSnapshot = .{
        .active = false,
        .zero_copy = true,
        .free = 0,
        .count = 0,
        .high = 0,
        .low = 0,
        .switches = 0,
    };
    var q_idx: u32 = 0;
    while (q_idx < af_xdp.MAX_QUEUES) : (q_idx += 1) {
        const arbiter = af_xdp.getLendArbiter(q_idx) orelse continue;
        const arb = arbiter.snapshot();
        have = true;
        snap.active = snap.active or arb.active;
        if (arb.mode != .zero_copy) snap.zero_copy = false;
        snap.free += arb.free;
        snap.count += arb.lend_count;
        snap.high += arb.high_watermark;
        snap.low += arb.low_watermark;
        snap.switches += arb.switches;
    }
    return if (have) snap else null;
}

/// 由物理 QueueOwner 拥有的运行期生命周期计数器。drained 与
/// bytes 仅在借出的 UMEM PacketBuf 进入引擎 TX 环后推进。
/// 字节数统计完整帧，包括链路/网络/传输头。
const AppLentAccounting = struct {
    queue_owners: u64 = 0,
    drained: u64 = 0,
    bytes: u64 = 0,
    invalid_drops: u64 = 0,
    ring_drops: u64 = 0,
    /// D4.7 物理在途与提交→DMA 完成延迟（静态观测基线）。
    inflight_frames: u64 = 0,
    inflight_bytes: u64 = 0,
    completion_samples: u64 = 0,
    completion_ns_sum: u64 = 0,
    completion_ns_max: u64 = 0,
};

const AppLentWorkerSnapshot = struct {
    is_io_worker: bool,
    drained: u64,
    bytes: u64,
    invalid_drops: u64,
    ring_drops: u64,
    inflight_frames: u64,
    inflight_bytes: u64,
    completion_samples: u64,
    completion_ns_sum: u64,
    completion_ns_max: u64,
};

fn addAppLentWorkerSnapshot(total: *AppLentAccounting, worker: AppLentWorkerSnapshot) void {
    if (!worker.is_io_worker) return;
    total.queue_owners += 1;
    total.drained +%= worker.drained;
    total.bytes +%= worker.bytes;
    total.invalid_drops +%= worker.invalid_drops;
    total.ring_drops +%= worker.ring_drops;
    total.inflight_frames +%= worker.inflight_frames;
    total.inflight_bytes +%= worker.inflight_bytes;
    total.completion_samples +%= worker.completion_samples;
    total.completion_ns_sum +%= worker.completion_ns_sum;
    total.completion_ns_max = @max(total.completion_ns_max, worker.completion_ns_max);
}

fn appLentRuntimeAccounting() ?AppLentAccounting {
    const runtime = @import("../runtime/core/init.zig");
    const rt = runtime.getOrNull() orelse return null;
    var total = AppLentAccounting{};
    for (rt.shards) |*shard| {
        const lent_stats = shard.lent_tx_accounting.snapshot();
        addAppLentWorkerSnapshot(&total, .{
            .is_io_worker = shard.is_io_worker,
            .drained = shard.app_lent_drained.load(.monotonic),
            .bytes = shard.app_lent_bytes.load(.monotonic),
            .invalid_drops = shard.app_lent_invalid_drops.load(.monotonic),
            .ring_drops = shard.app_lent_ring_drops.load(.monotonic),
            .inflight_frames = lent_stats.inflight_frames,
            .inflight_bytes = lent_stats.inflight_bytes,
            .completion_samples = lent_stats.completion_samples,
            .completion_ns_sum = lent_stats.completion_ns_sum,
            .completion_ns_max = lent_stats.completion_ns_max,
        });
    }
    return total;
}

fn writeAppLentAccountingText(writer: anytype, accounting: ?AppLentAccounting) void {
    if (accounting) |value| {
        writer.print(
            "app_lent_present=1\napp_lent_scope=physical_queue_owner_runtime\napp_lent_queue_owners={d}\napp_lent_drained={d}\napp_lent_bytes={d}\napp_lent_invalid_drops={d}\napp_lent_ring_drops={d}\napp_lent_inflight_frames={d}\napp_lent_inflight_bytes={d}\napp_lent_completion_samples={d}\napp_lent_completion_ns_sum={d}\napp_lent_completion_ns_max={d}\n",
            .{ value.queue_owners, value.drained, value.bytes, value.invalid_drops, value.ring_drops, value.inflight_frames, value.inflight_bytes, value.completion_samples, value.completion_ns_sum, value.completion_ns_max },
        ) catch {
            swallowed.note(.mgmt_io);
        };
    } else {
        writer.writeAll("app_lent_present=0\napp_lent_scope=physical_queue_owner_runtime\n") catch {
            swallowed.note(.mgmt_io);
        };
    }
}

fn writeAppLentAccountingJson(writer: anytype, accounting: ?AppLentAccounting) void {
    if (accounting) |value| {
        writer.print(
            "{{\"present\":true,\"scope\":\"physical_queue_owner_runtime\",\"queue_owners\":{d},\"app_lent_drained\":{d},\"app_lent_bytes\":{d},\"app_lent_invalid_drops\":{d},\"app_lent_ring_drops\":{d},\"app_lent_inflight_frames\":{d},\"app_lent_inflight_bytes\":{d},\"app_lent_completion_samples\":{d},\"app_lent_completion_ns_sum\":{d},\"app_lent_completion_ns_max\":{d}}}",
            .{ value.queue_owners, value.drained, value.bytes, value.invalid_drops, value.ring_drops, value.inflight_frames, value.inflight_bytes, value.completion_samples, value.completion_ns_sum, value.completion_ns_max },
        ) catch {
            swallowed.note(.mgmt_io);
        };
    } else {
        writer.writeAll("{\"present\":false,\"scope\":\"physical_queue_owner_runtime\",\"queue_owners\":null,\"app_lent_drained\":null,\"app_lent_bytes\":null,\"app_lent_invalid_drops\":null,\"app_lent_ring_drops\":null,\"app_lent_inflight_frames\":null,\"app_lent_inflight_bytes\":null,\"app_lent_completion_samples\":null,\"app_lent_completion_ns_sum\":null,\"app_lent_completion_ns_max\":null}") catch {
            swallowed.note(.mgmt_io);
        };
    }
}

pub fn writeTxText(writer: anytype) void {
    const s = stats_mod.globalStats().snapshot();
    const q = af_xdp.debugQueueTelemetry(config_access.get().af_xdp_queue);
    const tx_copy = af_xdp.debugTxCopyTelemetry();
    const rt = @import("../runtime/core/init.zig").getOrInit();
    const app_tx = rt.appTxAccounting();
    // ── SHM delivery queue / flush batch 观测 ──
    const dq_sum = state_obs.counters.delivery_queue_depth_sum.load(.monotonic);
    const dq_samples = state_obs.counters.delivery_queue_depth_samples.load(.monotonic);
    const dq_max = state_obs.counters.delivery_queue_depth_max.load(.monotonic);
    const dq_avg: u64 = if (dq_samples > 0) dq_sum / dq_samples else 0;
    const fi = state_obs.counters.tx_flush_items.load(.monotonic);
    const fd = state_obs.counters.tx_flush_dispatched.load(.monotonic);
    const flush_avg_batch: u64 = if (fd > 0) fi / fd else 0;
    const lent_tx_dispatch = tx_extra_mod.lentTxDispatchCounters();
    const app_lent = appLentRuntimeAccounting();
    writer.print(
        "tx_packets={d}\ntx_bytes={d}\ntx_ring_occupancy={d}\ncompletion_ring_occupancy={d}\ncopy_calls={d}\ncopy_bytes={d}\ncopy_len_le_64={d}\ncopy_len_65_128={d}\ncopy_len_129_512={d}\ncopy_len_gt_512={d}\napp_tx_mode={s}\napp_tx_typed_enqueued={d}\napp_tx_typed_dequeued={d}\napp_tx_typed_pending={d}\napp_tx_typed_mailbox_drops={d}\napp_tx_typed_validation_drops={d}\napp_tx_typed_drained={d}\napp_tx_typed_bytes={d}\napp_tx_typed_fair_served_descriptors={d}\napp_tx_typed_fair_served_bytes={d}\napp_tx_typed_fair_budget_yields={d}\napp_tx_copy_enqueued={d}\napp_tx_copy_dequeued={d}\napp_tx_copy_pending={d}\napp_tx_copy_mailbox_drops={d}\napp_tx_copy_drained={d}\napp_tx_copy_ring_drops={d}\ndelivery_queue_depth_avg={d}\ndelivery_queue_depth_max={d}\ndelivery_queue_depth_samples={d}\nflush_avg_batch={d}\nflush_items={d}\n",
        .{
            s.tx_packets,
            s.tx_bytes,
            q.tx_ring_occupancy,
            q.completion_ring_occupancy,
            tx_copy.copy_calls,
            tx_copy.copy_bytes,
            tx_copy.copy_len_le_64,
            tx_copy.copy_len_65_128,
            tx_copy.copy_len_129_512,
            tx_copy.copy_len_gt_512,
            if (config_access.get().typed_tx_descriptor) "typed_descriptor" else "compat_copy",
            app_tx.typed_enqueued,
            app_tx.typed_dequeued,
            app_tx.typed_pending,
            app_tx.typed_mailbox_drops,
            app_tx.typed_validation_drops,
            app_tx.typed_drained,
            app_tx.typed_bytes,
            app_tx.typed_fair_served_descriptors,
            app_tx.typed_fair_served_bytes,
            app_tx.typed_fair_budget_yields,
            app_tx.copy_enqueued,
            app_tx.copy_dequeued,
            app_tx.copy_pending,
            app_tx.copy_mailbox_drops,
            app_tx.copy_drained,
            app_tx.copy_ring_drops,
            dq_avg,
            dq_max,
            dq_samples,
            flush_avg_batch,
            fi,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    tx_extra_mod.writeLentTxDispatchCountersText(writer, lent_tx_dispatch);
    // B5 链路证实：UDP TX dispatch 入口计数（与 tx_submit 结局成对）。
    writer.print("tx_udp_dispatched={d}\n", .{state_obs.counters.tx_udp_dispatched.load(.monotonic)}) catch {
        swallowed.note(.mgmt_io);
    };
    writeAppLentAccountingText(writer, app_lent);

    // ── UMEM lend 池与双水位迟滞仲裁器（Phase 8 / Task 12.4 观测接入）──
    // 仅在存在仲裁器时下发字段；无借出池/旧配置时整段缺省，
    // CLI 据此显示「daemon 未下发」而不是把缺失键当成健康零值。
    if (lendSnapshot()) |lend| {
        const mode: u8 = if (lend.active and lend.zero_copy) 1 else 0;
        writer.print(
            "lend_present=1\nlend_active={d}\nlend_mode={d}\nlend_free={d}\nlend_count={d}\nlend_high={d}\nlend_low={d}\nlend_switches={d}\n",
            .{ @intFromBool(lend.active), mode, lend.free, lend.count, lend.high, lend.low, lend.switches },
        ) catch {
            swallowed.note(.mgmt_io);
        };
    }
    tx_extra_mod.writeRxAdoptCloneText(writer);
}

pub fn writeZlinkText(writer: anytype) void {
    const z = stats_mod.globalZlinkProbe().snapshot();
    writer.print(
        "process_frame_batch_ns={d}\nprocess_frame_ns={d}\nl2_parse_ns={d}\nl3_parse_ns={d}\ntcp_dispatch_ns={d}\ntcp_dispatch_fast_path_ns={d}\ntcp_dispatch_fast_path_calls={d}\ntcp_dispatch_generic_path_ns={d}\ntcp_dispatch_generic_path_calls={d}\ntcp_dispatch_ctrl_path_ns={d}\ntcp_dispatch_ctrl_path_calls={d}\ntcp_parse_ns={d}\nsession_lookup_ns={d}\nsession_lookup_cache_hit_ns={d}\nsession_lookup_cache_hit_calls={d}\nsession_lookup_cache_miss_ns={d}\nsession_lookup_cache_miss_calls={d}\nsession_lookup_table_probe_ns={d}\nsession_lookup_table_probe_calls={d}\n",
        .{
            z.process_frame_batch_ns,
            z.process_frame_ns,
            z.l2_parse_ns,
            z.l3_parse_ns,
            z.tcp_dispatch_ns,
            z.tcp_dispatch_fast_path_ns,
            z.tcp_dispatch_fast_path_calls,
            z.tcp_dispatch_generic_path_ns,
            z.tcp_dispatch_generic_path_calls,
            z.tcp_dispatch_ctrl_path_ns,
            z.tcp_dispatch_ctrl_path_calls,
            z.tcp_parse_ns,
            z.session_lookup_ns,
            z.session_lookup_cache_hit_ns,
            z.session_lookup_cache_hit_calls,
            z.session_lookup_cache_miss_ns,
            z.session_lookup_cache_miss_calls,
            z.session_lookup_table_probe_ns,
            z.session_lookup_table_probe_calls,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "session_lookup_cache_key_build_ns={d}\nsession_lookup_cache_key_build_calls={d}\nsession_lookup_cache_hash_probe_ns={d}\nsession_lookup_cache_hash_probe_calls={d}\ntcp_ctrl_syn_ns={d}\ntcp_ctrl_syn_calls={d}\ntcp_ctrl_ack_ns={d}\ntcp_ctrl_ack_calls={d}\ntcp_ctrl_fin_ns={d}\ntcp_ctrl_fin_calls={d}\ntcp_ctrl_rst_ns={d}\ntcp_ctrl_rst_calls={d}\n",
        .{
            z.session_lookup_cache_key_build_ns,
            z.session_lookup_cache_key_build_calls,
            z.session_lookup_cache_hash_probe_ns,
            z.session_lookup_cache_hash_probe_calls,
            z.tcp_ctrl_syn_ns,
            z.tcp_ctrl_syn_calls,
            z.tcp_ctrl_ack_ns,
            z.tcp_ctrl_ack_calls,
            z.tcp_ctrl_fin_ns,
            z.tcp_ctrl_fin_calls,
            z.tcp_ctrl_rst_ns,
            z.tcp_ctrl_rst_calls,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "tcp_syn_cookie_verify_ns={d}\ntcp_syn_cookie_verify_calls={d}\ntcp_accept_enqueue_ns={d}\ntcp_accept_enqueue_calls={d}\ntcp_synack_build_ns={d}\ntcp_synack_build_calls={d}\ntcp_synack_tx_ring_push_ns={d}\ntcp_synack_tx_ring_push_calls={d}\ntcp_syn_listener_lookup_ns={d}\ntcp_syn_listener_lookup_calls={d}\ntcp_syn_rx_classify_ns={d}\ntcp_syn_rx_classify_calls={d}\ntcp_syn_accept_event_emit_ns={d}\ntcp_syn_accept_event_emit_calls={d}\ntcp_state_path_ns={d}\nring_ops_ns={d}\npackets={d}\n",
        .{
            z.tcp_syn_cookie_verify_ns,
            z.tcp_syn_cookie_verify_calls,
            z.tcp_accept_enqueue_ns,
            z.tcp_accept_enqueue_calls,
            z.tcp_synack_build_ns,
            z.tcp_synack_build_calls,
            z.tcp_synack_tx_ring_push_ns,
            z.tcp_synack_tx_ring_push_calls,
            z.tcp_syn_listener_lookup_ns,
            z.tcp_syn_listener_lookup_calls,
            z.tcp_syn_rx_classify_ns,
            z.tcp_syn_rx_classify_calls,
            z.tcp_syn_accept_event_emit_ns,
            z.tcp_syn_accept_event_emit_calls,
            z.tcp_state_path_ns,
            z.ring_ops_ns,
            z.packets,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "tcp_syn_rx_exact_match_ns={d}\ntcp_syn_rx_exact_match_calls={d}\ntcp_syn_rx_listener_lookup_ns={d}\ntcp_syn_rx_listener_lookup_calls={d}\ntcp_syn_rx_tx_meta_build_ns={d}\ntcp_syn_rx_tx_meta_build_calls={d}\ntcp_syn_accept_ready_total_ns={d}\ntcp_syn_accept_ready_total_calls={d}\n",
        .{
            z.tcp_syn_rx_exact_match_ns,
            z.tcp_syn_rx_exact_match_calls,
            z.tcp_syn_rx_listener_lookup_ns,
            z.tcp_syn_rx_listener_lookup_calls,
            z.tcp_syn_rx_tx_meta_build_ns,
            z.tcp_syn_rx_tx_meta_build_calls,
            z.tcp_syn_accept_ready_total_ns,
            z.tcp_syn_accept_ready_total_calls,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "tcp_syn_accept_enqueue_branch_ns={d}\ntcp_syn_accept_enqueue_branch_calls={d}\ntcp_syn_synack_branch_total_ns={d}\ntcp_syn_synack_branch_total_calls={d}\ntcp_syn_listener_syn_cookie_branch_total_ns={d}\ntcp_syn_listener_syn_cookie_branch_total_calls={d}\nengine_send_calls={d}\nqueue_tx_frame_calls={d}\npush_event_recv_ready_calls={d}\npush_event_send_ready_calls={d}\n",
        .{
            z.tcp_syn_accept_enqueue_branch_ns,
            z.tcp_syn_accept_enqueue_branch_calls,
            z.tcp_syn_synack_branch_total_ns,
            z.tcp_syn_synack_branch_total_calls,
            z.tcp_syn_listener_syn_cookie_branch_total_ns,
            z.tcp_syn_listener_syn_cookie_branch_total_calls,
            z.engine_send_calls,
            z.queue_tx_frame_calls,
            z.push_event_recv_ready_calls,
            z.push_event_send_ready_calls,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "tcp_session_lookup_flow_cache_ns={d}\ntcp_session_lookup_flow_cache_calls={d}\ntcp_session_lookup_unified_ns={d}\ntcp_session_lookup_unified_calls={d}\n",
        .{
            z.tcp_session_lookup_flow_cache_ns,
            z.tcp_session_lookup_flow_cache_calls,
            z.tcp_session_lookup_unified_ns,
            z.tcp_session_lookup_unified_calls,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        "tcp_session_lookup_tuple_ns={d}\ntcp_session_lookup_tuple_calls={d}\ntcp_session_lookup_pending_ns={d}\ntcp_session_lookup_pending_calls={d}\ntcp_session_lookup_wildcard_ns={d}\ntcp_session_lookup_wildcard_calls={d}\ntcp_session_lookup_ipv6_tuple_ns={d}\ntcp_session_lookup_ipv6_tuple_calls={d}\n",
        .{
            z.tcp_session_lookup_tuple_ns,
            z.tcp_session_lookup_tuple_calls,
            z.tcp_session_lookup_pending_ns,
            z.tcp_session_lookup_pending_calls,
            z.tcp_session_lookup_wildcard_ns,
            z.tcp_session_lookup_wildcard_calls,
            z.tcp_session_lookup_ipv6_tuple_ns,
            z.tcp_session_lookup_ipv6_tuple_calls,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

/// mgmt JSON 视图的 schema 版本。新增/删除/重命名字段时必须递增，
/// 消费方（zlstat / 外部采集）可据此拒绝不兼容载荷。
pub const json_schema_version: u32 = 1;

fn writeFlowJsonBody(writer: anytype) void {
    const s = stats_mod.globalStats().snapshot();
    const dropped = af_xdp.debugDropCount() + af_xdp.debugRxDropped() + af_xdp.debugTxInvalid() + s.errors;
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"flow\",\"ingress_packets\":{d},\"processing_packets\":{d},\"egress_packets\":{d},\"dropped_packets\":{d}}}",
        .{ json_schema_version, s.rx_packets, s.stage.app_handler_calls, s.tx_packets, dropped },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeFlowJson(writer: anytype) void {
    writeFlowJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn writeQueueJsonBody(writer: anytype) void {
    const q = af_xdp.debugQueueTelemetry(config_access.get().af_xdp_queue);
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"queue\",\"rx_ring_occupancy\":{d},\"tx_ring_occupancy\":{d},\"fill_ring_occupancy\":{d},\"completion_ring_occupancy\":{d},\"mirror_ring_occupancy\":{d},\"free_ring_occupancy\":{d},\"rx_capacity\":{d},\"tx_capacity\":{d},\"fill_capacity\":{d},\"comp_capacity\":{d}}}",
        .{
            json_schema_version,
            q.rx_ring_occupancy,
            q.tx_ring_occupancy,
            q.fill_ring_occupancy,
            q.completion_ring_occupancy,
            q.mirror_ring_occupancy,
            q.free_ring_occupancy,
            config_access.get().af_xdp_rx_entries,
            config_access.get().af_xdp_tx_entries,
            config_access.get().af_xdp_fill_entries,
            config_access.get().af_xdp_comp_entries,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeQueueJson(writer: anytype) void {
    writeQueueJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn writeBatchJsonBody(writer: anytype) void {
    const b = stats_mod.globalBatchStats().snapshot();
    const avg: u64 = if (b.rx_samples > 0) b.rx_total / b.rx_samples else 0;
    const p95: u64 = estimateRxBatchP95(b);
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"batch\",\"avg_batch\":{d},\"p95_batch\":{d},\"max_batch\":{d},\"samples\":{d}}}",
        .{ json_schema_version, avg, p95, b.rx_max, b.rx_samples },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeBatchJson(writer: anytype) void {
    writeBatchJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn writeWakeupJsonBody(writer: anytype) void {
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"wakeup\",\"poll_calls\":{d},\"poll_wake_count\":{d},\"empty_wakeup_count\":{d},\"futex_wake_count\":0}}",
        .{ json_schema_version, af_xdp.debugPollCalls(), af_xdp.debugPollWakeCount(), af_xdp.debugEmptyWakeupCount() },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeWakeupJson(writer: anytype) void {
    writeWakeupJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn writeDropJsonBody(writer: anytype) void {
    const s = stats_mod.globalStats().snapshot();
    const drop_diag = runtimeDropDiag();
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"drop\",\"drop_total\":{d},\"rx_drop\":{d},\"tx_drop\":{d},\"errors\":{d},\"event_queue_depth\":{d},\"event_queue_drop\":{d},\"rx_queue_drop\":{d}}}",
        .{
            json_schema_version,
            af_xdp.debugDropCount() + af_xdp.debugRxDropped() + af_xdp.debugTxInvalid() + s.errors,
            af_xdp.debugRxDropped(),
            af_xdp.debugTxInvalid() + af_xdp.debugDropCount(),
            s.errors,
            drop_diag.event_queue_depth,
            drop_diag.event_queue_drop,
            drop_diag.rx_queue_drop,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeDropJson(writer: anytype) void {
    writeDropJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeStageJson(writer: anytype) void {
    const st = stats_mod.globalStats().snapshot().stage;
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"stage\",\"poll_calls\":{d},\"poll_ns\":{d},\"backend_rx_calls\":{d},\"backend_rx_ns\":{d},\"zlink_ingest_calls\":{d},\"zlink_ingest_ns\":{d},\"app_recv_calls\":{d},\"app_recv_ns\":{d},\"app_parse_calls\":{d},\"app_parse_ns\":{d},\"app_handler_calls\":{d},\"app_handler_ns\":{d},\"app_pipeline_steps\":{d},\"forward_shm_control_events\":{d},\"forward_shm_data_events\":{d},\"rx_poll_yields\":{d},\"ingest_budget_yields\":{d},\"advance_budget_yields\":{d},\"event_budget_yields\":{d},\"tx_budget_yields\":{d},\"reclaim_budget_yields\":{d},\"advance_time_budget_exceeded\":{d},\"protocol_progress_stall\":{d},\"event_starvation\":{d},\"tx_starvation\":{d},\"pending_replay_hits\":{d},\"pending_replay_requeues\":{d},\"pending_replay_clears\":{d},\"pending_replay_duplicates\":{d}",
        .{
            json_schema_version,
            st.poll_calls,
            st.poll_ns,
            st.backend_rx_calls,
            st.backend_rx_ns,
            st.zlink_ingest_calls,
            st.zlink_ingest_ns,
            st.app_recv_calls,
            st.app_recv_ns,
            st.app_parse_calls,
            st.app_parse_ns,
            st.app_handler_calls,
            st.app_handler_ns,
            st.app_pipeline_steps,
            st.forward_shm_control_events,
            st.forward_shm_data_events,
            st.rx_poll_yields,
            st.ingest_budget_yields,
            st.advance_budget_yields,
            st.event_budget_yields,
            st.tx_budget_yields,
            st.reclaim_budget_yields,
            st.advance_time_budget_exceeded,
            st.protocol_progress_stall,
            st.event_starvation,
            st.tx_starvation,
            st.pending_replay_hits,
            st.pending_replay_requeues,
            st.pending_replay_clears,
            st.pending_replay_duplicates,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writer.print(
        ",\"app_send_attempts\":{d},\"app_send_wouldblock\":{d},\"completion_send_ready_calls\":{d},\"app_send_calls\":{d},\"app_send_ns\":{d},\"zig_api_send_calls\":{d},\"zig_api_recv_calls\":{d},\"tx_flush_iterations\":{d},\"tx_flush_empty_breaks\":{d},\"tx_flush_poll_calls\":{d},\"tx_flush_poll_ns\":{d},\"tx_flush_engine_ns\":{d},\"tx_backend_send_calls\":{d},\"tx_backend_send_ns\":{d},\"tx_backend_send_pkts\":{d},\"tx_backend_send_partial\":{d}}}\n",
        .{
            st.app_send_attempts,           st.app_send_wouldblock,
            st.completion_send_ready_calls, st.app_send_calls,
            st.app_send_ns,                 st.zig_api_send_calls,
            st.zig_api_recv_calls,          st.tx_flush_iterations,
            st.tx_flush_empty_breaks,       st.tx_flush_poll_calls,
            st.tx_flush_poll_ns,            st.tx_flush_engine_ns,
            st.tx_backend_send_calls,       st.tx_backend_send_ns,
            st.tx_backend_send_pkts,        st.tx_backend_send_partial,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

fn writeTxJsonBody(writer: anytype) void {
    const s = stats_mod.globalStats().snapshot();
    const q = af_xdp.debugQueueTelemetry(config_access.get().af_xdp_queue);
    const tx_copy = af_xdp.debugTxCopyTelemetry();
    const dq_sum = state_obs.counters.delivery_queue_depth_sum.load(.monotonic);
    const dq_samples = state_obs.counters.delivery_queue_depth_samples.load(.monotonic);
    const dq_max = state_obs.counters.delivery_queue_depth_max.load(.monotonic);
    const dq_avg: u64 = if (dq_samples > 0) dq_sum / dq_samples else 0;
    const fi = state_obs.counters.tx_flush_items.load(.monotonic);
    const fd = state_obs.counters.tx_flush_dispatched.load(.monotonic);
    const flush_avg_batch: u64 = if (fd > 0) fi / fd else 0;
    const lent_tx_dispatch = tx_extra_mod.lentTxDispatchCounters();
    const app_lent = appLentRuntimeAccounting();
    var lend_buf: [192]u8 = undefined;
    const lend_json: []const u8 = if (lendSnapshot()) |lend|
        std.fmt.bufPrint(&lend_buf, "{{\"active\":{},\"mode\":{d},\"free\":{d},\"count\":{d},\"high\":{d},\"low\":{d},\"switches\":{d}}}", .{
            lend.active, @as(u8, if (lend.active and lend.zero_copy) 1 else 0), lend.free, lend.count, lend.high, lend.low, lend.switches,
        }) catch "null"
    else
        "null";
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"tx\",\"tx_packets\":{d},\"tx_bytes\":{d},\"tx_ring_occupancy\":{d},\"completion_ring_occupancy\":{d},\"copy_calls\":{d},\"copy_bytes\":{d},\"copy_len_le_64\":{d},\"copy_len_65_128\":{d},\"copy_len_129_512\":{d},\"copy_len_gt_512\":{d},\"delivery_queue_depth_avg\":{d},\"delivery_queue_depth_max\":{d},\"delivery_queue_depth_samples\":{d},\"flush_avg_batch\":{d},\"flush_items\":{d},\"tx_flush_lent_ok\":{d},\"tx_flush_lent_failed\":{d},\"tx_udp_dispatched\":{d},\"lend\":{s},\"app_lent\":",
        .{
            json_schema_version,
            s.tx_packets,
            s.tx_bytes,
            q.tx_ring_occupancy,
            q.completion_ring_occupancy,
            tx_copy.copy_calls,
            tx_copy.copy_bytes,
            tx_copy.copy_len_le_64,
            tx_copy.copy_len_65_128,
            tx_copy.copy_len_129_512,
            tx_copy.copy_len_gt_512,
            dq_avg,
            dq_max,
            dq_samples,
            flush_avg_batch,
            fi,
            lent_tx_dispatch.ok,
            lent_tx_dispatch.failed,
            state_obs.counters.tx_udp_dispatched.load(.monotonic),
            lend_json,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    writeAppLentAccountingJson(writer, app_lent);
    writer.writeAll("}") catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeTxJson(writer: anytype) void {
    writeTxJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

/// 为单个活跃或隔离的 app 写入每队列借出审计 JSON 条目。
fn writeLendAuditAppEntries(
    writer: anytype,
    app: anytype,
    app_state: []const u8,
    q_base: u32,
    q_count: u32,
    first: *bool,
    covered_hardware_queues: *std.bit_set.StaticBitSet(64),
) void {
    const zabi = @import("zlstack_abi");
    if (app.pool_closed or !app.has_shm_pool) return;
    const app_gen: u64 = if (app.app_runtime_handle) |h| h.generation else 0;
    const inst_id: u32 = if (app.app_runtime_handle) |h| h.slot else @as(u32, @truncate(app.app_id));
    const count = @min(app.shm_pool.header.lend_queue_count, zabi.shm_pool.MAX_AF_XDP_QUEUES);
    for (0..count) |q| {
        const phys_q = lend_queue_mod.physical(q_base, q_count, @intCast(q)) orelse continue;
        if (app.shm_pool.auditQueue(@intCast(q))) |snap| {
            if (!first.*) {
                writer.writeAll(",") catch {
                    swallowed.note(.mgmt_io);
                };
            }
            first.* = false;
            covered_hardware_queues.set(phys_q);
            writer.print(
                "{{\"queue_id\":{d},\"app_id\":{d},\"instance_id\":{d},\"app_generation\":{d},\"app_state\":\"{s}\",\"epoch\":{d},\"chunk_base\":{d},\"chunk_count\":{d},\"free\":{d},\"app_borrowed\":{d},\"retry_queued\":{d},\"protocol_owned\":{d},\"tx_submitted\":{d},\"cq_completed\":{d},\"quarantined\":{d},\"total_accounted\":{d},\"unique_identities\":{d},\"duplicate_returns\":{d},\"cross_gen_returns\":{d},\"unknown_queue_returns\":{d},\"out_of_bounds_chunks\":{d},\"late_cq_completions\":{d},\"cycles_detected\":{d}}}",
                .{
                    phys_q,
                    app.app_id,
                    inst_id,
                    app_gen,
                    app_state,
                    snap.epoch,
                    snap.chunk_base,
                    snap.chunk_count,
                    snap.free,
                    snap.app_borrowed,
                    snap.retry_queued,
                    snap.protocol_owned,
                    snap.tx_submitted,
                    snap.cq_completed,
                    snap.quarantined,
                    snap.total_accounted,
                    snap.unique_identities,
                    snap.duplicate_returns,
                    snap.cross_gen_returns,
                    snap.unknown_queue_returns,
                    snap.out_of_bounds_chunks,
                    snap.late_cq_completions,
                    snap.cycles_detected,
                },
            ) catch {
                swallowed.note(.mgmt_io);
            };
        }
    }
}

pub fn writeLendAuditJson(writer: anytype) void {
    const app_registry = @import("../ipc/uds/app_registry.zig");
    const cleanup = @import("../ipc/uds/cleanup.zig");

    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    cleanup.quarantined_apps.lock.lock();
    defer cleanup.quarantined_apps.lock.unlock();

    writer.print("{{\"schema_version\":{d},\"view\":\"lend-audit\",\"queues\":[", .{json_schema_version}) catch {
        swallowed.note(.mgmt_io);
    };

    var first = true;
    var covered_hardware_queues = std.bit_set.StaticBitSet(64).initEmpty();
    const q_base = config_access.get().af_xdp_queue;
    const q_count = @max(config_access.get().af_xdp_queue_count, 1);

    // 1. 审计活跃 app
    for (app_registry.registry.global_apps.items) |app| {
        writeLendAuditAppEntries(writer, app, "active", q_base, q_count, &first, &covered_hardware_queues);
    }

    // 2. 审计隔离 app（即使队列与活跃 app 共享也保留分区审计）
    for (cleanup.quarantined_apps.slots) |maybe_app| {
        if (maybe_app) |app| {
            writeLendAuditAppEntries(writer, app, "quarantined", q_base, q_count, &first, &covered_hardware_queues);
        }
    }

    // 3. 若无 app 绑定，则为带仲裁器的已配置硬件队列兜底
    for (0..q_count) |q| {
        const phys_q = lend_queue_mod.physical(q_base, q_count, @intCast(q)) orelse continue;
        if (covered_hardware_queues.isSet(phys_q)) continue;
        if (af_xdp.getLendArbiter(@intCast(phys_q))) |arb| {
            const snap = arb.snapshot();
            if (!first) {
                writer.writeAll(",") catch {
                    swallowed.note(.mgmt_io);
                };
            }
            first = false;
            covered_hardware_queues.set(phys_q);
            writer.print(
                "{{\"queue_id\":{d},\"app_id\":0,\"instance_id\":0,\"app_generation\":0,\"app_state\":\"hardware\",\"epoch\":0,\"chunk_base\":{d},\"chunk_count\":{d},\"free\":{d},\"app_borrowed\":0,\"retry_queued\":0,\"protocol_owned\":0,\"tx_submitted\":0,\"cq_completed\":0,\"quarantined\":0,\"total_accounted\":{d},\"unique_identities\":{d},\"duplicate_returns\":0,\"cross_gen_returns\":0,\"unknown_queue_returns\":0,\"out_of_bounds_chunks\":0,\"late_cq_completions\":0,\"cycles_detected\":0}}",
                .{
                    phys_q,
                    af_xdp.getLendChunkBase(@intCast(phys_q)),
                    snap.lend_count,
                    snap.free,
                    snap.lend_count,
                    snap.lend_count,
                },
            ) catch {
                swallowed.note(.mgmt_io);
            };
        }
    }

    writer.writeAll("]}\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn writePipelineJsonBody(writer: anytype) void {
    const pipe = @import("pipeline_counters.zig");
    const p = pipe.snapshot();
    const rt = @import("../runtime/core/init.zig").getOrInit();
    var infos: [16]@import("../runtime/core/runtime_debug.zig").DebugAppRuntimeInfo = undefined;
    const snapshot = rt.debugAppRuntimeSnapshot(infos[0..]);
    var ingress_depth: u64 = 0;
    var completion_depth: u64 = 0;
    for (infos[0..snapshot.copied_count]) |info| {
        ingress_depth +%= info.ingress_depth;
        completion_depth +%= info.completion_depth;
    }
    const execution = @import("execution_path_counters.zig").snapshot();
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"pipeline\",\"spsc_rx_depth\":{d},\"spsc_rx_packets\":{d},\"spsc_completion_depth\":{d},\"rx_packets\":{d},\"conn_established\":{d},\"execution_typed\":{d},\"tx_enqueue\":{d},\"tx_submit\":{d},\"cq_completion\":{d},\"accept_publish\":{d},\"accept_consume\":{d}}}",
        .{
            json_schema_version,
            ingress_depth,
            p.rx_packets,
            completion_depth,
            p.rx_packets,
            p.conn_established,
            execution.typed,
            p.tx_enqueue,
            p.tx_submit,
            p.cq_completion,
            p.accept_publish,
            p.accept_consume,
        },
    ) catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writePipelineJson(writer: anytype) void {
    writePipelineJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

fn writeCapacityJsonBody(writer: anytype) void {
    const cap_mod = @import("capacity_model.zig");
    const snap = cap_mod.loadLatestSnapshot();
    const bn_idx: u8 = if (snap.bottleneck) |b| @intFromEnum(b) else 0;
    const bn_name: []const u8 = if (snap.bottleneck) |b| cap_mod.stage_names[@intFromEnum(b)] else "none";
    writer.print(
        "{{\"schema_version\":{d},\"view\":\"capacity\",\"system_capacity\":{d},\"bottleneck_stage\":{d},\"bottleneck\":\"{s}\",\"stages\":[",
        .{ json_schema_version, snap.system_capacity_rps, bn_idx, bn_name },
    ) catch {
        swallowed.note(.mgmt_io);
    };
    for (snap.stages, 0..) |st, i| {
        if (i > 0) writer.writeAll(",") catch {
            swallowed.note(.mgmt_io);
        };
        writer.print(
            "{{\"stage\":\"{s}\",\"arrival_rate\":{d:.1},\"processed_rate\":{d:.1},\"utilization\":{d},\"queue_depth_p50\":{d},\"queue_depth_max\":{d}}}",
            .{
                cap_mod.stage_names[i],
                st.arrival_rate,
                st.processed_rate,
                st.util_pct,
                st.depth_p50,
                st.depth_max,
            },
        ) catch {
            swallowed.note(.mgmt_io);
        };
    }
    writer.writeAll("]}") catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeCapacityJson(writer: anytype) void {
    writeCapacityJsonBody(writer);
    writer.writeAll("\n") catch {
        swallowed.note(.mgmt_io);
    };
}

pub fn writeAllJson(writer: anytype) void {
    writer.print("{{\"schema_version\":{d},\"view\":\"all\",\"data\":{{", .{json_schema_version}) catch {
        swallowed.note(.mgmt_io);
    };
    writer.writeAll("\"flow\":") catch {
        swallowed.note(.mgmt_io);
    };
    writeFlowJsonBody(writer);
    writer.writeAll(",\"queue\":") catch {
        swallowed.note(.mgmt_io);
    };
    writeQueueJsonBody(writer);
    writer.writeAll(",\"batch\":") catch {
        swallowed.note(.mgmt_io);
    };
    writeBatchJsonBody(writer);
    writer.writeAll(",\"drop\":") catch {
        swallowed.note(.mgmt_io);
    };
    writeDropJsonBody(writer);
    writer.writeAll(",\"tx\":") catch {
        swallowed.note(.mgmt_io);
    };
    writeTxJsonBody(writer);
    writer.writeAll(",\"pipeline\":") catch {
        swallowed.note(.mgmt_io);
    };
    writePipelineJsonBody(writer);
    writer.writeAll(",\"capacity\":") catch {
        swallowed.note(.mgmt_io);
    };
    writeCapacityJsonBody(writer);
    writer.writeAll("}}\n") catch {
        swallowed.note(.mgmt_io);
    };
}

pub const writePrometheusText = mgmt_writer_prometheus_mod.writePrometheusText;

pub fn estimateRxBatchP95(b: stats_mod.BatchStatsSnapshot) u64 {
    if (b.rx_samples == 0) return 0;
    const target = (b.rx_samples * 95 + 99) / 100;
    var acc: u64 = 0;
    acc += b.rx_le_1;
    if (acc >= target) return 1;
    acc += b.rx_le_4;
    if (acc >= target) return 4;
    acc += b.rx_le_8;
    if (acc >= target) return 8;
    acc += b.rx_le_16;
    if (acc >= target) return 16;
    acc += b.rx_le_32;
    if (acc >= target) return 32;
    acc += b.rx_le_64;
    if (acc >= target) return 64;
    acc += b.rx_le_128;
    if (acc >= target) return 128;
    return b.rx_max;
}

test "mgmt_writer: prometheus text contains core metrics names" {
    const old_backend = config_access.get().backend;
    config_access.getMut().backend = .tap;
    defer config_access.getMut().backend = old_backend;

    var buf: [16384]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buf);
    var writer = fbs.writer();
    writePrometheusText(&writer);
    const out = fbs.getWritten();
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_flow_ingress_packets") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_queue_rx_ring_occupancy") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_drop_event_queue_depth") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_drop_event_queue_drop") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_tx_packets") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_delivery_queue_depth_avg") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_delivery_queue_depth_max") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_flush_avg_batch") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_mirror_enabled") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_session_lookup_hits") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_session_lookup_hit_ratio") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_active_connections") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_active_listeners") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_shm_lend_chunks_total") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_shm_lend_watermark_ratio") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_shm_lend_source_queue") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_shm_lend_sampled_queues") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_system_capacity_rps") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "zlstack_stage_queue_wait_us") != null);
}

test "mgmt_writer: tx json carries lend telemetry slot" {
    var buf: [8192]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buf);
    var writer = fbs.writer();
    writeTxJson(&writer);
    const out = std.mem.trim(u8, fbs.getWritten(), " \r\n");

    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, out, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value == .object);
    // 无仲裁器时为 null，有仲裁器时为对象；两种都是显式字段，观测端可区分“未启用”与“健康零值”。
    try std.testing.expect(parsed.value.object.get("lend") != null);
    try std.testing.expect(parsed.value.object.get("app_lent") != null);
}

test "mgmt_writer: all view is one complete JSON object" {
    var buf: [65536]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buf);
    var writer = fbs.writer();
    writeAllJson(&writer);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, fbs.getWritten(), .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("all", parsed.value.object.get("view").?.string);
    const data = parsed.value.object.get("data").?.object;
    for ([_][]const u8{ "flow", "queue", "batch", "drop", "tx", "pipeline", "capacity" }) |field| {
        try std.testing.expect(data.get(field) != null);
    }
}

test "mgmt_writer: tx views serialize lent dispatch counters with dispatch-only semantics" {
    const old_ok = state_obs.counters.tx_flush_lent_ok.load(.monotonic);
    const old_failed = state_obs.counters.tx_flush_lent_failed.load(.monotonic);
    defer {
        state_obs.counters.tx_flush_lent_ok.store(old_ok, .monotonic);
        state_obs.counters.tx_flush_lent_failed.store(old_failed, .monotonic);
    }
    state_obs.counters.tx_flush_lent_ok.store(1234, .monotonic);
    state_obs.counters.tx_flush_lent_failed.store(56, .monotonic);

    var text_buf: [128]u8 = undefined;
    var text_stream = os_compat.io.FixedBufferStream.init(&text_buf);
    tx_extra_mod.writeLentTxDispatchCountersText(&text_stream.writer(), tx_extra_mod.lentTxDispatchCounters());
    try std.testing.expectEqualStrings(
        "tx_flush_lent_ok=1234\ntx_flush_lent_failed=56\n",
        text_stream.getWritten(),
    );

    var json_buf: [8192]u8 = undefined;
    var json_stream = os_compat.io.FixedBufferStream.init(&json_buf);
    writeTxJson(&json_stream.writer());
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json_stream.getWritten(), .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 1234), parsed.value.object.get("tx_flush_lent_ok").?.integer);
    try std.testing.expectEqual(@as(i64, 56), parsed.value.object.get("tx_flush_lent_failed").?.integer);
}

test "mgmt_writer: tx view serializes udp dispatch entry counter for B5 link proof" {
    const old_udp = state_obs.counters.tx_udp_dispatched.load(.monotonic);
    defer state_obs.counters.tx_udp_dispatched.store(old_udp, .monotonic);
    state_obs.counters.tx_udp_dispatched.store(777, .monotonic);

    var json_buf: [8192]u8 = undefined;
    var json_stream = os_compat.io.FixedBufferStream.init(&json_buf);
    writeTxJson(&json_stream.writer());
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json_stream.getWritten(), .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 777), parsed.value.object.get("tx_udp_dispatched").?.integer);
}

test "mgmt_writer: app lent accounting aggregates physical owners and serializes presence scope" {
    var total = AppLentAccounting{};
    addAppLentWorkerSnapshot(&total, .{
        .is_io_worker = true,
        .drained = 3,
        .bytes = 420,
        .invalid_drops = 1,
        .ring_drops = 2,
        .inflight_frames = 2,
        .inflight_bytes = 300,
        .completion_samples = 3,
        .completion_ns_sum = 900,
        .completion_ns_max = 500,
    });
    addAppLentWorkerSnapshot(&total, .{
        .is_io_worker = false,
        .drained = 100,
        .bytes = 20000,
        .invalid_drops = 30,
        .ring_drops = 40,
        .inflight_frames = 99,
        .inflight_bytes = 9900,
        .completion_samples = 99,
        .completion_ns_sum = 9900,
        .completion_ns_max = 9900,
    });
    addAppLentWorkerSnapshot(&total, .{
        .is_io_worker = true,
        .drained = 5,
        .bytes = 700,
        .invalid_drops = 6,
        .ring_drops = 7,
        .inflight_frames = 1,
        .inflight_bytes = 200,
        .completion_samples = 1,
        .completion_ns_sum = 100,
        .completion_ns_max = 700,
    });
    try std.testing.expectEqual(@as(u64, 2), total.queue_owners);
    try std.testing.expectEqual(@as(u64, 8), total.drained);
    try std.testing.expectEqual(@as(u64, 1120), total.bytes);
    try std.testing.expectEqual(@as(u64, 7), total.invalid_drops);
    try std.testing.expectEqual(@as(u64, 9), total.ring_drops);
    try std.testing.expectEqual(@as(u64, 3), total.inflight_frames);
    try std.testing.expectEqual(@as(u64, 500), total.inflight_bytes);
    try std.testing.expectEqual(@as(u64, 4), total.completion_samples);
    try std.testing.expectEqual(@as(u64, 1000), total.completion_ns_sum);
    try std.testing.expectEqual(@as(u64, 700), total.completion_ns_max);

    var text_buf: [512]u8 = undefined;
    var text_stream = os_compat.io.FixedBufferStream.init(&text_buf);
    var text_writer = text_stream.writer();
    writeAppLentAccountingText(&text_writer, total);
    try std.testing.expectEqualStrings(
        "app_lent_present=1\napp_lent_scope=physical_queue_owner_runtime\napp_lent_queue_owners=2\napp_lent_drained=8\napp_lent_bytes=1120\napp_lent_invalid_drops=7\napp_lent_ring_drops=9\napp_lent_inflight_frames=3\napp_lent_inflight_bytes=500\napp_lent_completion_samples=4\napp_lent_completion_ns_sum=1000\napp_lent_completion_ns_max=700\n",
        text_stream.getWritten(),
    );

    var json_buf: [1024]u8 = undefined;
    var json_stream = os_compat.io.FixedBufferStream.init(&json_buf);
    var json_writer = json_stream.writer();
    writeAppLentAccountingJson(&json_writer, total);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json_stream.getWritten(), .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("present").?.bool);
    try std.testing.expectEqualStrings("physical_queue_owner_runtime", parsed.value.object.get("scope").?.string);
    try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("queue_owners").?.integer);
    try std.testing.expectEqual(@as(i64, 8), parsed.value.object.get("app_lent_drained").?.integer);
    try std.testing.expectEqual(@as(i64, 1120), parsed.value.object.get("app_lent_bytes").?.integer);
    try std.testing.expectEqual(@as(i64, 7), parsed.value.object.get("app_lent_invalid_drops").?.integer);
    try std.testing.expectEqual(@as(i64, 9), parsed.value.object.get("app_lent_ring_drops").?.integer);
    try std.testing.expectEqual(@as(i64, 3), parsed.value.object.get("app_lent_inflight_frames").?.integer);
    try std.testing.expectEqual(@as(i64, 500), parsed.value.object.get("app_lent_inflight_bytes").?.integer);
    try std.testing.expectEqual(@as(i64, 4), parsed.value.object.get("app_lent_completion_samples").?.integer);
    try std.testing.expectEqual(@as(i64, 1000), parsed.value.object.get("app_lent_completion_ns_sum").?.integer);
    try std.testing.expectEqual(@as(i64, 700), parsed.value.object.get("app_lent_completion_ns_max").?.integer);

    var absent_json_buf: [1024]u8 = undefined;
    var absent_json_stream = os_compat.io.FixedBufferStream.init(&absent_json_buf);
    var absent_json_writer = absent_json_stream.writer();
    writeAppLentAccountingJson(&absent_json_writer, null);
    const absent = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, absent_json_stream.getWritten(), .{});
    defer absent.deinit();
    try std.testing.expect(!absent.value.object.get("present").?.bool);
    try std.testing.expect(absent.value.object.get("app_lent_drained").? == .null);
}

test "mgmt_writer: lend audit json renders valid json envelope" {
    var json_buf: [2048]u8 = undefined;
    var json_stream = os_compat.io.FixedBufferStream.init(&json_buf);
    var json_writer = json_stream.writer();
    writeLendAuditJson(&json_writer);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json_stream.getWritten(), .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("lend-audit", parsed.value.object.get("view").?.string);
    try std.testing.expect(parsed.value.object.get("queues") != null);
}
