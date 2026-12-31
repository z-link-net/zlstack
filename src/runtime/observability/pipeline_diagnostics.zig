//! 管线吞吐、间隙与分片统计诊断输出。
const std = @import("std");
const runtime = @import("../core/runtime.zig");
const obs_stats = @import("../../observability/stats.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const uds_state_mod = @import("../../ipc/uds/state.zig");
const state_obs = @import("../../ipc/uds/state_observability.zig");
const os_compat = @import("../../common/os_compat.zig");
const swallowed = @import("../../common/swallowed.zig");
const lock_metrics = @import("../core/protocol_lock_metrics.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const zlink = @import("zlink");
const self_healing = @import("self_healing.zig");

/// 从 statsCallback 抽取：EXECUTION_PATH 路径选型计数。
/// 仅读 execution_paths 快照 + 日志，1s 低频，无参数。
pub fn emitExecutionPathDiagnostics() void {
    const path_pc = execution_paths.snapshot();
    std.log.warn("EXECUTION_PATH: typed={} raw={} legacy={} | rejected typed={} raw={} legacy={} | protocol_owner queue={} app_runtime={} compatibility={} | owner_drive queue={} app_shard={} | failure lane_full={} generation_stale={} teardown={} mismatch={} duplicate_ingest={} unaccounted_release={} | route fast={} new={} fallback={} stale={} lock_wait_ns={} lane_bind_packet={} bind_duplicate={} manager_lookup_packet={} | commit reclaim={} miss={} | tx_capability_degraded={}", .{
        path_pc.typed,
        path_pc.raw,
        path_pc.legacy,
        path_pc.typed_rejected,
        path_pc.raw_rejected,
        path_pc.legacy_rejected,
        path_pc.queue_owner,
        path_pc.app_runtime,
        path_pc.compatibility,
        path_pc.queue_owner_protocol_drives,
        path_pc.app_shard_protocol_drives,
        path_pc.lane_full,
        path_pc.generation_stale,
        path_pc.teardown,
        path_pc.protocol_owner_mismatch,
        path_pc.duplicate_ingest,
        path_pc.unaccounted_release,
        path_pc.route_fast_hits,
        path_pc.route_new_flow_slow_path,
        path_pc.route_fast_path_lock_fallback,
        path_pc.route_generation_rejects,
        path_pc.route_lock_wait_ns,
        path_pc.lane_bind_in_packet,
        path_pc.lane_bind_duplicate,
        path_pc.app_manager_lookup_in_packet,
        path_pc.commit_gate_reclaim,
        path_pc.commit_gate_miss,
        path_pc.tx_capability_degraded,
    });
}

/// 从 statsCallback 抽取：PIPELINE_CUM 累计计数。仅读 pipeline 快照，无参数。
fn emitPipelineCumulative() void {
    const pc = pipeline_counters.snapshot();
    std.log.warn("PIPELINE_CUM: rx={} syn={} listen={} sock={} | accept: drain={} push={} pop={} pub={} con={} | connected: drain={} fwd={} con={} | recv: drain={} fwd={} con={} | closed: drain={} fwd={} con={} | http: req={} resp={} tx={} | fail: cmp_full={} shm_fail={} | arp: fast_reply={} fast_drop={}", .{
        pc.rx_packets,            pc.tcp_syn,                  pc.listener_match,      pc.socket_create,
        pc.accept_ready_drained,  pc.accept_completion_pushed, pc.accept_ipc_pop,      pc.accept_publish,
        pc.accept_consume,        pc.connected_drained,        pc.connected_forwarded, pc.connected_consumed,
        pc.recv_ready_drained,    pc.recv_ready_forwarded,     pc.recv_ready_consumed, pc.closed_drained,
        pc.closed_forwarded,      pc.closed_consumed,          pc.request_begin,       pc.response_send,
        pc.tx_kick,               pc.completion_push_full,     pc.shm_push_fail,       pc.arp_fast_path_reply,
        pc.arp_fast_path_dropped,
    });
}

/// 从 statsCallback 抽取：PIPELINE_CHECK 阶段间隔。仅读 pipeline 快照，无参数。
pub fn emitPipelineGapCheck() void {
    const ck_pc = pipeline_counters.snapshot();
    const sock_accept_gap = if (ck_pc.socket_create >= ck_pc.accept_publish) ck_pc.socket_create - ck_pc.accept_publish else 0;
    const accept_http_gap = if (ck_pc.accept_consume >= ck_pc.request_begin) ck_pc.accept_consume - ck_pc.request_begin else 0;
    const http_resp_gap = if (ck_pc.request_begin >= ck_pc.response_send) ck_pc.request_begin - ck_pc.response_send else 0;
    const resp_tx_gap = if (ck_pc.response_send >= ck_pc.tx_enqueue) ck_pc.response_send - ck_pc.tx_enqueue else 0;
    std.log.warn("PIPELINE_CHECK: sock->accept gap={d} | accept->http gap={d} | http->resp gap={d} | resp->tx gap={d}", .{
        sock_accept_gap, accept_http_gap, http_resp_gap, resp_tx_gap,
    });
}

/// 从 statsCallback 抽取：每 App worker 阶段分布（APP_WORKER/APP_RX_ADOPTION/
/// APP_WORKER_LOOKUP/APP_PROTOCOL_LOCK/APP_PROTOCOL_COMMAND）。依 rt。
fn emitAppWorkerDiagnostics(rt: *runtime.StackRuntime) void {
    // 每 App worker 阶段细分。当前迁移状态下 App 运行时数据面
    // 每个 App 只有一个 worker；其循环耗时分布在类型化/原始 RX、路由、
    // 协议推进、回收与 TX 刷新上。在活跃分支打印这些计数器，
    // 可使串行化点可观测，而不是隐藏在
    // 始终为空的队列深度之后
    //（该 worker 以自身的低速率"跟得上"）。
    var app_infos: [8]runtime.DebugAppRuntimeInfo = undefined;
    const app_snapshot = rt.debugAppRuntimeSnapshot(app_infos[0..]);
    const now_rx = rt.ingress_router.flowCount();
    for (app_infos[0..@min(app_snapshot.copied_count, app_infos.len)]) |info| {
        if (!info.running and !info.ingress_running) continue;
        const stage_rx_us = info.worker_rx_ns / 1000;
        const stage_route_us = info.worker_route_ns / 1000;
        const stage_drive_us = info.worker_drive_ns / 1000;
        const stage_reclaim_us = info.worker_reclaim_ns / 1000;
        const stage_tx_us = info.worker_tx_ns / 1000;
        std.log.warn("APP_WORKER|app_id={d}|runtime_slot={d}|rounds={d}|busy={d}|idle={d}|typed={d}|raw={d}|drive_calls={d}|stage_us[rx={d},route={d},drive={d},reclaim={d},tx={d}]|yield[rx={d},route={d},pres={d}]|ingress_depth={d}|completion={d}|rxdata={d}|routes={d}|eq_dropped={d}|eq_depth={d}|drop_frames={d}|rx_frames={d}|tx_frames={d}|tcp_syn={d}|tcp_payload={d}|chksum_fail={d}|unsup_proto={d}|invalid_frame={d}|batch_fail={d}|frame_fail={d}", .{
            info.app_id,                         info.runtime_slot,                   info.worker_rounds,                     info.worker_busy_rounds,                    info.worker_idle_rounds,
            info.worker_typed_items,             info.worker_raw_items,               info.worker_drive_calls,                stage_rx_us,                                stage_route_us,
            stage_drive_us,                      stage_reclaim_us,                    stage_tx_us,                            info.worker_rx_budget_yields,               info.worker_route_budget_yields,
            info.worker_event_pressure_yields,   info.ingress_depth,                  info.completion_depth,                  info.runtime_data_depth,                    now_rx,
            info.protocol_event_queue_dropped,   info.protocol_event_queue_depth,     info.protocol_dropped_frames,           info.protocol_rx_frames,                    info.protocol_tx_frames,
            info.protocol_stage_rx_tcp_syn,      info.protocol_stage_rx_tcp_payload,  info.protocol_rx_dropped_checksum_fail, info.protocol_rx_dropped_unsupported_proto, info.protocol_rx_dropped_invalid_frame,
            info.protocol_rx_dropped_batch_fail, info.protocol_rx_dropped_frame_fail,
        });
        var exec_busy_buf: [runtime.APP_SHARD_DIAG_BUCKETS * 24]u8 = undefined;
        var drain_busy_buf: [runtime.APP_SHARD_DIAG_BUCKETS * 24]u8 = undefined;
        var lock_role_buf: [runtime.LOCK_CALLER_ROLES * 24]u8 = undefined;
        var exec_busy_len: usize = 0;
        var drain_busy_len: usize = 0;
        var lock_role_len: usize = 0;
        for (info.lock_without_owner_by_role) |role_count| {
            const seg_role = std.fmt.bufPrint(lock_role_buf[lock_role_len..], "{d},", .{role_count}) catch break;
            lock_role_len += seg_role.len;
        }
        for (0..runtime.APP_SHARD_DIAG_BUCKETS) |shard_i| {
            const seg_busy = std.fmt.bufPrint(exec_busy_buf[exec_busy_len..], "{d},", .{info.exec_owner_busy_shards[shard_i]}) catch break;
            exec_busy_len += seg_busy.len;
            const seg_drain = std.fmt.bufPrint(drain_busy_buf[drain_busy_len..], "{d},", .{info.drain_busy_shards[shard_i]}) catch break;
            drain_busy_len += seg_drain.len;
        }
        std.log.warn("APP_OWNERSHIP|app_id={d}|exec_busy={d}|exec_busy_shards=[{s}]|owner_mismatch={d}|mode_mismatch={d}|last_busy[callsite=0x{x},entry={d},this={d},other={d}]|lock_no_owner={d}|last_lock_no_owner_callsite=0x{x}|last_lock_no_owner_role={d}|lock_no_owner_by_role=[{s}]|drain_busy={d}|drain_busy_shards=[{s}]|rx_backlog={d}|rx_backlog_max={d}|rx_event_depth={d}|rx_lane_depth={d}|rx_lane_max_depth={d}|rx_ready_wait_rounds_max={d}|rx_ring_age_ms_max={d}|rx_ring_age_samples={d}", .{
            info.app_id,
            info.exec_owner_busy_total,
            exec_busy_buf[0..exec_busy_len],
            info.exec_owner_mismatch_total,
            info.exec_mode_mismatch_total,
            info.exec_last_busy_callsite,
            info.exec_last_busy_entry,
            info.exec_last_busy_this_thread,
            info.exec_last_busy_other_thread,
            info.lock_without_owner_total,
            info.last_lock_without_owner_callsite,
            info.last_lock_without_owner_role,
            lock_role_buf[0..lock_role_len],
            info.drain_busy_total,
            drain_busy_buf[0..drain_busy_len],
            info.rx_backlog_total,
            info.rx_backlog_max_shard,
            info.runtime_rx_event_depth,
            info.rx_spsc_total_depth,
            info.rx_spsc_max_depth,
            info.rx_spsc_max_ready_wait_rounds,
            info.rx_ring_age_max_ns / std.time.ns_per_ms,
            info.rx_ring_age_samples,
        });
        std.log.warn("APP_BACKPRESSURE|app_id={d}|tx_retry={d}|tx_retry_exhausted={d}|tx_retry_stall={d}|tx_retry_oldest_ms={d}|lent_pending={d}|lent_gate_bp={d}|lent_slot_bp={d}|lent_submitted={d}|lent_reaped={d}|lent_oldest_ms={d}|lent_inflight_bytes={d}|eff_drives={d}|timer_late_ms_max={d}|pull_rounds={d}|pull_empty={d}|pull_nonempty={d}|pull_lane_scans={d}|pull_items={d}|pull_wait_ms={d}|pull_wake_suppressed={d}", .{
            info.app_id,
            info.tx_retry_count,
            info.tx_retry_exhausted,
            info.tx_retry_stall_rounds,
            info.tx_retry_oldest_age_ns / std.time.ns_per_ms,
            info.lent_async_pending,
            info.lent_gate_backpressure,
            info.lent_slot_backpressure,
            info.lent_submitted_batches,
            info.lent_reaped_batches,
            info.lent_oldest_inflight_ns / std.time.ns_per_ms,
            info.lent_inflight_bytes,
            info.worker_effective_drive_calls,
            info.worker_timer_late_max_ns / std.time.ns_per_ms,
            info.worker_pull_rounds,
            info.worker_pull_empty_rounds,
            info.worker_pull_nonempty_rounds,
            info.worker_pull_lane_scans,
            info.worker_pull_items,
            info.worker_pull_wait_ns / std.time.ns_per_ms,
            info.worker_pull_wake_suppressed,
        });
        std.log.warn("APP_RX_ADOPTION|app_id={d}|adopted={d}", .{ info.app_id, info.rx_adoptions });
        std.log.warn("APP_WORKER_LOOKUP|app_id={d}|sess_hit={d}|sess_miss={d}|listen_hit={d}|listen_miss={d}|flow_cache_hit={d}|flow_cache_miss={d}|flow_cross_shard_drops={d}|flow_lookup_null={d}|tcp_last_flow_hit={d}|tx_push_ok={d}|tx_push_fail={d}", .{
            info.app_id,
            info.protocol_session_lookup_hits,
            info.protocol_session_lookup_misses,
            info.protocol_listener_lookup_hits,
            info.protocol_listener_lookup_misses,
            info.protocol_tcp_flow_cache_hits,
            info.protocol_tcp_flow_cache_misses,
            info.protocol_tcp_flow_cache_cross_shard_drops,
            info.protocol_tcp_rx_unknown_data_drops,
            info.protocol_tcp_last_flow_hits,
            info.protocol_stage_tx_push_ok,
            info.protocol_stage_tx_push_fail,
        });
        // 按调用方角色细分（立项 20261106 特性二）：下标序＝lock_metrics.caller_names
        // ＝[datapath, mgmt, export, metrics, control]。观测面占比用同量纲内部比：
        // 观测面下标 1..3（mgmt/export/metrics）除以全体；hold 侧只能同组内比（1/64
        // 采样），要换算成绝对量需 hold_ns[c] × 64 / sampled_holds[c]（64 =
        // app_protocol_runtime.zig 的 PROTOCOL_LOCK_SAMPLE_MASK + 1）。
        var lock_c_vals: [lock_metrics.CALLER_COUNT]u64 = undefined;
        var lock_w_vals: [lock_metrics.CALLER_COUNT]u64 = undefined;
        var lock_sa_vals: [lock_metrics.CALLER_COUNT]u64 = undefined;
        var lock_sh_vals: [lock_metrics.CALLER_COUNT]u64 = undefined;
        var lock_hold_vals: [lock_metrics.CALLER_COUNT]u64 = undefined;
        for (info.protocol_lock_by_caller, 0..) |by_caller, caller_index| {
            lock_c_vals[caller_index] = by_caller.contended_acquires;
            lock_w_vals[caller_index] = by_caller.wait_ns;
            lock_sa_vals[caller_index] = by_caller.sampled_acquires;
            lock_sh_vals[caller_index] = by_caller.sampled_holds;
            lock_hold_vals[caller_index] = by_caller.hold_ns;
        }
        var lock_c_buf: [128]u8 = undefined;
        var lock_w_buf: [128]u8 = undefined;
        var lock_sa_buf: [128]u8 = undefined;
        var lock_sh_buf: [128]u8 = undefined;
        var lock_hold_buf: [128]u8 = undefined;
        std.log.warn("APP_PROTOCOL_LOCK|app_id={d}|sampled_acquires={d}|contended={d}|wait_ns={d}|sampled_holds={d}|hold_ns={d}" ++
            "|by_caller=[datapath/mgmt/export/metrics/control]" ++
            "|c_by={s}|w_by={s}|sa_by={s}|sh_by={s}|hold_by={s}|unattr={d}", .{
            info.app_id,
            info.protocol_lock_sampled_acquires,
            info.protocol_lock_contended_acquires,
            info.protocol_lock_wait_ns,
            info.protocol_lock_sampled_holds,
            info.protocol_lock_hold_ns,
            lock_metrics.formatCountArray(&lock_c_buf, &lock_c_vals),
            lock_metrics.formatCountArray(&lock_w_buf, &lock_w_vals),
            lock_metrics.formatCountArray(&lock_sa_buf, &lock_sa_vals),
            lock_metrics.formatCountArray(&lock_sh_buf, &lock_sh_vals),
            lock_metrics.formatCountArray(&lock_hold_buf, &lock_hold_vals),
            info.protocol_lock_hold_unattributed,
        });
        std.log.warn("APP_PROTOCOL_COMMAND|app_id={d}|enqueued={d}|executed={d}|rejected={d}|send_batch_commands={d}|send_batch_items={d}", .{
            info.app_id,
            info.protocol_commands_enqueued,
            info.protocol_commands_executed,
            info.protocol_commands_rejected,
            info.protocol_send_batch_commands,
            info.protocol_send_batch_items,
        });
    }
    // QUIC CID 路由表（方案 B，设计评审 20261105）健康度。hits 不涨而 misses 持续
    // 涨 ⇒ quic_dcid_len 与 App 侧 SCID 长度不一致；overwritten 涨 ⇒ 前缀碰撞或归属抖动。
    // reg/hits 两个直方图直接回答「路由有没有摊到所有分片」——两者都是 0 的桶就是
    // 没被路由到的分片。立项 20261106 特性一（§4.2）折进同一行的新观测量：
    //   placement=[直方图] 主验收指标——新连接有没有被主动摊开（不新增日志行纪律）；
    //   learn_miss_handshake>0 即 W1 失效预警（门禁要求 ≈0，回滚门控信号）；
    //   live_by_shard 为存活 gauge 快照，least_loaded 选片的依据；空桶即负载不均。
    // 分布判定一律用 hits_by_shard/reg_by_shard/placement，不得用线程 CPU 或 events 判分片。
    const cid = rt.ingress_router.cidRouteStats();
    var cid_hits_buf: [cid.shard_hits.len * 12]u8 = undefined;
    var cid_reg_buf: [cid.shard_registered.len * 12]u8 = undefined;
    var cid_place_buf: [cid.placement_by_shard.len * 12]u8 = undefined;
    var cid_live_buf: [cid.live_by_shard.len * 12]u8 = undefined;
    var hits_len: usize = 0;
    var reg_len: usize = 0;
    var place_len: usize = 0;
    var live_len: usize = 0;
    for (0..cid.shard_hits.len) |i| {
        const seg_hits = std.fmt.bufPrint(cid_hits_buf[hits_len..], "{d},", .{cid.shard_hits[i]}) catch break;
        hits_len += seg_hits.len;
        const seg_reg = std.fmt.bufPrint(cid_reg_buf[reg_len..], "{d},", .{cid.shard_registered[i]}) catch break;
        reg_len += seg_reg.len;
        const seg_place = std.fmt.bufPrint(cid_place_buf[place_len..], "{d},", .{cid.placement_by_shard[i]}) catch break;
        place_len += seg_place.len;
        const seg_live = std.fmt.bufPrint(cid_live_buf[live_len..], "{d},", .{cid.live_by_shard[i]}) catch break;
        live_len += seg_live.len;
    }
    std.log.warn("CID_ROUTE|entries={d}/{d}|registered={d}|refreshed={d}|hits={d}|misses={d}|expired={d}|table_full={d}|overwritten={d}|long_hdr={d}|learn_tx_hdr={d}|learn_egress={d}|learn_miss_handshake={d}|hits_by_shard=[{s}]|reg_by_shard=[{s}]|placement=[{s}]|live_by_shard=[{s}]", .{
        cid.count,
        cid.capacity,
        cid.registered,
        cid.refreshed,
        cid.hits,
        cid.misses,
        cid.expired,
        cid.table_full,
        cid.overwritten,
        cid.long_hdr_parsed,
        cid.learn_tx_hdr,
        cid.learn_egress,
        cid.learn_miss_handshake,
        cid_hits_buf[0..hits_len],
        cid_reg_buf[0..reg_len],
        cid_place_buf[0..place_len],
        cid_live_buf[0..live_len],
    });
    // 按源 IP 的 QUIC Initial 分层诊断（立项 20261107）：回答「某些源 IP 整轮零请求」
    // 到底发生在哪一层。口径（详见 QuicSrcStats）：
    //   某源 IP 不出现（i=0）    → 首包根本没到 daemon（链路/RSS/队列侧）
    //   i>0 且 ok=0             → daemon 收到了但一个也没投给 App（投递/背压侧）
    //   ok>0 但客户端仍无响应 → 问题在 App/QUIC 协议面
    // i = QUIC Initial 包数（含重传，不要求 SCID 为空——真机证实本仓库客户端
    // Initial 一律带非空 SCID）；ok/rj = 其 handoff 成功/被拒；sh = 该源 IP 新连接
    // 的落片直方图。不变式：i == ok + rj（不等则说明有新增的提前 return 路径没接
    // 上，口径缺口可目视发现）。
    const quic_src = rt.ingress_router.quicSrcStats();
    const qs_ladder = rt.ingress_router.quicSrcLadderStats();
    var qs_ladder_buf: [qs_ladder.len * 12]u8 = undefined;
    var qs_ladder_len: usize = 0;
    for (qs_ladder) |v| {
        const seg_l = std.fmt.bufPrint(qs_ladder_buf[qs_ladder_len..], "{d},", .{v}) catch break;
        qs_ladder_len += seg_l.len;
    }
    // 探针自身健壮性：判据链两条不变式（入口=出口、记录子链守恒）任一不成立，
    // 就说明有一环没接上出口计数，行级结论不可信。口径由 Router 侧唯一实现，
    // 这里不再就地求和——枚举拆分后本地求和会重复计入内部子环节。
    const qs_ladder_ok = rt.ingress_router.quicSrcLadderSelfCheck();
    var qs_buf: [4096]u8 = undefined;
    var qs_len: usize = 0;
    var qs_rows: usize = 0;
    for (quic_src) |row| {
        if (row.src_ip == 0) continue;
        qs_rows += 1;
        var sh_buf: [8 * 12]u8 = undefined;
        var sh_len: usize = 0;
        for (row.placement_by_shard) |v| {
            const seg_sh = std.fmt.bufPrint(sh_buf[sh_len..], "{d},", .{v}) catch break;
            sh_len += seg_sh.len;
        }
        const seg = std.fmt.bufPrint(qs_buf[qs_len..], "{d}.{d}.{d}.{d}:i={d},ok={d},rj={d},sh=[{s}] ", .{
            (row.src_ip >> 24) & 0xFF,
            (row.src_ip >> 16) & 0xFF,
            (row.src_ip >> 8) & 0xFF,
            row.src_ip & 0xFF,
            row.initial_new,
            row.handoff_ok,
            row.handoff_reject,
            sh_buf[0..sh_len],
        }) catch break;
        qs_len += seg.len;
    }
    std.log.warn("QUIC_SRC|tracked={d}|ladder_ok={s}|ladder=[{s}]|rows={s}", .{ qs_rows, if (qs_ladder_ok) "yes" else "NO", qs_ladder_buf[0..qs_ladder_len], qs_buf[0..qs_len] });
}

/// 从 statsCallback 抽取：PIPELINE_AF_XDP + TX_GLOBAL_DIAG + CQ_PIPELINE。
/// 依 rt（debugAfXdp/config/afXdpQueueSnapshot）与 pipeline 全局，无累加器依赖。
fn emitAfXdpPipelineDiagnostics(rt: *runtime.StackRuntime) void {
    if (rt.debugAfXdp()) |af| {
        std.log.warn("PIPELINE_AF_XDP: fill_level={} comp_level={} rx_entries={} tx_entries={} rx_seen={} rx_dropped={} rx_dropped_sys={} tx_ring_full={} free_ring_full={} free_ring_deferred_overflow={} free_reclaim_retry={} free_reclaim_terminal_fail={} rx_chunk_claim_fail={} rx_chunk_duplicate={} rx_chunk_fill_return={} umem_bytes={}", .{
            af.fill_level,     af.comp_level,                  af.rx_entries,                af.tx_entries,                      af.rx_seen_packets,     af.rx_dropped,         af.rx_dropped_sys, af.tx_ring_full,
            af.free_ring_full, af.free_ring_deferred_overflow, af.free_ring_reclaim_retries, af.free_ring_reclaim_terminal_fail, af.rx_chunk_claim_fail, af.rx_chunk_duplicate, af.rx_chunk_fill_return,
            af.umem_bytes,
        });
        const backend_snap = af_xdp_backend.debugBackendSnapshot();
        const recv_avg_batch: u64 = if (backend_snap.recv_batch_calls > 0) backend_snap.recv_batch_pkts / backend_snap.recv_batch_calls else 0;
        const send_avg_batch: u64 = if (backend_snap.send_batch_calls > 0) backend_snap.send_batch_pkts / backend_snap.send_batch_calls else 0;
        std.log.warn("AF_XDP_BACKEND|recv_empty_polls={d}|recv_calls={d}|recv_pkts={d}|recv_avg={d}|send_calls={d}|send_pkts={d}|send_avg={d}|fill_starve={d}|poll_need_wakeup={d}|tx_wakeup_sendto={d}|poll_sys_calls={d}|poll_sys_total_us={d}|poll_sys_max_us={d}|drop={d}|free_flush={d}|free_kick={d}|comp_reclaimed={d}", .{
            backend_snap.recv_empty_polls,
            backend_snap.recv_batch_calls,
            backend_snap.recv_batch_pkts,
            recv_avg_batch,
            backend_snap.send_batch_calls,
            backend_snap.send_batch_pkts,
            send_avg_batch,
            backend_snap.fill_ring_starve,
            backend_snap.poll_need_wakeup_calls,
            backend_snap.tx_wakeup_sendto_calls,
            backend_snap.poll_sys_calls,
            backend_snap.poll_sys_time_total_ns / std.time.ns_per_us,
            backend_snap.poll_sys_time_max_ns / std.time.ns_per_us,
            backend_snap.drop_count,
            backend_snap.free_ring_flush_calls,
            backend_snap.free_ring_kick_calls,
            backend_snap.completion_reclaimed,
        });

        // TX_COMPLETION_PIPELINE：每队列 completion + FreeRing + TX 环诊断
        const pc_diag = pipeline_counters.g_pipeline;
        const tx_submit = pc_diag.tx_submit.load(.monotonic);
        const cq_completion = pc_diag.cq_completion.load(.monotonic);
        const tx_submit_ts = pc_diag.tx_submit_ts.load(.monotonic);
        const tx_completion_ts = pc_diag.tx_completion_ts.load(.monotonic);
        const tx_comp_lag_us: u64 = if (tx_submit > cq_completion and tx_submit_ts > 0)
            (if (tx_completion_ts > tx_submit_ts) (tx_completion_ts - tx_submit_ts) / 1000 else 0)
        else
            0;
        const tx_ring_full = pc_diag.tx_ring_full.load(.monotonic);
        std.log.warn("TX_GLOBAL_DIAG|tx_submit={} cq_completion={} tx_comp_lag_us={} tx_ring_full={}", .{
            tx_submit, cq_completion, tx_comp_lag_us, tx_ring_full,
        });
        // B5 NUMA 观测：NIC node/probe 降级原因/绑定节点/UMEM 实际页位置（move_pages 采样）+ queue 配置。
        const numa = af_xdp_backend.numaTopology();
        std.log.warn("NUMA_TOPO|nic_node={d} probe={d} bound_node={d}|pages_sampled={d} n0={d} n1={d} other={d} err={d} query={d}|queue_base={d} queue_count={d}", .{
            numa.nic_node,                @intFromEnum(numa.probe), numa.bound_node,   numa.pages.sampled,              numa.pages.node0,
            numa.pages.node1,             numa.pages.other,         numa.pages.errors, @intFromEnum(numa.pages.status), rt.config.af_xdp_queue,
            rt.config.af_xdp_queue_count,
        });
        const queue_base = rt.config.af_xdp_queue;
        for (0..rt.config.af_xdp_queue_count) |offset| {
            const qid = @as(usize, @intCast(queue_base)) + offset;
            if (qid >= af_xdp_backend.MAX_QUEUES) continue;
            const qsnap = rt.afXdpQueueSnapshot(@intCast(qid)) orelse continue;
            const comp_avg_batch: u64 = if (qsnap.completion_poll_calls > 0)
                qsnap.completion_batch_sum / qsnap.completion_poll_calls
            else
                0;
            const tx_inflight = qsnap.tx_alloc_idx -% qsnap.tx_completed_idx;
            const free_used = qsnap.free_ring_prod -% qsnap.free_ring_cons;
            std.log.warn("CQ_PIPELINE|q={}|comp_polls={} comp_desc={} comp_avg={} comp_max={}|free_used={} free_pending={} free_overflow={}|tx_inflight={} tx_peak={} tx_entries={}", .{
                qid,
                qsnap.completion_poll_calls,
                qsnap.completion_batch_sum,
                comp_avg_batch,
                qsnap.completion_batch_max,
                free_used,
                qsnap.free_ring_pending,
                qsnap.free_ring_overflow,
                tx_inflight,
                qsnap.tx_region_peak,
                qsnap.tx_entries,
            });
        }
    }
}

/// 从 statsCallback 抽取：TX_DISPATCH_COUNTERS + TX_DISPATCH_SUB。
/// 仅读 uds_state 全局原子（此处用文件级 uds_state_mod）与 pipeline 全局，无 rt。
pub fn emitTxDispatchCounters() void {
    const desc = state_obs.counters.tx_dispatch_descriptors.load(.monotonic);
    const efd = state_obs.counters.eventfd_write_count.load(.monotonic);
    const qfull = state_obs.counters.queue_full_count.load(.monotonic);
    const ratio: u64 = if (desc > 0) (efd * 100) / desc else 0;

    var shard_buf: [512]u8 = undefined;
    var shard_fbs = os_compat.io.FixedBufferStream.init(&shard_buf);
    const shard_writer = shard_fbs.writer();
    shard_writer.print(" shards=[", .{}) catch {
        swallowed.note(.observability_best_effort);
    };
    var first = true;
    for (&state_obs.counters.tx_dispatch_per_shard, 0..) |*c, i| {
        const cnt = c.load(.monotonic);
        if (cnt > 0) {
            if (!first) shard_writer.print(",", .{}) catch {
                swallowed.note(.observability_best_effort);
            };
            shard_writer.print("s{d}={d}", .{ i, cnt }) catch {
                swallowed.note(.observability_best_effort);
            };
            first = false;
        }
    }
    shard_writer.print("]", .{}) catch {
        swallowed.note(.observability_best_effort);
    };

    var wake_buf: [512]u8 = undefined;
    var wake_fbs = os_compat.io.FixedBufferStream.init(&wake_buf);
    const wake_writer = wake_fbs.writer();
    wake_writer.print(" wakes=[", .{}) catch {
        swallowed.note(.observability_best_effort);
    };
    var wake_first = true;
    for (&state_obs.counters.wake_per_shard, 0..) |*c, i| {
        const cnt = c.load(.monotonic);
        if (cnt > 0) {
            if (!wake_first) wake_writer.print(",", .{}) catch {
                swallowed.note(.observability_best_effort);
            };
            wake_writer.print("s{d}={d}", .{ i, cnt }) catch {
                swallowed.note(.observability_best_effort);
            };
            wake_first = false;
        }
    }
    wake_writer.print("]", .{}) catch {
        swallowed.note(.observability_best_effort);
    };

    std.log.warn("TX_DISPATCH_COUNTERS: descriptors={d} eventfd_write={d} ratio={d}% queue_full={d} flush_calls={d} flush_dispatched={d} avg_batch={d} {s} {s}", .{
        desc,                                               efd,                                                     ratio,                                                                                                                                  qfull,
        state_obs.counters.tx_flush_calls.load(.monotonic), state_obs.counters.tx_flush_dispatched.load(.monotonic), if (state_obs.counters.tx_flush_dispatched.load(.monotonic) > 0) desc / state_obs.counters.tx_flush_dispatched.load(.monotonic) else 0, shard_fbs.getWritten(),
        wake_fbs.getWritten(),
    });

    const deq = pipeline_counters.g_pipeline.tx_dispatch_dequeue_us.load(.monotonic);
    const val = pipeline_counters.g_pipeline.tx_dispatch_validate_us.load(.monotonic);
    const clu = pipeline_counters.g_pipeline.tx_dispatch_conn_lookup_us.load(.monotonic);
    const snd = pipeline_counters.g_pipeline.tx_dispatch_send_us.load(.monotonic);
    const rel = pipeline_counters.g_pipeline.tx_dispatch_release_us.load(.monotonic);
    const req = pipeline_counters.g_pipeline.tx_dispatch_requeue_us.load(.monotonic);
    const total = deq + val + clu + snd + rel + req;
    if (total > 0) {
        std.log.warn("TX_DISPATCH_SUB: dequeue={d}us({d}%) validate={d}us({d}%) conn_lookup={d}us({d}%) send={d}us({d}%) release={d}us({d}%) requeue={d}us({d}%)", .{
            deq, deq * 100 / total,
            val, val * 100 / total,
            clu, clu * 100 / total,
            snd, snd * 100 / total,
            rel, rel * 100 / total,
            req, req * 100 / total,
        });
    }
}

/// 从 statsCallback 抽取：每 shard 的 PIPELINE 深度行 + ENGINE 池/统计行。
/// 依 rt（遍历 shards）与缓存的 shard_stats 快照（指针传入，不重读引擎）。
pub fn emitPerShardPipelineStats(rt: *runtime.StackRuntime, shard_stats: *const [uds_state_mod.MAX_SHARDS]?zlink.Stats) void {
    for (rt.shards, 0..) |*shard, si| {
        const is_io = shard.is_io_worker;
        const tx_agg_enq = shard.tx_agg_enqueued.load(.monotonic);
        const tx_agg_deq = shard.tx_agg_dequeued.load(.monotonic);
        const completion_depth = shard.sessionTable().completionDepth();
        const conn_count = shard.sessionTable().countConns();
        const queue_local_ingress_depth: usize = if (shard.queue_runtime) |queue_runtime|
            queue_runtime.ingress.depth()
        else
            0;
        const queue_local_tx_depth: usize = if (shard.queue_runtime) |queue_runtime|
            queue_runtime.tx.depth()
        else
            0;
        const owner_mailbox_depth = shard.runtime_context.txDepth();

        const tx_agg_depth = if (tx_agg_enq >= tx_agg_deq) tx_agg_enq - tx_agg_deq else 0;

        std.log.warn("PIPELINE shard={} is_io={} conns={} | queue_local: ingress_depth={} tx_depth={} | tx_agg: enq={} deq={} depth={} owner_mailbox_depth={} | completion_depth={}", .{
            shard.shard_idx,           is_io,                conn_count,
            queue_local_ingress_depth, queue_local_tx_depth, tx_agg_enq,
            tx_agg_deq,                tx_agg_depth,         owner_mailbox_depth,
            completion_depth,
        });

        if (shard.protocolEngine()) |engine| {
            const zstats = shard_stats[si].?;
            const d2048 = engine.getPool().slabDiag2048();
            const d512 = engine.getPool().slabDiag512();
            const d256 = engine.getPool().slabDiag256();
            std.log.warn("PIPELINE shard={} ENGINE: rx_frames={} tx_frames={} dropped={} (invalid={} checksum={} unsupported={} tx_qfull={} eq_drop={} rx_qdrop={} reass_drop={} deliver_clone={} deliver_qfull={}) pool_alloc_fail={} | 512slab: alloc={} free={} live={} avail={} pool={} | 2048slab: alloc={} free={} live={} | 256slab: alloc={} free={} live={}", .{
                shard.shard_idx,                 zstats.rx_frames,                zstats.tx_frames,                    zstats.dropped_frames,
                zstats.rx_dropped_invalid_frame, zstats.rx_dropped_checksum_fail, zstats.rx_dropped_unsupported_proto, zstats.tx_dropped_queue_full,
                zstats.event_queue_dropped,      zstats.rx_queue_dropped,         zstats.reassembly_dropped,           zstats.stage_deliver_drop_clone,
                zstats.stage_deliver_drop_queue, zstats.pool_alloc_failures,      d512.total_allocs,                   d512.total_frees,
                d512.live,                       d512.available,                  d512.pool_size,                      d2048.total_allocs,
                d2048.total_frees,               d2048.live,                      d256.total_allocs,                   d256.total_frees,
                d256.live,
            });
        }
    }
}

/// 从 statsCallback 抽取：tx_dispatch 各槽深度 + PIPELINE SUMMARY。
/// 仅读 uds_state_mod 全局与传入的 agg_stats；返回各 dispatch 队列深度之和，
/// 供下游 PIPELINE_GAUGE 使用（与原行为一致）。
pub fn emitTxDispatchDepthSummary(agg_stats: obs_stats.StatsSnapshot) usize {
    const uds_state = uds_state_mod;
    var total_tx_dispatch_depth: usize = 0;
    for (0..uds_state.MAX_SHARDS) |i| {
        const tx_depth = uds_state.txQueueDepth(@intCast(i));
        if (tx_depth > 0) {
            total_tx_dispatch_depth += tx_depth;
            std.log.warn("PIPELINE tx_dispatch[{}] depth={}", .{ i, tx_depth });
        }
    }

    std.log.warn("PIPELINE SUMMARY: rx_pkts={} tx_pkts={} tx_dispatch_total_depth={}", .{
        agg_stats.rx_packets, agg_stats.tx_packets, total_tx_dispatch_depth,
    });
    return total_tx_dispatch_depth;
}

/// 从 statsCallback 收敛：PIPELINE_RATE + FLOW_STAGES/DISPATCH + 每 shard gauge
/// + AF_XDP 诊断 + WATCHDOG/FAULT/BASELINE + PIPELINE_CUM。这些段共享 rate 快照
/// `r` 与 gauge 循环累加的 `total_connected`（看门狗/故障判定依赖），故作为一个整体
/// 收敛；1s 低频回调，无数据面间接调用。
pub fn emitPipelineRateAndWatchdog(rt: *runtime.StackRuntime, shard_stats: *const [uds_state_mod.MAX_SHARDS]?zlink.Stats, total_tx_dispatch_depth: usize) void {
    {
        const r = pipeline_counters.rate();
        std.log.warn("PIPELINE_RATE [window={}ms]: rx={}/s syn={}/s listen={}/s sock={}/s | accept: drain={}/s push={}/s pop={}/s pub={}/s con={}/s | connected: drain={}/s fwd={}/s con={}/s | recv: drain={}/s fwd={}/s con={}/s | closed: drain={}/s fwd={}/s con={}/s | http: req={}/s resp={}/s tx={}/s | FAIL: cmp_full={}/s shm_fail={}/s | dispatch: enq_ok={}/s enq_fail={}/s drop={}/s fallback={}/s | budget: rx_full={}/s", .{
            r.elapsed_ms,
            r.rx_packets,
            r.tcp_syn,
            r.listener_match,
            r.socket_create,
            r.accept_ready_drained,
            r.accept_completion_pushed,
            r.accept_ipc_pop,
            r.accept_publish,
            r.accept_consume,
            r.connected_drained,
            r.connected_forwarded,
            r.connected_consumed,
            r.recv_ready_drained,
            r.recv_ready_forwarded,
            r.recv_ready_consumed,
            r.closed_drained,
            r.closed_forwarded,
            r.closed_consumed,
            r.request_begin,
            r.response_send,
            r.tx_kick,
            r.completion_push_full,
            r.shm_push_fail,
            r.dispatch_enq_ok,
            r.dispatch_enq_fail,
            r.dispatch_dropped,
            r.dispatch_fallback,
            r.rx_batch_full,
        });

        const flow_pc = pipeline_counters.snapshot();
        const syn_drop = if (flow_pc.tcp_syn >= flow_pc.listener_match) flow_pc.tcp_syn - flow_pc.listener_match else 0;
        const listen_drop = if (flow_pc.listener_match >= flow_pc.socket_create) flow_pc.listener_match - flow_pc.socket_create else 0;
        const accept_gap = if (flow_pc.accept_publish >= flow_pc.accept_consume) flow_pc.accept_publish - flow_pc.accept_consume else 0;
        const req_gap = if (flow_pc.accept_consume >= flow_pc.request_begin) flow_pc.accept_consume - flow_pc.request_begin else 0;
        std.log.warn("PIPELINE_FLOW_STAGES: rx={d} [ipv4/tcp=unused] syn={d} listen={d}(gap={d}) sock={d}(gap={d}) | accept: drain={d} push={d} pop={d} pub={d} con={d}(gap={d}) | http: req={d}(gap={d}) resp={d} tx={d}", .{
            flow_pc.rx_packets,
            flow_pc.tcp_syn,
            flow_pc.listener_match,
            syn_drop,
            flow_pc.socket_create,
            listen_drop,
            flow_pc.accept_ready_drained,
            flow_pc.accept_completion_pushed,
            flow_pc.accept_ipc_pop,
            flow_pc.accept_publish,
            flow_pc.accept_consume,
            accept_gap,
            flow_pc.request_begin,
            req_gap,
            flow_pc.response_send,
            flow_pc.tx_kick,
        });
        const disp_total = flow_pc.dispatch_enq_ok + flow_pc.dispatch_enq_fail;
        const disp_fail_rate = if (disp_total > 0) flow_pc.dispatch_enq_fail * 100 / disp_total else 0;
        const rx_budget_rate = if (flow_pc.rx_batch_calls > 0) flow_pc.rx_batch_full * 100 / flow_pc.rx_batch_calls else 0;
        const rx_avg_batch = if (flow_pc.rx_batch_calls > 0) flow_pc.rx_batch_total_pkts / flow_pc.rx_batch_calls else 0;
        std.log.warn("PIPELINE_FLOW_DISPATCH: enq_ok={d} enq_fail={d}({d}%) drop={d} fallback={d} | rx_budget: calls={d} full={d}({d}%) avg={d}", .{
            flow_pc.dispatch_enq_ok, flow_pc.dispatch_enq_fail, disp_fail_rate, flow_pc.dispatch_dropped, flow_pc.dispatch_fallback,
            flow_pc.rx_batch_calls,  flow_pc.rx_batch_full,     rx_budget_rate, rx_avg_batch,
        });

        emitAppWorkerDiagnostics(rt);

        var total_comp_depth: u64 = 0;
        var total_sock_count: u64 = 0;
        var total_listener_count: u64 = 0;
        var total_connected: u64 = 0;
        for (rt.shards, 0..) |*shard, si| {
            const sd = shard.sessionTable().completionDepth();
            const sc = shard.sessionTable().countConns();
            const lc = shard.sessionTable().countListeners();
            var s_init: u64 = 0;
            var s_conn: u64 = 0;
            var s_closing: u64 = 0;
            var s_closed: u64 = 0;
            for (shard.sessionTable().conns, 0..) |conn, idx| {
                if (!shard.sessionTable().conn_in_use.isSet(idx)) continue;
                switch (conn.state) {
                    .init => s_init += 1,
                    .connected => {
                        s_conn += 1;
                        total_connected += 1;
                    },
                    .closing => s_closing += 1,
                    .closed => s_closed += 1,
                    else => {},
                }
            }
            total_comp_depth += sd;
            total_sock_count += sc;
            total_listener_count += lc;
            std.log.warn("PIPELINE_SHARD[{}]: worker={} queue={} is_io={} comp_depth={} sockets={} (conn={} init={} closing={} closed={}) listeners={}", .{
                si, shard.worker_id, shard.queue_id, shard.is_io_worker, sd, sc, s_conn, s_init, s_closing, s_closed, lc,
            });
        }
        const tx_dispatch_wouldblock = state_obs.counters.tx_dispatch_wouldblock.load(.monotonic);
        std.log.warn("PIPELINE_GAUGE: completion_depth={} sockets={} connected={} listeners={} tx_dispatch_depth={} send_wouldblock={}", .{
            total_comp_depth, total_sock_count, total_connected, total_listener_count, total_tx_dispatch_depth, tx_dispatch_wouldblock,
        });

        emitAfXdpPipelineDiagnostics(rt);

        const wd_result = pipeline_counters.g_watchdog.check(r, total_connected);
        switch (wd_result.status) {
            .healthy => {},
            .no_progress => {
                std.log.warn("WATCHDOG: no_progress stalls={} conns={} baseline={} rx={}/s accept={}/s req={}/s tx={}/s", .{
                    wd_result.consecutive_stalls, total_connected,       wd_result.baseline_rate,
                    wd_result.rx_rate,            wd_result.accept_rate, wd_result.request_rate,
                    wd_result.tx_rate,
                });
            },
            .progress_lost => {
                const snap_ts = runtime.monotonicNowNs();
                std.log.err("FAULT BEGIN snapshot_ts={} consecutive_stalls={} active_conns={}", .{ snap_ts, wd_result.consecutive_stalls, total_connected });
                std.log.err("FAULT STOPPED rx={} accept={} request={} tx={}", .{ wd_result.rx_stopped, wd_result.accept_stopped, wd_result.request_stopped, wd_result.tx_stopped });
                std.log.err("FAULT CAUSE={any}", .{wd_result.cause});
                // P1-SELF-HEAL 2026-09-08 (Task5): 检测到前向进展丢失
                // 后立即触发自愈（熔断上限内）。其余 FAULT 诊断日志保持原样。
                self_healing.triggerSelfHealing(wd_result.cause);
                std.log.err("FAULT RATES rx={d} accept={d} request={d} tx={d} baseline={d} decline_pct={d}", .{
                    wd_result.rx_rate, wd_result.accept_rate, wd_result.request_rate, wd_result.tx_rate, wd_result.baseline_rate, wd_result.decline_ratio_pct,
                });
                const lp = pipeline_counters.lastProgressMsAgo(snap_ts);
                std.log.err("FAULT LAST_PROGRESS rx_ms_ago={d} accept_ms_ago={d} request_ms_ago={d} tx_ms_ago={d}", .{
                    lp.rx, lp.accept, lp.request, lp.tx,
                });
                const hist = pipeline_counters.rateHistory();
                for (hist.buf[0..hist.count], 0..) |hr, hi| {
                    std.log.err("FAULT HIST idx={d} rx={d} accept={d} request={d} tx={d}", .{
                        hi, hr.rx_packets, hr.accept_publish, hr.request_begin, hr.tx_kick,
                    });
                }
                const pc = pipeline_counters.snapshot();
                std.log.err("FAULT CUM rx={d} syn={d} sock_create={d} accept_drain={d} accept_push={d} accept_pop={d} accept_pub={d} accept_con={d} recv_drain={d} recv_fwd={d} recv_con={d} http_req={d} http_resp={d} tx_kick={d} cmp_full={d} shm_fail={d}", .{
                    pc.rx_packets,           pc.tcp_syn,                  pc.socket_create,
                    pc.accept_ready_drained, pc.accept_completion_pushed, pc.accept_ipc_pop,
                    pc.accept_publish,       pc.accept_consume,           pc.recv_ready_drained,
                    pc.recv_ready_forwarded, pc.recv_ready_consumed,      pc.request_begin,
                    pc.response_send,        pc.tx_kick,                  pc.completion_push_full,
                    pc.shm_push_fail,
                });
                for (rt.shards, 0..) |*shard, si| {
                    const sd = shard.sessionTable().completionDepth();
                    const sc = shard.sessionTable().countConns();
                    if (shard.protocolEngine() != null) {
                        const zs = shard_stats[si].?;
                        std.log.err("FAULT SHARD idx={d} worker={d} queue={d} is_io={} comp_depth={d} sockets={d} rx_frames={d} tx_frames={d} dropped={d} eq_drop={d} rx_qdrop={d} event_q_depth={d} tx_ring_depth={d} pool_fail={d}", .{
                            si,                     shard.worker_id,     shard.queue_id,       shard.is_io_worker, sd,                     sc, zs.rx_frames, zs.tx_frames, zs.dropped_frames,
                            zs.event_queue_dropped, zs.rx_queue_dropped, zs.event_queue_depth, zs.tx_ring_depth,   zs.pool_alloc_failures,
                        });
                    } else {
                        std.log.err("FAULT SHARD idx={d} worker={d} queue={d} is_io={} no_engine=1 comp_depth={d} sockets={d}", .{ si, shard.worker_id, shard.queue_id, shard.is_io_worker, sd, sc });
                    }
                }
                if (rt.debugAfXdp()) |af| {
                    std.log.err("FAULT AF_XDP fill={d} comp={d} rx_entries={d} tx_entries={d} rx_seen={d} rx_dropped={d} tx_ring_full={d} need_wakeup={} poll_calls={d}", .{
                        af.fill_level, af.comp_level, af.rx_entries, af.tx_entries, af.rx_seen_packets, af.rx_dropped, af.tx_ring_full, af.need_wakeup, af.poll_calls,
                    });
                }
                for (0..uds_state_mod.MAX_SHARDS) |i| {
                    const tx_depth = uds_state_mod.txQueueDepth(@intCast(i));
                    std.log.err("FAULT TX_DISPATCH idx={d} depth={d}", .{ i, tx_depth });
                }
                std.log.err("FAULT END", .{});
            },
            .already_reported => {},
        }

        if (!pipeline_counters.g_baseline_captured and
            pipeline_counters.g_rate_history_count >= 4 and
            r.rx_packets > 0 and r.accept_publish > 0 and
            r.request_begin > 0 and r.tx_kick > 0 and
            wd_result.status == .healthy)
        {
            pipeline_counters.g_baseline_captured = true;
            const bl_ts = runtime.monotonicNowNs();
            std.log.err("BASELINE BEGIN snapshot_ts={}", .{bl_ts});
            std.log.err("BASELINE RATES rx={d} accept={d} request={d} tx={d}", .{
                r.rx_packets, r.accept_publish, r.request_begin, r.tx_kick,
            });
            const bl_pc = pipeline_counters.snapshot();
            std.log.err("BASELINE CUM rx={d} syn={d} accept_pub={d} accept_con={d} http_req={d} http_resp={d} tx_kick={d}", .{
                bl_pc.rx_packets,    bl_pc.tcp_syn,       bl_pc.accept_publish, bl_pc.accept_consume,
                bl_pc.request_begin, bl_pc.response_send, bl_pc.tx_kick,
            });
            for (rt.shards, 0..) |*shard, si| {
                const sd = shard.sessionTable().completionDepth();
                const sc = shard.sessionTable().countConns();
                std.log.err("BASELINE SHARD idx={d} worker={d} queue={d} is_io={} comp_depth={d} sockets={d}", .{
                    si, shard.worker_id, shard.queue_id, shard.is_io_worker, sd, sc,
                });
            }
            if (rt.debugAfXdp()) |af| {
                std.log.err("BASELINE AF_XDP fill={d} comp={d} rx_seen={d} tx_ring_full={d} poll_calls={d}", .{
                    af.fill_level, af.comp_level, af.rx_seen_packets, af.tx_ring_full, af.poll_calls,
                });
            }
            std.log.err("BASELINE END", .{});
        }

        emitPipelineCumulative();
    }
}

/// 从 statsCallback 抽取：每 shard 的 CONTRACT zlink_stats / PIPELINE_STAGES /
/// PIPELINE_FLOW 行。依 rt 与缓存的 shard_stats 快照（指针传入）。
pub fn emitPerShardContractStats(rt: *runtime.StackRuntime, shard_stats: *const [uds_state_mod.MAX_SHARDS]?zlink.Stats) void {
    for (rt.shards, 0..) |*shard, si| {
        if (shard.protocolEngine() != null) {
            const zstats = shard_stats[si].?;
            std.log.info("CONTRACT zlink_stats: worker={} rx_frames={} tcp_segments={} dropped_frames={} rx_dropped_invalid_frame={} rx_dropped_checksum_fail={} rx_dropped_unsupported_proto={} tx_dropped_queue_full={} event_queue_dropped={} rx_queue_dropped={} reassembly_dropped={} deliver_drop_clone={} deliver_drop_queue={} pool_alloc_failures={} event_queue_depth={} tx_ring_depth={} | batch_fail={} frame_fail={} udp_deliver={}", .{
                shard.worker_id,                 zstats.rx_frames,                zstats.tcp_segments,                 zstats.dropped_frames,
                zstats.rx_dropped_invalid_frame, zstats.rx_dropped_checksum_fail, zstats.rx_dropped_unsupported_proto, zstats.tx_dropped_queue_full,
                zstats.event_queue_dropped,      zstats.rx_queue_dropped,         zstats.reassembly_dropped,           zstats.stage_deliver_drop_clone,
                zstats.stage_deliver_drop_queue, zstats.pool_alloc_failures,      zstats.event_queue_depth,            zstats.tx_ring_depth,
                zstats.rx_dropped_batch_fail,    zstats.rx_dropped_frame_fail,    zstats.rx_dropped_udp_deliver,
            });
            std.log.info("PIPELINE_STAGES: worker={} tcp_payload={} deliver_ok={} deliver_drop_clone={} deliver_drop_queue={} tx_push_ok={} tx_push_fail={} send_wouldblock={}", .{
                shard.worker_id,                 zstats.stage_rx_tcp_payload,     zstats.stage_deliver_ok,
                zstats.stage_deliver_drop_clone, zstats.stage_deliver_drop_queue, zstats.stage_tx_ring_push_ok,
                zstats.stage_tx_ring_push_fail,  zstats.stage_send_wouldblock,
            });
            std.log.warn("PIPELINE_FLOW shard={} is_io={} | rx_frames={} tcp_payload={} deliver_ok={} tx_push_ok={} tx_frames={} tx_agg_enq={} tx_agg_deq={} dropped={}", .{
                shard.shard_idx,                        shard.is_io_worker,
                zstats.rx_frames,                       zstats.stage_rx_tcp_payload,
                zstats.stage_deliver_ok,                zstats.stage_tx_ring_push_ok,
                zstats.tx_frames,                       shard.tx_agg_enqueued.load(.monotonic),
                shard.tx_agg_dequeued.load(.monotonic), zstats.dropped_frames,
            });
        }
    }
}
