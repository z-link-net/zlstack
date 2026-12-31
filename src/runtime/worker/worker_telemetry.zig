//! Worker 遥测（worker_telemetry）
//! 从 app_runtime_worker.zig 拆分：engine 性能探针采样与无进展看门狗。
const std = @import("std");
const zlink = @import("zlink");
const stats_mod = @import("../../observability/stats.zig");
const sched = @import("worker_sched.zig");
const monotonicNowNs = sched.monotonicNowNs;
const hasNoProgress = sched.hasNoProgress;
const AppRuntimeWorker = @import("../app/app_runtime_worker.zig").AppRuntimeWorker;
const idle_streak_threshold: u32 = 256;

pub fn sampleWorkerTelemetry(self: *AppRuntimeWorker, engine: *zlink.Engine) void {
    if (self.probe_update_tick & 1023 == 0 and self.drain_hot.idle_streak < idle_streak_threshold) {
        const probe = engine.getPerfProbe();
        self.shard_zlink_probe.process_frame_batch_ns = probe.process_frame_batch_ns;
        self.shard_zlink_probe.process_frame_ns = probe.process_frame_ns;
        self.shard_zlink_probe.l2_parse_ns = probe.l2_parse_ns;
        self.shard_zlink_probe.l3_parse_ns = probe.l3_parse_ns;
        self.shard_zlink_probe.tcp_dispatch_ns = probe.tcp_dispatch_ns;
        self.shard_zlink_probe.tcp_dispatch_fast_path_ns = probe.tcp_dispatch_fast_path_ns;
        self.shard_zlink_probe.tcp_dispatch_fast_path_calls = probe.tcp_dispatch_fast_path_calls;
        self.shard_zlink_probe.tcp_dispatch_generic_path_ns = probe.tcp_dispatch_generic_path_ns;
        self.shard_zlink_probe.tcp_dispatch_generic_path_calls = probe.tcp_dispatch_generic_path_calls;
        self.shard_zlink_probe.tcp_dispatch_ctrl_path_ns = probe.tcp_dispatch_ctrl_path_ns;
        self.shard_zlink_probe.tcp_dispatch_ctrl_path_calls = probe.tcp_dispatch_ctrl_path_calls;
        self.shard_zlink_probe.tcp_parse_ns = probe.tcp_parse_ns;
        self.shard_zlink_probe.session_lookup_ns = probe.session_lookup_ns;
        self.shard_zlink_probe.session_lookup_cache_hit_ns = probe.session_lookup_cache_hit_ns;
        self.shard_zlink_probe.session_lookup_cache_hit_calls = probe.session_lookup_cache_hit_calls;
        self.shard_zlink_probe.session_lookup_cache_miss_ns = probe.session_lookup_cache_miss_ns;
        self.shard_zlink_probe.session_lookup_cache_miss_calls = probe.session_lookup_cache_miss_calls;
        self.shard_zlink_probe.session_lookup_table_probe_ns = probe.session_lookup_table_probe_ns;
        self.shard_zlink_probe.session_lookup_table_probe_calls = probe.session_lookup_table_probe_calls;
        self.shard_zlink_probe.session_lookup_cache_key_build_ns = probe.session_lookup_cache_key_build_ns;
        self.shard_zlink_probe.session_lookup_cache_key_build_calls = probe.session_lookup_cache_key_build_calls;
        self.shard_zlink_probe.session_lookup_cache_hash_probe_ns = probe.session_lookup_cache_hash_probe_ns;
        self.shard_zlink_probe.session_lookup_cache_hash_probe_calls = probe.session_lookup_cache_hash_probe_calls;
        self.shard_zlink_probe.tcp_session_lookup_flow_cache_ns = probe.tcp_session_lookup_flow_cache_ns;
        self.shard_zlink_probe.tcp_session_lookup_flow_cache_calls = probe.tcp_session_lookup_flow_cache_calls;
        self.shard_zlink_probe.tcp_session_lookup_unified_ns = probe.tcp_session_lookup_unified_ns;
        self.shard_zlink_probe.tcp_session_lookup_unified_calls = probe.tcp_session_lookup_unified_calls;
        self.shard_zlink_probe.tcp_session_lookup_tuple_ns = probe.tcp_session_lookup_tuple_ns;
        self.shard_zlink_probe.tcp_session_lookup_tuple_calls = probe.tcp_session_lookup_tuple_calls;
        self.shard_zlink_probe.tcp_session_lookup_pending_ns = probe.tcp_session_lookup_pending_ns;
        self.shard_zlink_probe.tcp_session_lookup_pending_calls = probe.tcp_session_lookup_pending_calls;
        self.shard_zlink_probe.tcp_session_lookup_wildcard_ns = probe.tcp_session_lookup_wildcard_ns;
        self.shard_zlink_probe.tcp_session_lookup_wildcard_calls = probe.tcp_session_lookup_wildcard_calls;
        self.shard_zlink_probe.tcp_session_lookup_ipv6_tuple_ns = probe.tcp_session_lookup_ipv6_tuple_ns;
        self.shard_zlink_probe.tcp_session_lookup_ipv6_tuple_calls = probe.tcp_session_lookup_ipv6_tuple_calls;
        self.shard_zlink_probe.tcp_ctrl_syn_ns = probe.tcp_ctrl_syn_ns;
        self.shard_zlink_probe.tcp_ctrl_syn_calls = probe.tcp_ctrl_syn_calls;
        self.shard_zlink_probe.tcp_ctrl_ack_ns = probe.tcp_ctrl_ack_ns;
        self.shard_zlink_probe.tcp_ctrl_ack_calls = probe.tcp_ctrl_ack_calls;
        self.shard_zlink_probe.tcp_ctrl_fin_ns = probe.tcp_ctrl_fin_ns;
        self.shard_zlink_probe.tcp_ctrl_fin_calls = probe.tcp_ctrl_fin_calls;
        self.shard_zlink_probe.tcp_ctrl_rst_ns = probe.tcp_ctrl_rst_ns;
        self.shard_zlink_probe.tcp_ctrl_rst_calls = probe.tcp_ctrl_rst_calls;
        self.shard_zlink_probe.tcp_syn_cookie_verify_ns = probe.tcp_syn_cookie_verify_ns;
        self.shard_zlink_probe.tcp_syn_cookie_verify_calls = probe.tcp_syn_cookie_verify_calls;
        self.shard_zlink_probe.tcp_accept_enqueue_ns = probe.tcp_accept_enqueue_ns;
        self.shard_zlink_probe.tcp_accept_enqueue_calls = probe.tcp_accept_enqueue_calls;
        self.shard_zlink_probe.tcp_synack_build_ns = probe.tcp_synack_build_ns;
        self.shard_zlink_probe.tcp_synack_build_calls = probe.tcp_synack_build_calls;
        self.shard_zlink_probe.tcp_synack_tx_ring_push_ns = probe.tcp_synack_tx_ring_push_ns;
        self.shard_zlink_probe.tcp_synack_tx_ring_push_calls = probe.tcp_synack_tx_ring_push_calls;
        self.shard_zlink_probe.tcp_syn_listener_lookup_ns = probe.tcp_syn_listener_lookup_ns;
        self.shard_zlink_probe.tcp_syn_listener_lookup_calls = probe.tcp_syn_listener_lookup_calls;
        self.shard_zlink_probe.tcp_syn_rx_classify_ns = probe.tcp_syn_rx_classify_ns;
        self.shard_zlink_probe.tcp_syn_rx_classify_calls = probe.tcp_syn_rx_classify_calls;
        self.shard_zlink_probe.tcp_syn_rx_exact_match_ns = probe.tcp_syn_rx_exact_match_ns;
        self.shard_zlink_probe.tcp_syn_rx_exact_match_calls = probe.tcp_syn_rx_exact_match_calls;
        self.shard_zlink_probe.tcp_syn_rx_listener_lookup_ns = probe.tcp_syn_rx_listener_lookup_ns;
        self.shard_zlink_probe.tcp_syn_rx_listener_lookup_calls = probe.tcp_syn_rx_listener_lookup_calls;
        self.shard_zlink_probe.tcp_syn_rx_tx_meta_build_ns = probe.tcp_syn_rx_tx_meta_build_ns;
        self.shard_zlink_probe.tcp_syn_rx_tx_meta_build_calls = probe.tcp_syn_rx_tx_meta_build_calls;
        self.shard_zlink_probe.tcp_syn_accept_ready_total_ns = probe.tcp_syn_accept_ready_total_ns;
        self.shard_zlink_probe.tcp_syn_accept_ready_total_calls = probe.tcp_syn_accept_ready_total_calls;
        self.shard_zlink_probe.tcp_syn_accept_enqueue_branch_ns = probe.tcp_syn_accept_enqueue_branch_ns;
        self.shard_zlink_probe.tcp_syn_accept_enqueue_branch_calls = probe.tcp_syn_accept_enqueue_branch_calls;
        self.shard_zlink_probe.tcp_syn_synack_branch_total_ns = probe.tcp_syn_synack_branch_total_ns;
        self.shard_zlink_probe.tcp_syn_synack_branch_total_calls = probe.tcp_syn_synack_branch_total_calls;
        self.shard_zlink_probe.tcp_syn_listener_syn_cookie_branch_total_ns = probe.tcp_syn_listener_syn_cookie_branch_total_ns;
        self.shard_zlink_probe.tcp_syn_listener_syn_cookie_branch_total_calls = probe.tcp_syn_listener_syn_cookie_branch_total_calls;
        self.shard_zlink_probe.tcp_syn_accept_event_emit_ns = probe.tcp_syn_accept_event_emit_ns;
        self.shard_zlink_probe.tcp_syn_accept_event_emit_calls = probe.tcp_syn_accept_event_emit_calls;
        self.shard_zlink_probe.tcp_state_path_ns = probe.tcp_state_path_ns;
        self.shard_zlink_probe.ring_ops_ns = probe.ring_ops_ns;
        self.shard_zlink_probe.packets = probe.packets;
        // 复制引擎发送子阶段统计（从共享引擎原子读取）
        const s = &engine.stats;
        self.shard_zlink_probe.send_session_lookup_ns = s.send_session_lookup_ns.load(.monotonic);
        self.shard_zlink_probe.send_cwnd_ns = s.send_cwnd_ns.load(.monotonic);
        self.shard_zlink_probe.send_queue_tx_ns = s.send_queue_tx_ns.load(.monotonic);
        self.shard_zlink_probe.send_alloc_packet_ns = s.send_alloc_packet_ns.load(.monotonic);
        self.shard_zlink_probe.send_build_frame_ns = s.send_build_frame_ns.load(.monotonic);
        self.shard_zlink_probe.send_finalize_tx_ns = s.send_finalize_tx_ns.load(.monotonic);
        self.shard_zlink_probe.send_tx_push_ns = s.send_tx_push_ns.load(.monotonic);
        self.shard_zlink_probe.send_finalize_lookup_ns = s.send_finalize_lookup_ns.load(.monotonic);
        self.shard_zlink_probe.send_finalize_enqueue_ns = s.send_finalize_enqueue_ns.load(.monotonic);
        self.shard_zlink_probe.send_finalize_timer_ns = s.send_finalize_timer_ns.load(.monotonic);
        self.shard_zlink_probe.send_push_event_ns = s.send_push_event_ns.load(.monotonic);
        self.shard_zlink_probe.send_qt_fast = s.send_qt_fast.load(.monotonic);
        self.shard_zlink_probe.send_qt_med = s.send_qt_med.load(.monotonic);
        self.shard_zlink_probe.send_qt_slow = s.send_qt_slow.load(.monotonic);
        // 更新全局 ZlinkProbeStats（原子存储供跨线程读取）
        const gz = stats_mod.globalZlinkProbe();
        gz.send_session_lookup_ns.store(s.send_session_lookup_ns.load(.monotonic), .monotonic);
        gz.send_cwnd_ns.store(s.send_cwnd_ns.load(.monotonic), .monotonic);
        gz.send_queue_tx_ns.store(s.send_queue_tx_ns.load(.monotonic), .monotonic);
        gz.send_alloc_packet_ns.store(s.send_alloc_packet_ns.load(.monotonic), .monotonic);
        gz.send_build_frame_ns.store(s.send_build_frame_ns.load(.monotonic), .monotonic);
        gz.send_finalize_tx_ns.store(s.send_finalize_tx_ns.load(.monotonic), .monotonic);
        gz.send_tx_push_ns.store(s.send_tx_push_ns.load(.monotonic), .monotonic);
        gz.send_finalize_lookup_ns.store(s.send_finalize_lookup_ns.load(.monotonic), .monotonic);
        gz.send_finalize_enqueue_ns.store(s.send_finalize_enqueue_ns.load(.monotonic), .monotonic);
        gz.send_finalize_timer_ns.store(s.send_finalize_timer_ns.load(.monotonic), .monotonic);
        gz.send_push_event_ns.store(s.send_push_event_ns.load(.monotonic), .monotonic);
        gz.send_qt_fast.store(s.send_qt_fast.load(.monotonic), .monotonic);
        gz.send_qt_med.store(s.send_qt_med.load(.monotonic), .monotonic);
        gz.send_qt_slow.store(s.send_qt_slow.load(.monotonic), .monotonic);
    }
}

pub fn maybeLogNoProgressWatchdog(self: *AppRuntimeWorker) void {
    const curr = sched.NoProgressSnapshot{
        .poll_calls = self.shard_stage_stats.poll_calls,
        .backend_rx_calls = self.shard_stage_stats.backend_rx_calls,
        .zlink_ingest_calls = self.shard_stage_stats.zlink_ingest_calls,
        .app_send_calls = self.shard_stage_stats.app_send_calls,
    };
    const has_conns = self.sessionTable().countConns() > 0;
    if (hasNoProgress(self.no_progress_prev, curr, has_conns)) {
        self.no_progress_streak +%= 1;
        const now_ns = monotonicNowNs();
        if (now_ns >= self.no_progress_last_log_ns + 1_000_000_000) {
            self.no_progress_last_log_ns = now_ns;
            std.log.warn("ZLSTACK_WATCHDOG|worker={d}|queue={d}|streak={d}|conns={d}|poll={d}|backend_rx={d}|ingest={d}|app_send={d}", .{
                self.worker_id,                   self.queue_id,       self.no_progress_streak,
                self.sessionTable().countConns(), curr.poll_calls,     curr.backend_rx_calls,
                curr.zlink_ingest_calls,          curr.app_send_calls,
            });
        }
    } else {
        self.no_progress_streak = 0;
    }
    self.no_progress_prev = curr;
}
