//! zlink 探针统计：按阶段记录协议处理时延与计数。
const std = @import("std");
const atomic = std.atomic;

pub const ZlinkProbeSnapshot = struct {
    process_frame_batch_ns: u64,
    process_frame_ns: u64,
    l2_parse_ns: u64,
    l3_parse_ns: u64,
    tcp_dispatch_ns: u64,
    tcp_dispatch_fast_path_ns: u64,
    tcp_dispatch_fast_path_calls: u64,
    tcp_dispatch_generic_path_ns: u64,
    tcp_dispatch_generic_path_calls: u64,
    tcp_dispatch_ctrl_path_ns: u64,
    tcp_dispatch_ctrl_path_calls: u64,
    tcp_parse_ns: u64,
    session_lookup_ns: u64,
    session_lookup_cache_hit_ns: u64,
    session_lookup_cache_hit_calls: u64,
    session_lookup_cache_miss_ns: u64,
    session_lookup_cache_miss_calls: u64,
    session_lookup_table_probe_ns: u64,
    session_lookup_table_probe_calls: u64,
    session_lookup_cache_key_build_ns: u64,
    session_lookup_cache_key_build_calls: u64,
    session_lookup_cache_hash_probe_ns: u64,
    session_lookup_cache_hash_probe_calls: u64,
    tcp_session_lookup_flow_cache_ns: u64,
    tcp_session_lookup_flow_cache_calls: u64,
    tcp_session_lookup_unified_ns: u64,
    tcp_session_lookup_unified_calls: u64,
    tcp_session_lookup_tuple_ns: u64,
    tcp_session_lookup_tuple_calls: u64,
    tcp_session_lookup_pending_ns: u64,
    tcp_session_lookup_pending_calls: u64,
    tcp_session_lookup_wildcard_ns: u64,
    tcp_session_lookup_wildcard_calls: u64,
    tcp_session_lookup_ipv6_tuple_ns: u64,
    tcp_session_lookup_ipv6_tuple_calls: u64,
    tcp_ctrl_syn_ns: u64,
    tcp_ctrl_syn_calls: u64,
    tcp_ctrl_ack_ns: u64,
    tcp_ctrl_ack_calls: u64,
    tcp_ctrl_fin_ns: u64,
    tcp_ctrl_fin_calls: u64,
    tcp_ctrl_rst_ns: u64,
    tcp_ctrl_rst_calls: u64,
    tcp_syn_cookie_verify_ns: u64,
    tcp_syn_cookie_verify_calls: u64,
    tcp_accept_enqueue_ns: u64,
    tcp_accept_enqueue_calls: u64,
    tcp_synack_build_ns: u64,
    tcp_synack_build_calls: u64,
    tcp_synack_tx_ring_push_ns: u64,
    tcp_synack_tx_ring_push_calls: u64,
    tcp_syn_listener_lookup_ns: u64,
    tcp_syn_listener_lookup_calls: u64,
    tcp_syn_rx_classify_ns: u64,
    tcp_syn_rx_classify_calls: u64,
    tcp_syn_rx_exact_match_ns: u64,
    tcp_syn_rx_exact_match_calls: u64,
    tcp_syn_rx_listener_lookup_ns: u64,
    tcp_syn_rx_listener_lookup_calls: u64,
    tcp_syn_rx_tx_meta_build_ns: u64,
    tcp_syn_rx_tx_meta_build_calls: u64,
    tcp_syn_accept_ready_total_ns: u64,
    tcp_syn_accept_ready_total_calls: u64,
    tcp_syn_accept_enqueue_branch_ns: u64,
    tcp_syn_accept_enqueue_branch_calls: u64,
    tcp_syn_synack_branch_total_ns: u64,
    tcp_syn_synack_branch_total_calls: u64,
    tcp_syn_listener_syn_cookie_branch_total_ns: u64,
    tcp_syn_listener_syn_cookie_branch_total_calls: u64,
    tcp_syn_accept_event_emit_ns: u64,
    tcp_syn_accept_event_emit_calls: u64,
    tcp_state_path_ns: u64,
    ring_ops_ns: u64,
    packets: u64,
    engine_send_calls: u64,
    queue_tx_frame_calls: u64,
    push_event_recv_ready_calls: u64,
    push_event_send_ready_calls: u64,
};

pub const ZlinkProbeStats = struct {
    process_frame_batch_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    process_frame_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    l2_parse_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    l3_parse_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_fast_path_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_fast_path_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_generic_path_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_generic_path_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_ctrl_path_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_dispatch_ctrl_path_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_parse_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_hit_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_hit_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_miss_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_miss_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_table_probe_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_table_probe_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_key_build_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_key_build_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_hash_probe_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_cache_hash_probe_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_flow_cache_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_flow_cache_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_unified_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_unified_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_tuple_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_tuple_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_pending_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_pending_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_wildcard_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_wildcard_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_ipv6_tuple_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_session_lookup_ipv6_tuple_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_syn_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_syn_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_ack_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_ack_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_fin_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_fin_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_rst_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_ctrl_rst_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_cookie_verify_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_cookie_verify_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_accept_enqueue_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_accept_enqueue_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_synack_build_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_synack_build_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_synack_tx_ring_push_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_synack_tx_ring_push_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_listener_lookup_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_listener_lookup_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_classify_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_classify_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_exact_match_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_exact_match_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_listener_lookup_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_listener_lookup_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_tx_meta_build_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_rx_tx_meta_build_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_accept_ready_total_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_accept_ready_total_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_accept_enqueue_branch_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_accept_enqueue_branch_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_synack_branch_total_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_synack_branch_total_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_listener_syn_cookie_branch_total_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_listener_syn_cookie_branch_total_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_accept_event_emit_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_syn_accept_event_emit_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_state_path_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    ring_ops_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    packets: atomic.Value(u64) = atomic.Value(u64).init(0),
    engine_send_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    queue_tx_frame_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    push_event_recv_ready_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    push_event_send_ready_calls: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // Engine send 子阶段耗时 (从 engine.stats 复制)
    // ============================================================================
    send_session_lookup_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_cwnd_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_queue_tx_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_alloc_packet_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_build_frame_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_finalize_tx_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_tx_push_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_finalize_lookup_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_finalize_enqueue_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_finalize_timer_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_push_event_ns: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // send 耗时分布
    // ============================================================================
    send_qt_fast: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_qt_med: atomic.Value(u64) = atomic.Value(u64).init(0),
    send_qt_slow: atomic.Value(u64) = atomic.Value(u64).init(0),

    pub fn snapshot(self: *ZlinkProbeStats) ZlinkProbeSnapshot {
        return .{
            .process_frame_batch_ns = self.process_frame_batch_ns.load(.seq_cst),
            .process_frame_ns = self.process_frame_ns.load(.seq_cst),
            .l2_parse_ns = self.l2_parse_ns.load(.seq_cst),
            .l3_parse_ns = self.l3_parse_ns.load(.seq_cst),
            .tcp_dispatch_ns = self.tcp_dispatch_ns.load(.seq_cst),
            .tcp_dispatch_fast_path_ns = self.tcp_dispatch_fast_path_ns.load(.seq_cst),
            .tcp_dispatch_fast_path_calls = self.tcp_dispatch_fast_path_calls.load(.seq_cst),
            .tcp_dispatch_generic_path_ns = self.tcp_dispatch_generic_path_ns.load(.seq_cst),
            .tcp_dispatch_generic_path_calls = self.tcp_dispatch_generic_path_calls.load(.seq_cst),
            .tcp_dispatch_ctrl_path_ns = self.tcp_dispatch_ctrl_path_ns.load(.seq_cst),
            .tcp_dispatch_ctrl_path_calls = self.tcp_dispatch_ctrl_path_calls.load(.seq_cst),
            .tcp_parse_ns = self.tcp_parse_ns.load(.seq_cst),
            .session_lookup_ns = self.session_lookup_ns.load(.seq_cst),
            .session_lookup_cache_hit_ns = self.session_lookup_cache_hit_ns.load(.seq_cst),
            .session_lookup_cache_hit_calls = self.session_lookup_cache_hit_calls.load(.seq_cst),
            .session_lookup_cache_miss_ns = self.session_lookup_cache_miss_ns.load(.seq_cst),
            .session_lookup_cache_miss_calls = self.session_lookup_cache_miss_calls.load(.seq_cst),
            .session_lookup_table_probe_ns = self.session_lookup_table_probe_ns.load(.seq_cst),
            .session_lookup_table_probe_calls = self.session_lookup_table_probe_calls.load(.seq_cst),
            .session_lookup_cache_key_build_ns = self.session_lookup_cache_key_build_ns.load(.seq_cst),
            .session_lookup_cache_key_build_calls = self.session_lookup_cache_key_build_calls.load(.seq_cst),
            .session_lookup_cache_hash_probe_ns = self.session_lookup_cache_hash_probe_ns.load(.seq_cst),
            .session_lookup_cache_hash_probe_calls = self.session_lookup_cache_hash_probe_calls.load(.seq_cst),
            .tcp_session_lookup_flow_cache_ns = self.tcp_session_lookup_flow_cache_ns.load(.seq_cst),
            .tcp_session_lookup_flow_cache_calls = self.tcp_session_lookup_flow_cache_calls.load(.seq_cst),
            .tcp_session_lookup_unified_ns = self.tcp_session_lookup_unified_ns.load(.seq_cst),
            .tcp_session_lookup_unified_calls = self.tcp_session_lookup_unified_calls.load(.seq_cst),
            .tcp_session_lookup_tuple_ns = self.tcp_session_lookup_tuple_ns.load(.seq_cst),
            .tcp_session_lookup_tuple_calls = self.tcp_session_lookup_tuple_calls.load(.seq_cst),
            .tcp_session_lookup_pending_ns = self.tcp_session_lookup_pending_ns.load(.seq_cst),
            .tcp_session_lookup_pending_calls = self.tcp_session_lookup_pending_calls.load(.seq_cst),
            .tcp_session_lookup_wildcard_ns = self.tcp_session_lookup_wildcard_ns.load(.seq_cst),
            .tcp_session_lookup_wildcard_calls = self.tcp_session_lookup_wildcard_calls.load(.seq_cst),
            .tcp_session_lookup_ipv6_tuple_ns = self.tcp_session_lookup_ipv6_tuple_ns.load(.seq_cst),
            .tcp_session_lookup_ipv6_tuple_calls = self.tcp_session_lookup_ipv6_tuple_calls.load(.seq_cst),
            .tcp_ctrl_syn_ns = self.tcp_ctrl_syn_ns.load(.seq_cst),
            .tcp_ctrl_syn_calls = self.tcp_ctrl_syn_calls.load(.seq_cst),
            .tcp_ctrl_ack_ns = self.tcp_ctrl_ack_ns.load(.seq_cst),
            .tcp_ctrl_ack_calls = self.tcp_ctrl_ack_calls.load(.seq_cst),
            .tcp_ctrl_fin_ns = self.tcp_ctrl_fin_ns.load(.seq_cst),
            .tcp_ctrl_fin_calls = self.tcp_ctrl_fin_calls.load(.seq_cst),
            .tcp_ctrl_rst_ns = self.tcp_ctrl_rst_ns.load(.seq_cst),
            .tcp_ctrl_rst_calls = self.tcp_ctrl_rst_calls.load(.seq_cst),
            .tcp_syn_cookie_verify_ns = self.tcp_syn_cookie_verify_ns.load(.seq_cst),
            .tcp_syn_cookie_verify_calls = self.tcp_syn_cookie_verify_calls.load(.seq_cst),
            .tcp_accept_enqueue_ns = self.tcp_accept_enqueue_ns.load(.seq_cst),
            .tcp_accept_enqueue_calls = self.tcp_accept_enqueue_calls.load(.seq_cst),
            .tcp_synack_build_ns = self.tcp_synack_build_ns.load(.seq_cst),
            .tcp_synack_build_calls = self.tcp_synack_build_calls.load(.seq_cst),
            .tcp_synack_tx_ring_push_ns = self.tcp_synack_tx_ring_push_ns.load(.seq_cst),
            .tcp_synack_tx_ring_push_calls = self.tcp_synack_tx_ring_push_calls.load(.seq_cst),
            .tcp_syn_listener_lookup_ns = self.tcp_syn_listener_lookup_ns.load(.seq_cst),
            .tcp_syn_listener_lookup_calls = self.tcp_syn_listener_lookup_calls.load(.seq_cst),
            .tcp_syn_rx_classify_ns = self.tcp_syn_rx_classify_ns.load(.seq_cst),
            .tcp_syn_rx_classify_calls = self.tcp_syn_rx_classify_calls.load(.seq_cst),
            .tcp_syn_rx_exact_match_ns = self.tcp_syn_rx_exact_match_ns.load(.seq_cst),
            .tcp_syn_rx_exact_match_calls = self.tcp_syn_rx_exact_match_calls.load(.seq_cst),
            .tcp_syn_rx_listener_lookup_ns = self.tcp_syn_rx_listener_lookup_ns.load(.seq_cst),
            .tcp_syn_rx_listener_lookup_calls = self.tcp_syn_rx_listener_lookup_calls.load(.seq_cst),
            .tcp_syn_rx_tx_meta_build_ns = self.tcp_syn_rx_tx_meta_build_ns.load(.seq_cst),
            .tcp_syn_rx_tx_meta_build_calls = self.tcp_syn_rx_tx_meta_build_calls.load(.seq_cst),
            .tcp_syn_accept_ready_total_ns = self.tcp_syn_accept_ready_total_ns.load(.seq_cst),
            .tcp_syn_accept_ready_total_calls = self.tcp_syn_accept_ready_total_calls.load(.seq_cst),
            .tcp_syn_accept_enqueue_branch_ns = self.tcp_syn_accept_enqueue_branch_ns.load(.seq_cst),
            .tcp_syn_accept_enqueue_branch_calls = self.tcp_syn_accept_enqueue_branch_calls.load(.seq_cst),
            .tcp_syn_synack_branch_total_ns = self.tcp_syn_synack_branch_total_ns.load(.seq_cst),
            .tcp_syn_synack_branch_total_calls = self.tcp_syn_synack_branch_total_calls.load(.seq_cst),
            .tcp_syn_listener_syn_cookie_branch_total_ns = self.tcp_syn_listener_syn_cookie_branch_total_ns.load(.seq_cst),
            .tcp_syn_listener_syn_cookie_branch_total_calls = self.tcp_syn_listener_syn_cookie_branch_total_calls.load(.seq_cst),
            .tcp_syn_accept_event_emit_ns = self.tcp_syn_accept_event_emit_ns.load(.seq_cst),
            .tcp_syn_accept_event_emit_calls = self.tcp_syn_accept_event_emit_calls.load(.seq_cst),
            .tcp_state_path_ns = self.tcp_state_path_ns.load(.seq_cst),
            .ring_ops_ns = self.ring_ops_ns.load(.seq_cst),
            .packets = self.packets.load(.seq_cst),
            .engine_send_calls = self.engine_send_calls.load(.seq_cst),
            .queue_tx_frame_calls = self.queue_tx_frame_calls.load(.seq_cst),
            .push_event_recv_ready_calls = self.push_event_recv_ready_calls.load(.seq_cst),
            .push_event_send_ready_calls = self.push_event_send_ready_calls.load(.seq_cst),
        };
    }

    pub fn reset(self: *ZlinkProbeStats) void {
        self.process_frame_batch_ns.store(0, .seq_cst);
        self.process_frame_ns.store(0, .seq_cst);
        self.l2_parse_ns.store(0, .seq_cst);
        self.l3_parse_ns.store(0, .seq_cst);
        self.tcp_dispatch_ns.store(0, .seq_cst);
        self.tcp_dispatch_fast_path_ns.store(0, .seq_cst);
        self.tcp_dispatch_fast_path_calls.store(0, .seq_cst);
        self.tcp_dispatch_generic_path_ns.store(0, .seq_cst);
        self.tcp_dispatch_generic_path_calls.store(0, .seq_cst);
        self.tcp_dispatch_ctrl_path_ns.store(0, .seq_cst);
        self.tcp_dispatch_ctrl_path_calls.store(0, .seq_cst);
        self.tcp_parse_ns.store(0, .seq_cst);
        self.session_lookup_ns.store(0, .seq_cst);
        self.session_lookup_cache_hit_ns.store(0, .seq_cst);
        self.session_lookup_cache_hit_calls.store(0, .seq_cst);
        self.session_lookup_cache_miss_ns.store(0, .seq_cst);
        self.session_lookup_cache_miss_calls.store(0, .seq_cst);
        self.session_lookup_table_probe_ns.store(0, .seq_cst);
        self.session_lookup_table_probe_calls.store(0, .seq_cst);
        self.session_lookup_cache_key_build_ns.store(0, .seq_cst);
        self.session_lookup_cache_key_build_calls.store(0, .seq_cst);
        self.session_lookup_cache_hash_probe_ns.store(0, .seq_cst);
        self.session_lookup_cache_hash_probe_calls.store(0, .seq_cst);
        self.tcp_session_lookup_flow_cache_ns.store(0, .seq_cst);
        self.tcp_session_lookup_flow_cache_calls.store(0, .seq_cst);
        self.tcp_session_lookup_unified_ns.store(0, .seq_cst);
        self.tcp_session_lookup_unified_calls.store(0, .seq_cst);
        self.tcp_session_lookup_tuple_ns.store(0, .seq_cst);
        self.tcp_session_lookup_tuple_calls.store(0, .seq_cst);
        self.tcp_session_lookup_pending_ns.store(0, .seq_cst);
        self.tcp_session_lookup_pending_calls.store(0, .seq_cst);
        self.tcp_session_lookup_wildcard_ns.store(0, .seq_cst);
        self.tcp_session_lookup_wildcard_calls.store(0, .seq_cst);
        self.tcp_session_lookup_ipv6_tuple_ns.store(0, .seq_cst);
        self.tcp_session_lookup_ipv6_tuple_calls.store(0, .seq_cst);
        self.tcp_ctrl_syn_ns.store(0, .seq_cst);
        self.tcp_ctrl_syn_calls.store(0, .seq_cst);
        self.tcp_ctrl_ack_ns.store(0, .seq_cst);
        self.tcp_ctrl_ack_calls.store(0, .seq_cst);
        self.tcp_ctrl_fin_ns.store(0, .seq_cst);
        self.tcp_ctrl_fin_calls.store(0, .seq_cst);
        self.tcp_ctrl_rst_ns.store(0, .seq_cst);
        self.tcp_ctrl_rst_calls.store(0, .seq_cst);
        self.tcp_syn_cookie_verify_ns.store(0, .seq_cst);
        self.tcp_syn_cookie_verify_calls.store(0, .seq_cst);
        self.tcp_accept_enqueue_ns.store(0, .seq_cst);
        self.tcp_accept_enqueue_calls.store(0, .seq_cst);
        self.tcp_synack_build_ns.store(0, .seq_cst);
        self.tcp_synack_build_calls.store(0, .seq_cst);
        self.tcp_synack_tx_ring_push_ns.store(0, .seq_cst);
        self.tcp_synack_tx_ring_push_calls.store(0, .seq_cst);
        self.tcp_syn_listener_lookup_ns.store(0, .seq_cst);
        self.tcp_syn_listener_lookup_calls.store(0, .seq_cst);
        self.tcp_syn_rx_classify_ns.store(0, .seq_cst);
        self.tcp_syn_rx_classify_calls.store(0, .seq_cst);
        self.tcp_syn_rx_exact_match_ns.store(0, .seq_cst);
        self.tcp_syn_rx_exact_match_calls.store(0, .seq_cst);
        self.tcp_syn_rx_listener_lookup_ns.store(0, .seq_cst);
        self.tcp_syn_rx_listener_lookup_calls.store(0, .seq_cst);
        self.tcp_syn_rx_tx_meta_build_ns.store(0, .seq_cst);
        self.tcp_syn_rx_tx_meta_build_calls.store(0, .seq_cst);
        self.tcp_syn_accept_ready_total_ns.store(0, .seq_cst);
        self.tcp_syn_accept_ready_total_calls.store(0, .seq_cst);
        self.tcp_syn_accept_enqueue_branch_ns.store(0, .seq_cst);
        self.tcp_syn_accept_enqueue_branch_calls.store(0, .seq_cst);
        self.tcp_syn_synack_branch_total_ns.store(0, .seq_cst);
        self.tcp_syn_synack_branch_total_calls.store(0, .seq_cst);
        self.tcp_syn_listener_syn_cookie_branch_total_ns.store(0, .seq_cst);
        self.tcp_syn_listener_syn_cookie_branch_total_calls.store(0, .seq_cst);
        self.tcp_syn_accept_event_emit_ns.store(0, .seq_cst);
        self.tcp_syn_accept_event_emit_calls.store(0, .seq_cst);
        self.tcp_state_path_ns.store(0, .seq_cst);
        self.ring_ops_ns.store(0, .seq_cst);
        self.packets.store(0, .seq_cst);
        self.engine_send_calls.store(0, .seq_cst);
        self.queue_tx_frame_calls.store(0, .seq_cst);
        self.push_event_recv_ready_calls.store(0, .seq_cst);
        self.push_event_send_ready_calls.store(0, .seq_cst);
    }
};

pub const ZlinkProbePlain = struct {
    process_frame_batch_ns: u64 = 0,
    process_frame_ns: u64 = 0,
    l2_parse_ns: u64 = 0,
    l3_parse_ns: u64 = 0,
    tcp_dispatch_ns: u64 = 0,
    tcp_dispatch_fast_path_ns: u64 = 0,
    tcp_dispatch_fast_path_calls: u64 = 0,
    tcp_dispatch_generic_path_ns: u64 = 0,
    tcp_dispatch_generic_path_calls: u64 = 0,
    tcp_dispatch_ctrl_path_ns: u64 = 0,
    tcp_dispatch_ctrl_path_calls: u64 = 0,
    tcp_parse_ns: u64 = 0,
    session_lookup_ns: u64 = 0,
    session_lookup_cache_hit_ns: u64 = 0,
    session_lookup_cache_hit_calls: u64 = 0,
    session_lookup_cache_miss_ns: u64 = 0,
    session_lookup_cache_miss_calls: u64 = 0,
    session_lookup_table_probe_ns: u64 = 0,
    session_lookup_table_probe_calls: u64 = 0,
    session_lookup_cache_key_build_ns: u64 = 0,
    session_lookup_cache_key_build_calls: u64 = 0,
    session_lookup_cache_hash_probe_ns: u64 = 0,
    session_lookup_cache_hash_probe_calls: u64 = 0,
    tcp_session_lookup_flow_cache_ns: u64 = 0,
    tcp_session_lookup_flow_cache_calls: u64 = 0,
    tcp_session_lookup_unified_ns: u64 = 0,
    tcp_session_lookup_unified_calls: u64 = 0,
    tcp_session_lookup_tuple_ns: u64 = 0,
    tcp_session_lookup_tuple_calls: u64 = 0,
    tcp_session_lookup_pending_ns: u64 = 0,
    tcp_session_lookup_pending_calls: u64 = 0,
    tcp_session_lookup_wildcard_ns: u64 = 0,
    tcp_session_lookup_wildcard_calls: u64 = 0,
    tcp_session_lookup_ipv6_tuple_ns: u64 = 0,
    tcp_session_lookup_ipv6_tuple_calls: u64 = 0,
    tcp_ctrl_syn_ns: u64 = 0,
    tcp_ctrl_syn_calls: u64 = 0,
    tcp_ctrl_ack_ns: u64 = 0,
    tcp_ctrl_ack_calls: u64 = 0,
    tcp_ctrl_fin_ns: u64 = 0,
    tcp_ctrl_fin_calls: u64 = 0,
    tcp_ctrl_rst_ns: u64 = 0,
    tcp_ctrl_rst_calls: u64 = 0,
    tcp_syn_cookie_verify_ns: u64 = 0,
    tcp_syn_cookie_verify_calls: u64 = 0,
    tcp_accept_enqueue_ns: u64 = 0,
    tcp_accept_enqueue_calls: u64 = 0,
    tcp_synack_build_ns: u64 = 0,
    tcp_synack_build_calls: u64 = 0,
    tcp_synack_tx_ring_push_ns: u64 = 0,
    tcp_synack_tx_ring_push_calls: u64 = 0,
    tcp_syn_listener_lookup_ns: u64 = 0,
    tcp_syn_listener_lookup_calls: u64 = 0,
    tcp_syn_rx_classify_ns: u64 = 0,
    tcp_syn_rx_classify_calls: u64 = 0,
    tcp_syn_rx_exact_match_ns: u64 = 0,
    tcp_syn_rx_exact_match_calls: u64 = 0,
    tcp_syn_rx_listener_lookup_ns: u64 = 0,
    tcp_syn_rx_listener_lookup_calls: u64 = 0,
    tcp_syn_rx_tx_meta_build_ns: u64 = 0,
    tcp_syn_rx_tx_meta_build_calls: u64 = 0,
    tcp_syn_accept_ready_total_ns: u64 = 0,
    tcp_syn_accept_ready_total_calls: u64 = 0,
    tcp_syn_accept_enqueue_branch_ns: u64 = 0,
    tcp_syn_accept_enqueue_branch_calls: u64 = 0,
    tcp_syn_synack_branch_total_ns: u64 = 0,
    tcp_syn_synack_branch_total_calls: u64 = 0,
    tcp_syn_listener_syn_cookie_branch_total_ns: u64 = 0,
    tcp_syn_listener_syn_cookie_branch_total_calls: u64 = 0,
    tcp_syn_accept_event_emit_ns: u64 = 0,
    tcp_syn_accept_event_emit_calls: u64 = 0,
    tcp_state_path_ns: u64 = 0,
    ring_ops_ns: u64 = 0,
    packets: u64 = 0,
    engine_send_calls: u64 = 0,
    queue_tx_frame_calls: u64 = 0,
    push_event_recv_ready_calls: u64 = 0,
    push_event_send_ready_calls: u64 = 0,

    // ============================================================================
    // Engine send 子阶段耗时
    // ============================================================================
    send_session_lookup_ns: u64 = 0,
    send_cwnd_ns: u64 = 0,
    send_queue_tx_ns: u64 = 0,
    send_alloc_packet_ns: u64 = 0,
    send_build_frame_ns: u64 = 0,
    send_finalize_tx_ns: u64 = 0,
    send_tx_push_ns: u64 = 0,
    send_finalize_lookup_ns: u64 = 0,
    send_finalize_enqueue_ns: u64 = 0,
    send_finalize_timer_ns: u64 = 0,
    send_push_event_ns: u64 = 0,

    // ============================================================================
    // send 耗时分布
    // ============================================================================
    send_qt_fast: u64 = 0,
    send_qt_med: u64 = 0,
    send_qt_slow: u64 = 0,

    pub fn snapshot(self: *const ZlinkProbePlain) ZlinkProbeSnapshot {
        return .{
            .process_frame_batch_ns = self.process_frame_batch_ns,
            .process_frame_ns = self.process_frame_ns,
            .l2_parse_ns = self.l2_parse_ns,
            .l3_parse_ns = self.l3_parse_ns,
            .tcp_dispatch_ns = self.tcp_dispatch_ns,
            .tcp_dispatch_fast_path_ns = self.tcp_dispatch_fast_path_ns,
            .tcp_dispatch_fast_path_calls = self.tcp_dispatch_fast_path_calls,
            .tcp_dispatch_generic_path_ns = self.tcp_dispatch_generic_path_ns,
            .tcp_dispatch_generic_path_calls = self.tcp_dispatch_generic_path_calls,
            .tcp_dispatch_ctrl_path_ns = self.tcp_dispatch_ctrl_path_ns,
            .tcp_dispatch_ctrl_path_calls = self.tcp_dispatch_ctrl_path_calls,
            .tcp_parse_ns = self.tcp_parse_ns,
            .session_lookup_ns = self.session_lookup_ns,
            .session_lookup_cache_hit_ns = self.session_lookup_cache_hit_ns,
            .session_lookup_cache_hit_calls = self.session_lookup_cache_hit_calls,
            .session_lookup_cache_miss_ns = self.session_lookup_cache_miss_ns,
            .session_lookup_cache_miss_calls = self.session_lookup_cache_miss_calls,
            .session_lookup_table_probe_ns = self.session_lookup_table_probe_ns,
            .session_lookup_table_probe_calls = self.session_lookup_table_probe_calls,
            .session_lookup_cache_key_build_ns = self.session_lookup_cache_key_build_ns,
            .session_lookup_cache_key_build_calls = self.session_lookup_cache_key_build_calls,
            .session_lookup_cache_hash_probe_ns = self.session_lookup_cache_hash_probe_ns,
            .session_lookup_cache_hash_probe_calls = self.session_lookup_cache_hash_probe_calls,
            .tcp_session_lookup_flow_cache_ns = self.tcp_session_lookup_flow_cache_ns,
            .tcp_session_lookup_flow_cache_calls = self.tcp_session_lookup_flow_cache_calls,
            .tcp_session_lookup_unified_ns = self.tcp_session_lookup_unified_ns,
            .tcp_session_lookup_unified_calls = self.tcp_session_lookup_unified_calls,
            .tcp_session_lookup_tuple_ns = self.tcp_session_lookup_tuple_ns,
            .tcp_session_lookup_tuple_calls = self.tcp_session_lookup_tuple_calls,
            .tcp_session_lookup_pending_ns = self.tcp_session_lookup_pending_ns,
            .tcp_session_lookup_pending_calls = self.tcp_session_lookup_pending_calls,
            .tcp_session_lookup_wildcard_ns = self.tcp_session_lookup_wildcard_ns,
            .tcp_session_lookup_wildcard_calls = self.tcp_session_lookup_wildcard_calls,
            .tcp_session_lookup_ipv6_tuple_ns = self.tcp_session_lookup_ipv6_tuple_ns,
            .tcp_session_lookup_ipv6_tuple_calls = self.tcp_session_lookup_ipv6_tuple_calls,
            .tcp_ctrl_syn_ns = self.tcp_ctrl_syn_ns,
            .tcp_ctrl_syn_calls = self.tcp_ctrl_syn_calls,
            .tcp_ctrl_ack_ns = self.tcp_ctrl_ack_ns,
            .tcp_ctrl_ack_calls = self.tcp_ctrl_ack_calls,
            .tcp_ctrl_fin_ns = self.tcp_ctrl_fin_ns,
            .tcp_ctrl_fin_calls = self.tcp_ctrl_fin_calls,
            .tcp_ctrl_rst_ns = self.tcp_ctrl_rst_ns,
            .tcp_ctrl_rst_calls = self.tcp_ctrl_rst_calls,
            .tcp_syn_cookie_verify_ns = self.tcp_syn_cookie_verify_ns,
            .tcp_syn_cookie_verify_calls = self.tcp_syn_cookie_verify_calls,
            .tcp_accept_enqueue_ns = self.tcp_accept_enqueue_ns,
            .tcp_accept_enqueue_calls = self.tcp_accept_enqueue_calls,
            .tcp_synack_build_ns = self.tcp_synack_build_ns,
            .tcp_synack_build_calls = self.tcp_synack_build_calls,
            .tcp_synack_tx_ring_push_ns = self.tcp_synack_tx_ring_push_ns,
            .tcp_synack_tx_ring_push_calls = self.tcp_synack_tx_ring_push_calls,
            .tcp_syn_listener_lookup_ns = self.tcp_syn_listener_lookup_ns,
            .tcp_syn_listener_lookup_calls = self.tcp_syn_listener_lookup_calls,
            .tcp_syn_rx_classify_ns = self.tcp_syn_rx_classify_ns,
            .tcp_syn_rx_classify_calls = self.tcp_syn_rx_classify_calls,
            .tcp_syn_rx_exact_match_ns = self.tcp_syn_rx_exact_match_ns,
            .tcp_syn_rx_exact_match_calls = self.tcp_syn_rx_exact_match_calls,
            .tcp_syn_rx_listener_lookup_ns = self.tcp_syn_rx_listener_lookup_ns,
            .tcp_syn_rx_listener_lookup_calls = self.tcp_syn_rx_listener_lookup_calls,
            .tcp_syn_rx_tx_meta_build_ns = self.tcp_syn_rx_tx_meta_build_ns,
            .tcp_syn_rx_tx_meta_build_calls = self.tcp_syn_rx_tx_meta_build_calls,
            .tcp_syn_accept_ready_total_ns = self.tcp_syn_accept_ready_total_ns,
            .tcp_syn_accept_ready_total_calls = self.tcp_syn_accept_ready_total_calls,
            .tcp_syn_accept_enqueue_branch_ns = self.tcp_syn_accept_enqueue_branch_ns,
            .tcp_syn_accept_enqueue_branch_calls = self.tcp_syn_accept_enqueue_branch_calls,
            .tcp_syn_synack_branch_total_ns = self.tcp_syn_synack_branch_total_ns,
            .tcp_syn_synack_branch_total_calls = self.tcp_syn_synack_branch_total_calls,
            .tcp_syn_listener_syn_cookie_branch_total_ns = self.tcp_syn_listener_syn_cookie_branch_total_ns,
            .tcp_syn_listener_syn_cookie_branch_total_calls = self.tcp_syn_listener_syn_cookie_branch_total_calls,
            .tcp_syn_accept_event_emit_ns = self.tcp_syn_accept_event_emit_ns,
            .tcp_syn_accept_event_emit_calls = self.tcp_syn_accept_event_emit_calls,
            .tcp_state_path_ns = self.tcp_state_path_ns,
            .ring_ops_ns = self.ring_ops_ns,
            .packets = self.packets,
            .engine_send_calls = self.engine_send_calls,
            .queue_tx_frame_calls = self.queue_tx_frame_calls,
            .push_event_recv_ready_calls = self.push_event_recv_ready_calls,
            .push_event_send_ready_calls = self.push_event_send_ready_calls,
        };
    }

    pub fn addToAtomic(self: *const ZlinkProbePlain, target: *ZlinkProbeStats) void {
        _ = target.process_frame_batch_ns.fetchAdd(self.process_frame_batch_ns, .monotonic);
        _ = target.process_frame_ns.fetchAdd(self.process_frame_ns, .monotonic);
        _ = target.l2_parse_ns.fetchAdd(self.l2_parse_ns, .monotonic);
        _ = target.l3_parse_ns.fetchAdd(self.l3_parse_ns, .monotonic);
        _ = target.tcp_dispatch_ns.fetchAdd(self.tcp_dispatch_ns, .monotonic);
        _ = target.tcp_dispatch_fast_path_ns.fetchAdd(self.tcp_dispatch_fast_path_ns, .monotonic);
        _ = target.tcp_dispatch_fast_path_calls.fetchAdd(self.tcp_dispatch_fast_path_calls, .monotonic);
        _ = target.tcp_dispatch_generic_path_ns.fetchAdd(self.tcp_dispatch_generic_path_ns, .monotonic);
        _ = target.tcp_dispatch_generic_path_calls.fetchAdd(self.tcp_dispatch_generic_path_calls, .monotonic);
        _ = target.tcp_dispatch_ctrl_path_ns.fetchAdd(self.tcp_dispatch_ctrl_path_ns, .monotonic);
        _ = target.tcp_dispatch_ctrl_path_calls.fetchAdd(self.tcp_dispatch_ctrl_path_calls, .monotonic);
        _ = target.tcp_parse_ns.fetchAdd(self.tcp_parse_ns, .monotonic);
        _ = target.session_lookup_ns.fetchAdd(self.session_lookup_ns, .monotonic);
        _ = target.session_lookup_cache_hit_ns.fetchAdd(self.session_lookup_cache_hit_ns, .monotonic);
        _ = target.session_lookup_cache_hit_calls.fetchAdd(self.session_lookup_cache_hit_calls, .monotonic);
        _ = target.session_lookup_cache_miss_ns.fetchAdd(self.session_lookup_cache_miss_ns, .monotonic);
        _ = target.session_lookup_cache_miss_calls.fetchAdd(self.session_lookup_cache_miss_calls, .monotonic);
        _ = target.session_lookup_table_probe_ns.fetchAdd(self.session_lookup_table_probe_ns, .monotonic);
        _ = target.session_lookup_table_probe_calls.fetchAdd(self.session_lookup_table_probe_calls, .monotonic);
        _ = target.session_lookup_cache_key_build_ns.fetchAdd(self.session_lookup_cache_key_build_ns, .monotonic);
        _ = target.session_lookup_cache_key_build_calls.fetchAdd(self.session_lookup_cache_key_build_calls, .monotonic);
        _ = target.session_lookup_cache_hash_probe_ns.fetchAdd(self.session_lookup_cache_hash_probe_ns, .monotonic);
        _ = target.session_lookup_cache_hash_probe_calls.fetchAdd(self.session_lookup_cache_hash_probe_calls, .monotonic);
        _ = target.tcp_session_lookup_flow_cache_ns.fetchAdd(self.tcp_session_lookup_flow_cache_ns, .monotonic);
        _ = target.tcp_session_lookup_flow_cache_calls.fetchAdd(self.tcp_session_lookup_flow_cache_calls, .monotonic);
        _ = target.tcp_session_lookup_unified_ns.fetchAdd(self.tcp_session_lookup_unified_ns, .monotonic);
        _ = target.tcp_session_lookup_unified_calls.fetchAdd(self.tcp_session_lookup_unified_calls, .monotonic);
        _ = target.tcp_session_lookup_tuple_ns.fetchAdd(self.tcp_session_lookup_tuple_ns, .monotonic);
        _ = target.tcp_session_lookup_tuple_calls.fetchAdd(self.tcp_session_lookup_tuple_calls, .monotonic);
        _ = target.tcp_session_lookup_pending_ns.fetchAdd(self.tcp_session_lookup_pending_ns, .monotonic);
        _ = target.tcp_session_lookup_pending_calls.fetchAdd(self.tcp_session_lookup_pending_calls, .monotonic);
        _ = target.tcp_session_lookup_wildcard_ns.fetchAdd(self.tcp_session_lookup_wildcard_ns, .monotonic);
        _ = target.tcp_session_lookup_wildcard_calls.fetchAdd(self.tcp_session_lookup_wildcard_calls, .monotonic);
        _ = target.tcp_session_lookup_ipv6_tuple_ns.fetchAdd(self.tcp_session_lookup_ipv6_tuple_ns, .monotonic);
        _ = target.tcp_session_lookup_ipv6_tuple_calls.fetchAdd(self.tcp_session_lookup_ipv6_tuple_calls, .monotonic);
        _ = target.tcp_ctrl_syn_ns.fetchAdd(self.tcp_ctrl_syn_ns, .monotonic);
        _ = target.tcp_ctrl_syn_calls.fetchAdd(self.tcp_ctrl_syn_calls, .monotonic);
        _ = target.tcp_ctrl_ack_ns.fetchAdd(self.tcp_ctrl_ack_ns, .monotonic);
        _ = target.tcp_ctrl_ack_calls.fetchAdd(self.tcp_ctrl_ack_calls, .monotonic);
        _ = target.tcp_ctrl_fin_ns.fetchAdd(self.tcp_ctrl_fin_ns, .monotonic);
        _ = target.tcp_ctrl_fin_calls.fetchAdd(self.tcp_ctrl_fin_calls, .monotonic);
        _ = target.tcp_ctrl_rst_ns.fetchAdd(self.tcp_ctrl_rst_ns, .monotonic);
        _ = target.tcp_ctrl_rst_calls.fetchAdd(self.tcp_ctrl_rst_calls, .monotonic);
        _ = target.tcp_syn_cookie_verify_ns.fetchAdd(self.tcp_syn_cookie_verify_ns, .monotonic);
        _ = target.tcp_syn_cookie_verify_calls.fetchAdd(self.tcp_syn_cookie_verify_calls, .monotonic);
        _ = target.tcp_accept_enqueue_ns.fetchAdd(self.tcp_accept_enqueue_ns, .monotonic);
        _ = target.tcp_accept_enqueue_calls.fetchAdd(self.tcp_accept_enqueue_calls, .monotonic);
        _ = target.tcp_synack_build_ns.fetchAdd(self.tcp_synack_build_ns, .monotonic);
        _ = target.tcp_synack_build_calls.fetchAdd(self.tcp_synack_build_calls, .monotonic);
        _ = target.tcp_synack_tx_ring_push_ns.fetchAdd(self.tcp_synack_tx_ring_push_ns, .monotonic);
        _ = target.tcp_synack_tx_ring_push_calls.fetchAdd(self.tcp_synack_tx_ring_push_calls, .monotonic);
        _ = target.tcp_syn_listener_lookup_ns.fetchAdd(self.tcp_syn_listener_lookup_ns, .monotonic);
        _ = target.tcp_syn_listener_lookup_calls.fetchAdd(self.tcp_syn_listener_lookup_calls, .monotonic);
        _ = target.tcp_syn_rx_classify_ns.fetchAdd(self.tcp_syn_rx_classify_ns, .monotonic);
        _ = target.tcp_syn_rx_classify_calls.fetchAdd(self.tcp_syn_rx_classify_calls, .monotonic);
        _ = target.tcp_syn_rx_exact_match_ns.fetchAdd(self.tcp_syn_rx_exact_match_ns, .monotonic);
        _ = target.tcp_syn_rx_exact_match_calls.fetchAdd(self.tcp_syn_rx_exact_match_calls, .monotonic);
        _ = target.tcp_syn_rx_listener_lookup_ns.fetchAdd(self.tcp_syn_rx_listener_lookup_ns, .monotonic);
        _ = target.tcp_syn_rx_listener_lookup_calls.fetchAdd(self.tcp_syn_rx_listener_lookup_calls, .monotonic);
        _ = target.tcp_syn_rx_tx_meta_build_ns.fetchAdd(self.tcp_syn_rx_tx_meta_build_ns, .monotonic);
        _ = target.tcp_syn_rx_tx_meta_build_calls.fetchAdd(self.tcp_syn_rx_tx_meta_build_calls, .monotonic);
        _ = target.tcp_syn_accept_ready_total_ns.fetchAdd(self.tcp_syn_accept_ready_total_ns, .monotonic);
        _ = target.tcp_syn_accept_ready_total_calls.fetchAdd(self.tcp_syn_accept_ready_total_calls, .monotonic);
        _ = target.tcp_syn_accept_enqueue_branch_ns.fetchAdd(self.tcp_syn_accept_enqueue_branch_ns, .monotonic);
        _ = target.tcp_syn_accept_enqueue_branch_calls.fetchAdd(self.tcp_syn_accept_enqueue_branch_calls, .monotonic);
        _ = target.tcp_syn_synack_branch_total_ns.fetchAdd(self.tcp_syn_synack_branch_total_ns, .monotonic);
        _ = target.tcp_syn_synack_branch_total_calls.fetchAdd(self.tcp_syn_synack_branch_total_calls, .monotonic);
        _ = target.tcp_syn_listener_syn_cookie_branch_total_ns.fetchAdd(self.tcp_syn_listener_syn_cookie_branch_total_ns, .monotonic);
        _ = target.tcp_syn_listener_syn_cookie_branch_total_calls.fetchAdd(self.tcp_syn_listener_syn_cookie_branch_total_calls, .monotonic);
        _ = target.tcp_syn_accept_event_emit_ns.fetchAdd(self.tcp_syn_accept_event_emit_ns, .monotonic);
        _ = target.tcp_syn_accept_event_emit_calls.fetchAdd(self.tcp_syn_accept_event_emit_calls, .monotonic);
        _ = target.tcp_state_path_ns.fetchAdd(self.tcp_state_path_ns, .monotonic);
        _ = target.ring_ops_ns.fetchAdd(self.ring_ops_ns, .monotonic);
        _ = target.packets.fetchAdd(self.packets, .monotonic);
        _ = target.engine_send_calls.fetchAdd(self.engine_send_calls, .monotonic);
        _ = target.queue_tx_frame_calls.fetchAdd(self.queue_tx_frame_calls, .monotonic);
        _ = target.push_event_recv_ready_calls.fetchAdd(self.push_event_recv_ready_calls, .monotonic);
        _ = target.push_event_send_ready_calls.fetchAdd(self.push_event_send_ready_calls, .monotonic);
    }

    pub fn reset(self: *ZlinkProbePlain) void {
        @memset(std.mem.asBytes(self), 0);
    }
};
