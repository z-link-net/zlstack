//! accept 路径与 SYN 追踪诊断输出。
const std = @import("std");
const os_paths = @import("../../common/os_paths.zig");
const runtime = @import("../core/runtime.zig");
const obs_stats = @import("../../observability/stats.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const bpf_mod = @import("../../backend/af_xdp/bpf.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const uds_state_mod = @import("../../ipc/uds/state.zig");
const zlink = @import("zlink");

const XDP_STATS_PIN = os_paths.bpf_xdp_stats;
var g_xdp_stats_fd: ?i32 = null;
var g_nr_cpus: u32 = 0;

fn ensureXdpStatsFd() ?i32 {
    if (g_xdp_stats_fd) |fd| return fd;
    const fd = bpf_mod.openPinnedMap(XDP_STATS_PIN) catch return null;
    g_xdp_stats_fd = fd;
    var mask: std.os.linux.cpu_set_t = .{0} ** @typeInfo(std.os.linux.cpu_set_t).array.len;
    _ = std.os.linux.sched_getaffinity(0, @sizeOf(@TypeOf(mask)), &mask);
    var count: u32 = 0;
    for (mask) |word| count += @popCount(word);
    g_nr_cpus = if (count > 0) count else 1;
    return fd;
}

fn readXdpStat(map_fd: i32, key: u32) u64 {
    var values: [128]u64 = undefined;
    bpf_mod.bpfMapLookupElem(map_fd, &key, &values) catch return 0;
    var sum: u64 = 0;
    const nr = g_nr_cpus;
    for (values[0..nr]) |v| sum += v;
    return sum;
}

/// 从 statsCallback 抽取：ACCEPT_PATH 逐级衔接与 gap 计算。
/// 依 rt 与缓存的 shard_stats 快照（聚合各 shard 引擎计数）。
pub fn emitAcceptPathDiagnostics(rt: *runtime.StackRuntime, shard_stats: *const [uds_state_mod.MAX_SHARDS]?zlink.Stats) void {
    var agg_rx_frames: u64 = 0;
    var agg_listener_hits: u64 = 0;
    var agg_listener_misses: u64 = 0;
    var agg_sess_hits: u64 = 0;
    var agg_sess_misses: u64 = 0;
    var agg_event_q_depth: u32 = 0;
    var agg_event_q_dropped: u64 = 0;
    var agg_dropped_frames: u64 = 0;
    var agg_pool_fail: u64 = 0;
    for (rt.shards, 0..) |*shard, si| {
        if (shard.protocolEngine() != null) {
            const zs = shard_stats[si].?;
            agg_rx_frames += zs.rx_frames;
            agg_listener_hits += zs.listener_lookup_hits;
            agg_listener_misses += zs.listener_lookup_misses;
            agg_sess_hits += zs.session_lookup_hits;
            agg_sess_misses += zs.session_lookup_misses;
            agg_event_q_depth += zs.event_queue_depth;
            agg_event_q_dropped += zs.event_queue_dropped;
            agg_dropped_frames += zs.dropped_frames;
            agg_pool_fail += zs.pool_alloc_failures;
        }
    }
    const ap_pc = pipeline_counters.snapshot();
    const rx_to_listener_gap = if (agg_rx_frames >= agg_listener_hits + agg_listener_misses)
        agg_rx_frames - (agg_listener_hits + agg_listener_misses)
    else
        0;
    const listener_to_syn_gap = if (agg_listener_hits >= ap_pc.tcp_syn)
        agg_listener_hits - ap_pc.tcp_syn
    else
        0;
    const syn_to_sock_gap = if (ap_pc.tcp_syn >= ap_pc.socket_create)
        ap_pc.tcp_syn - ap_pc.socket_create
    else
        0;
    const accept_pub_gap = if (ap_pc.accept_publish >= ap_pc.accept_consume)
        ap_pc.accept_publish - ap_pc.accept_consume
    else
        0;
    const con_to_http_gap = if (ap_pc.accept_consume >= ap_pc.request_begin)
        ap_pc.accept_consume - ap_pc.request_begin
    else
        0;
    std.log.warn("ACCEPT_PATH: rx_frames={d} listener_hit={d} listener_miss={d}(rx_gap={d}) | syn={d}(l_gap={d}) listen={d} sock={d}(s_gap={d}) | accept: drain={d} push={d} pop={d} pub={d} con={d}(gap={d}) | http_req={d}(c_gap={d}) | diag: sess_hit={d} sess_miss={d} ev_q={d} ev_q_drop={d} dropped={d} pool_fail={d}", .{
        agg_rx_frames,        agg_listener_hits,          agg_listener_misses,            rx_to_listener_gap,
        ap_pc.tcp_syn,        listener_to_syn_gap,        ap_pc.listener_match,           ap_pc.socket_create,
        syn_to_sock_gap,      ap_pc.accept_ready_drained, ap_pc.accept_completion_pushed, ap_pc.accept_ipc_pop,
        ap_pc.accept_publish, ap_pc.accept_consume,       accept_pub_gap,                 ap_pc.request_begin,
        con_to_http_gap,      agg_sess_hits,              agg_sess_misses,                agg_event_q_depth,
        agg_event_q_dropped,  agg_dropped_frames,         agg_pool_fail,
    });
}

/// 从 statsCallback 抽取：SYN_TRACE 端到端 SYN 路径逐段 gap。
/// 依 rt（debugAfXdp + shard 聚合）、shard_stats 快照与 agg_stats（nic_tx）。
pub fn emitSynTraceDiagnostics(rt: *runtime.StackRuntime, shard_stats: *const [uds_state_mod.MAX_SHARDS]?zlink.Stats, agg_stats: obs_stats.StatsSnapshot) void {
    var xdp_pass: u64 = 0;
    var xdp_port_hit: u64 = 0;
    var xdp_redirect: u64 = 0;
    var xdp_redir_fail: u64 = 0;
    if (ensureXdpStatsFd()) |fd| {
        xdp_pass = readXdpStat(fd, 0);
        xdp_port_hit = readXdpStat(fd, 1);
        xdp_redirect = readXdpStat(fd, 2);
        xdp_redir_fail = readXdpStat(fd, 3);
    }

    const af_xdp_rx_seen: u64 = if (rt.debugAfXdp()) |af| af.rx_seen_packets else 0;

    var syn_rx_frames: u64 = 0;
    var syn_listener_hits: u64 = 0;
    var syn_sess_hits: u64 = 0;
    var syn_dropped_frames: u64 = 0;
    var syn_tx_frames: u64 = 0;
    for (rt.shards, 0..) |*shard, si| {
        if (shard.protocolEngine() != null) {
            const zs = shard_stats[si].?;
            syn_rx_frames += zs.rx_frames;
            syn_listener_hits += zs.listener_lookup_hits;
            syn_sess_hits += zs.session_lookup_hits;
            syn_dropped_frames += zs.dropped_frames;
            syn_tx_frames += zs.tx_frames;
        }
    }

    const st_pc = pipeline_counters.snapshot();
    const nic_tx: u64 = agg_stats.tx_packets;

    const redir_to_rx_gap = if (xdp_redirect >= af_xdp_rx_seen) xdp_redirect - af_xdp_rx_seen else 0;
    const rx_to_zlink_gap = if (af_xdp_rx_seen >= syn_rx_frames) af_xdp_rx_seen - syn_rx_frames else 0;
    const listener_to_syn_gap = if (syn_listener_hits >= st_pc.tcp_syn) syn_listener_hits - st_pc.tcp_syn else 0;
    const syn_to_sock_gap = if (st_pc.tcp_syn >= st_pc.socket_create) st_pc.tcp_syn - st_pc.socket_create else 0;
    const accept_pub_gap = if (st_pc.accept_publish >= st_pc.accept_consume) st_pc.accept_publish - st_pc.accept_consume else 0;
    const con_to_http_gap = if (st_pc.accept_consume >= st_pc.request_begin) st_pc.accept_consume - st_pc.request_begin else 0;

    const req_to_resp_gap = if (st_pc.request_begin >= st_pc.response_send) st_pc.request_begin - st_pc.response_send else 0;
    const resp_to_enq_gap = if (st_pc.response_send >= st_pc.tx_enqueue) st_pc.response_send - st_pc.tx_enqueue else 0;
    const enq_to_frames_gap = if (st_pc.tx_enqueue >= syn_tx_frames) st_pc.tx_enqueue - syn_tx_frames else 0;
    const frames_to_complete_gap = if (syn_tx_frames >= st_pc.tx_kick) syn_tx_frames - st_pc.tx_kick else 0;
    const complete_to_nic_gap = if (st_pc.tx_kick >= nic_tx) st_pc.tx_kick - nic_tx else 0;

    std.log.warn("SYN_TRACE: xdp_redir={d} xdp_hit={d} xdp_pass={d} redir_fail={d} | af_xdp_rx={d}(gap={d}) | zlink_rx={d}(gap={d}) [listener_hit={d} existing_conn={d} dropped={d}] | tcp_syn={d}(gap={d}) listen_match={d} sock_create={d}(gap={d}) | accept: drain={d} pub={d} con={d}(gap={d}) | http_req={d}(gap={d}) | TX: http_resp={d}(gap={d}) tx_enqueue={d}(gap={d}) tx_frames={d}(gap={d}) tx_kick={d}(gap={d}) nic_tx={d}(gap={d})", .{
        xdp_redirect,               xdp_port_hit,           xdp_pass,             xdp_redir_fail,
        af_xdp_rx_seen,             redir_to_rx_gap,        syn_rx_frames,        rx_to_zlink_gap,
        syn_listener_hits,          syn_sess_hits,          syn_dropped_frames,   st_pc.tcp_syn,
        listener_to_syn_gap,        st_pc.listener_match,   st_pc.socket_create,  syn_to_sock_gap,
        st_pc.accept_ready_drained, st_pc.accept_publish,   st_pc.accept_consume, accept_pub_gap,
        st_pc.request_begin,        con_to_http_gap,        st_pc.response_send,  req_to_resp_gap,
        st_pc.tx_enqueue,           resp_to_enq_gap,        syn_tx_frames,        enq_to_frames_gap,
        st_pc.tx_kick,              frames_to_complete_gap, nic_tx,               complete_to_nic_gap,
    });
}
