//! 执行路径各子阶段与连接控制面诊断输出。
const std = @import("std");
const runtime = @import("../core/runtime.zig");
const obs_stats = @import("../../observability/stats.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const uds_state_mod = @import("../../ipc/uds/state.zig");
const app_registry = @import("../../ipc/uds/app_registry.zig");
const state_obs = @import("../../ipc/uds/state_observability.zig");
const os_compat = @import("../../common/os_compat.zig");
const swallowed = @import("../../common/swallowed.zig");

// 控制面速率追踪（delta 采样）
var g_prev_ctrl_accept_received: u64 = 0;
var g_prev_ctrl_accept_processed: u64 = 0;
var g_prev_ctrl_close_received: u64 = 0;
var g_prev_ctrl_close_processed: u64 = 0;
var g_prev_ctrl_ts_ns: u64 = 0;

/// 发送子阶段诊断（Timer 校准 / zig_api.send / Engine send）。
/// 从 statsCallback 抽取：三段均为“读全局探针计数 + 日志”的自包含段，1s 低频调用。
pub fn emitSendSubstageDiagnostics() void {
    // ── Timer 校准统计（RTO 调度 vs 取消）──
    {
        const tcal = @import("../../abi/zig_api.zig").runtimeHandle();
        if (tcal.shards.len > 0) {
            if (tcal.shards[0].protocolEngine()) |cal_engine| {
                const c = cal_engine.timer.diagCalibration();
                std.log.warn("TIMER_CALIB: sched_rtx={d} cancel={d} cancel_underflow_guarded={d} early_requeue={d} active={d} heap_len={d} heap_cap={d}", .{ c[0], c[1], cal_engine.timer.diagCancelUnderflowGuarded(), c[2], c[3], cal_engine.timer.heapLen(), cal_engine.timer.heapCap() });
                const ms = cal_engine.timer.diagMapState();
                std.log.warn("TIMER_MAP: count={d} capacity={d} sched_total={d} sched_rtx={d}", .{ ms[0], ms[1], ms[2], ms[3] });
                const zp2 = obs_stats.globalZlinkProbe();
                const qf = zp2.send_qt_fast.load(.monotonic);
                const qm = zp2.send_qt_med.load(.monotonic);
                const qs = zp2.send_qt_slow.load(.monotonic);
                std.log.warn("SEND_DIST: fast<10us={d} med10-100us={d} slow>100us={d}", .{ qf, qm, qs });
            }
        }
    }

    // ── zig_api.send 子阶段 (从 pipeline_counters 采集) ──
    {
        const zs = pipeline_counters.g_pipeline.zig_api_send_setup_us.load(.monotonic);
        const ze = pipeline_counters.g_pipeline.zig_api_send_engine_us.load(.monotonic);
        const zn = pipeline_counters.g_pipeline.zig_api_send_notify_us.load(.monotonic);
        const zt = zs + ze + zn;
        if (zt > 0) {
            std.log.warn("ZIG_API_SEND_SUB: setup={d}us({d}%) engine={d}us({d}%) notify={d}us({d}%)", .{
                zs, if (zt > 0) zs * 100 / zt else 0,
                ze, if (zt > 0) ze * 100 / zt else 0,
                zn, if (zt > 0) zn * 100 / zt else 0,
            });
        }
    }

    // ── Engine send 子阶段耗时 (从 ZlinkProbeStats 采集) ──
    {
        const zp = obs_stats.globalZlinkProbe();
        const sl = zp.send_session_lookup_ns.load(.monotonic);
        const cw = zp.send_cwnd_ns.load(.monotonic);
        const ap = zp.send_alloc_packet_ns.load(.monotonic);
        const bf = zp.send_build_frame_ns.load(.monotonic);
        const tp = zp.send_tx_push_ns.load(.monotonic);
        const fl = zp.send_finalize_lookup_ns.load(.monotonic);
        const fe = zp.send_finalize_enqueue_ns.load(.monotonic);
        const ft = zp.send_finalize_timer_ns.load(.monotonic);
        const pe = zp.send_push_event_ns.load(.monotonic);
        const total = sl + cw + ap + bf + tp + fl + fe + ft + pe;
        if (total > 0) {
            std.log.warn("ENGINE_SEND_SUB: session_lookup={d}ns({d}%) cwnd={d}ns({d}%) alloc_pkt={d}ns({d}%) build_frame={d}ns({d}%) tx_push={d}ns({d}%) rtx_lookup={d}ns({d}%) rtx_enq={d}ns({d}%) rtx_timer={d}ns({d}%) push_evt={d}ns({d}%)", .{
                sl, if (total > 0) sl * 100 / total else 0,
                cw, if (total > 0) cw * 100 / total else 0,
                ap, if (total > 0) ap * 100 / total else 0,
                bf, if (total > 0) bf * 100 / total else 0,
                tp, if (total > 0) tp * 100 / total else 0,
                fl, if (total > 0) fl * 100 / total else 0,
                fe, if (total > 0) fe * 100 / total else 0,
                ft, if (total > 0) ft * 100 / total else 0,
                pe, if (total > 0) pe * 100 / total else 0,
            });
        }
    }
}

/// 连接生命周期 / accept 链 / 控制面生命周期与速率诊断。
/// 从 statsCallback 抽取：均仅读 pipeline 快照与文件级
/// g_prev_ctrl_* 静态发式量（delta 采样），自包含、1s 低频。
pub fn emitConnControlPlaneDiagnostics() void {
    {
        const lc = pipeline_counters.snapshot();
        const live = if (lc.conn_alloc >= lc.conn_destroy) lc.conn_alloc - lc.conn_destroy else 0;
        const est_live = if (lc.conn_established >= lc.conn_close) lc.conn_established - lc.conn_close else 0;
        const close_pending = if (lc.conn_close >= lc.conn_destroy) lc.conn_close - lc.conn_destroy else 0;
        std.log.warn("CONN_LIFECYCLE: alloc={d} alloc_fail={d} established={d} close={d} destroy={d} | live={d} est_live={d} close_pending_gc={d}", .{
            lc.conn_alloc, lc.conn_alloc_fail, lc.conn_established, lc.conn_close, lc.conn_destroy,
            live,          est_live,           close_pending,
        });
    }

    {
        const ac = pipeline_counters.snapshot();
        const pub_all = ac.accept_publish + ac.accept_publish_via_connected;
        const pub_con_gap = if (pub_all >= ac.accept_consume) pub_all - ac.accept_consume else 0;
        const claim_gap = if (ac.accept_claim >= ac.accept_complete) ac.accept_claim - ac.accept_complete else 0;
        std.log.warn("ACCEPT_CHAIN: drain={d} push={d} pop={d} pub={d} pub_via_conn={d} con={d} claim={d} complete={d} | pub_all_paths={d} pub_con_gap={d}(=pub_via_conn if match) claim_complete_gap={d}", .{
            ac.accept_ready_drained, ac.accept_completion_pushed,     ac.accept_ipc_pop,
            ac.accept_publish,       ac.accept_publish_via_connected, ac.accept_consume,
            ac.accept_claim,         ac.accept_complete,              pub_all,
            pub_con_gap,             claim_gap,
        });
    }

    {
        const cc = pipeline_counters.snapshot();
        const acc_reg_pending = if (cc.ctrl_accept_received >= cc.ctrl_accept_processed)
            cc.ctrl_accept_received - cc.ctrl_accept_processed
        else
            0;
        const age_max_ns = cc.register_pending_age_max_ns;
        const age_avg_ns = if (cc.ctrl_accept_processed > 0)
            cc.register_pending_age_sum_ns / cc.ctrl_accept_processed
        else
            0;
        const close_backlog = if (cc.ctrl_close_received >= cc.ctrl_close_processed)
            cc.ctrl_close_received - cc.ctrl_close_processed
        else
            0;
        std.log.warn("CONTROL_PLANE_LIFECYCLE: accept_received={d} accept_processed={d} accept_failed={d} register_pending={d} | close_received={d} close_processed={d} close_backlog={d} | register_age_max={d}us avg={d}us", .{
            cc.ctrl_accept_received, cc.ctrl_accept_processed, cc.ctrl_accept_failed, acc_reg_pending,
            cc.ctrl_close_received,  cc.ctrl_close_processed,  close_backlog,         age_max_ns / 1000,
            age_avg_ns / 1000,
        });
    }

    {
        const cc = pipeline_counters.snapshot();
        const now_ns = pipeline_counters.monotonicNowNs();
        if (g_prev_ctrl_ts_ns > 0 and g_prev_ctrl_ts_ns < now_ns) {
            const elapsed_ns = now_ns - g_prev_ctrl_ts_ns;
            const elapsed_s = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000_000.0;
            if (elapsed_s > 0.0) {
                const accept_recv_delta = cc.ctrl_accept_received -| g_prev_ctrl_accept_received;
                const accept_done_delta = cc.ctrl_accept_processed -| g_prev_ctrl_accept_processed;
                const close_recv_delta = cc.ctrl_close_received -| g_prev_ctrl_close_received;
                const close_done_delta = cc.ctrl_close_processed -| g_prev_ctrl_close_processed;
                const accept_recv_rate = @as(u64, @intFromFloat(@as(f64, @floatFromInt(accept_recv_delta)) / elapsed_s));
                const accept_done_rate = @as(u64, @intFromFloat(@as(f64, @floatFromInt(accept_done_delta)) / elapsed_s));
                const close_recv_rate = @as(u64, @intFromFloat(@as(f64, @floatFromInt(close_recv_delta)) / elapsed_s));
                const close_done_rate = @as(u64, @intFromFloat(@as(f64, @floatFromInt(close_done_delta)) / elapsed_s));
                std.log.warn("CONTROL_PLANE_RATE: accept_recv={d}/s accept_done={d}/s close_recv={d}/s close_done={d}/s interval={d}ms", .{
                    accept_recv_rate,       accept_done_rate, close_recv_rate, close_done_rate,
                    elapsed_ns / 1_000_000,
                });
            }
        }
        g_prev_ctrl_accept_received = cc.ctrl_accept_received;
        g_prev_ctrl_accept_processed = cc.ctrl_accept_processed;
        g_prev_ctrl_close_received = cc.ctrl_close_received;
        g_prev_ctrl_close_processed = cc.ctrl_close_processed;
        g_prev_ctrl_ts_ns = now_ns;
    }

    {
        const cc = pipeline_counters.snapshot();
        const eventfd_avg = if (cc.ctrl_accept_processed > 0) cc.accept_stage_eventfd_ns / cc.ctrl_accept_processed else 0;
        const register_avg = if (cc.ctrl_accept_processed > 0) cc.accept_stage_register_ns / cc.ctrl_accept_processed else 0;
        const sendmsg_avg = if (cc.ctrl_accept_processed > 0) cc.accept_stage_sendmsg_ns / cc.ctrl_accept_processed else 0;
        std.log.warn("CONTROL_PLANE_STAGE: eventfd_avg={d}us register_avg={d}us sendmsg_avg={d}us", .{
            eventfd_avg / 1000, register_avg / 1000, sendmsg_avg / 1000,
        });
    }
}

/// 从 statsCallback 抽取：RETRY_REASON + DELIVERY_QUEUE_DEPTH/FLUSH 两段。
/// 均仅读 uds_state 全局原子计数 + 日志，1s 低频调用，无 rt 依赖。
pub fn emitDeliveryRetryDiagnostics() void {
    {
        const dq_full = state_obs.counters.retry_delivery_queue_full.load(.monotonic);
        const dq_alloc = state_obs.counters.retry_delivery_alloc_fail.load(.monotonic);
        const dq_no_pending = state_obs.counters.retry_delivery_no_pending.load(.monotonic);
        const dq_stale = state_obs.counters.retry_delivery_stale_conn.load(.monotonic);
        const dq_ok = state_obs.counters.retry_delivery_ok.load(.monotonic);
        const dq_total = dq_full + dq_alloc + dq_no_pending + dq_stale + dq_ok;
        const dq_full_pct: u64 = if (dq_total > 0) (dq_full * 100) / dq_total else 0;
        const dq_alloc_pct: u64 = if (dq_total > 0) (dq_alloc * 100) / dq_total else 0;
        const dq_nopending_pct: u64 = if (dq_total > 0) (dq_no_pending * 100) / dq_total else 0;
        const dq_stale_pct: u64 = if (dq_total > 0) (dq_stale * 100) / dq_total else 0;

        const tx_wb = state_obs.counters.tx_dispatch_wouldblock.load(.monotonic);
        const tx_s0 = state_obs.counters.tx_dispatch_sent_zero.load(.monotonic);
        const tx_ps = state_obs.counters.tx_dispatch_partial_send.load(.monotonic);
        const tx_rq = state_obs.counters.tx_dispatch_requeue_full.load(.monotonic);
        const tx_retry_total = tx_wb + tx_s0 + tx_ps + tx_rq;
        const tx_wb_pct: u64 = if (tx_retry_total > 0) (tx_wb * 100) / tx_retry_total else 0;
        const tx_s0_pct: u64 = if (tx_retry_total > 0) (tx_s0 * 100) / tx_retry_total else 0;
        const tx_ps_pct: u64 = if (tx_retry_total > 0) (tx_ps * 100) / tx_retry_total else 0;

        const dd_attempt = state_obs.counters.direct_delivery_attempt.load(.monotonic);
        const dd_success = state_obs.counters.direct_delivery_success.load(.monotonic);
        const dd_ring_full = state_obs.counters.direct_delivery_fallback_ring_full.load(.monotonic);
        const dd_dead_efd = state_obs.counters.direct_delivery_fallback_dead_efd.load(.monotonic);
        const dd_success_pct: u64 = if (dd_attempt > 0) (dd_success * 100) / dd_attempt else 100;
        const cd_connected = state_obs.counters.control_delivery_connected.load(.monotonic);
        const cd_send_ready = state_obs.counters.control_delivery_send_ready.load(.monotonic);
        const cd_terminal = state_obs.counters.control_delivery_terminal.load(.monotonic);

        std.log.warn("RETRY_REASON: delivery[total={d} ok={d} queue_full={d}({d}%) alloc_fail={d}({d}%) no_pending={d}({d}%) stale_conn={d}({d}%)] | STALE_DETAIL[no_app={d} stopping={d} retain={d} efd={d} removed={d}] | tx_dispatch[total={d} wouldblock={d}({d}%) sent_zero={d}({d}%) partial_send={d}({d}%) requeue_full={d}] | terminal_tx_drop={d} | DIRECT[attempt={d} success={d}({d}%) ring_full={d} dead_efd={d}] | CONTROL[connected={d} send_ready={d} terminal={d}]", .{
            dq_total,                                                         dq_ok,
            dq_full,                                                          dq_full_pct,
            dq_alloc,                                                         dq_alloc_pct,
            dq_no_pending,                                                    dq_nopending_pct,
            dq_stale,                                                         dq_stale_pct,
            state_obs.counters.retry_delivery_stale_no_app.load(.monotonic),  state_obs.counters.retry_delivery_stale_stopping.load(.monotonic),
            state_obs.counters.retry_delivery_stale_retain.load(.monotonic),  state_obs.counters.retry_delivery_stale_efd.load(.monotonic),
            state_obs.counters.retry_delivery_stale_removed.load(.monotonic), tx_retry_total,
            tx_wb,                                                            tx_wb_pct,
            tx_s0,                                                            tx_s0_pct,
            tx_ps,                                                            tx_ps_pct,
            tx_rq,                                                            state_obs.counters.terminal_tx_drop.load(.monotonic),
            dd_attempt,                                                       dd_success,
            dd_success_pct,                                                   dd_ring_full,
            dd_dead_efd,                                                      cd_connected,
            cd_send_ready,                                                    cd_terminal,
        });
    }

    {
        const dq_sum = state_obs.counters.delivery_queue_depth_sum.load(.monotonic);
        const dq_samples = state_obs.counters.delivery_queue_depth_samples.load(.monotonic);
        const dq_max = state_obs.counters.delivery_queue_depth_max.load(.monotonic);
        const dq_avg: u64 = if (dq_samples > 0) dq_sum / dq_samples else 0;

        const fi = state_obs.counters.tx_flush_items.load(.monotonic);
        const fd = state_obs.counters.tx_flush_dispatched.load(.monotonic);
        const flush_avg_batch: u64 = if (fd > 0) fi / fd else 0;
        const fc = state_obs.counters.tx_flush_calls.load(.monotonic);
        const flush_empty_ratio: u64 = if (fc > 0) ((fc - fd) * 100) / fc else 0;

        std.log.warn("DELIVERY_QUEUE_DEPTH: avg={d} max={d} samples={d} | FLUSH_BATCH: items={d} dispatched_calls={d} total_calls={d} avg_batch={d} empty_ratio={d}%", .{
            dq_avg,          dq_max,            dq_samples,
            fi,              fd,                fc,
            flush_avg_batch, flush_empty_ratio,
        });

        // 阶段二：交付路径 flush 原因分解
        const dfc = state_obs.counters.delivery_flush_calls.load(.monotonic);
        const dfe = state_obs.counters.delivery_flush_empty.load(.monotonic);
        const dfs = state_obs.counters.delivery_flush_shm_full.load(.monotonic);
        const dfe2 = state_obs.counters.delivery_flush_efd_retry.load(.monotonic);
        const dfa = state_obs.counters.delivery_flush_ack_full.load(.monotonic);
        // B0：lock_contended / 部分成功 / retry 最大排队年龄（独立于混计 shm_full）
        const dflc = state_obs.counters.delivery_flush_lock_contended.load(.monotonic);
        const dfp = state_obs.counters.delivery_flush_partial.load(.monotonic);
        const drage_ns = state_obs.counters.delivery_retry_age_max_ns.load(.monotonic);
        const df_total = dfc + dfe + dfs + dfe2 + dfa;
        if (df_total > 0) {
            const bh = &state_obs.counters.delivery_flush_batch_hist;
            std.log.warn("DELIVERY_FLUSH: calls={d} empty={d}({d}%) shm_full={d}({d}%) efd_retry={d}({d}%) ack_full={d}({d}%) | batch_hist=[{d},{d},{d},{d},{d},{d},{d},{d},{d},{d},{d}]", .{
                dfc,
                dfe,
                if (dfc > 0) dfe * 100 / dfc else 0,
                dfs,
                if (dfc > 0) dfs * 100 / dfc else 0,
                dfe2,
                if (dfc > 0) dfe2 * 100 / dfc else 0,
                dfa,
                if (dfc > 0) dfa * 100 / dfc else 0,
                bh[0].load(.monotonic),
                bh[1].load(.monotonic),
                bh[2].load(.monotonic),
                bh[3].load(.monotonic),
                bh[4].load(.monotonic),
                bh[5].load(.monotonic),
                bh[6].load(.monotonic),
                bh[7].load(.monotonic),
                bh[8].load(.monotonic),
                bh[9].load(.monotonic),
                bh[10].load(.monotonic),
            });
        }
        // B0：独立导出 lock_contended / 部分成功 / retry 最大排队年龄（ms），供固定配置 A/B 基线解析。
        std.log.warn("DELIVERY_FLUSH_B0: lock_contended={d} partial={d} retry_age_max_ms={d}", .{
            dflc, dfp, drage_ns / std.time.ns_per_ms,
        });
        // B1：连续同 Sub-Ring 可批量占比（容量侧测量；顺序危害致保留逐项路径，见 findings.md B1）。
        const dfri = state_obs.counters.delivery_flush_ring_items.load(.monotonic);
        const dfra = state_obs.counters.delivery_flush_ring_adjacent.load(.monotonic);
        std.log.warn("DELIVERY_FLUSH_B1: ring_items={d} ring_adjacent={d} batchable_pct={d}", .{
            dfri, dfra, if (dfri > 0) dfra * 100 / dfri else 0,
        });
    }
}

/// 从 statsCallback 抽取：V7_TCP_STATE 连接状态分布快照。
/// 仅依赖 rt（遍历 shard sessionTable 取 zlink TCP 状态），1s 低频调用。
pub fn emitTcpStateSnapshot(rt: *runtime.StackRuntime) void {
    var state_counts: [11]u32 = .{0} ** 11;
    var total_conns: u32 = 0;
    var fb_init: u32 = 0;
    var fb_connected: u32 = 0;
    var fb_closing: u32 = 0;
    var fb_closed: u32 = 0;
    var fb_other: u32 = 0;
    var null_zlink_count: u32 = 0;
    var lookup_fail_count: u32 = 0;
    var ok_count: u32 = 0;
    for (rt.shards) |*shard| {
        var c_iter = shard.sessionTable().conn_in_use.iterator(.{});
        while (c_iter.next()) |idx| {
            const c = &shard.sessionTable().conns[idx];
            if (shard.protocolEngine()) |eng| {
                if (c.zlink_conn) |h| {
                    if (eng.getTcpState(h)) |ts| {
                        const ti: u32 = @intCast(@intFromEnum(ts));
                        if (ti < state_counts.len) state_counts[ti] += 1;
                        total_conns += 1;
                        ok_count += 1;
                    } else |_| {
                        total_conns += 1;
                        lookup_fail_count += 1;
                        switch (c.state) {
                            .init => fb_init += 1,
                            .connected => fb_connected += 1,
                            .closing => fb_closing += 1,
                            .closed => fb_closed += 1,
                            else => fb_other += 1,
                        }
                    }
                } else {
                    total_conns += 1;
                    null_zlink_count += 1;
                    switch (c.state) {
                        .init => fb_init += 1,
                        .connected => fb_connected += 1,
                        .closing => fb_closing += 1,
                        .closed => fb_closed += 1,
                        else => fb_other += 1,
                    }
                }
            } else {
                total_conns += 1;
                fb_other += 1;
            }
        }
    }
    std.log.warn("V7_TCP_STATE total={} ok={} null_zlink={} lookup_fail={} | zlink: closed={} listen={} syn_sent={} syn_rcvd={} established={} fin_wait_1={} fin_wait_2={} close_wait={} closing={} last_ack={} time_wait={} | zlstack_fallback: init={} connected={} closing={} closed={} other={}", .{
        total_conns,     ok_count,        null_zlink_count, lookup_fail_count,
        state_counts[0], state_counts[1], state_counts[2],  state_counts[3],
        state_counts[4], state_counts[5], state_counts[6],  state_counts[7],
        state_counts[8], state_counts[9], state_counts[10], fb_init,
        fb_connected,    fb_closing,      fb_closed,        fb_other,
    });
}

/// 从 statsCallback 抽取：CONTRACT sampler / stage_ns / zlink_probe 三行。
/// 依 rt（debugAfXdp）与全局聚合快照；agg_stats 在本函数内重新
/// snapshot（与文件既有“每段各自 snapshot”惯例一致，1s 低频）。
pub fn emitContractSamplerDiagnostics(rt: *runtime.StackRuntime) void {
    const agg_stats = obs_stats.globalStats().snapshot();
    if (rt.debugAfXdp()) |af| {
        std.log.info("CONTRACT sampler: rx_pkts={} tx_pkts={} rx_bytes={} tx_bytes={} errors={} | af_xdp stage={s} fd={} bind_ok={} map_registered={} rx_ready={} tx_ready={} fill={} comp={} rx_seen={} rx_chunk_claim_fail={} rx_chunk_duplicate={} rx_chunk_fill_return={} poll_calls={} poll_errno={} tx_sendto_calls={} completion_reclaimed={} tx_ring_full={}", .{
            agg_stats.rx_packets,    agg_stats.tx_packets,    agg_stats.rx_bytes, agg_stats.tx_bytes,    agg_stats.errors,
            af.stage_name,           af.xsk_fd,               af.bind_ok,         af.map_registered,     af.rx_ring_ready,
            af.tx_ring_ready,        af.fill_level,           af.comp_level,      af.rx_seen_packets,    af.rx_chunk_claim_fail,
            af.rx_chunk_duplicate,   af.rx_chunk_fill_return, af.poll_fd_calls,   af.poll_fd_last_errno, af.tx_wakeup_sendto_calls,
            af.completion_reclaimed, af.tx_ring_full,
        });
    } else {
        std.log.info("CONTRACT sampler: rx_pkts={} tx_pkts={} rx_bytes={} tx_bytes={} errors={}", .{
            agg_stats.rx_packets, agg_stats.tx_packets, agg_stats.rx_bytes, agg_stats.tx_bytes, agg_stats.errors,
        });
    }

    std.log.info("CONTRACT stage_ns: poll={}/{} max={}us backend_rx={}/{} max={}us ingest={}/{} zlink_ingest={}/{} drain={}/{} advance={}/{} flush={}/{} app_recv={}/{} app_parse={}/{} app_handler={}/{} app_send={}/{}", .{
        agg_stats.stage.poll_calls,       agg_stats.stage.poll_ns,        @as(f64, @floatFromInt(agg_stats.stage.poll_max_ns)) / 1000.0,
        agg_stats.stage.backend_rx_calls, agg_stats.stage.backend_rx_ns,  @as(f64, @floatFromInt(agg_stats.stage.backend_rx_max_ns)) / 1000.0,
        agg_stats.stage.ingest_calls,     agg_stats.stage.ingest_ns,      agg_stats.stage.zlink_ingest_calls,
        agg_stats.stage.zlink_ingest_ns,  agg_stats.stage.drain_calls,    agg_stats.stage.drain_ns,
        agg_stats.stage.advance_calls,    agg_stats.stage.advance_ns,     agg_stats.stage.flush_calls,
        agg_stats.stage.flush_ns,         agg_stats.stage.app_recv_calls, agg_stats.stage.app_recv_ns,
        agg_stats.stage.app_parse_calls,  agg_stats.stage.app_parse_ns,   agg_stats.stage.app_handler_calls,
        agg_stats.stage.app_handler_ns,   agg_stats.stage.app_send_calls, agg_stats.stage.app_send_ns,
    });

    std.log.info("CONTRACT zlink_probe: packets={} batch_ns={} frame_ns={} l2_ns={} l3_ns={} tcp_dispatch_ns={} tcp_parse_ns={} lookup_ns={} tcp_state_ns={} ring_ns={}", .{
        agg_stats.zlink.packets,      agg_stats.zlink.process_frame_batch_ns, agg_stats.zlink.process_frame_ns,
        agg_stats.zlink.l2_parse_ns,  agg_stats.zlink.l3_parse_ns,            agg_stats.zlink.tcp_dispatch_ns,
        agg_stats.zlink.tcp_parse_ns, agg_stats.zlink.session_lookup_ns,      agg_stats.zlink.tcp_state_path_ns,
        agg_stats.zlink.ring_ops_ns,
    });
}

/// 从 statsCallback 抽取：LOCK_DIAGNOSTICS + TX_DRAIN_DIST + NAPI_STATE 三段。
/// 依赖 rt（shard 遍历）与 uds_state 全局原子（此处用文件级 uds_state_mod）。
pub fn emitLockAndDrainDiagnostics(rt: *runtime.StackRuntime) void {
    {
        const lock_calls = state_obs.counters.g_apps_lock_calls.load(.monotonic);
        const lock_wait_ns = state_obs.counters.g_apps_lock_wait_ns.load(.monotonic);
        const lock_wait_avg_ns: u64 = if (lock_calls > 0) lock_wait_ns / lock_calls else 0;
        const lock_spin = state_obs.counters.g_apps_lock_spin_count.load(.monotonic);
        const drain_lock_calls = state_obs.counters.drain_apps_lock_calls.load(.monotonic);
        const drain_lock_wait_ns = state_obs.counters.drain_apps_lock_wait_ns.load(.monotonic);
        const drain_lock_wait_avg_ns: u64 = if (drain_lock_calls > 0) drain_lock_wait_ns / drain_lock_calls else 0;

        const drain_total = state_obs.counters.drain_tx_total.load(.monotonic);
        const drain_empty = state_obs.counters.drain_tx_empty.load(.monotonic);
        const drain_nonempty = state_obs.counters.drain_tx_nonempty.load(.monotonic);
        const empty_ratio: u64 = if (drain_total > 0) (drain_empty * 100) / drain_total else 0;

        std.log.warn("LOCK_DIAGNOSTICS: global_apps_lock[calls={d} wait_avg={d}ns spin={d}] | drain_apps_lock[calls={d} wait_avg={d}ns] | drain_tx[total={d} empty={d} nonempty={d} empty_ratio={d}%]", .{
            lock_calls,       lock_wait_avg_ns,       lock_spin,
            drain_lock_calls, drain_lock_wait_avg_ns, drain_total,
            drain_empty,      drain_nonempty,         empty_ratio,
        });
    }

    {
        // 分布式 app TX drain 验证：各 shard 的 drainTxTraffic 采样分布。
        // 多 app 时应大致均匀；某 shard 独占（如旧版全在 shard 0）说明分布失效。
        var drain_buf: [512]u8 = undefined;
        var drain_fbs = os_compat.io.FixedBufferStream.init(&drain_buf);
        const drain_writer = drain_fbs.writer();
        drain_writer.print(" drain_per_shard=[", .{}) catch {
            swallowed.note(.observability_best_effort);
        };
        var drain_first = true;
        for (&state_obs.counters.drain_tx_per_shard, 0..) |*c, i| {
            const cnt = c.load(.monotonic);
            if (cnt > 0) {
                if (!drain_first) drain_writer.print(",", .{}) catch {
                    swallowed.note(.observability_best_effort);
                };
                drain_writer.print("s{d}={d}", .{ i, cnt }) catch {
                    swallowed.note(.observability_best_effort);
                };
                drain_first = false;
            }
        }
        drain_writer.print("]", .{}) catch {
            swallowed.note(.observability_best_effort);
        };

        const apps = app_registry.registry.global_apps.items.len;
        std.log.warn("TX_DRAIN_DIST: apps={d} shards={d}{s}", .{ apps, rt.shards.len, drain_fbs.getWritten() });
    }

    {
        const shard0 = &rt.shards[0];
        const state_str = @tagName(shard0.drain_hot.drain_state);
        const pworker_state = if (rt.processing_workers.len > 0) blk: {
            const pw = &rt.shards[rt.processing_workers[0].cpu];
            break :blk @tagName(pw.drain_hot.drain_state);
        } else "none";
        std.log.warn("NAPI_STATE: shard0[{s} empty={d} nonempty={d} busy_count={d} idle_count={d} poll_loops={d}] | pworker0[{s} empty={d} nonempty={d} busy_count={d} idle_count={d} poll_loops={d}]", .{
            state_str,                                                                                                          shard0.drain_hot.consecutive_empty,                                                                                      shard0.drain_hot.consecutive_nonempty,
            shard0.drain_state_busy_count,                                                                                      shard0.drain_state_idle_count,                                                                                           shard0.busy_poll_loops,
            pworker_state,                                                                                                      if (rt.processing_workers.len > 0) rt.shards[rt.processing_workers[0].cpu].drain_hot.consecutive_empty else @as(u32, 0), if (rt.processing_workers.len > 0) rt.shards[rt.processing_workers[0].cpu].drain_hot.consecutive_nonempty else @as(u32, 0),
            if (rt.processing_workers.len > 0) rt.shards[rt.processing_workers[0].cpu].drain_state_busy_count else @as(u64, 0), if (rt.processing_workers.len > 0) rt.shards[rt.processing_workers[0].cpu].drain_state_idle_count else @as(u64, 0),      if (rt.processing_workers.len > 0) rt.shards[rt.processing_workers[0].cpu].busy_poll_loops else @as(u64, 0),
        });
    }
}
