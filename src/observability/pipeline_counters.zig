//! 全局流水线计数器 - 用于定位 QPS=0 时流水线停止在哪一级
//
//! 流水线：
//! NIC → AF_XDP RX → PacketBuf → Ethernet → IPv4 → TCP SYN →
//! listener_match → socket_create → accept_ready →
//! worker drainEngineSignals → completion queue →
//! shm_forward reapOn → app.noteAcceptReady →
//! app reapOn (consume) → HTTP request → response → send() → TX
//
//! 三类可观测性：
//! Counter (累计) — 经过了多少事件
//! Rate    (增量) — 每采样周期打印 delta，一眼看出哪级停了
//! Gauge   (状态) — 当前队列深度、连接数、backlog，判断是否满队列
const std = @import("std");

const counters_types = @import("pipeline_counters_types.zig");

pub const PipelineCountersSnapshot = counters_types.PipelineCountersSnapshot;
pub const PipelineCounters = counters_types.PipelineCounters;
pub const PipelineRate = counters_types.PipelineRate;
pub const PipelineGauges = counters_types.PipelineGauges;

/// 全局单例
pub var g_pipeline: PipelineCounters = .{};

pub fn snapshot() PipelineCountersSnapshot {
    return .{
        .rx_packets = g_pipeline.rx_packets.load(.monotonic),
        .rx_ipv4 = g_pipeline.rx_ipv4.load(.monotonic),
        .rx_tcp = g_pipeline.rx_tcp.load(.monotonic),
        .tcp_syn = g_pipeline.tcp_syn.load(.monotonic),
        .listener_match = g_pipeline.listener_match.load(.monotonic),
        .socket_create = g_pipeline.socket_create.load(.monotonic),
        .accept_ready_drained = g_pipeline.accept_ready_drained.load(.monotonic),
        .accept_completion_pushed = g_pipeline.accept_completion_pushed.load(.monotonic),
        .accept_ipc_pop = g_pipeline.accept_ipc_pop.load(.monotonic),
        .accept_publish = g_pipeline.accept_publish.load(.monotonic),
        .accept_consume = g_pipeline.accept_consume.load(.monotonic),
        .connected_drained = g_pipeline.connected_drained.load(.monotonic),
        .connected_completion_pushed = g_pipeline.connected_completion_pushed.load(.monotonic),
        .connected_forwarded = g_pipeline.connected_forwarded.load(.monotonic),
        .connected_consumed = g_pipeline.connected_consumed.load(.monotonic),
        .recv_ready_drained = g_pipeline.recv_ready_drained.load(.monotonic),
        .recv_ready_forwarded = g_pipeline.recv_ready_forwarded.load(.monotonic),
        .recv_ready_consumed = g_pipeline.recv_ready_consumed.load(.monotonic),
        .closed_drained = g_pipeline.closed_drained.load(.monotonic),
        .closed_forwarded = g_pipeline.closed_forwarded.load(.monotonic),
        .closed_consumed = g_pipeline.closed_consumed.load(.monotonic),
        .completion_push_ok = g_pipeline.completion_push_ok.load(.monotonic),
        .completion_push_full = g_pipeline.completion_push_full.load(.monotonic),
        .shm_push_ok = g_pipeline.shm_push_ok.load(.monotonic),
        .shm_push_fail = g_pipeline.shm_push_fail.load(.monotonic),
        .request_begin = g_pipeline.request_begin.load(.monotonic),
        .response_send = g_pipeline.response_send.load(.monotonic),
        .tx_kick = g_pipeline.tx_kick.load(.monotonic),
        .tx_enqueue = g_pipeline.tx_enqueue.load(.monotonic),
        .tx_alloc = g_pipeline.tx_alloc.load(.monotonic),
        .tx_submit = g_pipeline.tx_submit.load(.monotonic),
        .cq_completion = g_pipeline.cq_completion.load(.monotonic),
        .tx_recycled = g_pipeline.tx_recycled.load(.monotonic),
        .tx_free = g_pipeline.tx_free.load(.monotonic),
        .tx_invalid = g_pipeline.tx_invalid.load(.monotonic),
        .tx_ring_full = g_pipeline.tx_ring_full.load(.monotonic),
        .rx_recycled = g_pipeline.rx_recycled.load(.monotonic),
        .dispatch_enq_ok = g_pipeline.dispatch_enq_ok.load(.monotonic),
        .dispatch_enq_fail = g_pipeline.dispatch_enq_fail.load(.monotonic),
        .dispatch_dropped = g_pipeline.dispatch_dropped.load(.monotonic),
        .dispatch_fallback = g_pipeline.dispatch_fallback.load(.monotonic),
        .rx_batch_calls = g_pipeline.rx_batch_calls.load(.monotonic),
        .rx_batch_full = g_pipeline.rx_batch_full.load(.monotonic),
        .rx_batch_total_pkts = g_pipeline.rx_batch_total_pkts.load(.monotonic),
        .conn_alloc = g_pipeline.conn_alloc.load(.monotonic),
        .conn_alloc_fail = g_pipeline.conn_alloc_fail.load(.monotonic),
        .conn_established = g_pipeline.conn_established.load(.monotonic),
        .conn_close = g_pipeline.conn_close.load(.monotonic),
        .conn_destroy = g_pipeline.conn_destroy.load(.monotonic),
        .accept_publish_via_connected = g_pipeline.accept_publish_via_connected.load(.monotonic),
        .accept_claim = g_pipeline.accept_claim.load(.monotonic),
        .accept_complete = g_pipeline.accept_complete.load(.monotonic),
        .ctrl_accept_received = g_pipeline.ctrl_accept_received.load(.monotonic),
        .ctrl_accept_processed = g_pipeline.ctrl_accept_processed.load(.monotonic),
        .ctrl_accept_failed = g_pipeline.ctrl_accept_failed.load(.monotonic),
        .ctrl_accept_would_block = g_pipeline.ctrl_accept_would_block.load(.monotonic),
        .ctrl_accept_bad_fd = g_pipeline.ctrl_accept_bad_fd.load(.monotonic),
        .ctrl_accept_stale_generation = g_pipeline.ctrl_accept_stale_generation.load(.monotonic),
        .ctrl_accept_listener_not_found = g_pipeline.ctrl_accept_listener_not_found.load(.monotonic),
        .ctrl_accept_other = g_pipeline.ctrl_accept_other.load(.monotonic),
        .ctrl_close_received = g_pipeline.ctrl_close_received.load(.monotonic),
        .ctrl_close_processed = g_pipeline.ctrl_close_processed.load(.monotonic),
        .register_pending_age_max_ns = g_pipeline.register_pending_age_max_ns.load(.monotonic),
        .register_pending_age_sum_ns = g_pipeline.register_pending_age_sum_ns.load(.monotonic),
        .accept_stage_engine_ns = g_pipeline.accept_stage_engine_ns.load(.monotonic),
        .accept_stage_eventfd_ns = g_pipeline.accept_stage_eventfd_ns.load(.monotonic),
        .accept_stage_register_ns = g_pipeline.accept_stage_register_ns.load(.monotonic),
        .accept_stage_sendmsg_ns = g_pipeline.accept_stage_sendmsg_ns.load(.monotonic),
        .tcp_state_null_zlink = g_pipeline.tcp_state_null_zlink.load(.monotonic),
        .tcp_state_lookup_fail = g_pipeline.tcp_state_lookup_fail.load(.monotonic),
        .tcp_state_ok = g_pipeline.tcp_state_ok.load(.monotonic),
        .arp_fast_path_reply = g_pipeline.arp_fast_path_reply.load(.monotonic),
        .arp_fast_path_dropped = g_pipeline.arp_fast_path_dropped.load(.monotonic),
        .delivery_batch_calls = g_pipeline.delivery_batch_calls.load(.monotonic),
        .delivery_batch_items = g_pipeline.delivery_batch_items.load(.monotonic),
        .delivery_batch_max = g_pipeline.delivery_batch_max.load(.monotonic),
        .delivery_rx_reserve_us = g_pipeline.delivery_rx_reserve_us.load(.monotonic),
        .delivery_commit_us = g_pipeline.delivery_commit_us.load(.monotonic),
        .delivery_eventfd_us = g_pipeline.delivery_eventfd_us.load(.monotonic),
        .delivery_retry_items = g_pipeline.delivery_retry_items.load(.monotonic),
        .delivery_pending_items = g_pipeline.delivery_pending_items.load(.monotonic),
        .delivery_copy_bytes = g_pipeline.delivery_copy_bytes.load(.monotonic),
        .delivery_copy_us = g_pipeline.delivery_copy_us.load(.monotonic),
        .delivery_alloc_us = g_pipeline.delivery_alloc_us.load(.monotonic),
        .tx_dispatch_dequeue_us = g_pipeline.tx_dispatch_dequeue_us.load(.monotonic),
        .tx_dispatch_validate_us = g_pipeline.tx_dispatch_validate_us.load(.monotonic),
        .tx_dispatch_conn_lookup_us = g_pipeline.tx_dispatch_conn_lookup_us.load(.monotonic),
        .tx_dispatch_send_us = g_pipeline.tx_dispatch_send_us.load(.monotonic),
        .tx_dispatch_release_us = g_pipeline.tx_dispatch_release_us.load(.monotonic),
        .tx_dispatch_requeue_us = g_pipeline.tx_dispatch_requeue_us.load(.monotonic),
        .zig_api_send_setup_us = g_pipeline.zig_api_send_setup_us.load(.monotonic),
        .zig_api_send_engine_us = g_pipeline.zig_api_send_engine_us.load(.monotonic),
        .zig_api_send_notify_us = g_pipeline.zig_api_send_notify_us.load(.monotonic),
    };
}

// ============================================================================
// Rate — 每采样周期 delta
// ============================================================================
pub var g_prev_snapshot: ?PipelineCountersSnapshot = null;

fn delta(cur: u64, prev: u64) u64 {
    return if (cur >= prev) cur - prev else 0;
}

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
pub const monotonicNowNs = @import("../common/util.zig").monotonicNowNs;
/// 交付年龄等诊断时间戳使用粗粒度时钟，避免每包 kvm 时钟读。
pub const monotonicCoarseNs = @import("../common/util.zig").monotonicCoarseNs;

/// 将 delta 转为 per-second rate。
/// elapsed_ns=0 时返回 raw delta（避免除零）。
fn perSec(d: u64, elapsed_ns: u64) u64 {
    if (elapsed_ns == 0) return d;
    const elapsed_s_x1000 = elapsed_ns / 1_000_000; // 毫秒
    if (elapsed_s_x1000 == 0) return d;
    return d * 1000 / elapsed_s_x1000;
}

var g_prev_timestamp_ns: ?u64 = null;

/// 计算与上次调用的 per-second rate。首次调用返回全 0（无基准）。
pub fn rate() PipelineRate {
    const cur = snapshot();
    const now_ns = monotonicNowNs();

    if (g_prev_snapshot) |prev| {
        const prev_ts = g_prev_timestamp_ns orelse now_ns;
        const elapsed_ns = if (now_ns > prev_ts) now_ns - prev_ts else 1_000_000_000;
        const elapsed_ms = elapsed_ns / 1_000_000;

        const r = PipelineRate{
            .elapsed_ms = elapsed_ms,
            .rx_packets = perSec(delta(cur.rx_packets, prev.rx_packets), elapsed_ns),
            .rx_ipv4 = perSec(delta(cur.rx_ipv4, prev.rx_ipv4), elapsed_ns),
            .rx_tcp = perSec(delta(cur.rx_tcp, prev.rx_tcp), elapsed_ns),
            .tcp_syn = perSec(delta(cur.tcp_syn, prev.tcp_syn), elapsed_ns),
            .listener_match = perSec(delta(cur.listener_match, prev.listener_match), elapsed_ns),
            .socket_create = perSec(delta(cur.socket_create, prev.socket_create), elapsed_ns),
            .accept_ready_drained = perSec(delta(cur.accept_ready_drained, prev.accept_ready_drained), elapsed_ns),
            .accept_completion_pushed = perSec(delta(cur.accept_completion_pushed, prev.accept_completion_pushed), elapsed_ns),
            .accept_ipc_pop = perSec(delta(cur.accept_ipc_pop, prev.accept_ipc_pop), elapsed_ns),
            .accept_publish = perSec(delta(cur.accept_publish, prev.accept_publish), elapsed_ns),
            .accept_consume = perSec(delta(cur.accept_consume, prev.accept_consume), elapsed_ns),
            .connected_drained = perSec(delta(cur.connected_drained, prev.connected_drained), elapsed_ns),
            .connected_forwarded = perSec(delta(cur.connected_forwarded, prev.connected_forwarded), elapsed_ns),
            .connected_consumed = perSec(delta(cur.connected_consumed, prev.connected_consumed), elapsed_ns),
            .recv_ready_drained = perSec(delta(cur.recv_ready_drained, prev.recv_ready_drained), elapsed_ns),
            .recv_ready_forwarded = perSec(delta(cur.recv_ready_forwarded, prev.recv_ready_forwarded), elapsed_ns),
            .recv_ready_consumed = perSec(delta(cur.recv_ready_consumed, prev.recv_ready_consumed), elapsed_ns),
            .closed_drained = perSec(delta(cur.closed_drained, prev.closed_drained), elapsed_ns),
            .closed_forwarded = perSec(delta(cur.closed_forwarded, prev.closed_forwarded), elapsed_ns),
            .closed_consumed = perSec(delta(cur.closed_consumed, prev.closed_consumed), elapsed_ns),
            .completion_push_full = perSec(delta(cur.completion_push_full, prev.completion_push_full), elapsed_ns),
            .shm_push_fail = perSec(delta(cur.shm_push_fail, prev.shm_push_fail), elapsed_ns),
            .request_begin = perSec(delta(cur.request_begin, prev.request_begin), elapsed_ns),
            .response_send = perSec(delta(cur.response_send, prev.response_send), elapsed_ns),
            .tx_kick = perSec(delta(cur.tx_kick, prev.tx_kick), elapsed_ns),
            .tx_enqueue = perSec(delta(cur.tx_enqueue, prev.tx_enqueue), elapsed_ns),
            .tx_alloc = perSec(delta(cur.tx_alloc, prev.tx_alloc), elapsed_ns),
            .tx_submit = perSec(delta(cur.tx_submit, prev.tx_submit), elapsed_ns),
            .cq_completion = perSec(delta(cur.cq_completion, prev.cq_completion), elapsed_ns),
            .tx_recycled = perSec(delta(cur.tx_recycled, prev.tx_recycled), elapsed_ns),
            .tx_free = perSec(delta(cur.tx_free, prev.tx_free), elapsed_ns),
            .tx_invalid = perSec(delta(cur.tx_invalid, prev.tx_invalid), elapsed_ns),
            .tx_ring_full = perSec(delta(cur.tx_ring_full, prev.tx_ring_full), elapsed_ns),
            .rx_recycled = perSec(delta(cur.rx_recycled, prev.rx_recycled), elapsed_ns),
            .dispatch_enq_ok = perSec(delta(cur.dispatch_enq_ok, prev.dispatch_enq_ok), elapsed_ns),
            .dispatch_enq_fail = perSec(delta(cur.dispatch_enq_fail, prev.dispatch_enq_fail), elapsed_ns),
            .dispatch_dropped = perSec(delta(cur.dispatch_dropped, prev.dispatch_dropped), elapsed_ns),
            .dispatch_fallback = perSec(delta(cur.dispatch_fallback, prev.dispatch_fallback), elapsed_ns),
            .rx_batch_full = perSec(delta(cur.rx_batch_full, prev.rx_batch_full), elapsed_ns),
            .delivery_batch_calls = perSec(delta(cur.delivery_batch_calls, prev.delivery_batch_calls), elapsed_ns),
            .delivery_batch_items = perSec(delta(cur.delivery_batch_items, prev.delivery_batch_items), elapsed_ns),
            .delivery_batch_max = delta(cur.delivery_batch_max, prev.delivery_batch_max),
            .delivery_rx_reserve_us = perSec(delta(cur.delivery_rx_reserve_us, prev.delivery_rx_reserve_us), elapsed_ns),
            .delivery_commit_us = perSec(delta(cur.delivery_commit_us, prev.delivery_commit_us), elapsed_ns),
            .delivery_eventfd_us = perSec(delta(cur.delivery_eventfd_us, prev.delivery_eventfd_us), elapsed_ns),
            .delivery_retry_items = perSec(delta(cur.delivery_retry_items, prev.delivery_retry_items), elapsed_ns),
            .delivery_pending_items = perSec(delta(cur.delivery_pending_items, prev.delivery_pending_items), elapsed_ns),
            .delivery_copy_bytes = perSec(delta(cur.delivery_copy_bytes, prev.delivery_copy_bytes), elapsed_ns),
            .delivery_copy_us = perSec(delta(cur.delivery_copy_us, prev.delivery_copy_us), elapsed_ns),
            .delivery_alloc_us = perSec(delta(cur.delivery_alloc_us, prev.delivery_alloc_us), elapsed_ns),
            .tx_dispatch_dequeue_us = perSec(delta(cur.tx_dispatch_dequeue_us, prev.tx_dispatch_dequeue_us), elapsed_ns),
            .tx_dispatch_validate_us = perSec(delta(cur.tx_dispatch_validate_us, prev.tx_dispatch_validate_us), elapsed_ns),
            .tx_dispatch_conn_lookup_us = perSec(delta(cur.tx_dispatch_conn_lookup_us, prev.tx_dispatch_conn_lookup_us), elapsed_ns),
            .tx_dispatch_send_us = perSec(delta(cur.tx_dispatch_send_us, prev.tx_dispatch_send_us), elapsed_ns),
            .tx_dispatch_release_us = perSec(delta(cur.tx_dispatch_release_us, prev.tx_dispatch_release_us), elapsed_ns),
            .tx_dispatch_requeue_us = perSec(delta(cur.tx_dispatch_requeue_us, prev.tx_dispatch_requeue_us), elapsed_ns),
            .zig_api_send_setup_us = perSec(delta(cur.zig_api_send_setup_us, prev.zig_api_send_setup_us), elapsed_ns),
            .zig_api_send_engine_us = perSec(delta(cur.zig_api_send_engine_us, prev.zig_api_send_engine_us), elapsed_ns),
            .zig_api_send_notify_us = perSec(delta(cur.zig_api_send_notify_us, prev.zig_api_send_notify_us), elapsed_ns),
        };
        g_prev_snapshot = cur;
        g_prev_timestamp_ns = now_ns;
        recordRateHistory(r);
        updateLastProgress(r, now_ns);
        return r;
    }
    g_prev_snapshot = cur;
    g_prev_timestamp_ns = now_ns;
    return .{
        .elapsed_ms = 0,
        .rx_packets = 0,
        .rx_ipv4 = 0,
        .rx_tcp = 0,
        .tcp_syn = 0,
        .listener_match = 0,
        .socket_create = 0,
        .accept_ready_drained = 0,
        .accept_completion_pushed = 0,
        .accept_ipc_pop = 0,
        .accept_publish = 0,
        .accept_consume = 0,
        .connected_drained = 0,
        .connected_forwarded = 0,
        .connected_consumed = 0,
        .recv_ready_drained = 0,
        .recv_ready_forwarded = 0,
        .recv_ready_consumed = 0,
        .closed_drained = 0,
        .closed_forwarded = 0,
        .closed_consumed = 0,
        .completion_push_full = 0,
        .shm_push_fail = 0,
        .request_begin = 0,
        .response_send = 0,
        .tx_kick = 0,
        .tx_enqueue = 0,
        .tx_alloc = 0,
        .tx_submit = 0,
        .cq_completion = 0,
        .tx_recycled = 0,
        .tx_free = 0,
        .tx_invalid = 0,
        .tx_ring_full = 0,
        .rx_recycled = 0,
        .dispatch_enq_ok = 0,
        .dispatch_enq_fail = 0,
        .dispatch_dropped = 0,
        .dispatch_fallback = 0,
        .rx_batch_full = 0,
        .delivery_batch_calls = 0,
        .delivery_batch_items = 0,
        .delivery_batch_max = 0,
        .delivery_rx_reserve_us = 0,
        .delivery_commit_us = 0,
        .delivery_eventfd_us = 0,
        .delivery_retry_items = 0,
        .delivery_pending_items = 0,
        .delivery_copy_bytes = 0,
        .delivery_copy_us = 0,
        .delivery_alloc_us = 0,
        .tx_dispatch_dequeue_us = 0,
        .tx_dispatch_validate_us = 0,
        .tx_dispatch_conn_lookup_us = 0,
        .tx_dispatch_send_us = 0,
        .tx_dispatch_release_us = 0,
        .tx_dispatch_requeue_us = 0,
        .zig_api_send_setup_us = 0,
        .zig_api_send_engine_us = 0,
        .zig_api_send_notify_us = 0,
    };
}

// ============================================================================
// Rate History Ring Buffer — 保存最近 N 次 Rate 采样用于趋势分析
// ============================================================================
pub const RATE_HISTORY_SIZE: usize = 16;
pub var g_rate_history: [RATE_HISTORY_SIZE]PipelineRate = std.mem.zeroes([RATE_HISTORY_SIZE]PipelineRate);
pub var g_rate_history_head: usize = 0;
pub var g_rate_history_count: usize = 0;

pub fn rateHistory() struct { buf: [RATE_HISTORY_SIZE]PipelineRate, count: usize } {
    var buf: [RATE_HISTORY_SIZE]PipelineRate = undefined;
    const count = g_rate_history_count;
    if (count == 0) return .{ .buf = buf, .count = 0 };
    // 从最旧到最新排列
    var i: usize = 0;
    while (i < count) : (i += 1) {
        const idx = (g_rate_history_head + RATE_HISTORY_SIZE - count + i) % RATE_HISTORY_SIZE;
        buf[i] = g_rate_history[idx];
    }
    return .{ .buf = buf, .count = count };
}

fn recordRateHistory(r: PipelineRate) void {
    g_rate_history[g_rate_history_head] = r;
    g_rate_history_head = (g_rate_history_head + 1) % RATE_HISTORY_SIZE;
    if (g_rate_history_count < RATE_HISTORY_SIZE) g_rate_history_count += 1;
}

// ============================================================================
// Last Progress Time — 记录每个关键指标最后一次有推进（rate>0）的时间戳
// ============================================================================
pub const LastProgressTimes = struct {
    rx_ns: u64 = 0,
    accept_ns: u64 = 0,
    request_ns: u64 = 0,
    tx_ns: u64 = 0,
};
pub var g_last_progress: LastProgressTimes = .{};

pub fn lastProgressMsAgo(now_ns: u64) LastProgressTimesMs {
    return .{
        .rx = if (g_last_progress.rx_ns > 0) (now_ns - g_last_progress.rx_ns) / 1_000_000 else 0,
        .accept = if (g_last_progress.accept_ns > 0) (now_ns - g_last_progress.accept_ns) / 1_000_000 else 0,
        .request = if (g_last_progress.request_ns > 0) (now_ns - g_last_progress.request_ns) / 1_000_000 else 0,
        .tx = if (g_last_progress.tx_ns > 0) (now_ns - g_last_progress.tx_ns) / 1_000_000 else 0,
    };
}
pub const LastProgressTimesMs = struct {
    rx: u64,
    accept: u64,
    request: u64,
    tx: u64,
};

fn updateLastProgress(r: PipelineRate, now_ns: u64) void {
    if (r.rx_packets > 0) g_last_progress.rx_ns = now_ns;
    if (r.accept_publish > 0) g_last_progress.accept_ns = now_ns;
    if (r.request_begin > 0) g_last_progress.request_ns = now_ns;
    if (r.tx_kick > 0) g_last_progress.tx_ns = now_ns;
}

// ============================================================================
// Forward Progress Watchdog — 检测停滞 + 速率下降趋势
// ============================================================================
pub const WatchdogStatus = enum {
    healthy,
    no_progress, // 所有关键指标 delta=0 或大幅下降
    progress_lost, // 连续 N 次无推进/下降，确认 forward progress lost
    already_reported, // 已报告过，不重复
};

/// 停滞根因分类（P1-SELF-HEAL 2026-09-08 (Task5)）。
/// 细化 StallCause 用于指导 triggerSelfHealing 选择自愈动作：
/// - rx_fill_starved: RX 方向无包且 Fill Ring 空 → 补填 Fill Ring + wakeupKernel
/// - tx_kick_stalled: TX 方向停滞 → 对挂起队列执行 sendto() 重新激活 NAPI
/// - worker_lost_wakeup: worker 睡眠但工作未唤醒 → wakeAllTxDispatch / decouple 全量唤醒
/// - softirq_starved: 软中断饥饿 → sched_yield() 出让 CPU
pub const StallCause = enum(u8) {
    rx_fill_starved,
    tx_kick_stalled,
    worker_lost_wakeup,
    softirq_starved,
    unknown,
};

pub const WatchdogResult = struct {
    status: WatchdogStatus,
    consecutive_stalls: u32,
    rx_stopped: bool,
    accept_stopped: bool,
    request_stopped: bool,
    tx_stopped: bool,
    /// 推断的停滞根因，供自愈引擎选择动作（P1-SELF-HEAL 2026-09-08 (Task5)）。
    cause: StallCause,
    // 速率下降信息
    rx_rate: u64 = 0,
    accept_rate: u64 = 0,
    request_rate: u64 = 0,
    tx_rate: u64 = 0,
    baseline_rate: u64 = 0, // 滚动中位数基线
    decline_ratio_pct: u32 = 0, // 当前速率 / baseline * 100
};

// 滚动基线窗口
const BASELINE_WINDOW: usize = 8;

pub const Watchdog = struct {
    consecutive_zero_stalls: u32 = 0,
    // Rolling baseline: 最近 BASELINE_WINDOW 次采样的 cur_max
    baseline_buf: [BASELINE_WINDOW]u64 = [_]u64{0} ** BASELINE_WINDOW,
    baseline_head: usize = 0,
    baseline_count: usize = 0,
    reported: bool = false,
    threshold: u32 = 3,
    min_active_conns: u64 = 1,
    collapse_pct: u32 = 10, // 10%

    fn recordSample(self: *Watchdog, cur_max: u64) void {
        self.baseline_buf[self.baseline_head] = cur_max;
        self.baseline_head = (self.baseline_head + 1) % BASELINE_WINDOW;
        if (self.baseline_count < BASELINE_WINDOW) self.baseline_count += 1;
    }

    fn medianBaseline(self: *const Watchdog) u64 {
        if (self.baseline_count == 0) return 0;
        // 复制到临时数组并排序
        var tmp: [BASELINE_WINDOW]u64 = undefined;
        var i: usize = 0;
        while (i < self.baseline_count) : (i += 1) {
            const idx = (self.baseline_head + BASELINE_WINDOW - self.baseline_count + i) % BASELINE_WINDOW;
            tmp[i] = self.baseline_buf[idx];
        }
        // 插入排序（BASELINE_WINDOW=8 很小）
        var j: usize = 1;
        while (j < self.baseline_count) : (j += 1) {
            const key = tmp[j];
            var k: usize = j;
            while (k > 0 and tmp[k - 1] > key) {
                tmp[k] = tmp[k - 1];
                k -= 1;
            }
            tmp[k] = key;
        }
        // 中位数
        if (self.baseline_count % 2 == 0) {
            return (tmp[self.baseline_count / 2 - 1] + tmp[self.baseline_count / 2]) / 2;
        } else {
            return tmp[self.baseline_count / 2];
        }
    }

    pub fn check(
        self: *Watchdog,
        r: PipelineRate,
        active_conns: u64,
    ) WatchdogResult {
        const rx_rate = r.rx_packets;
        const accept_rate = r.accept_publish;
        const request_rate = r.request_begin;
        const tx_rate = r.tx_kick;
        const cur_max = @max(@max(rx_rate, accept_rate), @max(request_rate, tx_rate));

        if (self.reported) {
            return .{
                .status = .already_reported,
                .consecutive_stalls = self.consecutive_zero_stalls,
                .rx_stopped = false,
                .accept_stopped = false,
                .request_stopped = false,
                .tx_stopped = false,
                .cause = .unknown,
                .rx_rate = rx_rate,
                .accept_rate = accept_rate,
                .request_rate = request_rate,
                .tx_rate = tx_rate,
                .baseline_rate = self.medianBaseline(),
            };
        }

        // 空闲状态不触发
        if (active_conns < self.min_active_conns) {
            self.consecutive_zero_stalls = 0;
            self.recordSample(cur_max);
            return .{
                .status = .healthy,
                .consecutive_stalls = 0,
                .rx_stopped = false,
                .accept_stopped = false,
                .request_stopped = false,
                .tx_stopped = false,
                .cause = .unknown,
                .rx_rate = rx_rate,
                .accept_rate = accept_rate,
                .request_rate = request_rate,
                .tx_rate = tx_rate,
                .baseline_rate = self.medianBaseline(),
            };
        }

        // 记录当前采样到 rolling baseline
        self.recordSample(cur_max);
        const baseline = self.medianBaseline();

        // 检查 1: 全零停滞
        const all_zero = rx_rate == 0 and accept_rate == 0 and request_rate == 0 and tx_rate == 0;
        const rx_stopped = rx_rate == 0;
        const accept_stopped = accept_rate == 0;
        const request_stopped = request_rate == 0;
        const tx_stopped = tx_rate == 0;

        // 检查 2: 速率崩塌（所有指标低于 baseline 的 collapse_pct%）
        const collapse_threshold = baseline * self.collapse_pct / 100;
        const all_collapsed = rx_rate <= collapse_threshold and
            accept_rate <= collapse_threshold and
            request_rate <= collapse_threshold and
            tx_rate <= collapse_threshold;

        // 修复 2026-10-18（测试门禁 log_errors 误报）：停滞检测必须要求
        // baseline > 0（该运行时曾经见过流量）。从未有流量的运行时
        //（baseline=0，如测试中建立连接但不打流的 App）只是空闲，不是停滞；
        // 旧的 `all_zero or (all_collapsed and baseline>0)` 使全零速率无条件
        // 触发 stalled，全量测试长跑期间 watchdog 周期性 FAULT 刷 log_err。
        // 生产语义不变：曾有过流量的运行时速率崩塌（all_collapsed）仍被检测。
        const stalled = (baseline > 0) and (all_zero or all_collapsed);

        // P1-SELF-HEAL 2026-09-08 (Task5): 停滞根因推断。
        // 依据各维度 0 值组合定位停顿环节：
        // rx 停且 tx 停 → 整条链路无包（rx_fill_starved / softirq_starved）
        // tx 停但 rx 活 → TX 提交/KICK 挂起（tx_kick_stalled）
        // 全局停但连接仍多 → worker 丢唤醒嫌疑（worker_lost_wakeup）
        const cause: StallCause = blk: {
            if (stalled) {
                if (request_stopped and tx_stopped and !rx_stopped) break :blk .tx_kick_stalled;
                if (request_stopped and rx_stopped and !tx_stopped) break :blk .rx_fill_starved;
                if (request_stopped and rx_stopped and tx_stopped and active_conns > self.min_active_conns) {
                    if (self.consecutive_zero_stalls % 2 == 0) {
                        break :blk .softirq_starved;
                    }
                    break :blk .worker_lost_wakeup;
                }
                break :blk .rx_fill_starved;
            }
            break :blk .unknown;
        };

        if (stalled) {
            self.consecutive_zero_stalls += 1;
            if (self.consecutive_zero_stalls >= self.threshold) {
                self.reported = true;
                const ratio = if (baseline > 0)
                    @as(u32, @intCast(cur_max * 100 / baseline))
                else
                    0;
                return .{
                    .status = .progress_lost,
                    .consecutive_stalls = self.consecutive_zero_stalls,
                    .rx_stopped = rx_stopped,
                    .accept_stopped = accept_stopped,
                    .request_stopped = request_stopped,
                    .tx_stopped = tx_stopped,
                    .cause = cause,
                    .rx_rate = rx_rate,
                    .accept_rate = accept_rate,
                    .request_rate = request_rate,
                    .tx_rate = tx_rate,
                    .baseline_rate = baseline,
                    .decline_ratio_pct = ratio,
                };
            }
            return .{
                .status = .no_progress,
                .consecutive_stalls = self.consecutive_zero_stalls,
                .rx_stopped = rx_stopped,
                .accept_stopped = accept_stopped,
                .request_stopped = request_stopped,
                .tx_stopped = tx_stopped,
                .cause = cause,
                .rx_rate = rx_rate,
                .accept_rate = accept_rate,
                .request_rate = request_rate,
                .tx_rate = tx_rate,
                .baseline_rate = baseline,
            };
        }

        self.consecutive_zero_stalls = 0;
        return .{
            .status = .healthy,
            .consecutive_stalls = 0,
            .rx_stopped = false,
            .accept_stopped = false,
            .request_stopped = false,
            .tx_stopped = false,
            .cause = .unknown,
            .rx_rate = rx_rate,
            .accept_rate = accept_rate,
            .request_rate = request_rate,
            .tx_rate = tx_rate,
            .baseline_rate = baseline,
        };
    }

    pub fn reset(self: *Watchdog) void {
        self.consecutive_zero_stalls = 0;
        self.baseline_buf = [_]u64{0} ** BASELINE_WINDOW;
        self.baseline_head = 0;
        self.baseline_count = 0;
        self.reported = false;
    }
};

pub var g_watchdog: Watchdog = .{};

// Baseline snapshot 是否已捕获
pub var g_baseline_captured: bool = false;

// ============================================================================
// 重置
// ============================================================================
pub fn reset() void {
    g_pipeline.rx_packets.store(0, .seq_cst);
    g_pipeline.rx_ipv4.store(0, .seq_cst);
    g_pipeline.rx_tcp.store(0, .seq_cst);
    g_pipeline.tcp_syn.store(0, .seq_cst);
    g_pipeline.listener_match.store(0, .seq_cst);
    g_pipeline.socket_create.store(0, .seq_cst);
    g_pipeline.accept_ready_drained.store(0, .seq_cst);
    g_pipeline.accept_completion_pushed.store(0, .seq_cst);
    g_pipeline.accept_ipc_pop.store(0, .seq_cst);
    g_pipeline.accept_publish.store(0, .seq_cst);
    g_pipeline.accept_consume.store(0, .seq_cst);
    g_pipeline.connected_drained.store(0, .seq_cst);
    g_pipeline.connected_completion_pushed.store(0, .seq_cst);
    g_pipeline.connected_forwarded.store(0, .seq_cst);
    g_pipeline.connected_consumed.store(0, .seq_cst);
    g_pipeline.recv_ready_drained.store(0, .seq_cst);
    g_pipeline.recv_ready_forwarded.store(0, .seq_cst);
    g_pipeline.recv_ready_consumed.store(0, .seq_cst);
    g_pipeline.closed_drained.store(0, .seq_cst);
    g_pipeline.closed_forwarded.store(0, .seq_cst);
    g_pipeline.closed_consumed.store(0, .seq_cst);
    g_pipeline.completion_push_ok.store(0, .seq_cst);
    g_pipeline.completion_push_full.store(0, .seq_cst);
    g_pipeline.shm_push_ok.store(0, .seq_cst);
    g_pipeline.shm_push_fail.store(0, .seq_cst);
    g_pipeline.request_begin.store(0, .seq_cst);
    g_pipeline.response_send.store(0, .seq_cst);
    g_pipeline.tx_kick.store(0, .seq_cst);
    g_pipeline.tx_enqueue.store(0, .seq_cst);
    g_pipeline.tx_alloc.store(0, .seq_cst);
    g_pipeline.tx_submit.store(0, .seq_cst);
    g_pipeline.cq_completion.store(0, .seq_cst);
    g_pipeline.tx_recycled.store(0, .seq_cst);
    g_pipeline.tx_free.store(0, .seq_cst);
    g_pipeline.tx_invalid.store(0, .seq_cst);
    g_pipeline.tx_ring_full.store(0, .seq_cst);
    g_pipeline.tx_submit_ts.store(0, .seq_cst);
    g_pipeline.tx_completion_ts.store(0, .seq_cst);
    g_pipeline.tx_completion_max_ns.store(0, .seq_cst);
    g_pipeline.rx_recycled.store(0, .seq_cst);
    g_pipeline.dispatch_enq_ok.store(0, .seq_cst);
    g_pipeline.dispatch_enq_fail.store(0, .seq_cst);
    g_pipeline.dispatch_dropped.store(0, .seq_cst);
    g_pipeline.dispatch_fallback.store(0, .seq_cst);
    g_pipeline.rx_batch_calls.store(0, .seq_cst);
    g_pipeline.rx_batch_full.store(0, .seq_cst);
    g_pipeline.rx_batch_total_pkts.store(0, .seq_cst);
    g_pipeline.conn_alloc.store(0, .seq_cst);
    g_pipeline.conn_alloc_fail.store(0, .seq_cst);
    g_pipeline.conn_established.store(0, .seq_cst);
    g_pipeline.conn_close.store(0, .seq_cst);
    g_pipeline.conn_destroy.store(0, .seq_cst);
    g_pipeline.accept_publish_via_connected.store(0, .seq_cst);
    g_pipeline.accept_claim.store(0, .seq_cst);
    g_pipeline.accept_complete.store(0, .seq_cst);
    g_pipeline.ctrl_accept_received.store(0, .seq_cst);
    g_pipeline.ctrl_accept_processed.store(0, .seq_cst);
    g_pipeline.ctrl_accept_failed.store(0, .seq_cst);
    g_pipeline.ctrl_accept_would_block.store(0, .seq_cst);
    g_pipeline.ctrl_accept_bad_fd.store(0, .seq_cst);
    g_pipeline.ctrl_accept_stale_generation.store(0, .seq_cst);
    g_pipeline.ctrl_accept_listener_not_found.store(0, .seq_cst);
    g_pipeline.ctrl_accept_other.store(0, .seq_cst);
    g_pipeline.tcp_state_null_zlink.store(0, .seq_cst);
    g_pipeline.tcp_state_lookup_fail.store(0, .seq_cst);
    g_pipeline.tcp_state_ok.store(0, .seq_cst);
    g_pipeline.arp_fast_path_reply.store(0, .seq_cst);
    g_pipeline.arp_fast_path_dropped.store(0, .seq_cst);
    g_pipeline.delivery_batch_calls.store(0, .seq_cst);
    g_pipeline.delivery_batch_items.store(0, .seq_cst);
    g_pipeline.delivery_batch_max.store(0, .seq_cst);
    g_pipeline.delivery_rx_reserve_us.store(0, .seq_cst);
    g_pipeline.delivery_commit_us.store(0, .seq_cst);
    g_pipeline.delivery_eventfd_us.store(0, .seq_cst);
    g_pipeline.delivery_retry_items.store(0, .seq_cst);
    g_pipeline.delivery_pending_items.store(0, .seq_cst);
    g_pipeline.delivery_copy_bytes.store(0, .seq_cst);
    g_pipeline.delivery_copy_us.store(0, .seq_cst);
    g_pipeline.delivery_alloc_us.store(0, .seq_cst);
    g_pipeline.tx_dispatch_dequeue_us.store(0, .seq_cst);
    g_pipeline.tx_dispatch_validate_us.store(0, .seq_cst);
    g_pipeline.tx_dispatch_conn_lookup_us.store(0, .seq_cst);
    g_pipeline.tx_dispatch_send_us.store(0, .seq_cst);
    g_pipeline.tx_dispatch_release_us.store(0, .seq_cst);
    g_pipeline.tx_dispatch_requeue_us.store(0, .seq_cst);
    g_pipeline.zig_api_send_setup_us.store(0, .seq_cst);
    g_pipeline.zig_api_send_engine_us.store(0, .seq_cst);
    g_pipeline.zig_api_send_notify_us.store(0, .seq_cst);
    g_prev_snapshot = null;
    g_prev_timestamp_ns = null;
    g_watchdog.reset();
    g_rate_history = std.mem.zeroes([RATE_HISTORY_SIZE]PipelineRate);
    g_rate_history_head = 0;
    g_rate_history_count = 0;
    g_last_progress = .{};
    g_baseline_captured = false;
}

// ============================================================================
// 便捷递增函数
// ============================================================================
pub fn incRxPackets(n: u64) void {
    _ = g_pipeline.rx_packets.fetchAdd(n, .monotonic);
}
pub fn incRxIpv4(n: u64) void {
    _ = g_pipeline.rx_ipv4.fetchAdd(n, .monotonic);
}
pub fn incRxTcp(n: u64) void {
    _ = g_pipeline.rx_tcp.fetchAdd(n, .monotonic);
}
pub fn incTcpSyn() void {
    _ = g_pipeline.tcp_syn.fetchAdd(1, .monotonic);
}
pub fn incListenerMatch() void {
    _ = g_pipeline.listener_match.fetchAdd(1, .monotonic);
}
pub fn incSocketCreate() void {
    _ = g_pipeline.socket_create.fetchAdd(1, .monotonic);
}
pub fn incAcceptReadyDrained() void {
    _ = g_pipeline.accept_ready_drained.fetchAdd(1, .monotonic);
}
pub fn incAcceptCompletionPushed() void {
    _ = g_pipeline.accept_completion_pushed.fetchAdd(1, .monotonic);
}
pub fn incAcceptIpcPop() void {
    _ = g_pipeline.accept_ipc_pop.fetchAdd(1, .monotonic);
}
pub fn incAcceptPublish() void {
    _ = g_pipeline.accept_publish.fetchAdd(1, .monotonic);
}
pub fn incAcceptConsume() void {
    _ = g_pipeline.accept_consume.fetchAdd(1, .monotonic);
}
pub fn incConnectedDrained() void {
    _ = g_pipeline.connected_drained.fetchAdd(1, .monotonic);
}
pub fn incConnectedCompletionPushed() void {
    _ = g_pipeline.connected_completion_pushed.fetchAdd(1, .monotonic);
}
pub fn incConnectedForwarded() void {
    _ = g_pipeline.connected_forwarded.fetchAdd(1, .monotonic);
}
pub fn incConnectedConsumed() void {
    _ = g_pipeline.connected_consumed.fetchAdd(1, .monotonic);
}
pub fn incRecvReadyDrained() void {
    _ = g_pipeline.recv_ready_drained.fetchAdd(1, .monotonic);
}
pub fn incRecvReadyForwarded() void {
    _ = g_pipeline.recv_ready_forwarded.fetchAdd(1, .monotonic);
}
pub fn incRecvReadyConsumed() void {
    _ = g_pipeline.recv_ready_consumed.fetchAdd(1, .monotonic);
}
pub fn incClosedDrained() void {
    _ = g_pipeline.closed_drained.fetchAdd(1, .monotonic);
}
pub fn incClosedForwarded() void {
    _ = g_pipeline.closed_forwarded.fetchAdd(1, .monotonic);
}
pub fn incClosedConsumed() void {
    _ = g_pipeline.closed_consumed.fetchAdd(1, .monotonic);
}
pub fn incCompletionPushOk(n: u64) void {
    _ = g_pipeline.completion_push_ok.fetchAdd(n, .monotonic);
}
pub fn incCompletionPushFull() void {
    _ = g_pipeline.completion_push_full.fetchAdd(1, .monotonic);
}
pub fn incShmPushOk() void {
    _ = g_pipeline.shm_push_ok.fetchAdd(1, .monotonic);
}
pub fn incShmPushFail() void {
    _ = g_pipeline.shm_push_fail.fetchAdd(1, .monotonic);
}
pub fn incRequestBegin() void {
    _ = g_pipeline.request_begin.fetchAdd(1, .monotonic);
}
pub fn incResponseSend() void {
    _ = g_pipeline.response_send.fetchAdd(1, .monotonic);
}
pub fn incTxKick(n: u64) void {
    _ = g_pipeline.tx_kick.fetchAdd(n, .monotonic);
}
pub fn incTxEnqueue(n: u64) void {
    _ = g_pipeline.tx_enqueue.fetchAdd(n, .monotonic);
}
pub fn incTxAlloc() void {
    _ = g_pipeline.tx_alloc.fetchAdd(1, .monotonic);
}
pub fn incTxSubmit() void {
    _ = g_pipeline.tx_submit.fetchAdd(1, .monotonic);
}

/// 每发布一个 TX 批次记录一个时间戳，而非每包一次。
/// 旧实现在 incTxSubmit() 中调用 clock_gettime，该函数
/// 位于每包热路径，会明显扭曲 Debug/高并发
/// 测量。时间戳刻意保持近似：它是
/// 用于积压/滞后诊断的最新批次发布时间。
pub fn recordTxSubmitTimestamp() void {
    var ts: std.c.timespec = .{ .sec = 0, .nsec = 0 };
    _ = std.c.clock_gettime(std.c.CLOCK.MONOTONIC, &ts);
    const ns = @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));
    g_pipeline.tx_submit_ts.store(ns, .monotonic);
}
pub fn incCqCompletion(n: u64) void {
    _ = g_pipeline.cq_completion.fetchAdd(n, .monotonic);
    // 计算 completion 延迟
    var ts: std.c.timespec = .{ .sec = 0, .nsec = 0 };
    _ = std.c.clock_gettime(std.c.CLOCK.MONOTONIC, &ts);
    const now_ns = @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));
    g_pipeline.tx_completion_ts.store(now_ns, .monotonic);
    // 延迟 = now - 最近 submit 时间戳
    const submit_ts = g_pipeline.tx_submit_ts.load(.monotonic);
    if (submit_ts > 0 and now_ns > submit_ts) {
        const latency = now_ns - submit_ts;
        const prev_max = g_pipeline.tx_completion_max_ns.load(.monotonic);
        if (latency > prev_max) {
            _ = g_pipeline.tx_completion_max_ns.cmpxchgStrong(prev_max, latency, .monotonic, .monotonic);
        }
    }
}
pub fn incTxRecycled(n: u64) void {
    _ = g_pipeline.tx_recycled.fetchAdd(n, .monotonic);
}
pub fn incTxFree() void {
    _ = g_pipeline.tx_free.fetchAdd(1, .monotonic);
}
pub fn incTxInvalid() void {
    _ = g_pipeline.tx_invalid.fetchAdd(1, .monotonic);
}
pub fn incTxRingFull() void {
    _ = g_pipeline.tx_ring_full.fetchAdd(1, .monotonic);
}

pub fn incRxRecycled() void {
    _ = g_pipeline.rx_recycled.fetchAdd(1, .monotonic);
}

// ============================================================================
// Dispatch 路径计数
// ============================================================================
pub fn incDispatchEnqOk(n: u64) void {
    _ = g_pipeline.dispatch_enq_ok.fetchAdd(n, .monotonic);
}
pub fn incDispatchEnqFail() void {
    _ = g_pipeline.dispatch_enq_fail.fetchAdd(1, .monotonic);
}
pub fn incDispatchDropped() void {
    _ = g_pipeline.dispatch_dropped.fetchAdd(1, .monotonic);
}
pub fn incDispatchFallback() void {
    _ = g_pipeline.dispatch_fallback.fetchAdd(1, .monotonic);
}

// ============================================================================
// RX batch 统计
// ============================================================================
pub fn recordRxBatch(n: usize, batch_limit: usize) void {
    _ = g_pipeline.rx_batch_calls.fetchAdd(1, .monotonic);
    _ = g_pipeline.rx_batch_total_pkts.fetchAdd(n, .monotonic);
    if (n >= batch_limit) {
        _ = g_pipeline.rx_batch_full.fetchAdd(1, .monotonic);
    }
}

// ============================================================================
// Connection 生命周期计数
// ============================================================================
pub fn incConnAlloc() void {
    _ = g_pipeline.conn_alloc.fetchAdd(1, .monotonic);
}
pub fn incConnAllocFail() void {
    _ = g_pipeline.conn_alloc_fail.fetchAdd(1, .monotonic);
}
pub fn incConnEstablished() void {
    _ = g_pipeline.conn_established.fetchAdd(1, .monotonic);
}
pub fn incConnClose() void {
    _ = g_pipeline.conn_close.fetchAdd(1, .monotonic);
}
pub fn incConnDestroy() void {
    _ = g_pipeline.conn_destroy.fetchAdd(1, .monotonic);
}

// ============================================================================
// Accept 链路精细化计数
// ============================================================================
pub fn incAcceptPublishViaConnected() void {
    _ = g_pipeline.accept_publish_via_connected.fetchAdd(1, .monotonic);
}
pub fn incAcceptClaim() void {
    _ = g_pipeline.accept_claim.fetchAdd(1, .monotonic);
}
pub fn incAcceptComplete() void {
    _ = g_pipeline.accept_complete.fetchAdd(1, .monotonic);
}

// ============================================================================
// TCP 状态诊断计数
// ============================================================================
pub fn incTcpStateNullZlink() void {
    _ = g_pipeline.tcp_state_null_zlink.fetchAdd(1, .monotonic);
}
pub fn incTcpStateLookupFail() void {
    _ = g_pipeline.tcp_state_lookup_fail.fetchAdd(1, .monotonic);
}
pub fn incTcpStateOk() void {
    _ = g_pipeline.tcp_state_ok.fetchAdd(1, .monotonic);
}

// ============================================================================
// ARP 快速路径计数
// ============================================================================
pub fn incArpFastPathReply() void {
    _ = g_pipeline.arp_fast_path_reply.fetchAdd(1, .monotonic);
}
pub fn incArpFastPathDropped() void {
    _ = g_pipeline.arp_fast_path_dropped.fetchAdd(1, .monotonic);
}

// ============================================================================
// UDS 交付路径分段统计
// ============================================================================
pub fn incDeliveryBatchCalls() void {
    _ = g_pipeline.delivery_batch_calls.fetchAdd(1, .monotonic);
}
pub fn incDeliveryBatchItems(n: u64) void {
    _ = g_pipeline.delivery_batch_items.fetchAdd(n, .monotonic);
}
pub fn recordDeliveryBatchMax(n: u64) void {
    var prev = g_pipeline.delivery_batch_max.load(.monotonic);
    while (n > prev) {
        if (g_pipeline.delivery_batch_max.cmpxchgWeak(prev, n, .monotonic, .monotonic)) |cur| {
            prev = cur;
        } else {
            break;
        }
    }
}
pub fn incDeliveryRxReserveUs(n: u64) void {
    _ = g_pipeline.delivery_rx_reserve_us.fetchAdd(n, .monotonic);
}
pub fn incDeliveryCommitUs(n: u64) void {
    _ = g_pipeline.delivery_commit_us.fetchAdd(n, .monotonic);
}
pub fn incDeliveryEventfdUs(n: u64) void {
    _ = g_pipeline.delivery_eventfd_us.fetchAdd(n, .monotonic);
}
pub fn incDeliveryRetryItems(n: u64) void {
    _ = g_pipeline.delivery_retry_items.fetchAdd(n, .monotonic);
}
pub fn incDeliveryPendingItems(n: u64) void {
    _ = g_pipeline.delivery_pending_items.fetchAdd(n, .monotonic);
}
pub fn incDeliveryCopyBytes(n: u64) void {
    _ = g_pipeline.delivery_copy_bytes.fetchAdd(n, .monotonic);
}
pub fn incDeliveryCopyUs(n: u64) void {
    _ = g_pipeline.delivery_copy_us.fetchAdd(n, .monotonic);
}
pub fn incDeliveryAllocUs(n: u64) void {
    _ = g_pipeline.delivery_alloc_us.fetchAdd(n, .monotonic);
}

// ============================================================================
// TX dispatch 子阶段分段统计
// ============================================================================
pub fn incTxDispatchDequeueUs(n: u64) void {
    _ = g_pipeline.tx_dispatch_dequeue_us.fetchAdd(n, .monotonic);
}
pub fn incTxDispatchValidateUs(n: u64) void {
    _ = g_pipeline.tx_dispatch_validate_us.fetchAdd(n, .monotonic);
}
pub fn incTxDispatchConnLookupUs(n: u64) void {
    _ = g_pipeline.tx_dispatch_conn_lookup_us.fetchAdd(n, .monotonic);
}
pub fn incTxDispatchSendUs(n: u64) void {
    _ = g_pipeline.tx_dispatch_send_us.fetchAdd(n, .monotonic);
}
pub fn incTxDispatchReleaseUs(n: u64) void {
    _ = g_pipeline.tx_dispatch_release_us.fetchAdd(n, .monotonic);
}
pub fn incTxDispatchRequeueUs(n: u64) void {
    _ = g_pipeline.tx_dispatch_requeue_us.fetchAdd(n, .monotonic);
}

// ============================================================================
// zig_api.send 内部子阶段
// ============================================================================
pub fn incZigApiSendSetupUs(n: u64) void {
    _ = g_pipeline.zig_api_send_setup_us.fetchAdd(n, .monotonic);
}
pub fn incZigApiSendEngineUs(n: u64) void {
    _ = g_pipeline.zig_api_send_engine_us.fetchAdd(n, .monotonic);
}
pub fn incZigApiSendNotifyUs(n: u64) void {
    _ = g_pipeline.zig_api_send_notify_us.fetchAdd(n, .monotonic);
}

// ============================================================================
// 控制面生命周期（IPC 层吞吐）
// ============================================================================
pub fn incCtrlAcceptReceived() void {
    _ = g_pipeline.ctrl_accept_received.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptProcessed() void {
    _ = g_pipeline.ctrl_accept_processed.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptFailed() void {
    _ = g_pipeline.ctrl_accept_failed.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptWouldBlock() void {
    _ = g_pipeline.ctrl_accept_would_block.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptBadFd() void {
    _ = g_pipeline.ctrl_accept_bad_fd.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptStaleGeneration() void {
    _ = g_pipeline.ctrl_accept_stale_generation.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptListenerNotFound() void {
    _ = g_pipeline.ctrl_accept_listener_not_found.fetchAdd(1, .monotonic);
}
pub fn incCtrlAcceptOther() void {
    _ = g_pipeline.ctrl_accept_other.fetchAdd(1, .monotonic);
}
pub fn incCtrlCloseReceived() void {
    _ = g_pipeline.ctrl_close_received.fetchAdd(1, .monotonic);
}
pub fn incCtrlCloseProcessed() void {
    _ = g_pipeline.ctrl_close_processed.fetchAdd(1, .monotonic);
}
pub fn recordAcceptStageEngineNs(ns: u64) void {
    _ = g_pipeline.accept_stage_engine_ns.fetchAdd(ns, .monotonic);
}
pub fn recordAcceptStageEventfdNs(ns: u64) void {
    _ = g_pipeline.accept_stage_eventfd_ns.fetchAdd(ns, .monotonic);
}
pub fn recordAcceptStageRegisterNs(ns: u64) void {
    _ = g_pipeline.accept_stage_register_ns.fetchAdd(ns, .monotonic);
}
pub fn recordAcceptStageSendmsgNs(ns: u64) void {
    _ = g_pipeline.accept_stage_sendmsg_ns.fetchAdd(ns, .monotonic);
}
pub fn recordRegisterPendingAge(ns: u64) void {
    _ = g_pipeline.register_pending_age_sum_ns.fetchAdd(ns, .monotonic);
    // 无锁更新 max：cmpxchg 循环保证 max 不会变小
    var prev = g_pipeline.register_pending_age_max_ns.load(.monotonic);
    while (ns > prev) {
        if (g_pipeline.register_pending_age_max_ns.cmpxchgWeak(prev, ns, .monotonic, .monotonic)) |cur| {
            prev = cur;
        } else {
            break;
        }
    }
}

test "pipeline_counters: watchdog infers stall cause for TX-only stoppage (Task5)" {
    // 基线先用健康采样填充 rolling median
    var wd = Watchdog{};
    const healthy = PipelineRate{
        .elapsed_ms = 1000,
        .rx_packets = 10000,
        .rx_ipv4 = 10000,
        .rx_tcp = 10000,
        .tcp_syn = 0,
        .listener_match = 0,
        .socket_create = 0,
        .accept_ready_drained = 0,
        .accept_completion_pushed = 0,
        .accept_ipc_pop = 0,
        .accept_publish = 10000,
        .accept_consume = 10000,
        .connected_drained = 0,
        .connected_forwarded = 0,
        .connected_consumed = 0,
        .recv_ready_drained = 10000,
        .recv_ready_forwarded = 10000,
        .recv_ready_consumed = 10000,
        .closed_drained = 0,
        .closed_forwarded = 0,
        .closed_consumed = 0,
        .completion_push_full = 0,
        .shm_push_fail = 0,
        .request_begin = 10000,
        .response_send = 10000,
        .tx_kick = 10000,
        .tx_enqueue = 0,
        .tx_alloc = 0,
        .tx_submit = 0,
        .cq_completion = 0,
        .tx_recycled = 0,
        .tx_free = 0,
        .tx_invalid = 0,
        .tx_ring_full = 0,
        .rx_recycled = 0,
        .dispatch_enq_ok = 0,
        .dispatch_enq_fail = 0,
        .dispatch_dropped = 0,
        .dispatch_fallback = 0,
        .rx_batch_full = 0,
        .delivery_batch_calls = 0,
        .delivery_batch_items = 0,
        .delivery_batch_max = 0,
        .delivery_rx_reserve_us = 0,
        .delivery_commit_us = 0,
        .delivery_eventfd_us = 0,
        .delivery_retry_items = 0,
        .delivery_pending_items = 0,
        .delivery_copy_bytes = 0,
        .delivery_copy_us = 0,
        .delivery_alloc_us = 0,
        .tx_dispatch_dequeue_us = 0,
        .tx_dispatch_validate_us = 0,
        .tx_dispatch_conn_lookup_us = 0,
        .tx_dispatch_send_us = 0,
        .tx_dispatch_release_us = 0,
        .tx_dispatch_requeue_us = 0,
        .zig_api_send_setup_us = 0,
        .zig_api_send_engine_us = 0,
        .zig_api_send_notify_us = 0,
    };
    // 三次健康采样建立 baseline
    for (0..3) |_| {
        const r = wd.check(healthy, 1000);
        try std.testing.expectEqual(WatchdogStatus.healthy, r.status);
    }
    // RX 仍微量推进但 accept/request/tx 全停 → 应推断 .tx_kick_stalled
    // （RX=300 ≤ baseline 10% 阈值，满足 all_collapsed）
    const tx_stalled = PipelineRate{
        .elapsed_ms = 1000,
        .rx_packets = 300,
        .rx_ipv4 = 300,
        .rx_tcp = 300,
        .tcp_syn = 0,
        .listener_match = 0,
        .socket_create = 0,
        .accept_ready_drained = 0,
        .accept_completion_pushed = 0,
        .accept_ipc_pop = 0,
        .accept_publish = 0,
        .accept_consume = 0,
        .connected_drained = 0,
        .connected_forwarded = 0,
        .connected_consumed = 0,
        .recv_ready_drained = 0,
        .recv_ready_forwarded = 0,
        .recv_ready_consumed = 0,
        .closed_drained = 0,
        .closed_forwarded = 0,
        .closed_consumed = 0,
        .completion_push_full = 0,
        .shm_push_fail = 0,
        .request_begin = 0,
        .response_send = 0,
        .tx_kick = 0,
        .tx_enqueue = 0,
        .tx_alloc = 0,
        .tx_submit = 0,
        .cq_completion = 0,
        .tx_recycled = 0,
        .tx_free = 0,
        .tx_invalid = 0,
        .tx_ring_full = 0,
        .rx_recycled = 0,
        .dispatch_enq_ok = 0,
        .dispatch_enq_fail = 0,
        .dispatch_dropped = 0,
        .dispatch_fallback = 0,
        .rx_batch_full = 0,
        .delivery_batch_calls = 0,
        .delivery_batch_items = 0,
        .delivery_batch_max = 0,
        .delivery_rx_reserve_us = 0,
        .delivery_commit_us = 0,
        .delivery_eventfd_us = 0,
        .delivery_retry_items = 0,
        .delivery_pending_items = 0,
        .delivery_copy_bytes = 0,
        .delivery_copy_us = 0,
        .delivery_alloc_us = 0,
        .tx_dispatch_dequeue_us = 0,
        .tx_dispatch_validate_us = 0,
        .tx_dispatch_conn_lookup_us = 0,
        .tx_dispatch_send_us = 0,
        .tx_dispatch_release_us = 0,
        .tx_dispatch_requeue_us = 0,
        .zig_api_send_setup_us = 0,
        .zig_api_send_engine_us = 0,
        .zig_api_send_notify_us = 0,
    };
    var last_cause = StallCause.unknown;
    for (0..4) |_| {
        const r = wd.check(tx_stalled, 1000);
        last_cause = r.cause;
        if (r.status == .progress_lost or r.status == .no_progress) break;
    }
    try std.testing.expectEqual(StallCause.tx_kick_stalled, last_cause);
}
