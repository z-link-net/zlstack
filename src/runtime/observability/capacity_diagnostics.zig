//! 容量模型快照的采集与日志输出。
const std = @import("std");
const runtime = @import("../core/runtime.zig");
const obs_stats = @import("../../observability/stats.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const capacity_model = @import("../../observability/capacity_model.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const uds_state_mod = @import("../../ipc/uds/state.zig");
const os_compat = @import("../../common/os_compat.zig");

// P0-1 端到端容量模型：全局单实例，由 statsCallback 每秒喂入累计计数。
var g_capacity_model: capacity_model.CapacityModel = .{};

// ============================================================================
// P0-1：端到端容量模型采样
// ============================================================================
// 从既有累计计数 + 队列深度 gauge + stage stats 汇总出 CapacityInput，
// 喂入 capacity_model（纯计算，无时钟/原子开销）。每秒输出 CAPACITY 行，
// 并向 mgmt show capacity 暴露同一快照。
pub fn buildCapacitySnapshot(rt: *runtime.StackRuntime) capacity_model.CapacitySnapshot {
    const input = buildCapacityInput(rt);
    const snap = g_capacity_model.sample(input);
    capacity_model.storeLatestSnapshot(snap);
    return snap;
}

pub fn collectAndLogCapacityModel(rt: *runtime.StackRuntime) void {
    const snap = buildCapacitySnapshot(rt);
    var buf: [4096]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buf);
    capacity_model.renderLine(&fbs.writer(), &snap);
    std.log.warn("{s}", .{fbs.getWritten()});
}

fn buildCapacityInput(rt: *runtime.StackRuntime) capacity_model.CapacityInput {
    const cc = pipeline_counters.snapshot();
    const agg_snap = obs_stats.globalStats().snapshot();
    const stag = agg_snap.stage;

    // 队列深度 gauge（跨 shard 汇总）。注意：AppRuntime 架构下 App 流量的
    // 协议状态存活在 AppRuntime，不在物理 shard——物理 shard 的 protocolEngine
    // 只是骨架，其 rx_frames/tx_frames 对 App 负载恒为 0。引擎帧数与事件队列
    // 深度必须从 AppRuntime snapshot 汇总。
    var depth_completion: u64 = 0;
    var depth_event_q: u64 = 0;
    var depth_ingress: u64 = 0;
    var depth_tx_ring: u64 = 0;
    var engine_rx: u64 = 0;
    var engine_tx: u64 = 0;
    for (rt.shards) |*shard| {
        depth_completion +%= shard.sessionTable().completionDepth();
        if (shard.queue_runtime) |qr| {
            depth_ingress +%= qr.ingress.depth();
        }
        depth_tx_ring +%= shard.runtime_context.txDepth();
    }

    // AppRuntime 协议引擎帧数 + 队列深度（App 负载的真实数据面）
    var app_rx_frames: u64 = 0;
    var app_tx_frames: u64 = 0;
    var app_event_q: u64 = 0;
    var app_completion: u64 = 0;
    var app_path_recv_ready: u64 = 0;
    var app_path_accept_ready: u64 = 0;
    {
        var app_infos: [64]runtime.DebugAppRuntimeInfo = undefined;
        const copied = rt.debugAppRuntimeSnapshot(app_infos[0..]).copied_count;
        for (app_infos[0..copied]) |info| {
            if (!info.running) continue;
            app_rx_frames +%= info.protocol_rx_frames;
            app_tx_frames +%= info.protocol_tx_frames;
            app_event_q +%= info.protocol_event_queue_depth;
            app_completion +%= info.completion_depth;
            app_path_recv_ready +%= info.path_event_recv_ready;
            app_path_accept_ready +%= info.path_event_accept_ready;
        }
        // 物理 shard 引擎帧数仅作补充（非 App 负载路径，通常为 0）
        for (rt.shards) |*shard| {
            if (shard.protocolEngine()) |eng| {
                const zs = eng.getStatsFast();
                engine_rx +%= zs.rx_frames;
                engine_tx +%= zs.tx_frames;
                depth_event_q +%= zs.event_queue_depth;
            }
        }
        engine_rx += app_rx_frames;
        engine_tx += app_tx_frames;
        depth_event_q += app_event_q;
        depth_completion += app_completion;
    }

    var depth_tx_dispatch: u64 = 0;
    for (0..uds_state_mod.MAX_SHARDS) |i| {
        depth_tx_dispatch +%= uds_state_mod.txQueueDepth(@intCast(i));
    }

    const tx_inflight = if (cc.tx_submit >= cc.cq_completion) cc.tx_submit - cc.cq_completion else 0;
    // 真实 RX 环占用：汇总各队列 debugQueueTelemetry 的 rx_ring_occupancy
    // （debugRxEntries() 返回的是环容量而非当前占用，不能用作深度）。
    var rx_ring_depth: u64 = 0;
    if (rt.requested_backend == .af_xdp or rt.active_backend == .af_xdp) {
        var queue_id: u32 = 0;
        while (queue_id < af_xdp_backend.MAX_QUEUES) : (queue_id += 1) {
            rx_ring_depth +%= af_xdp_backend.debugQueueTelemetry(queue_id).rx_ring_occupancy;
        }
    }

    const flow_ctrl_throttle = @import("../../backend/af_xdp/flow_ctrl.zig").g_throttle_samples.load(.monotonic);

    return .{
        .now_ns = pipeline_counters.monotonicNowNs(),
        // S1
        .accept_received_cum = cc.ctrl_accept_received,
        .accept_processed_cum = cc.ctrl_accept_processed,
        // S2
        .tcp_syn_cum = cc.tcp_syn,
        .socket_create_cum = cc.socket_create,
        // S3
        // RX 到达：AppRuntime 架构下物理 shard 的 debugRxSeenPackets 只计
        // 物理环收包，App 流量经 AppRuntime 引擎处理后对物理 shard 不可见。
        // 用 App 引擎 RX 帧数作为 RX 到达；engine_rx（protocol_engine 到达）
        // 与 S5 输入一致（RX→Engine 直接衔接）。
        .rx_seen_cum = app_rx_frames,
        .engine_rx_cum = engine_rx,
        // S4
        .shm_pushed_cum = cc.accept_completion_pushed,
        .accept_consume_cum = cc.accept_consume,
        // S5
        .engine_tx_cum = engine_tx,
        .event_q_dropped_cum = cc.dispatch_dropped + cc.shm_push_fail,
        // S6
        .request_begin_cum = cc.request_begin,
        .response_send_cum = cc.response_send,
        // App 阶段到达/处理代理：AppRuntime 架构下 request_begin 在客户端进程
        // 递增，服务端不可见。到达用 UDS server 实际交付给 App 的 recv_ready
        // 事件数（path_event_recv_ready）；处理完成用协议引擎 TX 帧数
        // （响应产出，app_tx_frames）作为近似。
        .recv_ready_drained_cum = app_path_recv_ready,
        .recv_ready_consumed_cum = app_tx_frames,
        // S7 / S8
        .tx_enqueue_cum = cc.tx_enqueue,
        .tx_submit_cum = cc.tx_submit,
        .cq_completion_cum = cc.cq_completion,
        // 深度 gauge
        .depth_completion = depth_completion,
        .depth_event_q = depth_event_q,
        .depth_ingress = depth_ingress,
        .depth_tx_dispatch = depth_tx_dispatch,
        .depth_tx_ring = depth_tx_ring,
        .depth_rx_ring = rx_ring_depth,
        .depth_tx_inflight = tx_inflight,
        // 服务时间：累计 us sum + calls，模型内部求均值
        .svc_ingest_us = stag.ingest_ns / 1000,
        .svc_advance_us = stag.advance_ns / 1000,
        .svc_shm_us = 0, // SHM Fwd 无累计 ns 计数，保持 0（Stage 4 深度/反压仍有效）
        .svc_handler_us = stag.app_handler_ns / 1000,
        .svc_send_us = stag.app_send_ns / 1000,
        // 反压
        .backpressure_ctrl_cum = flow_ctrl_throttle,
        .backpressure_disp_cum = cc.dispatch_enq_fail,
        .backpressure_tx_cum = cc.tx_ring_full + cc.tx_invalid,
        // 服务调用次数（模型内 next/显式除）
        .svc_ingest_calls = if (stag.ingest_calls > 0) stag.ingest_calls else 1,
        .svc_advance_calls = if (stag.advance_calls > 0) stag.advance_calls else 1,
        .svc_shm_calls = 1,
        .svc_handler_calls = if (stag.app_handler_calls > 0) stag.app_handler_calls else 1,
        .svc_send_calls = if (stag.app_send_calls > 0) stag.app_send_calls else 1,
    };
}
