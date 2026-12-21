//! 运行时诊断行与统计回调的统一观测入口。
const std = @import("std");
const runtime = @import("../core/runtime.zig");
const obs_stats = @import("../../observability/stats.zig");
const sampler_mod = @import("../../observability/sampler.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const os_compat = @import("../../common/os_compat.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const uds_state_mod = @import("../../ipc/uds/state.zig");
const zlink = @import("zlink");
const swallowed = @import("../../common/swallowed.zig");
const self_healing = @import("self_healing.zig");
const exec_diagnostics = @import("exec_diagnostics.zig");
const pipeline_diagnostics = @import("pipeline_diagnostics.zig");
const accept_diagnostics = @import("accept_diagnostics.zig");
const latency_profiles = @import("latency_profiles.zig");
const capacity_diagnostics = @import("capacity_diagnostics.zig");

pub const triggerSelfHealing = self_healing.triggerSelfHealing;
pub const buildCapacitySnapshot = capacity_diagnostics.buildCapacitySnapshot;

// P0-CPU-FIX: 跟踪上次采样时的 rx/tx 包计数，用于检测系统是否空闲。
// statsCallback 每 1s 调用一次，其中完整 engine.getStats() 曾被 5 次/shard 调用，
// 每次 getStats() 内部 bucketStatsAll() 扫描 65536 个哈希桶。
// 4 shard × 5 调用 × 4 bucket_stats × 65536 = 5.2M 桶检查/s，占 idle CPU 31.5%。
// 当无连接且无流量时跳过整个回调，仅保留 refreshAggregatedStats + 心跳日志。
var g_prev_rx_packets: u64 = 0;
var g_prev_tx_packets: u64 = 0;
var g_idle_streak: u32 = 0;

/// 每秒诊断 warn 行（PIPELINE_FLOW/ACCEPT_PATH/SYN_TRACE/CAPACITY 等）默认关闭，
/// 仅在配置 `debug=true` 或设置 `ZLSTACK_STATS_DIAG=1` 时输出，避免压测热路径格式化开销。
/// 每秒仅查询一次环境变量，不新增模块级可变状态。
fn statsDiagEnabled(rt: *const runtime.StackRuntime) bool {
    if (rt.config.debug) return true;
    return std.c.getenv("ZLSTACK_STATS_DIAG") != null;
}

pub fn emitDiagLine(rt: *const runtime.StackRuntime) void {
    const diag_path = rt.config.diag_path orelse return;
    const afxdp = if (rt.requested_backend == .af_xdp or rt.active_backend == .af_xdp) af_xdp_backend.debugStageName() else "unavailable";
    const probe_reason = afxdp;
    const is_real_ready = std.mem.eql(u8, probe_reason, "real_ready") and af_xdp_backend.isDataPlaneReady();
    const backend_reason = if (rt.active_backend != .af_xdp)
        "backend_not_af_xdp"
    else if (!is_real_ready and !af_xdp_backend.isDataPlaneReady())
        "af_xdp_not_all_configured_queues_ready"
    else if (!is_real_ready and !af_xdp_backend.debugHasOpenXsk())
        "af_xdp_interface_probe_only_no_xsk"
    else if (!is_real_ready and (!af_xdp_backend.debugUmemAllocated() or !af_xdp_backend.debugRxRingReady() or !af_xdp_backend.debugTxRingReady()))
        "af_xdp_xsk_open_but_umem_or_ring_not_ready"
    else if (!is_real_ready and !af_xdp_backend.debugBindOk())
        "af_xdp_umem_ring_ready_but_bind_not_ready"
    else
        "af_xdp_socket_umem_rings_ready";
    const backend_fallback = if (rt.requested_backend == rt.active_backend) "false" else "true";
    const backend_degraded = if (rt.active_backend == .af_xdp and is_real_ready) "false" else "true";
    const io_info = rt.debugIoPlane();
    var app_failure_reason: @import("../datapath/rx_batch.zig").Reason = .none;
    var empty_app_infos: [0]runtime.DebugAppRuntimeInfo = .{};
    const app_sizing = rt.debugAppRuntimeSnapshot(empty_app_infos[0..]);
    if (app_sizing.total_count > 0) {
        if (std.heap.page_allocator.alloc(runtime.DebugAppRuntimeInfo, app_sizing.total_count)) |app_infos| {
            defer std.heap.page_allocator.free(app_infos);
            const app_snapshot = rt.debugAppRuntimeSnapshot(app_infos);
            for (app_infos[0..app_snapshot.copied_count]) |app_info| {
                if (app_info.failure_reason != .none) {
                    app_failure_reason = app_info.failure_reason;
                    break;
                }
            }
        } else |_| {
            app_failure_reason = .allocation_failed;
        }
    }
    const socket_mode = if (rt.active_backend == .af_xdp and rt.state == .ready and is_real_ready)
        @import("../../backend/af_xdp/real_mode_helpers.zig").socketModeForRange(rt.config.af_xdp_queue, rt.config.af_xdp_queue_count)
    else
        "unavailable";
    const line = std.fmt.allocPrint(std.heap.page_allocator, "DIAG|requested_backend={s}|effective_backend={s}|backend_probe_reason={s}|backend_fallback={s}|backend_degraded={s}|backend_reason={s}|io_plane_failure_reason={s}|app_runtime_failure_reason={s}|af_xdp_socket_mode={s}\n", .{
        @tagName(rt.requested_backend),   @tagName(rt.active_backend),  probe_reason, backend_fallback, backend_degraded, backend_reason,
        @tagName(io_info.failure_reason), @tagName(app_failure_reason), socket_mode,
    }) catch return;
    defer std.heap.page_allocator.free(line);
    writeDiagLine(diag_path, line);
}

pub fn emitBackendInitFailureDiag(diag_path: ?[]const u8, requested: []const u8, err: anyerror) void {
    const path = diag_path orelse return;
    var buf: [512]u8 = undefined;
    const line = std.fmt.bufPrint(&buf, "DIAG|requested_backend={s}|effective_backend=unavailable|backend_probe_reason=backend_init_failed|backend_fallback=false|backend_degraded=true|backend_reason={s}|io_plane_failure_reason=backend_init_failed|app_runtime_failure_reason=none|af_xdp_socket_mode=unavailable\n", .{
        requested, @errorName(err),
    }) catch return;
    writeDiagLine(path, line);
}

fn writeDiagLine(diag_path: []const u8, line: []const u8) void {
    const fd = os_compat.fs.openFileAbsolute(diag_path, .{ .write = true, .create = true, .truncate = true, .nofollow = true, .nonblock = true }) catch return;
    defer os_compat.fs.close(fd);
    _ = os_compat.fs.writeAll(fd, line) catch {
        swallowed.note(.observability_best_effort);
    };
}

pub fn statsCallback(ctx: *anyopaque, stats: sampler_mod.Sampler.StatsSnapshot) void {
    const rt: *runtime.StackRuntime = @ptrCast(@alignCast(ctx));
    _ = stats;
    rt.refreshAggregatedStats();

    // P0-CPU-FIX: 空闲快速路径 — 当无连接时跳过昂贵的诊断统计。
    // engine.getStats() 内部调用 bucketStatsAll() 扫描 65536 个哈希桶，
    // 4 shard × 5 getStats() 调用 × 4 bucket_stats = 5.2M 桶检查/s (idle CPU 31.5%)。
    // 当无连接时所有诊断值均为 0（bucket depth=0, conn states=0, tx=0），
    // 跳过整个回调仅保留 diag + 心跳日志。背景 ARP/broadcast 噪声（~1 pkt/s）
    // 不影响判断：无连接 = 无业务流量 = 诊断无意义。
    // 有连接时立即恢复正常诊断输出（g_idle_streak 归零）。
    const agg_quick = obs_stats.globalStats().snapshot();
    g_prev_rx_packets = agg_quick.rx_packets;
    g_prev_tx_packets = agg_quick.tx_packets;

    if (rt.active_backend != .af_xdp or af_xdp_backend.debugHasOpenXsk()) {
        emitDiagLine(rt);
    }

    // 检查是否有活跃连接（O(1) 操作，不扫描哈希桶）。
    // 注意：App 流量的连接 state 存活在 AppRuntime/AppStack 的
    // session table 中，queue-local shard.sessionTable().countConns()
    // 对纯 App workload 恒为 0。若只用它做 gate，ACCEPT_PATH /
    // LATENCY_PROFILE / PIPELINE / stall watchdog 在 App 负载下永不
    // 启用（多次压测全程处于 IDLE 盲区）。合并全局 pipeline live
    //（conn_alloc - conn_destroy）作为活跃判定。
    var active_conn_count: usize = 0;
    for (rt.shards) |*shard| {
        active_conn_count += shard.sessionTable().countConns();
    }
    const pc_snapshot = pipeline_counters.snapshot();
    const pipeline_live = if (pc_snapshot.conn_alloc >= pc_snapshot.conn_destroy) pc_snapshot.conn_alloc - pc_snapshot.conn_destroy else 0;

    if (active_conn_count == 0 and pipeline_live == 0) {
        g_idle_streak += 1;
        const live = if (pc_snapshot.conn_alloc >= pc_snapshot.conn_destroy) pc_snapshot.conn_alloc - pc_snapshot.conn_destroy else 0;
        const est_live = if (pc_snapshot.conn_established >= pc_snapshot.conn_close) pc_snapshot.conn_established - pc_snapshot.conn_close else 0;
        const close_pending = if (pc_snapshot.conn_close >= pc_snapshot.conn_destroy) pc_snapshot.conn_close - pc_snapshot.conn_destroy else 0;
        if (statsDiagEnabled(rt)) {
            std.log.warn("IDLE_HEARTBEAT: conns=0 rx={} tx={} idle_streak={} live={} est_live={} close_pending_gc={}", .{
                agg_quick.rx_packets, agg_quick.tx_packets, g_idle_streak,
                live,                 est_live,             close_pending,
            });
            std.log.warn("CONN_LIFECYCLE: alloc={d} alloc_fail={d} established={d} close={d} destroy={d} | live={d} est_live={d} close_pending_gc={d}", .{
                pc_snapshot.conn_alloc, pc_snapshot.conn_alloc_fail, pc_snapshot.conn_established, pc_snapshot.conn_close, pc_snapshot.conn_destroy,
                live,                   est_live,                    close_pending,
            });
        }
        return;
    }
    g_idle_streak = 0;
    const verbose_diag = statsDiagEnabled(rt);
    if (!verbose_diag) {
        _ = capacity_diagnostics.buildCapacitySnapshot(rt);
        return;
    }
    const pressure_cap = rt.pressureAwareCapability();
    std.log.warn("PIPELINE_PRESSURE: configured={} enabled={} reason={s} registry_healthy={} health_window_ready={} health_window_ms={} runtime_contexts_ready={} app_runtime_ios_ready={}", .{
        pressure_cap.configured,
        pressure_cap.enabled(),
        pressure_cap.reasonName(),
        pressure_cap.registry_healthy,
        pressure_cap.health_window_ready,
        pressure_cap.health_window_ms,
        pressure_cap.runtime_contexts_ready,
        pressure_cap.app_runtime_ios_ready,
    });
    const agg_stats = obs_stats.globalStats().snapshot();
    // 过去每个诊断段都会独立查询每个 Engine。一次
    // 回调因此最多会读取同一组分片原子五次。
    // 为该回调缓存一份快速快照并复用；
    // 这样在采样器减少宿主共享 CPU 上工作量的同时，
    // 诊断仍保持内部一致。
    var shard_stats: [uds_state_mod.MAX_SHARDS]?zlink.Stats = [_]?zlink.Stats{null} ** uds_state_mod.MAX_SHARDS;
    for (rt.shards, 0..) |*shard, si| {
        if (shard.protocolEngine()) |engine| shard_stats[si] = engine.getStatsFast();
    }

    pipeline_diagnostics.emitPerShardPipelineStats(rt, &shard_stats);

    const total_tx_dispatch_depth = pipeline_diagnostics.emitTxDispatchDepthSummary(agg_stats);

    pipeline_diagnostics.emitExecutionPathDiagnostics();

    pipeline_diagnostics.emitPipelineRateAndWatchdog(rt, &shard_stats, total_tx_dispatch_depth);

    pipeline_diagnostics.emitPerShardContractStats(rt, &shard_stats);

    accept_diagnostics.emitAcceptPathDiagnostics(rt, &shard_stats);

    accept_diagnostics.emitSynTraceDiagnostics(rt, &shard_stats, agg_stats);

    pipeline_diagnostics.emitPipelineGapCheck();

    latency_profiles.emitLatencyProfile(rt);

    latency_profiles.emitShmForwardProfile(rt);

    pipeline_diagnostics.emitTxDispatchCounters();

    exec_diagnostics.emitSendSubstageDiagnostics();

    exec_diagnostics.emitLockAndDrainDiagnostics(rt);

    exec_diagnostics.emitDeliveryRetryDiagnostics();

    exec_diagnostics.emitContractSamplerDiagnostics(rt);

    exec_diagnostics.emitTcpStateSnapshot(rt);

    exec_diagnostics.emitConnControlPlaneDiagnostics();

    capacity_diagnostics.collectAndLogCapacityModel(rt);
}
