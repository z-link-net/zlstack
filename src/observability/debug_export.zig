//! zlstack 调试导出（仅用于开发调试）
//! 将运行时统计信息快照写入指定文件路径

const std = @import("std");
const stats_mod = @import("stats.zig");
const runtime = @import("../runtime/core/init.zig");
const lock_metrics = @import("../runtime/core/protocol_lock_metrics.zig");

fn statsSnapshot() stats_mod.StatsSnapshot {
    return stats_mod.globalStats().snapshot();
}

// 将运行时统计快照写入指定文件路径
pub fn writeSnapshot(path: []const u8) !void {
    const s = statsSnapshot();
    const rt = runtime.getOrInit();
    const bs = rt.backend.stats();
    const rt_debug = rt.debugRuntime();
    const afxdp = rt.debugAfXdp();

    var zpath: [512]u8 = undefined;
    if (path.len + 1 > zpath.len) return error.NameTooLong;
    @memcpy(zpath[0..path.len], path);
    zpath[path.len] = 0;

    const rc = std.os.linux.open(@ptrCast(&zpath), .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, 0o644);
    if (std.os.linux.errno(rc) != .SUCCESS) return error.AccessDenied;
    const fd: i32 = @intCast(rc);
    defer _ = std.os.linux.close(fd);

    var out: [16384]u8 = undefined;
    const af_xdp_rx_dropped: usize = if (afxdp) |info| info.rx_dropped else 0;

    const chunk = std.fmt.bufPrint(
        out[0..],
        "rx_packets={d}\n" ++
            "tx_packets={d}\n" ++
            "rx_bytes={d}\n" ++
            "tx_bytes={d}\n" ++
            "errors={d}\n" ++
            "backend_init_ok={}\n" ++
            "backend_tx_pkts={d}\n" ++
            "backend_rx_pkts={d}\n" ++
            "active_backend={s}\n" ++
            "worker_count={d}\n" ++
            "shard_count={d}\n" ++
            "runtime_pending_depth={d}\n" ++
            "runtime_completion_depth={d}\n" ++
            "queue_schedule_rounds={d}\n" ++
            "queue_schedule_ready_picks={d}\n" ++
            "queue_schedule_fallback_picks={d}\n" ++
            "queue_schedule_backlog_samples={d}\n" ++
            "queue_schedule_backlog_peak={d}\n" ++
            "pressure_aware_configured={}\n" ++
            "pressure_aware_production_enabled={}\n" ++
            "pressure_aware_enabled={}\n" ++
            "pressure_aware_reason={s}\n" ++
            "detached_pending={d}\n" ++
            "detached_adopted={d}\n" ++
            "detached_in_flight={d}\n" ++
            "detached_done={d}\n" ++
            "detached_aborted={d}\n" ++
            "detached_terminal_duplicate={d}\n" ++
            "detached_source_unavailable={d}\n" ++
            "detached_rebind_blocked={d}\n" ++
            "fallback_socket_created=0\n" ++
            "forced_kernel_fallback_sockets=0\n" ++
            "af_xdp_rx_dropped={d}\n",
        .{
            s.rx_packets,
            s.tx_packets,
            s.rx_bytes,
            s.tx_bytes,
            s.errors,
            bs.init_ok,
            bs.tx_pkts,
            bs.rx_pkts,
            @tagName(rt_debug.active_backend),
            rt_debug.worker_count,
            rt_debug.shard_count,
            rt_debug.runtime_pending_depth,
            rt_debug.runtime_completion_depth,
            rt_debug.queue_schedule_rounds,
            rt_debug.queue_schedule_ready_picks,
            rt_debug.queue_schedule_fallback_picks,
            rt_debug.queue_schedule_backlog_samples,
            rt_debug.queue_schedule_backlog_peak,
            rt_debug.pressure_aware_configured,
            rt_debug.pressure_aware_production_enabled,
            rt_debug.pressure_aware_enabled,
            rt_debug.pressure_aware_reason,
            rt_debug.detached_pending,
            rt_debug.detached_adopted,
            rt_debug.detached_in_flight,
            rt_debug.detached_done,
            rt_debug.detached_aborted,
            rt_debug.detached_terminal_duplicate,
            rt_debug.detached_source_unavailable,
            rt_debug.detached_rebind_blocked,
            af_xdp_rx_dropped,
        },
    ) catch return error.OutOfMemory;

    try writeAllReliable(fd, chunk);

    var detail = std.Io.Writer.Allocating.init(std.heap.page_allocator);
    defer detail.deinit();
    const detail_writer = &detail.writer;
    const io_info = rt.debugIoPlane();
    try detail_writer.print(
        "io_plane_running={}\n" ++
            "io_plane_queue_count={d}\n" ++
            "io_plane_physical_owner_count={d}\n" ++
            "io_plane_flow_route_count={d}\n" ++
            "io_plane_listener_route_count={d}\n" ++
            "io_plane_runtime_count={d}\n" ++
            "io_plane_cid_route_count={d}\n" ++
            "io_plane_cid_route_capacity={d}\n" ++
            "io_plane_cid_route_hits={d}\n" ++
            "io_plane_cid_route_misses={d}\n" ++
            "io_plane_cid_route_overwritten={d}\n" ++
            "io_plane_failure_reason={s}\n",
        .{
            io_info.running,
            io_info.queue_count,
            io_info.physical_owner_count,
            io_info.flow_route_count,
            io_info.listener_route_count,
            io_info.runtime_count,
            io_info.cid_route_count,
            io_info.cid_route_capacity,
            io_info.cid_route_hits,
            io_info.cid_route_misses,
            io_info.cid_route_overwritten,
            @tagName(io_info.failure_reason),
        },
    );
    for (io_info.physical_owner_queue_ids[0..io_info.physical_owner_count], 0..) |queue_id, index| {
        try detail_writer.print("io_plane_physical_owner[{d}].queue_id={d}\n", .{ index, queue_id });
        try detail_writer.print("io_plane_physical_owner[{d}].owner_id={d}\n", .{ index, io_info.physical_owner_ids[index] });
    }

    var empty: [0]runtime.DebugAppRuntimeInfo = .{};
    const sizing = rt.debugAppRuntimeSnapshot(empty[0..]);
    const app_infos = try std.heap.page_allocator.alloc(runtime.DebugAppRuntimeInfo, sizing.total_count);
    defer std.heap.page_allocator.free(app_infos);
    const app_snapshot = rt.debugAppRuntimeSnapshot(app_infos);
    try detail_writer.print("app_runtime_count={d}\napp_runtime_copied_count={d}\napp_runtime_truncated={}\n", .{
        app_snapshot.total_count, app_snapshot.copied_count, app_snapshot.truncated(),
    });
    for (app_infos[0..app_snapshot.copied_count], 0..) |app, index| {
        try writeAppRuntimeEntry(detail_writer, index, app);
    }
    try writeAllReliable(fd, detail.written());
}

/// 单个 App 运行时明细段：原 writeSnapshot 内联循环体逐字外提（参数沿用 detail_writer
/// 命名以保持函数体零改动），仅负责把一个 DebugAppRuntimeInfo 序列化到 writer。
fn writeAppRuntimeEntry(detail_writer: anytype, index: usize, app: runtime.DebugAppRuntimeInfo) !void {
    try detail_writer.print(
        "app_runtime[{d}].app_id={d}\n" ++
            "app_runtime[{d}].runtime_slot={d}\n" ++
            "app_runtime[{d}].generation={d}\n" ++
            "app_runtime[{d}].running={}\n" ++
            "app_runtime[{d}].ingress_running={}\n" ++
            "app_runtime[{d}].port_count={d}\n" ++
            "app_runtime[{d}].flow_count={d}\n" ++
            "app_runtime[{d}].ingress_depth={d}\n" ++
            "app_runtime[{d}].completion_depth={d}\n" ++
            "app_runtime[{d}].runtime_data_depth={d}\n" ++
            "app_runtime[{d}].runtime_release_depth={d}\n" ++
            "app_runtime[{d}].pending_accept_depth={d}\n" ++
            "app_runtime[{d}].app_runtime_io_lane_count={d}\n" ++
            "app_runtime[{d}].rx_adoptions={d}\n",
        .{
            index, app.app_id,
            index, app.runtime_slot,
            index, app.generation,
            index, app.running,
            index, app.ingress_running,
            index, app.port_count,
            index, app.flow_count,
            index, app.ingress_depth,
            index, app.completion_depth,
            index, app.runtime_data_depth,
            index, app.runtime_release_depth,
            index, app.pending_accept_depth,
            index, app.app_runtime_io_lane_count,
            index, app.rx_adoptions,
        },
    );
    try detail_writer.print(
        "app_runtime[{d}].rx_spsc_lane_count={d}\n" ++
            "app_runtime[{d}].rx_spsc_ready_lane_count={d}\n" ++
            "app_runtime[{d}].rx_spsc_total_depth={d}\n" ++
            "app_runtime[{d}].rx_spsc_max_depth={d}\n" ++
            "app_runtime[{d}].rx_spsc_total_pops={d}\n" ++
            "app_runtime[{d}].rx_spsc_schedule_rounds={d}\n" ++
            "app_runtime[{d}].rx_spsc_scheduled_picks={d}\n" ++
            "app_runtime[{d}].rx_spsc_rotated_picks={d}\n",
        .{
            index, app.rx_spsc_lane_count,
            index, app.rx_spsc_ready_lane_count,
            index, app.rx_spsc_total_depth,
            index, app.rx_spsc_max_depth,
            index, app.rx_spsc_total_pops,
            index, app.rx_spsc_schedule_rounds,
            index, app.rx_spsc_scheduled_picks,
            index, app.rx_spsc_rotated_picks,
        },
    );
    try detail_writer.print(
        "app_runtime[{d}].rx_spsc_max_ready_wait_rounds={d}\n" ++
            "app_runtime[{d}].rx_spsc_ready_wait_violations={d}\n",
        .{
            index, app.rx_spsc_max_ready_wait_rounds,
            index, app.rx_spsc_ready_wait_violations,
        },
    );
    try detail_writer.print(
        "app_runtime[{d}].protocol_rx_frames={d}\n" ++
            "app_runtime[{d}].protocol_tx_frames={d}\n" ++
            "app_runtime[{d}].protocol_tcp_segments={d}\n" ++
            "app_runtime[{d}].protocol_dropped_frames={d}\n" ++
            "app_runtime[{d}].protocol_listener_lookup_hits={d}\n" ++
            "app_runtime[{d}].protocol_listener_lookup_misses={d}\n" ++
            "app_runtime[{d}].protocol_stage_tx_push_ok={d}\n" ++
            "app_runtime[{d}].protocol_stage_tx_push_fail={d}\n" ++
            "app_runtime[{d}].physical_owner_count={d}\n" ++
            "app_runtime[{d}].failure_reason={s}\n",
        .{
            index, app.protocol_rx_frames,
            index, app.protocol_tx_frames,
            index, app.protocol_tcp_segments,
            index, app.protocol_dropped_frames,
            index, app.protocol_listener_lookup_hits,
            index, app.protocol_listener_lookup_misses,
            index, app.protocol_stage_tx_push_ok,
            index, app.protocol_stage_tx_push_fail,
            index, app.physical_owner_count,
            index, @tagName(app.failure_reason),
        },
    );
    try detail_writer.print(
        "app_runtime[{d}].protocol_lock_sampled_acquires={d}\n" ++
            "app_runtime[{d}].protocol_lock_contended_acquires={d}\n" ++
            "app_runtime[{d}].protocol_lock_wait_ns={d}\n" ++
            "app_runtime[{d}].protocol_lock_sampled_holds={d}\n" ++
            "app_runtime[{d}].protocol_lock_hold_ns={d}\n",
        .{
            index, app.protocol_lock_sampled_acquires,
            index, app.protocol_lock_contended_acquires,
            index, app.protocol_lock_wait_ns,
            index, app.protocol_lock_sampled_holds,
            index, app.protocol_lock_hold_ns,
        },
    );
    // 按调用方角色细分（立项 20261106 特性二）：下标序＝lock_metrics.caller_names。
    // `names` 行只消费一个 `index`，其余每行消费 `index + 数组/值`。
    var caller_vals_c: [lock_metrics.CALLER_COUNT]u64 = undefined;
    var caller_vals_w: [lock_metrics.CALLER_COUNT]u64 = undefined;
    var caller_vals_sh: [lock_metrics.CALLER_COUNT]u64 = undefined;
    var caller_vals_hold: [lock_metrics.CALLER_COUNT]u64 = undefined;
    for (app.protocol_lock_by_caller, 0..) |by_caller, caller_index| {
        caller_vals_c[caller_index] = by_caller.contended_acquires;
        caller_vals_w[caller_index] = by_caller.wait_ns;
        caller_vals_sh[caller_index] = by_caller.sampled_holds;
        caller_vals_hold[caller_index] = by_caller.hold_ns;
    }
    var caller_buf_c: [128]u8 = undefined;
    var caller_buf_w: [128]u8 = undefined;
    var caller_buf_sh: [128]u8 = undefined;
    var caller_buf_hold: [128]u8 = undefined;
    try detail_writer.print(
        "app_runtime[{d}].protocol_lock_by_caller_names=[datapath/mgmt/export/metrics/control]\n" ++
            "app_runtime[{d}].protocol_lock_contended_by_caller={s}\n" ++
            "app_runtime[{d}].protocol_lock_wait_ns_by_caller={s}\n" ++
            "app_runtime[{d}].protocol_lock_sampled_holds_by_caller={s}\n" ++
            "app_runtime[{d}].protocol_lock_hold_ns_by_caller={s}\n" ++
            "app_runtime[{d}].protocol_lock_hold_unattributed={d}\n",
        .{
            index,
            index,
            lock_metrics.formatCountArray(&caller_buf_c, &caller_vals_c),
            index,
            lock_metrics.formatCountArray(&caller_buf_w, &caller_vals_w),
            index,
            lock_metrics.formatCountArray(&caller_buf_sh, &caller_vals_sh),
            index,
            lock_metrics.formatCountArray(&caller_buf_hold, &caller_vals_hold),
            index,
            app.protocol_lock_hold_unattributed,
        },
    );
    try detail_writer.print(
        "app_runtime[{d}].protocol_commands_enqueued={d}\n" ++
            "app_runtime[{d}].protocol_commands_executed={d}\n" ++
            "app_runtime[{d}].protocol_commands_rejected={d}\n",
        .{
            index, app.protocol_commands_enqueued,
            index, app.protocol_commands_executed,
            index, app.protocol_commands_rejected,
        },
    );
    for (app.physical_owner_queue_ids[0..app.physical_owner_count], 0..) |queue_id, owner_index| {
        try detail_writer.print("app_runtime[{d}].physical_owner[{d}].queue_id={d}\n", .{ index, owner_index, queue_id });
        try detail_writer.print("app_runtime[{d}].physical_owner[{d}].owner_id={d}\n", .{ index, owner_index, app.physical_owner_ids[owner_index] });
    }
    const lane_count = @min(app.rx_spsc_lane_count, app.rx_spsc_lane_queue_ids.len);
    for (app.rx_spsc_lane_queue_ids[0..lane_count], 0..) |queue_id, lane_index| {
        try detail_writer.print("app_runtime[{d}].rx_spsc_lane[{d}].queue_id={d}\n", .{ index, lane_index, queue_id });
        try detail_writer.print("app_runtime[{d}].rx_spsc_lane[{d}].depth={d}\n", .{ index, lane_index, app.rx_spsc_lane_depths[lane_index] });
        try detail_writer.print("app_runtime[{d}].rx_spsc_lane[{d}].capacity={d}\n", .{ index, lane_index, app.rx_spsc_lane_capacities[lane_index] });
        try detail_writer.print("app_runtime[{d}].rx_spsc_lane[{d}].pops={d}\n", .{ index, lane_index, app.rx_spsc_lane_pops[lane_index] });
        try detail_writer.print("app_runtime[{d}].rx_spsc_lane[{d}].max_depth={d}\n", .{ index, lane_index, app.rx_spsc_lane_max_depths[lane_index] });
    }
}

fn writeAllReliable(fd: i32, data: []const u8) !void {
    var offset: usize = 0;
    while (offset < data.len) {
        const rc = std.os.linux.write(fd, data.ptr + offset, data.len - offset);
        const err = std.os.linux.errno(rc);
        if (err == .INTR) continue;
        if (err != .SUCCESS or rc == 0) return error.WriteError;
        offset += @intCast(rc);
    }
}
