//! 延迟分档与 SHM 转发延迟画像输出。
const std = @import("std");
const runtime = @import("../core/runtime.zig");
const worker_mod = @import("../worker/worker.zig");
const trace_mod = @import("../../observability/trace.zig");
const os_compat = @import("../../common/os_compat.zig");
const swallowed = @import("../../common/swallowed.zig");

var lat_wall_prev_ns: u64 = 0;
var shm_wall_prev_ns: u64 = 0;

/// 从 statsCallback 抽取：LATENCY_PROFILE 多阶段延迟百分位。
/// 依 rt（合并各 shard pworker_lat）与文件级 lat_wall_prev_ns。
pub fn emitLatencyProfile(rt: *runtime.StackRuntime) void {
    var agg_lat: [worker_mod.PW_LAT_STAGES]trace_mod.LatencyHistogram =
        [_]trace_mod.LatencyHistogram{.{}} ** worker_mod.PW_LAT_STAGES;
    for (rt.shards) |*shard| {
        for (0..worker_mod.PW_LAT_STAGES) |s| {
            agg_lat[s].merge(&shard.pworker_lat[s]);
        }
    }

    const stage_names = [_][]const u8{
        "dispatch_dequeue", "ingest", "advance",
        "drain_signals",    "tx_agg", "publish",
        "shm_fwd",
    };

    var buf: [2048]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buf);
    const writer = fbs.writer();
    writer.print("LATENCY_PROFILE:", .{}) catch {
        swallowed.note(.observability_best_effort);
    };
    const wall_now = runtime.monotonicNowNs();
    const wall_ns: u64 = if (lat_wall_prev_ns > 0) wall_now - lat_wall_prev_ns else 0;
    lat_wall_prev_ns = wall_now;
    const wall_us = wall_ns / 1000;
    writer.print(" wall={d}us", .{wall_us}) catch {
        swallowed.note(.observability_best_effort);
    };
    for (agg_lat, 0..) |h, i| {
        const avg_ns = h.avgNs();
        const p50_ns = h.percentile(0.50);
        const p95_ns = h.percentile(0.95);
        const p99_ns = h.percentile(0.99);
        const max_ns = h.maxBucketNs();
        const busy_pct: u64 = if (wall_ns > 0) (h.sum_ns *% 100) / wall_ns else 0;
        writer.print(" {s}[n={d} sum={d}us avg={d}us busy={d}% p50={d}us p95={d}us p99={d}us max={d}us]", .{
            stage_names[i],  h.count,
            h.sum_ns / 1000, avg_ns / 1000,
            busy_pct,        p50_ns / 1000,
            p95_ns / 1000,   p99_ns / 1000,
            max_ns / 1000,
        }) catch {
            swallowed.note(.observability_best_effort);
        };
        if (i < agg_lat.len - 1) writer.print(" |", .{}) catch {
            swallowed.note(.observability_best_effort);
        };
    }
    std.log.warn("{s}", .{fbs.getWritten()});
}

/// 从 statsCallback 抽取：SHM_FWD_SUB 共享内存转发子阶段延迟。
/// 依 rt（合并各 shard shm_fwd_lat）与文件级 shm_wall_prev_ns。
pub fn emitShmForwardProfile(rt: *runtime.StackRuntime) void {
    var agg_shm: [worker_mod.SHM_FWD_STAGES]trace_mod.LatencyHistogram =
        [_]trace_mod.LatencyHistogram{.{}} ** worker_mod.SHM_FWD_STAGES;
    for (rt.shards) |*shard| {
        for (0..worker_mod.SHM_FWD_STAGES) |s| {
            agg_shm[s].merge(&shard.shm_fwd_lat[s]);
        }
    }

    const shm_stage_names = [_][]const u8{
        "reaped", "acks", "retry", "tx_traffic", "tx_dispatch",
    };

    var shm_total_ns: u64 = 0;
    for (agg_shm) |h| {
        shm_total_ns +%= h.sum_ns;
    }

    var buf2: [1024]u8 = undefined;
    var fbs2 = os_compat.io.FixedBufferStream.init(&buf2);
    const writer2 = fbs2.writer();
    writer2.print("SHM_FWD_SUB:", .{}) catch {
        swallowed.note(.observability_best_effort);
    };
    const shm_wall_now = runtime.monotonicNowNs();
    const shm_wall_ns: u64 = if (shm_wall_prev_ns > 0) shm_wall_now - shm_wall_prev_ns else 0;
    shm_wall_prev_ns = shm_wall_now;
    writer2.print(" wall={d}us", .{shm_wall_ns / 1000}) catch {
        swallowed.note(.observability_best_effort);
    };
    for (agg_shm, 0..) |h, i| {
        const avg_ns = h.avgNs();
        const p50_ns = h.percentile(0.50);
        const p95_ns = h.percentile(0.95);
        const p99_ns = h.percentile(0.99);
        const max_ns = h.maxBucketNs();
        const pct: u64 = if (shm_total_ns > 0) (h.sum_ns *% 100) / shm_total_ns else 0;
        const busy_pct: u64 = if (shm_wall_ns > 0) (h.sum_ns *% 100) / shm_wall_ns else 0;
        writer2.print(" {s}[n={d} sum={d}us pct={d}% avg={d}us busy={d}% p50={d}us p95={d}us p99={d}us max={d}us]", .{
            shm_stage_names[i], h.count,
            h.sum_ns / 1000,    pct,
            avg_ns / 1000,      busy_pct,
            p50_ns / 1000,      p95_ns / 1000,
            p99_ns / 1000,      max_ns / 1000,
        }) catch {
            swallowed.note(.observability_best_effort);
        };
        if (i < agg_shm.len - 1) writer2.print(" |", .{}) catch {
            swallowed.note(.observability_best_effort);
        };
    }
    std.log.warn("{s}", .{fbs2.getWritten()});
}
