//! 观测统计聚合器：汇总 zlink 探针、阶段与批量统计。
const std = @import("std");
const atomic = std.atomic;
const zlink_probe = @import("zlink_probe.zig");
const stage_stats = @import("stage_stats.zig");
const batch_stats = @import("batch_stats.zig");

pub const ZlinkProbeSnapshot = zlink_probe.ZlinkProbeSnapshot;
pub const ZlinkProbeStats = zlink_probe.ZlinkProbeStats;
pub const ZlinkProbePlain = zlink_probe.ZlinkProbePlain;
pub const StageStatsSnapshot = stage_stats.StageStatsSnapshot;
pub const StageStats = stage_stats.StageStats;
pub const StageStatsPlain = stage_stats.StageStatsPlain;
pub const BatchStatsSnapshot = batch_stats.BatchStatsSnapshot;
pub const BatchStats = batch_stats.BatchStats;
pub const BatchStatsPlain = batch_stats.BatchStatsPlain;

pub const Stats = struct {
    rx_packets: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_packets: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_bytes: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_bytes: atomic.Value(u64) = atomic.Value(u64).init(0),
    errors: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_hits: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_lookup_misses: atomic.Value(u64) = atomic.Value(u64).init(0),
    listener_lookup_hits: atomic.Value(u64) = atomic.Value(u64).init(0),
    listener_lookup_misses: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_inserts: atomic.Value(u64) = atomic.Value(u64).init(0),
    session_evictions: atomic.Value(u64) = atomic.Value(u64).init(0),

    pub fn snapshot(self: *Stats) StatsSnapshot {
        return .{
            .rx_packets = self.rx_packets.load(.seq_cst),
            .tx_packets = self.tx_packets.load(.seq_cst),
            .rx_bytes = self.rx_bytes.load(.seq_cst),
            .tx_bytes = self.tx_bytes.load(.seq_cst),
            .errors = self.errors.load(.seq_cst),
            .session_lookup_hits = self.session_lookup_hits.load(.seq_cst),
            .session_lookup_misses = self.session_lookup_misses.load(.seq_cst),
            .listener_lookup_hits = self.listener_lookup_hits.load(.seq_cst),
            .listener_lookup_misses = self.listener_lookup_misses.load(.seq_cst),
            .session_inserts = self.session_inserts.load(.seq_cst),
            .session_evictions = self.session_evictions.load(.seq_cst),
            .stage = g_stage_stats.snapshot(),
            .batch = g_batch_stats.snapshot(),
            .zlink = g_zlink_probe.snapshot(),
        };
    }

    pub fn reset(self: *Stats) void {
        self.rx_packets.store(0, .seq_cst);
        self.tx_packets.store(0, .seq_cst);
        self.rx_bytes.store(0, .seq_cst);
        self.tx_bytes.store(0, .seq_cst);
        self.errors.store(0, .seq_cst);
        self.session_lookup_hits.store(0, .seq_cst);
        self.session_lookup_misses.store(0, .seq_cst);
        self.listener_lookup_hits.store(0, .seq_cst);
        self.listener_lookup_misses.store(0, .seq_cst);
        self.session_inserts.store(0, .seq_cst);
        self.session_evictions.store(0, .seq_cst);
        g_stage_stats.reset();
        g_batch_stats.reset();
        g_zlink_probe.reset();
    }
};

pub const StatsSnapshot = struct {
    rx_packets: u64,
    tx_packets: u64,
    rx_bytes: u64,
    tx_bytes: u64,
    errors: u64,
    session_lookup_hits: u64 = 0,
    session_lookup_misses: u64 = 0,
    listener_lookup_hits: u64 = 0,
    listener_lookup_misses: u64 = 0,
    session_inserts: u64 = 0,
    session_evictions: u64 = 0,
    stage: StageStatsSnapshot,
    batch: BatchStatsSnapshot,
    zlink: ZlinkProbeSnapshot,
};

var g_stats: Stats = Stats{};
var g_stage_stats: StageStats = StageStats{};
var g_batch_stats: BatchStats = BatchStats{};
var g_zlink_probe: ZlinkProbeStats = ZlinkProbeStats{};

pub fn globalStats() *Stats {
    return &g_stats;
}

pub fn globalStageStats() *StageStats {
    return &g_stage_stats;
}

pub fn globalZlinkProbe() *ZlinkProbeStats {
    return &g_zlink_probe;
}

pub fn globalBatchStats() *BatchStats {
    return &g_batch_stats;
}

pub fn resetGlobals() void {
    g_stats.reset();
    g_stage_stats.reset();
    g_batch_stats.reset();
    g_zlink_probe.reset();
}

pub fn reset() void {
    g_stats.reset();
}
