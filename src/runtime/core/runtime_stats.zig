//! 全局协议栈与工作线程统计汇聚（runtime_stats）
//! 从 runtime.zig 拆分：跨 Shard/Backend 统计聚合。
const std = @import("std");
const obs_stats = @import("../../observability/stats.zig");
const StackRuntime = @import("runtime.zig").StackRuntime;

pub fn refreshAggregatedStats(self: *StackRuntime) void {
    aggregateStats(self);
}

pub fn aggregateStats(self: *StackRuntime) void {
    obs_stats.resetGlobals();
    for (self.shards) |*shard| {
        shard.shard_stage_stats.addToAtomic(obs_stats.globalStageStats());
        shard.shard_batch_stats.addToAtomic(obs_stats.globalBatchStats());
        shard.shard_zlink_probe.addToAtomic(obs_stats.globalZlinkProbe());
        if (shard.protocolEngine()) |engine| {
            const zstats = engine.getStatsFast();
            _ = obs_stats.globalStats().session_lookup_hits.fetchAdd(zstats.session_lookup_hits, .monotonic);
            _ = obs_stats.globalStats().session_lookup_misses.fetchAdd(zstats.session_lookup_misses, .monotonic);
            _ = obs_stats.globalStats().listener_lookup_hits.fetchAdd(zstats.listener_lookup_hits, .monotonic);
            _ = obs_stats.globalStats().listener_lookup_misses.fetchAdd(zstats.listener_lookup_misses, .monotonic);
            _ = obs_stats.globalStats().session_inserts.fetchAdd(zstats.session_inserts, .monotonic);
            _ = obs_stats.globalStats().session_evictions.fetchAdd(zstats.session_evictions, .monotonic);
        }
    }
    const bs = self.backend.stats();
    const gs = obs_stats.globalStats();
    _ = gs.rx_packets.fetchAdd(bs.rx_pkts, .monotonic);
    _ = gs.tx_packets.fetchAdd(bs.tx_pkts, .monotonic);
    _ = gs.rx_bytes.fetchAdd(bs.rx_bytes, .monotonic);
    _ = gs.tx_bytes.fetchAdd(bs.tx_bytes, .monotonic);
}
