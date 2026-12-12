//! 观测统计聚合导出（转发 stats_aggregate 的类型与访问器）。
const aggregate = @import("stats_aggregate.zig");

pub const ZlinkProbeSnapshot = aggregate.ZlinkProbeSnapshot;
pub const ZlinkProbeStats = aggregate.ZlinkProbeStats;
pub const ZlinkProbePlain = aggregate.ZlinkProbePlain;
pub const StageStatsSnapshot = aggregate.StageStatsSnapshot;
pub const StageStats = aggregate.StageStats;
pub const StageStatsPlain = aggregate.StageStatsPlain;
pub const BatchStatsSnapshot = aggregate.BatchStatsSnapshot;
pub const BatchStats = aggregate.BatchStats;
pub const BatchStatsPlain = aggregate.BatchStatsPlain;
pub const Stats = aggregate.Stats;
pub const StatsSnapshot = aggregate.StatsSnapshot;
pub const globalStats = aggregate.globalStats;
pub const globalStageStats = aggregate.globalStageStats;
pub const globalZlinkProbe = aggregate.globalZlinkProbe;
pub const globalBatchStats = aggregate.globalBatchStats;
pub const resetGlobals = aggregate.resetGlobals;
pub const reset = aggregate.reset;
