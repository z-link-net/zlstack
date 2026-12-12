//! P0 执行路径来源计数器。
//!
//! 这些计数器刻意位于 PipelineCounters 之外：它们描述
//! 迁移路径分类与协议所有权，而非传输
//! 吞吐。它们仅含值，可在工作线程并发更新
//! 时安全快照。

const std = @import("std");

pub const Path = enum(u8) {
    typed,
    raw,
    legacy,
};

pub const ProtocolOwner = enum(u8) {
    queue_owner,
    app_runtime,
    compatibility,
};

pub const Snapshot = struct {
    typed: u64 = 0,
    raw: u64 = 0,
    legacy: u64 = 0,
    typed_rejected: u64 = 0,
    raw_rejected: u64 = 0,
    legacy_rejected: u64 = 0,
    queue_owner: u64 = 0,
    app_runtime: u64 = 0,
    compatibility: u64 = 0,
    lane_full: u64 = 0,
    generation_stale: u64 = 0,
    teardown: u64 = 0,
    route_fast_hits: u64 = 0,
    route_new_flow_slow_path: u64 = 0,
    route_generation_rejects: u64 = 0,
    route_fast_path_lock_fallback: u64 = 0,
    route_lock_wait_ns: u64 = 0,
    lane_bind_in_packet: u64 = 0,
    lane_bind_duplicate: u64 = 0,
    app_manager_lookup_in_packet: u64 = 0,
    protocol_owner_mismatch: u64 = 0,
    duplicate_ingest: u64 = 0,
    unaccounted_release: u64 = 0,
    queue_owner_protocol_drives: u64 = 0,
    app_shard_protocol_drives: u64 = 0,
    commit_gate_miss: u64 = 0,
    commit_gate_reclaim: u64 = 0,
    tx_capability_degraded: u64 = 0,
};

const Counters = struct {
    typed: std.atomic.Value(u64) align(64) = std.atomic.Value(u64).init(0),
    raw: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    legacy: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    typed_rejected: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    raw_rejected: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    legacy_rejected: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    queue_owner: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    app_runtime: std.atomic.Value(u64) align(64) = std.atomic.Value(u64).init(0),
    compatibility: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    lane_full: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    generation_stale: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    teardown: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    route_fast_hits: std.atomic.Value(u64) align(64) = std.atomic.Value(u64).init(0),
    route_new_flow_slow_path: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    route_generation_rejects: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    route_fast_path_lock_fallback: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    route_lock_wait_ns: std.atomic.Value(u64) align(64) = std.atomic.Value(u64).init(0),
    lane_bind_in_packet: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    lane_bind_duplicate: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    app_manager_lookup_in_packet: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    protocol_owner_mismatch: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    duplicate_ingest: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    unaccounted_release: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    queue_owner_protocol_drives: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    app_shard_protocol_drives: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    commit_gate_miss: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    commit_gate_reclaim: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    tx_capability_degraded: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
};

pub var g_counters: Counters = .{};

pub fn record(path: Path, owner: ProtocolOwner, rejected: bool) void {
    const path_counter = switch (path) {
        .typed => &g_counters.typed,
        .raw => &g_counters.raw,
        .legacy => &g_counters.legacy,
    };
    _ = path_counter.fetchAdd(1, .monotonic);

    if (rejected) {
        const rejected_counter = switch (path) {
            .typed => &g_counters.typed_rejected,
            .raw => &g_counters.raw_rejected,
            .legacy => &g_counters.legacy_rejected,
        };
        _ = rejected_counter.fetchAdd(1, .monotonic);
    }

    const owner_counter = switch (owner) {
        .queue_owner => &g_counters.queue_owner,
        .app_runtime => &g_counters.app_runtime,
        .compatibility => &g_counters.compatibility,
    };
    _ = owner_counter.fetchAdd(1, .monotonic);
}

pub fn recordLaneFull() void {
    _ = g_counters.lane_full.fetchAdd(1, .monotonic);
}

pub fn recordGenerationStale() void {
    _ = g_counters.generation_stale.fetchAdd(1, .monotonic);
}

pub fn recordTeardown() void {
    _ = g_counters.teardown.fetchAdd(1, .monotonic);
}

pub fn recordRouteFastHit() void {
    _ = g_counters.route_fast_hits.fetchAdd(1, .monotonic);
}

pub fn recordRouteNewFlowSlowPath() void {
    _ = g_counters.route_new_flow_slow_path.fetchAdd(1, .monotonic);
}

pub fn recordRouteGenerationReject() void {
    _ = g_counters.route_generation_rejects.fetchAdd(1, .monotonic);
}

pub fn recordRouteFastPathLockFallback() void {
    _ = g_counters.route_fast_path_lock_fallback.fetchAdd(1, .monotonic);
}

pub fn recordRouteLockWaitNs(wait_ns: u64) void {
    _ = g_counters.route_lock_wait_ns.fetchAdd(wait_ns, .monotonic);
}

pub fn recordLaneBindInPacket() void {
    _ = g_counters.lane_bind_in_packet.fetchAdd(1, .monotonic);
}

pub fn recordLaneBindDuplicate() void {
    _ = g_counters.lane_bind_duplicate.fetchAdd(1, .monotonic);
}

pub fn recordAppManagerLookupInPacket() void {
    _ = g_counters.app_manager_lookup_in_packet.fetchAdd(1, .monotonic);
}

pub fn recordProtocolOwnerMismatch() void {
    _ = g_counters.protocol_owner_mismatch.fetchAdd(1, .monotonic);
}

pub fn recordDuplicateIngest() void {
    _ = g_counters.duplicate_ingest.fetchAdd(1, .monotonic);
}

pub fn recordUnaccountedRelease() void {
    _ = g_counters.unaccounted_release.fetchAdd(1, .monotonic);
}

pub fn recordQueueOwnerProtocolDrive() void {
    _ = g_counters.queue_owner_protocol_drives.fetchAdd(1, .monotonic);
}

pub fn recordAppShardProtocolDrive() void {
    _ = g_counters.app_shard_protocol_drives.fetchAdd(1, .monotonic);
}

/// 批量版本，避免每轮 driveEngine 都执行 atomic fetchAdd（P0-PERF）。
pub fn recordAppShardProtocolDriveBatch(n: u64) void {
    _ = g_counters.app_shard_protocol_drives.fetchAdd(n, .monotonic);
}

pub fn recordCommitGateMiss() void {
    _ = g_counters.commit_gate_miss.fetchAdd(1, .monotonic);
}

pub fn recordCommitGateReclaim() void {
    _ = g_counters.commit_gate_reclaim.fetchAdd(1, .monotonic);
}

/// B3：TX 能力检查判定为退化（保持复制/错误路径）时计数一次。
/// 生产 AF_XDP 指针批量接线→reason=none→不计数（inert）；仅描述退化，不改变发送分支。
pub fn recordTxCapabilityDegraded() void {
    _ = g_counters.tx_capability_degraded.fetchAdd(1, .monotonic);
}

pub fn snapshot() Snapshot {
    return .{
        .typed = g_counters.typed.load(.monotonic),
        .raw = g_counters.raw.load(.monotonic),
        .legacy = g_counters.legacy.load(.monotonic),
        .typed_rejected = g_counters.typed_rejected.load(.monotonic),
        .raw_rejected = g_counters.raw_rejected.load(.monotonic),
        .legacy_rejected = g_counters.legacy_rejected.load(.monotonic),
        .queue_owner = g_counters.queue_owner.load(.monotonic),
        .app_runtime = g_counters.app_runtime.load(.monotonic),
        .compatibility = g_counters.compatibility.load(.monotonic),
        .lane_full = g_counters.lane_full.load(.monotonic),
        .generation_stale = g_counters.generation_stale.load(.monotonic),
        .teardown = g_counters.teardown.load(.monotonic),
        .route_fast_hits = g_counters.route_fast_hits.load(.monotonic),
        .route_new_flow_slow_path = g_counters.route_new_flow_slow_path.load(.monotonic),
        .route_generation_rejects = g_counters.route_generation_rejects.load(.monotonic),
        .route_fast_path_lock_fallback = g_counters.route_fast_path_lock_fallback.load(.monotonic),
        .route_lock_wait_ns = g_counters.route_lock_wait_ns.load(.monotonic),
        .lane_bind_in_packet = g_counters.lane_bind_in_packet.load(.monotonic),
        .lane_bind_duplicate = g_counters.lane_bind_duplicate.load(.monotonic),
        .app_manager_lookup_in_packet = g_counters.app_manager_lookup_in_packet.load(.monotonic),
        .protocol_owner_mismatch = g_counters.protocol_owner_mismatch.load(.monotonic),
        .duplicate_ingest = g_counters.duplicate_ingest.load(.monotonic),
        .unaccounted_release = g_counters.unaccounted_release.load(.monotonic),
        .queue_owner_protocol_drives = g_counters.queue_owner_protocol_drives.load(.monotonic),
        .app_shard_protocol_drives = g_counters.app_shard_protocol_drives.load(.monotonic),
        .commit_gate_miss = g_counters.commit_gate_miss.load(.monotonic),
        .commit_gate_reclaim = g_counters.commit_gate_reclaim.load(.monotonic),
        .tx_capability_degraded = g_counters.tx_capability_degraded.load(.monotonic),
    };
}

pub fn reset() void {
    inline for (@typeInfo(Counters).@"struct".fields) |field| {
        @field(g_counters, field.name).store(0, .seq_cst);
    }
}

test "execution_path_counters: execution path counters classify paths owners and failures" {
    reset();
    record(.typed, .app_runtime, false);
    record(.raw, .compatibility, true);
    record(.legacy, .queue_owner, false);
    recordLaneFull();
    recordGenerationStale();
    recordTeardown();
    recordTxCapabilityDegraded();

    try std.testing.expectEqual(@as(u64, 1), snapshot().tx_capability_degraded);
    try std.testing.expectEqual(@as(u64, 1), snapshot().typed);
    try std.testing.expectEqual(@as(u64, 1), snapshot().raw_rejected);
    try std.testing.expectEqual(@as(u64, 1), snapshot().legacy);
    try std.testing.expectEqual(@as(u64, 1), snapshot().app_runtime);
    try std.testing.expectEqual(@as(u64, 1), snapshot().compatibility);
    try std.testing.expectEqual(@as(u64, 1), snapshot().queue_owner);
    try std.testing.expectEqual(@as(u64, 1), snapshot().lane_full);
    try std.testing.expectEqual(@as(u64, 1), snapshot().generation_stale);
    try std.testing.expectEqual(@as(u64, 1), snapshot().teardown);
    try std.testing.expectEqual(@as(u64, 0), snapshot().protocol_owner_mismatch);
    try std.testing.expectEqual(@as(u64, 0), snapshot().duplicate_ingest);
    try std.testing.expectEqual(@as(u64, 0), snapshot().unaccounted_release);
    reset();
}
