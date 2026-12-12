//! Flow 路由决策：既有流查找、目标选择、新流发布与过期。
//!
//! 从 ingress_router.zig 拆出（flow 路由职责）。以 `anytype` 接收路由器，
//! 表操作复用 listener/runtime 模块，健康世代读取走 runtime table。

const std = @import("std");
const route_types = @import("ingress_route_types.zig");
const FlowKey = route_types.FlowKey;
const ListenerKey = route_types.ListenerKey;
const AppRuntimeHandle = route_types.AppRuntimeHandle;
const RouteRejectReason = route_types.RouteRejectReason;
const RouteDecision = route_types.RouteDecision;
const RouteDecisionWithPublication = route_types.RouteDecisionWithPublication;
const SLOT_EMPTY = route_types.SLOT_EMPTY;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;
const flow_table = @import("ingress_flow_table.zig");
const ListenerEntry = flow_table.ListenerEntry;
const listener_table = @import("ingress_listener_table.zig");
const ingress_runtime_table = @import("ingress_runtime_table.zig");
const flow_hash = @import("ingress_flow_hash.zig");
const flowHash = flow_hash.flowHash;
const rx_batch_mod = @import("rx_batch.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

pub fn lookupExisting(self: anytype, key: FlowKey) ?AppRuntimeHandle {
    const shard = self.shardForKey(key);
    shard.lock.lock();
    defer shard.lock.unlock();
    const entry = shard.findFlowLocked(key) orelse return null;
    entry.last_seen_ns.store(monotonicNowNs(), .release);
    return entry.target;
}

fn chooseTargetLocked(self: anytype, entry: *const ListenerEntry, key: FlowKey) RouteRejectReason!AppRuntimeHandle {
    if (entry.state.load(.monotonic) != SLOT_USED or entry.targets_count == 0) return error.ListenerNotFound;
    if (entry.targets_count == 1) {
        const target = entry.targets[0];
        try ingress_runtime_table.validateTargetLocked(self, target);
        return target;
    }
    const base_idx = flowHash(key) % entry.targets_count;
    var last_err: RouteRejectReason = error.StaleGeneration;
    var i: usize = 0;
    while (i < entry.targets_count) : (i += 1) {
        const cand = entry.targets[(base_idx + i) % entry.targets_count];
        if (ingress_runtime_table.validateTargetLocked(self, cand)) |_| {
            return cand;
        } else |err| {
            last_err = err;
        }
    }
    return last_err;
}

pub fn decideNewWithPublication(self: anytype, key: FlowKey, listener: ListenerKey, now_ns: u64) RouteDecisionWithPublication {
    switch (lookupEstablishedFast(self, key, now_ns)) {
        .hit => |target| {
            execution_paths.recordRouteFastHit();
            return .{ .decision = .{ .routed = target } };
        },
        .retry => execution_paths.recordRouteFastPathLockFallback(),
        .miss => execution_paths.recordRouteNewFlowSlowPath(),
    }

    const lock_started_ns = now_ns;
    const shard = self.shardForKey(key);
    shard.lock.lock();
    execution_paths.recordRouteLockWaitNs(monotonicNowNs() -| lock_started_ns);
    defer shard.lock.unlock();

    if (shard.findFlowLocked(key)) |entry| {
        ingress_runtime_table.validateTargetLocked(self, entry.target) catch |err| {
            if (err == error.StaleGeneration) execution_paths.recordRouteGenerationReject();
            recordFailureLocked(self, err);
            return .{ .decision = .{ .rejected = err } };
        };
        entry.route_health_epoch = ingress_runtime_table.runtimeHealthEpochLocked(self, entry.target);
        entry.last_seen_ns.store(now_ns, .release);
        return .{ .decision = .{ .routed = entry.target } };
    }

    if (!listener_table.listenerValidProtocol(listener.protocol)) {
        recordFailureLocked(self, error.InvalidProtocol);
        return .{ .decision = .{ .rejected = error.InvalidProtocol } };
    }
    const listener_entry = listener_table.findListenerSlot(self.listener_entries, listener) orelse {
        recordFailureReasonLocked(self, .no_listener);
        return .{ .decision = .no_listener };
    };
    if (listener_entry.state.load(.acquire) != SLOT_USED or listener_entry.targets_count == 0) {
        recordFailureReasonLocked(self, .no_listener);
        return .{ .decision = .no_listener };
    }
    const target = chooseTargetLocked(self, listener_entry, key) catch |err| {
        recordFailureLocked(self, err);
        return .{ .decision = .{ .rejected = err } };
    };
    shard.publishFlowLocked(self, key, target, now_ns) catch |err| {
        recordFailureLocked(self, err);
        return .{ .decision = .{ .rejected = err } };
    };
    return .{ .decision = .{ .routed = target }, .published = true };
}

pub fn decideNewConnectionWithPublication(self: anytype, key: FlowKey, listener: ListenerKey, now_ns: u64) RouteDecisionWithPublication {
    const shard = self.shardForKey(key);
    shard.lock.lock();
    defer shard.lock.unlock();

    if (!listener_table.listenerValidProtocol(listener.protocol)) {
        recordFailureLocked(self, error.InvalidProtocol);
        return .{ .decision = .{ .rejected = error.InvalidProtocol } };
    }
    const listener_entry = listener_table.findListenerSlot(self.listener_entries, listener) orelse {
        recordFailureReasonLocked(self, .no_listener);
        return .{ .decision = .no_listener };
    };
    if (listener_entry.state.load(.acquire) != SLOT_USED or listener_entry.targets_count == 0) {
        recordFailureReasonLocked(self, .no_listener);
        return .{ .decision = .no_listener };
    }
    const target = chooseTargetLocked(self, listener_entry, key) catch |err| {
        recordFailureLocked(self, err);
        return .{ .decision = .{ .rejected = err } };
    };

    if (shard.findFlowLocked(key)) |entry| {
        if (entry.target.same(target)) {
            entry.route_health_epoch = ingress_runtime_table.runtimeHealthEpochLocked(self, target);
            entry.last_seen_ns.store(now_ns, .release);
            return .{ .decision = .{ .routed = target } };
        }
        shard.replaceFlowLocked(self, entry, target, now_ns);
        return .{ .decision = .{ .routed = target }, .published = true };
    }

    shard.publishFlowLocked(self, key, target, now_ns) catch |err| {
        recordFailureLocked(self, err);
        return .{ .decision = .{ .rejected = err } };
    };
    return .{ .decision = .{ .routed = target }, .published = true };
}

pub fn decideNew(self: anytype, key: FlowKey, listener: ListenerKey) RouteDecision {
    return decideNewWithPublication(self, key, listener, monotonicNowNs()).decision;
}

pub fn chooseNew(self: anytype, key: FlowKey, listener: ListenerKey) !AppRuntimeHandle {
    return switch (decideNew(self, key, listener)) {
        .no_listener => error.ListenerNotFound,
        .routed => |target| target,
        .rejected => |err| err,
    };
}

pub fn publishFlow(self: anytype, key: FlowKey, target: AppRuntimeHandle) !void {
    const shard = self.shardForKey(key);
    shard.lock.lock();
    defer shard.lock.unlock();
    try ingress_runtime_table.validateTargetLocked(self, target);
    try shard.publishFlowLocked(self, key, target, monotonicNowNs());
}

pub fn removeFlow(self: anytype, key: FlowKey, target: AppRuntimeHandle) !void {
    const shard = self.shardForKey(key);
    shard.lock.lock();
    defer shard.lock.unlock();
    var index = flowHash(key) % shard.flow_entries.len;
    var probes: usize = 0;
    while (probes < shard.flow_entries.len) : (probes += 1) {
        const entry = &shard.flow_entries[index];
        switch (entry.state.load(.monotonic)) {
            SLOT_EMPTY => return,
            SLOT_TOMBSTONE => {},
            SLOT_USED => {
                if (entry.key.eql(key)) {
                    if (!entry.target.same(target)) return error.StaleGeneration;
                    shard.markFlowTombstoneLocked(entry);
                    return;
                }
            },
            else => {
                std.log.warn("ingress_router: corrupt flow slot state in removeFlowLocked", .{});
                return;
            },
        }
        index = (index + 1) % shard.flow_entries.len;
    }
}

pub fn touchFlow(self: anytype, key: FlowKey, now_ns: u64) bool {
    const shard = self.shardForKey(key);
    shard.lock.lock();
    defer shard.lock.unlock();
    const entry = shard.findFlowLocked(key) orelse return false;
    entry.last_seen_ns.store(now_ns, .release);
    return true;
}

pub fn expireIdle(self: anytype, now_ns: u64, idle_ns: u64, budget: usize) usize {
    if (budget == 0 or self.shards.len == 0) return 0;
    var expired: usize = 0;
    const per_shard_budget = @max(1, budget / self.shards.len);
    for (self.shards) |*shard| {
        shard.lock.lock();
        expired += shard.expireIdleLocked(now_ns, idle_ns, per_shard_budget);
        shard.lock.unlock();
    }
    // CID 表与 flow 表共用驱动节奏，避免新增独立定时器。
    expired += self.expireIdleCidRoutes(now_ns, idle_ns, budget);
    return expired;
}

pub fn flowCount(self: anytype) usize {
    var total: usize = 0;
    for (self.shards) |*shard| {
        const mutable_shard = @constCast(shard);
        mutable_shard.lock.lock();
        total += shard.flow_count;
        mutable_shard.lock.unlock();
    }
    return total;
}

pub fn listenerCount(self: anytype) usize {
    const mutable_self = @constCast(self);
    mutable_self.control_lock.lock();
    defer mutable_self.control_lock.unlock();
    var count: usize = 0;
    for (mutable_self.listener_entries) |entry| {
        if (entry.state.load(.monotonic) == SLOT_USED) count += 1;
    }
    return count;
}

pub fn failureReason(self: anytype) rx_batch_mod.Reason {
    return @enumFromInt(self.last_failure_reason.load(.monotonic));
}

fn recordFailureReasonLocked(self: anytype, reason: rx_batch_mod.Reason) void {
    if (reason != .none) self.last_failure_reason.store(@intFromEnum(reason), .monotonic);
}

fn recordFailureLocked(self: anytype, err: RouteRejectReason) void {
    const reason: rx_batch_mod.Reason = switch (err) {
        error.FlowTableFull, error.ListenerTableFull, error.TooManyListeners => .allocation_failed,
        error.StaleGeneration => .stale_generation,
        error.RuntimeUnavailable => .runtime_unavailable,
        error.InvalidProtocol, error.AddressInUse => .descriptor_invalid,
        error.InvalidCapacity, error.ListenerNotFound => .runtime_unavailable,
    };
    recordFailureReasonLocked(self, reason);
}

const FastLookup = union(enum) { hit: AppRuntimeHandle, miss, retry };

fn lookupEstablishedFast(self: anytype, key: FlowKey, now_ns: u64) FastLookup {
    const hash = flowHash(key);
    const shard = if (self.shards.len == 1)
        &@constCast(self).shards[0]
    else
        &@constCast(self).shards[(hash >> 32) % self.shards.len];
    if (shard.flow_entries.len == 0) return .miss;
    const first = hash % shard.flow_entries.len;
    var probes: usize = 0;
    while (probes < shard.flow_entries.len) : (probes += 1) {
        const entry = &shard.flow_entries[(first + probes) % shard.flow_entries.len];
        const s0 = entry.seq.load(.acquire);
        if (s0 & 1 != 0) return .retry;
        const state = entry.state.load(.acquire);
        switch (state) {
            SLOT_EMPTY => return .miss,
            SLOT_TOMBSTONE => {},
            SLOT_USED => if (entry.key.eql(key)) {
                const target = entry.target;
                const route_epoch = entry.route_health_epoch;
                const s1 = entry.seq.load(.acquire);
                if (s1 != s0 or s1 & 1 != 0) return .retry;
                const record = ingress_runtime_table.findRuntimeFast(self, target) orelse return .retry;
                if (!record.fast_healthy.load(.acquire) or
                    record.health_epoch.load(.acquire) != route_epoch)
                    return .retry;
                entry.last_seen_ns.store(now_ns, .release);
                return .{ .hit = target };
            },
            else => return .retry,
        }
    }
    return .miss;
}
