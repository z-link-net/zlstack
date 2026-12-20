//! Flow/Listener/Runtime 分片表：无锁读 + seqlock 写。
//!
//! 从 ingress_router.zig 拆出（按资源/生命周期职责重构）。这里只维护路由表
//! 数据结构与锁内/无锁访问，不承担 RX/TX 编排。

const std = @import("std");
const bootstrap = @import("../core/bootstrap.zig");
const route_types = @import("ingress_route_types.zig");
const FlowKey = route_types.FlowKey;
const ListenerKey = route_types.ListenerKey;
const RouteRejectReason = route_types.RouteRejectReason;
const AppRuntimeHandle = route_types.AppRuntimeHandle;
const Mutex = @import("../../ipc/uds/app.zig").Mutex;
const rx_batch_mod = @import("rx_batch.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const flow_hash = @import("ingress_flow_hash.zig");
const zeroFlowKey = flow_hash.zeroFlowKey;
const flowHash = flow_hash.flowHash;
const SLOT_EMPTY = route_types.SLOT_EMPTY;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;
const DEFAULT_LISTENER_CAPACITY: usize = 1024;

pub const FlowEntry = struct {
    state: std.atomic.Value(u8) = std.atomic.Value(u8).init(SLOT_EMPTY),
    key: FlowKey = zeroFlowKey(),
    target: AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    /// 原子存活时间戳：快路径无需
    /// Router 互斥锁即可刷新，而 expireIdle 在锁内读取。
    last_seen_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 保护 key+target 的 seqlock 序列。写者先将其递增为奇数，
    /// 变更后再递增为偶数；无锁读者若读到撕裂值则重试或
    /// 回退到互斥锁。这使已建立流的快路径在并发
    /// 墓碑/重装下无需每包加锁也安全。
    seq: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    route_health_epoch: u64 = 0,
};

pub const MAX_REUSEPORT_TARGETS: usize = 16;

pub const ListenerEntry = struct {
    state: std.atomic.Value(u8) = std.atomic.Value(u8).init(SLOT_EMPTY),
    key: ListenerKey = .{ .port = 0, .protocol = 0 },
    targets: [MAX_REUSEPORT_TARGETS]AppRuntimeHandle = [_]AppRuntimeHandle{.{ .slot = 0, .generation = 0 }} ** MAX_REUSEPORT_TARGETS,
    targets_count: u16 = 0,
    exclusive: bool = false,
    seq: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
};

pub const RuntimeRecord = struct {
    used: bool = false,
    handle: AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    healthy: bool = false,
    fast_healthy: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    health_epoch: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    pressure: u32 = 0,
};

pub const FlowShard = struct {
    lock: Mutex = .{},
    flow_entries: []FlowEntry,
    flow_count: usize = 0,
    flow_expire_cursor: usize = 0,

    pub fn findFlowLocked(self: *FlowShard, key: FlowKey) ?*FlowEntry {
        if (self.flow_entries.len == 0) return null;
        var index = flowHash(key) % self.flow_entries.len;
        var probes: usize = 0;
        while (probes < self.flow_entries.len) : (probes += 1) {
            const entry = &self.flow_entries[index];
            switch (entry.state.load(.monotonic)) {
                SLOT_EMPTY => return null,
                SLOT_TOMBSTONE => {},
                SLOT_USED => if (entry.key.eql(key)) return entry,
                else => {
                    std.log.warn("ingress_router: corrupt flow slot state in findFlowLocked", .{});
                    return null;
                },
            }
            index = (index + 1) % self.flow_entries.len;
        }
        return null;
    }

    pub fn publishFlowLocked(self: *FlowShard, router: anytype, key: FlowKey, target: AppRuntimeHandle, now_ns: u64) !void {
        if (self.flow_entries.len == 0) return error.FlowTableFull;
        const cfg = router.cfg orelse bootstrap.config();
        var index = flowHash(key) % self.flow_entries.len;
        var probes: usize = 0;
        var first_tombstone: ?usize = null;
        while (probes < self.flow_entries.len) : (probes += 1) {
            const entry = &self.flow_entries[index];
            switch (entry.state.load(.monotonic)) {
                SLOT_USED => {
                    if (entry.key.eql(key)) {
                        if (!entry.target.same(target)) return error.AddressInUse;
                        entry.last_seen_ns.store(now_ns, .release);
                        return;
                    }
                },
                SLOT_TOMBSTONE => {
                    if (first_tombstone == null) first_tombstone = index;
                },
                SLOT_EMPTY => {
                    var destination = first_tombstone orelse index;
                    if (self.flow_count >= self.flow_entries.len) {
                        const freed = self.expireIdleLocked(
                            now_ns,
                            @as(u64, cfg.ingress_pressure_idle_ms) * std.time.ns_per_ms,
                            cfg.ingress_pressure_expire_budget,
                        );
                        if (freed > 0 and self.flow_entries[destination].state.load(.monotonic) == SLOT_USED) {
                            destination = self.findFirstTombstoneLocked() orelse return error.FlowTableFull;
                        } else if (self.flow_count >= self.flow_entries.len) {
                            return error.FlowTableFull;
                        }
                    }
                    self.installFlowLocked(router, &self.flow_entries[destination], key, target, now_ns);
                    return;
                },
                else => {
                    std.log.warn("ingress_router: corrupt flow slot state in publishFlowLocked", .{});
                    return error.FlowTableFull;
                },
            }
            index = (index + 1) % self.flow_entries.len;
        }
        if (first_tombstone == null and self.flow_count >= self.flow_entries.len) {
            _ = self.expireIdleLocked(
                now_ns,
                @as(u64, cfg.ingress_pressure_idle_ms) * std.time.ns_per_ms,
                cfg.ingress_pressure_expire_budget,
            );
            first_tombstone = self.findFirstTombstoneLocked();
        }
        if (first_tombstone) |destination| {
            if (self.flow_count >= self.flow_entries.len) return error.FlowTableFull;
            self.installFlowLocked(router, &self.flow_entries[destination], key, target, now_ns);
            return;
        }
        return error.FlowTableFull;
    }

    pub fn installFlowLocked(self: *FlowShard, router: anytype, entry: *FlowEntry, key: FlowKey, target: AppRuntimeHandle, now_ns: u64) void {
        std.debug.assert(entry.state.load(.monotonic) == SLOT_EMPTY or entry.state.load(.monotonic) == SLOT_TOMBSTONE);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.key = key;
        entry.target = target;
        entry.route_health_epoch = router.runtimeHealthEpochLocked(target);
        entry.last_seen_ns.store(now_ns, .release);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.state.store(SLOT_USED, .release);
        self.flow_count += 1;
    }

    pub fn replaceFlowLocked(self: *FlowShard, router: anytype, entry: *FlowEntry, target: AppRuntimeHandle, now_ns: u64) void {
        _ = self;
        std.debug.assert(entry.state.load(.monotonic) == SLOT_USED);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.target = target;
        entry.route_health_epoch = router.runtimeHealthEpochLocked(target);
        entry.last_seen_ns.store(now_ns, .release);
        _ = entry.seq.fetchAdd(1, .acq_rel);
    }

    pub fn markFlowTombstoneLocked(self: *FlowShard, entry: *FlowEntry) void {
        std.debug.assert(entry.state.load(.monotonic) == SLOT_USED);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.state.store(SLOT_TOMBSTONE, .release);
        entry.key = zeroFlowKey();
        entry.target = .{ .slot = 0, .generation = 0 };
        entry.route_health_epoch = 0;
        entry.last_seen_ns.store(0, .release);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        self.flow_count -= 1;
    }

    pub fn findFirstTombstoneLocked(self: *FlowShard) ?usize {
        if (self.flow_entries.len == 0) return null;
        var scanned: usize = 0;
        const scan_limit = @min(self.flow_entries.len, 256);
        while (scanned < scan_limit) : (scanned += 1) {
            const index = self.flow_expire_cursor;
            self.flow_expire_cursor = (index + 1) % self.flow_entries.len;
            if (self.flow_entries[index].state.load(.monotonic) == SLOT_TOMBSTONE) return index;
        }
        return null;
    }

    pub fn expireIdleLocked(self: *FlowShard, now_ns: u64, idle_ns: u64, budget: usize) usize {
        if (budget == 0 or self.flow_entries.len == 0) return 0;
        const scan_limit = @min(budget, self.flow_entries.len);
        var expired: usize = 0;
        var scanned: usize = 0;
        while (scanned < scan_limit) : (scanned += 1) {
            const index = self.flow_expire_cursor;
            self.flow_expire_cursor = (index + 1) % self.flow_entries.len;
            const entry = &self.flow_entries[index];
            if (entry.state.load(.monotonic) != SLOT_USED) continue;
            const ls = entry.last_seen_ns.load(.acquire);
            if (now_ns >= ls and now_ns - ls >= idle_ns) {
                self.markFlowTombstoneLocked(entry);
                expired += 1;
            }
        }
        return expired;
    }
};
