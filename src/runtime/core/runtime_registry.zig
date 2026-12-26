//! Runtime 所有权与放置 registry。
//! 该迁移边界目前不拥有 Engine 或 AF_XDP 环。
const std = @import("std");
const object_identity = @import("object_identity.zig");
const cache_line = @import("../../shared/cache_line.zig");

pub const RuntimeError = error{
    InvalidCapacity,
    RuntimeTableFull,
    InvalidRuntime,
    RuntimeNotReady,
    QueueAlreadyBound,
    NoRuntimes,
    RuntimeAlreadyRunning,
    PressureAwareDisabled,
    RuntimeRecoveryFailed,
};

pub const RuntimeState = enum { registered, running, stopping, stopped };

pub const PressureAwareReason = enum {
    ready,
    production_disabled,
    disabled_by_config,
    no_queue_bound_runtime,
    runtime_not_running,
    descriptor_lease_unready,
    completion_reclaim_unready,
    crash_recovery_unready,
    runtime_context_unready,
    app_runtime_io_unready,
    health_window_disabled,
    health_window_not_established,
    heartbeat_stale,
    progress_stale,
};

pub const PressureAwareHealth = struct {
    healthy: bool,
    reason: PressureAwareReason,
};

pub const RuntimeEntry = struct {
    runtime_id: u16,
    queue_id: ?u32 = null,
    state: RuntimeState = .registered,
    pressure: u32 = 0,
    active_flows: u32 = 0,
    generation: u32 = 1,
    last_heartbeat_ns: u64 = 0,
    last_progress_ns: u64 = 0,
    healthy_since_ns: u64 = 0,
    /// 仅在 Queue Owner 与 RuntimeContext 交接端点初始化之后
    /// 发布。压力感知放置不得仅从 RuntimeState
    /// 推断这些能力。
    descriptor_lease_ready: bool = false,
    completion_reclaim_ready: bool = false,
    crash_recovery_ready: bool = false,
    /// 当 RuntimeContext 链接后，状态迁移同步写入其 ExecHot 热行镜像。
    state_mirror: ?*std.atomic.Value(u8) = null,

    pub fn identity(self: *const RuntimeEntry) object_identity.ObjectIdentity {
        return .{
            .domain = .app_runtime,
            .slot = self.runtime_id,
            .generation = self.generation,
        };
    }
};

inline fn publishState(entry: *RuntimeEntry, new_state: RuntimeState) void {
    entry.state = new_state;
    if (entry.state_mirror) |mirror| mirror.store(@intFromEnum(new_state), .release);
}

pub const RuntimeRegistry = struct {
    const max_flow_entries = 4096;
    const FlowEntry = struct { hash: u64 = 0, runtime_id: u16 = 0, generation: u32 = 0, used: bool = false };
    /// 每个条目独占 cache line：Queue Owner 每轮写 heartbeat/progress，
    /// 相邻条目共享缓存行会造成跨核 false sharing（profile 中
    /// runningRuntimeEntry 的 entry.state 读取占 waitOn ~8% 采样）。
    const EntrySlot = struct {
        entry: RuntimeEntry align(cache_line.CACHE_LINE_SIZE),
        _pad: [cache_line.CACHE_LINE_SIZE]u8 = undefined,
    };
    allocator: std.mem.Allocator,
    entries: []EntrySlot,
    count: usize = 0,
    flows: [max_flow_entries]FlowEntry = [_]FlowEntry{.{}} ** max_flow_entries,

    pub fn init(allocator: std.mem.Allocator, capacity: usize) RuntimeError!RuntimeRegistry {
        if (capacity == 0) return error.InvalidCapacity;
        const entries = allocator.alloc(EntrySlot, capacity) catch return error.InvalidCapacity;
        return .{ .allocator = allocator, .entries = entries };
    }

    pub fn deinit(self: *RuntimeRegistry) void {
        self.allocator.free(self.entries);
        self.* = undefined;
    }

    pub fn register(self: *RuntimeRegistry, runtime_id: u16) RuntimeError!*RuntimeEntry {
        if (self.get(runtime_id) != null) return error.InvalidRuntime;
        if (self.count == self.entries.len) return error.RuntimeTableFull;
        const now_ns = monotonicNowNs();
        self.entries[self.count].entry = .{
            .runtime_id = runtime_id,
            .last_heartbeat_ns = now_ns,
            .last_progress_ns = now_ns,
        };
        self.count += 1;
        return &self.entries[self.count - 1].entry;
    }

    pub fn start(self: *RuntimeRegistry, runtime_id: u16) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state == .running) return error.RuntimeAlreadyRunning;
        if (entry.state == .stopping or entry.state == .stopped) return error.RuntimeNotReady;
        publishState(entry, .running);
        entry.generation = nextGeneration(entry.generation);
        const now_ns = monotonicNowNs();
        entry.last_heartbeat_ns = now_ns;
        entry.last_progress_ns = now_ns;
        entry.healthy_since_ns = now_ns;
    }

    /// 使失败 Runtime 的所有亲和决策失效。Queue
    /// Owner 仍负责物理环/UMEM 恢复；该方法
    /// 只阻止新工作保留陈旧的 Runtime 亲和。
    pub fn crash(self: *RuntimeRegistry, runtime_id: u16) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state != .running) return error.RuntimeNotReady;
        publishState(entry, .stopping);
        entry.active_flows = 0;
        entry.generation = nextGeneration(entry.generation);
        for (&self.flows) |*flow| {
            if (flow.used and flow.runtime_id == runtime_id) flow.used = false;
        }
        publishState(entry, .stopped);
    }

    /// 重启是显式的恢复边界。新代次会在 Runtime
    /// 能接收新流亲和之前发布。
    pub fn restart(self: *RuntimeRegistry, runtime_id: u16) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state != .stopped) return error.RuntimeNotReady;
        publishState(entry, .registered);
        entry.pressure = 0;
        entry.active_flows = 0;
        entry.generation = nextGeneration(entry.generation);
        const now_ns = monotonicNowNs();
        entry.last_heartbeat_ns = now_ns;
        entry.last_progress_ns = now_ns;
        entry.healthy_since_ns = now_ns;
        publishState(entry, .running);
    }

    pub fn stop(self: *RuntimeRegistry, runtime_id: u16) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state != .running) return error.RuntimeNotReady;
        publishState(entry, .stopping);
        entry.active_flows = 0;
        publishState(entry, .stopped);
        entry.generation = nextGeneration(entry.generation);
    }

    pub fn bindQueue(self: *RuntimeRegistry, runtime_id: u16, queue_id: u32) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        // 多个逻辑 AppRuntime 可能共享一个物理 QueueOwner。
        // QueueOwner 本身在别处分配；该 registry 只记录
        // 每个 AppRuntime 的当前位置，且绝不把队列身份当作
        // 所有权证明。
        entry.queue_id = queue_id;
    }

    pub fn setPressure(self: *RuntimeRegistry, runtime_id: u16, pressure: u32) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state == .stopping or entry.state == .stopped) return error.RuntimeNotReady;
        entry.pressure = pressure;
    }

    pub fn touchHeartbeat(self: *RuntimeRegistry, runtime_id: u16, now_ns: u64) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state != .running) return error.RuntimeNotReady;
        entry.last_heartbeat_ns = now_ns;
    }

    pub fn noteProgress(self: *RuntimeRegistry, runtime_id: u16, now_ns: u64) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state != .running) return error.RuntimeNotReady;
        entry.last_progress_ns = now_ns;
    }

    pub fn publishCapabilities(
        self: *RuntimeRegistry,
        runtime_id: u16,
        descriptor_lease_ready: bool,
        completion_reclaim_ready: bool,
        crash_recovery_ready: bool,
    ) RuntimeError!void {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        entry.descriptor_lease_ready = descriptor_lease_ready;
        entry.completion_reclaim_ready = completion_reclaim_ready;
        entry.crash_recovery_ready = crash_recovery_ready;
    }

    /// 除非每个可能被选中的 Runtime 都是具备全部租约生命周期
    /// 保证的存活且绑定队列的交接端点，否则失败关闭。
    pub fn pressureAwareHealth(self: *const RuntimeRegistry) PressureAwareHealth {
        if (self.count == 0) return .{ .healthy = false, .reason = .no_queue_bound_runtime };
        var queue_runtime_count: usize = 0;
        for (self.entries[0..self.count]) |slot| {
            const entry = slot.entry;
            if (entry.queue_id == null) continue;
            queue_runtime_count += 1;
            if (entry.state != .running) return .{ .healthy = false, .reason = .runtime_not_running };
            if (!entry.descriptor_lease_ready) return .{ .healthy = false, .reason = .descriptor_lease_unready };
            if (!entry.completion_reclaim_ready) return .{ .healthy = false, .reason = .completion_reclaim_unready };
            if (!entry.crash_recovery_ready) return .{ .healthy = false, .reason = .crash_recovery_unready };
        }
        return .{
            .healthy = queue_runtime_count != 0,
            .reason = if (queue_runtime_count != 0) .health_window_not_established else .no_queue_bound_runtime,
        };
    }

    pub fn pressureAwareHealthy(self: *const RuntimeRegistry) bool {
        return self.pressureAwareHealth().healthy;
    }

    /// 仅发布能力不足以用于生产放置。
    /// 要求每个可能接收新流的 Queue 绑定 Runtime 都具备
    /// 连续健康窗口和新鲜的心跳/进展。
    pub fn pressureAwareHealthyAt(self: *const RuntimeRegistry, now_ns: u64, window_ns: u64) bool {
        return self.pressureAwareHealthAt(now_ns, window_ns).healthy;
    }

    pub fn pressureAwareHealthAt(self: *const RuntimeRegistry, now_ns: u64, window_ns: u64) PressureAwareHealth {
        if (window_ns == 0) return .{ .healthy = false, .reason = .health_window_disabled };
        const capability = self.pressureAwareHealth();
        if (!capability.healthy) return capability;
        for (self.entries[0..self.count]) |slot| {
            const entry = slot.entry;
            if (entry.queue_id == null) continue;
            if (entry.healthy_since_ns == 0 or now_ns < entry.healthy_since_ns or
                now_ns - entry.healthy_since_ns < window_ns)
                return .{ .healthy = false, .reason = .health_window_not_established };
            if (now_ns < entry.last_heartbeat_ns or now_ns - entry.last_heartbeat_ns > window_ns)
                return .{ .healthy = false, .reason = .heartbeat_stale };
            if (now_ns < entry.last_progress_ns or now_ns - entry.last_progress_ns > window_ns)
                return .{ .healthy = false, .reason = .progress_stale };
        }
        return .{ .healthy = true, .reason = .ready };
    }

    pub fn isStale(self: *RuntimeRegistry, runtime_id: u16, now_ns: u64, timeout_ns: u64) RuntimeError!bool {
        const entry = self.get(runtime_id) orelse return error.InvalidRuntime;
        if (entry.state != .running) return false;
        const last_seen_ns = @max(entry.last_heartbeat_ns, entry.last_progress_ns);
        return now_ns >= last_seen_ns and now_ns - last_seen_ns > timeout_ns;
    }

    /// 收集心跳与进展均已超时的运行中 Runtime。
    /// 这是只读扫描；恢复仍是显式操作。
    pub fn collectStale(self: *RuntimeRegistry, now_ns: u64, timeout_ns: u64, out: []u16) usize {
        var collected: usize = 0;
        for (self.entries[0..self.count]) |slot| {
            const entry = slot.entry;
            if (collected == out.len) break;
            if (entry.state != .running) continue;
            const last_seen_ns = @max(entry.last_heartbeat_ns, entry.last_progress_ns);
            if (now_ns >= last_seen_ns and now_ns - last_seen_ns > timeout_ns) {
                out[collected] = entry.runtime_id;
                collected += 1;
            }
        }
        return collected;
    }

    /// 为流选择一个 Runtime。现有流始终保留其 Runtime。
    /// 仅在首次观察到流时才参考压力。
    pub fn chooseFlow(self: *RuntimeRegistry, flow_hash: u64) RuntimeError!u16 {
        var idx = @as(usize, @intCast(flow_hash % max_flow_entries));
        var probes: usize = 0;
        while (probes < max_flow_entries) : (probes += 1) {
            const flow = &self.flows[idx];
            if (flow.used) {
                if (flow.hash == flow_hash) {
                    const entry = self.get(flow.runtime_id);
                    if (entry) |runtime| {
                        if (runtime.state == .running and runtime.generation == flow.generation)
                            return flow.runtime_id;
                    }
                    flow.used = false;
                }
            } else {
                // 保持 registry 的独立亲和契约可供
                // 单元测试和非 Queue 消费者使用。生产压力
                // 路由使用 chooseNewFlow()，它要求 Runtime
                // 通过下面的健康门闸绑定 Queue。
                const runtime_id = try self.chooseLowestPressure(false);
                flow.* = .{ .hash = flow_hash, .runtime_id = runtime_id, .generation = self.get(runtime_id).?.generation, .used = true };
                return runtime_id;
            }
            idx = (idx + 1) % max_flow_entries;
        }
        return error.RuntimeTableFull;
    }

    pub fn chooseNewFlow(self: *RuntimeRegistry, flow_hash: u64) RuntimeError!u16 {
        var idx = @as(usize, @intCast(flow_hash % max_flow_entries));
        var probes: usize = 0;
        while (probes < max_flow_entries) : (probes += 1) {
            const flow = &self.flows[idx];
            if (flow.used) {
                if (flow.hash == flow_hash) {
                    const entry = self.get(flow.runtime_id);
                    if (entry) |runtime| {
                        if (runtime.state == .running and runtime.generation == flow.generation)
                            return flow.runtime_id;
                    }
                    flow.used = false;
                }
            } else {
                const runtime_id = try self.chooseLowestPressure(true);
                flow.* = .{ .hash = flow_hash, .runtime_id = runtime_id, .generation = self.get(runtime_id).?.generation, .used = true };
                return runtime_id;
            }
            idx = (idx + 1) % max_flow_entries;
        }
        return error.RuntimeTableFull;
    }

    fn chooseLowestPressure(self: *RuntimeRegistry, require_queue: bool) RuntimeError!u16 {
        if (self.count == 0) return error.NoRuntimes;
        var selected: ?*RuntimeEntry = null;
        for (self.entries[0..self.count]) |*slot| {
            const entry = &slot.entry;
            if (entry.state != .running) continue;
            if (require_queue and entry.queue_id == null) continue;
            if (selected == null or entry.pressure < selected.?.pressure or
                (entry.pressure == selected.?.pressure and entry.runtime_id < selected.?.runtime_id))
                selected = entry;
        }
        const result = selected orelse return error.NoRuntimes;
        result.active_flows +%= 1;
        return result.runtime_id;
    }

    pub fn validateIdentity(self: *RuntimeRegistry, candidate: object_identity.ObjectIdentity) !*RuntimeEntry {
        if (candidate.domain != .app_runtime) return error.WrongDomain;
        if (candidate.slot > std.math.maxInt(u16)) return error.SlotMismatch;
        const entry = self.get(@intCast(candidate.slot)) orelse return error.InvalidRuntime;
        try candidate.validate(.app_runtime, entry.runtime_id, entry.generation);
        return entry;
    }

    pub fn get(self: *RuntimeRegistry, runtime_id: u16) ?*RuntimeEntry {
        for (self.entries[0..self.count]) |*slot| {
            if (slot.entry.runtime_id == runtime_id) return &slot.entry;
        }
        return null;
    }
};

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

fn nextGeneration(generation: u32) u32 {
    const next = generation +% 1;
    return if (next == 0) 1 else next;
}

test "runtime_registry: runtime registry binds queues and selects ready runtime by pressure" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(10);
    _ = try registry.register(11);
    try registry.bindQueue(10, 3);
    try registry.bindQueue(11, 4);
    try registry.start(10);
    try registry.start(11);
    try registry.publishCapabilities(10, true, true, true);
    try registry.publishCapabilities(11, true, true, true);
    try registry.setPressure(10, 8);
    try registry.setPressure(11, 2);
    try std.testing.expectEqual(@as(u16, 11), try registry.chooseNewFlow(42));
}

test "runtime_registry: runtime registry requires a continuous healthy window for pressure placement" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    _ = try registry.register(12);
    try registry.bindQueue(12, 2);
    try registry.start(12);
    try registry.publishCapabilities(12, true, true, true);
    const entry = registry.get(12).?.*;
    try std.testing.expect(!registry.pressureAwareHealthyAt(entry.healthy_since_ns, 1));
    try std.testing.expect(registry.pressureAwareHealthyAt(entry.healthy_since_ns + 1, 1));
    try std.testing.expect(!registry.pressureAwareHealthyAt(entry.healthy_since_ns + 1, 0));
    try registry.touchHeartbeat(12, entry.healthy_since_ns + 1);
    try registry.noteProgress(12, entry.healthy_since_ns + 1);
    try std.testing.expect(!registry.pressureAwareHealthyAt(entry.healthy_since_ns + 3, 1));
}

test "runtime_registry: runtime registry reports stale reason and re-enables after both signals recover" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    _ = try registry.register(13);
    try registry.bindQueue(13, 3);
    try registry.start(13);
    try registry.publishCapabilities(13, true, true, true);
    const entry = registry.get(13).?;
    entry.healthy_since_ns = 1_000;
    entry.last_heartbeat_ns = 1_000;
    entry.last_progress_ns = 1_000;

    try std.testing.expectEqual(PressureAwareReason.health_window_not_established, registry.pressureAwareHealthAt(1_050, 100).reason);
    try std.testing.expectEqual(PressureAwareReason.heartbeat_stale, registry.pressureAwareHealthAt(1_101, 100).reason);

    try registry.touchHeartbeat(13, 1_101);
    try registry.noteProgress(13, 1_101);
    const restored = registry.pressureAwareHealthAt(1_101, 100);
    try std.testing.expect(restored.healthy);
    try std.testing.expectEqual(PressureAwareReason.ready, restored.reason);
}

test "runtime_registry: runtime registry allows multiple logical runtimes on one physical queue" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(1);
    _ = try registry.register(2);
    try registry.bindQueue(1, 7);
    try registry.bindQueue(2, 7);
    try std.testing.expectEqual(@as(?u32, 7), registry.get(1).?.queue_id);
    try std.testing.expectEqual(@as(?u32, 7), registry.get(2).?.queue_id);
    try registry.start(1);
    try registry.stop(1);
    try std.testing.expectError(error.RuntimeNotReady, registry.setPressure(1, 99));
    try std.testing.expectError(error.NoRuntimes, registry.chooseFlow(1));
}

test "runtime_registry: runtime registry preserves existing flow runtime after pressure changes" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(20);
    _ = try registry.register(21);
    try registry.start(20);
    try registry.start(21);
    try registry.setPressure(20, 1);
    try registry.setPressure(21, 9);
    const first = try registry.chooseFlow(77);
    try registry.setPressure(20, 99);
    try registry.setPressure(21, 0);
    try std.testing.expectEqual(first, try registry.chooseFlow(77));
    try std.testing.expectEqual(@as(u32, 1), registry.get(first).?.active_flows);
}

test "runtime_registry: runtime registry crash invalidates affinity and restart publishes generation" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(30);
    _ = try registry.register(31);
    try registry.start(30);
    try registry.start(31);
    const first_generation = registry.get(30).?.generation;
    try std.testing.expectEqual(@as(u16, 30), try registry.chooseFlow(900));
    try registry.crash(30);
    try std.testing.expectEqual(@as(u16, 31), try registry.chooseFlow(900));
    try registry.restart(30);
    try std.testing.expect(registry.get(30).?.generation != first_generation);
    // 恢复的流在 Runtime 30 宕机期间已安全迁移到 Runtime 31；
    // 重启不会再迁移现有流。
    try std.testing.expectEqual(@as(u16, 31), try registry.chooseFlow(900));
    try std.testing.expectEqual(@as(u16, 30), try registry.chooseFlow(901));
}

test "runtime_registry: runtime registry heartbeat progress stale and restart semantics" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    _ = try registry.register(40);
    const registered = registry.get(40).?.*;
    try std.testing.expect(registered.last_heartbeat_ns != 0);
    try std.testing.expectEqual(registered.last_heartbeat_ns, registered.last_progress_ns);

    try registry.start(40);
    const running_generation = registry.get(40).?.generation;
    try registry.touchHeartbeat(40, 100);
    try registry.noteProgress(40, 120);
    try std.testing.expect(!try registry.isStale(40, 220, 100));
    try std.testing.expect(try registry.isStale(40, 221, 100));

    try registry.stop(40);
    try std.testing.expect(!try registry.isStale(40, 1_000_000, 0));
    try std.testing.expectError(error.RuntimeNotReady, registry.touchHeartbeat(40, 1_000_000));

    try registry.restart(40);
    const restarted = registry.get(40).?.*;
    try std.testing.expect(restarted.generation != running_generation);
    try std.testing.expect(restarted.last_heartbeat_ns != 100);
    try std.testing.expect(restarted.last_progress_ns != 120);
    try std.testing.expect(!try registry.isStale(40, restarted.last_heartbeat_ns, 0));
}

test "runtime_registry: runtime registry collects multiple stale runtimes and excludes stopped" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 3);
    defer registry.deinit();
    _ = try registry.register(50);
    _ = try registry.register(51);
    _ = try registry.register(52);
    try registry.start(50);
    try registry.start(51);
    try registry.start(52);
    try registry.touchHeartbeat(50, 100);
    try registry.noteProgress(50, 100);
    try registry.touchHeartbeat(51, 100);
    try registry.noteProgress(51, 100);
    try registry.touchHeartbeat(52, 100);
    try registry.noteProgress(52, 100);
    try registry.stop(51);

    var out: [3]u16 = undefined;
    const count = registry.collectStale(201, 100, &out);
    try std.testing.expectEqual(@as(usize, 2), count);
    try std.testing.expectEqual(@as(u16, 50), out[0]);
    try std.testing.expectEqual(@as(u16, 52), out[1]);
    try std.testing.expectEqual(RuntimeState.running, registry.get(50).?.state);
    try std.testing.expectEqual(RuntimeState.stopped, registry.get(51).?.state);
}

test "runtime_registry: runtime registry collect stale truncates output without changing state" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 3);
    defer registry.deinit();
    _ = try registry.register(60);
    _ = try registry.register(61);
    _ = try registry.register(62);
    try registry.start(60);
    try registry.start(61);
    try registry.start(62);
    try registry.touchHeartbeat(60, 100);
    try registry.noteProgress(60, 100);
    try registry.touchHeartbeat(61, 100);
    try registry.noteProgress(61, 100);
    try registry.touchHeartbeat(62, 100);
    try registry.noteProgress(62, 100);

    var out: [1]u16 = undefined;
    const generation_before = registry.get(60).?.generation;
    try std.testing.expectEqual(@as(usize, 1), registry.collectStale(201, 100, &out));
    try std.testing.expectEqual(@as(u16, 60), out[0]);
    try std.testing.expectEqual(generation_before, registry.get(60).?.generation);
    try std.testing.expectEqual(RuntimeState.running, registry.get(60).?.state);
    var empty: [0]u16 = .{};
    try std.testing.expectEqual(@as(usize, 0), registry.collectStale(201, 100, &empty));
}

test "runtime_registry: runtime registry collect stale excludes runtimes after heartbeat or progress update" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    _ = try registry.register(70);
    _ = try registry.register(71);
    try registry.start(70);
    try registry.start(71);
    try registry.touchHeartbeat(70, 100);
    try registry.noteProgress(70, 100);
    try registry.touchHeartbeat(71, 100);
    try registry.noteProgress(71, 100);
    try registry.touchHeartbeat(70, 250);
    try registry.noteProgress(71, 250);

    var out: [2]u16 = undefined;
    try std.testing.expectEqual(@as(usize, 0), registry.collectStale(301, 100, &out));
    try std.testing.expect(!try registry.isStale(70, 301, 100));
    try std.testing.expect(!try registry.isStale(71, 301, 100));
}

test "runtime_registry: runtime registry never publishes zero generation after wraparound" {
    var registry = try RuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    const entry = try registry.register(80);
    entry.generation = std.math.maxInt(u32);

    try registry.start(80);
    try std.testing.expectEqual(@as(u32, 1), registry.get(80).?.generation);
    try std.testing.expectEqual(@as(u16, 80), try registry.chooseFlow(0x80));

    try registry.stop(80);
    try std.testing.expectEqual(@as(u32, 2), registry.get(80).?.generation);
    try registry.restart(80);
    try std.testing.expectEqual(@as(u32, 3), registry.get(80).?.generation);
}
