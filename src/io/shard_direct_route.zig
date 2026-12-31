//! P2 路由快照预实现：有界快照池 + epoch + 读者引用与安全延迟回收。
//! 未接入注册/生产数据路径；用于验证 D2.2/D2.7 的路由与代际语义。

const std = @import("std");

pub const RouteKind = enum(u8) {
    app_tx_submit,
    app_result_release,
    rx_envelope,
    tx_ready,
    dma_return,
};

pub const RouteKey = struct {
    app_id: u16 = 0,
    runtime_generation: u64 = 0,
    worker_index: u16 = 0,
    shard_index: u8 = 0,
    io_queue_id: u8 = 0,
    kind: RouteKind = .app_tx_submit,
};

pub const RouteEntry = struct {
    key: RouteKey,
    endpoint: u32,
};

pub const RouteError = error{
    TooManyRoutes,
    SnapshotPoolExhausted,
    NotFound,
    StaleGeneration,
};

pub const MAX_ROUTES: usize = 32;
pub const SNAPSHOT_SLOTS: usize = 4;

const Snapshot = struct {
    entries: [MAX_ROUTES]RouteEntry = undefined,
    len: usize = 0,
    epoch: u64 = 0,
    refs: std.atomic.Value(u32) = .init(0),
};

pub const LaneAllocator = struct {
    used: std.atomic.Value(u64) = .init(0),

    const Self = @This();

    pub const Error = error{ LaneExhausted, InvalidLane };

    pub fn allocate(self: *Self) Error!u32 {
        var used = self.used.load(.monotonic);
        while (true) {
            if (used == std.math.maxInt(u64)) return error.LaneExhausted;
            const lane: u32 = @intCast(@ctz(~used));
            const bit = @as(u64, 1) << @intCast(lane);
            if (self.used.cmpxchgWeak(used, used | bit, .acq_rel, .monotonic)) |actual| {
                used = actual;
                continue;
            }
            return lane;
        }
    }

    pub fn release(self: *Self, lane: u32) Error!void {
        if (lane >= 64) return error.InvalidLane;
        const bit = @as(u64, 1) << @intCast(lane);
        var used = self.used.load(.monotonic);
        while (true) {
            if ((used & bit) == 0) return error.InvalidLane;
            if (self.used.cmpxchgWeak(used, used & ~bit, .acq_rel, .monotonic)) |actual| {
                used = actual;
                continue;
            }
            return;
        }
    }

    pub fn allocatedCount(self: *const Self) usize {
        return @popCount(self.used.load(.acquire));
    }
};

pub const RouteStore = struct {
    mutex: std.atomic.Mutex = .unlocked,
    snapshots: [SNAPSHOT_SLOTS]Snapshot = [_]Snapshot{.{}} ** SNAPSHOT_SLOTS,
    current: usize = 0,
    next_epoch: u64 = 1,
    published_epoch: std.atomic.Value(u64) = .init(0),

    const Self = @This();

    pub const Reader = struct {
        store: *Self,
        slot: usize,

        pub fn epoch(self: *const Reader) u64 {
            return self.store.snapshots[self.slot].epoch;
        }

        pub fn lookup(self: *const Reader, key: RouteKey) RouteError!u32 {
            const snapshot = &self.store.snapshots[self.slot];
            for (snapshot.entries[0..snapshot.len]) |entry| {
                if (!sameRoute(entry.key, key)) continue;
                if (entry.key.runtime_generation != key.runtime_generation) return error.StaleGeneration;
                return entry.endpoint;
            }
            return error.NotFound;
        }

        pub fn release(self: *Reader) void {
            _ = self.store.snapshots[self.slot].refs.fetchSub(1, .acq_rel);
        }
    };

    pub fn acquire(self: *Self) Reader {
        self.lock();
        defer self.mutex.unlock();
        const slot = self.current;
        _ = self.snapshots[slot].refs.fetchAdd(1, .acq_rel);
        return .{ .store = self, .slot = slot };
    }

    pub fn currentEpoch(self: *const Self) u64 {
        return self.published_epoch.load(.acquire);
    }

    /// 发布新快照并切换 epoch。旧快照只读保留到所有读者 release；释放后的槽位才可复用。
    /// 全部非 current 槽位仍被慢读者持有时返回 SnapshotPoolExhausted，当前快照不变。
    pub fn publish(self: *Self, entries: []const RouteEntry) RouteError!u64 {
        if (entries.len > MAX_ROUTES) return error.TooManyRoutes;
        self.lock();
        defer self.mutex.unlock();
        var target: ?usize = null;
        for (0..SNAPSHOT_SLOTS) |i| {
            if (i == self.current) continue;
            if (self.snapshots[i].refs.load(.acquire) == 0) {
                target = i;
                break;
            }
        }
        const slot_index = target orelse return error.SnapshotPoolExhausted;
        const epoch = self.next_epoch;
        const slot = &self.snapshots[slot_index];
        for (entries, 0..) |entry, i| slot.entries[i] = entry;
        slot.len = entries.len;
        slot.epoch = epoch;
        self.current = slot_index;
        self.next_epoch += 1;
        self.published_epoch.store(epoch, .release);
        return epoch;
    }

    fn lock(self: *Self) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn referencedLanes(self: *Self) u64 {
        self.lock();
        defer self.mutex.unlock();
        var used: u64 = 0;
        for (&self.snapshots, 0..) |*snapshot, index| {
            if (index != self.current and snapshot.refs.load(.acquire) == 0) continue;
            for (snapshot.entries[0..snapshot.len]) |entry| used |= @as(u64, 1) << @intCast(entry.endpoint);
        }
        return used;
    }
};

pub const RegistryError = error{
    TooManyRoutes,
    DuplicateRoute,
    SnapshotPoolExhausted,
    NotFound,
    StaleGeneration,
    LaneExhausted,
    InvalidLane,
};

fn sameRoute(a: RouteKey, b: RouteKey) bool {
    if (a.app_id != b.app_id or a.shard_index != b.shard_index or a.kind != b.kind) return false;
    return switch (a.kind) {
        .app_tx_submit, .app_result_release => a.worker_index == b.worker_index,
        .rx_envelope, .tx_ready, .dma_return => a.io_queue_id == b.io_queue_id,
    };
}

/// 控制面注册事务原型：为 App 路由分配 lane 并发布新快照；失败时回滚与保持旧快照。
/// 由单控制线程串行修改。注销保留旧快照仍可访问的端点，生产接线还需保证在途工作排空。
pub const RouteRegistry = struct {
    /// UDS worker 可能并发执行注册和注销。快照有自己的读者锁，
    /// 此锁保护控制面 entries、allocator 和 retired_lanes 的事务状态。
    mutex: std.atomic.Mutex = .unlocked,
    store: RouteStore = .{},
    allocator: LaneAllocator = .{},
    entries: [MAX_ROUTES]RouteEntry = undefined,
    len: usize = 0,
    retired_lanes: u64 = 0,

    const Self = @This();

    pub fn registerApp(self: *Self, specs: []const RouteKey) RegistryError!u64 {
        self.lock();
        defer self.mutex.unlock();
        if (specs.len == 0) return error.TooManyRoutes;
        if (self.len + specs.len > MAX_ROUTES) return error.TooManyRoutes;
        for (specs, 0..) |key, index| {
            for (self.entries[0..self.len]) |existing| {
                if (sameRoute(existing.key, key)) return error.DuplicateRoute;
            }
            for (specs[0..index]) |previous| {
                if (sameRoute(previous, key)) return error.DuplicateRoute;
            }
        }
        self.collectRetiredLanesLocked();
        var allocated: [MAX_ROUTES]u32 = undefined;
        var alloc_count: usize = 0;
        for (specs) |_| {
            const lane = self.allocator.allocate() catch |err| {
                self.releaseAllocated(allocated[0..alloc_count]);
                return err;
            };
            allocated[alloc_count] = lane;
            alloc_count += 1;
        }
        var next: [MAX_ROUTES]RouteEntry = undefined;
        for (self.entries[0..self.len], 0..) |entry, i| next[i] = entry;
        for (specs, 0..) |key, i| {
            next[self.len + i] = .{ .key = key, .endpoint = allocated[i] };
        }
        const new_len = self.len + specs.len;
        const epoch = self.store.publish(next[0..new_len]) catch |err| {
            self.releaseAllocated(allocated[0..alloc_count]);
            return err;
        };
        for (next[0..new_len], 0..) |entry, i| self.entries[i] = entry;
        self.len = new_len;
        return epoch;
    }

    pub fn unregisterApp(self: *Self, app_id: u16, runtime_generation: u64) RegistryError!u64 {
        self.lock();
        defer self.mutex.unlock();
        var next: [MAX_ROUTES]RouteEntry = undefined;
        var removed_lanes: [MAX_ROUTES]u32 = undefined;
        var removed: usize = 0;
        var kept: usize = 0;
        for (self.entries[0..self.len]) |entry| {
            if (entry.key.app_id == app_id and entry.key.runtime_generation == runtime_generation) {
                removed_lanes[removed] = entry.endpoint;
                removed += 1;
            } else {
                next[kept] = entry;
                kept += 1;
            }
        }
        if (removed == 0) return error.NotFound;
        const epoch = self.store.publish(next[0..kept]) catch |err| {
            return err;
        };
        for (next[0..kept], 0..) |entry, i| self.entries[i] = entry;
        self.len = kept;
        for (removed_lanes[0..removed]) |lane| self.retired_lanes |= @as(u64, 1) << @intCast(lane);
        self.collectRetiredLanesLocked();
        return epoch;
    }

    pub fn acquire(self: *Self) RouteStore.Reader {
        return self.store.acquire();
    }

    pub fn currentEpoch(self: *const Self) u64 {
        return self.store.currentEpoch();
    }

    pub fn collectRetiredLanes(self: *Self) void {
        self.lock();
        defer self.mutex.unlock();
        self.collectRetiredLanesLocked();
    }

    fn collectRetiredLanesLocked(self: *Self) void {
        if (self.retired_lanes == 0) return;
        var reclaimable = self.retired_lanes & ~self.store.referencedLanes();
        self.retired_lanes &= ~reclaimable;
        while (reclaimable != 0) {
            const lane: u32 = @intCast(@ctz(reclaimable));
            self.releaseAllocated(&.{lane});
            reclaimable &= reclaimable - 1;
        }
    }

    fn lock(self: *Self) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn releaseAllocated(self: *Self, lanes: []const u32) void {
        for (lanes) |lane| {
            self.allocator.release(lane) catch continue;
        }
    }
};

test "shard_direct_route: registration rejects ambiguous routes and preserves full generation" {
    var registry = RouteRegistry{};
    const first = RouteKey{ .app_id = 1, .runtime_generation = 1 };
    var next = first;
    next.runtime_generation = 0x1_0000_0001;

    try std.testing.expectError(error.DuplicateRoute, registry.registerApp(&.{ first, first }));
    try std.testing.expectError(error.DuplicateRoute, registry.registerApp(&.{ first, next }));
    try std.testing.expectEqual(@as(u64, 0), registry.currentEpoch());
    try std.testing.expectEqual(@as(usize, 0), registry.allocator.allocatedCount());
    _ = try registry.registerApp(&.{first});
    try std.testing.expectError(error.DuplicateRoute, registry.registerApp(&.{next}));
    try std.testing.expectEqual(@as(u64, 1), registry.currentEpoch());
    try std.testing.expectEqual(@as(usize, 1), registry.allocator.allocatedCount());
    _ = try registry.unregisterApp(first.app_id, first.runtime_generation);
    _ = try registry.registerApp(&.{next});
    var reader = registry.acquire();
    defer reader.release();
    try std.testing.expectError(error.StaleGeneration, reader.lookup(first));
    _ = try reader.lookup(next);
    try std.testing.expectError(error.NotFound, registry.unregisterApp(first.app_id, first.runtime_generation));
}

test "shard_direct_route: worker and queue endpoints use independent selectors" {
    var registry = RouteRegistry{};
    const submit0 = RouteKey{ .app_id = 4, .runtime_generation = 5, .shard_index = 1 };
    var submit2 = submit0;
    submit2.worker_index = 2;
    var result2 = submit2;
    result2.kind = .app_result_release;
    var ready = submit0;
    ready.kind = .tx_ready;
    ready.io_queue_id = 3;
    _ = try registry.registerApp(&.{ submit0, submit2, result2, ready });
    var other_queue = submit2;
    other_queue.io_queue_id = 9;
    try std.testing.expectError(error.DuplicateRoute, registry.registerApp(&.{other_queue}));
    var other_worker = ready;
    other_worker.worker_index = 2;
    try std.testing.expectError(error.DuplicateRoute, registry.registerApp(&.{other_worker}));

    var reader = registry.acquire();
    defer reader.release();
    const old_submit = try reader.lookup(submit2);
    try std.testing.expect(old_submit != try reader.lookup(submit0));
    try std.testing.expect(old_submit != try reader.lookup(result2));
    var unbound_worker = submit2;
    unbound_worker.worker_index = 1;
    try std.testing.expectError(error.NotFound, reader.lookup(unbound_worker));
    var unbound_queue = ready;
    unbound_queue.io_queue_id = 2;
    try std.testing.expectError(error.NotFound, reader.lookup(unbound_queue));

    _ = try registry.unregisterApp(4, 5);
    var replacement = submit2;
    replacement.runtime_generation = 6;
    _ = try registry.registerApp(&.{replacement});
    var current = registry.acquire();
    defer current.release();
    try std.testing.expectError(error.StaleGeneration, current.lookup(submit2));
    try std.testing.expectEqual(old_submit, try reader.lookup(submit2));
    try std.testing.expect(old_submit != try current.lookup(replacement));
}

test "shard_direct_route: registry registers apps and rolls back lane allocation on failure" {
    var registry = RouteRegistry{};
    const key_a = RouteKey{ .app_id = 1, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit };
    const key_a2 = RouteKey{ .app_id = 1, .runtime_generation = 1, .shard_index = 1, .io_queue_id = 0, .kind = .rx_envelope };
    const key_b = RouteKey{ .app_id = 2, .runtime_generation = 4, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit };

    try std.testing.expectEqual(@as(u64, 1), try registry.registerApp(&.{ key_a, key_a2 }));
    try std.testing.expectEqual(@as(usize, 2), registry.allocator.allocatedCount());
    try std.testing.expectError(error.DuplicateRoute, registry.registerApp(&.{key_a}));
    try std.testing.expectEqual(@as(usize, 2), registry.allocator.allocatedCount());
    try std.testing.expectEqual(@as(u64, 2), try registry.registerApp(&.{key_b}));
    try std.testing.expectEqual(@as(usize, 3), registry.allocator.allocatedCount());

    var old_reader = registry.acquire();
    const epoch3 = try registry.unregisterApp(1, 1);
    try std.testing.expectEqual(@as(u64, 3), epoch3);
    var new_reader = registry.acquire();
    defer new_reader.release();
    var old_released = false;
    defer if (!old_released) old_reader.release();
    try std.testing.expectError(error.NotFound, new_reader.lookup(key_a));
    _ = try new_reader.lookup(key_b);
    const old_endpoint = try old_reader.lookup(key_a);
    try std.testing.expectEqual(@as(usize, 3), registry.allocator.allocatedCount());
    var replacement = key_a;
    replacement.runtime_generation += 1;
    _ = try registry.registerApp(&.{replacement});
    var latest = registry.acquire();
    defer latest.release();
    try std.testing.expect((try latest.lookup(replacement)) != old_endpoint);
    try std.testing.expectError(error.StaleGeneration, latest.lookup(key_a));
    old_reader.release();
    old_released = true;
    registry.collectRetiredLanes();
    try std.testing.expectEqual(@as(usize, 2), registry.allocator.allocatedCount());
    try std.testing.expectError(error.NotFound, registry.unregisterApp(9, 9));
}

test "shard_direct_route: registry rolls back lanes when snapshot pool is exhausted" {
    var registry = RouteRegistry{};
    const keys = [_]RouteKey{
        .{ .app_id = 1, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 2, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 3, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 4, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 5, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
    };
    var readers: [3]RouteStore.Reader = undefined;
    var reader_count: usize = 0;
    for (keys[0..4], 0..) |key, i| {
        _ = try registry.registerApp(&.{key});
        if (i < 3) {
            readers[reader_count] = registry.acquire();
            reader_count += 1;
        }
    }
    defer for (readers[0..reader_count]) |*reader| reader.release();
    try std.testing.expectEqual(@as(usize, 4), registry.allocator.allocatedCount());
    try std.testing.expectEqual(@as(u64, 4), registry.currentEpoch());
    try std.testing.expectError(error.SnapshotPoolExhausted, registry.registerApp(&.{keys[4]}));
    try std.testing.expectEqual(@as(usize, 4), registry.allocator.allocatedCount());
    try std.testing.expectEqual(@as(u64, 4), registry.currentEpoch());
    var reader = registry.acquire();
    defer reader.release();
    try std.testing.expectError(error.NotFound, reader.lookup(keys[4]));
}

test "shard_direct_route: app registration publishes five production endpoints atomically" {
    var registry = RouteRegistry{};
    const generation: u64 = 0x1_0000_0001;
    const specs = [_]RouteKey{
        .{ .app_id = 55, .runtime_generation = generation, .worker_index = 1, .shard_index = 2, .kind = .app_tx_submit },
        .{ .app_id = 55, .runtime_generation = generation, .worker_index = 1, .shard_index = 2, .kind = .app_result_release },
        .{ .app_id = 55, .runtime_generation = generation, .shard_index = 2, .io_queue_id = 3, .kind = .rx_envelope },
        .{ .app_id = 55, .runtime_generation = generation, .shard_index = 2, .io_queue_id = 3, .kind = .tx_ready },
        .{ .app_id = 55, .runtime_generation = generation, .shard_index = 2, .io_queue_id = 3, .kind = .dma_return },
    };

    try std.testing.expectEqual(@as(u64, 1), try registry.registerApp(specs[0..]));
    try std.testing.expectEqual(@as(usize, specs.len), registry.allocator.allocatedCount());
    var old_reader = registry.acquire();
    defer old_reader.release();
    for (specs) |spec| _ = try old_reader.lookup(spec);

    _ = try registry.unregisterApp(55, generation);
    var current = registry.acquire();
    defer current.release();
    for (specs) |spec| try std.testing.expectError(error.NotFound, current.lookup(spec));

    var replacement = specs;
    for (&replacement) |*spec| spec.runtime_generation += 1;
    _ = try registry.registerApp(replacement[0..]);
    var latest = registry.acquire();
    defer latest.release();
    for (replacement, specs) |next, old| {
        _ = try latest.lookup(next);
        try std.testing.expectError(error.StaleGeneration, latest.lookup(old));
        _ = try old_reader.lookup(old);
    }
}

test "shard_direct_route: publish epoch lookup validates generation and shard" {
    var store = RouteStore{};
    const entries = [_]RouteEntry{
        .{
            .key = .{ .app_id = 1, .runtime_generation = 5, .shard_index = 1, .io_queue_id = 2, .kind = .rx_envelope },
            .endpoint = 100,
        },
        .{
            .key = .{ .app_id = 2, .runtime_generation = 9, .shard_index = 0, .io_queue_id = 2, .kind = .tx_ready },
            .endpoint = 200,
        },
    };
    try std.testing.expectEqual(@as(u64, 1), try store.publish(entries[0..]));
    try std.testing.expectEqual(@as(u64, 1), store.currentEpoch());
    var reader = store.acquire();
    defer reader.release();
    try std.testing.expectEqual(@as(u64, 1), reader.epoch());
    try std.testing.expectEqual(@as(u32, 100), try reader.lookup(.{
        .app_id = 1,
        .runtime_generation = 5,
        .shard_index = 1,
        .io_queue_id = 2,
        .kind = .rx_envelope,
    }));
    try std.testing.expectEqual(@as(u32, 200), try reader.lookup(.{
        .app_id = 2,
        .runtime_generation = 9,
        .shard_index = 0,
        .io_queue_id = 2,
        .kind = .tx_ready,
    }));
    try std.testing.expectError(error.StaleGeneration, reader.lookup(.{
        .app_id = 1,
        .runtime_generation = 4,
        .shard_index = 1,
        .io_queue_id = 2,
        .kind = .rx_envelope,
    }));
    try std.testing.expectError(error.NotFound, reader.lookup(.{
        .app_id = 3,
        .runtime_generation = 1,
        .shard_index = 0,
        .io_queue_id = 0,
        .kind = .dma_return,
    }));
}

test "shard_direct_route: slow readers pin old snapshots and bounded pool rejects overflow" {
    var store = RouteStore{};
    const v1 = [_]RouteEntry{.{
        .key = .{ .app_id = 1, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope },
        .endpoint = 1,
    }};
    const v2 = [_]RouteEntry{.{
        .key = .{ .app_id = 1, .runtime_generation = 2, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope },
        .endpoint = 2,
    }};
    const v3 = [_]RouteEntry{.{
        .key = .{ .app_id = 1, .runtime_generation = 3, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope },
        .endpoint = 3,
    }};
    try std.testing.expectEqual(@as(u64, 1), try store.publish(v1[0..]));
    var r1 = store.acquire();
    try std.testing.expectEqual(@as(u64, 2), try store.publish(v2[0..]));
    var r2 = store.acquire();
    try std.testing.expectEqual(@as(u64, 3), try store.publish(v3[0..]));
    var r3 = store.acquire();
    const v4 = [_]RouteEntry{.{
        .key = .{ .app_id = 1, .runtime_generation = 4, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope },
        .endpoint = 4,
    }};
    try std.testing.expectEqual(@as(u64, 4), try store.publish(v4[0..]));
    // 4 个槽位：v1/v2/v3 分别被慢读者持有，current=v4，无空闲槽位可发布。
    try std.testing.expectError(error.SnapshotPoolExhausted, store.publish(v1[0..]));
    try std.testing.expectEqual(@as(u64, 4), store.currentEpoch());

    const key1 = RouteKey{ .app_id = 1, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope };
    const key2 = RouteKey{ .app_id = 1, .runtime_generation = 2, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope };
    const key3 = RouteKey{ .app_id = 1, .runtime_generation = 3, .shard_index = 0, .io_queue_id = 0, .kind = .rx_envelope };
    try std.testing.expectEqual(@as(u32, 1), try r1.lookup(key1));
    try std.testing.expectEqual(@as(u32, 2), try r2.lookup(key2));
    try std.testing.expectEqual(@as(u32, 3), try r3.lookup(key3));

    r3.release();
    try std.testing.expectEqual(@as(u64, 5), try store.publish(v1[0..]));
    var r4 = store.acquire();
    try std.testing.expectEqual(@as(u32, 1), try r4.lookup(key1));
    try std.testing.expectEqual(@as(u32, 2), try r2.lookup(key2));
    try std.testing.expectEqual(@as(u32, 1), try r1.lookup(key1));
    r4.release();
    r2.release();
    r1.release();
}

test "shard_direct_route: lane allocator releases on unregister and reuses freed lane" {
    var store = RouteStore{};
    var allocator = LaneAllocator{};
    const lane_a = try allocator.allocate();
    const lane_b = try allocator.allocate();
    try std.testing.expect(lane_a != lane_b);
    try std.testing.expectEqual(@as(usize, 2), allocator.allocatedCount());

    const entries = [_]RouteEntry{
        .{
            .key = .{ .app_id = 1, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
            .endpoint = lane_a,
        },
        .{
            .key = .{ .app_id = 2, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
            .endpoint = lane_b,
        },
    };
    _ = try store.publish(entries[0..]);
    try allocator.release(lane_b);
    try std.testing.expectError(error.InvalidLane, allocator.release(lane_b));
    try std.testing.expectEqual(@as(usize, 1), allocator.allocatedCount());

    const remaining = [_]RouteEntry{entries[0]};
    _ = try store.publish(remaining[0..]);
    var reader = store.acquire();
    defer reader.release();
    try std.testing.expectError(error.NotFound, reader.lookup(entries[1].key));
    try std.testing.expectEqual(lane_a, try reader.lookup(entries[0].key));

    try allocator.release(lane_a);
    try std.testing.expectEqual(@as(usize, 0), allocator.allocatedCount());
    const lane_c = try allocator.allocate();
    try std.testing.expectEqual(lane_a, lane_c);
    try allocator.release(lane_c);
}

test "shard_direct_route: unregister epoch removes routes while old readers stay consistent" {
    var store = RouteStore{};
    const entries = [_]RouteEntry{.{
        .key = .{ .app_id = 7, .runtime_generation = 3, .shard_index = 2, .worker_index = 1, .kind = .app_tx_submit },
        .endpoint = 77,
    }};
    try std.testing.expectEqual(@as(u64, 1), try store.publish(entries[0..]));
    var old_reader = store.acquire();
    try std.testing.expectEqual(@as(u64, 2), try store.publish(&.{}));
    var new_reader = store.acquire();
    defer new_reader.release();
    const key = entries[0].key;
    try std.testing.expectError(error.NotFound, new_reader.lookup(key));
    try std.testing.expectEqual(@as(u32, 77), try old_reader.lookup(key));
    old_reader.release();

    var too_many: [MAX_ROUTES + 1]RouteEntry = undefined;
    for (&too_many, 0..) |*entry, i| {
        entry.* = .{ .key = entries[0].key, .endpoint = @intCast(i) };
    }
    try std.testing.expectError(error.TooManyRoutes, store.publish(too_many[0..]));
    try std.testing.expectEqual(@as(u64, 2), store.currentEpoch());
}
