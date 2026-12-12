//! 有界 UDP 准入票据；有意未接入数据面。
//! 调用方仅在 create 成功后才移交一个亲和门租约。
//! 注册表存储与门槽必须比每个复制的句柄、完成回调与重试存活更久。在 deinit 前停止并
//! join 用户；仅凭空快照不是生产者屏障。AppRuntime 销毁必须单独等待 App 的声明、
//! 入队信封与待终止货物结束。源完成必须遵循其实际的 owner 侧终结动作，而非命令入队。
const std = @import("std");
const gate_mod = @import("udp_route_gate.zig");

var next_registry_id = std.atomic.Value(u64).init(1);

pub const Registry = struct {
    const flag_mask: u64 = 0xff;
    const live: u64 = 1;
    const finalizing: u64 = 2;
    const poisoned: u64 = 4;
    const exhausted: u64 = 8;
    const app_running: u64 = 0x10;
    const app_done: u64 = 0x20;
    const app_mask: u64 = 0x30;
    const source_done: u64 = 0x40;
    const max_generation: u64 = std.math.maxInt(u64) >> 8;

    const Slot = struct {
        state: std.atomic.Value(u64) = .init(0),
        owned_gate: OwnedGateLease = undefined,
    };

    pub const OwnedGateLease = struct {
        gate: *gate_mod.Slot,
        lease: gate_mod.Slot.Lease,
    };

    pub const Handle = struct {
        registry_id: u64,
        index: u32,
        generation: u64,
    };

    /// 只有 claimApp 创建此 capability。副本至多完成一次；
    /// 实际消费者在注入或显式拒绝前不得完成。
    pub const AppClaim = struct { handle: Handle };

    allocator: std.mem.Allocator,
    slots: []Slot,
    id: u64,

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !Registry {
        if (capacity == 0 or capacity > std.math.maxInt(u32)) return error.InvalidCapacity;
        const slots = try allocator.alloc(Slot, capacity);
        errdefer allocator.free(slots);
        for (slots) |*slot| slot.* = .{};
        var id = next_registry_id.load(.monotonic);
        while (true) {
            if (id == std.math.maxInt(u64)) return error.IdentityExhausted;
            if (next_registry_id.cmpxchgWeak(id, id + 1, .monotonic, .monotonic)) |actual| {
                id = actual;
            } else break;
        }
        return .{ .allocator = allocator, .slots = slots, .id = id };
    }

    /// 无分配。每个错误都保持调用方的 gate 租约不变。
    /// 成功则将其移入注册表；调用方不得保留副本。
    pub fn create(self: *Registry, owned: *?OwnedGateLease) !Handle {
        const lease = owned.* orelse return error.NoLease;
        var saw_exhausted = false;
        var saw_busy = false;
        for (self.slots, 0..) |*slot, index| {
            const old = slot.state.load(.acquire);
            if (old & flag_mask == exhausted) saw_exhausted = true;
            if (old & flag_mask != 0) {
                if (old & flag_mask != exhausted) saw_busy = true;
                continue;
            }
            const generation = old >> 8;
            if (generation == max_generation) {
                _ = slot.state.cmpxchgStrong(old, old | exhausted, .acq_rel, .acquire);
                saw_exhausted = true;
                continue;
            }
            const next = generation + 1;
            // finalizing 在初始化期间也会预留存储。在后续
            // release 发布 owned_gate 前不存在句柄。
            if (slot.state.cmpxchgStrong(old, (next << 8) | finalizing, .acq_rel, .acquire) != null) {
                saw_busy = true;
                continue;
            }
            slot.owned_gate = lease;
            slot.state.store((next << 8) | live, .release);
            owned.* = null;
            return .{ .registry_id = self.id, .index = @intCast(index), .generation = next };
        }
        if (!saw_busy and saw_exhausted) return error.GenerationExhausted;
        return error.CapacityFull;
    }

    fn checkedSlot(self: *Registry, handle: Handle) !*Slot {
        if (handle.registry_id != self.id or self.id == 0) return error.ForeignRegistry;
        if (handle.index >= self.slots.len or handle.generation == 0 or handle.generation > max_generation) return error.StaleHandle;
        return &self.slots[handle.index];
    }

    fn validateState(state: u64, handle: Handle) !void {
        if (state >> 8 != handle.generation) return error.StaleHandle;
        if (state & poisoned != 0) return error.PoisonedTicket;
        if (state & live == 0) return error.DuplicateCompletion;
    }

    /// 恰好一个 envelope 消费者赢得 queued -> running。
    pub fn claimApp(self: *Registry, handle: Handle) !AppClaim {
        const slot = try self.checkedSlot(handle);
        var old = slot.state.load(.acquire);
        while (true) {
            try validateState(old, handle);
            if (old & app_mask == app_done) return error.DuplicateCompletion;
            if (old & app_mask != 0) return error.AppAlreadyClaimed;
            if (slot.state.cmpxchgWeak(old, old | app_running, .acq_rel, .acquire)) |actual| {
                old = actual;
            } else return .{ .handle = handle };
        }
    }

    pub fn finishSource(self: *Registry, handle: Handle) !void {
        return self.complete(handle, .source);
    }

    pub fn finishApp(self: *Registry, claim: AppClaim) !void {
        return self.complete(claim.handle, .app);
    }

    /// 仅用于已知从未发布、从未被认领的 envelope，或
    /// 由其生产者/worker 屏障后唯一拆除消费者弹出的 envelope。
    /// 它无法取消运行中的消费者。
    pub fn rejectApp(self: *Registry, handle: Handle) !void {
        return self.complete(handle, .reject_app);
    }

    fn complete(self: *Registry, handle: Handle, branch: enum { source, app, reject_app }) !void {
        const slot = try self.checkedSlot(handle);
        var old = slot.state.load(.acquire);
        while (true) {
            try validateState(old, handle);
            var next = old;
            switch (branch) {
                .source => {
                    if (old & source_done != 0) return error.DuplicateCompletion;
                    next |= source_done;
                },
                .app => {
                    if (old & app_mask == app_done) return error.DuplicateCompletion;
                    if (old & app_mask != app_running) return error.AppNotClaimed;
                    next = (old & ~app_mask) | app_done;
                },
                .reject_app => {
                    if (old & app_mask == app_done) return error.DuplicateCompletion;
                    if (old & app_mask != 0) return error.AppAlreadyClaimed;
                    next |= app_done;
                },
            }
            const terminal = next & (source_done | app_done) == source_done | app_done;
            if (terminal) next = (next & ~live) | finalizing;
            if (slot.state.cmpxchgWeak(old, next, .acq_rel, .acquire)) |actual| {
                old = actual;
                continue;
            }
            if (!terminal) return;
            // 只有 finalizing 的 CAS 胜出者可读取或释放 owned_gate。
            // 该动作完成前槽不可复用。
            slot.owned_gate.gate.release(slot.owned_gate.lease) catch {
                slot.state.store((handle.generation << 8) | poisoned, .release);
                return error.GateReleaseFailed;
            };
            slot.state.store(handle.generation << 8, .release);
            return;
        }
    }

    /// 包含终结与失败的释放。仅为诊断快照。
    pub fn activeCount(self: *const Registry) usize {
        var count: usize = 0;
        for (self.slots) |*slot| {
            const flags = slot.state.load(.acquire) & flag_mask;
            if (flags != 0 and flags != exhausted) count += 1;
        }
        return count;
    }

    /// 仅生命周期属主在所有调用方停止后调用。失败保留所有
    /// 存储；未解决的 gate 释放需要外部恢复，而非复用。
    pub fn deinit(self: *Registry) !void {
        if (self.activeCount() != 0) return error.ActiveTickets;
        self.allocator.free(self.slots);
        self.slots = &.{};
        self.id = 0;
    }
};

fn acquireOwned(gate: *gate_mod.Slot, generation: u32) !?Registry.OwnedGateLease {
    return .{ .gate = gate, .lease = try gate.acquire(generation) };
}

test "udp route ticket registry: capacity and OOM preserve caller gate ownership" {
    var gate: gate_mod.Slot = .{};
    const generation = try gate.open();
    var first = try acquireOwned(&gate, generation);
    var second = try acquireOwned(&gate, generation);
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, Registry.init(failing.allocator(), 1));
    try std.testing.expect(first != null);
    var registry = try Registry.init(std.testing.allocator, 1);
    const handle = try registry.create(&first);
    try std.testing.expect(first == null);
    try std.testing.expectError(error.CapacityFull, registry.create(&second));
    try std.testing.expect(second != null);
    try std.testing.expect(gate.beginClose(generation));
    try registry.finishSource(handle);
    try std.testing.expect(!gate.isDrained(generation));
    try std.testing.expectError(error.ActiveTickets, registry.deinit());
    try registry.rejectApp(handle);
    try std.testing.expect(!gate.isDrained(generation));
    try second.?.gate.release(second.?.lease);
    second = null;
    try std.testing.expect(gate.isDrained(generation));
    try registry.deinit();
}

test "udp route ticket registry: claims branches generations and registry identity fail closed" {
    var gate: gate_mod.Slot = .{};
    const generation = try gate.open();
    var registry = try Registry.init(std.testing.allocator, 1);
    defer registry.deinit() catch |err| std.debug.panic("ticket test left active registry: {any}", .{err});
    var foreign = try Registry.init(std.testing.allocator, 1);
    defer foreign.deinit() catch |err| std.debug.panic("ticket test left active foreign registry: {any}", .{err});
    var owned = try acquireOwned(&gate, generation);
    const handle = try registry.create(&owned);
    try std.testing.expectError(error.ForeignRegistry, foreign.finishSource(handle));
    var wrong = handle;
    wrong.generation += 1;
    try std.testing.expectError(error.StaleHandle, registry.rejectApp(wrong));
    try std.testing.expectError(error.AppNotClaimed, registry.finishApp(.{ .handle = handle }));
    const claim = try registry.claimApp(handle);
    try std.testing.expectError(error.AppAlreadyClaimed, registry.claimApp(handle));
    try std.testing.expectError(error.AppAlreadyClaimed, registry.rejectApp(handle));
    try registry.finishApp(claim);
    try std.testing.expectError(error.DuplicateCompletion, registry.finishApp(claim));
    try std.testing.expect(gate.beginClose(generation));
    try std.testing.expect(!gate.isDrained(generation));
    try registry.finishSource(handle);
    try std.testing.expect(gate.isDrained(generation));
    try std.testing.expectError(error.DuplicateCompletion, registry.finishSource(handle));
    const next_generation = try gate.open();
    owned = try acquireOwned(&gate, next_generation);
    const next = try registry.create(&owned);
    try std.testing.expect(next.generation > handle.generation);
    try std.testing.expectError(error.StaleHandle, registry.finishSource(handle));
    try std.testing.expectError(error.StaleHandle, registry.finishApp(claim));
    try registry.finishSource(next);
    try std.testing.expectError(error.DuplicateCompletion, registry.finishSource(next));
    try registry.rejectApp(next);
    try std.testing.expectError(error.DuplicateCompletion, registry.claimApp(next));
    try std.testing.expect(gate.beginClose(next_generation));
    try std.testing.expect(gate.isDrained(next_generation));
}

const CompletionRace = struct {
    registry: *Registry,
    handle: Registry.Handle,
    start: std.atomic.Value(bool) = .init(false),
    sources: std.atomic.Value(usize) = .init(0),
    apps: std.atomic.Value(usize) = .init(0),
    failures: std.atomic.Value(usize) = .init(0),

    fn run(self: *CompletionRace) void {
        while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
        if (self.registry.finishSource(self.handle)) |_| {
            _ = self.sources.fetchAdd(1, .monotonic);
        } else |err| {
            if (err != error.DuplicateCompletion) _ = self.failures.fetchAdd(1, .monotonic);
        }
        if (self.registry.claimApp(self.handle)) |claim| {
            _ = self.apps.fetchAdd(1, .monotonic);
            self.registry.finishApp(claim) catch {
                _ = self.failures.fetchAdd(1, .monotonic);
            };
        } else |err| {
            if (err != error.DuplicateCompletion and err != error.AppAlreadyClaimed)
                _ = self.failures.fetchAdd(1, .monotonic);
        }
    }
};

test "udp route ticket registry: concurrent duplicate completions release exactly one gate reader" {
    var registry = try Registry.init(std.testing.allocator, 1);
    defer registry.deinit() catch |err| std.debug.panic("ticket race left active registry: {any}", .{err});
    for (0..20) |_| {
        var gate: gate_mod.Slot = .{};
        const generation = try gate.open();
        var owned = try acquireOwned(&gate, generation);
        const unrelated = try gate.acquire(generation);
        const handle = try registry.create(&owned);
        var race: CompletionRace = .{ .registry = &registry, .handle = handle };
        var threads: [8]std.Thread = undefined;
        var spawned: usize = 0;
        defer {
            race.start.store(true, .release);
            for (threads[0..spawned]) |thread| thread.join();
        }
        for (&threads) |*thread| {
            thread.* = try std.Thread.spawn(.{}, CompletionRace.run, .{&race});
            spawned += 1;
        }
        race.start.store(true, .release);
        for (threads[0..spawned]) |thread| thread.join();
        spawned = 0;
        try std.testing.expectEqual(@as(usize, 1), race.sources.load(.acquire));
        try std.testing.expectEqual(@as(usize, 1), race.apps.load(.acquire));
        try std.testing.expectEqual(@as(usize, 0), race.failures.load(.acquire));
        try std.testing.expectEqual(@as(usize, 0), registry.activeCount());
        try std.testing.expect(gate.beginClose(generation));
        try std.testing.expect(!gate.isDrained(generation));
        try gate.release(unrelated);
        try std.testing.expect(gate.isDrained(generation));
    }
}

test "udp route ticket registry: release fault preserves poisoned storage and blocks teardown" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var registry = try Registry.init(arena.allocator(), 1);
    var gate: gate_mod.Slot = .{};
    const generation = try gate.open();
    var owned = try acquireOwned(&gate, generation);
    // 故意违反仿射归属以注入失败的 gate 释放。
    const duplicate = owned.?;
    const handle = try registry.create(&owned);
    try duplicate.gate.release(duplicate.lease);
    try registry.finishSource(handle);
    try std.testing.expectError(error.GateReleaseFailed, registry.rejectApp(handle));
    try std.testing.expectEqual(@as(usize, 1), registry.activeCount());
    try std.testing.expectError(error.PoisonedTicket, registry.finishSource(handle));
    try std.testing.expectError(error.ActiveTickets, registry.deinit());
    owned = try acquireOwned(&gate, generation);
    try std.testing.expectError(error.CapacityFull, registry.create(&owned));
    try std.testing.expect(owned != null);
    try owned.?.gate.release(owned.?.lease);
    try std.testing.expect(gate.beginClose(generation));
    try std.testing.expect(gate.isDrained(generation));
    // Arena 销毁仅为测试用外部关闭：所有调用方已停止，
    // 且注入的物理租约已另行证明完全释放。
}

test "udp route ticket registry: exhausted generations never wrap or take the caller lease" {
    var registry = try Registry.init(std.testing.allocator, 1);
    defer registry.deinit() catch |err| std.debug.panic("exhausted ticket test left active registry: {any}", .{err});
    registry.slots[0].state.store(Registry.max_generation << 8, .release);
    var gate: gate_mod.Slot = .{};
    const generation = try gate.open();
    var owned = try acquireOwned(&gate, generation);
    try std.testing.expectError(error.GenerationExhausted, registry.create(&owned));
    try std.testing.expect(owned != null);
    try owned.?.gate.release(owned.?.lease);
    try std.testing.expect(gate.beginClose(generation));
    try std.testing.expect(gate.isDrained(generation));
}

test "udp route ticket registry: busy slot remains retryable beside an exhausted slot" {
    var registry = try Registry.init(std.testing.allocator, 2);
    defer registry.deinit() catch |err| std.debug.panic("ticket test left active registry: {any}", .{err});
    registry.slots[0].state.store(Registry.max_generation << 8, .release);
    var gate: gate_mod.Slot = .{};
    const generation = try gate.open();
    var first = try acquireOwned(&gate, generation);
    var second = try acquireOwned(&gate, generation);
    const handle = try registry.create(&first);
    try std.testing.expectError(error.CapacityFull, registry.create(&second));
    try std.testing.expect(second != null);
    try registry.finishSource(handle);
    try registry.rejectApp(handle);
    const retry = try registry.create(&second);
    try registry.finishSource(retry);
    try registry.rejectApp(retry);
    try std.testing.expect(gate.beginClose(generation));
    try std.testing.expect(gate.isDrained(generation));
}
