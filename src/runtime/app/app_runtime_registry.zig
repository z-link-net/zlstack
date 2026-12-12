//! AppProtocolRuntime 身份、生命周期与引用注册表。
const std = @import("std");
const identity = @import("../core/object_identity.zig");
const app_runtime = @import("app_runtime.zig");

pub const AppRuntimeHandle = identity.AppRuntimeHandle;
pub const State = enum { registered, active, draining, destroyed };

pub const RuntimeLease = struct {
    registry: *AppRuntimeRegistry,
    index: usize,
    runtime: *app_runtime.AppRuntime,

    pub fn get(self: RuntimeLease) *app_runtime.AppRuntime {
        return self.runtime;
    }

    pub fn release(self: *RuntimeLease) void {
        self.registry.releaseIndex(self.index, self.runtime);
        self.runtime = undefined;
    }
};

const Entry = struct {
    used: bool = false,
    handle: AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    runtime: ?*app_runtime.AppRuntime = null,
    state: State = .destroyed,
    refs: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
};

pub const AppRuntimeRegistry = struct {
    allocator: std.mem.Allocator,
    entries: []Entry,
    lock: @import("../../ipc/uds/app.zig").Mutex = .{},

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !AppRuntimeRegistry {
        if (capacity == 0) return error.InvalidCapacity;
        const entries = try allocator.alloc(Entry, capacity);
        for (entries) |*entry| entry.* = .{};
        return .{ .allocator = allocator, .entries = entries };
    }

    pub fn deinit(self: *AppRuntimeRegistry) void {
        self.allocator.free(self.entries);
        self.* = undefined;
    }

    pub fn register(self: *AppRuntimeRegistry, handle: AppRuntimeHandle, runtime: *app_runtime.AppRuntime) !void {
        self.lock.lock();
        defer self.lock.unlock();
        for (self.entries) |entry| {
            if (entry.used and entry.handle.slot == handle.slot) return error.RuntimeIdInUse;
        }
        for (self.entries) |*entry| {
            if (!entry.used) {
                entry.* = .{ .used = true, .handle = handle, .runtime = runtime, .state = .registered, .refs = std.atomic.Value(u32).init(0) };
                return;
            }
        }
        return error.RegistryFull;
    }

    pub fn activate(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const entry = self.findLocked(handle) orelse return error.RuntimeNotFound;
        if (entry.state != .registered) return error.InvalidState;
        entry.state = .active;
    }

    pub fn retain(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) !RuntimeLease {
        self.lock.lock();
        defer self.lock.unlock();
        const index = self.findIndexLocked(handle) orelse return error.RuntimeNotFound;
        const entry = &self.entries[index];
        if (entry.state != .active) return error.RuntimeNotReady;
        _ = entry.refs.fetchAdd(1, .acq_rel);
        return .{ .registry = self, .index = index, .runtime = entry.runtime.? };
    }

    pub fn beginDrain(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) !void {
        self.lock.lock();
        defer self.lock.unlock();
        const entry = self.findLocked(handle) orelse return error.RuntimeNotFound;
        if (entry.state != .active) return error.InvalidState;
        entry.state = .draining;
    }

    pub fn destroyAfterQuiescence(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) !?*app_runtime.AppRuntime {
        self.lock.lock();
        defer self.lock.unlock();
        const index = self.findIndexLocked(handle) orelse return error.RuntimeNotFound;
        const entry = &self.entries[index];
        if (entry.state != .draining) return error.InvalidState;
        if (entry.refs.load(.acquire) != 0) return error.Busy;
        const runtime = entry.runtime;
        entry.* = .{};
        return runtime;
    }

    /// 查询指定 Runtime 是否正处于优雅排空状态
    pub fn isDraining(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) bool {
        self.lock.lock();
        defer self.lock.unlock();
        const entry = self.findLocked(handle) orelse return false;
        return entry.state == .draining;
    }

    /// 获取指定 Runtime 的当前在途活跃引用数
    pub fn getActiveRefs(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) ?u32 {
        self.lock.lock();
        defer self.lock.unlock();
        const entry = self.findLocked(handle) orelse return null;
        return entry.refs.load(.acquire);
    }

    pub fn state(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) ?State {
        self.lock.lock();
        defer self.lock.unlock();
        return if (self.findLocked(handle)) |entry| entry.state else null;
    }

    pub fn refCount(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) ?u32 {
        self.lock.lock();
        defer self.lock.unlock();
        return if (self.findLocked(handle)) |entry| entry.refs.load(.acquire) else null;
    }

    fn releaseIndex(self: *AppRuntimeRegistry, index: usize, runtime: *app_runtime.AppRuntime) void {
        self.lock.lock();
        defer self.lock.unlock();
        if (index >= self.entries.len) return;
        const entry = &self.entries[index];
        if (entry.used and entry.runtime == runtime and entry.refs.load(.acquire) != 0)
            _ = entry.refs.fetchSub(1, .acq_rel);
    }

    fn findLocked(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) ?*Entry {
        const index = self.findIndexLocked(handle) orelse return null;
        return &self.entries[index];
    }

    fn findIndexLocked(self: *AppRuntimeRegistry, handle: AppRuntimeHandle) ?usize {
        for (self.entries, 0..) |entry, index| {
            if (entry.used and entry.handle.same(handle)) return index;
        }
        return null;
    }
};

test "app_runtime_registry: app runtime registry transitions and retains active runtime" {
    var registry = try AppRuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    const handle = try AppRuntimeHandle.init(8, 4);
    const runtime: *app_runtime.AppRuntime = @ptrFromInt(0x1000);
    try registry.register(handle, runtime);
    try std.testing.expectEqual(State.registered, registry.state(handle).?);
    try registry.activate(handle);
    var lease = try registry.retain(handle);
    try std.testing.expectEqual(@as(u32, 1), registry.refCount(handle).?);
    try registry.beginDrain(handle);
    try std.testing.expectError(error.Busy, registry.destroyAfterQuiescence(handle));
    lease.release();
    try std.testing.expectEqual(@as(u32, 0), registry.refCount(handle).?);
    try std.testing.expectEqual(runtime, (try registry.destroyAfterQuiescence(handle)).?);
    try std.testing.expect(registry.state(handle) == null);
}

test "app_runtime_registry: app runtime registry rejects stale generation and new traffic while draining" {
    var registry = try AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    const handle = try AppRuntimeHandle.init(9, 7);
    const stale = try AppRuntimeHandle.init(9, 8);
    const runtime: *app_runtime.AppRuntime = @ptrFromInt(0x1000);
    try registry.register(handle, runtime);
    try registry.activate(handle);
    try std.testing.expectError(error.RuntimeNotFound, registry.retain(stale));
    try registry.beginDrain(handle);
    try std.testing.expectError(error.RuntimeNotReady, registry.retain(handle));
}

test "app_runtime_registry: app runtime registry permits slot reuse only with a new generation" {
    var registry = try AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();

    const first = try AppRuntimeHandle.init(0x8500, 1);
    const second = try AppRuntimeHandle.init(0x8500, 2);
    const first_runtime: *app_runtime.AppRuntime = @ptrFromInt(0x1100);
    const second_runtime: *app_runtime.AppRuntime = @ptrFromInt(0x2200);

    try registry.register(first, first_runtime);
    try registry.activate(first);
    try registry.beginDrain(first);
    try std.testing.expectEqual(first_runtime, (try registry.destroyAfterQuiescence(first)).?);

    try registry.register(second, second_runtime);
    try registry.activate(second);
    try std.testing.expectError(error.RuntimeNotFound, registry.retain(first));
    var lease = try registry.retain(second);
    defer lease.release();
    try std.testing.expectEqual(second_runtime, lease.get());
}
