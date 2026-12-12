//! ABI 到 AppRuntime 的隔离边界。
//!
//! 该适配器仅拥有从 ABI 句柄到类型化
//! AppRuntime 标识的映射。运行时所有权、协议状态与物理 I/O
//! 仍归 AppRuntimeRegistry 及其引用的运行时所有。
const std = @import("std");
const app_runtime = @import("../runtime/app/app_runtime.zig");
const app_runtime_registry = @import("../runtime/app/app_runtime_registry.zig");
const identity = @import("../runtime/core/object_identity.zig");
const ingress_router = @import("../runtime/datapath/ingress_router.zig");
const Mutex = @import("../ipc/uds/app.zig").Mutex;

pub const AdapterError = error{
    InvalidHandle,
    HandleTypeMismatch,
    RuntimeNotFound,
    RuntimeNotReady,
    StaleGeneration,
    BindingInUse,
    RegistryFull,
};

pub const AppHandleBinding = struct {
    used: bool = false,
    abi_handle: u64 = 0,
    runtime: identity.AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
};

pub const RuntimeLease = struct {
    registry_lease: app_runtime_registry.RuntimeLease,
    handle: identity.AppRuntimeHandle,

    pub fn runtime(self: *const RuntimeLease) *app_runtime.AppRuntime {
        return self.registry_lease.get();
    }

    pub fn release(self: *RuntimeLease) void {
        self.registry_lease.release();
    }
};

pub const AbiRuntimeAdapter = struct {
    pub const BINDING_CAPACITY: usize = 4096;

    allocator: std.mem.Allocator,
    registry: *app_runtime_registry.AppRuntimeRegistry,
    bindings: []AppHandleBinding,
    lock: Mutex = .{},

    pub fn init(
        allocator: std.mem.Allocator,
        registry: *app_runtime_registry.AppRuntimeRegistry,
        router: ?*ingress_router.IngressRouter,
    ) !AbiRuntimeAdapter {
        _ = router;
        const bindings = try allocator.alloc(AppHandleBinding, BINDING_CAPACITY);
        for (bindings) |*binding| binding.* = .{};
        return .{
            .allocator = allocator,
            .registry = registry,
            .bindings = bindings,
        };
    }

    pub fn deinit(self: *AbiRuntimeAdapter) void {
        self.allocator.free(self.bindings);
        self.* = undefined;
    }

    pub fn bindAppHandle(self: *AbiRuntimeAdapter, abi_handle: u64, runtime: identity.AppRuntimeHandle) !void {
        try validateHandle(abi_handle, runtime);

        self.lock.lock();
        defer self.lock.unlock();

        if (self.findIndexLocked(abi_handle)) |index| {
            const binding = self.bindings[index];
            if (binding.runtime.slot != runtime.slot) return AdapterError.BindingInUse;
            if (binding.runtime.generation != runtime.generation) return AdapterError.StaleGeneration;
            return AdapterError.BindingInUse;
        }

        var lease = self.registry.retain(runtime) catch |err| return mapRegistryError(err);
        defer lease.release();

        const index = self.findFreeIndexLocked() orelse return AdapterError.RegistryFull;
        self.bindings[index] = .{
            .used = true,
            .abi_handle = abi_handle,
            .runtime = runtime,
        };
    }

    pub fn unbindAppHandle(
        self: *AbiRuntimeAdapter,
        abi_handle: u64,
        runtime: identity.AppRuntimeHandle,
    ) !void {
        try validateHandle(abi_handle, runtime);

        self.lock.lock();
        defer self.lock.unlock();

        const index = self.findIndexLocked(abi_handle) orelse return AdapterError.RuntimeNotFound;
        const binding = self.bindings[index];
        if (binding.runtime.slot != runtime.slot) return AdapterError.HandleTypeMismatch;
        if (binding.runtime.generation != runtime.generation) return AdapterError.StaleGeneration;
        self.bindings[index] = .{};
    }

    pub fn retainAppHandle(self: *AbiRuntimeAdapter, abi_handle: u64) !RuntimeLease {
        if (abi_handle == 0) return AdapterError.InvalidHandle;

        self.lock.lock();
        defer self.lock.unlock();

        const index = self.findIndexLocked(abi_handle) orelse return AdapterError.RuntimeNotFound;
        const binding = self.bindings[index];
        const registry_lease = self.registry.retain(binding.runtime) catch |err| return mapRegistryError(err);
        return .{
            .registry_lease = registry_lease,
            .handle = binding.runtime,
        };
    }

    fn validateHandle(abi_handle: u64, runtime: identity.AppRuntimeHandle) AdapterError!void {
        if (abi_handle == 0) return AdapterError.InvalidHandle;
        if (runtime.generation == 0) return AdapterError.StaleGeneration;
    }

    fn findIndexLocked(self: *const AbiRuntimeAdapter, abi_handle: u64) ?usize {
        for (self.bindings, 0..) |binding, index| {
            if (binding.used and binding.abi_handle == abi_handle) return index;
        }
        return null;
    }

    fn findFreeIndexLocked(self: *const AbiRuntimeAdapter) ?usize {
        for (self.bindings, 0..) |binding, index| {
            if (!binding.used) return index;
        }
        return null;
    }

    fn mapRegistryError(err: anyerror) AdapterError {
        return switch (err) {
            error.RuntimeNotFound => AdapterError.RuntimeNotFound,
            error.RuntimeNotReady => AdapterError.RuntimeNotReady,
            error.RegistryFull => AdapterError.RegistryFull,
            else => AdapterError.RuntimeNotFound,
        };
    }
};
