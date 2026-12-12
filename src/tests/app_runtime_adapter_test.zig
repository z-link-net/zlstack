//! AppRuntime ABI 适配器测试模块
const std = @import("std");
const app_runtime = @import("../runtime/app/app_runtime.zig");
const app_runtime_registry = @import("../runtime/app/app_runtime_registry.zig");
const identity = @import("../runtime/core/object_identity.zig");
const adapter_mod = @import("../abi/app_runtime_adapter.zig");

const AbiRuntimeAdapter = adapter_mod.AbiRuntimeAdapter;

test "app_runtime_adapter: adapter resolves only the current AppRuntime generation" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    const handle = try identity.AppRuntimeHandle.init(0x8000, 4);
    const runtime: *app_runtime.AppRuntime = @ptrFromInt(0x1000);
    try registry.register(handle, runtime);
    try registry.activate(handle);
    try adapter.bindAppHandle(0x1111, handle);

    var lease = try adapter.retainAppHandle(0x1111);
    defer lease.release();
    try std.testing.expectEqual(handle, lease.handle);
    try std.testing.expectEqual(runtime, lease.runtime());
    try std.testing.expectError(error.StaleGeneration, adapter.bindAppHandle(0x1111, try identity.AppRuntimeHandle.init(0x8000, 5)));
}

test "app_runtime_adapter: adapter rejects handles while runtime drains" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();
    const handle = try identity.AppRuntimeHandle.init(0x8001, 1);
    try registry.register(handle, @ptrFromInt(0x2000));
    try registry.activate(handle);
    try adapter.bindAppHandle(0x2222, handle);
    try registry.beginDrain(handle);
    try std.testing.expectError(error.RuntimeNotReady, adapter.retainAppHandle(0x2222));
}

test "app_runtime_adapter: adapter rejects a stale binding after AppRuntime slot reuse" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    const first = try identity.AppRuntimeHandle.init(0x8500, 1);
    const second = try identity.AppRuntimeHandle.init(0x8500, 2);
    const first_runtime: *app_runtime.AppRuntime = @ptrFromInt(0x3100);
    const second_runtime: *app_runtime.AppRuntime = @ptrFromInt(0x3200);
    const abi_handle: u64 = 0x2525;

    try registry.register(first, first_runtime);
    try registry.activate(first);
    try adapter.bindAppHandle(abi_handle, first);

    try registry.beginDrain(first);
    try std.testing.expectEqual(first_runtime, (try registry.destroyAfterQuiescence(first)).?);
    try registry.register(second, second_runtime);
    try registry.activate(second);

    // 旧 ABI token 不得在复用的槽位中保留替换后的 runtime。
    try std.testing.expectError(error.RuntimeNotFound, adapter.retainAppHandle(abi_handle));
    try std.testing.expectError(error.StaleGeneration, adapter.bindAppHandle(abi_handle, second));

    // 显式移除陈旧绑定后，新代次才能绑定。
    try adapter.unbindAppHandle(abi_handle, first);
    try adapter.bindAppHandle(abi_handle, second);
    var lease = try adapter.retainAppHandle(abi_handle);
    defer lease.release();
    try std.testing.expectEqual(second, lease.handle);
    try std.testing.expectEqual(second_runtime, lease.runtime());
}

test "app_runtime_adapter: adapter reports RegistryFull when binding capacity is exhausted" {
    const capacity = AbiRuntimeAdapter.BINDING_CAPACITY;
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, capacity + 1);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    var index: usize = 0;
    while (index < capacity) : (index += 1) {
        const handle = try identity.AppRuntimeHandle.init(@intCast(index + 0x1000), 1);
        const runtime: *app_runtime.AppRuntime = @ptrFromInt(@as(usize, 0x1000_0000) + index * 0x1000);
        const abi_handle: u64 = 0x1000_0000 + @as(u64, index);
        try registry.register(handle, runtime);
        try registry.activate(handle);
        try adapter.bindAppHandle(abi_handle, handle);
    }

    const extra_handle = try identity.AppRuntimeHandle.init(@intCast(capacity + 0x1000), 1);
    try registry.register(extra_handle, @ptrFromInt(0x2000_0000));
    try registry.activate(extra_handle);
    try std.testing.expectError(error.RegistryFull, adapter.bindAppHandle(0x2000_0000, extra_handle));
}

test "app_runtime_adapter: adapter unbind permits a fresh binding" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 2);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    const first = try identity.AppRuntimeHandle.init(0x8100, 1);
    const second = try identity.AppRuntimeHandle.init(0x8101, 1);
    try registry.register(first, @ptrFromInt(0x3000));
    try registry.activate(first);
    try registry.register(second, @ptrFromInt(0x4000));
    try registry.activate(second);

    try adapter.bindAppHandle(0x3333, first);
    try adapter.unbindAppHandle(0x3333, first);
    try std.testing.expectError(error.RuntimeNotFound, adapter.retainAppHandle(0x3333));

    try adapter.bindAppHandle(0x3333, second);
    var lease = try adapter.retainAppHandle(0x3333);
    defer lease.release();
    try std.testing.expectEqual(second, lease.handle);
}

test "app_runtime_adapter: adapter rejects unbind from a different runtime" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    const current = try identity.AppRuntimeHandle.init(0x8200, 7);
    const wrong_slot = try identity.AppRuntimeHandle.init(0x8201, 7);
    const stale_generation = try identity.AppRuntimeHandle.init(0x8200, 8);
    try registry.register(current, @ptrFromInt(0x5000));
    try registry.activate(current);
    try adapter.bindAppHandle(0x4444, current);

    try std.testing.expectError(error.HandleTypeMismatch, adapter.unbindAppHandle(0x4444, wrong_slot));
    try std.testing.expectError(error.StaleGeneration, adapter.unbindAppHandle(0x4444, stale_generation));

    var lease = try adapter.retainAppHandle(0x4444);
    lease.release();
    try adapter.unbindAppHandle(0x4444, current);
}

test "app_runtime_adapter: adapter retain and release returns registry refcount to zero" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    const handle = try identity.AppRuntimeHandle.init(0x8300, 1);
    try registry.register(handle, @ptrFromInt(0x6000));
    try registry.activate(handle);
    try adapter.bindAppHandle(0x5555, handle);
    try std.testing.expectEqual(@as(u32, 0), registry.refCount(handle).?);

    var lease = try adapter.retainAppHandle(0x5555);
    try std.testing.expectEqual(@as(u32, 1), registry.refCount(handle).?);
    lease.release();
    try std.testing.expectEqual(@as(u32, 0), registry.refCount(handle).?);
}

const ConcurrentRetainContext = struct {
    adapter: *AbiRuntimeAdapter,
    abi_handle: u64,
    iterations: usize,
    failures: *std.atomic.Value(u32),

    fn run(context: @This()) void {
        var iteration: usize = 0;
        while (iteration < context.iterations) : (iteration += 1) {
            var lease = context.adapter.retainAppHandle(context.abi_handle) catch {
                _ = context.failures.fetchAdd(1, .acq_rel);
                continue;
            };
            lease.release();
        }
    }
};

test "app_runtime_adapter: adapter retain and release is safe across concurrent callers" {
    var registry = try app_runtime_registry.AppRuntimeRegistry.init(std.testing.allocator, 1);
    defer registry.deinit();
    var adapter = try AbiRuntimeAdapter.init(std.testing.allocator, &registry, null);
    defer adapter.deinit();

    const handle = try identity.AppRuntimeHandle.init(0x8400, 1);
    try registry.register(handle, @ptrFromInt(0x7000));
    try registry.activate(handle);
    try adapter.bindAppHandle(0x6666, handle);

    var failures = std.atomic.Value(u32).init(0);
    const context = ConcurrentRetainContext{
        .adapter = &adapter,
        .abi_handle = 0x6666,
        .iterations = 256,
        .failures = &failures,
    };
    var threads: [4]std.Thread = undefined;
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, ConcurrentRetainContext.run, .{context});
    }
    for (threads) |thread| thread.join();

    try std.testing.expectEqual(@as(u32, 0), failures.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), registry.refCount(handle).?);
}
