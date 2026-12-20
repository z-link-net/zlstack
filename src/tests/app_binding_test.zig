//! App 绑定生命周期测试模块
const std = @import("std");
const config_mod = @import("../config.zig");
const zabi = @import("zlstack_abi");
const app_context = @import("../runtime/app/app_context.zig");
const io_manager = @import("../runtime/core/io_manager.zig");
const ingress_router = @import("../runtime/datapath/ingress_router.zig");
const app_runtime_probe = @import("support/app_runtime_probe.zig");
test "app_binding: AppRuntime V2 register and first bind have separate IoPlane phases" {
    var probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();

    const registered = try probe.registerApp(1001);
    try probe.expectRegisteredState(registered, 19090);

    const first = try probe.bindPort(registered, 19090);
    try std.testing.expect(first.listener != zabi.Handle.INVALID);
    try probe.expectBoundState(registered, 19090, first.listener);
    try std.testing.expectEqual(registered.handle, first.handle);

    const second = try probe.bindPort(registered, 19091);
    try std.testing.expectEqual(registered.handle, second.handle);
    try std.testing.expectEqual(@as(usize, 1), probe.ioPlaneCount());
}

test "app_binding: bind conflict does not start a second or premature IoPlane" {
    var probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer probe.deinit();

    const first = try probe.registerApp(1010);
    _ = try probe.bindPort(first, 19100);
    const second = try probe.registerApp(1011);

    try std.testing.expectError(error.AddressInUse, probe.bindPort(second, 19100));
    try std.testing.expectEqual(@as(usize, 1), probe.ioPlaneCount());
    try std.testing.expect(!second.context.stack_runtime.ownsListenerPort(19100));
    try std.testing.expectEqual(first.context, probe.manager.getAppContextForPort(19100));
}

test "app_binding: register-time runtime owns full identity before listener bind without IoPlane" {
    const manager_io = io_manager.getIoManager();
    try std.testing.expect(manager_io.plane == null);

    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();

    const handle = try manager.allocateRuntimeHandle(1);
    const context = try manager.createAppContextWithHandle(900, handle, &config_mod.global);
    defer {
        if (manager.unregisterAppStack(900)) |removed| removed.deinit();
    }

    try std.testing.expect(context.stack_runtime.protocolEngine() != null);
    try std.testing.expect(context.stack_runtime.protocol.identity().same(handle));
    try std.testing.expectEqual(context, manager.getAppContextForRuntimeHandle(handle));
    try std.testing.expect(!context.stack_runtime.ownsListenerPort(19090));
    try std.testing.expect(manager.getAppContextForPort(19090) == null);
    try std.testing.expect(manager_io.plane == null);
}

test "app_binding: runtime creation rollback releases reserved slot and context lookup" {
    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();

    const first_handle = try manager.allocateRuntimeHandle(1);
    _ = try manager.createAppContextWithHandle(901, first_handle, &config_mod.global);
    defer {
        if (manager.unregisterAppStack(901)) |removed| removed.deinit();
    }

    const rejected_handle = try manager.allocateRuntimeHandle(1);
    try std.testing.expectError(
        error.AppIdInUse,
        manager.createAppContextWithHandle(901, rejected_handle, &config_mod.global),
    );
    try std.testing.expect(manager.getAppContextForRuntimeHandle(rejected_handle) == null);

    const recycled_handle = try manager.allocateRuntimeHandle(1);
    try std.testing.expectEqual(rejected_handle.slot, recycled_handle.slot);
    try std.testing.expect(recycled_handle.generation != rejected_handle.generation);
    manager.releaseRuntimeHandle(recycled_handle);
}

test "app_binding: old App cannot remove replacement App port projection" {
    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;

    const old_handle = try manager.allocateRuntimeHandle(1);
    const old_runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 910, old_handle, cfg);
    const old_ctx = try app_context.AppContext.init(std.testing.allocator, 910, old_runtime);
    try manager.registerAppStack(910, old_ctx);
    try manager.bindPortToApp(910, 19100);
    try manager.unbindPortForApp(910, 19100);

    const new_handle = try manager.allocateRuntimeHandle(1);
    const new_runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 911, new_handle, cfg);
    const new_ctx = try app_context.AppContext.init(std.testing.allocator, 911, new_runtime);
    try manager.registerAppStack(911, new_ctx);
    try manager.bindPortToApp(911, 19100);

    try std.testing.expectError(error.NotOwner, manager.unbindPortForApp(910, 19100));
    try std.testing.expectEqual(new_ctx, manager.getAppContextForPort(19100));
}

test "app_binding: bind partial failure rolls back Router listener and runtime only" {
    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var router = try ingress_router.IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;

    const first_handle = try manager.allocateRuntimeHandle(1);
    const first_runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 930, first_handle, cfg);
    const first_ctx = try app_context.AppContext.init(std.testing.allocator, 930, first_runtime);
    try manager.registerAppStack(930, first_ctx);
    try manager.bindPortToApp(930, 19110);

    const second_handle = try manager.allocateRuntimeHandle(1);
    const second_runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 931, second_handle, cfg);
    const second_ctx = try app_context.AppContext.init(std.testing.allocator, 931, second_runtime);
    try manager.registerAppStack(931, second_ctx);

    // Router 尚无监听器，而 Manager 投影归
    // App A 所有。这验证了 Router bind 之后的部分发布回滚。
    try router.registerRuntime(second_handle, 0);
    try router.bindListener(.tcp(19110), second_handle);
    try std.testing.expectError(error.AddressInUse, manager.projectPortForHandle(931, 19110, second_handle));
    try router.unbindListener(.tcp(19110), second_handle);
    try router.unregisterRuntime(second_handle);

    try std.testing.expect(router.lookupListener(.tcp(19110)) == null);
    try std.testing.expect(!router.hasRuntime(second_handle));
    try std.testing.expectEqual(first_ctx, manager.getAppContextForPort(19110));
    _ = manager.unregisterAppStack(931);
    second_ctx.deinit();
    const removed = manager.unregisterAppStack(930) orelse return error.TestUnexpectedResult;
    removed.deinit();
}

test "app_binding: duplicate bind preserves the existing AppRuntime listener" {
    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try manager.allocateRuntimeHandle(1);
    const runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 932, handle, cfg);
    const ctx = try app_context.AppContext.init(std.testing.allocator, 932, runtime);
    try manager.registerAppStack(932, ctx);

    const first = try runtime.listen(19111);
    // 重复绑定会在调用 handler 中的 listen 之前被拒绝。现有
    // 对象保持有效，并且是唯一的监听器投影。
    try std.testing.expect(ctx.stack_runtime.ownsListenerPort(19111));
    try std.testing.expectEqual(first, try runtime.listen(19111));
    runtime.closeListener(first);
    const removed = manager.unregisterAppStack(932) orelse return error.TestUnexpectedResult;
    removed.deinit();
}

test "app_binding: listener close removes route but keeps established flow affinity" {
    var router = try ingress_router.IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const handle = try ingress_router.AppRuntimeHandle.init(933, 1);
    const listener = ingress_router.ListenerKey.tcp(19112);
    const flow = ingress_router.FlowKey.ipv4(1, 5000, 2, 19112, 6);
    try router.registerRuntime(handle, 0);
    try router.bindListener(listener, handle);
    try std.testing.expectEqual(ingress_router.RouteDecision{ .routed = handle }, router.decideNew(flow, listener));
    try router.unbindListener(listener, handle);
    try std.testing.expect(router.lookupListener(listener) == null);
    try std.testing.expectEqual(handle, router.lookupExisting(flow).?);
}

test "app_binding: App teardown revokes routes before runtime slot generation reuse" {
    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var router = try ingress_router.IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try manager.allocateRuntimeHandle(1);
    const runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 934, handle, cfg);
    const ctx = try app_context.AppContext.init(std.testing.allocator, 934, runtime);
    try manager.registerAppStack(934, ctx);
    try manager.bindPortToApp(934, 19113);
    try router.registerRuntime(handle, 0);
    try router.bindListener(.tcp(19113), handle);
    const flow = ingress_router.FlowKey.ipv4(1, 5001, 2, 19113, 6);
    _ = router.decideNew(flow, .tcp(19113));

    try router.unregisterRuntime(handle);
    try manager.unbindPortForHandle(934, 19113, handle);
    const removed = manager.unregisterAppStack(934) orelse return error.TestUnexpectedResult;
    removed.deinit();
    try std.testing.expect(router.lookupListener(.tcp(19113)) == null);
    try std.testing.expect(router.lookupExisting(flow) == null);
    const replacement = try manager.allocateRuntimeHandle(1);
    try std.testing.expectEqual(handle.slot, replacement.slot);
    try std.testing.expect(replacement.generation != handle.generation);
    manager.releaseRuntimeHandle(replacement);
}

test "app_binding: stale generation close cannot remove replacement projection" {
    var manager = app_context.AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const old_handle = try manager.allocateRuntimeHandle(1);
    const old_runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 935, old_handle, cfg);
    const old_ctx = try app_context.AppContext.init(std.testing.allocator, 935, old_runtime);
    try manager.registerAppStack(935, old_ctx);
    try manager.bindPortToApp(935, 19114);
    const new_handle = try manager.allocateRuntimeHandle(1);
    const new_runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(std.testing.allocator, 936, new_handle, cfg);
    const new_ctx = try app_context.AppContext.init(std.testing.allocator, 936, new_runtime);
    try manager.registerAppStack(936, new_ctx);
    try manager.unbindPortForHandle(935, 19114, old_handle);
    try manager.bindPortToApp(936, 19114);
    try std.testing.expectError(error.NotOwner, manager.unbindPortForHandle(935, 19114, old_handle));
    try std.testing.expectEqual(new_ctx, manager.getAppContextForPort(19114));
    _ = manager.unregisterAppStack(935);
    old_ctx.deinit();
    const removed = manager.unregisterAppStack(936) orelse return error.TestUnexpectedResult;
    removed.deinit();
}
