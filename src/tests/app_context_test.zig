//! app_context 内联测试外迁（批次 1）
const std = @import("std");
const completion = @import("../core/completion.zig");
const app_handle_mod = @import("../runtime/app/app_handle.zig");
const app_runtime_mod = @import("../runtime/app/app_runtime.zig");
const runtime_debug_mod = @import("../runtime/core/runtime_debug.zig");
const app_context = @import("../runtime/app/app_context.zig");

const AppContext = app_context.AppContext;
const AppStackManager = app_context.AppStackManager;
test "app_context: AppContext primary completion bypasses deferred completion" {
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 20, 1);
    const runtime = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 720, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 720, runtime);
    defer ctx.deinit();

    const blocked = completion.Completion{ .typ = .recv_ready, .conn_id = 0x7201 };
    ctx.deferCompletion(blocked);
    try std.testing.expect(ctx.completion_queue.push(.{
        .typ = .accept_ready,
        .listener_id = 0x7202,
    }));

    try std.testing.expectEqual(blocked, ctx.popDeferredCompletion().?);
    try std.testing.expectEqual(@as(u64, 0x7202), ctx.popPrimaryCompletion().?.listener_id.?);
}

test "app_context: AppContext deferred completion remains retryable after primary scan" {
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 21, 1);
    const runtime = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 721, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 721, runtime);
    defer ctx.deinit();

    const blocked = completion.Completion{ .typ = .closed, .conn_id = 0x7211 };
    ctx.deferCompletion(blocked);
    const primary = completion.Completion{ .typ = .accept_ready, .listener_id = 0x7212 };
    try std.testing.expect(ctx.completion_queue.push(primary));

    const retry = ctx.popDeferredCompletion() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(blocked, retry);
    ctx.deferCompletion(retry);
    try std.testing.expectEqual(primary, ctx.popPrimaryCompletion().?);
    try std.testing.expectEqual(blocked, ctx.popCompletion().?);
}

test "app_context: AppContext runtime data lease is admitted and released exactly once" {
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 23, 1);
    const runtime = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 723, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 723, runtime);
    defer ctx.deinit();

    const engine = runtime.protocol.context.protocolEngine() orelse return error.TestUnexpectedResult;
    const source = try engine.pool.alloc(@intCast(runtime.runtime_id), 5);
    defer engine.pool.free(source);
    source.data_off = engine.pool.packet_headroom;
    source.data_len = 5;
    @memcpy(source.buf_addr[source.data_off .. source.data_off + 5], "lease");
    const stable = try runtime.cloneRuntimePacket(source);
    const lease = AppContext.RuntimePacketLease{
        .runtime = runtime.runtimeHandle(),
        .packet = stable,
        .lease_id = stable.lease_id,
    };
    try std.testing.expect(ctx.admitRuntimeLease(lease.lease_id));
    try std.testing.expect(ctx.beginRuntimeDataDelivery(lease.lease_id));
    try std.testing.expect(ctx.requeueRuntimeLease(lease.lease_id));
    try std.testing.expect(ctx.beginRuntimeDataDelivery(lease.lease_id));
    ctx.releaseRuntimeLease(lease);
    ctx.releaseRuntimeLease(lease);
    ctx.drainRuntimeReleases();
    try std.testing.expectEqual(@as(u64, 1), ctx.path_runtime_lease_release_duplicates.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), ctx.runtime_lease_states.count());
}

test "app_context: AppStackManager debug snapshot uses slot and generation identity" {
    var manager = AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 5, 9);
    const stack = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 701, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 701, stack);
    try manager.registerAppStack(701, ctx);
    try manager.bindPortToApp(701, 27001);
    var out: [1]runtime_debug_mod.DebugAppRuntimeInfo = undefined;
    try std.testing.expectEqual(@as(usize, 1), manager.debugAppRuntimes(out[0..]));
    try std.testing.expectEqual(@as(u32, 701), out[0].app_id);
    try std.testing.expectEqual(handle.slot, out[0].runtime_slot);
    try std.testing.expectEqual(handle.generation, out[0].generation);
    try std.testing.expectEqual(@as(usize, 1), out[0].port_count);
    const removed = manager.unregisterAppStack(701) orelse return error.TestUnexpectedResult;
    removed.deinit();
}

test "app_context: AppStackManager fast retained lookup rejects stale and revoked runtime" {
    var manager = AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 6, 11);
    const stack = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 702, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 702, stack);
    try manager.registerAppStack(702, ctx);

    const retained = manager.getAppContextForRuntimeHandleRetainedFast(handle) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(ctx, retained);
    try std.testing.expectEqual(@as(u32, 1), ctx.ingress_refs.load(.acquire));
    retained.releaseIngress();

    const stale = try app_handle_mod.AppRuntimeHandle.init(handle.slot, 10);
    try std.testing.expect(manager.getAppContextForRuntimeHandleRetainedFast(stale) == null);

    const removed = manager.unregisterAppStack(702) orelse return error.TestUnexpectedResult;
    try std.testing.expect(manager.getAppContextForRuntimeHandleRetainedFast(handle) == null);
    removed.deinit();
}

test "app_context: opaque retained context outlives revocation until reader releases" {
    const Probe = struct {
        ctx: *AppContext,
        stopped: std.atomic.Value(bool) = .init(false),
        drained: std.atomic.Value(bool) = .init(false),

        fn destroy(self: *@This()) void {
            _ = self.ctx.stopIngress();
            self.stopped.store(true, .release);
            self.ctx.waitForIngress();
            self.drained.store(true, .release);
            self.ctx.deinit();
        }
    };
    var manager = AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var table = app_handle_mod.OpaqueHandleTable.init(std.testing.allocator);
    defer table.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 7, 12);
    const stack = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 703, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 703, stack);
    try manager.registerAppStack(703, ctx);
    const token = try table.bind(handle, .conn, 0, 77);
    const binding = table.resolve(token).?;
    const retained = manager.getAppContextForRuntimeHandleRetainedFast(binding.runtime).?;
    const removed = manager.unregisterAppStack(703).?;
    table.unbindRuntime(handle);
    var probe = Probe{ .ctx = removed };
    const destroyer = std.Thread.spawn(.{}, Probe.destroy, .{&probe}) catch |err| {
        retained.releaseIngress();
        removed.deinit();
        return err;
    };
    while (!probe.stopped.load(.acquire)) std.atomic.spinLoopHint();
    // 在保留期间记录观察结果，但在任何断言失败之前释放/join，
    // 这样失败的测试不会搁置 teardown 线程。
    const blocked = !probe.drained.load(.acquire);
    const identity = retained.stack_runtime.runtimeHandle();
    const refs = retained.ingress_refs.load(.acquire);
    const revoked = manager.getAppContextForRuntimeHandleRetainedFast(handle) == null;
    const stale = table.resolve(token) == null;
    retained.releaseIngress();
    destroyer.join();
    try std.testing.expect(blocked);
    try std.testing.expectEqual(handle, identity);
    try std.testing.expectEqual(@as(u32, 1), refs);
    try std.testing.expect(revoked and stale);
    try std.testing.expect(probe.drained.load(.acquire));
}

test "app_context: ARP reply publication races context teardown safely" {
    const Publisher = struct {
        manager: *AppStackManager,
        started: std.atomic.Value(bool) = .init(false),
        stop: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.started.store(true, .release);
            while (!self.stop.load(.acquire)) {
                self.manager.publishArpReply(0x0a000002, .{ 2, 3, 4, 5, 6, 7 }, 0x0a000001, .{ 2, 0, 0, 0, 0, 1 }, 1);
            }
        }
    };
    var manager = AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try app_handle_mod.AppRuntimeHandle.init(AppStackManager.RUNTIME_ID_BASE + 8, 14);
    const stack = try app_runtime_mod.AppRuntime.createWithHandle(std.testing.allocator, 704, handle, cfg);
    const ctx = try AppContext.init(std.testing.allocator, 704, stack);
    try manager.registerAppStack(704, ctx);
    var publisher = Publisher{ .manager = &manager };
    const thread = try std.Thread.spawn(.{}, Publisher.run, .{&publisher});
    while (!publisher.started.load(.acquire)) std.atomic.spinLoopHint();
    const removed = manager.unregisterAppStack(704).?;
    removed.deinit();
    publisher.stop.store(true, .release);
    thread.join();
    try std.testing.expect(manager.getAppContextForRuntimeHandleRetainedFast(handle) == null);
}

test "app_context: runtime slot reuse advances generation" {
    var manager = AppStackManager.init(std.testing.allocator);
    const first = try manager.allocateRuntimeHandle(4);
    manager.releaseRuntimeHandle(first);
    const second = try manager.allocateRuntimeHandle(4);
    try std.testing.expectEqual(first.slot, second.slot);
    try std.testing.expect(second.generation != first.generation);
    try std.testing.expectEqual(@as(u64, 2), second.generation);
}

test "app_context: app runtime IDs use a namespace separate from IO shards" {
    var manager = AppStackManager.init(std.testing.allocator);
    const first = try manager.allocateRuntimeId(4);
    const second = try manager.allocateRuntimeId(4);
    try std.testing.expectEqual(AppStackManager.RUNTIME_ID_BASE, first);
    try std.testing.expectEqual(AppStackManager.RUNTIME_ID_BASE + 1, second);
}

test "app_context: two Apps isolate ports and unregister independently" {
    var manager = AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;

    const runtime_a = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 101, AppStackManager.RUNTIME_ID_BASE, cfg);
    const runtime_b = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 102, AppStackManager.RUNTIME_ID_BASE + 1, cfg);
    const ctx_a = try AppContext.init(std.testing.allocator, 101, runtime_a);
    const ctx_b = try AppContext.init(std.testing.allocator, 102, runtime_b);

    try manager.registerAppStack(101, ctx_a);
    try manager.registerAppStack(102, ctx_b);
    try manager.bindPortToApp(101, 20080);
    try manager.bindPortToApp(102, 20081);
    try std.testing.expectError(error.AddressInUse, manager.bindPortToApp(102, 20080));
    try std.testing.expectEqual(ctx_a, manager.getAppContextForPort(20080));
    try std.testing.expectEqual(ctx_b, manager.getAppContextForPort(20081));

    const removed_a = manager.unregisterAppStack(101) orelse return error.TestUnexpectedResult;
    removed_a.deinit();
    try std.testing.expect(manager.getAppContextForPort(20080) == null);
    try std.testing.expectEqual(ctx_b, manager.getAppContextForPort(20081));

    const removed_b = manager.unregisterAppStack(102) orelse return error.TestUnexpectedResult;
    removed_b.deinit();
}

test "app_context: unbinding a port removes stale ownership before port reuse" {
    var manager = AppStackManager.init(std.testing.allocator);
    defer manager.deinit();
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;

    const runtime_a = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 201, AppStackManager.RUNTIME_ID_BASE + 2, cfg);
    const runtime_b = try app_runtime_mod.AppRuntime.create(std.testing.allocator, 202, AppStackManager.RUNTIME_ID_BASE + 3, cfg);
    const ctx_a = try AppContext.init(std.testing.allocator, 201, runtime_a);
    const ctx_b = try AppContext.init(std.testing.allocator, 202, runtime_b);
    try manager.registerAppStack(201, ctx_a);
    try manager.registerAppStack(202, ctx_b);

    try manager.bindPortToApp(201, 21080);
    manager.unbindPort(21080);
    try manager.bindPortToApp(202, 21080);

    const removed_a = manager.unregisterAppStack(201) orelse return error.TestUnexpectedResult;
    removed_a.deinit();
    try std.testing.expectEqual(ctx_b, manager.getAppContextForPort(21080));

    const removed_b = manager.unregisterAppStack(202) orelse return error.TestUnexpectedResult;
    removed_b.deinit();
}
