//! ingress_router 内联测试外迁（批次 1）
const std = @import("std");
const rx_batch_mod = @import("../runtime/datapath/rx_batch.zig");
const execution_paths = @import("../observability/execution_path_counters.zig");
const ingress_router = @import("../runtime/datapath/ingress_router.zig");

const AppRuntimeHandle = ingress_router.AppRuntimeHandle;
const RouteRejectReason = ingress_router.RouteRejectReason;
const FlowKey = ingress_router.FlowKey;
const ListenerKey = ingress_router.ListenerKey;
const RouteDecision = ingress_router.RouteDecision;
const RouteDecisionWithPublication = ingress_router.RouteDecisionWithPublication;
const IngressRouter = ingress_router.IngressRouter;
const findCollision = ingress_router.findCollision;
const monotonicNowNs = ingress_router.monotonicNowNs;

test "ingress_router: IngressRouterexisting flow bypasses listener selection" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const first = try AppRuntimeHandle.init(1, 1);
    const second = try AppRuntimeHandle.init(2, 1);
    try router.registerRuntime(first, 1);
    try router.registerRuntime(second, 1);
    try router.bindListener(ListenerKey.tcp(80), first);
    const key = FlowKey.ipv4(0x0A000001, 45000, 0x0A000002, 80, 6);
    try std.testing.expectEqual(first, try router.chooseNew(key, ListenerKey.tcp(80)));
    try router.unbindListener(ListenerKey.tcp(80), first);
    try router.bindListener(ListenerKey.tcp(80), second);
    try std.testing.expectEqual(first, try router.chooseNew(key, ListenerKey.tcp(80)));
}

test "ingress_router: IngressRouternew flow binds listener and reverse tuple resolves same route" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(7, 3);
    try router.registerRuntime(runtime, 4);
    try router.bindListener(ListenerKey.tcp(8080), runtime);
    const forward = FlowKey.ipv4(0x0A000002, 45000, 0x0A000001, 8080, 6);
    const reverse = FlowKey.ipv4(0x0A000001, 8080, 0x0A000002, 45000, 6);
    try std.testing.expect(forward.eql(reverse));
    try std.testing.expectEqual(runtime, try router.chooseNew(forward, ListenerKey.tcp(8080)));
    try std.testing.expectEqual(runtime, router.lookupExisting(reverse).?);
}

test "ingress_router: IngressRouterunhealthy runtime and stale target fail closed" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(8, 4);
    try router.registerRuntime(runtime, 0);
    try router.bindListener(ListenerKey.tcp(443), runtime);
    try router.setRuntimeHealth(runtime, false, 99);
    try std.testing.expectError(error.RuntimeUnavailable, router.chooseNew(FlowKey.ipv4(1, 1, 2, 443, 6), ListenerKey.tcp(443)));
    try std.testing.expectEqual(rx_batch_mod.Reason.runtime_unavailable, router.failureReason());
    try router.setRuntimeHealth(runtime, true, 0);
    try router.unbindListener(ListenerKey.tcp(443), runtime);
    const stale = try AppRuntimeHandle.init(8, 5);
    try std.testing.expectError(error.StaleGeneration, router.bindListener(ListenerKey.tcp(443), stale));
    try std.testing.expectError(error.StaleGeneration, router.setRuntimeHealth(stale, true, 0));
    try std.testing.expectError(error.StaleGeneration, router.unregisterRuntime(stale));
}

test "ingress_router: IngressRouter records missing listener failure reason" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(10, 1);
    try router.registerRuntime(runtime, 0);
    const decision = router.decideNew(FlowKey.ipv4(1, 1000, 2, 8080, 6), ListenerKey.tcp(8080));
    try std.testing.expectEqual(RouteDecision.no_listener, decision);
    try std.testing.expectEqual(rx_batch_mod.Reason.no_listener, router.failureReason());
}

test "ingress_router: IngressRouterflow expiry removes routes and capacity rejects without leak" {
    var router = try IngressRouter.init(std.testing.allocator, 2);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(9, 1);
    try router.registerRuntime(runtime, 0);
    try router.bindListener(ListenerKey.udp(9000), runtime);
    _ = try router.chooseNew(FlowKey.ipv4(1, 10, 2, 9000, 17), ListenerKey.udp(9000));
    _ = try router.chooseNew(FlowKey.ipv4(1, 11, 2, 9000, 17), ListenerKey.udp(9000));
    try std.testing.expectEqual(@as(usize, 2), router.flowCount());
    try std.testing.expectError(error.FlowTableFull, router.chooseNew(FlowKey.ipv4(1, 12, 2, 9000, 17), ListenerKey.udp(9000)));
    try std.testing.expectEqual(@as(usize, 2), router.expireIdle(std.math.maxInt(u64), 1, 2));
    try std.testing.expectEqual(@as(usize, 0), router.flowCount());
}

test "ingress_router: IngressRouterflow tombstone preserves collision-chain lookup" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(10, 1);
    try router.registerRuntime(runtime, 0);
    const keys = findCollision(8);
    try router.publishFlow(keys.first, runtime);
    try router.publishFlow(keys.second, runtime);
    try router.removeFlow(keys.first, runtime);
    try std.testing.expectEqual(@as(usize, 1), router.flowCount());
    try std.testing.expectEqual(runtime, router.lookupExisting(keys.second).?);
}

test "ingress_router: IngressRouterremove flow requires matching full runtime handle" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(11, 7);
    const stale = try AppRuntimeHandle.init(11, 6);
    try router.registerRuntime(runtime, 0);
    const key = FlowKey.ipv4(1, 20, 2, 80, 6);
    try router.publishFlow(key, runtime);
    try std.testing.expectError(error.StaleGeneration, router.removeFlow(key, stale));
    try std.testing.expectEqual(@as(usize, 1), router.flowCount());
    try router.removeFlow(key, runtime);
    try std.testing.expectEqual(@as(usize, 0), router.flowCount());
}

test "ingress_router: IngressRouterunregister runtime removes listener and flow routes" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const old = try AppRuntimeHandle.init(12, 1);
    const replacement = try AppRuntimeHandle.init(12, 2);
    try router.registerRuntime(old, 0);
    try router.bindListener(ListenerKey.tcp(8081), old);
    const key = FlowKey.ipv4(1, 21, 2, 8081, 6);
    try router.publishFlow(key, old);
    try router.unregisterRuntime(old);
    try std.testing.expect(router.lookupListener(ListenerKey.tcp(8081)) == null);
    try std.testing.expect(router.lookupExisting(key) == null);
    try std.testing.expectEqual(@as(usize, 0), router.flowCount());
    try router.registerRuntime(replacement, 0);
    try router.bindListener(ListenerKey.tcp(8081), replacement);
}

test "ingress_router: IngressRoutersame-generation register does not heal unhealthy runtime" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(13, 4);
    try router.registerRuntime(runtime, 3);
    try router.setRuntimeHealth(runtime, false, 9);
    try router.registerRuntime(runtime, 1);
    try router.bindListener(ListenerKey.udp(8082), runtime);
    const decision = router.decideNew(FlowKey.ipv4(1, 22, 2, 8082, 17), ListenerKey.udp(8082));
    try std.testing.expectEqual(RouteDecision{ .rejected = error.RuntimeUnavailable }, decision);
}

test "ingress_router: IngressRouterdecide new distinguishes no listener, routed, and rejected" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(14, 1);
    const key = FlowKey.ipv4(1, 23, 2, 8083, 6);
    try std.testing.expectEqual(RouteDecision.no_listener, router.decideNew(key, ListenerKey.tcp(8083)));
    try router.registerRuntime(runtime, 0);
    try router.bindListener(ListenerKey.tcp(8083), runtime);
    try std.testing.expectEqual(RouteDecision{ .routed = runtime }, router.decideNew(key, ListenerKey.tcp(8083)));
    try router.setRuntimeHealth(runtime, false, 0);
    try std.testing.expectEqual(RouteDecision{ .rejected = error.RuntimeUnavailable }, router.decideNew(FlowKey.ipv4(1, 24, 2, 8083, 6), ListenerKey.tcp(8083)));
}

test "ingress_router: IngressRouter exposes new-flow publication ownership" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(159, 1);
    const listener = ListenerKey.tcp(9089);
    const key = FlowKey.ipv4(1, 19, 2, 9089, 6);
    try router.registerRuntime(runtime, 0);
    try router.bindListener(listener, runtime);

    const first = router.decideNewWithPublication(key, listener, 1_000_000_000);
    try std.testing.expectEqual(RouteDecision{ .routed = runtime }, first.decision);
    try std.testing.expect(first.published);
    const existing = router.decideNewWithPublication(key, listener, 1_000_000_000);
    try std.testing.expectEqual(RouteDecision{ .routed = runtime }, existing.decision);
    try std.testing.expect(!existing.published);
}

test "ingress_router: IngressRouter established flow uses the value snapshot fast path" {
    execution_paths.reset();
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(158, 1);
    const listener = ListenerKey.tcp(9088);
    const key = FlowKey.ipv4(1, 18, 2, 9088, 6);
    try router.registerRuntime(runtime, 0);
    try router.bindListener(listener, runtime);

    _ = router.decideNewWithPublication(key, listener, 1_000_000_000);
    const existing = router.decideNewWithPublication(key, listener, 1_000_000_000);
    try std.testing.expectEqual(RouteDecision{ .routed = runtime }, existing.decision);
    try std.testing.expectEqual(@as(u64, 1), execution_paths.snapshot().route_fast_hits);
    try std.testing.expectEqual(@as(u64, 1), execution_paths.snapshot().route_new_flow_slow_path);
    try std.testing.expectEqual(@as(u64, 0), execution_paths.snapshot().route_fast_path_lock_fallback);
    execution_paths.reset();
}

test "ingress_router: IngressRouter initial SYN replaces stale same-tuple route" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const old_runtime = try AppRuntimeHandle.init(164, 1);
    const new_runtime = try AppRuntimeHandle.init(165, 1);
    const listener = ListenerKey.tcp(9092);
    const key = FlowKey.ipv4(1, 23000, 2, 9092, 6);
    try router.registerRuntime(old_runtime, 0);
    try router.registerRuntime(new_runtime, 0);
    try router.bindListener(listener, old_runtime);
    try std.testing.expectEqual(RouteDecision{ .routed = old_runtime }, router.decideNew(key, listener));

    try router.unbindListener(listener, old_runtime);
    try router.bindListener(listener, new_runtime);
    const reused = router.decideNewConnectionWithPublication(key, listener, 1_000_000_000);
    try std.testing.expectEqual(RouteDecision{ .routed = new_runtime }, reused.decision);
    try std.testing.expect(reused.published);
    try std.testing.expectEqual(new_runtime, router.lookupExisting(key).?);
}

test "ingress_router: IngressRouter established fast path fails closed on health epoch change" {
    execution_paths.reset();
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(157, 1);
    const listener = ListenerKey.tcp(9087);
    const key = FlowKey.ipv4(1, 17, 2, 9087, 6);
    try router.registerRuntime(runtime, 0);
    try router.bindListener(listener, runtime);
    _ = router.decideNewWithPublication(key, listener, 1_000_000_000);

    try router.setRuntimeHealth(runtime, false, 1);
    const rejected = router.decideNewWithPublication(key, listener, 1_000_000_000);
    try std.testing.expectEqual(RouteDecision{ .rejected = error.RuntimeUnavailable }, rejected.decision);
    try std.testing.expectEqual(@as(u64, 1), execution_paths.snapshot().route_fast_path_lock_fallback);
    execution_paths.reset();
}

test "ingress_router: IngressRouter TCP and UDP listeners isolate same port" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const tcp_runtime = try AppRuntimeHandle.init(160, 1);
    const udp_runtime = try AppRuntimeHandle.init(161, 1);
    try router.registerRuntime(tcp_runtime, 0);
    try router.registerRuntime(udp_runtime, 0);
    try router.bindListener(ListenerKey.tcp(9090), tcp_runtime);
    try router.bindListener(ListenerKey.udp(9090), udp_runtime);

    const tcp_key = FlowKey.ipv4(1, 20, 2, 9090, 6);
    const udp_key = FlowKey.ipv4(1, 21, 2, 9090, 17);
    try std.testing.expectEqual(RouteDecision{ .routed = tcp_runtime }, router.decideNew(tcp_key, ListenerKey.tcp(9090)));
    try std.testing.expectEqual(RouteDecision{ .routed = udp_runtime }, router.decideNew(udp_key, ListenerKey.udp(9090)));
    try std.testing.expectEqual(tcp_runtime, router.lookupExisting(tcp_key).?);
    try std.testing.expectEqual(udp_runtime, router.lookupExisting(udp_key).?);
}

test "ingress_router: IngressRouter existing flow touch preserves affinity after listener rebind" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const first = try AppRuntimeHandle.init(162, 1);
    const second = try AppRuntimeHandle.init(163, 1);
    const listener = ListenerKey.tcp(9091);
    const key = FlowKey.ipv4(1, 22, 2, 9091, 6);
    try router.registerRuntime(first, 0);
    try router.registerRuntime(second, 0);
    try router.bindListener(listener, first);
    try std.testing.expectEqual(RouteDecision{ .routed = first }, router.decideNew(key, listener));
    try router.unbindListener(listener, first);
    try router.bindListener(listener, second);
    try std.testing.expectEqual(RouteDecision{ .routed = first }, router.decideNew(key, listener));
    try std.testing.expectEqual(first, router.lookupExisting(key).?);
}

test "ingress_router: IngressRouteractive flow touch prevents idle expiry" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(15, 1);
    const key = FlowKey.ipv4(1, 25, 2, 8084, 6);
    try router.registerRuntime(runtime, 0);
    try router.publishFlow(key, runtime);
    try std.testing.expect(router.touchFlow(key, 100));
    try std.testing.expectEqual(@as(usize, 0), router.expireIdle(150, 75, 8));
    try std.testing.expectEqual(@as(usize, 1), router.expireIdle(200, 75, 8));
    try std.testing.expect(!router.touchFlow(key, 300));
}

test "ingress_router: IngressRouterlookup refreshes active flow expiry timestamp" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const runtime = try AppRuntimeHandle.init(150, 1);
    const key = FlowKey.ipv4(1, 25, 2, 8084, 6);
    try router.registerRuntime(runtime, 0);
    try router.publishFlow(key, runtime);

    const before_lookup = monotonicNowNs();
    try std.testing.expectEqual(runtime, router.lookupExisting(key).?);
    // 查询时间戳不早于 before_lookup，因此该活动
    // 路由不得在捕获的瞬间过期。
    try std.testing.expectEqual(@as(usize, 0), router.expireIdle(before_lookup, 1, 8));
    try std.testing.expectEqual(@as(usize, 1), router.expireIdle(std.math.maxInt(u64), 1, 8));
}

test "ingress_router: IngressRouterdecide new remains affine across listener rebind" {
    var router = try IngressRouter.init(std.testing.allocator, 8);
    defer router.deinit();
    const first = try AppRuntimeHandle.init(16, 1);
    const second = try AppRuntimeHandle.init(17, 1);
    try router.registerRuntime(first, 0);
    try router.registerRuntime(second, 0);
    const listener = ListenerKey.tcp(8085);
    const existing_key = FlowKey.ipv4(1, 26, 2, 8085, 6);
    const new_key = FlowKey.ipv4(1, 27, 2, 8085, 6);
    try router.bindListener(listener, first);
    try std.testing.expectEqual(RouteDecision{ .routed = first }, router.decideNew(existing_key, listener));
    try router.unbindListener(listener, first);
    try router.bindListener(listener, second);
    try std.testing.expectEqual(RouteDecision{ .routed = first }, router.decideNew(existing_key, listener));
    try std.testing.expectEqual(RouteDecision{ .routed = second }, router.decideNew(new_key, listener));
}

test "ingress_router: IngressRouter SO_REUSEPORT multi-target distribution" {
    var router = try IngressRouter.init(std.testing.allocator, 256);
    defer router.deinit();
    const rt1 = try AppRuntimeHandle.init(21, 1);
    const rt2 = try AppRuntimeHandle.init(22, 1);
    try router.registerRuntime(rt1, 0);
    try router.registerRuntime(rt2, 0);

    const config_mod = @import("../config.zig");
    const prev = config_mod.global.so_reuseport;
    config_mod.global.so_reuseport = true;
    defer config_mod.global.so_reuseport = prev;

    const listener = ListenerKey.tcp(8080);
    try router.bindListener(listener, rt1);
    try router.bindListener(listener, rt2);
    try std.testing.expectEqual(@as(usize, 2), router.lookupListenerCount(listener));

    var count_rt1: usize = 0;
    var count_rt2: usize = 0;
    var p: u16 = 10000;
    while (p < 10100) : (p += 1) {
        const key = FlowKey.ipv4(0x0A000001, p, 0x0A000002, 8080, 6);
        const dec = router.decideNew(key, listener);
        switch (dec) {
            .routed => |target| {
                if (target.same(rt1)) count_rt1 += 1;
                if (target.same(rt2)) count_rt2 += 1;
            },
            else => return error.TestUnexpectedResult,
        }
    }
    try std.testing.expect(count_rt1 > 20);
    try std.testing.expect(count_rt2 > 20);
    try std.testing.expectEqual(@as(usize, 100), count_rt1 + count_rt2);

    // 注销 rt1 会将其从 targets 中移除
    try router.unregisterRuntime(rt1);
    try std.testing.expectEqual(@as(usize, 1), router.lookupListenerCount(listener));
    try std.testing.expectEqual(rt2, router.lookupListener(listener).?);
}

test "ingress_router: exclusive UDP listener rejects reuseport joins and releases on unbind" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const owner = try AppRuntimeHandle.init(23, 1);
    const other = try AppRuntimeHandle.init(24, 1);
    try router.registerRuntime(owner, 0);
    try router.registerRuntime(other, 0);

    const config_mod = @import("../config.zig");
    const prev = config_mod.global.so_reuseport;
    config_mod.global.so_reuseport = true;
    defer config_mod.global.so_reuseport = prev;

    const ordinary_listener = ListenerKey.udp(5355);
    try router.bindListener(ordinary_listener, other);
    try std.testing.expectError(error.AddressInUse, router.bindExclusiveUdpListener(ordinary_listener.port, owner));
    try router.unbindListener(ordinary_listener, other);

    const listener = ListenerKey.udp(5353);
    try router.bindExclusiveUdpListener(listener.port, owner);
    try std.testing.expect(router.isListenerExclusive(listener));
    try std.testing.expectEqual(owner, router.lookupListener(listener).?);
    try std.testing.expectError(error.AddressInUse, router.bindListener(listener, owner));
    try std.testing.expectError(error.AddressInUse, router.bindListener(listener, other));
    try std.testing.expectError(error.AddressInUse, router.bindExclusiveUdpListener(listener.port, other));

    try router.unbindListener(listener, owner);
    try std.testing.expectEqual(@as(usize, 0), router.lookupListenerCount(listener));
    try std.testing.expect(!router.isListenerExclusive(listener));
    try router.bindListener(listener, owner);
    try std.testing.expect(!router.isListenerExclusive(listener));
    try router.bindListener(listener, other);
    try std.testing.expectEqual(@as(usize, 2), router.lookupListenerCount(listener));
}

test "ingress_router: exclusive UDP listener releases its slot on runtime unregister" {
    var router = try IngressRouter.init(std.testing.allocator, 16);
    defer router.deinit();
    const owner = try AppRuntimeHandle.init(25, 1);
    const replacement = try AppRuntimeHandle.init(26, 1);
    try router.registerRuntime(owner, 0);
    try router.registerRuntime(replacement, 0);

    const config_mod = @import("../config.zig");
    const prev = config_mod.global.so_reuseport;
    config_mod.global.so_reuseport = true;
    defer config_mod.global.so_reuseport = prev;

    const listener = ListenerKey.udp(5354);
    try router.bindExclusiveUdpListener(listener.port, owner);
    try router.unregisterRuntime(owner);
    try std.testing.expectEqual(@as(usize, 0), router.lookupListenerCount(listener));
    try std.testing.expect(!router.isListenerExclusive(listener));
    try router.bindExclusiveUdpListener(listener.port, replacement);
    try std.testing.expect(router.isListenerExclusive(listener));
    try std.testing.expectEqual(replacement, router.lookupListener(listener).?);
    try std.testing.expectError(error.AddressInUse, router.bindListener(listener, replacement));
}
