//! ipc/uds/server.zig 内联测试外迁（批次 1）
const std = @import("std");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const completion = @import("../core/completion.zig");
const app_mod = @import("../ipc/uds/app.zig");
const state = @import("../ipc/uds/state.zig");
const route_mod = @import("../ipc/uds/delivery_route.zig");
const app_context_mod = @import("../runtime/app/app_context.zig");
const app_handle_mod = @import("../runtime/app/app_handle.zig");
const app_runtime_mod = @import("../runtime/app/app_runtime.zig");
const server = @import("../ipc/uds/server.zig");

const PacketBuf = zlink.buffer.PacketBuf;
const runtimePacketPayload = server.runtimePacketPayload;
const drainAppRuntimeCompletionsFn = server.drainAppRuntimeCompletions;
const startFn = server.start;
const stopFn = server.stop;
const pushRetryFn = server.pushRetry;
test "uds_server: oversized socket path fails before allocating resources" {
    const len = @sizeOf(@FieldType(std.os.linux.sockaddr.un, "path"));
    const before_fd = state.shared.server_fd;
    try std.testing.expectError(error.PathTooLong, startFn("x" ** len));
    try std.testing.expectEqual(before_fd, state.shared.server_fd);
    try std.testing.expect(!state.shared.uds_running.load(.acquire));
}

test "uds_server: UDS stop wakes blocked epoll loop" {
    const path = "/tmp/zlstack-uds-stop-wakeup-test.sock";
    _ = std.os.linux.unlink(path);
    try startFn(path);
    stopFn();
    try std.testing.expect(!state.shared.uds_running.load(.acquire));
    _ = std.os.linux.unlink(path);
}

test "uds_server: UDS completion scan does not let blocked event hide accept_ready" {
    var cfg = @import("../config.zig").global;
    cfg.backend = .tap;
    const handle = try @import("../runtime/app/app_handle.zig").AppRuntimeHandle.init(
        app_context_mod.AppStackManager.RUNTIME_ID_BASE + 22,
        1,
    );
    const runtime = try @import("../runtime/app/app_runtime.zig").AppRuntime.createWithHandle(
        std.testing.allocator,
        722,
        handle,
        cfg,
    );
    const ctx = try app_context_mod.AppContext.init(std.testing.allocator, 722, runtime);
    defer ctx.deinit();

    var app = app_mod.App{
        .app_id = 722,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
    }

    const listener_id = @as(u64, 0x7222);
    try app.addListener(listener_id);
    const blocked = completion.Completion{ .typ = .closed, .conn_id = 0x7221 };
    const accept = completion.Completion{ .typ = .accept_ready, .listener_id = listener_id };
    try std.testing.expect(ctx.completion_queue.push(blocked));
    try std.testing.expect(ctx.completion_queue.push(accept));

    // 将第一个事件强制送入投递背压分支，而不
    // 触碰未定义的 SHM 池。扫描仍必须到达 accept。
    const filler = app_mod.DeliveryItem{
        .shard_idx = 0,
        .conn_id = 0x7000,
        .kind = .recv_ready,
        .desc = .{ .conn_id = 0x7000, .buf_index = 0, .offset = 0, .len = 0, .flags = 0 },
        .rx_efd = -1,
        .route = route_mod.DeliveryRouteSidecarV1.legacy(0) catch unreachable,
    };
    var i: usize = 0;
    while (i < app.delivery_queue.capacity() - 512) : (i += 1) {
        try std.testing.expect(app.delivery_queue.push(filler));
    }

    drainAppRuntimeCompletionsFn(&app, ctx);

    try std.testing.expect(app.hasPendingAccepts());
    try std.testing.expect(ctx.hasDeferredCompletion());
}

test "uds_server: runtime packet payload rejects wrapped bounds" {
    var storage = [_]u8{0} ** 256;
    var packet = PacketBuf.init(storage[0..].ptr);
    packet.buf_len = @intCast(storage.len);
    packet.data_off = 202;
    packet.data_len = 158;
    try std.testing.expect(runtimePacketPayload(&packet) == null);

    packet.data_off = 202;
    packet.data_len = 54;
    try std.testing.expectEqual(@as(usize, 54), runtimePacketPayload(&packet).?.len);
}

test "uds_server: delivery retry backlog keeps FIFO descriptors" {
    var app = app_mod.App{
        .app_id = 7,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
    }

    const first = app_mod.DeliveryItem{ .shard_idx = 1, .conn_id = 10, .kind = .recv_ready, .desc = .{ .conn_id = 10, .buf_index = 0, .offset = 0, .len = 0, .flags = 0 }, .rx_efd = -1, .route = route_mod.DeliveryRouteSidecarV1.legacy(1) catch unreachable };
    const second = app_mod.DeliveryItem{ .shard_idx = 1, .conn_id = 11, .kind = .recv_ready, .desc = .{ .conn_id = 11, .buf_index = 0, .offset = 0, .len = 0, .flags = 0 }, .rx_efd = -1, .route = route_mod.DeliveryRouteSidecarV1.legacy(1) catch unreachable };
    const third = app_mod.DeliveryItem{ .shard_idx = 1, .conn_id = 12, .kind = .recv_ready, .desc = .{ .conn_id = 12, .buf_index = 0, .offset = 0, .len = 0, .flags = 0 }, .rx_efd = -1, .route = route_mod.DeliveryRouteSidecarV1.legacy(1) catch unreachable };
    try std.testing.expect(pushRetryFn(&app, first));
    try std.testing.expect(pushRetryFn(&app, second));
    try std.testing.expect(pushRetryFn(&app, third));

    try std.testing.expectEqual(first.conn_id, app.delivery_pending.?.conn_id);
    try std.testing.expectEqual(@as(usize, 2), app.delivery_retry_count);
    try std.testing.expectEqual(second.conn_id, app.delivery_retry[0].conn_id);
    try std.testing.expectEqual(third.conn_id, app.delivery_retry[1].conn_id);
}

test "uds_server: App delivery teardown releases pending retry descriptors once" {
    const path = "/dev/shm/zlstack_uds_delivery_retry_recovery_test";
    _ = std.os.linux.unlink(path);
    var app = app_mod.App{
        .app_id = 8,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 8, 64, 4, true),
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        _ = app.closePool();
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
    }

    const initial_free = app.shm_pool.header.free_stack_top;
    const a = app.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    const b = app.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    const c = app.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    const retry_route = route_mod.DeliveryRouteSidecarV1.legacy(0) catch unreachable;
    app.delivery_pending = .{ .shard_idx = 0, .conn_id = 21, .kind = .recv_ready, .desc = .{ .conn_id = 21, .buf_index = a, .offset = 0, .len = 1, .flags = 0 }, .rx_efd = -1, .route = retry_route };
    app.delivery_retry[0] = .{ .shard_idx = 0, .conn_id = 22, .kind = .recv_ready, .desc = .{ .conn_id = 22, .buf_index = b, .offset = 0, .len = 1, .flags = 0 }, .rx_efd = -1, .route = retry_route };
    app.delivery_retry[1] = .{ .shard_idx = 0, .conn_id = 23, .kind = .recv_ready, .desc = .{ .conn_id = 23, .buf_index = c, .offset = 0, .len = 1, .flags = 0 }, .rx_efd = -1, .route = retry_route };
    app.delivery_retry_count = 2;

    state.releaseUndeliveredAppEvents(&app);
    try std.testing.expectEqual(initial_free, app.shm_pool.header.free_stack_top);
    try std.testing.expectEqual(@as(usize, 0), app.delivery_retry_count);
    try std.testing.expect(app.delivery_pending == null);
}
