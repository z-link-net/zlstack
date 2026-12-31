//! UDS daemon 测试夹具（从 tests/integration.zig 拆出）。
//! 统一维护 socketpair、daemon 记录收发与 R04 accept-batch 夹具，
//! 使 integration.zig 聚焦于用例断言本身。
const std = @import("std");
const runtime = @import("../../runtime/core/init.zig");
const zig_api = @import("../../abi/zig_api.zig");
const c_api = @import("../../abi/c_api.zig");
const debug_export = @import("../../observability/debug_export.zig");
const config_mod = @import("../../config.zig");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const frames = @import("frames.zig");
const probe = @import("runtime_probe.zig");
const assertions = @import("assertions.zig");
const uds_io = @import("../../ipc/uds/io.zig");
const uds_app = @import("../../ipc/uds/app.zig");
const uds_state = @import("../../ipc/uds/state.zig");
const app_registry = @import("../../ipc/uds/app_registry.zig");
const uds_accept = @import("../../ipc/uds/accept.zig");
const uds_close_conn = @import("../../ipc/uds/close_conn.zig");
const route_mod = @import("../../ipc/uds/delivery_route.zig");
const af_xdp_probe = @import("af_xdp_probe.zig");
const app_runtime_probe = @import("app_runtime_probe.zig");
const app_handle = @import("../../runtime/app/app_handle.zig");
const util = @import("../../common/util.zig");

pub fn createAppConnectedConn(
    app_probe: *app_runtime_probe.AppProbe,
    registered: app_runtime_probe.RegisteredApp,
    remote_ip: u32,
    remote_port: u16,
) !u64 {
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    const app = registered.context.stack_runtime;
    const table = app.sessionTable();
    const engine = app.protocolEngine() orelse return error.TestUnexpectedResult;
    const flow_id = @as(u64, remote_ip) ^ @as(u64, remote_port);
    const local_id = try table.createConn(flow_id, @intCast(registered.handle.slot));
    errdefer table.destroyConn(local_id);
    const zconn = try engine.createAcceptedTcp(remote_port);
    try table.bindZlinkConn(local_id, zconn);
    return try app_handle.global().bind(registered.handle, .conn, 0, local_id);
}

pub fn queueAppAcceptedConn(
    app_probe: *app_runtime_probe.AppProbe,
    registered: app_runtime_probe.RegisteredApp,
    listener: u64,
) !void {
    return queueAppAcceptedConns(app_probe, registered, listener, 1);
}

pub fn queueAppAcceptedConns(
    app_probe: *app_runtime_probe.AppProbe,
    registered: app_runtime_probe.RegisteredApp,
    listener: u64,
    count: usize,
) !void {
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    const app = registered.context.stack_runtime;
    const table = app.sessionTable();
    const binding = app_handle.global().resolve(listener) orelse return error.BadFd;
    if (!binding.runtime.same(registered.handle) or binding.object_type != .listener) return error.StaleGeneration;
    const stored = table.getListener(binding.local_id) orelse return error.BadFd;
    const engine = app.protocolEngine() orelse return error.TestUnexpectedResult;
    for (0..count) |_| {
        const zconn = try engine.createAcceptedTcp(stored.port);
        const local_id = try table.createAcceptedConn(
            zconn.slot,
            @intCast(registered.handle.slot),
            binding.local_id,
            stored.port,
        );
        errdefer table.destroyConn(local_id);
        try table.bindZlinkConn(local_id, zconn);
        try table.queueAccept(binding.local_id, local_id);
    }
}

pub fn appRuntimePendingAcceptCount(runtime_app: *@import("../../runtime/app/app_runtime.zig").AppRuntime, listener_id: u64) !usize {
    const binding = app_handle.global().resolve(listener_id) orelse return error.BadFd;
    const stored = runtime_app.sessionTable().getListener(binding.local_id) orelse return error.BadFd;
    stored.accept_lock.lock();
    defer stored.accept_lock.unlock();
    return stored.pending_accepts.items.len - stored.accept_head;
}

pub fn appRuntimeFirstPendingAcceptLocalId(runtime_app: *@import("../../runtime/app/app_runtime.zig").AppRuntime, listener_id: u64) !u64 {
    const binding = app_handle.global().resolve(listener_id) orelse return error.BadFd;
    const stored = runtime_app.sessionTable().getListener(binding.local_id) orelse return error.BadFd;
    return stored.peekAccept() orelse return error.TestUnexpectedResult;
}

pub const UdsPair = struct {
    client: i32,
    server: i32,

    pub fn open() !UdsPair {
        var fds: [2]i32 = undefined;
        const rc = std.os.linux.socketpair(
            std.os.linux.AF.UNIX,
            std.os.linux.SOCK.SEQPACKET | std.os.linux.SOCK.NONBLOCK,
            0,
            &fds,
        );
        if (std.os.linux.errno(rc) != .SUCCESS) return error.SocketPairFailed;
        return .{ .client = fds[0], .server = fds[1] };
    }

    pub fn close(self: UdsPair) void {
        _ = std.os.linux.close(self.client);
        _ = std.os.linux.close(self.server);
    }
};

pub fn sendRawUdsRecord(fd: i32, header: zabi.ipc.IpcHeader, payload: []const u8) !void {
    var record: [zabi.ipc.MAX_IPC_RECORD_BYTES]u8 = undefined;
    const header_bytes = std.mem.asBytes(&header);
    @memcpy(record[0..header_bytes.len], header_bytes);
    @memcpy(record[header_bytes.len .. header_bytes.len + payload.len], payload);
    const rc = std.os.linux.write(fd, &record, header_bytes.len + payload.len);
    if (std.os.linux.errno(rc) != .SUCCESS) return error.SendFailed;
}

pub fn makeUdsTestApp() !uds_app.App {
    const path = "/dev/shm/zlstack_uds_app_test";
    _ = std.os.linux.unlink(path);
    return makeUdsTestAppAt(path);
}

pub fn makeUdsTestAppAt(path: []const u8) !uds_app.App {
    var pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 4, 64, 4, true);
    errdefer {
        pool.unlink();
        pool.close();
    }
    return .{
        .app_id = 1,
        .pid = 0,
        .socket_fd = -1,
        .has_shm_pool = true,
        .shm_pool = pool,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, uds_app.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../../runtime/core/mpsc_queue.zig").MpscQueue(uds_app.DeliveryItem).init(std.heap.c_allocator, uds_app.DELIVERY_QUEUE_CAPACITY),
    };
}

pub fn receiveDaemonRecord(comptime Payload: type, fd: i32, expected_type: zabi.ipc.IpcMsgType) !Payload {
    var raw: [zabi.ipc.MAX_IPC_RECORD_BYTES]u8 = undefined;
    const rc = std.os.linux.read(fd, &raw, raw.len);
    if (std.os.linux.errno(rc) != .SUCCESS) return error.ReceiveFailed;
    const received: usize = @intCast(rc);
    const header_len = @sizeOf(zabi.ipc.IpcHeader);
    const got_payload_len: usize = std.mem.readInt(u16, raw[6..8], .little);
    const legacy_len: ?usize = if (Payload == zabi.ipc.AcceptConnResp)
        zabi.ipc.ACCEPT_CONN_RESP_LEGACY_SIZE
    else if (Payload == zabi.ipc.AcceptBatchResp)
        zabi.ipc.ACCEPT_BATCH_RESP_LEGACY_SIZE
    else
        null;
    const expected_payload_len = if (got_payload_len == @sizeOf(Payload))
        @sizeOf(Payload)
    else if (legacy_len != null and got_payload_len == legacy_len.?)
        legacy_len.?
    else
        return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, header_len + expected_payload_len), received);
    try std.testing.expectEqual(@as(u32, 0x5A4C5354), std.mem.readInt(u32, raw[0..4], .little));
    try std.testing.expectEqual(@intFromEnum(expected_type), raw[4]);
    try std.testing.expectEqual(@as(u8, 0), raw[5]);
    try std.testing.expectEqual(@as(u16, @intCast(expected_payload_len)), got_payload_len);
    if (expected_payload_len == @sizeOf(Payload)) {
        const payload: *align(1) const Payload = @ptrCast(raw[header_len..].ptr);
        return payload.*;
    }
    var out: Payload = std.mem.zeroes(Payload);
    @memcpy(std.mem.asBytes(&out)[0..expected_payload_len], raw[header_len .. header_len + expected_payload_len]);
    return out;
}

pub fn receiveAcceptBatchResponse(fd: i32) !zabi.ipc.AcceptBatchResp {
    return receiveDaemonRecord(zabi.ipc.AcceptBatchResp, fd, .accept_conn_batch);
}

pub fn deliverPendingAcceptReady(app: *uds_app.App, client_fd: i32, expected_listener: ?u64) !u64 {
    const claimed = app.claimPendingAccept() orelse return error.TestUnexpectedResult;
    if (expected_listener) |listener_id| try std.testing.expectEqual(listener_id, claimed);
    const event = zabi.ipc.AsyncEvent{ .event_type = .accept_ready, .handle = claimed };
    try uds_io.sendRecord(app.socket_fd, .async_event, std.mem.asBytes(&event), &.{});
    app.completePendingAccept(claimed, true);

    const received = try receiveDaemonRecord(zabi.ipc.AsyncEvent, client_fd, .async_event);
    try std.testing.expectEqual(zabi.ipc.AsyncEventType.accept_ready, received.event_type);
    try std.testing.expectEqual(claimed, received.handle);
    return claimed;
}

pub fn acceptOneViaDaemon(fd: i32, client_fd: i32, listener_id: u64) !u64 {
    try uds_accept.handleAcceptBatch(std.math.maxInt(u16), fd, .{ .listener_id = listener_id, .max_count = 1 });
    const response = try receiveAcceptBatchResponse(client_fd);
    try std.testing.expectEqual(@as(i32, @intFromEnum(zabi.Error.SUCCESS)), response.status);
    try std.testing.expectEqual(@as(u32, 1), response.count);
    return response.conn_ids[0];
}

pub fn runR04DaemonAcceptBatchRearmFixture(response_failure: bool) !void {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();
    const registered = try app_probe.registerApp(109);
    const runtime_app = registered.context.stack_runtime;
    const listener_a = try runtime_app.listen(8127);
    const listener_b = try runtime_app.listen(8128);

    var pair = try UdsPair.open();
    defer pair.close();
    var daemon_app = try makeUdsTestApp();
    daemon_app.app_id = registered.app_id;
    daemon_app.socket_fd = pair.server;
    daemon_app.app_context = registered.context;
    daemon_app.app_context_detached = true;
    daemon_app.app_runtime_handle = registered.handle;
    daemon_app.uds_worker_id = std.math.maxInt(u16);
    daemon_app.client_worker_id = std.math.maxInt(u16);
    defer {
        app_registry.registry.global_apps_lock.lock();
        _ = app_registry.registry.global_listeners.remove(listener_a);
        _ = app_registry.registry.global_listeners.remove(listener_b);
        app_registry.registry.global_apps_lock.unlock();
        // AppProbe 拥有此 AppRuntime，并在本夹具之后销毁它。
        daemon_app.app_context = null;
        daemon_app.deinit();
    }
    // 共享 eventfd 使测试聚焦于批量响应，并避免
    // 为每个已接受的连接通过 SCM_RIGHTS 传递描述符。
    const rx_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK);
    if (std.os.linux.errno(rx_raw) != .SUCCESS) return error.EventFdCreateFailed;
    daemon_app.rx_efd = @intCast(rx_raw);
    const tx_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK);
    if (std.os.linux.errno(tx_raw) != .SUCCESS) return error.EventFdCreateFailed;
    daemon_app.tx_efd = @intCast(tx_raw);
    try daemon_app.addListener(listener_a);
    try daemon_app.addListener(listener_b);
    app_registry.registry.global_apps_lock.lock();
    const put_a = app_registry.registry.global_listeners.put(listener_a, &daemon_app);
    const put_b = app_registry.registry.global_listeners.put(listener_b, &daemon_app);
    app_registry.registry.global_apps_lock.unlock();
    try put_a;
    try put_b;
    // Handler 重新通知唤醒是进程全局的；让后续测试保持原始状态。
    defer {
        for (0..uds_state.UDS_WORKER_COUNT) |worker_id| uds_state.clearRetryWakePending(@intCast(worker_id));
    }

    const backlog_sizes = [_]usize{ 2, 32, 33 };
    var accepted_ids: [73]u64 = undefined;
    var accepted_count: usize = 0;
    var created_count: usize = 0;
    var delivered_count: usize = 0;
    var explicitly_closed_count: usize = 0;
    var delivered_events: usize = 0;

    for (backlog_sizes) |backlog| {
        try queueAppAcceptedConns(&app_probe, registered, listener_a, backlog);
        created_count += backlog;
        daemon_app.noteAcceptReady(listener_a);
        try std.testing.expectEqual(listener_a, try deliverPendingAcceptReady(&daemon_app, pair.client, listener_a));
        delivered_events += 1;

        for (0..backlog) |_| {
            try uds_accept.handleAcceptBatch(std.math.maxInt(u16), pair.server, .{ .listener_id = listener_a, .max_count = 1 });
            const response = try receiveAcceptBatchResponse(pair.client);
            try std.testing.expectEqual(@as(i32, @intFromEnum(zabi.Error.SUCCESS)), response.status);
            try std.testing.expectEqual(@as(u32, 1), response.count);
            accepted_ids[accepted_count] = response.conn_ids[0];
            accepted_count += 1;
            delivered_count += 1;

            const pending_count = try appRuntimePendingAcceptCount(runtime_app, listener_a);
            try std.testing.expectEqual(created_count, delivered_count + pending_count + explicitly_closed_count);
            try std.testing.expectEqual(backlog - (delivered_count - (created_count - backlog)), pending_count);
            try std.testing.expectEqual(pending_count != 0, daemon_app.hasPendingAccepts());
            if (pending_count != 0) {
                try std.testing.expectEqual(listener_a, try deliverPendingAcceptReady(&daemon_app, pair.client, listener_a));
                delivered_events += 1;
            }
        }
        try std.testing.expect(!runtime_app.listenerHasPendingAccept(listener_a));
        try std.testing.expect(!daemon_app.hasPendingAccepts());

        // 空排空是可观测的，且不会留下陈旧的重新通知纪元。
        try uds_accept.handleAcceptBatch(std.math.maxInt(u16), pair.server, .{ .listener_id = listener_a, .max_count = 1 });
        const empty = try receiveAcceptBatchResponse(pair.client);
        try std.testing.expectEqual(@as(u32, 0), empty.count);
        try std.testing.expect(!daemon_app.hasPendingAccepts());
    }

    // 将两个监听器都入队，投递它们的初始边沿，然后每次
    // 交替接受一个。每次 handler 调用必须只重新通知其自己的监听器，
    // 只要该监听器仍有待处理的 SessionTable 条目。
    try queueAppAcceptedConns(&app_probe, registered, listener_a, 2);
    try queueAppAcceptedConns(&app_probe, registered, listener_b, 2);
    created_count += 4;
    daemon_app.noteAcceptReady(listener_a);
    daemon_app.noteAcceptReady(listener_b);
    const initial_event_a = try deliverPendingAcceptReady(&daemon_app, pair.client, null);
    const initial_event_b = try deliverPendingAcceptReady(&daemon_app, pair.client, null);
    try std.testing.expect(initial_event_a != initial_event_b);
    try std.testing.expect((initial_event_a == listener_a and initial_event_b == listener_b) or
        (initial_event_a == listener_b and initial_event_b == listener_a));
    delivered_events += 2;

    const interleaved_a = try acceptOneViaDaemon(pair.server, pair.client, listener_a);
    accepted_ids[accepted_count] = interleaved_a;
    accepted_count += 1;
    delivered_count += 1;
    try std.testing.expectEqual(created_count, delivered_count +
        try appRuntimePendingAcceptCount(runtime_app, listener_a) +
        try appRuntimePendingAcceptCount(runtime_app, listener_b) + explicitly_closed_count);
    try std.testing.expectEqual(listener_a, try deliverPendingAcceptReady(&daemon_app, pair.client, listener_a));
    delivered_events += 1;

    const interleaved_b = try acceptOneViaDaemon(pair.server, pair.client, listener_b);
    accepted_ids[accepted_count] = interleaved_b;
    accepted_count += 1;
    delivered_count += 1;
    try std.testing.expectEqual(created_count, delivered_count +
        try appRuntimePendingAcceptCount(runtime_app, listener_a) +
        try appRuntimePendingAcceptCount(runtime_app, listener_b) + explicitly_closed_count);
    try std.testing.expectEqual(listener_b, try deliverPendingAcceptReady(&daemon_app, pair.client, listener_b));
    delivered_events += 1;

    for ([_]u64{ listener_a, listener_b }) |listener| {
        const id = try acceptOneViaDaemon(pair.server, pair.client, listener);
        accepted_ids[accepted_count] = id;
        accepted_count += 1;
        delivered_count += 1;
        const pending_a = try appRuntimePendingAcceptCount(runtime_app, listener_a);
        const pending_b = try appRuntimePendingAcceptCount(runtime_app, listener_b);
        try std.testing.expectEqual(created_count, delivered_count + pending_a + pending_b + explicitly_closed_count);
        if (listener == listener_a) {
            try std.testing.expectEqual(@as(usize, 0), pending_a);
            try std.testing.expectEqual(@as(usize, 1), pending_b);
            try std.testing.expect(!daemon_app.hasPendingAccepts());
        } else {
            try std.testing.expectEqual(@as(usize, 0), pending_a);
            try std.testing.expectEqual(@as(usize, 0), pending_b);
            try std.testing.expect(!daemon_app.hasPendingAccepts());
        }
    }
    try std.testing.expect(!runtime_app.listenerHasPendingAccept(listener_a));
    try std.testing.expect(!runtime_app.listenerHasPendingAccept(listener_b));
    try std.testing.expect(!daemon_app.hasPendingAccepts());

    for ([_]u64{ listener_a, listener_b }) |listener| {
        try uds_accept.handleAcceptBatch(std.math.maxInt(u16), pair.server, .{ .listener_id = listener, .max_count = 1 });
        const empty = try receiveAcceptBatchResponse(pair.client);
        try std.testing.expectEqual(@as(u32, 0), empty.count);
    }
    try std.testing.expect(!daemon_app.hasPendingAccepts());

    // 队列变空之后到达的新连接必须创建
    // 新的 accept_ready 纪元，并仍可通过同一 handler 排空。
    try queueAppAcceptedConn(&app_probe, registered, listener_b);
    created_count += 1;
    daemon_app.noteAcceptReady(listener_b);
    try std.testing.expectEqual(listener_b, try deliverPendingAcceptReady(&daemon_app, pair.client, listener_b));
    delivered_events += 1;
    const late = try acceptOneViaDaemon(pair.server, pair.client, listener_b);
    accepted_ids[accepted_count] = late;
    accepted_count += 1;
    delivered_count += 1;
    try std.testing.expectEqual(created_count, delivered_count +
        try appRuntimePendingAcceptCount(runtime_app, listener_a) +
        try appRuntimePendingAcceptCount(runtime_app, listener_b) + explicitly_closed_count);
    try std.testing.expect(!runtime_app.listenerHasPendingAccept(listener_b));
    try std.testing.expect(!daemon_app.hasPendingAccepts());

    try std.testing.expectEqual(@as(usize, 72), accepted_count);
    for (accepted_ids[0..accepted_count], 0..) |conn_id, i| {
        try std.testing.expect(conn_id != zabi.Handle.INVALID);
        for (accepted_ids[0..i]) |previous| try std.testing.expect(previous != conn_id);
        const binding = app_handle.global().resolve(conn_id) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(registered.handle, binding.runtime);
    }

    // 在测试响应发送回滚之前，通过 daemon close_conn 使用的
    // 相同授权/所有权清理，关闭已成功投递的连接。
    // 这会留下零计数基线。
    for (accepted_ids[0..accepted_count]) |conn_id| {
        const close_status = uds_close_conn.processConnCloseInternal(std.math.maxInt(u16), pair.server, conn_id, &daemon_app, false);
        try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), close_status);
    }
    delivered_count = 0;
    explicitly_closed_count = accepted_count;
    try std.testing.expectEqual(@as(u32, 0), daemon_app.runtime_conns_count.load(.acquire));
    daemon_app.conns_lock.lock();
    const baseline_routes = daemon_app.conns.items.len;
    daemon_app.conns_lock.unlock();
    try std.testing.expectEqual(@as(usize, 0), baseline_routes);
    try std.testing.expectEqual(created_count, delivered_count + explicitly_closed_count);

    if (!response_failure) return;

    // 对端在 accept 之后、批量响应发送之前消失，
    // 会把该连接放入显式关闭桶。子进程
    // 将预期的 EPIPE err 日志与严格父门禁隔离。
    try queueAppAcceptedConn(&app_probe, registered, listener_a);
    created_count += 1;
    const closed_local_id = try appRuntimeFirstPendingAcceptLocalId(runtime_app, listener_a);
    daemon_app.noteAcceptReady(listener_a);
    try std.testing.expectEqual(listener_a, try deliverPendingAcceptReady(&daemon_app, pair.client, listener_a));
    delivered_events += 1;
    _ = std.os.linux.close(pair.client);
    pair.client = -1;
    try std.testing.expectError(
        error.SendMsgFailed,
        uds_accept.handleAcceptBatch(std.math.maxInt(u16), pair.server, .{ .listener_id = listener_a, .max_count = 1 }),
    );
    explicitly_closed_count += 1;
    try std.testing.expectEqual(@as(usize, 0), try appRuntimePendingAcceptCount(runtime_app, listener_a));
    const closed_conn = runtime_app.sessionTable().getConn(closed_local_id) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@import("../../common/types.zig").SocketState.closed, closed_conn.state);
    try std.testing.expectEqual(@as(u32, 0), daemon_app.runtime_conns_count.load(.acquire));
    daemon_app.conns_lock.lock();
    const failed_route_count = daemon_app.conns.items.len;
    daemon_app.conns_lock.unlock();
    try std.testing.expectEqual(@as(usize, 0), failed_route_count);

    // 关闭一个 App 连接不得关闭 App 拥有的共享 eventfd。
    for ([_]i32{ daemon_app.rx_efd, daemon_app.tx_efd }) |efd| {
        const signal: u64 = 1;
        const write_rc = std.os.linux.write(efd, @ptrCast(&signal), @sizeOf(u64));
        try std.testing.expectEqual(.SUCCESS, std.os.linux.errno(write_rc));
        var observed: u64 = 0;
        const read_rc = std.os.linux.read(efd, @ptrCast(&observed), @sizeOf(u64));
        try std.testing.expectEqual(.SUCCESS, std.os.linux.errno(read_rc));
        try std.testing.expect(observed >= signal);
    }

    // 响应失败后，监听器和 daemon App 仍可继续使用。
    var recovery_pair = try UdsPair.open();
    defer recovery_pair.close();
    daemon_app.socket_fd = recovery_pair.server;
    try queueAppAcceptedConn(&app_probe, registered, listener_a);
    created_count += 1;
    daemon_app.noteAcceptReady(listener_a);
    try std.testing.expectEqual(listener_a, try deliverPendingAcceptReady(&daemon_app, recovery_pair.client, listener_a));
    delivered_events += 1;
    const recovered = try acceptOneViaDaemon(recovery_pair.server, recovery_pair.client, listener_a);
    accepted_ids[accepted_count] = recovered;
    accepted_count += 1;
    delivered_count += 1;
    try std.testing.expectEqual(created_count, delivered_count +
        try appRuntimePendingAcceptCount(runtime_app, listener_a) +
        try appRuntimePendingAcceptCount(runtime_app, listener_b) + explicitly_closed_count);

    const recovered_binding = app_handle.global().resolve(recovered) orelse return error.TestUnexpectedResult;
    const recovered_close_status = uds_close_conn.processConnCloseInternal(std.math.maxInt(u16), recovery_pair.server, recovered, &daemon_app, false);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.SUCCESS), recovered_close_status);
    delivered_count -= 1;
    explicitly_closed_count += 1;
    const recovered_conn = runtime_app.sessionTable().getConn(recovered_binding.local_id) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@import("../../common/types.zig").SocketState.closed, recovered_conn.state);
    try std.testing.expectEqual(@as(u32, 0), daemon_app.runtime_conns_count.load(.acquire));
    daemon_app.conns_lock.lock();
    const recovered_route_count = daemon_app.conns.items.len;
    daemon_app.conns_lock.unlock();
    try std.testing.expectEqual(@as(usize, 0), recovered_route_count);
    try std.testing.expectEqual(created_count, delivered_count + explicitly_closed_count);
    try std.testing.expectEqual(created_count, delivered_events);
    try std.testing.expectEqual(@as(usize, 73), accepted_count);
    for (accepted_ids[0 .. accepted_count - 1]) |conn_id| try std.testing.expect(conn_id != recovered);
    const recovered_binding_check = app_handle.global().resolve(recovered) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, recovered_binding_check.runtime);
}

/// 验证 peer_passthrough_v2 协商开启时 accept_conn_batch 返回 v2 响应
/// （generation 非 0，且长度为新布局）；未协商时已有 R04 夹具覆盖 legacy。
pub fn runAcceptPeerV2NegotiationFixture() !void {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();
    const registered = try app_probe.registerApp(110);
    const runtime_app = registered.context.stack_runtime;
    const listener = try runtime_app.listen(8129);

    var pair = try UdsPair.open();
    defer pair.close();
    var daemon_app = try makeUdsTestApp();
    daemon_app.app_id = registered.app_id;
    daemon_app.socket_fd = pair.server;
    daemon_app.app_context = registered.context;
    daemon_app.app_context_detached = true;
    daemon_app.app_runtime_handle = registered.handle;
    daemon_app.uds_worker_id = std.math.maxInt(u16);
    daemon_app.client_worker_id = std.math.maxInt(u16);
    daemon_app.peer_passthrough_v2 = true;
    defer {
        app_registry.registry.global_apps_lock.lock();
        _ = app_registry.registry.global_listeners.remove(listener);
        app_registry.registry.global_apps_lock.unlock();
        daemon_app.app_context = null;
        daemon_app.deinit();
    }
    try daemon_app.addListener(listener);
    app_registry.registry.global_apps_lock.lock();
    const put = app_registry.registry.global_listeners.put(listener, &daemon_app);
    app_registry.registry.global_apps_lock.unlock();
    try put;

    try queueAppAcceptedConn(&app_probe, registered, listener);
    try uds_accept.handleAcceptBatch(std.math.maxInt(u16), pair.server, .{ .listener_id = listener, .max_count = 1 });
    const resp = try receiveAcceptBatchResponse(pair.client);
    try std.testing.expectEqual(@as(i32, @intFromEnum(zabi.Error.SUCCESS)), resp.status);
    try std.testing.expectEqual(@as(u32, 1), resp.count);
    try std.testing.expect(resp.conn_ids[0] != zabi.Handle.INVALID);
    try std.testing.expect(resp.generation[0] != 0);
    // 夹具未绑定真实 zlink 对端，peer 字段应为未知（family 由 ip4/ip6 推断为 0）
    try std.testing.expectEqual(@as(u32, 0), resp.peer_ip4[0]);
}
