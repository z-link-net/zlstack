//! UDS IPC 消息处理：分发各命令并批量处理 close_conn。
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const zabi = @import("zlstack_abi");
const io = @import("io.zig");
const register = @import("register.zig");
const bind = @import("bind.zig");
const accept = @import("accept.zig");
const connect = @import("connect.zig");
const close_conn = @import("close_conn.zig");
const handoff = @import("handoff.zig");

// server.zig 直接到达 app 拆除入口。
pub const cleanupAppByFd = @import("cleanup.zig").cleanupAppByFd;
pub const cleanupAppByFdExt = @import("cleanup.zig").cleanupAppByFdExt;
pub const cleanupAppByFdAsync = @import("cleanup.zig").cleanupAppByFdAsync;
pub const cleanupAppByFdAsyncExt = @import("cleanup.zig").cleanupAppByFdAsyncExt;

/// 处理一条 IPC 消息（非 close_conn）。拆出独立函数（P0-PERF 2026-08-03）
/// 以便 close_conn 优先处理循环调用。
fn handleMessage(worker_id: u16, fd: i32, record: io.IpcRecord) !void {
    const header = record.header;
    switch (header.msg_type) {
        .register_app => {
            const req = try io.decodePayload(zabi.ipc.RegisterAppReq, &record);
            try register.handleRegisterApp(worker_id, fd, req);
        },

        .prepare_udp_ownership => {
            std.log.warn("[PREPARE_UDP_DBG] worker={} fd={}", .{ worker_id, fd });
            const req = try io.decodePayload(zabi.ipc.PrepareUdpOwnershipReq, &record);
            const app = @import("state.zig").retainAppByFdOnWorker(worker_id, fd);
            defer if (app) |owned| owned.releaseProducer();
            var resp = zabi.ipc.PrepareUdpOwnershipResp{};
            if (app == null or req.version != 1 or req.reserved != 0) {
                std.log.warn("[PREPARE_UDP_FAIL] app_null={} ver={} res={}", .{ app == null, req.version, req.reserved });
                resp.status = @intFromEnum(zabi.Error.INVALID);
                try io.writeIpcResponseToAppOrFd(app, fd, .prepare_udp_ownership, @ptrCast(&resp), @sizeOf(@TypeOf(resp)));
            } else if (app.?.prepareUdpOwnership()) |prepared| {
                resp.entry_count = prepared.count;
                resp.mapped_bytes = prepared.bytes;
                resp.incarnation = prepared.incarnation;
                try io.writeIpcResponseToAppOrFdWithFds(app, fd, .prepare_udp_ownership, @ptrCast(&resp), @sizeOf(@TypeOf(resp)), &.{prepared.fd});
            } else |err| {
                std.log.warn("[PREPARE_UDP_FAIL] prepareUdpOwnership err: {any}", .{err});
                resp.status = @intFromEnum(zabi.Error.fromZigError(err));
                try io.writeIpcResponseToAppOrFd(app, fd, .prepare_udp_ownership, @ptrCast(&resp), @sizeOf(@TypeOf(resp)));
            }
        },

        .activate_udp_ownership => {
            std.log.warn("[ACTIVATE_UDP_DBG] worker={} fd={}", .{ worker_id, fd });
            const req = try io.decodePayload(zabi.ipc.ActivateUdpOwnershipReq, &record);
            const app = @import("state.zig").retainAppByFdOnWorker(worker_id, fd);
            defer if (app) |owned| owned.releaseProducer();
            var resp = zabi.ipc.ActivateUdpOwnershipResp{ .incarnation = req.incarnation };
            if (app == null or req.version != 1 or req.reserved != 0) {
                std.log.warn("[ACTIVATE_UDP_FAIL] app_null={} ver={} res={}", .{ app == null, req.version, req.reserved });
                resp.status = @intFromEnum(zabi.Error.INVALID);
                try io.writeIpcResponseToAppOrFd(app, fd, .activate_udp_ownership, @ptrCast(&resp), @sizeOf(@TypeOf(resp)));
            } else if (app.?.activateUdpOwnership(req.incarnation)) |_| {
                std.log.warn("[ACTIVATE_UDP_SUCCESS] app_id={} activated", .{app.?.app_id});
                resp.status = 0;
                try io.writeIpcResponseToAppOrFd(app, fd, .activate_udp_ownership, @ptrCast(&resp), @sizeOf(@TypeOf(resp)));
            } else |err| {
                std.log.warn("[ACTIVATE_UDP_FAIL] activateUdpOwnership err: {any}", .{err});
                resp.status = @intFromEnum(zabi.Error.fromZigError(err));
                try io.writeIpcResponseToAppOrFd(app, fd, .activate_udp_ownership, @ptrCast(&resp), @sizeOf(@TypeOf(resp)));
            }
        },

        .get_dns_config => {
            const req = try io.decodePayload(zabi.ipc.GetDnsConfigReq, &record);
            const app = @import("state.zig").retainAppByFdOnWorker(worker_id, fd);
            defer if (app) |owned| owned.releaseProducer();
            var resp = makeDnsConfigResponse(app != null, req, bootstrap.config().dns);
            try io.writeIpcResponseToAppOrFd(app, fd, .get_dns_config, @ptrCast(&resp), @sizeOf(zabi.ipc.GetDnsConfigResp));
        },

        .set_tls_crypto => {
            // v1 契约齐备但 daemon 未接线：显式返回 NOT_SUPPORTED，避免未知消息
            // 直接断开连接或让调用方误以为已生效。
            _ = try io.decodePayload(zabi.ipc.SetTlsCryptoReq, &record);
            const app = @import("state.zig").retainAppByFdOnWorker(worker_id, fd);
            defer if (app) |owned| owned.releaseProducer();
            var resp = zabi.ipc.SetTlsCryptoResp{ .status = @intFromEnum(zabi.Error.NOT_SUPPORTED) };
            try io.writeIpcResponseToAppOrFd(app, fd, .set_tls_crypto, @ptrCast(&resp), @sizeOf(zabi.ipc.SetTlsCryptoResp));
        },

        .bind_port => {
            const req = try io.decodePayload(zabi.ipc.BindPortReq, &record);
            try bind.handleBindPort(worker_id, fd, .bind_port, req);
        },

        .bind_udp_auto => {
            const req = try io.decodePayload(zabi.ipc.BindUdpAutoReq, &record);
            try bind.handleBindUdpAuto(worker_id, fd, req);
        },

        .bind_udp_port => {
            const req = try io.decodePayload(zabi.ipc.BindPortReq, &record);
            try bind.handleBindUdpPort(worker_id, fd, req);
        },
        .bind_port_all => {
            const req = try io.decodePayload(zabi.ipc.BindPortReq, &record);
            try bind.handleBindPort(worker_id, fd, .bind_port_all, req);
        },

        .accept_conn => {
            const req = try io.decodePayload(zabi.ipc.AcceptConnReq, &record);
            try accept.handleAcceptConn(worker_id, fd, req);
        },

        .accept_conn_batch => {
            const req = try io.decodePayload(zabi.ipc.AcceptBatchReq, &record);
            try accept.handleAcceptBatch(worker_id, fd, req);
        },

        .connect_req => {
            const req = try io.decodePayload(zabi.ipc.ConnectReq, &record);
            try connect.handleConnect(worker_id, fd, req);
        },

        .close_conn => {
            const req = try io.decodePayload(zabi.ipc.CloseConnReq, &record);
            try close_conn.handleCloseConn(worker_id, fd, req);
        },

        .close_conn_batch => {
            const req = try io.decodePayload(zabi.ipc.CloseBatchReq, &record);
            try close_conn.handleCloseConnBatch(worker_id, fd, req);
        },

        .register_worker => {
            const req = try io.decodePayload(zabi.ipc.RegisterWorkerReq, &record);
            try register.handleRegisterWorker(worker_id, fd, req);
        },

        .share_umem => {
            const req = try io.decodePayload(zabi.ipc.ShareUmemReq, &record);
            try register.handleShareUmem(worker_id, fd, req);
        },

        .handoff_takeover => {
            const req = try io.decodePayload(zabi.ipc.HandoffTakeoverReq, &record);
            try handoff.handleHandoffTakeover(worker_id, fd, req);
        },

        else => return error.InvalidMsgType,
    }
}

fn makeDnsConfigResponse(registered: bool, req: zabi.ipc.GetDnsConfigReq, dns: @import("../../config.zig").DnsConfig) zabi.ipc.GetDnsConfigResp {
    var resp = zabi.ipc.GetDnsConfigResp{};
    if (!registered or req.version != 1) {
        resp.status = @intFromEnum(zabi.Error.INVALID);
        return resp;
    }
    resp.server_count = dns.server_count;
    resp.timeout_ms = dns.timeout_ms;
    resp.attempts = dns.attempts;
    for (dns.servers, 0..) |server, i| {
        resp.servers[i] = .{ .ipv4 = server.ipv4, .port = server.port };
    }
    return resp;
}

test "handler: DNS configuration response requires registration and supported version" {
    var dns = @import("../../config.zig").DnsConfig{};
    dns.server_count = 1;
    dns.servers[0] = .{ .ipv4 = .{ 192, 0, 2, 53 }, .port = 5353 };
    const ok = makeDnsConfigResponse(true, .{}, dns);
    try std.testing.expectEqual(@as(i32, 0), ok.status);
    try std.testing.expectEqual(@as(u32, 1), ok.server_count);
    try std.testing.expectEqual(@as(u16, 5353), ok.servers[0].port);
    try std.testing.expectEqualSlices(u8, &.{ 192, 0, 2, 53 }, &ok.servers[0].ipv4);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), makeDnsConfigResponse(false, .{}, dns).status);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), makeDnsConfigResponse(true, .{ .version = 2 }, dns).status);
}

/// UDS Worker 分片（P1-PERF 2026-08-03）。
/// close_conn 优先处理 + 每轮有限批量（最多 16 条），剩余消息留在 socket buffer
/// 中。client fd 注册到所有 worker 的 epoll 集（EPOLLEXCLUSIVE），
/// 剩余消息由下一个 epoll_wait 分配给其他 worker 处理，实现负载分布。
const BATCH_LIMIT: usize = 4096;
pub fn handleClientCommand(worker_id: u16, fd: i32) !void {
    var buf: [BATCH_LIMIT]io.IpcRecord = undefined;
    var buf_count: usize = 0;
    var total_processed: usize = 0;

    // Phase 1: 读取消息，close_conn 立即处理，非 close_conn 缓冲
    while (total_processed < BATCH_LIMIT) {
        const record = (try io.recvRecord(fd)) orelse break;
        total_processed += 1;
        const header = record.header;
        // 每条 IPC 记录的日志在 HTTP 负载下开销极高；
        // 保留它用于显式调试日志，避免在正常的 .info 部署中
        // 格式化或写入每条命令。
        std.log.debug("IPC handleClientCommand: fd={} msg_type={any} len={}", .{ fd, header.msg_type, header.len });

        if (header.msg_type == .close_conn or header.msg_type == .close_conn_batch) {
            try handleMessage(worker_id, fd, record);
        } else if (buf_count < buf.len) {
            buf[buf_count] = record;
            buf_count += 1;
        } else {
            try handleMessage(worker_id, fd, record);
        }
    }

    // Phase 2: 处理缓冲的非 close_conn 消息
    for (buf[0..buf_count]) |record| {
        try handleMessage(worker_id, fd, record);
    }
}

test "handler: ownership prepare rejects an unregistered peer on the wire" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    const req = zabi.ipc.PrepareUdpOwnershipReq{};
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .prepare_udp_ownership, .len = @sizeOf(@TypeOf(req)) }, std.mem.asBytes(&req));
    try handleClientCommand(std.math.maxInt(u16), pair.server);
    const resp = try fixture.receiveDaemonRecord(zabi.ipc.PrepareUdpOwnershipResp, pair.client, .prepare_udp_ownership);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), resp.status);
    try std.testing.expectEqual(@as(u32, 0), resp.entry_count);
}

test "handler: ownership activate rejects an unregistered peer on the wire" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    const req = zabi.ipc.ActivateUdpOwnershipReq{};
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .activate_udp_ownership, .len = @sizeOf(@TypeOf(req)) }, std.mem.asBytes(&req));
    try handleClientCommand(std.math.maxInt(u16), pair.server);
    const resp = try fixture.receiveDaemonRecord(zabi.ipc.ActivateUdpOwnershipResp, pair.client, .activate_udp_ownership);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), resp.status);
}

test "handler: DNS IPC rejects an unregistered peer on the wire" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    const req = zabi.ipc.GetDnsConfigReq{};
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .get_dns_config, .len = @sizeOf(zabi.ipc.GetDnsConfigReq) }, std.mem.asBytes(&req));
    try handleClientCommand(std.math.maxInt(u16), pair.server);
    const resp = try fixture.receiveDaemonRecord(zabi.ipc.GetDnsConfigResp, pair.client, .get_dns_config);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), resp.status);
    try std.testing.expectEqual(@as(u32, 0), resp.server_count);
}

test "handler: DNS IPC releases the registered app reference" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const app_registry = @import("app_registry.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    var app: @import("app.zig").App = undefined;
    app.socket_fd = pair.server;
    app.uds_worker_id = 0;
    app.producer_refs = .init(0);
    app.stopping = .init(false);
    app_registry.registry.global_apps_lock.lock();
    app_registry.registry.global_apps.append(std.heap.c_allocator, &app) catch |err| {
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        for (app_registry.registry.global_apps.items, 0..) |entry, index| {
            if (entry == &app) {
                _ = app_registry.registry.global_apps.swapRemove(index);
                break;
            }
        }
        app_registry.registry.global_apps_lock.unlock();
    }
    const req = zabi.ipc.GetDnsConfigReq{};
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .get_dns_config, .len = @sizeOf(@TypeOf(req)) }, std.mem.asBytes(&req));
    try handleClientCommand(0, pair.server);
    const response = try fixture.receiveDaemonRecord(zabi.ipc.GetDnsConfigResp, pair.client, .get_dns_config);
    try std.testing.expectEqual(@as(i32, 0), response.status);
    try std.testing.expectEqual(@as(u32, 0), app.producer_refs.load(.acquire));
}

test "handler: set_tls_crypto returns NOT_SUPPORTED instead of closing" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    const req = zabi.ipc.SetTlsCryptoReq{
        .conn_id = 0,
        .crypto_info = std.mem.zeroes(@TypeOf(@as(zabi.ipc.SetTlsCryptoReq, undefined).crypto_info)),
    };
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .set_tls_crypto, .len = @sizeOf(zabi.ipc.SetTlsCryptoReq) }, std.mem.asBytes(&req));
    try handleClientCommand(std.math.maxInt(u16), pair.server);
    const resp = try fixture.receiveDaemonRecord(zabi.ipc.SetTlsCryptoResp, pair.client, .set_tls_crypto);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.NOT_SUPPORTED), resp.status);
}

test "handler: automatic UDP bind rejects an unregistered peer" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    const req = zabi.ipc.BindUdpAutoReq{};
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .bind_udp_auto, .len = @sizeOf(zabi.ipc.BindUdpAutoReq) }, std.mem.asBytes(&req));
    try handleClientCommand(std.math.maxInt(u16), pair.server);
    const resp = try fixture.receiveDaemonRecord(zabi.ipc.BindUdpAutoResp, pair.client, .bind_udp_auto);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), resp.status);
    try std.testing.expectEqual(@as(u16, 0), resp.port);
    try std.testing.expectEqual(@as(u64, 0), resp.listener_id);
}
