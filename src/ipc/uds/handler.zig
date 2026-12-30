//! UDS IPC 消息处理：分发各命令并批量处理 close_conn。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const zabi = @import("zlstack_abi");
const io = @import("io.zig");
const register = @import("register.zig");
const bind = @import("bind.zig");
const accept = @import("accept.zig");
const connect = @import("connect.zig");
const close_conn = @import("close_conn.zig");
const handoff = @import("handoff.zig");
const shard_direct_attach = @import("shard_direct_attach.zig");
const state = @import("state.zig");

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

        .get_dns_config => {
            const req = try io.decodePayload(zabi.ipc.GetDnsConfigReq, &record);
            const app = @import("state.zig").retainAppByFdOnWorker(worker_id, fd);
            defer if (app) |owned| owned.releaseProducer();
            var resp = makeDnsConfigResponse(app != null, req, cfg_injection.get().dns);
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

        .shard_direct_attach => {
            const req = try io.decodePayload(zabi.ipc.ShardDirectAttachReq, &record);
            const app_opt = @import("state.zig").retainAppByFdOnWorker(worker_id, fd);
            defer if (app_opt) |owned| owned.releaseProducer();
            var resp = zabi.ipc.ShardDirectAttachResp{};
            if (app_opt) |app| {
                const cfg = cfg_injection.get();
                if (!cfg.shard_direct_enabled or !app.shard_direct_negotiated) {
                    resp.status = @intFromEnum(zabi.Error.NOT_SUPPORTED);
                } else if (app.shard_direct_fd >= 0) {
                    resp.status = @intFromEnum(zabi.Error.INVALID);
                } else {
                    var shard_count: usize = @max(@as(usize, cfg.app_shard_count), 1);
                    if (app.app_context) |ctx| {
                        const len = ctx.stack_runtime.app_shards.len;
                        if (len > 0) shard_count = len;
                    }
                    const worker_count: usize = @intCast(@max(app.worker_count, 1));
                    const generation: u64 = if (app.app_runtime_handle) |handle| handle.generation else 0;
                    const attached = shard_direct_attach.create(
                        @intCast(app.app_id),
                        generation,
                        worker_count,
                        shard_count,
                        req.requested_layout_version,
                        req.ring_capacity,
                    ) catch |err| blk: {
                        resp.status = @intFromEnum(shard_direct_attach.toZabiError(err));
                        break :blk null;
                    };
                    if (attached) |attached_value| {
                        var attachment = attached_value;
                        var transferred = false;
                        defer {
                            if (!transferred) attachment.destroy();
                        }
                        resp = .{
                            .status = @intFromEnum(zabi.Error.SUCCESS),
                            .worker_count = attachment.layout.worker_count,
                            .shard_count = attachment.layout.shard_count,
                            .lane_count = @intCast(attachment.layout.lane_count),
                            .ring_capacity = attachment.layout.ring_capacity,
                            .slot_stride = attachment.layout.slot_stride,
                            .region_size = @intCast(attachment.layout.total_size),
                            .layout_hash = attachment.layout.layout_hash,
                            .lanes_offset = @intCast(attachment.layout.lanes_offset),
                            .slots_offset = @intCast(attachment.layout.slots_offset),
                        };
                        var out_fds = [_]i32{attachment.fd};
                        try io.writeIpcResponseToAppOrFdWithFds(app_opt, fd, .shard_direct_attach, @ptrCast(&resp), @sizeOf(zabi.ipc.ShardDirectAttachResp), out_fds[0..]);
                        app.shard_direct_fd = attachment.fd;
                        app.shard_direct_mapping = attachment.mapping;
                        app.shard_direct_layout = attachment.layout;
                        if (app.app_context) |ctx| ctx.activateShardDirect();
                        transferred = true;
                        return;
                    }
                }
            } else {
                resp.status = @intFromEnum(zabi.Error.CLOSED);
            }
            try io.writeIpcResponseToAppOrFd(app_opt, fd, .shard_direct_attach, @ptrCast(&resp), @sizeOf(zabi.ipc.ShardDirectAttachResp));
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
/// 每轮缓冲的非 close_conn 命令上限。IpcRecord 内联最大 IPC 记录载荷
/// （约 4.6 KiB），调用方必须把此缓冲放在堆上；历史上 `[4096]IpcRecord`
/// 作为栈局部变量会生成约 19 MiB 栈帧，在默认 ulimit -s 8192 下直接
/// 击穿 UDS worker 线程栈。超过缓冲上限时沿用原有退化路径立即处理。
pub const COMMAND_BATCH_CAPACITY: usize = 64;

/// 兼容入口：面向测试/嵌入调用方提供小规模栈缓冲，生产 UDS worker
/// 使用 `handleClientCommandWithBatch` 传入线程级堆缓冲。
pub fn handleClientCommand(worker_id: u16, fd: i32) !void {
    var buf: [16]io.IpcRecord = undefined;
    return handleClientCommandWithBatch(worker_id, fd, &buf);
}

pub fn handleClientCommandWithBatch(worker_id: u16, fd: i32, batch: []io.IpcRecord) !void {
    var buf_count: usize = 0;
    var total_processed: usize = 0;

    // Phase 1: 读取消息，close_conn 立即处理，非 close_conn 缓冲
    while (total_processed < BATCH_LIMIT) {
        if (state.findAppByFdOnWorker(worker_id, fd)) |app| {
            if (!close_conn.refreshUdsCloseReadInterest(app)) break;
        }
        const record = (try io.recvRecord(fd)) orelse break;
        total_processed += 1;
        const header = record.header;
        // 每条 IPC 记录的日志在 HTTP 负载下开销极高；
        // 保留它用于显式调试日志，避免在正常的 .info 部署中
        // 格式化或写入每条命令。
        std.log.debug("IPC handleClientCommand: fd={} msg_type={any} len={}", .{ fd, header.msg_type, header.len });

        if (header.msg_type == .close_conn or header.msg_type == .close_conn_batch) {
            try handleMessage(worker_id, fd, record);
        } else if (buf_count < batch.len) {
            batch[buf_count] = record;
            buf_count += 1;
        } else {
            try handleMessage(worker_id, fd, record);
        }
    }

    // Phase 2: 处理缓冲的非 close_conn 消息
    for (batch[0..buf_count]) |record| {
        try handleMessage(worker_id, fd, record);
    }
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

test "handler: legacy UDS close backpressure leaves the next record on the socket" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const worker_tables = @import("worker_tables.zig");
    const linux = std.os.linux;
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [128]u8 = undefined;
    const path = try std.fmt.bufPrintZ(&path_buffer, ".zig-cache/tmp/{s}/close-backpressure", .{tmp.sub_path});
    var app = try fixture.makeUdsTestAppAt(path);
    defer app.deinit();
    app.socket_fd = pair.server;
    const worker_id = state.workerForClientFd(pair.server);
    app.uds_worker_id = worker_id;
    app.client_worker_id = worker_id;
    try state.addAppToWorker(pair.server, &app);
    defer state.removeAppFromWorker(pair.server);

    const raw_epoll = linux.epoll_create1(linux.EPOLL.CLOEXEC);
    try std.testing.expectEqual(linux.E.SUCCESS, linux.errno(raw_epoll));
    const epoll_fd: i32 = @intCast(raw_epoll);
    defer _ = linux.close(epoll_fd);
    const previous_epoll = worker_tables.tables.worker_epoll_fds[worker_id];
    worker_tables.tables.worker_epoll_fds[worker_id] = epoll_fd;
    defer worker_tables.tables.worker_epoll_fds[worker_id] = previous_epoll;
    @import("epoll_register.zig").addEpollFd(epoll_fd, pair.server, linux.EPOLL.IN | linux.EPOLL.RDHUP);

    @memset(&app.deferred_uds_closes, zabi.Handle.INVALID);
    app.deferred_uds_close_count = app.deferred_uds_closes.len;
    const req = zabi.ipc.CloseConnReq{ .conn_id = zabi.Handle.INVALID };
    try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .close_conn, .len = @sizeOf(@TypeOf(req)) }, std.mem.asBytes(&req));
    try handleClientCommand(worker_id, pair.server);
    try std.testing.expect(app.deferred_uds_read_paused);
    var events: [1]linux.epoll_event = undefined;
    try std.testing.expectEqual(@as(usize, 0), linux.syscall4(linux.SYS.epoll_wait, @intCast(epoll_fd), @intFromPtr(&events), 1, 0));
    try std.testing.expectEqual(app.deferred_uds_closes.len, app.deferred_uds_close_count);

    close_conn.drainDeferredUdsCloses(worker_id, &app);
    try std.testing.expect(!app.deferred_uds_read_paused);
    try std.testing.expectEqual(@as(usize, 1), linux.syscall4(linux.SYS.epoll_wait, @intCast(epoll_fd), @intFromPtr(&events), 1, 0));
    try std.testing.expect(events[0].events & linux.EPOLL.IN != 0);
    try handleClientCommand(worker_id, pair.server);
    const response = try fixture.receiveDaemonRecord(zabi.ipc.CloseConnResp, pair.client, .close_conn);
    try std.testing.expectEqual(@intFromEnum(zabi.Error.INVALID), response.status);
}

test "handler: direct attach requires the capability granted at registration" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    const app_registry = &@import("app_registry.zig").registry;
    const pair = try fixture.UdsPair.open();
    defer pair.close();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [128]u8 = undefined;
    const path = try std.fmt.bufPrintZ(&path_buf, ".zig-cache/tmp/{s}/attach", .{tmp.sub_path});
    var app = try fixture.makeUdsTestAppAt(path);
    defer app.deinit();
    app.socket_fd = pair.server;
    app.uds_worker_id = 0;
    const generation: u64 = 0x1_0000_0001;
    app.app_runtime_handle = .{ .slot = 32768, .generation = generation };
    {
        app_registry.global_apps_lock.lock();
        defer app_registry.global_apps_lock.unlock();
        try app_registry.global_apps.append(std.heap.c_allocator, &app);
    }
    defer {
        app_registry.global_apps_lock.lock();
        defer app_registry.global_apps_lock.unlock();
        for (app_registry.global_apps.items, 0..) |item, index| {
            if (item == &app) {
                _ = app_registry.global_apps.swapRemove(index);
                break;
            }
        }
    }
    const cfg = cfg_injection.getMut();
    const saved = cfg.shard_direct_enabled;
    defer cfg.shard_direct_enabled = saved;

    const req = zabi.ipc.ShardDirectAttachReq{ .ring_capacity = 4 };
    for ([_]struct { enabled: bool, granted: bool, expected: zabi.Error }{
        .{ .enabled = false, .granted = true, .expected = .NOT_SUPPORTED },
        .{ .enabled = true, .granted = false, .expected = .NOT_SUPPORTED },
        .{ .enabled = true, .granted = true, .expected = .SUCCESS },
        .{ .enabled = true, .granted = true, .expected = .INVALID },
    }) |case| {
        cfg.shard_direct_enabled = case.enabled;
        app.shard_direct_negotiated = case.granted;
        const before_fd = app.shard_direct_fd;
        try fixture.sendRawUdsRecord(pair.client, .{ .msg_type = .shard_direct_attach, .len = @sizeOf(@TypeOf(req)) }, std.mem.asBytes(&req));
        try handleClientCommand(0, pair.server);
        var record = try io.recvResponseForTest(pair.client, .shard_direct_attach);
        defer record.closeFds();
        const response = try io.decodePayload(zabi.ipc.ShardDirectAttachResp, &record);
        try std.testing.expectEqual(@intFromEnum(case.expected), response.status);
        if (case.expected == .SUCCESS) {
            try std.testing.expect(app.shard_direct_fd >= 0);
            try std.testing.expectEqual(@as(u8, 1), record.fd_count);
            const linux = std.os.linux;
            const raw = linux.mmap(null, response.region_size, .{ .READ = true }, .{ .TYPE = .SHARED }, record.fds[0], 0);
            try std.testing.expectEqual(linux.E.SUCCESS, linux.errno(raw));
            const ptr: [*]align(4096) const u8 = @ptrFromInt(raw);
            const region = ptr[0..response.region_size];
            defer std.posix.munmap(region);
            const sd = zabi.shard_direct_shm;
            const header: *const sd.ShardDirectRegionHeader = @ptrCast(@alignCast(region.ptr));
            const layout = try sd.validateHeader(header, region.len);
            try std.testing.expectEqual(response.layout_hash, layout.layout_hash);
            try std.testing.expectEqual(app.shard_direct_layout.?, layout);
            try std.testing.expectEqual(@as(u16, @intCast(app.app_id)), header.app_id);
            try std.testing.expectEqual(generation, header.app_generation);
        } else {
            try std.testing.expectEqual(@as(u8, 0), record.fd_count);
            try std.testing.expectEqual(before_fd, app.shard_direct_fd);
        }
        try std.testing.expectEqual(@as(u32, 0), app.producer_refs.load(.acquire));
    }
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
