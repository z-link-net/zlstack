//! UDS IPC 记录收发：SOCK_SEQPACKET 控制记录的发送与接收。
const std = @import("std");
const zabi = @import("zlstack_abi");
const app_mod = @import("app.zig");
const state = @import("state.zig");
const App = app_mod.App;

const header_len = @sizeOf(zabi.ipc.IpcHeader);
const max_payload_len = zabi.ipc.MAX_IPC_RECORD_BYTES - header_len;
// P0-PERF 2026-09-01: 批量 accept 一次返回 2*ACCEPT_BATCH_MAX 个 eventfd，
// max_record_fds 从 2 提升到 32（16 连接 × rx/tx）。SCM_RIGHTS 单条 cmsg 可承载。
const max_record_fds = 2 * zabi.ipc.ACCEPT_BATCH_MAX;
const control_len = std.mem.alignForward(
    usize,
    @sizeOf(std.os.linux.cmsghdr) + max_record_fds * @sizeOf(i32),
    @alignOf(std.os.linux.cmsghdr),
);

pub const IpcRecord = struct {
    header: zabi.ipc.IpcHeader,
    payload: [max_payload_len]u8 = undefined,
    payload_len: usize,
    fds: [max_record_fds]i32 = [_]i32{-1} ** max_record_fds,
    fd_count: u8 = 0,

    pub fn payloadSlice(self: *const IpcRecord) []const u8 {
        return self.payload[0..self.payload_len];
    }

    pub fn closeFds(self: *IpcRecord) void {
        for (self.fds[0..self.fd_count]) |fd| {
            if (fd >= 0) _ = std.os.linux.close(fd);
        }
        self.fds = [_]i32{-1} ** max_record_fds;
        self.fd_count = 0;
    }
};

pub fn indexConnSlot(shard: u16, local_id: u64) ?struct { shard: u16, local_id: usize } {
    if (shard >= state.MAX_SHARDS) return null;
    if (local_id >= state.MAX_CONNS_PER_SHARD) return null;
    return .{ .shard = shard, .local_id = @intCast(local_id) };
}

fn sendmsgOneRecord(fd: i32, header: *const zabi.ipc.IpcHeader, payload: []const u8, fds: []const i32) !void {
    if (fds.len > max_record_fds) return error.TooManyFds;

    var iov = [2]std.posix.iovec{
        .{ .base = @ptrCast(@constCast(header)), .len = header_len },
        .{ .base = @constCast(payload.ptr), .len = payload.len },
    };
    const cmsg_len = @sizeOf(std.os.linux.cmsghdr) + fds.len * @sizeOf(i32);
    const cmsg_space = if (fds.len == 0) 0 else std.mem.alignForward(usize, cmsg_len, @alignOf(std.os.linux.cmsghdr));
    var control_buf: [control_len]u8 align(@alignOf(std.os.linux.cmsghdr)) = undefined;

    if (fds.len != 0) {
        @memset(control_buf[0..cmsg_space], 0);
        const cmsg: *std.os.linux.cmsghdr = @ptrCast(@alignCast(&control_buf[0]));
        cmsg.len = cmsg_len;
        cmsg.level = std.os.linux.SOL.SOCKET;
        cmsg.type = std.os.linux.SCM.RIGHTS;
        const fd_ptr: [*]i32 = @ptrCast(@alignCast(&control_buf[@sizeOf(std.os.linux.cmsghdr)]));
        for (fds, 0..) |sent_fd, idx| fd_ptr[idx] = sent_fd;
    }

    var msg = std.os.linux.msghdr{
        .name = null,
        .namelen = 0,
        .iov = &iov,
        .iovlen = iov.len,
        .control = if (fds.len == 0) null else &control_buf[0],
        .controllen = cmsg_space,
        .flags = 0,
    };
    // App 可能关闭其 SOCK_SEQPACKET 端点，而 UDS worker 仍
    // 持有已排队的 completion/event。MSG_NOSIGNAL 会把该竞态
    // 转为普通的 EPIPE/SendMsgFailed 结果，而不是在进程边界
    // 触发 SIGPIPE 终止 zlstackd。
    const send_flags = std.os.linux.MSG.DONTWAIT | std.os.linux.MSG.NOSIGNAL;
    const rc = std.os.linux.syscall3(std.os.linux.SYS.sendmsg, @intCast(fd), @intFromPtr(&msg), send_flags);
    const err = std.os.linux.errno(rc);
    if (err != .SUCCESS) {
        if (err == .AGAIN) return error.WouldBlock;
        if (err == .INTR) return error.Interrupted;
        std.log.err("sendmsgOneRecord failed: fd={} err={s} ({d}) fds_len={d}", .{
            fd, @tagName(err), @intFromEnum(err), fds.len,
        });
        return error.SendMsgFailed;
    }
    if (rc != header_len + payload.len) return error.PartialRecord;
}

/// 发送一条完整的 SOCK_SEQPACKET 控制记录。调用方拥有所提供 fd 的所有权。
pub fn sendRecord(fd: i32, msg_type: zabi.ipc.IpcMsgType, payload: []const u8, fds: []const i32) !void {
    if (payload.len > max_payload_len) return error.RecordTooLarge;
    const header = zabi.ipc.IpcHeader{
        .msg_type = msg_type,
        .reserved = 0,
        .len = @intCast(payload.len),
    };
    try sendmsgOneRecord(fd, &header, payload, fds);
}

/// 在应用的的控制 socket 上串行化所有 daemon 到 app 的记录。
pub fn sendRecordLocked(app: *App, msg_type: zabi.ipc.IpcMsgType, payload: []const u8, fds: []const i32) !void {
    app.write_mutex.lock();
    defer app.write_mutex.unlock();
    try sendRecord(app.socket_fd, msg_type, payload, fds);
}

/// 从拥有 `app.socket_fd` 的 UDS worker 发送一条记录。
///
/// 拥有 worker 已串行化了该 App 的命令处理、重试交付和
/// socket 写入。保留互斥锁以支持跨线程异步写者，
/// 但在该拥有者路径上避免额外的串行化层。
pub fn sendRecordFromOwner(app: *App, msg_type: zabi.ipc.IpcMsgType, payload: []const u8, fds: []const i32) !void {
    try sendRecord(app.socket_fd, msg_type, payload, fds);
}

fn parseReceivedFds(control: []const u8, record: *IpcRecord) !void {
    var offset: usize = 0;
    var unsupported_control = false;
    while (offset < control.len) {
        if (control.len - offset < @sizeOf(std.os.linux.cmsghdr)) return error.InvalidControlMessage;
        const cmsg: *align(1) const std.os.linux.cmsghdr = @ptrCast(control[offset..].ptr);
        const cmsg_len = cmsg.len;
        if (cmsg_len < @sizeOf(std.os.linux.cmsghdr) or cmsg_len > control.len - offset) return error.InvalidControlMessage;
        if (cmsg.level != std.os.linux.SOL.SOCKET or cmsg.type != std.os.linux.SCM.RIGHTS) {
            unsupported_control = true;
        } else {
            const fd_bytes = cmsg_len - @sizeOf(std.os.linux.cmsghdr);
            if (fd_bytes % @sizeOf(i32) != 0) return error.InvalidControlMessage;
            const fd_count = fd_bytes / @sizeOf(i32);
            const fd_ptr: [*]align(1) const i32 = @ptrCast(control[offset + @sizeOf(std.os.linux.cmsghdr) ..].ptr);
            for (0..fd_count) |idx| {
                const received_fd = fd_ptr[idx];
                if (record.fd_count == max_record_fds) {
                    _ = std.os.linux.close(received_fd);
                    return error.TooManyFds;
                }
                record.fds[record.fd_count] = received_fd;
                record.fd_count += 1;
            }
        }

        const next = std.mem.alignForward(usize, cmsg_len, @alignOf(std.os.linux.cmsghdr));
        if (next > control.len - offset) return error.InvalidControlMessage;
        offset += next;
    }
    if (unsupported_control) return error.InvalidControlMessage;
}

fn decodeHeader(raw: []const u8) !zabi.ipc.IpcHeader {
    if (raw.len < header_len) return error.InvalidHeader;
    const msg_type: zabi.ipc.IpcMsgType = switch (raw[4]) {
        @intFromEnum(zabi.ipc.IpcMsgType.register_app) => .register_app,
        @intFromEnum(zabi.ipc.IpcMsgType.bind_port) => .bind_port,
        @intFromEnum(zabi.ipc.IpcMsgType.connect_req) => .connect_req,
        @intFromEnum(zabi.ipc.IpcMsgType.accept_conn) => .accept_conn,
        @intFromEnum(zabi.ipc.IpcMsgType.accept_conn_batch) => .accept_conn_batch,
        @intFromEnum(zabi.ipc.IpcMsgType.close_conn) => .close_conn,
        @intFromEnum(zabi.ipc.IpcMsgType.close_conn_batch) => .close_conn_batch,
        @intFromEnum(zabi.ipc.IpcMsgType.async_event) => .async_event,
        @intFromEnum(zabi.ipc.IpcMsgType.register_async) => .register_async,
        @intFromEnum(zabi.ipc.IpcMsgType.bind_port_all) => .bind_port_all,
        @intFromEnum(zabi.ipc.IpcMsgType.bind_udp_port) => .bind_udp_port,
        @intFromEnum(zabi.ipc.IpcMsgType.get_dns_config) => .get_dns_config,
        @intFromEnum(zabi.ipc.IpcMsgType.bind_udp_auto) => .bind_udp_auto,
        @intFromEnum(zabi.ipc.IpcMsgType.register_worker) => .register_worker,
        @intFromEnum(zabi.ipc.IpcMsgType.handoff_takeover) => .handoff_takeover,
        @intFromEnum(zabi.ipc.IpcMsgType.share_umem) => .share_umem,
        @intFromEnum(zabi.ipc.IpcMsgType.set_tls_crypto) => .set_tls_crypto,
        @intFromEnum(zabi.ipc.IpcMsgType.shard_direct_attach) => .shard_direct_attach,
        else => return error.InvalidHeader,
    };
    return .{
        .magic = std.mem.readInt(u32, raw[0..4], .little),
        .msg_type = msg_type,
        .reserved = raw[5],
        .len = std.mem.readInt(u16, raw[6..8], .little),
    };
}

fn validateInboundCommand(record: *const IpcRecord, total_len: usize) !void {
    if (record.header.magic != zabi.contract.magic.ipc or record.header.reserved != 0) return error.InvalidHeader;
    const expected_len = zabi.ipc.expectedRequestLen(record.header.msg_type) orelse return error.InvalidHeader;
    if (record.header.msg_type == .register_app and record.payload_len == @sizeOf(zabi.ipc.RegisterAppReqV1)) {
        if (record.header.len != @sizeOf(zabi.ipc.RegisterAppReqV1) or total_len != header_len + @sizeOf(zabi.ipc.RegisterAppReqV1)) {
            return error.InvalidHeader;
        }
    } else {
        if (record.header.len != expected_len or record.payload_len != expected_len or total_len != header_len + expected_len) return error.InvalidHeader;
    }
    if (record.fd_count != 0) return error.UnexpectedFdCount;
}

fn recvRecordRaw(fd: i32) !?IpcRecord {
    var raw: [zabi.ipc.MAX_IPC_RECORD_BYTES]u8 = undefined;
    var control_buf: [control_len]u8 align(@alignOf(std.os.linux.cmsghdr)) = undefined;
    var iov = [1]std.posix.iovec{.{ .base = &raw, .len = raw.len }};
    var msg = std.os.linux.msghdr{
        .name = null,
        .namelen = 0,
        .iov = &iov,
        .iovlen = iov.len,
        .control = &control_buf[0],
        .controllen = control_buf.len,
        .flags = 0,
    };

    const rc = std.os.linux.syscall3(
        std.os.linux.SYS.recvmsg,
        @intCast(fd),
        @intFromPtr(&msg),
        std.os.linux.MSG.DONTWAIT | std.os.linux.MSG.CMSG_CLOEXEC,
    );
    const err = std.os.linux.errno(rc);
    if (err != .SUCCESS) {
        if (err == .AGAIN) return null;
        if (err == .INTR) return error.Interrupted;
        // SOCK_SEQPACKET 对端可能在 epoll 交付与
        // recvmsg 之间消失。Linux 将这种正常的辅助通道拆除报告为
        // ECONNRESET/ENOTCONN/EPIPE，而不是返回零长度记录。
        // 保持在既有 EOF 清理路径上；只有格式错误的记录或
        // 无关的接收失败才是协议错误。
        switch (err) {
            .CONNRESET, .CONNABORTED, .NOTCONN, .PIPE, .SHUTDOWN, .BADF => return error.Eof,
            else => {
                std.log.warn("uds recvRecord fd={}: recvmsg errno={any}", .{ fd, err });
            },
        }
        return error.ReceiveFailed;
    }
    var record = IpcRecord{
        .header = undefined,
        .payload_len = 0,
    };
    errdefer record.closeFds();
    try parseReceivedFds(control_buf[0..msg.controllen], &record);
    // SOCK_SEQPACKET 允许零字节记录携带辅助数据。
    // 先解析，以便 errdefer 关闭任何已安装的 SCM_RIGHTS 描述符。
    if (rc == 0) return error.Eof;

    const total_len: usize = @intCast(rc);
    if ((msg.flags & (std.os.linux.MSG.TRUNC | std.os.linux.MSG.CTRUNC)) != 0) return error.TruncatedRecord;
    record.header = try decodeHeader(raw[0..total_len]);
    if (total_len < header_len) return error.InvalidHeader;
    record.payload_len = total_len - header_len;
    @memcpy(record.payload[0..record.payload_len], raw[header_len..total_len]);
    return record;
}

/// 接收一条命令记录，仅当非阻塞 socket 无记录时返回 null。
/// 任何接收到的描述符都会在返回校验失败前关闭。
pub fn recvRecord(fd: i32) !?IpcRecord {
    var record = (try recvRecordRaw(fd)) orelse return null;
    errdefer record.closeFds();
    try validateInboundCommand(&record, header_len + record.payload_len);
    return record;
}

pub fn recvResponseForTest(fd: i32, expected_type: zabi.ipc.IpcMsgType) !IpcRecord {
    if (!@import("builtin").is_test) @compileError("test-only response reader");
    var record = (try recvRecordRaw(fd)) orelse return error.TestUnexpectedResult;
    errdefer record.closeFds();
    try std.testing.expectEqual(expected_type, record.header.msg_type);
    try std.testing.expectEqual(zabi.contract.magic.ipc, record.header.magic);
    try std.testing.expectEqual(@as(u8, 0), record.header.reserved);
    try std.testing.expectEqual(record.payload_len, @as(usize, record.header.len));
    try validateResponse(expected_type, record.payloadSlice(), record.fds[0..record.fd_count]);
    return record;
}

pub fn decodePayload(comptime T: type, record: *const IpcRecord) !T {
    if (T == zabi.ipc.RegisterAppReq and record.payload_len == @sizeOf(zabi.ipc.RegisterAppReqV1)) {
        const v1: *align(1) const zabi.ipc.RegisterAppReqV1 = @ptrCast(record.payload[0..@sizeOf(zabi.ipc.RegisterAppReqV1)].ptr);
        return zabi.ipc.RegisterAppReq{
            .pid = v1.pid,
            .worker_count = v1.worker_count,
            .min_ring_capacity = 0,
            .requested_abi_version = 1,
        };
    }
    if (record.payload_len != @sizeOf(T)) return error.InvalidHeader;
    const value: *align(1) const T = @ptrCast(record.payload[0..@sizeOf(T)].ptr);
    return value.*;
}

fn validateResponse(msg_type: zabi.ipc.IpcMsgType, payload: []const u8, fds: []const i32) !void {
    const expected_len = zabi.ipc.expectedResponseLen(msg_type) orelse return error.InvalidResponseSchema;
    const legacy_ok = (msg_type == .accept_conn and payload.len == zabi.ipc.ACCEPT_CONN_RESP_LEGACY_SIZE) or
        (msg_type == .accept_conn_batch and payload.len == zabi.ipc.ACCEPT_BATCH_RESP_LEGACY_SIZE);
    if (payload.len != expected_len and !legacy_ok) return error.InvalidResponseSchema;
    if (msg_type == .async_event) {
        if (fds.len != 0) return error.UnexpectedFdCount;
        return;
    }

    if (msg_type == .register_app) {
        // 共享 worker eventfd 模式传 2 个 fd（rx_efd、tx_efd），legacy 模式可能传 0 个；
        // Stage3-① 协商 per-worker RX 唤醒后为 2+N（N<=MAX_WORKER_RX_EFDS）。
        if (fds.len == 2 or fds.len == 0) return;
        if (fds.len > 2 and fds.len <= 2 + zabi.ipc.MAX_WORKER_RX_EFDS) return;
        return error.UnexpectedFdCount;
    }

    if (msg_type == .share_umem) {
        // 成功时携带 1 个 UMEM memfd，失败时 0 个。
        if (fds.len > 1) return error.UnexpectedFdCount;
        return;
    }

    if (msg_type == .shard_direct_attach) {
        // 成功必须携带一个 region memfd，失败须返回零个。
        const is_success = std.mem.readInt(i32, payload[0..@sizeOf(i32)], .little) == @intFromEnum(zabi.Error.SUCCESS);
        const expected_fds: usize = if (is_success) 1 else 0;
        if (fds.len != expected_fds) return error.UnexpectedFdCount;
        return;
    }

    if (msg_type == .accept_conn_batch) {
        // 共享 eventfd 模式传 0 个 fd；legacy per-conn 传 2 * count 个 fd。
        if (fds.len == 0) return;
        const count = if (std.mem.readInt(i32, payload[0..@sizeOf(i32)], .little) == @intFromEnum(zabi.Error.SUCCESS))
            std.mem.readInt(u32, payload[@sizeOf(i32) .. @sizeOf(i32) + @sizeOf(u32)], .little)
        else
            0;
        if (fds.len != 2 * count) return error.UnexpectedFdCount;
        return;
    }

    if (msg_type == .connect_req) {
        // 共享 eventfd 模式传 0 个 fd；legacy 模式传 2 个 fd。
        if (fds.len != 2 and fds.len != 0) return error.UnexpectedFdCount;
        return;
    }

    const needs_eventfds = switch (msg_type) {
        .accept_conn => std.mem.readInt(i32, payload[0..@sizeOf(i32)], .little) == @intFromEnum(zabi.Error.SUCCESS),
        else => false,
    };
    const expected_fd_count: usize = if (needs_eventfds) 2 else 0;
    if (fds.len != expected_fd_count) return error.UnexpectedFdCount;
}

test "ipc: direct attach response requires one fd on success and none on failure" {
    const fds = [_]i32{ 3, 4 };
    var response = zabi.ipc.ShardDirectAttachResp{};
    try std.testing.expectError(error.UnexpectedFdCount, validateResponse(.shard_direct_attach, std.mem.asBytes(&response), &.{}));
    try validateResponse(.shard_direct_attach, std.mem.asBytes(&response), fds[0..1]);
    try std.testing.expectError(error.UnexpectedFdCount, validateResponse(.shard_direct_attach, std.mem.asBytes(&response), &fds));
    response.status = @intFromEnum(zabi.Error.NOT_SUPPORTED);
    try validateResponse(.shard_direct_attach, std.mem.asBytes(&response), &.{});
    try std.testing.expectError(error.UnexpectedFdCount, validateResponse(.shard_direct_attach, std.mem.asBytes(&response), fds[0..1]));
}

pub fn sendAsyncEvent(app: *App, event_type: zabi.ipc.AsyncEventType, handle: u64) void {
    const stage = @import("../../observability/stats.zig").globalStageStats();
    _ = stage.control_async_send_calls.fetchAdd(1, .monotonic);
    const event = zabi.ipc.AsyncEvent{ .event_type = event_type, .handle = handle };
    sendRecordLocked(app, .async_event, std.mem.asBytes(&event), &.{}) catch |err| {
        _ = stage.control_async_send_failures.fetchAdd(1, .monotonic);
        std.log.warn("sendAsyncEvent failed: {any}", .{err});
    };
}

pub fn writeIpcResponseToAppOrFd(app_opt: ?*App, fd: i32, msg_type: zabi.ipc.IpcMsgType, body_ptr: [*]const u8, body_len: usize) !void {
    const payload = body_ptr[0..body_len];
    try validateResponse(msg_type, payload, &.{});
    if (app_opt) |app| {
        if (app.socket_fd == fd) {
            try sendRecordFromOwner(app, msg_type, payload, &.{});
            return;
        }
    }
    try sendRecord(fd, msg_type, payload, &.{});
}

pub fn writeIpcResponseToAppOrFdWithFds(app_opt: ?*App, fd: i32, msg_type: zabi.ipc.IpcMsgType, body_ptr: [*]const u8, body_len: usize, fds: []const i32) !void {
    const payload = body_ptr[0..body_len];
    try validateResponse(msg_type, payload, fds);
    if (app_opt) |app| {
        if (app.socket_fd == fd) {
            try sendRecordFromOwner(app, msg_type, payload, fds);
            return;
        }
    }
    try sendRecord(fd, msg_type, payload, fds);
}

test "ipc: empty and short requests close SCM_RIGHTS descriptors" {
    for ([_]usize{ 1, 0 }) |length| {
        var sockets: [2]i32 = undefined;
        if (std.os.linux.errno(std.os.linux.socketpair(std.os.linux.AF.UNIX, std.os.linux.SOCK.SEQPACKET, 0, &sockets)) != .SUCCESS) return error.TestSocketPairFailed;
        defer _ = std.os.linux.close(sockets[0]);
        defer _ = std.os.linux.close(sockets[1]);
        const raw_fd = std.os.linux.eventfd(0, std.os.linux.EFD.CLOEXEC);
        if (std.os.linux.errno(raw_fd) != .SUCCESS) return error.EventfdFailed;
        const sent_fd: i32 = @intCast(raw_fd);
        defer _ = std.os.linux.close(sent_fd);
        const candidate_raw = std.os.linux.fcntl(sent_fd, std.os.linux.F.DUPFD_CLOEXEC, 0);
        if (std.os.linux.errno(candidate_raw) != .SUCCESS) return error.TestDuplicateFailed;
        const candidate: i32 = @intCast(candidate_raw);
        _ = std.os.linux.close(candidate);
        var candidate_open = true;
        defer if (candidate_open) {
            _ = std.os.linux.close(candidate);
        };

        var payload = [_]u8{0};
        var iov = [_]std.posix.iovec{.{ .base = &payload, .len = length }};
        var control: [std.mem.alignForward(usize, @sizeOf(std.os.linux.cmsghdr) + @sizeOf(i32), @alignOf(std.os.linux.cmsghdr))]u8 align(@alignOf(std.os.linux.cmsghdr)) = [_]u8{0} ** std.mem.alignForward(usize, @sizeOf(std.os.linux.cmsghdr) + @sizeOf(i32), @alignOf(std.os.linux.cmsghdr));
        const cmsg: *std.os.linux.cmsghdr = @ptrCast(@alignCast(&control));
        cmsg.* = .{ .len = @sizeOf(std.os.linux.cmsghdr) + @sizeOf(i32), .level = std.os.linux.SOL.SOCKET, .type = std.os.linux.SCM.RIGHTS };
        const fd_ptr: *i32 = @ptrCast(@alignCast(&control[@sizeOf(std.os.linux.cmsghdr)]));
        fd_ptr.* = sent_fd;
        var msg = std.os.linux.msghdr{ .name = null, .namelen = 0, .iov = &iov, .iovlen = 1, .control = &control, .controllen = control.len, .flags = 0 };
        const sent = std.os.linux.syscall3(std.os.linux.SYS.sendmsg, @intCast(sockets[0]), @intFromPtr(&msg), std.os.linux.MSG.NOSIGNAL);
        if (std.os.linux.errno(sent) != .SUCCESS or sent != length) return error.TestSendFailed;
        if (length == 0) {
            try std.testing.expectError(error.Eof, recvRecord(sockets[1]));
        } else {
            try std.testing.expectError(error.InvalidHeader, recvRecord(sockets[1]));
        }
        const fd_status = std.os.linux.errno(std.os.linux.fcntl(candidate, std.os.linux.F.GETFD, 0));
        if (fd_status == .BADF) candidate_open = false;
        try std.testing.expectEqual(std.os.linux.E.BADF, fd_status);
    }
}

test "ipc: server rejects credentials without leaking following SCM_RIGHTS" {
    for ([_]usize{1}) |length| {
        var sockets: [2]i32 = undefined;
        if (std.os.linux.errno(std.os.linux.socketpair(std.os.linux.AF.UNIX, std.os.linux.SOCK.SEQPACKET, 0, &sockets)) != .SUCCESS) return error.TestSocketPairFailed;
        defer _ = std.os.linux.close(sockets[0]);
        defer _ = std.os.linux.close(sockets[1]);
        const enabled: i32 = 1;
        const set_rc = std.os.linux.setsockopt(sockets[1], std.os.linux.SOL.SOCKET, std.os.linux.SO.PASSCRED, @ptrCast(&enabled), @sizeOf(i32));
        if (std.os.linux.errno(set_rc) != .SUCCESS) return error.TestSocketOptionFailed;
        const raw_fd = std.os.linux.eventfd(0, std.os.linux.EFD.CLOEXEC);
        if (std.os.linux.errno(raw_fd) != .SUCCESS) return error.EventfdFailed;
        const sent_fd: i32 = @intCast(raw_fd);
        defer _ = std.os.linux.close(sent_fd);
        const candidate_raw = std.os.linux.fcntl(sent_fd, std.os.linux.F.DUPFD_CLOEXEC, 0);
        if (std.os.linux.errno(candidate_raw) != .SUCCESS) return error.TestDuplicateFailed;
        const candidate: i32 = @intCast(candidate_raw);
        _ = std.os.linux.close(candidate);
        var candidate_open = true;
        defer if (candidate_open) {
            _ = std.os.linux.close(candidate);
        };

        var payload = [_]u8{0};
        var iov = [_]std.posix.iovec{.{ .base = &payload, .len = length }};
        var control: [std.mem.alignForward(usize, @sizeOf(std.os.linux.cmsghdr) + @sizeOf(i32), @alignOf(std.os.linux.cmsghdr))]u8 align(@alignOf(std.os.linux.cmsghdr)) = [_]u8{0} ** std.mem.alignForward(usize, @sizeOf(std.os.linux.cmsghdr) + @sizeOf(i32), @alignOf(std.os.linux.cmsghdr));
        const cmsg: *std.os.linux.cmsghdr = @ptrCast(@alignCast(&control));
        cmsg.* = .{ .len = @sizeOf(std.os.linux.cmsghdr) + @sizeOf(i32), .level = std.os.linux.SOL.SOCKET, .type = std.os.linux.SCM.RIGHTS };
        const fd_ptr: *i32 = @ptrCast(@alignCast(&control[@sizeOf(std.os.linux.cmsghdr)]));
        fd_ptr.* = sent_fd;
        var msg = std.os.linux.msghdr{ .name = null, .namelen = 0, .iov = &iov, .iovlen = 1, .control = &control, .controllen = control.len, .flags = 0 };
        const sent = std.os.linux.syscall3(std.os.linux.SYS.sendmsg, @intCast(sockets[0]), @intFromPtr(&msg), std.os.linux.MSG.NOSIGNAL);
        if (std.os.linux.errno(sent) != .SUCCESS or sent != length) return error.TestSendFailed;
        try std.testing.expectError(error.InvalidControlMessage, recvRecord(sockets[1]));
        const fd_status = std.os.linux.errno(std.os.linux.fcntl(candidate, std.os.linux.F.GETFD, 0));
        if (fd_status == .BADF) candidate_open = false;
        try std.testing.expectEqual(std.os.linux.E.BADF, fd_status);
    }
}
