//! 运行时探测辅助模块
//! 提供 ARP 缓存预热、TCP 握手辅助函数、
//! 调试快照的写入和读取功能。

const runtime = @import("../../runtime/core/init.zig");
const zig_api = @import("../../abi/zig_api.zig");
const frames = @import("frames.zig");
const std = @import("std");

// 获取单调时钟的当前纳秒时间
fn monotonicNowNs() u64 {
    var ts: std.c.timespec = .{ .sec = 0, .nsec = 0 };
    const rc = std.c.clock_gettime(std.c.CLOCK.MONOTONIC, &ts);
    return if (rc == 0)
        @intCast(@as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec)))
    else
        0;
}

// 预热 ARP 缓存，在所有 shard 的引擎中插入已知 MAC 映射
pub fn seedArp() !void {
    const rt = runtime.getOrInit();
    const now = monotonicNowNs();
    var seeded = false;
    for (rt.shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            engine.getArpCache().insert(0x0A000002, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 }, now);
            engine.getArpCache().insert(0x0A000003, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x03 }, now);
            seeded = true;
        }
    }
    if (!seeded) return error.NotSupported;
}

// 排空所有待处理的完成事件
pub fn drainCompletions() void {
    while (zig_api.reap()) |_| {}
}

// 完成完整的 TCP 三次握手，返回监听器、客户端和服务端连接句柄
pub fn completeTcpHandshake(listen_port: u16, flow_id: u64) !struct { listener: u64, client_conn: u64, server_conn: u64 } {
    const listener = try zig_api.listen(listen_port);
    const remote_ip: u32 = 0x0A000002;
    const remote_port: u16 = @as(u16, @intCast((flow_id % 64511) + 1024));
    const client_conn = try zig_api.connect(remote_ip, remote_port);
    _ = try zig_api.driveAt(1);

    var wire: [1518]u8 = undefined;
    const syn_len = try zig_api.readTestTx(&wire);
    std.debug.print("DEBUG HANDSHAKE: syn_len={}\n", .{syn_len});
    try zig_api.injectTestRx(wire[0..syn_len]);
    _ = try zig_api.driveAt(2);

    const syn_ack_len = try zig_api.readTestTx(&wire);
    std.debug.print("DEBUG HANDSHAKE: syn_ack_len={}\n", .{syn_ack_len});
    try zig_api.injectTestRx(wire[0..syn_ack_len]);
    _ = try zig_api.driveAt(3);

    const ack_len = try zig_api.readTestTx(&wire);
    std.debug.print("DEBUG HANDSHAKE: ack_len={}\n", .{ack_len});
    // 完全按 zlink 生成的方式注入 ACK；线上路径已
    // 正确确认 SYN-ACK 序列。
    try zig_api.injectTestRx(wire[0..ack_len]);
    _ = try zig_api.driveAt(4);
    _ = try zig_api.wait(1);
    const server_conn = try zig_api.accept(listener);

    const client_info = zig_api.debugConn(client_conn);
    const server_info = zig_api.debugConn(server_conn);
    std.debug.print("DEBUG HANDSHAKE: client_state={s} server_state={s}\n", .{
        if (client_info) |info| if (info.tcp_state) |ts| @tagName(ts) else "none" else "null",
        if (server_info) |info| if (info.tcp_state) |ts| @tagName(ts) else "none" else "null",
    });

    return .{ .listener = listener, .client_conn = client_conn, .server_conn = server_conn };
}

/// 负向握手探测。它有意修改最终 ACK，且绝不
/// 声称服务器连接已被接受；调用方可断言监听器保持
/// 不接受状态，而不污染正常握手辅助函数。
pub fn completeTcpHandshakeWithWrongAck(listen_port: u16, flow_id: u64) !struct { listener: u64, client_conn: u64 } {
    const listener = try zig_api.listen(listen_port);
    const remote_ip: u32 = 0x0A000002;
    const remote_port: u16 = @as(u16, @intCast((flow_id % 64511) + 1024));
    const client_conn = try zig_api.connect(remote_ip, remote_port);
    _ = try zig_api.driveAt(10);

    var wire: [1518]u8 = undefined;
    const syn_len = try zig_api.readTestTx(&wire);
    try zig_api.injectTestRx(wire[0..syn_len]);
    _ = try zig_api.driveAt(11);

    const syn_ack_len = try zig_api.readTestTx(&wire);
    try zig_api.injectTestRx(wire[0..syn_ack_len]);
    _ = try zig_api.driveAt(12);

    const ack_len = try zig_api.readTestTx(&wire);
    const ack_num = std.mem.readInt(u32, wire[42..46], .big);
    // 有意跳过正常辅助函数使用的合法下一序列 ACK 值，
    // 使此辅助函数保持独立的负向探测。
    std.mem.writeInt(u32, wire[42..46], ack_num +% 2, .big);
    try zig_api.injectTestRx(wire[0..ack_len]);
    _ = try zig_api.driveAt(13);
    _ = try zig_api.wait(1);

    return .{ .listener = listener, .client_conn = client_conn };
}
pub fn injectEstablishedTcpPayload(flow_id: u64, listen_port: u16, payload: []const u8) !void {
    const seqack = frames.establishedSeqAck();
    const src_port: u16 = @as(u16, @intCast((flow_id % 64511) + 1024));
    const frame = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        listen_port,
        src_port,
        seqack.seq,
        seqack.ack,
        @import("zlink").tcp.TCP_FLAG_ACK | @import("zlink").tcp.TCP_FLAG_PSH,
        payload,
    );
    try zig_api.injectTestRx(frame[0 .. 14 + 20 + 20 + payload.len]);
}

// 从文件读取快照内容
pub fn readSnapshot(path: [*:0]const u8, out: []u8) ![]const u8 {
    const fd_rc = std.os.linux.open(path, .{ .ACCMODE = .RDONLY }, 0);
    if (std.os.linux.errno(fd_rc) != .SUCCESS) return error.Unexpected;
    const fd: i32 = @intCast(fd_rc);
    defer _ = std.os.linux.close(fd);
    const nread_rc = std.os.linux.read(fd, out.ptr, out.len);
    if (std.os.linux.errno(nread_rc) != .SUCCESS) return error.Unexpected;
    return out[0..@as(usize, @intCast(nread_rc))];
}

// 写入调试快照并读取其内容
pub fn writeAndReadSnapshot(path: [*:0]const u8, out: []u8) ![]const u8 {
    const debug_export = @import("../../observability/debug_export.zig");
    try debug_export.writeSnapshot(std.mem.span(path));
    return readSnapshot(path, out);
}
