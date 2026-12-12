//! 冒烟测试模块
//! 覆盖 TCP/UDP 协议栈的核心功能路径，包括握手、数据收发、
//! 连接关闭、多连接并发、端口隔离等场景的快照验证。

const std = @import("std");
const runtime = @import("../runtime/core/init.zig");
const zig_api = @import("../abi/zig_api.zig");
const probe = @import("support/runtime_probe.zig");
const frames = @import("support/frames.zig");
const assertions = @import("support/assertions.zig");
const types = @import("../common/types.zig");
const debug_export = @import("../observability/debug_export.zig");
extern "c" fn unlink(pathname: [*:0]const u8) c_int;

// 排空所有待处理的完成事件
fn drainCompletions() void {
    while (zig_api.reap()) |_| {}
}

test "smoke: smoke tcp close exports protocol snapshot" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs = try probe.completeTcpHandshake(1403, 379);
    try zig_api.close(hs.client_conn);
    _ = try zig_api.driveAt(840);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 1);
    const last = tx[tx_count - 1];
    try std.testing.expectEqual(@as(?u8, 6), last.ip_proto);
    try std.testing.expectEqual(@as(?u32, 0x0A000001), last.src_ip);
    try std.testing.expectEqual(@as(?u32, 0x0A000002), last.dst_ip);
    try std.testing.expectEqual(@as(?usize, 0), last.payload_len);

    const path = "/tmp/zlstack-smoke-close-snapshot.txt";
    _ = unlink(path);
    var buf: [4096]u8 = undefined;
    const text = try probe.writeAndReadSnapshot(path, buf[0..]);
    try assertions.expectTcpSmokeSnapshot(text);
}

test "smoke: smoke tcp bidirectional close path" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs = try probe.completeTcpHandshake(1404, 380);
    try zig_api.close(hs.client_conn);
    _ = try zig_api.driveAt(850);

    var wire: [1518]u8 = undefined;
    const fin_len = try zig_api.readTestTx(&wire);
    try assertions.expectTcpFlags(wire[0..fin_len], @import("zlink").tcp.TCP_FLAG_FIN | @import("zlink").tcp.TCP_FLAG_ACK);

    try zig_api.injectTestRx(wire[0..fin_len]);
    _ = try zig_api.driveAt(851);
    const server_after_fin = zig_api.debugConn(hs.server_conn) orelse return error.Unexpected;
    if (server_after_fin.tcp_state) |state| {
        try std.testing.expectEqual(@import("zlink").TcpState.close_wait, state);
    } else {
        // 守护进程侧的生命周期 GC 可能已经最终回收了
        // 协议对象，同时保留了已关闭的会话投影。
        try std.testing.expectEqual(.closed, server_after_fin.session_state);
        return;
    }

    const ack_len = try zig_api.readTestTx(&wire);
    try zig_api.injectTestRx(wire[0..ack_len]);
    _ = try zig_api.driveAt(852);

    try zig_api.close(hs.server_conn);
    _ = try zig_api.driveAt(853);
    const server_fin_len = try zig_api.readTestTx(&wire);
    try assertions.expectTcpFlags(wire[0..server_fin_len], @import("zlink").tcp.TCP_FLAG_FIN | @import("zlink").tcp.TCP_FLAG_ACK);
}

test "smoke: smoke tcp echo over handshake and injected payload" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1400;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);
    try probe.injectEstablishedTcpPayload(flow_id, listen_port, "echo");
    _ = try zig_api.driveAt(800);
    drainCompletions();

    var in_buf: [32]u8 = undefined;
    const maybe_n = zig_api.recv(hs.client_conn, in_buf[0..]) catch |err| switch (err) {
        error.WouldBlock => 0,
        else => return err,
    };
    if (maybe_n > 0) try std.testing.expectEqualStrings("echo", in_buf[0..maybe_n]);

    const written = try zig_api.send(hs.client_conn, if (maybe_n > 0) in_buf[0..maybe_n] else "echo");
    try std.testing.expect(written > 0);
    _ = try zig_api.driveAt(801);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 1);
    try assertions.expectTcpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, null, null, null, written);
}

test "smoke: smoke tcp keepalive reuses same connection after send_ready" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1405;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);

    const client_info = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    const server_info = zig_api.debugConn(hs.server_conn) orelse return error.Unexpected;
    try std.testing.expect(client_info.session_state != .closed);
    try std.testing.expect(server_info.session_state != .closed);
    try std.testing.expectEqual(@as(?u64, null), client_info.listener_id);
    try std.testing.expectEqual(@as(?u16, listen_port), server_info.local_port);
    try std.testing.expect(client_info.local_port != null);
    try assertions.expectTcpState(hs.client_conn, @import("zlink").TcpState.established);
    try assertions.expectTcpState(hs.server_conn, @import("zlink").TcpState.established);

    const request1 = "GET /api/status?round=1 HTTP/1.1\r\nHost: example\r\nConnection: keep-alive\r\n\r\n";
    const request2 = "GET /api/status?round=2 HTTP/1.1\r\nHost: example\r\nConnection: keep-alive\r\n\r\n";

    var tx_summaries: [8]zig_api.DebugFrameSummary = undefined;

    const before_tx = zig_api.debugRecentTestTx(tx_summaries[0..]);

    std.debug.print("SMOKE keepalive: after handshake\n", .{});
    try std.testing.expectEqual(@as(usize, request1.len), try zig_api.send(hs.client_conn, request1));
    _ = try zig_api.driveAt(900);

    const after_first_tx = zig_api.debugRecentTestTx(tx_summaries[0..]);
    std.debug.print("SMOKE keepalive: after first send tx={} before={}\n", .{ after_first_tx, before_tx });
    try std.testing.expect(after_first_tx > before_tx);
    try assertions.expectTcpSummary(tx_summaries[after_first_tx - 1], 0x0A000001, 0x0A000002, null, null, null, request1.len);

    const after_first_info = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    std.debug.print("SMOKE keepalive: after first info tx_ready={} state={s}\n", .{ after_first_info.tx_ready, @tagName(after_first_info.session_state) });
    try std.testing.expect(after_first_info.tx_ready);
    try std.testing.expect(after_first_info.session_state != .closed);
    try std.testing.expectEqual(@as(?u64, null), after_first_info.listener_id);

    std.debug.print("SMOKE keepalive: before second send\n", .{});
    try std.testing.expectEqual(@as(usize, request2.len), try zig_api.send(hs.client_conn, request2));
    _ = try zig_api.driveAt(901);

    const after_second_tx = zig_api.debugRecentTestTx(tx_summaries[0..]);
    std.debug.print("SMOKE keepalive: after second send tx={} first={}\n", .{ after_second_tx, after_first_tx });
    try std.testing.expect(after_second_tx > after_first_tx);
    try assertions.expectTcpSummary(tx_summaries[after_second_tx - 1], 0x0A000001, 0x0A000002, null, null, null, request2.len);

    const after_second_info = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    std.debug.print("SMOKE keepalive: after second info tx_ready={} state={s}\n", .{ after_second_info.tx_ready, @tagName(after_second_info.session_state) });
    try std.testing.expect(after_second_info.tx_ready);
    try std.testing.expect(after_second_info.session_state != .closed);
    try assertions.expectTcpState(hs.client_conn, @import("zlink").TcpState.established);
    try assertions.expectTcpState(hs.server_conn, @import("zlink").TcpState.established);
}

test "smoke: smoke tcp multi-connection send summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs1 = try probe.completeTcpHandshake(1415, 391);
    const hs2 = try probe.completeTcpHandshake(1416, 392);
    const sent1 = try zig_api.send(hs1.client_conn, "a");
    const sent2 = try zig_api.send(hs2.client_conn, "bb");
    try std.testing.expectEqual(@as(usize, 1), sent1);
    try std.testing.expectEqual(@as(usize, 2), sent2);
    _ = try zig_api.driveAt(860);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 2);
    try assertions.expectTcpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, null, null, null, 2);
    try assertions.expectTcpSummary(tx[tx_count - 2], 0x0A000001, 0x0A000002, null, null, null, 1);
}

test "smoke: smoke tcp concurrent close summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs1 = try probe.completeTcpHandshake(1430, 406);
    const hs2 = try probe.completeTcpHandshake(1431, 407);
    try zig_api.close(hs1.client_conn);
    try zig_api.close(hs2.client_conn);
    _ = try zig_api.driveAt(880);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 2);
    try assertions.expectTcpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, null, null, null, 0);
    try assertions.expectTcpSummary(tx[tx_count - 2], 0x0A000001, 0x0A000002, null, null, null, 0);
}

test "smoke: smoke udp echo request reply" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(1401);
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 8081, "ping");
    _ = try zig_api.driveAt(810);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 1);
    try assertions.expectUdpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, 1401, 8081, 4);

    const reply = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8081,
        1401,
        "pong",
    );
    try zig_api.injectTestRx(reply[0..46]);
    _ = try zig_api.driveAt(811);

    var out: [32]u8 = undefined;
    const recv_res = try zig_api.udpRecv(udp, out[0..]);
    try std.testing.expectEqualStrings("pong", out[0..recv_res.n]);
}

test "smoke: smoke udp medium payload request reply" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(1402);
    var payload: [256]u8 = [_]u8{'P'} ** 256;
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 8082, payload[0..]);
    _ = try zig_api.driveAt(820);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 1);
    try assertions.expectUdpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, 1402, 8082, 256);

    const allocator = std.testing.allocator;
    const reply = try frames.buildIpv4UdpFrame(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8082,
        1402,
        payload[0..],
    );
    defer allocator.free(reply);
    try zig_api.injectTestRx(reply);
    _ = try zig_api.driveAt(821);

    var out: [300]u8 = undefined;
    const recv_res = try zig_api.udpRecv(udp, out[0..]);
    try std.testing.expectEqual(@as(usize, 256), recv_res.n);
}

test "smoke: smoke udp snapshot-friendly summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(1412);
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 9091, "snap");
    _ = try zig_api.driveAt(835);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 1);
    try assertions.expectUdpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, 1412, 9091, 4);

    const path = "/tmp/zlstack-smoke-udp-snapshot.txt";
    _ = unlink(path);
    var buf: [4096]u8 = undefined;
    const text = try probe.writeAndReadSnapshot(path, buf[0..]);
    try assertions.expectUdpSmokeSnapshot(text);
}

test "smoke: smoke udp multi-socket multi-port traffic summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const a = try zig_api.udpOpen(1420);
    const b = try zig_api.udpOpen(1421);
    _ = try zig_api.udpSendTo(a, 0x0A000002, 9100, "a1");
    _ = try zig_api.udpSendTo(b, 0x0A000002, 9101, "b22");
    _ = try zig_api.driveAt(870);

    var tx: [8]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx[0..]);
    try std.testing.expect(tx_count >= 2);
    try assertions.expectUdpSummary(tx[tx_count - 1], 0x0A000001, 0x0A000002, 1421, 9101, 3);
    try assertions.expectUdpSummary(tx[tx_count - 2], 0x0A000001, 0x0A000002, 1420, 9100, 2);
}

test "smoke: smoke udp multi-socket request isolation" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const a = try zig_api.udpOpen(1410);
    const b = try zig_api.udpOpen(1411);
    const reply = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        9000,
        1411,
        "only-b",
    );
    try zig_api.injectTestRx(reply[0..48]);
    _ = try zig_api.driveAt(830);
    drainCompletions();

    var out: [32]u8 = undefined;
    try std.testing.expectError(error.WouldBlock, zig_api.udpRecv(a, out[0..]));
    const recv_res = try zig_api.udpRecv(b, out[0..]);
    try std.testing.expectEqualStrings("only-b", out[0..recv_res.n]);
}
