// debug-print-surface: 隔离 UDP 集成夹具的产品输出。
//! UDP 集成测试独立入口
//! 在隔离环境中验证 UDP 协议栈的 echo 通信和端口隔离功能。
//! 不依赖 zlstack 模块，直接引用运行时和 zig_api 进行测试。

const std = @import("std");
const runtime = @import("runtime/core/init.zig");
const zig_api = @import("abi/zig_api.zig");
const probe = @import("tests/support/runtime_probe.zig");
const frames = @import("tests/support/frames.zig");

fn seedArpForUdp(udp: zig_api.UdpHandle) !void {
    const rt = runtime.getOrInit();
    const shard = rt.shardForConn(udp) orelse return error.NotSupported;
    const engine = shard.protocolEngine() orelse return error.NotSupported;
    engine.getArpCache().insert(0x0A000002, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 }, 0);
    engine.getArpCache().insert(0x0A000003, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x03 }, 0);
}

// 验证 UDP echo 通信：发送 "ping"，接收 "pong"
fn checkUdpEcho() !void {
    runtime.shutdown();
    defer runtime.shutdown();

    const udp = try zig_api.udpOpen(18001);
    try seedArpForUdp(udp);
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 8081, "ping");
    _ = try zig_api.driveAt(810);

    var wire: [1518]u8 = undefined;
    const tx_len = try zig_api.readTestTx(&wire);
    var local_mac: [6]u8 = [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 };
    if (tx_len >= 14) {
        @memcpy(&local_mac, wire[6..12]);
    }

    const reply = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        local_mac,
        0x0A000002,
        0x0A000001,
        8081,
        18001,
        "pong",
    );
    try zig_api.injectTestRx(reply[0..46]);
    _ = try zig_api.driveAt(811);
    _ = try zig_api.driveAt(812);
    while (zig_api.reap()) |_| {}

    var out: [32]u8 = undefined;
    var poll_count: usize = 0;
    var recv_res: zig_api.UdpRecv = undefined;
    var received = false;
    while (poll_count < 64) : (poll_count += 1) {
        recv_res = zig_api.udpRecv(udp, out[0..]) catch |err| switch (err) {
            error.WouldBlock => {
                _ = try zig_api.driveAt(813 + poll_count);
                continue;
            },
            else => return err,
        };
        received = true;
        break;
    }
    if (!received) return error.WouldBlock;
    try std.testing.expectEqualStrings("pong", out[0..recv_res.n]);
}

// 验证 UDP 端口隔离：数据包应只被目标端口的 socket 接收
fn checkUdpIsolation() !void {
    runtime.shutdown();
    defer runtime.shutdown();

    const a = try zig_api.udpOpen(18110);
    const b = try zig_api.udpOpen(18111);
    try seedArpForUdp(a);
    try seedArpForUdp(b);
    _ = try zig_api.udpSendTo(b, 0x0A000002, 9000, "probe");
    _ = try zig_api.driveAt(829);
    var wire: [1518]u8 = undefined;
    const tx_len = try zig_api.readTestTx(&wire);
    var local_mac: [6]u8 = [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 };
    if (tx_len >= 14) {
        @memcpy(&local_mac, wire[6..12]);
    }

    const reply = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        local_mac,
        0x0A000002,
        0x0A000001,
        9000,
        18111,
        "only-b",
    );
    try zig_api.injectTestRx(reply[0..48]);
    _ = try zig_api.driveAt(830);
    _ = try zig_api.driveAt(831);
    while (zig_api.reap()) |_| {}

    var out: [32]u8 = undefined;
    try std.testing.expectError(error.WouldBlock, zig_api.udpRecv(a, out[0..]));

    var poll_count: usize = 0;
    var recv_res: zig_api.UdpRecv = undefined;
    var received = false;
    while (poll_count < 64) : (poll_count += 1) {
        recv_res = zig_api.udpRecv(b, out[0..]) catch |err| switch (err) {
            error.WouldBlock => {
                _ = try zig_api.driveAt(832 + poll_count);
                continue;
            },
            else => return err,
        };
        received = true;
        break;
    }
    if (!received) return error.WouldBlock;
    try std.testing.expectEqualStrings("only-b", out[0..recv_res.n]);
}

/// 主入口：按顺序运行 echo 和隔离测试
pub fn main() !void {
    try checkUdpEcho();
    try checkUdpIsolation();
    std.debug.print("UDP_INTEGRATION_OK\n", .{});
}
