//! UDP 集成测试模块（独立入口版本）
//! 在隔离环境中验证 UDP echo 通信和端口隔离功能。

const std = @import("std");
const runtime = @import("../runtime/core/init.zig");
const zig_api = @import("../abi/zig_api.zig");
const probe = @import("support/runtime_probe.zig");
const frames = @import("support/frames.zig");

/// 验证 UDP echo 通信：发送 "ping"，接收 "pong"
fn checkUdpEcho() !void {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(18001);
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 8081, "ping");
    _ = try zig_api.driveAt(810);

    const reply = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8081,
        18001,
        "pong",
    );
    try zig_api.injectTestRx(reply[0..46]);
    _ = try zig_api.driveAt(811);

    var out: [32]u8 = undefined;
    const recv_res = try zig_api.udpRecv(udp, out[0..]);
    try std.testing.expectEqualStrings("pong", out[0..recv_res.n]);
}

fn checkUdpIsolation() !void {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const a = try zig_api.udpOpen(18110);
    const b = try zig_api.udpOpen(18111);
    const reply = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        9000,
        18111,
        "only-b",
    );
    try zig_api.injectTestRx(reply[0..48]);
    _ = try zig_api.driveAt(830);
    while (zig_api.reap()) |_| {}

    var out: [32]u8 = undefined;
    try std.testing.expectError(error.WouldBlock, zig_api.udpRecv(a, out[0..]));
    const recv_res = try zig_api.udpRecv(b, out[0..]);
    try std.testing.expectEqualStrings("only-b", out[0..recv_res.n]);
}

// 主入口：按顺序运行 echo 和隔离测试
pub fn main() !void {
    try checkUdpEcho();
    try checkUdpIsolation();
    std.debug.print("UDP_INTEGRATION_OK\n", .{});
}
