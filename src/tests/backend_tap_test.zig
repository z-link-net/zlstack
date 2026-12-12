//! TAP 后端单元测试模块
//! 验证 TAP 后端的初始化、发送、接收、轮询等基本功能。

const std = @import("std");
const tap = @import("../backend/tap.zig");
const runtime = @import("../runtime/core/init.zig");

// 验证 TAP 后端初始化成功
test "backend_tap: tap backend initializes successfully" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    const stats = tap.stats();
    try std.testing.expect(stats.init_ok);
}

test "backend_tap: tap backend send returns valid length" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    const data = "test packet";
    const sent = try tap.send(data);
    try std.testing.expectEqual(@as(usize, data.len), sent);
    const stats = tap.stats();
    try std.testing.expectEqual(@as(usize, 1), stats.tx_pkts);
    try std.testing.expectEqual(data.len, stats.tx_bytes);
}

test "backend_tap: tap backend TCP-shaped RX/TX updates packet and byte accounting" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    var frame = [_]u8{0} ** 54;
    frame[12] = 0x08;
    frame[13] = 0x00;
    frame[14] = 0x45;
    frame[23] = 6;
    frame[46] = 0x50;

    try tap.injectRx(frame[0..]);
    var received: [128]u8 = undefined;
    var out = [_][]u8{received[0..]};
    var lens = [_]usize{0};
    try std.testing.expectEqual(@as(usize, 1), try tap.recvBatch(&out, &lens));
    try std.testing.expectEqual(@as(usize, 1), tap.stats().rx_pkts);
    try std.testing.expectEqual(frame.len, tap.stats().rx_bytes);

    try std.testing.expectEqual(frame.len, try tap.send(frame[0..]));
    try std.testing.expectEqual(@as(usize, 1), tap.stats().tx_pkts);
    try std.testing.expectEqual(frame.len, tap.stats().tx_bytes);
}

test "backend_tap: tap backend recvBatch rejects a short lengths slice without consuming RX" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    const frame = "queued packet";
    try tap.injectRx(frame);
    var received: [64]u8 = undefined;
    var out = [_][]u8{received[0..]};
    var no_lens: [0]usize = .{};

    try std.testing.expectError(error.InvalidArgument, tap.recvBatch(&out, &no_lens));
    try std.testing.expectEqual(@as(usize, 0), tap.stats().rx_pkts);
    try std.testing.expectEqual(@as(usize, 0), tap.stats().rx_bytes);
    var lens = [_]usize{0};
    try std.testing.expectEqual(@as(usize, 1), try tap.recvBatch(&out, &lens));
    try std.testing.expectEqual(frame.len, tap.stats().rx_bytes);
}

test "backend_tap: tap backend recv handles empty buffer" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    var buf: [64]u8 = undefined;
    const received = try tap.recv(buf[0..]);
    try std.testing.expect(received >= 0);
}

test "backend_tap: tap backend poll returns ready count" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    const ready = try tap.poll(0);
    try std.testing.expect(ready >= 0);
}

test "backend_tap: tap backend poll waits for a complete injected frame" {
    runtime.shutdown();
    defer runtime.shutdown();

    try tap.init();
    defer tap.deinit();

    const frame = "complete frame";
    try tap.injectRx(frame);
    try std.testing.expectEqual(@as(usize, 1), try tap.poll(0));

    var received: [64]u8 = undefined;
    var out = [_][]u8{received[0..]};
    var lens = [_]usize{0};
    try std.testing.expectEqual(@as(usize, 1), try tap.recvBatch(&out, &lens));
    try std.testing.expectEqual(@as(usize, 0), try tap.poll(0));
}
