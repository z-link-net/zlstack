//! AF_XDP 后端冒烟测试模块
//! 覆盖 AF_XDP 仿真模式下的初始化和基本数据通路，
//! 以及在真实模式（需 root 权限）下的预飞行检查。

const std = @import("std");
const config_mod = @import("../config.zig");
const zig_api = @import("../abi/zig_api.zig");
const af_xdp_probe = @import("support/af_xdp_probe.zig");
const assertions = @import("support/assertions.zig");
const runtime = @import("../runtime/core/init.zig");
const debug_export = @import("../observability/debug_export.zig");

// 验证 AF_XDP 快照包含基本信息
fn expectAfXdpSnapshot(text: []const u8) !void {
    try assertions.expectAfXdpBasicSnapshot(text);
}

test "smoke_af_xdp: af_xdp backend basic smoke init/deinit snapshot" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    const rt = try af_xdp_probe.initSimRuntime();
    const info = try af_xdp_probe.expectAfXdpActive(rt);
    try std.testing.expect(info.wakeup_count == 0);

    const dbg = zig_api.debugRuntime();
    try std.testing.expectEqual(.af_xdp, dbg.requested_backend);
    try std.testing.expectEqual(.af_xdp, dbg.active_backend);
}

test "smoke_af_xdp: af_xdp backend basic smoke exposes debug info" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    _ = try af_xdp_probe.initSimRuntime();
    const info = zig_api.debugAfXdp() orelse return error.Unexpected;
    try std.testing.expectEqualStrings("sim_ready", info.stage_name);
    try std.testing.expectEqual(@as(u32, 0), info.ifindex);
    try std.testing.expectEqual(@as(u32, 0), info.queue_id);
    try std.testing.expectEqual(@as(bool, false), info.bind_ok);
    try std.testing.expectEqual(@as(bool, true), info.umem_allocated);
}

test "smoke_af_xdp: af_xdp backend basic smoke snapshot assertions" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    _ = try af_xdp_probe.initSimRuntime();
    const path = "/tmp/zlstack-af-xdp-basic-snapshot.txt";
    try debug_export.writeSnapshot(path);

    var buf: [4096]u8 = undefined;
    const text = try @import("support/runtime_probe.zig").readSnapshot(path, buf[0..]);
    try expectAfXdpSnapshot(text);
}

test "smoke_af_xdp: af_xdp real-mode preflight smoke guarded" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    if (!af_xdp_probe.prepareRealMode()) return;

    const iface = std.c.getenv("ZLSTACK_AF_XDP_IFACE") orelse return;
    const queue = std.c.getenv("ZLSTACK_AF_XDP_QUEUE") orelse return;
    _ = try af_xdp_probe.initRealRuntime(iface, queue);
    const info = zig_api.debugAfXdp() orelse return error.Unexpected;
    try af_xdp_probe.requireRealProbe(info);
    try std.testing.expect(std.mem.eql(u8, info.stage_name, "real_ready"));
    try std.testing.expect(info.ifindex != 0);
}

test "smoke_af_xdp: af_xdp real_ready is probe-only until bind and XSKMAP are ready" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    if (!af_xdp_probe.prepareRealMode()) return;
    try af_xdp_probe.requireRealDataPlane();

    const iface = std.c.getenv("ZLSTACK_AF_XDP_IFACE") orelse return;
    const queue = std.c.getenv("ZLSTACK_AF_XDP_QUEUE") orelse return;
    _ = try af_xdp_probe.initRealRuntime(iface, queue);
    const info = zig_api.debugAfXdp() orelse return error.Unexpected;
    try af_xdp_probe.requireRealProbe(info);

    try std.testing.expectEqualStrings("real_ready", info.stage_name);
    if (!af_xdp_probe.realDataPlaneSupported()) {
        try std.testing.expect(!info.bind_ok);
        try std.testing.expect(!info.map_registered);
        try std.testing.expect(!info.has_open_xsk);
    }
}

test "smoke_af_xdp: af_xdp real-mode snapshot smoke guarded" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    if (!af_xdp_probe.prepareRealMode()) return;
    try af_xdp_probe.requireRealDataPlane();

    const iface = std.c.getenv("ZLSTACK_AF_XDP_IFACE") orelse return;
    const queue = std.c.getenv("ZLSTACK_AF_XDP_QUEUE") orelse return;
    _ = try af_xdp_probe.initRealRuntime(iface, queue);
    const info = zig_api.debugAfXdp() orelse return error.Unexpected;
    try af_xdp_probe.requireRealProbe(info);

    const path = "/tmp/zlstack-af-xdp-real-snapshot.txt";
    var buf: [4096]u8 = undefined;
    const text = try @import("support/runtime_probe.zig").writeAndReadSnapshot(path, buf[0..]);
    try assertions.expectAfXdpRealPreflightSnapshot(text);
}

test "smoke_af_xdp: af_xdp real-mode lazy-init poll smoke guarded" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    if (!af_xdp_probe.prepareRealMode()) return;
    try af_xdp_probe.requireRealDataPlane();

    const iface = std.c.getenv("ZLSTACK_AF_XDP_IFACE") orelse return;
    const queue = std.c.getenv("ZLSTACK_AF_XDP_QUEUE") orelse return;
    const rt = try af_xdp_probe.initRealRuntime(iface, queue);
    const info = zig_api.debugAfXdp() orelse return error.Unexpected;
    try af_xdp_probe.requireRealProbe(info);
    // 生产 IO 平面在轮询之前建立 QueueOwner 能力。
    // 在直接真实模式探测中复现该生命周期，使
    // 属主检查被实际执行而不是绕过。
    try zig_api.bindWorkerToQueue(0, 0, 0, 0);
    _ = try rt.backend.poll(0);
    const info_after = zig_api.debugAfXdp() orelse return error.Unexpected;
    try std.testing.expect(info_after.poll_fd_calls >= 1);
}

test "smoke_af_xdp: af_xdp sim app-style udp backend smoke" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    const rt = try af_xdp_probe.initSimRuntime();
    const backend = rt.backend;
    const sent = try backend.send("echo");
    try std.testing.expectEqual(@as(usize, 4), sent);
    _ = try backend.poll(0);

    var app_buf: [16]u8 = undefined;
    const n = try backend.recv(app_buf[0..]);
    try std.testing.expectEqualStrings("echo", app_buf[0..n]);
}

test "smoke_af_xdp: af_xdp sim minimal app-style udp smoke single queue single worker" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;

    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
        config_mod.global.enable_af_xdp = false;
        config_mod.global.af_xdp_sim = false;
    }

    _ = try af_xdp_probe.initSimRuntime();
    try af_xdp_probe.seedLoopbackArp();
    const app = try @import("support/app_probe.zig").UdpEchoApp.init(1804);
    defer app.close() catch {};

    const before_tx = zig_api.debugRuntime().backend_tx_pkts;
    const sent = try app.send(0x0A000001, 1804, "mini");
    try std.testing.expectEqual(@as(usize, 4), sent);

    const rt_dbg = zig_api.debugRuntime();
    try std.testing.expectEqual(@as(usize, 1), rt_dbg.worker_count);

    var out: [16]u8 = undefined;
    var recv_res_opt: ?zig_api.UdpRecv = null;
    var spins: usize = 0;
    while (spins < 16) : (spins += 1) {
        _ = try zig_api.wait(0);
        recv_res_opt = app.recv(out[0..]) catch |err| switch (err) {
            error.WouldBlock => null,
            else => return err,
        };
        if (recv_res_opt != null) break;
    }

    const after_tx = zig_api.debugRuntime().backend_tx_pkts;
    try std.testing.expect(after_tx > before_tx);
    if (recv_res_opt) |recv_res| {
        try std.testing.expectEqualStrings("mini", out[0..recv_res.n]);
    }
}

test "smoke_af_xdp: af_xdp sim api-level udp self-loop smoke" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;

    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
        config_mod.global.enable_af_xdp = false;
        config_mod.global.af_xdp_sim = false;
    }

    _ = try af_xdp_probe.initSimRuntime();
    try af_xdp_probe.seedLoopbackArp();
    const app = try @import("support/app_probe.zig").UdpEchoApp.init(1803);
    defer app.close() catch {};

    const before_tx = zig_api.debugRuntime().backend_tx_pkts;
    const sent = try app.send(0x0A000001, 1803, "loop");
    try std.testing.expectEqual(@as(usize, 4), sent);

    var out: [16]u8 = undefined;
    var recv_res_opt: ?zig_api.UdpRecv = null;
    var spins: usize = 0;
    while (spins < 16) : (spins += 1) {
        _ = try zig_api.wait(0);
        recv_res_opt = app.recv(out[0..]) catch |err| switch (err) {
            error.WouldBlock => null,
            else => return err,
        };
        if (recv_res_opt != null) break;
    }

    const after_tx = zig_api.debugRuntime().backend_tx_pkts;
    try std.testing.expect(after_tx > before_tx);
    if (recv_res_opt) |recv_res| {
        try std.testing.expectEqualStrings("loop", out[0..recv_res.n]);
    }
}

test "smoke_af_xdp: af_xdp sim app-style tcp backend smoke" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    af_xdp_probe.resetAfXdpRuntime();
    defer {
        af_xdp_probe.resetAfXdpRuntime();
        af_xdp_probe.disableSimMode();
    }

    const rt = try af_xdp_probe.initSimRuntime();
    const backend = rt.backend;
    const sent = try backend.send("tcp-api");
    try std.testing.expectEqual(@as(usize, 7), sent);
    _ = try backend.poll(0);

    var out: [16]u8 = undefined;
    const n = try backend.recv(out[0..]);
    try std.testing.expectEqualStrings("tcp-api", out[0..n]);
}
