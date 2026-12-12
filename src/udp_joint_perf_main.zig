// debug-print-surface: 基准工具在 stdout 上报告结果。
//! UDP 联合性能基准测试入口
//! TAP 使用注入的测试帧模拟网络流量；AF_XDP 使用真实 backend RX/TX。

const std = @import("std");
const zlstack = @import("zlstack");
const swallowed = @import("common/swallowed.zig");
// 经由 zlstack 库暴露的 zlink 类型门面访问协议栈类型/报文构造面，不直接引入
// zlink 模块，也不相对 import 门面文件（避免同一源文件跨模块）。
const zlink = zlstack.adapter.zlink_types;

const default_batch_size = 128;
const default_iterations: u64 = 1_000_000;

/// 主函数：运行 UDP 联合性能基准测试
pub fn main() !void {
    zlstack.runtime.init.shutdown();
    defer zlstack.runtime.init.shutdown();

    if (std.c.getenv("ZLSTACK_BACKEND")) |backend| {
        if (std.ascii.eqlIgnoreCase(std.mem.span(backend), "af_xdp") and !preflightAfXdp()) return;
    }

    const udp = zlstack.abi.zig_api.udpOpen(19001) catch |err| {
        reportUnavailable("udpOpen", err);
        return;
    };
    defer zlstack.abi.zig_api.udpClose(udp) catch {
        swallowed.note(.best_effort);
    };

    const rt = zlstack.runtime.init.getOrInit();
    switch (rt.active_backend) {
        .tap => runTap(udp) catch |err| reportUnavailable("TAP benchmark", err),
        .af_xdp => runAfXdp(udp),
        .dpdk => reportUnavailable("backend", error.NotSupported),
    }
}

fn runTap(udp: zlstack.abi.zig_api.UdpHandle) !void {
    // udpOpen 返回固定到其 Queue Owner 的句柄。应初始化该 Engine，
    // 而不是假设主 Queue 拥有该基准 socket。
    try seedArp(udp);
    const payload = "udp-bench-payload";
    const batch_size = configuredBatchSize();
    const iterations = configuredIterations();

    const reply = try buildIpv4UdpFrame(
        std.heap.page_allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8081,
        19001,
        payload,
    );
    defer std.heap.page_allocator.free(reply);

    std.debug.print("Starting ZLStack UDP Joint Benchmark (BATCH={d}): {d} iterations\n", .{ batch_size, iterations });

    var batch_frames: [default_batch_size][]const u8 = undefined;
    for (batch_frames[0..batch_size]) |*slot| slot.* = reply;

    var recv_buf: [2048]u8 = undefined;

    const start_ns = nowNs();
    var i: u64 = 0;
    while (i < iterations) : (i += batch_size) {
        _ = try zlstack.abi.zig_api.udpSendTo(udp, 0x0A000002, 8081, payload);
        try zlstack.abi.zig_api.injectBatchTestRx(batch_frames[0..batch_size]);
        _ = try zlstack.abi.zig_api.driveAt(810 + i);
        while (zlstack.abi.zig_api.reap()) |_| {}
        var received: usize = 0;
        var poll_count: usize = 0;
        while (received < batch_size and poll_count < 64) : (poll_count += 1) {
            const recv_res = zlstack.abi.zig_api.udpRecv(udp, recv_buf[0..]) catch |err| switch (err) {
                error.WouldBlock => {
                    _ = try zlstack.abi.zig_api.driveAt(811 + i);
                    continue;
                },
                else => return err,
            };
            if (recv_res.n > 0) received += 1;
        }
        if (received < batch_size) {
            return error.Unexpected;
        }
    }

    const elapsed_ns = nowNs() - start_ns;
    const elapsed_s = @as(f64, @floatFromInt(elapsed_ns)) / 1e9;
    const pps = @as(f64, @floatFromInt(iterations)) / elapsed_s;

    std.debug.print("--- ZLStack UDP Joint Benchmark Results ---\n", .{});
    std.debug.print("Total Iterations: {d}\n", .{iterations});
    std.debug.print("Throughput: {d:.2} M PPS\n", .{pps / 1e6});
    std.debug.print("Avg Latency: {d:.2} ns/op\n", .{@as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(iterations))});
}

fn runAfXdp(udp: zlstack.abi.zig_api.UdpHandle) void {
    const rt = zlstack.runtime.init.getOrInit();
    if (rt.config.af_xdp_sim) {
        reportUnavailable("AF_XDP simulation", error.NotSupported);
        return;
    }
    if (rt.config.af_xdp_iface == null) {
        reportUnavailable("AF_XDP interface", error.BackendUnavailable);
        return;
    }
    const info = zlstack.abi.zig_api.debugAfXdp() orelse {
        reportUnavailable("debug", error.BackendUnavailable);
        return;
    };
    if (std.mem.eql(u8, info.stage_name, "unavailable")) {
        std.debug.print(
            "BackendUnavailable: AF_XDP real probe unavailable " ++
                "(stage={s} iface_ifindex={} queue={})\n",
            .{ info.stage_name, info.ifindex, info.queue_id },
        );
        return;
    }

    seedArp(udp) catch |err| {
        reportUnavailable("seedArp", err);
        return;
    };

    const batch_size = configuredBatchSize();
    const iterations = configuredIterations();
    const start_ns = nowNs();
    var completed: u64 = 0;
    var zc_bufs: [default_batch_size]zlstack.abi.zig_api.ZcBuffer = undefined;

    std.debug.print(
        "Starting ZLStack UDP Joint Benchmark (backend=af_xdp, BATCH={d}): {d} iterations\n",
        .{ batch_size, iterations },
    );

    while (completed < iterations) {
        const batch = @min(@as(u64, batch_size), iterations - completed);
        var sent: u64 = 0;
        while (sent < batch) : (sent += 1) {
            _ = zlstack.abi.zig_api.udpSendTo(udp, 0x0A000002, 8081, "udp-bench-payload") catch |err| {
                reportUnavailable("real AF_XDP TX", err);
                return;
            };
        }

        var received: u64 = 0;
        var poll_count: usize = 0;
        while (received < batch and poll_count < 64) : (poll_count += 1) {
            _ = zlstack.abi.zig_api.driveAtOn(udp, nowNs()) catch |err| {
                reportUnavailable("real AF_XDP poll", err);
                return;
            };
            const n = zlstack.abi.zig_api.recvBatchZC(udp, zc_bufs[0..batch_size]) catch |err| {
                reportUnavailable("real AF_XDP RX", err);
                return;
            };
            if (n == 0) continue;
            for (zc_bufs[0..n]) |zc| zlstack.abi.zig_api.releaseZcBuffer(zc.handle);
            received += n;
        }
        if (received < batch) {
            const latest = zlstack.abi.zig_api.debugAfXdp();
            std.debug.print(
                "BackendUnavailable: AF_XDP TX completed but no peer RX after {d} polls " ++
                    "(rx={d}/{d}, stage={s}, xsk_fd={})\n",
                .{ poll_count, received, batch, if (latest) |v| v.stage_name else "unknown", if (latest) |v| v.xsk_fd else -1 },
            );
            return;
        }
        completed += batch;
    }

    const elapsed_ns = nowNs() - start_ns;
    const elapsed_s = @as(f64, @floatFromInt(elapsed_ns)) / 1e9;
    const pps = @as(f64, @floatFromInt(iterations)) / elapsed_s;
    std.debug.print("--- ZLStack UDP Joint Benchmark Results ---\n", .{});
    std.debug.print("Total Iterations: {d}\n", .{iterations});
    std.debug.print("Throughput: {d:.2} M PPS\n", .{pps / 1e6});
    std.debug.print("Avg Latency: {d:.2} ns/op\n", .{@as(f64, @floatFromInt(elapsed_ns)) / @as(f64, @floatFromInt(iterations))});
}

fn preflightAfXdp() bool {
    const sim = std.c.getenv("ZLSTACK_AF_XDP_SIM") orelse null;
    if (sim) |value| {
        const text = std.mem.span(value);
        if (std.mem.eql(u8, text, "1") or std.ascii.eqlIgnoreCase(text, "true") or std.ascii.eqlIgnoreCase(text, "yes")) {
            reportUnavailable("AF_XDP simulation", error.NotSupported);
            return false;
        }
    }

    const iface_ptr = std.c.getenv("ZLSTACK_AF_XDP_IFACE") orelse {
        reportUnavailable("AF_XDP interface configuration", error.BackendUnavailable);
        return false;
    };
    const iface = std.mem.span(iface_ptr);
    var ifbuf: [64]u8 = undefined;
    if (iface.len == 0 or iface.len + 1 > ifbuf.len) {
        reportUnavailable("AF_XDP interface configuration", error.BackendUnavailable);
        return false;
    }
    @memcpy(ifbuf[0..iface.len], iface);
    ifbuf[iface.len] = 0;
    if (std.c.if_nametoindex(@ptrCast(&ifbuf)) == 0) {
        std.debug.print("BackendUnavailable: AF_XDP interface '{s}' does not exist\n", .{iface});
        return false;
    }
    return true;
}

fn reportUnavailable(stage: []const u8, err: anyerror) void {
    std.debug.print("BackendUnavailable: {s} failed with {s}\n", .{ stage, @errorName(err) });
}

fn configuredIterations() u64 {
    const raw = std.c.getenv("ZLSTACK_UDP_BENCH_ITERATIONS") orelse return default_iterations;
    return std.fmt.parseUnsigned(u64, std.mem.span(raw), 10) catch default_iterations;
}

fn configuredBatchSize() usize {
    const raw = std.c.getenv("ZLSTACK_UDP_BENCH_BATCH") orelse return default_batch_size;
    const parsed = std.fmt.parseUnsigned(usize, std.mem.span(raw), 10) catch return default_batch_size;
    return if (parsed == 0 or parsed > default_batch_size) default_batch_size else parsed;
}

/// 预热 ARP 缓存，注入已知的 MAC 地址映射
fn seedArp(udp: zlstack.abi.zig_api.UdpHandle) !void {
    const rt = zlstack.runtime.init.getOrInit();
    const shard = rt.shardForConn(udp) orelse return error.NotSupported;
    const engine = shard.protocolEngine() orelse return error.NotSupported;
    engine.getArpCache().insert(0x0A000002, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 }, 0);
    engine.getArpCache().insert(0x0A000003, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x03 }, 0);
}

/// 构建 IPv4 UDP 测试帧
/// 使用 zlink 协议栈逐层封装以太网/IPv4/UDP 头部
fn buildIpv4UdpFrame(
    allocator: std.mem.Allocator,
    src_mac: zlink.MacAddr,
    dst_mac: zlink.MacAddr,
    src_ip: zlink.Ipv4Addr,
    dst_ip: zlink.Ipv4Addr,
    src_port: zlink.Port,
    dst_port: zlink.Port,
    payload: []const u8,
) ![]u8 {
    const frame_len = 14 + 20 + 8 + payload.len;
    const storage = try allocator.alloc(u8, frame_len + 128);
    errdefer allocator.free(storage);
    var buf = zlink.buffer.Buffer{
        .buf_addr = storage.ptr,
        .data_off = @intCast(storage.len),
        .data_len = 0,
        .buf_len = @intCast(storage.len),
        .owner_core = 0,
        .refcnt = 1,
        .ol_flags = 0,
        .next = null,
        .l2_len = 0,
        .l3_len = 0,
        .l4_len = 0,
        .seq = 0,
        .tx_time_ns = 0,
    };
    try zlink.buffer.copyFrom(&buf, payload);
    try zlink.udp.write(&buf, .{
        .src_port = src_port,
        .dst_port = dst_port,
        .length = @intCast(8 + payload.len),
        .checksum = 0,
    });
    try zlink.ipv4.write(&buf, zlink.ipv4.buildHeader(
        src_ip,
        dst_ip,
        @intFromEnum(zlink.Proto.udp),
        @intCast(8 + payload.len),
    ));
    try zlink.ethernet.buildFrame(&buf, dst_mac, src_mac, zlink.ethernet.ETHER_TYPE_IPV4);
    const frame = zlink.buffer.sliceConst(&buf);
    const out = try allocator.alloc(u8, frame.len);
    @memcpy(out, frame);
    allocator.free(storage);
    return out;
}

// 获取单调时钟的当前纳秒时间
fn nowNs() u64 {
    var ts: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
    return @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));
}
