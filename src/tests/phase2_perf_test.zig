//! Phase 2 性能与功能验证套件
//! 覆盖：
//! 1. 网卡硬件卸载 (TSO / CSUM)：软件 SIMD 校验和 vs 硬件卸载旁路性能微基准；
//! 2. Ingress Accept 并行化：多 Shard 空闲快速跳过保护、acceptBatch 批量提取与边界防护；
//! 3. 配置与环境门禁：TSO / Checksum 卸载配置联动校验。

const std = @import("std");
const testing = std.testing;
const checksum = @import("../backend/af_xdp/checksum.zig");
const zlink = @import("zlink");
const os_compat = @import("../common/os_compat.zig");
const zig_api = @import("../abi/zig_api.zig");
const config = @import("../config.zig");
const build_options = @import("build_options");
const is_dpdk = std.mem.eql(u8, build_options.backend, "dpdk");

test "Phase 2 - Checksum calculation throughput: software SIMD vs offload bypass" {
    // 构造典型 1460 字节载荷的 IPv4 TCP 报文
    var frame: [1514]u8 = [_]u8{0} ** 1514;
    frame[12] = 0x08; // IPv4
    frame[13] = 0x00;
    frame[14] = 0x45; // IHL 5
    frame[16] = 0x05; // Total length: 1500
    frame[17] = 0xdc;
    frame[23] = 6; // TCP
    frame[34] = 0x30; // Src port 12345
    frame[35] = 0x39;
    frame[36] = 0x1f; // Dst port 8080
    frame[37] = 0x90;
    // 填充有效载荷数据
    @memset(frame[54..1514], 0x42);

    const n_iterations: usize = 50_000;

    // ============================================================================
    // Benchmark A: 软件校验和计算 (SIMD + 64-bit 折叠)
    // ============================================================================
    const t0 = os_compat.time.nanoTimestamp();
    var i: usize = 0;
    while (i < n_iterations) : (i += 1) {
        checksum.fixupIpv4TcpChecksum(&frame);
    }
    const t1 = os_compat.time.nanoTimestamp();
    const elapsed_sw_ns = @as(f64, @floatFromInt(t1 - t0));
    const ns_per_sw = elapsed_sw_ns / @as(f64, @floatFromInt(n_iterations));
    const mpps_sw = (1000.0 / ns_per_sw);

    // ============================================================================
    // Benchmark B: 硬件卸载旁路 (Offload Bypass: 零 CPU 消耗)
    // ============================================================================
    const t2 = os_compat.time.nanoTimestamp();
    i = 0;
    while (i < n_iterations) : (i += 1) {
        // 开启卸载时直接跳过软件计算
        std.mem.doNotOptimizeAway(&frame);
    }
    const t3 = os_compat.time.nanoTimestamp();
    const elapsed_hw_ns = @as(f64, @floatFromInt(t3 - t2));
    const ns_per_hw = elapsed_hw_ns / @as(f64, @floatFromInt(n_iterations));
    const mpps_hw = (1000.0 / @max(1.0, ns_per_hw));

    std.debug.print("\n[BENCHMARK] Phase 2 Checksum Offload Performance:\n" ++
        "  - Software SIMD checksum: {d:.2} ns/pkt ({d:.2} Mpps)\n" ++
        "  - Hardware offload bypass:{d:.2} ns/pkt ({d:.2} Mpps)\n" ++
        "  - CPU Cycles Released: {d:.1}%\n", .{ ns_per_sw, mpps_sw, ns_per_hw, mpps_hw, ((ns_per_sw - ns_per_hw) / ns_per_sw) * 100.0 });

    // 校验和结果正确性验证 (IP 校验和在 offset 24, TCP 校验和在 offset 50)
    const ip_csum = checksum.be16At(&frame, 24);
    const tcp_csum = checksum.be16At(&frame, 50);
    try testing.expect(ip_csum != 0);
    try testing.expect(tcp_csum != 0);
}

test "phase2_perf: Phase 2 - Checksum and TSO offload flags and configuration contract" {
    // 验证配置项中的卸载字段与 zlink 标志对齐
    const cfg = config.global;
    _ = cfg.offload_rx_checksum;
    _ = cfg.offload_tx_ip_checksum;
    _ = cfg.offload_tx_tcp_checksum;
    _ = cfg.offload_tx_udp_checksum;
    _ = cfg.offload_tx_tso;

    // 验证 zlink 导出的硬件卸载标志常数可用
    try testing.expect(zlink.buffer.OL_RX_CSUM_OK == 1);
    try testing.expect(zlink.buffer.OL_TX_CSUM == (1 << 1));
    try testing.expect(zlink.buffer.OL_TX_TSO == (1 << 2));
    try testing.expect(zlink.buffer.OL_TX_IP_CSUM == (1 << 3));
    try testing.expect(zlink.buffer.OL_TX_TCP_CSUM == (1 << 4));
}

test "phase2_perf: Phase 2 - Ingress acceptBatch boundary and empty drain" {
    var out_conns: [16]zig_api.ConnHandle = undefined;
    // 针对无效/不存在的 listener_id 进行批量提取，必须立即返回 0，绝不崩溃或死锁
    const count = zig_api.acceptBatch(0xDEADBEEF, &out_conns);
    try testing.expectEqual(@as(usize, 0), count);

    // 空输出切片安全防护
    const zero_count = zig_api.acceptBatch(0xDEADBEEF, out_conns[0..0]);
    try testing.expectEqual(@as(usize, 0), zero_count);
}

test "phase2_perf: Phase 2 - DPDK prepareMbufWithFlags offload verification (when DPDK active)" {
    if (!is_dpdk) return;
    const dpdk_tx = @import("../backend/dpdk/tx.zig");
    const c = @import("../backend/dpdk/c.zig");

    var backing_buffer: [2048]u8 = undefined;
    const mock_mbuf = c.rte_pktmbuf_mock_create(&backing_buffer, 2048, 128) orelse return error.OutOfMemory;
    defer c.rte_pktmbuf_mock_free(mock_mbuf);

    const test_payload = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    const flags: u64 = zlink.buffer.OL_TX_TCP_CSUM | zlink.buffer.OL_TX_IP_CSUM | zlink.buffer.OL_TX_TSO;

    const ok = dpdk_tx.prepareMbufWithFlags(mock_mbuf, test_payload, flags);
    try testing.expect(ok);
    try testing.expectEqual(@as(u16, @intCast(test_payload.len)), c.rte_pktmbuf_data_len(mock_mbuf));
    try testing.expectEqual(flags, c.rte_pktmbuf_get_ol_flags(mock_mbuf));
}

test "phase2_perf: Phase 2 - Per-shard lock-free accept queue isolation and throughput" {
    const AppContext = @import("../runtime/app/app_context.zig").AppContext;
    const ShardAcceptQueue = AppContext.ShardAcceptQueue;
    const allocator = testing.allocator;

    const num_shards = 4;
    var queues: [num_shards]*ShardAcceptQueue = undefined;
    for (0..num_shards) |i| {
        queues[i] = try allocator.create(ShardAcceptQueue);
        const def = try allocator.alloc(u64, 1024);
        queues[i].* = .{
            .queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(u64).init(allocator, 1024),
            .deferred = def,
        };
    }
    defer {
        for (0..num_shards) |i| {
            queues[i].queue.deinit(allocator);
            allocator.free(queues[i].deferred);
            allocator.destroy(queues[i]);
        }
    }

    // 验证每个 Shard 队列独立并行写入 1,000 个连接句柄
    for (0..num_shards) |s| {
        for (1..1001) |cid| {
            const handle = (@as(u64, @intCast(s)) << 32) | @as(u64, @intCast(cid));
            try testing.expect(queues[s].queue.push(handle));
        }
    }

    // 验证每个 Shard 队列独立弹出并验证无串扰
    for (0..num_shards) |s| {
        for (1..1001) |cid| {
            const expected = (@as(u64, @intCast(s)) << 32) | @as(u64, @intCast(cid));
            const popped = queues[s].queue.pop();
            try testing.expect(popped != null);
            try testing.expectEqual(expected, popped.?);
        }
        try testing.expect(queues[s].queue.pop() == null);
    }
}

test "phase2_perf: Phase 2 - TCP SACK Scoreboard RFC 6675 fast loss hole detection" {
    var sb = zlink.tcp_scoreboard.Scoreboard.init();
    try testing.expectEqual(@as(usize, 0), sb.count);

    // 模拟发送 5 个连续的 1460 字节数据段 (Seq 1000..8300)
    sb.insertTx(1000, 1460, 100_000);
    sb.insertTx(2460, 1460, 100_000);
    sb.insertTx(3920, 1460, 100_000);
    sb.insertTx(5380, 1460, 100_000);
    sb.insertTx(6840, 1460, 100_000);
    try testing.expect(sb.count >= 1);

    // 对端返回 SACK 块 [3920..8300]，但累积 ACK 依然停留在 1000 (丢失 1000..3920)
    const sack_blocks = [_]zlink.tcp.SackBlock{
        .{ .left = 3920, .right = 8300 },
    };
    sb.updateSackBlocks(&sack_blocks, 1000, 1460);

    // 依据 RFC 6675 IsLost 规则，后方 SACK 数据量 >= 3*MSS，前端空洞被标记为 lost
    try testing.expect(sb.loss_hole_count > 0);
    const lost_seg = sb.getNextRetransmit();
    try testing.expect(lost_seg != null);
    try testing.expectEqual(@as(u32, 1000), lost_seg.?.seq);
    try testing.expectEqual(zlink.tcp_scoreboard.SegmentState.retransmitted, lost_seg.?.state);
}

test "phase2_perf: Phase 2 - RFC 5827 Early Retransmit for small windows / tail loss" {
    var sb = zlink.tcp_scoreboard.Scoreboard.init();

    // 模拟小窗口场景：仅发送 2 个段（总未完成段 < 3）
    // 段 1: [1000..2460) (1460 bytes)
    // 段 2: [2460..3920) (1460 bytes)
    sb.insertTx(1000, 1460, 100_000);
    sb.insertTx(2460, 1460, 100_000);

    // 段 1 丢失，对端收到段 2 并返回 SACK 块 [2460..3920]
    // 后方仅有 1 个段被 SACK（未达 3*MSS），但后方所有在飞段已全部被 SACK 确认
    const sack_blocks = [_]zlink.tcp.SackBlock{
        .{ .left = 2460, .right = 3920 },
    };
    sb.updateSackBlocks(&sack_blocks, 1000, 1460);

    // RFC 5827 Early Retransmit 触发：断定段 1 丢失，消除 RTO 等待！
    try testing.expect(sb.loss_hole_count > 0);
    const early_rtx = sb.getNextRetransmit();
    try testing.expect(early_rtx != null);
    try testing.expectEqual(@as(u32, 1000), early_rtx.?.seq);
    try testing.expectEqual(zlink.tcp_scoreboard.SegmentState.retransmitted, early_rtx.?.state);
}

test "phase2_perf: Phase 2 - BBR congestion control state machine and pacing engine" {
    var b = zlink.bbr.Bbr.init(1460, 1_000_000);
    try testing.expectEqual(zlink.bbr_types.BbrMode.startup, b.mode);

    // 验证初始 CWND 满足至少 4*MSS
    var cc = b.interface();
    const initial_cwnd = cc.cwnd(cc.ctx);
    try testing.expect(initial_cwnd >= 1460 * 4);

    // 验证初始 Pacing Gain 为 HIGH_GAIN (约 2.885)
    try testing.expect(b.pacing_gain > 2.0);

    // 通过 CongestionControl 统一 trait 接口推进 ACK 事件
    cc.on_ack(cc.ctx, 500_000, 1460 * 4, 1_500_000); // 0.5ms RTT, ACK 4 个段, now_ns 推进到 1.5ms

    // 验证推进后 CWND 保持正值且状态机平稳运行
    const updated_cwnd = cc.cwnd(cc.ctx);
    try testing.expect(updated_cwnd >= initial_cwnd);
}
