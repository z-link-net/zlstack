//! Phase 1 功能与性能验证套件
//! 覆盖：
//! 1. Prometheus HTTP 监控文本导出器格式、字段覆盖率与序列化吞吐基准；
//! 2. 虚拟 TAP 抓包镜像通道（zl-tap0）端口过滤、采样率与零反压环形队列生命周期；
//! 3. 极速数据面纳秒级延迟开销微基准（Disabled vs Mismatch vs Sampling vs Push vs Full Drop）。

const std = @import("std");
const testing = std.testing;
const mgmt_writer = @import("../observability/mgmt_writer.zig");
const tap_mirror = @import("../observability/tap_mirror.zig");
const os_compat = @import("../common/os_compat.zig");

/// 微基准阈值仅在显式开启时裁决。默认关闭：确定性正确性门禁
/// (`zig build test`) 不应因机器负载下的墙钟计时抖动而 flaky 红。
/// 夜间/性能专项通过 `ZLSTACK_PERF_GATE=1` 把吞吐断言作为硬失败。
/// 功能正确性（Prometheus 文本格式、matchPort）由各自的确定性用例覆盖，
/// 与此开关无关。
fn perfGateEnabled() bool {
    const p = std.c.getenv("ZLSTACK_PERF_GATE") orelse return false;
    return std.mem.eql(u8, std.mem.span(p), "1");
}

test "phase1_perf: Phase 1 - Prometheus metrics format and field validation" {
    var buffer: [16384]u8 = undefined;
    var fbs = os_compat.io.FixedBufferStream.init(&buffer);
    var writer = fbs.writer();

    mgmt_writer.writePrometheusText(&writer);
    const output = fbs.getWritten();

    // 1. 验证 Prometheus/OpenMetrics 文本结构
    try testing.expect(output.len > 0);
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_flow_ingress_packets gauge") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_flow_ingress_packets ") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_flow_processing_packets ") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_flow_egress_packets ") != null);

    // 2. 验证 TAP 镜像观测指标导出
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_mirror_enabled gauge") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_mirror_enabled ") != null);
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_mirror_packets_total counter") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_mirror_packets_total ") != null);
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_mirror_dropped_total counter") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_mirror_dropped_total ") != null);
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_mirror_queue_occupancy gauge") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_mirror_queue_occupancy ") != null);

    // 3. 验证丢弃与队列健康度指标导出
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_drop_total gauge") != null);
    try testing.expect(std.mem.indexOf(u8, output, "zlstack_drop_total ") != null);
    try testing.expect(std.mem.indexOf(u8, output, "# TYPE zlstack_batch_avg gauge") != null);
}

test "Phase 1 - TAP Mirror filtering: port match, port mismatch, sampling rate" {
    // 构造测试以太网+IPv4+TCP 报文 (目的端口 8080)
    var pkt_8080: [64]u8 = [_]u8{0} ** 64;
    pkt_8080[12] = 0x08;
    pkt_8080[13] = 0x00;
    pkt_8080[14] = 0x45; // Version 4, IHL 5
    pkt_8080[23] = 6; // TCP protocol
    pkt_8080[34] = 0x30; // Src Port 12345
    pkt_8080[35] = 0x39;
    pkt_8080[36] = 0x1f; // Dst Port 8080
    pkt_8080[37] = 0x90;

    // 构造测试以太网+IPv4+TCP 报文 (目的端口 9000, 0x2328)
    var pkt_9000 = pkt_8080;
    pkt_9000[36] = 0x23;
    pkt_9000[37] = 0x28;

    // 1. 验证端口匹配与不匹配
    try testing.expect(tap_mirror.TapMirror.matchPort(&pkt_8080, 8080) == true);
    try testing.expect(tap_mirror.TapMirror.matchPort(&pkt_9000, 8080) == false);
    try testing.expect(tap_mirror.TapMirror.matchPort(&pkt_8080, 12345) == true);

    // 2. 验证采样率过滤
    var mirror = tap_mirror.TapMirror.init();
    mirror.enabled.store(true, .release);
    mirror.port_filter.store(8080, .release);
    mirror.sample_rate.store(4, .release); // 每 4 个匹配 1 个

    var i: usize = 0;
    while (i < 20) : (i += 1) {
        mirror.mirrorPacket(&pkt_8080);
    }
    var st = mirror.getStatus();
    try testing.expectEqual(@as(u64, 5), st.mirrored_packets);

    // 注入 20 个不匹配的 9000 端口包，镜像数不应增加
    i = 0;
    while (i < 20) : (i += 1) {
        mirror.mirrorPacket(&pkt_9000);
    }
    st = mirror.getStatus();
    try testing.expectEqual(@as(u64, 5), st.mirrored_packets);
}

test "phase1_perf: Phase 1 - TAP Mirror ring non-blocking overflow and drop accounting" {
    var mirror = tap_mirror.TapMirror.init();
    mirror.enabled.store(true, .release);
    mirror.sample_rate.store(1, .release);
    mirror.port_filter.store(0, .release);

    var test_pkt: [64]u8 = [_]u8{0} ** 64;
    test_pkt[12] = 0x08;
    test_pkt[13] = 0x00;
    test_pkt[14] = 0x45;

    // 环形队列容量为 4096 (有效满载为 4095)
    const capacity = tap_mirror.RING_CAPACITY;
    var i: usize = 0;
    while (i < capacity - 1) : (i += 1) {
        mirror.mirrorPacket(&test_pkt);
    }
    var st = mirror.getStatus();
    try testing.expectEqual(@as(u64, capacity - 1), st.mirrored_packets);
    try testing.expectEqual(@as(u64, 0), st.dropped_packets);

    // 此时队列已满，再次写入必须丢弃并累加 dropped_packets，绝不阻塞
    var overflow_attempts: usize = 0;
    while (overflow_attempts < 100) : (overflow_attempts += 1) {
        mirror.mirrorPacket(&test_pkt);
    }
    st = mirror.getStatus();
    try testing.expectEqual(@as(u64, capacity - 1), st.mirrored_packets);
    try testing.expectEqual(@as(u64, 100), st.dropped_packets);
}

test "phase1_perf: Phase 1 - TAP Mirror fastpath latency and throughput micro-benchmark" {
    var pkt: [64]u8 = [_]u8{0} ** 64;
    pkt[12] = 0x08;
    pkt[13] = 0x00;
    pkt[14] = 0x45;
    pkt[23] = 6;
    pkt[34] = 0x30;
    pkt[35] = 0x39;
    pkt[36] = 0x1f; // 8080
    pkt[37] = 0x90;

    var mirror = tap_mirror.TapMirror.init();

    // ============================================================================
    // Benchmark 1: Mirror Disabled (正常业务旁路开销)
    // ============================================================================
    mirror.enabled.store(false, .release);
    const n_disabled: usize = 500_000;
    const t0 = os_compat.time.nanoTimestamp();
    var idx: usize = 0;
    while (idx < n_disabled) : (idx += 1) {
        mirror.mirrorPacket(&pkt);
    }
    const t1 = os_compat.time.nanoTimestamp();
    const elapsed_disabled_ns = @as(f64, @floatFromInt(t1 - t0));
    const ns_per_disabled = elapsed_disabled_ns / @as(f64, @floatFromInt(n_disabled));
    const mpps_disabled = (1000.0 / ns_per_disabled);

    // ============================================================================
    // Benchmark 2: Mirror Enabled, Port Mismatch (五元组未命中快速丢弃)
    // ============================================================================
    mirror.enabled.store(true, .release);
    mirror.port_filter.store(9999, .release); // pkt is 8080, filter is 9999
    mirror.sample_rate.store(1, .release);
    const n_mismatch: usize = 500_000;
    const t2 = os_compat.time.nanoTimestamp();
    idx = 0;
    while (idx < n_mismatch) : (idx += 1) {
        mirror.mirrorPacket(&pkt);
    }
    const t3 = os_compat.time.nanoTimestamp();
    const elapsed_mismatch_ns = @as(f64, @floatFromInt(t3 - t2));
    const ns_per_mismatch = elapsed_mismatch_ns / @as(f64, @floatFromInt(n_mismatch));

    // ============================================================================
    // Benchmark 3: Mirror Enabled, Full Match & Ring Full Drop (饱和丢包零反压)
    // ============================================================================
    // 填满队列
    mirror.port_filter.store(8080, .release);
    const cap = tap_mirror.RING_CAPACITY;
    idx = 0;
    while (idx < cap) : (idx += 1) {
        mirror.mirrorPacket(&pkt);
    }

    const n_drop: usize = 100_000;
    const t4 = os_compat.time.nanoTimestamp();
    idx = 0;
    while (idx < n_drop) : (idx += 1) {
        mirror.mirrorPacket(&pkt);
    }
    const t5 = os_compat.time.nanoTimestamp();
    const elapsed_drop_ns = @as(f64, @floatFromInt(t5 - t4));
    const ns_per_drop = elapsed_drop_ns / @as(f64, @floatFromInt(n_drop));

    std.debug.print("\n[BENCHMARK] TAP Mirror Fastpath Performance (Debug Mode):\n" ++
        "  - Disabled bypass: {d:.2} ns/pkt ({d:.2} Mpps)\n" ++
        "  - Filter mismatch: {d:.2} ns/pkt\n" ++
        "  - Ring saturation: {d:.2} ns/pkt (zero backpressure drop)\n", .{ ns_per_disabled, mpps_disabled, ns_per_mismatch, ns_per_drop });

    // 性能边界断言（仅 ZLSTACK_PERF_GATE=1 时裁决；Debug 模式含完整调试符号与边界检查）：
    // 1. 关闭状态单包判断平均开销在 Debug 模式严格 < 100ns (Release 模式 < 5ns)
    // 2. 端口不匹配过滤开销严格 < 200ns (Release 模式 < 15ns)
    // 3. 饱和态丢弃开销严格 < 300ns，绝不阻塞主循环 (Release 模式 < 30ns)
    if (perfGateEnabled()) {
        try testing.expect(ns_per_disabled < 100.0);
        try testing.expect(ns_per_mismatch < 200.0);
        try testing.expect(ns_per_drop < 300.0);
    }
}

test "phase1_perf: Phase 1 - Prometheus /metrics serialization throughput benchmark" {
    var buffer: [16384]u8 = undefined;
    const n_iterations: usize = 5_000;

    const t0 = os_compat.time.nanoTimestamp();
    var i: usize = 0;
    while (i < n_iterations) : (i += 1) {
        var fbs = os_compat.io.FixedBufferStream.init(&buffer);
        var writer = fbs.writer();
        mgmt_writer.writePrometheusText(&writer);
        _ = fbs.getWritten();
    }
    const t1 = os_compat.time.nanoTimestamp();

    const elapsed_ns = @as(f64, @floatFromInt(t1 - t0));
    const us_per_req = (elapsed_ns / @as(f64, @floatFromInt(n_iterations))) / 1000.0;
    const qps = (1_000_000.0 / us_per_req);

    std.debug.print("\n[BENCHMARK] Prometheus Exporter Performance:\n" ++
        "  - Scrapes tested: {d}\n" ++
        "  - Time per scrape: {d:.2} us\n" ++
        "  - Throughput: {d:.0} scrapes/sec\n", .{ n_iterations, us_per_req, qps });

    // 性能断言（仅 ZLSTACK_PERF_GATE=1 时裁决）：Prometheus /metrics 单次序列化耗时
    // Debug 模式：大量 writer.print/writeAll 调用不做内联优化，阈值 < 2500us
    // ReleaseFast 模式：内联优化后通常 < 50us
    // P1-4: 延迟直方图导出在 SHM 未初始化时跳过聚合，避免无意义大结构体拷贝
    // 墙钟阈值随机器负载漂移，不放进确定性门禁；格式/字段覆盖由专用用例硬校验。
    if (perfGateEnabled()) {
        try testing.expect(us_per_req < 2500.0);
    }
}

test "phase1_perf: Phase 1 - mgmt JSON views carry schema_version and parse as JSON" {
    var buffer: [65536]u8 = undefined;

    // 逐视图校验：每个 NDJSON 行必须是单个对象、带 schema_version 与 view。
    // 不含 pipeline/capacity：它们依赖 runtime 初始化，不属于单位测试范围。
    inline for (.{ "flow", "queue", "batch", "wakeup", "drop", "stage", "tx" }) |view| {
        var fbs = os_compat.io.FixedBufferStream.init(&buffer);
        var writer = fbs.writer();
        if (comptime std.mem.eql(u8, view, "flow")) {
            mgmt_writer.writeFlowJson(&writer);
        } else if (comptime std.mem.eql(u8, view, "queue")) {
            mgmt_writer.writeQueueJson(&writer);
        } else if (comptime std.mem.eql(u8, view, "batch")) {
            mgmt_writer.writeBatchJson(&writer);
        } else if (comptime std.mem.eql(u8, view, "wakeup")) {
            mgmt_writer.writeWakeupJson(&writer);
        } else if (comptime std.mem.eql(u8, view, "drop")) {
            mgmt_writer.writeDropJson(&writer);
        } else if (comptime std.mem.eql(u8, view, "stage")) {
            mgmt_writer.writeStageJson(&writer);
        } else {
            mgmt_writer.writeTxJson(&writer);
        }
        const text = fbs.getWritten();
        try testing.expect(std.mem.endsWith(u8, text, "\n"));
        const payload = std.mem.trimEnd(u8, text, "\n");
        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, payload, .{});
        defer parsed.deinit();
        try testing.expectEqual(@as(i64, mgmt_writer.json_schema_version), parsed.value.object.get("schema_version").?.integer);
        try testing.expectEqualStrings(view, parsed.value.object.get("view").?.string);
    }
}
