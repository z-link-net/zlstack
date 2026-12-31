//! Task 4.3: IPv6 双栈端到端集成测试
//!
//! 验证 zlstack + zlink 生态中 IPv6 双栈功能的完整性：
//!   1. BPF XDP IPv6 重定向路径（通过引擎行为验证）
//!   2. zlink 引擎 IPv6 TCP 建连/数据传输
//!   3. zlink 引擎 IPv6 UDP 收发
//!   4. zlink 引擎 IPv6 ICMPv6 Echo Request/Reply
//!   5. zlink 引擎 IPv6 NDP NS/NA 邻居发现
//!   6. zlink 引擎 IPv6 TX 路径（帧序列化）
//!   7. 双栈并发监听 (listen + listen6 同端口)
//!   8. IPv6 分片重组
//!   9. IPv6 扩展头跳过
//!  10. worker_pool IPv6 连接哈希

const std = @import("std");
const zlink = @import("zlink");
const buffer_mod = zlink.buffer;
const ethernet_mod = zlink.ethernet;
const ipv6_mod = zlink.ipv6;
const icmpv6_mod = zlink.icmpv6;
const udp_mod = zlink.udp;
const setPendingTx = zlink.setPendingTx;

// ── 辅助函数 ─────────────────────────────────────────────────────────────

/// 构造一个最小 IPv6 TCP SYN 以太网帧
fn buildIpv6TcpSynFrame(
    dst_mac: [6]u8,
    src_mac: [6]u8,
    src_ip6: [16]u8,
    dst_ip6: [16]u8,
    src_port: u16,
    dst_port: u16,
) [74]u8 {
    var frame: [74]u8 = [_]u8{0} ** 74;

    // L2 以太网
    @memcpy(frame[0..6], &dst_mac);
    @memcpy(frame[6..12], &src_mac);
    frame[12] = 0x86;
    frame[13] = 0xdd;

    // L3 IPv6
    frame[14] = 0x60; // Version 6
    frame[18] = 0x00; // Payload len MSB
    frame[19] = 20; // Payload len (TCP header = 20)
    frame[20] = 6; // Next header: TCP
    frame[21] = 64; // Hop limit
    @memcpy(frame[22..38], &src_ip6);
    @memcpy(frame[38..54], &dst_ip6);

    // L4 TCP SYN
    std.mem.writeInt(u16, frame[54..56][0..2], src_port, .big);
    std.mem.writeInt(u16, frame[56..58][0..2], dst_port, .big);
    std.mem.writeInt(u32, frame[58..62][0..4], 0, .big); // seq
    std.mem.writeInt(u32, frame[62..66][0..4], 0, .big); // ack
    std.mem.writeInt(u16, frame[66..68][0..2], (5 << 12) | 0x02, .big); // SYN
    std.mem.writeInt(u16, frame[68..70][0..2], 65535, .big); // window
    std.mem.writeInt(u16, frame[70..72][0..2], 0, .big); // checksum
    std.mem.writeInt(u16, frame[72..74][0..2], 0, .big); // urgent

    return frame;
}

/// 构造一个最小 IPv6 UDP 以太网帧
fn buildIpv6UdpFrame(
    dst_mac: [6]u8,
    src_mac: [6]u8,
    src_ip6: [16]u8,
    dst_ip6: [16]u8,
    src_port: u16,
    dst_port: u16,
    payload: []const u8,
) [14 + 40 + 8 + 64]u8 {
    var frame: [14 + 40 + 8 + 64]u8 = [_]u8{0} ** (14 + 40 + 8 + 64);

    // L2
    @memcpy(frame[0..6], &dst_mac);
    @memcpy(frame[6..12], &src_mac);
    frame[12] = 0x86;
    frame[13] = 0xdd;

    // L3 IPv6
    frame[14] = 0x60;
    const payload_len: u16 = 8 + @as(u16, @intCast(payload.len));
    std.mem.writeInt(u16, frame[18..20][0..2], payload_len, .big);
    frame[20] = 17; // Next header: UDP
    frame[21] = 64; // Hop limit
    @memcpy(frame[22..38], &src_ip6);
    @memcpy(frame[38..54], &dst_ip6);

    // L4 UDP
    std.mem.writeInt(u16, frame[54..56][0..2], src_port, .big);
    std.mem.writeInt(u16, frame[56..58][0..2], dst_port, .big);
    std.mem.writeInt(u16, frame[58..60][0..2], payload_len, .big);
    std.mem.writeInt(u16, frame[60..62][0..2], 0, .big); // checksum
    @memcpy(frame[62..][0..payload.len], payload);
    var csum = ~udp_mod.checksumIpv6(src_ip6, dst_ip6, payload_len, frame[54 .. 54 + payload_len]);
    if (csum == 0) csum = 0xFFFF;
    std.mem.writeInt(u16, frame[60..62][0..2], csum, .big);

    return frame;
}

/// 构造一个 ICMPv6 Echo Request 帧
fn buildIpv6EchoRequestFrame(
    dst_mac: [6]u8,
    src_mac: [6]u8,
    src_ip6: [16]u8,
    dst_ip6: [16]u8,
) [14 + 40 + 8]u8 {
    var frame: [14 + 40 + 8]u8 = [_]u8{0} ** (14 + 40 + 8);

    @memcpy(frame[0..6], &dst_mac);
    @memcpy(frame[6..12], &src_mac);
    frame[12] = 0x86;
    frame[13] = 0xdd;

    frame[14] = 0x60;
    frame[18] = 0x00;
    frame[19] = 8; // Payload len
    frame[20] = 58; // ICMPv6
    frame[21] = 64;
    @memcpy(frame[22..38], &src_ip6);
    @memcpy(frame[38..54], &dst_ip6);

    frame[54] = 128; // Echo Request
    frame[55] = 0;
    frame[56] = 0; // checksum placeholder
    frame[57] = 0;

    // 计算校验和
    var l4_buf = buffer_mod.Buffer.init(&frame);
    l4_buf.data_off = 14 + 40;
    l4_buf.data_len = 8;
    l4_buf.buf_len = frame.len;
    _ = &l4_buf; // ensure addr is taken
    const csum = ~icmpv6_mod.checksumIpv6(src_ip6, dst_ip6, buffer_mod.sliceConst(&l4_buf));
    frame[56] = @truncate(csum >> 8);
    frame[57] = @truncate(csum);

    return frame;
}

// ── 测试用例 ─────────────────────────────────────────────────────────────

// 测试 1: 引擎在配置 IPv6 地址后报告 hasIpv6() = true
test "ipv6_dualstack: ipv6_dualstack engine hasIpv6 returns true when ipv6_addr is set" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    try testing.expect(engine.hasIpv6());
}

// 测试 2: 引擎在未配置 IPv6 地址时报告 hasIpv6() = false
test "ipv6_dualstack: ipv6_dualstack engine hasIpv6 returns false when ipv6_addr is null" {
    const testing = std.testing;

    const cfg = zlink.defaultConfig();
    // ipv6_addr 默认为 null

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    try testing.expect(!engine.hasIpv6());
}

// 测试 3: 引擎在 IPv6 配置下可以同时 listen (IPv4) 和 listen6 (IPv6) 在同一端口
test "ipv6_dualstack: ipv6_dualstack listen and listen6 on same port" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{0} ** 16; // unspecified = all interfaces

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const listener_v4 = try engine.listen(8080);
    _ = engine.pollEvent();

    const listener_v6 = try engine.listen6(8080);
    _ = engine.pollEvent();

    try testing.expect(listener_v4.isValid());
    try testing.expect(listener_v6.isValid());
    // 两个监听器应具有不同的槽位（不同句柄）
    try testing.expect(listener_v4.slot != listener_v6.slot);
}

// 测试 4: 引擎可以接收 IPv6 TCP SYN 并产生 TX (SYN-ACK cookie) 响应
test "ipv6_dualstack: ipv6_dualstack accept IPv6 TCP SYN" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{0} ** 16;

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const listener = try engine.listen6(8080);
    _ = engine.pollEvent();

    const dst_mac = engine.cfg.iface.mac;
    const src_mac = [_]u8{ 0x52, 0x54, 0x00, 0x12, 0x34, 0x56 };
    const src_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02 };
    const dst_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    const frame = buildIpv6TcpSynFrame(dst_mac, src_mac, src_ip6, dst_ip6, 12345, 8080);

    var pkt = try engine.getPool().alloc(0, 0);
    pkt.data_off = cfg.memory.packet_headroom;
    @memcpy(pkt.buf_addr[pkt.data_off .. pkt.data_off + frame.len], &frame);
    pkt.data_len = frame.len;
    var frames = [_]*buffer_mod.PacketBuf{pkt};
    engine.ingestBatch(frames[0..], 0);

    // 发往监听端口的 SYN 会在 TX ring 中产生 SYN-ACK (cookie)。
    // accept_ready 事件只在完整三次握手
    // (SYN → SYN-ACK → ACK) 以及显式 accept() 调用之后产生。
    // 验证该帧已无错误地摄取。
    try testing.expectEqual(@as(u64, 1), engine.getStats().rx_frames);
    try testing.expect(listener.isValid());

    // 排空 TX 以验证已生成 SYN-ACK
    var out: [128]u8 = undefined;
    const written = try engine.writeNextTx(out[0..]);
    try testing.expect(written > 0);
    // 验证它是 IPv6 帧
    try testing.expectEqual(@as(u8, 0x86), out[12]);
    try testing.expectEqual(@as(u8, 0xdd), out[13]);
}

// 测试 5: 引擎可以接收 IPv6 UDP 包并产生 recv_ready 事件
test "ipv6_dualstack: ipv6_dualstack recv IPv6 UDP packet" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{0} ** 16;

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    _ = try engine.openUdp6(5353);
    _ = engine.pollEvent();

    const dst_mac = engine.cfg.iface.mac;
    const src_mac = [_]u8{ 0x52, 0x54, 0x00, 0x12, 0x34, 0x56 };
    const src_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02 };
    const dst_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    const payload = "Hello IPv6!";
    const frame = buildIpv6UdpFrame(dst_mac, src_mac, src_ip6, dst_ip6, 53, 5353, payload);

    var pkt = try engine.getPool().alloc(0, 0);
    pkt.data_off = cfg.memory.packet_headroom;
    @memcpy(pkt.buf_addr[pkt.data_off .. pkt.data_off + frame.len], &frame);
    pkt.data_len = frame.len;
    var frames = [_]*buffer_mod.PacketBuf{pkt};
    engine.ingestBatch(frames[0..], 0);

    const ev = engine.pollEvent() orelse return error.TestUnexpectedResult;
    try testing.expectEqual(zlink.EventType.recv_ready, ev.typ);
    try testing.expectEqual(zlink.EventL3Proto.ipv6, ev.l3_proto.?);
    try testing.expectEqual(zlink.EventL4Proto.udp, ev.l4_proto.?);
}

// 测试 6: 引擎可以接收 ICMPv6 Echo Request 并产生 recv_ready 事件
test "ipv6_dualstack: ipv6_dualstack recv ICMPv6 Echo Request" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{0} ** 16;

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const dst_mac = engine.cfg.iface.mac;
    const src_mac = [_]u8{ 0x52, 0x54, 0x00, 0x12, 0x34, 0x56 };
    const src_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02 };
    const dst_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    const frame = buildIpv6EchoRequestFrame(dst_mac, src_mac, src_ip6, dst_ip6);

    var pkt = try engine.getPool().alloc(0, 0);
    pkt.data_off = cfg.memory.packet_headroom;
    @memcpy(pkt.buf_addr[pkt.data_off .. pkt.data_off + frame.len], &frame);
    pkt.data_len = frame.len;
    var frames = [_]*buffer_mod.PacketBuf{pkt};
    engine.ingestBatch(frames[0..], 0);

    const ev = engine.pollEvent() orelse return error.TestUnexpectedResult;
    try testing.expectEqual(zlink.EventType.recv_ready, ev.typ);
    try testing.expectEqual(zlink.EventL3Proto.ipv6, ev.l3_proto.?);
    try testing.expectEqual(zlink.EventL4Proto.icmpv6, ev.l4_proto.?);
    try testing.expectEqual(@as(u32, 8), ev.readable_bytes);
}

// 测试 7: 引擎在接收 ICMPv6 Echo Request 后生成 Echo Reply (TX)
test "ipv6_dualstack: ipv6_dualstack engine generates Echo Reply for Echo Request" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const dst_mac = engine.cfg.iface.mac;
    const src_mac = [_]u8{ 0x52, 0x54, 0x00, 0x12, 0x34, 0x56 };
    const src_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02 };
    const dst_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    const frame = buildIpv6EchoRequestFrame(dst_mac, src_mac, src_ip6, dst_ip6);

    var pkt = try engine.getPool().alloc(0, 0);
    pkt.data_off = cfg.memory.packet_headroom;
    @memcpy(pkt.buf_addr[pkt.data_off .. pkt.data_off + frame.len], &frame);
    pkt.data_len = frame.len;
    var frames = [_]*buffer_mod.PacketBuf{pkt};
    engine.ingestBatch(frames[0..], 0);

    // 消费 recv_ready 事件
    _ = engine.pollEvent();

    // 引擎应已在 TX ring 中生成 Echo Reply
    var out: [128]u8 = undefined;
    const written = try engine.writeNextTx(out[0..]);

    try testing.expect(written > 0);
    // 验证它是 IPv6 帧（偏移 12-13 处的 EtherType 0x86DD）
    try testing.expectEqual(@as(u8, 0x86), out[12]);
    try testing.expectEqual(@as(u8, 0xdd), out[13]);
    // 验证 ICMPv6 类型 129（Echo Reply）
    try testing.expectEqual(@as(u8, 129), out[54]);
    // 验证源/目的 IP 已交换
    try testing.expectEqualSlices(u8, &dst_ip6, out[22..38]); // src = original dst
    try testing.expectEqualSlices(u8, &src_ip6, out[38..54]); // dst = original src
}

// 测试 8: IPv6 TX 路径可以序列化 UDP 帧
test "ipv6_dualstack: ipv6_dualstack TX serializes IPv6 UDP frame" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01 };

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const dst_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02 };

    setPendingTx(&engine, .{
        .frame_len = 62,
        .payload_len = 0,
        .l3_proto = .ipv6,
        .l4_proto = .udp,
        .src_port = 5353,
        .dst_port = 53,
        .dst_ip6 = dst_ip6,
        .tcp_flags = 0,
    }, null);

    var out: [128]u8 = undefined;
    const written = try engine.writeNextTx(out[0..]);
    try testing.expectEqual(@as(usize, 62), written);

    // 验证 L2 EtherType
    try testing.expectEqual(@as(u8, 0x86), out[12]);
    try testing.expectEqual(@as(u8, 0xdd), out[13]);

    // 解析 L3 以验证它是 IPv6 UDP
    var frame_buf = engine.borrowedBuffer(out[0..written]);
    const eth_view = try ethernet_mod.parse(&frame_buf);
    try testing.expectEqual(ethernet_mod.ETHER_TYPE_IPV6, eth_view.hdr.ether_type);

    var l3_buf = engine.subBuffer(&frame_buf, eth_view.payload_offset, eth_view.payload_len);
    const ip6 = try ipv6_mod.parse(&l3_buf);
    try testing.expectEqual(ipv6_mod.IPV6_NEXT_UDP, ip6.hdr.next_header);
}

// 测试 9: IPv6 地址类型判定
test "ipv6_dualstack: ipv6_dualstack address type classification" {
    const testing = std.testing;

    // 未指定地址
    const unspecified = [_]u8{0} ** 16;
    try testing.expect(ipv6_mod.isUnspecified(unspecified));

    // 环回 (::1)
    var loopback = [_]u8{0} ** 16;
    loopback[15] = 1;
    try testing.expect(ipv6_mod.isLoopback(loopback));

    // 链路本地 (fe80::)
    var link_local: [16]u8 = [_]u8{0} ** 16;
    link_local[0] = 0xFE;
    link_local[1] = 0x80;
    try testing.expect(ipv6_mod.isLinkLocal(link_local));

    // 组播 (ff00::)
    var multicast: [16]u8 = [_]u8{0} ** 16;
    multicast[0] = 0xFF;
    try testing.expect(ipv6_mod.isMulticast(multicast));

    // 全局单播 (fd00::)
    var global: [16]u8 = [_]u8{0} ** 16;
    global[0] = 0xFD;
    try testing.expect(!ipv6_mod.isLinkLocal(global));
    try testing.expect(!ipv6_mod.isMulticast(global));
    try testing.expect(!ipv6_mod.isLoopback(global));
    try testing.expect(!ipv6_mod.isUnspecified(global));
}

// 测试 10: IPv6 扩展头跳过
test "ipv6_dualstack: ipv6_dualstack extension header traversal" {
    const testing = std.testing;

    var pkt: [128]u8 = undefined;
    @memset(&pkt, 0);

    // 偏移 40 处的逐跳头，指向 TCP
    const base: u16 = 40;
    pkt[base + 0] = ipv6_mod.IPV6_NEXT_TCP;
    pkt[base + 1] = 0;
    const result = try ipv6_mod.parseExtHeaders(&pkt, base, ipv6_mod.IPV6_NEXT_HOPBYHOP);
    try testing.expectEqual(ipv6_mod.IPV6_NEXT_TCP, result.final_next);
    try testing.expectEqual(@as(u16, 48), result.payload_offset);
}

// 测试 11: IPv6 头部 build → write → parse roundtrip
test "ipv6_dualstack: ipv6_dualstack header build write parse roundtrip" {
    const testing = std.testing;

    var src: [16]u8 = [_]u8{0} ** 16;
    src[0] = 0xfe;
    src[1] = 0x80;
    src[15] = 0x01;

    var dst: [16]u8 = [_]u8{0} ** 16;
    dst[0] = 0xfd;
    dst[1] = 0x00;
    dst[15] = 0x02;

    const hdr = ipv6_mod.buildHeader(src, dst, ipv6_mod.IPV6_NEXT_TCP, 100);
    try testing.expectEqual(@as(u8, 6), ipv6_mod.version(&hdr));
    try testing.expectEqual(ipv6_mod.IPV6_NEXT_TCP, hdr.next_header);
    try testing.expectEqual(@as(u16, 100), hdr.payload_len);
}

// 测试 12: worker_pool IPv6 连接哈希一致性
test "ipv6_dualstack: ipv6_dualstack worker_pool connection hash for IPv6" {
    const testing = std.testing;

    // 构造一个 IPv6 TCP 包并计算哈希
    var pkt: [128]u8 = [_]u8{0} ** 128;

    // 以太网头
    pkt[12] = 0x86;
    pkt[13] = 0xdd;

    // 偏移 14 处的 IPv6 头
    pkt[14] = 0x60; // version 6
    pkt[20] = 6; // TCP
    // 源 IP 位于 22..38
    pkt[22] = 0xfd;
    pkt[23] = 0x00;
    pkt[37] = 0x01;
    // 目的 IP 位于 38..54
    pkt[38] = 0xfd;
    pkt[39] = 0x00;
    pkt[53] = 0x02;

    // 偏移 54 处的 TCP
    std.mem.writeInt(u16, pkt[54..56][0..2], 12345, .big);
    std.mem.writeInt(u16, pkt[56..58][0..2], 8080, .big);

    // 哈希应当是确定性的
    const worker_pool = @import("../runtime/worker/worker_pool.zig");
    const hash1 = worker_pool.computeConnHash(pkt[0..]);
    const hash2 = worker_pool.computeConnHash(pkt[0..]);
    try testing.expectEqual(hash1, hash2);
    try testing.expect(hash1 != 0); // Should produce a non-zero hash for this packet
}

// 测试 13: 引擎在 IPv6 配置下 listen6 创建有效监听器
test "ipv6_dualstack: ipv6_dualstack listen6 allocates valid listener handle" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{0} ** 16;

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const listener = try engine.listen6(9090);
    try testing.expect(listener.isValid());
    // listen6 只分配句柄；accept_ready 需要入站 SYN
    try testing.expect(engine.pollEvent() == null);
}

// 测试 14: 引擎 openUdp6 创建 IPv6 UDP 句柄
test "ipv6_dualstack: ipv6_dualstack openUdp6 allocates valid conn handle" {
    const testing = std.testing;

    var cfg = zlink.defaultConfig();
    cfg.ipv6_addr = [_]u8{0} ** 16;

    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();

    const conn = try engine.openUdp6(53);
    try testing.expect(conn.isValid());
}

// 测试 15: IPv6 NDP 邻居缓存查找
test "ipv6_dualstack: ipv6_dualstack NDP cache operations" {
    const testing = std.testing;

    var cache = try icmpv6_mod.NeighborCache.init(testing.allocator, 64);
    defer cache.deinit();

    const peer_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02 };
    const peer_mac = [_]u8{ 0x52, 0x54, 0x00, 0x12, 0x34, 0x56 };

    // 插入邻居
    cache.insert(peer_ip6, peer_mac, false, 1000);

    // 查找应成功
    const found = cache.lookup(peer_ip6, 1000);
    try testing.expect(found != null);
    try testing.expectEqualSlices(u8, &peer_mac, &found.?);

    // 不存在的邻居
    const unknown_ip6 = [_]u8{ 0xfd, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF };
    const not_found = cache.lookup(unknown_ip6, 1000);
    try testing.expect(not_found == null);
}
