//! 入站解析与协议分类工具。
const std = @import("std");
const zlink = @import("zlink");
const ingress_router_mod = @import("ingress_router.zig");
const app_context_mod = @import("../app/app_context.zig");

pub fn packetData(pkt: *const zlink.buffer.PacketBuf) ?[]const u8 {
    if (pkt.data_off > pkt.buf_len) return null;
    if (pkt.data_len > pkt.buf_len - pkt.data_off) return null;
    return pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len];
}

pub fn extractDestPort(pkt: *zlink.buffer.PacketBuf) ?u16 {
    const data = packetData(pkt) orelse return null;
    if (data.len < 14) return null;
    const eth_type = (@as(u16, data[12]) << 8) | data[13];
    if (eth_type == 0x0800) {
        if (data.len < 34) return null;
        const vhl = data[14];
        if (vhl >> 4 != 4) return null;
        const ihl = vhl & 0x0F;
        if (ihl < 5) return null;
        const ip_len = ihl * 4;
        const protocol = data[23];
        if (protocol != 6 and protocol != 17) return null; // TCP or UDP
        const l4_offset = 14 + ip_len;
        if (data.len < l4_offset + 4) return null;
        return (@as(u16, data[l4_offset + 2]) << 8) | data[l4_offset + 3];
    } else if (eth_type == 0x86DD) {
        if (data.len < 58) return null;
        if (data[14] >> 4 != 6) return null;
        const next_hdr = data[20];
        if (next_hdr != 6 and next_hdr != 17) return null;
        const l4_offset = 54;
        return (@as(u16, data[l4_offset + 2]) << 8) | data[l4_offset + 3];
    }
    return null;
}

pub fn extractFlowKey(pkt: *zlink.buffer.PacketBuf) ?app_context_mod.FlowKey {
    const data = packetData(pkt) orelse return null;
    if (data.len < 34) return null;
    if ((@as(u16, data[12]) << 8) | data[13] != 0x0800) return null;
    const vhl = data[14];
    if (vhl >> 4 != 4) return null;
    const ihl = vhl & 0x0F;
    if (ihl < 5) return null;
    const ip_len = @as(usize, ihl) * 4;
    const l4_offset = 14 + ip_len;
    const protocol = data[23];
    if (protocol != 6 and protocol != 17) return null;
    if (data.len < l4_offset + 4) return null;
    const src_ip = (@as(u32, data[26]) << 24) | (@as(u32, data[27]) << 16) |
        (@as(u32, data[28]) << 8) | data[29];
    const dst_ip = (@as(u32, data[30]) << 24) | (@as(u32, data[31]) << 16) |
        (@as(u32, data[32]) << 8) | data[33];
    const src_port = (@as(u16, data[l4_offset]) << 8) | data[l4_offset + 1];
    const dst_port = (@as(u16, data[l4_offset + 2]) << 8) | data[l4_offset + 3];
    return app_context_mod.FlowKey.init(src_ip, src_port, dst_ip, dst_port, protocol);
}

pub fn extractIngressFlowKey(pkt: *zlink.buffer.PacketBuf) ?ingress_router_mod.FlowKey {
    const data = packetData(pkt) orelse return null;
    if (data.len < 14) return null;
    const eth_type = (@as(u16, data[12]) << 8) | data[13];
    if (eth_type == 0x0800) {
        if (data.len < 34) return null;
        const vhl = data[14];
        if (vhl >> 4 != 4) return null;
        const ihl = vhl & 0x0F;
        if (ihl < 5) return null;
        const l4_offset = 14 + @as(usize, ihl) * 4;
        const protocol = data[23];
        if (protocol != 6 and protocol != 17) return null;
        if (data.len < l4_offset + 4) return null;
        const src_ip = (@as(u32, data[26]) << 24) | (@as(u32, data[27]) << 16) |
            (@as(u32, data[28]) << 8) | data[29];
        const dst_ip = (@as(u32, data[30]) << 24) | (@as(u32, data[31]) << 16) |
            (@as(u32, data[32]) << 8) | data[33];
        const src_port = (@as(u16, data[l4_offset]) << 8) | data[l4_offset + 1];
        const dst_port = (@as(u16, data[l4_offset + 2]) << 8) | data[l4_offset + 3];
        return ingress_router_mod.FlowKey.ipv4(src_ip, src_port, dst_ip, dst_port, protocol);
    } else if (eth_type == 0x86DD) {
        if (data.len < 58) return null;
        if (data[14] >> 4 != 6) return null;
        const next_hdr = data[20];
        if (next_hdr != 6 and next_hdr != 17) return null;
        const l4_offset = 54;
        const src_ip: [16]u8 = data[22..38].*;
        const dst_ip: [16]u8 = data[38..54].*;
        const src_port = (@as(u16, data[l4_offset]) << 8) | data[l4_offset + 1];
        const dst_port = (@as(u16, data[l4_offset + 2]) << 8) | data[l4_offset + 3];
        return ingress_router_mod.FlowKey.ipv6(src_ip, src_port, dst_ip, dst_port, next_hdr);
    }
    return null;
}

/// 数据包头的真实源 IPv4 地址（网络序数值，与 FlowKey.ipv4 的入参同口径）。
/// 注意：`FlowKey.init` 会把两端地址按字节序排序，`flow_key.src` 不一定是发送方，
/// 因此按源 IP 归因的诊断必须直接读包头，不能拿 flow_key.src 当客户端。
/// 仅覆盖 IPv4（与非 VLAN 报文解析口径一致），其余返回 null。
pub fn packetV4SrcIp(pkt: *zlink.buffer.PacketBuf) ?u32 {
    const data = packetData(pkt) orelse return null;
    if (data.len < 34) return null;
    if (((@as(u16, data[12]) << 8) | data[13]) != 0x0800) return null;
    if (data[14] >> 4 != 4) return null;
    if ((data[14] & 0x0F) < 5) return null;
    return (@as(u32, data[26]) << 24) | (@as(u32, data[27]) << 16) | (@as(u32, data[28]) << 8) | data[29];
}

pub fn isInitialTcpSyn(pkt: *zlink.buffer.PacketBuf) bool {
    const data = packetData(pkt) orelse return false;
    if (data.len < 14) return false;
    const eth_type = (@as(u16, data[12]) << 8) | data[13];
    if (eth_type == 0x0800) {
        if (data.len < 34) return false;
        const vhl = data[14];
        if (vhl >> 4 != 4 or vhl & 0x0F < 5 or data[23] != 6) return false;
        const l4_offset = 14 + @as(usize, vhl & 0x0F) * 4;
        if (data.len < l4_offset + 14) return false;
        const flags = data[l4_offset + 13];
        return (flags & 0x02) != 0 and (flags & 0x10) == 0;
    } else if (eth_type == 0x86DD) {
        if (data.len < 68) return false;
        if (data[14] >> 4 != 6 or data[20] != 6) return false;
        const l4_offset = 54;
        const flags = data[l4_offset + 13];
        return (flags & 0x02) != 0 and (flags & 0x10) == 0;
    }
    return false;
}

/// 定位 QUIC 报文的 UDP payload 起点（任意 header form）；非 IPv4/UDP 返回 null。
/// 判据：IPv4(`data[12..13]==0x0800`) + IHL>=5 + IP proto 字节(data[23])==17(UDP)。
/// RX 侧专用：出向（TX）包不得复用本函数，必须按 `l2_len+l3_len+l4_len` 定位
/// （设计 20261106 §4.1-1、R-6、T1c），否则 TX 报文不含完整 L2 时会解错。
fn quicUdpPayloadOffset(data: []const u8) ?usize {
    if (data.len < 34 or ((@as(u16, data[12]) << 8) | data[13]) != 0x0800) return null;
    const vhl = data[14];
    if (vhl >> 4 != 4 or (vhl & 0x0F) < 5 or data[23] != 17) return null; // UDP only
    const l4_offset = 14 + @as(usize, vhl & 0x0F) * 4;
    const udp_payload = l4_offset + 8;
    if (data.len < udp_payload + 1) return null;
    return udp_payload;
}

/// 定位 QUIC 1-RTT 短头包的 payload 起点；非 IPv4/UDP 或非短头返回 null。
/// 短头判据：Header Form bit = 0 且 Fixed Bit = 1。
fn quicShortHeaderOffset(pkt: *zlink.buffer.PacketBuf) ?usize {
    const data = packetData(pkt) orelse return null;
    const udp_payload = quicUdpPayloadOffset(data) orelse return null;
    // QUIC 1-RTT 短包头：Header Form 位为 0，Fixed Bit 为 1
    if ((data[udp_payload] & 0xc0) != 0x40) return null;
    return udp_payload;
}

/// 方案 B（设计评审 20261105）：取 1-RTT 短头包的完整 DCID 用于 CID 路由表查找。
/// 短头不含 DCID 长度字段，长度必须由配置提供（与 App 侧 SCID 生成口径同源），
/// 因此调用方传入 cid_len；不足长度视为非本表可路由报文，交由五元组路由。
pub fn extractQuicShortDcid(pkt: *zlink.buffer.PacketBuf, cid_len: usize) ?[]const u8 {
    if (cid_len == 0 or cid_len > 20) return null;
    const udp_payload = quicShortHeaderOffset(pkt) orelse return null;
    const data = packetData(pkt) orelse return null;
    const start = udp_payload + 1;
    if (data.len < start + cid_len) return null;
    return data[start .. start + cid_len];
}

/// 立项 20261106 特性一：QUIC 长头包类型（Initial / 0-RTT / Handshake / Retry）。
pub const QuicLongHeaderKind = enum(u8) { initial, zero_rtt, handshake, retry };

/// 长头解析结果。长头自带 DCID/SCID 长度字段，因此无需配置 `quic_dcid_len`。
pub const QuicLongHeader = struct {
    dcid: []const u8,
    scid: []const u8,
    kind: QuicLongHeaderKind,
};

/// RFC 9000 最大 CID 长度：长头解析 `max_cid_len` 的单一来源（RX/TX 共用，避免魔数漂移）。
pub const QUIC_MAX_CID_LEN: usize = 20;

/// 长头线布局（RFC 9000 §17.2）核心解析，RX/TX 共用同一份实现（R-6）。
/// 判据逐条对齐 zlquic `packet.zig parseRaw`（跨仓两份实现，T1b golden 向量锁死）：
/// - Header Form bit=0 → 非长头，null；Fixed Bit=0 → 非法，null；
/// - version==0（Version Negotiation，布局不同）→ null；kind==.retry（尾部是 token）→ null；
/// - dcid_len/scid_len 先校验（>20 或越 max_cid_len）再切块，越界一律 null。
pub fn parseQuicLongHeader(data: []const u8, quic_start: usize, max_cid_len: usize) ?QuicLongHeader {
    if (quic_start + 6 > data.len) return null; // first_byte + version(4) + dcid_len(1)
    const first_byte = data[quic_start];
    if ((first_byte & 0x80) == 0) return null; // Header Form bit
    if ((first_byte & 0x40) == 0) return null; // Fixed Bit
    const kind: QuicLongHeaderKind = @enumFromInt((first_byte >> 4) & 0x03);
    const version = (@as(u32, data[quic_start + 1]) << 24) | (@as(u32, data[quic_start + 2]) << 16) |
        (@as(u32, data[quic_start + 3]) << 8) | data[quic_start + 4];
    if (version == 0) return null; // Version Negotiation
    if (kind == .retry) return null; // Retry：尾部是 token，不作为 SCID 登记
    const dcid_len = data[quic_start + 5];
    if (dcid_len > 20 or dcid_len > max_cid_len) return null;
    const dcid_start = quic_start + 6;
    if (data.len < dcid_start + @as(usize, dcid_len) + 1) return null; // dcid + scid_len
    const dcid = data[dcid_start .. dcid_start + dcid_len];
    const scid_len = data[dcid_start + dcid_len];
    if (scid_len > 20 or scid_len > max_cid_len) return null;
    const scid_start = dcid_start + @as(usize, dcid_len) + 1;
    if (data.len < scid_start + @as(usize, scid_len)) return null;
    const scid = data[scid_start .. scid_start + scid_len];
    return .{ .dcid = dcid, .scid = scid, .kind = kind };
}

/// RX 侧入口：IPv4/UDP 硬编码定位后解析长头。`max_cid_len` 为 CID 长度上限（一般 20）。
pub fn extractQuicLongHeader(pkt: *zlink.buffer.PacketBuf, max_cid_len: usize) ?QuicLongHeader {
    const data = packetData(pkt) orelse return null;
    const udp_payload = quicUdpPayloadOffset(data) orelse return null;
    return parseQuicLongHeader(data, udp_payload, max_cid_len);
}

/// TX 侧入口：出向包按 `l2_len+l3_len+l4_len` 传入 QUIC 起点（与 RX 硬编码偏移不同源）。
pub fn extractQuicLongHeaderAt(data: []const u8, quic_start: usize, max_cid_len: usize) ?QuicLongHeader {
    return parseQuicLongHeader(data, quic_start, max_cid_len);
}

/// 出向长头定位（设计 20261106 §4.1-1 / R-6 / T1c 的修正与兼容）。
/// 优先用 descriptor/pkt 的 `l2_len+l3_len+l4_len`（真正填了元数据的生产者，行为与 T1c 一致）；
/// 三者全零时退回“从帧字节本身定位”（ethertype + IHL + proto=17 + UDP 头）。
///
/// 为什么必须有后一条：真机实测出向学习点从未命中（`CID_ROUTE|learn_egress=0`，而
/// placement 已生效），因为 App 侧产出 QUIC 出向帧时不填这三个元数据字段——
/// `grep -rn "l2_len|l3_len|l4_len" zlwebserver/src zlquic/src` 零命中，
/// `TypedTxDescriptor.fromPacket*` 只是逐字段拷贝 App PacketBuf，AF_XDP 后端也不读它们
/// （`backend/af_xdp/main.zig` 反而显式写 0）。元数据不可信时，唯一可靠来源是报文自己。
///
/// 安全栏：字节定位只接受完整 L2+IPv4+UDP 帧（非 0x0800 / 非 UDP / IHL<5 一律 null）。
/// 若出向数据不含 L2（直接以 QUIC 字节开头），ethertype 校验会先失败而不会误解析。
/// IPv6 出向帧不在本路径（与短头 CID 路由同口径：`quicUdpPayloadOffset` 仅 IPv4）。
pub fn extractQuicLongHeaderTx(
    data: []const u8,
    l2_len: usize,
    l3_len: usize,
    l4_len: usize,
    max_cid_len: usize,
) ?QuicLongHeader {
    const meta = l2_len + l3_len + l4_len;
    if (meta != 0) return parseQuicLongHeader(data, meta, max_cid_len);
    const udp_payload = quicUdpPayloadOffset(data) orelse return null;
    return parseQuicLongHeader(data, udp_payload, max_cid_len);
}

// ============================================================================
// T1（立项 20261106 特性一 §4.4）：长头解析单测
// ============================================================================

/// 构造一条 QUIC 长头报文（quic_start=0）：byte0=0xC0|type<<4, version, dcid_len, dcid, scid_len, scid。
fn buildLongHeader(buf: []u8, packet_type: u8, version: u32, dcid: []const u8, scid: []const u8) usize {
    buf[0] = 0xC0 | (packet_type << 4);
    buf[1] = @truncate(version >> 24);
    buf[2] = @truncate(version >> 16);
    buf[3] = @truncate(version >> 8);
    buf[4] = @truncate(version);
    buf[5] = @intCast(dcid.len);
    @memcpy(buf[6 .. 6 + dcid.len], dcid);
    var off = 6 + dcid.len;
    buf[off] = @intCast(scid.len);
    off += 1;
    @memcpy(buf[off .. off + scid.len], scid);
    return off + scid.len;
}

test "ingress_parser: T1 长头：Initial/0-RTT/Handshake 判型与 DCID/SCID 切块" {
    var buf: [64]u8 = undefined;
    const dcid = [_]u8{ 0xDE, 0xAD, 0xBE, 0xEF };
    const scid = [_]u8{ 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08 };

    const n = buildLongHeader(&buf, 0, 0x00000001, &dcid, &scid);
    const lh = parseQuicLongHeader(buf[0..n], 0, 20) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(QuicLongHeaderKind.initial, lh.kind);
    try std.testing.expectEqualStrings(&dcid, lh.dcid);
    try std.testing.expectEqualStrings(&scid, lh.scid);

    const n1 = buildLongHeader(&buf, 1, 0x00000001, &dcid, &scid);
    try std.testing.expectEqual(QuicLongHeaderKind.zero_rtt, (parseQuicLongHeader(buf[0..n1], 0, 20) orelse return error.TestUnexpectedResult).kind);

    const n2 = buildLongHeader(&buf, 2, 0x00000001, &dcid, &scid);
    try std.testing.expectEqual(QuicLongHeaderKind.handshake, (parseQuicLongHeader(buf[0..n2], 0, 20) orelse return error.TestUnexpectedResult).kind);
}

test "ingress_parser: T1 长头：客户端首包 SCID 长度为 0 仍可解" {
    var buf: [32]u8 = undefined;
    const dcid = [_]u8{ 0xAA, 0xBB, 0xCC, 0xDD };
    const n = buildLongHeader(&buf, 0, 0x00000001, &dcid, &[_]u8{});
    const lh = parseQuicLongHeader(buf[0..n], 0, 20) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 0), lh.scid.len);
    try std.testing.expectEqualStrings(&dcid, lh.dcid);
}

test "ingress_parser: T1 长头：Retry 与 Version Negotiation 返回 null" {
    var buf: [32]u8 = undefined;
    const dcid = [_]u8{ 0x11, 0x22 };
    const scid = [_]u8{ 0x33, 0x44 };
    // Retry（type=3）
    const nr = buildLongHeader(&buf, 3, 0x00000001, &dcid, &scid);
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(buf[0..nr], 0, 20));
    // Version Negotiation（version=0，布局不同）
    const nv = buildLongHeader(&buf, 0, 0x00000000, &dcid, &scid);
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(buf[0..nv], 0, 20));
}

test "ingress_parser: T1 长头：Fixed Bit 非法 / 短头误判 / 长度越界 / 截断 均 null" {
    var buf: [32]u8 = undefined;
    const dcid = [_]u8{ 0x11, 0x22 };
    const scid = [_]u8{0x33};
    const n = buildLongHeader(&buf, 0, 0x00000001, &dcid, &scid);
    // Fixed Bit 清 0
    var bad = buf;
    bad[0] = buf[0] & ~@as(u8, 0x40);
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(bad[0..n], 0, 20));
    // Header Form=0（短头）
    var sh = buf;
    sh[0] = 0x40; // bit7=0, fixed=1
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(sh[0..n], 0, 20));
    // dcid_len 越界（>20）
    var big = buf;
    big[5] = 21;
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(big[0..n], 0, 20));
    // dcid_len 越 max_cid_len（配置上限 < 报文 dcid_len=2 才触发拒绝）
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(buf[0..n], 0, 1));
    // 截断
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(buf[0 .. n - 1], 0, 20));
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(buf[0..5], 0, 20));
}

test "ingress_parser: T1 短头不被长头误判，长头不被短头误判" {
    // 短头首字节 0x40（Header Form=0）：长头解析应 null。
    var buf: [32]u8 = undefined;
    buf[0] = 0x40;
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(buf[0..], 0, 20));
}

// ============================================================================
// T1b（立项 20261106 特性一 §4.4 / R-6）：跨仓 golden 向量
// ============================================================================
// 下列字节向量与 zlquic/src/engine/native/packet.zig 的 T1b 测试**逐字节一致**，
// 两份独立实现必须对同一线格式同向判定（防止默默分叉）：
//   long-parse：Initial/0-RTT/Handshake —— (kind, dcid, scid) 与 zlquic 全等；
//   exclude：VN / Retry —— zlstack 返回 null（不登记），zlquic 返回对应 pkt_type；
//   invalid：Fixed Bit=0 / dcid_len>20 / 截断 —— 两侧都拒绝。
const GOLD_DCID = [_]u8{ 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04 };
const GOLD_SCID = [_]u8{ 0x11, 0x22, 0x33, 0x44, 0x05, 0x06, 0x07, 0x08 };

fn goldenInitialLike(first: u8) [25]u8 {
    var b = [_]u8{0} ** 25;
    b[0] = first;
    b[1] = 0;
    b[2] = 0;
    b[3] = 0;
    b[4] = 1; // version = 1
    b[5] = GOLD_DCID.len;
    @memcpy(b[6 .. 6 + GOLD_DCID.len], &GOLD_DCID);
    b[14] = GOLD_SCID.len;
    @memcpy(b[15 .. 15 + GOLD_SCID.len], &GOLD_SCID);
    b[23] = 0x00; // token VarInt = 0（Initial 需要）
    b[24] = 0x00; // payload length VarInt = 0
    return b;
}

test "ingress_parser: T1b 跨仓 golden：zlstack parseQuicLongHeader 对锁定向量的判定" {
    // long-parse：三型共用同一 dcid/scid，仅首字节 type 位不同。
    const v_initial = goldenInitialLike(0xC0);
    const v_zero_rtt = goldenInitialLike(0xD0);
    const v_handshake = goldenInitialLike(0xE0);
    const cases = [_]struct { b: [25]u8, kind: QuicLongHeaderKind }{
        .{ .b = v_initial, .kind = .initial },
        .{ .b = v_zero_rtt, .kind = .zero_rtt },
        .{ .b = v_handshake, .kind = .handshake },
    };
    for (cases) |c| {
        const lh = parseQuicLongHeader(&c.b, 0, QUIC_MAX_CID_LEN) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(c.kind, lh.kind);
        try std.testing.expectEqualStrings(&GOLD_DCID, lh.dcid);
        try std.testing.expectEqualStrings(&GOLD_SCID, lh.scid);
    }
    // exclude：Retry / VN 必须 null（与 zlquic 返回 .retry/.version_negotiation 互补）。
    var v_retry = goldenInitialLike(0xF0);
    v_retry[23] = 0;
    v_retry[24] = 0; // retry 不读 token/length，尾部字节无所谓
    var v_vn = goldenInitialLike(0xC0);
    v_vn[4] = 0; // version = 0 → VN
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(&v_retry, 0, QUIC_MAX_CID_LEN));
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(&v_vn, 0, QUIC_MAX_CID_LEN));
    // invalid：Fixed Bit=0 / dcid_len>20 / 截断 —— 两侧都拒绝。
    var v_fixedoff = goldenInitialLike(0x80); // long=1, fixed=0
    _ = &v_fixedoff;
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(&v_fixedoff, 0, QUIC_MAX_CID_LEN));
    var v_bigdcid = goldenInitialLike(0xC0);
    v_bigdcid[5] = 21; // dcid_len > 20
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(&v_bigdcid, 0, QUIC_MAX_CID_LEN));
    const v_trunc = [_]u8{ 0xC0, 0, 0, 0, 1, 8, 0xDE, 0xAD, 0xBE, 0xEF }; // 声明 dcid_len=8 但只供 4 字节
    try std.testing.expectEqual(@as(?QuicLongHeader, null), parseQuicLongHeader(&v_trunc, 0, QUIC_MAX_CID_LEN));
}

// ============================================================================
// T1c（§4.4 / R-6）：TX 侧偏移一律取自 l2+l3+l4，不复用 RX 硬编码
// ============================================================================
test "ingress_parser: T1c TX 偏移：extractQuicLongHeaderAt 按 l2+l3+l4 定位 payload" {
    const v_initial = goldenInitialLike(0xC0);
    // 模拟可变 IHL 的出向帧：L2=14, L3=20（带 options）, L4=8 → QUIC 起点 = 42。
    const l2: usize = 14;
    const l3: usize = 20;
    const l4: usize = 8;
    const qs = l2 + l3 + l4;
    var frame = [_]u8{0} ** 128;
    @memcpy(frame[qs .. qs + v_initial.len], &v_initial);
    const lh = extractQuicLongHeaderAt(&frame, qs, QUIC_MAX_CID_LEN) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(QuicLongHeaderKind.initial, lh.kind);
    try std.testing.expectEqualStrings(&GOLD_DCID, lh.dcid);
    try std.testing.expectEqualStrings(&GOLD_SCID, lh.scid);
    // 若误用 RX 硬编码偏移（l2+l3=34）会解到 0 字节 ⇒ null。此断言钉住“偏移必须含 l4”。
    try std.testing.expectEqual(@as(?QuicLongHeader, null), extractQuicLongHeaderAt(&frame, l2 + l3, QUIC_MAX_CID_LEN));
}

// ============================================================================
// T1d（20261107）：元数据缺失时的出向定位（真机常态）
// ============================================================================

/// 构造一条完整出向帧：L2(14) + IPv4(20, IHL=5, proto=17) + UDP(8) + QUIC payload。
fn buildQuicEgressFrame(frame: []u8, v_quic: []const u8) usize {
    @memset(frame[0..14], 0);
    frame[12] = 0x08;
    frame[13] = 0x00; // ethertype = IPv4
    frame[14] = 0x45; // version=4, IHL=5
    frame[23] = 17; // proto = UDP
    const qs: usize = 14 + 20 + 8;
    @memcpy(frame[qs .. qs + v_quic.len], v_quic);
    return qs;
}

test "ingress_parser: T1d TX 定位：元数据全零时按帧字节解析；齐备时按 l2+l3+l4；无 L2 不误解" {
    const v_initial = goldenInitialLike(0xC0);
    var frame = [_]u8{0} ** 160;
    try std.testing.expectEqual(@as(usize, 42), buildQuicEgressFrame(&frame, &v_initial));

    // 真机形态：App 产出的 QUIC 出向帧不填 l2/l3/l4（zlwebserver/zlquic 零赋值点，
    // TypedTxDescriptor 只逐字段拷贝）⇒ 元数据全零必须仍能解出长头，
    // 否则出向学习永不触发（实测 learn_egress=0 的根因）。
    const lh = extractQuicLongHeaderTx(&frame, 0, 0, 0, QUIC_MAX_CID_LEN) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(QuicLongHeaderKind.initial, lh.kind);
    try std.testing.expectEqualStrings(&GOLD_DCID, lh.dcid);
    try std.testing.expectEqualStrings(&GOLD_SCID, lh.scid);

    // 元数据齐备的生产者：仍按 l2+l3+l4 走（保持 T1c 契约）。
    const lh2 = extractQuicLongHeaderTx(&frame, 14, 20, 8, QUIC_MAX_CID_LEN) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(&GOLD_SCID, lh2.scid);

    // 安全栏：不含 L2 的裸 QUIC 字节 + 元数据全零 ⇒ ethertype 校验先失败，不得误解析。
    var bare = [_]u8{0} ** 64;
    @memcpy(bare[0..v_initial.len], &v_initial);
    try std.testing.expectEqual(@as(?QuicLongHeader, null), extractQuicLongHeaderTx(&bare, 0, 0, 0, QUIC_MAX_CID_LEN));
}

test "ingress_parser: ipv6 tcp and syn parsing" {
    var frame = [_]u8{0} ** 74;
    frame[12] = 0x86;
    frame[13] = 0xDD;
    frame[14] = 0x60;
    frame[20] = 6;
    frame[22] = 0xFD;
    frame[37] = 0x02;
    frame[38] = 0xFD;
    frame[53] = 0x01;
    frame[54] = 0xAF;
    frame[55] = 0xC8;
    frame[56] = 0x46;
    frame[57] = 0xA0;
    frame[67] = 0x02;

    var packet = zlink.buffer.PacketBuf.init(frame[0..].ptr);
    packet.buf_len = @intCast(frame.len);
    packet.data_off = 0;
    packet.data_len = @intCast(frame.len);

    try std.testing.expectEqual(@as(?u16, 18080), extractDestPort(&packet));
    try std.testing.expect(isInitialTcpSyn(&packet));

    const flow = extractIngressFlowKey(&packet);
    try std.testing.expect(flow != null);
    try std.testing.expectEqual(@as(u8, 16), flow.?.address_len);
    try std.testing.expectEqual(@as(u8, 6), flow.?.protocol);
}
