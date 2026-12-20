//! ARP 请求快速应答与邻居观测校验。
const std = @import("std");
const zlink = @import("zlink");
const arp_mod = zlink.arp;
const ethernet = zlink.ethernet;
const buffer_mod = zlink.buffer;
const rx_batch_mod = @import("../datapath/rx_batch.zig");

pub const ArpFastPathResult = struct {
    handled: bool,
    reply_packet: ?*zlink.buffer.PacketBuf = null,
    drop: bool = false,
};

/// 仅表示一个已校验的值；调用方还必须额外证明该回复
/// 对应当前仍在等待的请求，之后才能发布它。
pub const NeighborObservation = struct {
    ip: u32,
    mac: [6]u8,
};

/// 识别发往本接口的未打标签以太网/IPv4 ARP。该函数
/// 不会让报文指针逃逸，也不会修改邻居状态。
pub fn observeNeighbor(data: []const u8, local_ip: u32, local_mac: [6]u8) ?NeighborObservation {
    if (data.len < 42 or local_ip >> 24 == 0 or local_ip >> 24 >= 224) return null;
    if (std.mem.readInt(u16, data[12..14], .big) != ethernet.ETHER_TYPE_ARP or
        std.mem.readInt(u16, data[14..16], .big) != 1 or
        std.mem.readInt(u16, data[16..18], .big) != ethernet.ETHER_TYPE_IPV4 or
        data[18] != 6 or data[19] != 4) return null;
    const op = std.mem.readInt(u16, data[20..22], .big);
    if (op != arp_mod.ARP_OP_REQUEST and op != arp_mod.ARP_OP_REPLY) return null;
    if (std.mem.readInt(u32, data[38..42], .big) != local_ip) return null;
    if (op == arp_mod.ARP_OP_REPLY and !std.mem.eql(u8, data[32..38], &local_mac)) return null;
    const ip = std.mem.readInt(u32, data[28..32], .big);
    if (ip >> 24 == 0 or ip >> 24 >= 224) return null;
    var mac: [6]u8 = undefined;
    @memcpy(&mac, data[22..28]);
    if (mac[0] & 1 != 0 or std.mem.allEqual(u8, &mac, 0) or !std.mem.eql(u8, &mac, data[6..12])) return null;
    return .{ .ip = ip, .mac = mac };
}

/// 尝试在 ARP 请求进入完整 Engine 管线之前通过快速路径处理它。
/// 若报文是发往 local_ip 的 ARP 请求且已处理（已回复或因错误丢弃）则返回 true。
pub fn tryHandleArpFastPath(
    engine: *zlink.Engine,
    queue_id: u32,
    pkt: *zlink.buffer.PacketBuf,
    now_ns: u64,
) ?*zlink.buffer.PacketBuf {
    const local_ip = engine.cfg.iface.ip;
    const local_mac = engine.cfg.iface.mac;
    const data = pkt.head();

    // 最小 ARP 帧长检查：以太网头(14) + ARP头(28) = 42
    if (data.len < 42) return null;
    const eth_type = (@as(u16, data[12]) << 8) | data[13];
    if (eth_type != ethernet.ETHER_TYPE_ARP) return null;
    // 该快速路径按固定以太网/IPv4 偏移读取；在从发送方字段学习之前
    // 拒绝任何其他地址格式。
    if (std.mem.readInt(u16, data[14..16], .big) != 1 or
        std.mem.readInt(u16, data[16..18], .big) != ethernet.ETHER_TYPE_IPV4 or
        data[18] != 6 or data[19] != 4) return null;

    // 解析 ARP 头（偏移 14 开始，ARP header 结构）
    const oper = (@as(u16, data[20]) << 8) | data[21];
    if (oper != arp_mod.ARP_OP_REQUEST) return null;

    // spa 位于偏移 14+14=28，tpa 位于偏移 14+24=38
    const spa = std.mem.readInt(u32, data[28..32], .big);
    const tpa = std.mem.readInt(u32, data[38..42], .big);
    if (local_ip >> 24 == 0 or local_ip >> 24 >= 224 or tpa != local_ip) return null;
    if (spa != 0 and (spa >> 24 == 0 or spa >> 24 >= 224)) return null;

    // 也回应地址探测，但只学习已校验的发送方身份。
    var sha: [6]u8 = undefined;
    @memcpy(&sha, data[22..28]);
    if (sha[0] & 1 != 0 or std.mem.allEqual(u8, &sha, 0) or !std.mem.eql(u8, &sha, data[6..12])) return null;
    if (observeNeighbor(data, local_ip, local_mac)) |neighbor| {
        engine.arp_cache.insert(neighbor.ip, neighbor.mac, now_ns);
    }

    // 构造 ARP reply
    const reply = engine.pool.alloc(@intCast(queue_id), 0) catch return null;
    reply.data_off = engine.cfg.memory.packet_headroom;
    reply.data_len = 0;

    arp_mod.writeReply(reply, engine.cfg.iface, sha, spa) catch {
        engine.pool.free(reply);
        return null;
    };
    ethernet.buildFrame(reply, sha, local_mac, ethernet.ETHER_TYPE_ARP) catch {
        engine.pool.free(reply);
        return null;
    };

    // 填充至最小以太网帧长 (60 字节, 不含 FCS)
    if (reply.data_len < 60) {
        const padding: u16 = @intCast(60 - reply.data_len);
        if (buffer_mod.tailroom(reply) >= padding) {
            const old_len = reply.data_len;
            reply.data_len += padding;
            @memset(reply.buf_addr[reply.data_off + old_len .. reply.data_off + reply.data_len], 0);
        }
    }

    return reply;
}

test "arp_fast_path: rejects malformed Ethernet IPv4 ARP without learning" {
    const testing = std.testing;
    var cfg = zlink.config.defaultConfig();
    cfg.iface.ip = 0x0a460001;
    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();
    var data: [64]u8 = @splat(0);
    std.mem.writeInt(u16, data[12..14], ethernet.ETHER_TYPE_ARP, .big);
    std.mem.writeInt(u16, data[14..16], 1, .big);
    std.mem.writeInt(u16, data[16..18], 0x0800, .big);
    data[18] = 6;
    data[19] = 4;
    std.mem.writeInt(u16, data[20..22], arp_mod.ARP_OP_REQUEST, .big);
    @memcpy(data[22..28], &[_]u8{ 2, 3, 4, 5, 6, 7 });
    @memcpy(data[6..12], data[22..28]);
    std.mem.writeInt(u32, data[28..32], 0x0a460002, .big);
    std.mem.writeInt(u32, data[38..42], cfg.iface.ip, .big);
    var pkt = zlink.buffer.PacketBuf{
        .buf_addr = &data,
        .data_off = 0,
        .data_len = 42,
        .buf_len = data.len,
        .owner_core = 0,
        .refcnt = 1,
        .ol_flags = 0,
        .l2_len = 0,
        .l3_len = 0,
        .l4_len = 0,
    };
    for ([_]usize{ 15, 16, 18, 19 }) |offset| {
        const old = data[offset];
        data[offset] ^= 1;
        const reply = tryHandleArpFastPath(&engine, 0, &pkt, 1);
        if (reply) |owned| engine.getPool().free(owned);
        try testing.expect(reply == null);
        try testing.expect(engine.getArpCache().getNoLru(0x0a460002) == null);
        data[offset] = old;
    }
    const valid = tryHandleArpFastPath(&engine, 0, &pkt, 1) orelse return error.TestUnexpectedResult;
    engine.getPool().free(valid);
    try testing.expect(engine.getArpCache().getNoLru(0x0a460002) != null);
}

test "arp_fast_path: answer requests without learning invalid senders" {
    const testing = std.testing;
    var cfg = zlink.config.defaultConfig();
    cfg.iface.ip = 0x0a460001;
    var engine = try zlink.Engine.init(testing.allocator, cfg);
    defer engine.deinit();
    var data: [64]u8 = @splat(0);
    std.mem.writeInt(u16, data[12..14], ethernet.ETHER_TYPE_ARP, .big);
    std.mem.writeInt(u16, data[14..16], 1, .big);
    std.mem.writeInt(u16, data[16..18], ethernet.ETHER_TYPE_IPV4, .big);
    data[18] = 6;
    data[19] = 4;
    std.mem.writeInt(u16, data[20..22], arp_mod.ARP_OP_REQUEST, .big);
    @memcpy(data[6..12], &[_]u8{ 2, 3, 4, 5, 6, 7 });
    @memcpy(data[22..28], &[_]u8{ 2, 3, 4, 5, 6, 8 });
    std.mem.writeInt(u32, data[28..32], 0x0a460002, .big);
    std.mem.writeInt(u32, data[38..42], cfg.iface.ip, .big);
    var pkt = zlink.buffer.PacketBuf{
        .buf_addr = &data,
        .data_off = 0,
        .data_len = 42,
        .buf_len = data.len,
        .owner_core = 0,
        .refcnt = 1,
        .ol_flags = 0,
        .l2_len = 0,
        .l3_len = 0,
        .l4_len = 0,
    };
    try testing.expect(tryHandleArpFastPath(&engine, 0, &pkt, 1) == null);
    try testing.expect(engine.getArpCache().getNoLru(0x0a460002) == null);
    @memcpy(data[22..28], data[6..12]);
    std.mem.writeInt(u32, data[28..32], 0, .big);
    const probe = tryHandleArpFastPath(&engine, 0, &pkt, 2) orelse return error.TestUnexpectedResult;
    engine.getPool().free(probe);
    try testing.expect(engine.getArpCache().getNoLru(0) == null);
    std.mem.writeInt(u32, data[28..32], 0xf0000001, .big);
    try testing.expect(tryHandleArpFastPath(&engine, 0, &pkt, 3) == null);
    try testing.expect(engine.getArpCache().getNoLru(0xf0000001) == null);
}

test "arp_fast_path: neighbor observation validates source and target" {
    const testing = std.testing;
    var data: [42]u8 = @splat(0);
    const remote_mac = [_]u8{ 2, 3, 4, 5, 6, 7 };
    const local_mac = [_]u8{ 2, 8, 9, 10, 11, 12 };
    @memcpy(data[6..12], &remote_mac);
    std.mem.writeInt(u16, data[12..14], ethernet.ETHER_TYPE_ARP, .big);
    std.mem.writeInt(u16, data[14..16], 1, .big);
    std.mem.writeInt(u16, data[16..18], ethernet.ETHER_TYPE_IPV4, .big);
    data[18] = 6;
    data[19] = 4;
    std.mem.writeInt(u16, data[20..22], arp_mod.ARP_OP_REPLY, .big);
    @memcpy(data[22..28], &remote_mac);
    std.mem.writeInt(u32, data[28..32], 0x0a460002, .big);
    @memcpy(data[32..38], &local_mac);
    std.mem.writeInt(u32, data[38..42], 0x0a460001, .big);
    const observed = observeNeighbor(&data, 0x0a460001, local_mac) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(u32, 0x0a460002), observed.ip);
    try testing.expectEqualSlices(u8, &remote_mac, &observed.mac);
    std.mem.writeInt(u16, data[20..22], arp_mod.ARP_OP_REQUEST, .big);
    @memset(data[32..38], 0);
    try testing.expect(observeNeighbor(&data, 0x0a460001, local_mac) != null);
    std.mem.writeInt(u16, data[20..22], arp_mod.ARP_OP_REPLY, .big);
    @memcpy(data[32..38], &local_mac);
    try testing.expect(observeNeighbor(data[0..41], 0x0a460001, local_mac) == null);
    for ([_]usize{ 12, 15, 16, 18, 19, 21, 22, 32, 41 }) |offset| {
        data[offset] ^= 1;
        try testing.expect(observeNeighbor(&data, 0x0a460001, local_mac) == null);
        data[offset] ^= 1;
    }
    std.mem.writeInt(u32, data[28..32], 0, .big);
    try testing.expect(observeNeighbor(&data, 0x0a460001, local_mac) == null);
}

test "arp_fast_path: include bounded neighbor table tests" {
    _ = @import("arp_neighbor_table.zig");
    _ = @import("arp_probe_table.zig");
}
