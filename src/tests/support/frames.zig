//! 测试帧构建辅助模块
//! 提供构建 IPv4 TCP/UDP 测试帧的工具函数，
//! 支持静态栈数组和动态分配两种方式。

const zlink = @import("zlink");

/// 从原始帧数据中提取 TCP 标志位
pub fn tcpFlags(frame: []const u8) u8 {
    return frame[14 + 20 + 13];
}

/// 从原始帧数据中提取 TCP 载荷
pub fn tcpPayload(frame: []const u8) []const u8 {
    return frame[14 + 20 + 20 ..];
}

/// TCP 序列号和确认号
pub const TcpSeqAck = struct {
    /// TCP 序列号
    seq: u32,
    /// TCP 确认号
    ack: u32,
};

/// 已建立连接的默认序列号/确认号
pub fn establishedSeqAck() TcpSeqAck {
    return .{ .seq = 2, .ack = 2 };
}

/// 构建指定序列号/确认号的 TCP SeqAck
pub fn wrongSeqAck(seq: u32, ack: u32) TcpSeqAck {
    return .{ .seq = seq, .ack = ack };
}

// 构建纯 ACK 的 TCP 测试帧（动态分配）
pub fn buildTcpAckOnlyFrame(
    allocator: @import("std").mem.Allocator,
    src_ip: zlink.Ipv4Addr,
    dst_ip: zlink.Ipv4Addr,
    src_port: zlink.Port,
    dst_port: zlink.Port,
    seq: u32,
    ack: u32,
) ![]u8 {
    return buildIpv4TcpFrameEx(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        src_ip,
        dst_ip,
        src_port,
        dst_port,
        seq,
        ack,
        zlink.tcp.TCP_FLAG_ACK,
        "",
    );
}

/// 构建 RST+ACK 的 TCP 测试帧（动态分配）
pub fn buildTcpRstAckFrame(
    allocator: @import("std").mem.Allocator,
    src_ip: zlink.Ipv4Addr,
    dst_ip: zlink.Ipv4Addr,
    src_port: zlink.Port,
    dst_port: zlink.Port,
    seq: u32,
    ack: u32,
) ![]u8 {
    return buildIpv4TcpFrameEx(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        src_ip,
        dst_ip,
        src_port,
        dst_port,
        seq,
        ack,
        zlink.tcp.TCP_FLAG_RST | zlink.tcp.TCP_FLAG_ACK,
        "",
    );
}

// 构建报文头长度异常的畸形 TCP 帧（固定 54 字节）
pub fn buildMalformedTcpHeaderLengthFrame() [54]u8 {
    return [_]u8{
        0,    1,    2,    3,    4,    5,    6,    7,    8,    9,    10,   11,   0x08, 0x00,
        0x45, 0x00, 0x00, 0x28, 0x00, 0x00, 0x00, 0x00, 0x40, 0x06, 0x00, 0x00, 0x0A, 0x00,
        0x00, 0x02, 0x0A, 0x00, 0x00, 0x01, 0x13, 0x88, 0x04, 0x38, 0,    0,    0,    1,
        0,    0,    0,    2,    0x10, 0x02, 0xff, 0xff, 0,    0,    0,    0,
    };
}

/// 构建完整的 IPv4 TCP 帧（动态分配，支持任意载荷长度）
pub fn buildIpv4TcpFrameEx(
    allocator: @import("std").mem.Allocator,
    src_mac: zlink.MacAddr,
    dst_mac: zlink.MacAddr,
    src_ip: zlink.Ipv4Addr,
    dst_ip: zlink.Ipv4Addr,
    src_port: zlink.Port,
    dst_port: zlink.Port,
    seq: u32,
    ack: u32,
    flags: u8,
    payload: []const u8,
) ![]u8 {
    const frame_len = 14 + 20 + 20 + payload.len;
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
    try zlink.tcp.write(&buf, .{
        .src_port = src_port,
        .dst_port = dst_port,
        .seq_num = seq,
        .ack_num = ack,
        .data_offset_flags = zlink.tcp.buildOffsetFlags(5, flags),
        .window = 65535,
        .checksum = 0,
        .urgent_ptr = 0,
    });
    try zlink.ipv4.write(&buf, zlink.ipv4.buildHeader(
        src_ip,
        dst_ip,
        @intFromEnum(zlink.Proto.tcp),
        zlink.tcp.TCP_HDR_MIN_SIZE + @as(u16, @intCast(payload.len)),
    ));
    try zlink.ethernet.buildFrame(&buf, dst_mac, src_mac, zlink.ethernet.ETHER_TYPE_IPV4);
    const frame = zlink.buffer.sliceConst(&buf);
    const out = try allocator.alloc(u8, frame.len);
    @memcpy(out, frame);
    allocator.free(storage);
    return out;
}

/// 构建完整的 IPv4 TCP 帧（栈数组，载荷限制在栈大小内）
pub fn makeIpv4TcpFrameEx(
    src_mac: zlink.MacAddr,
    dst_mac: zlink.MacAddr,
    src_ip: zlink.Ipv4Addr,
    dst_ip: zlink.Ipv4Addr,
    src_port: zlink.Port,
    dst_port: zlink.Port,
    seq: u32,
    ack: u32,
    flags: u8,
    payload: []const u8,
) ![160]u8 {
    var storage: [160]u8 = [_]u8{0} ** 160;
    var buf = zlink.buffer.Buffer{
        .buf_addr = storage[0..].ptr,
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
    try zlink.tcp.write(&buf, .{
        .src_port = src_port,
        .dst_port = dst_port,
        .seq_num = seq,
        .ack_num = ack,
        .data_offset_flags = zlink.tcp.buildOffsetFlags(5, flags),
        .window = 65535,
        .checksum = 0,
        .urgent_ptr = 0,
    });
    try zlink.ipv4.write(&buf, zlink.ipv4.buildHeader(
        src_ip,
        dst_ip,
        @intFromEnum(zlink.Proto.tcp),
        zlink.tcp.TCP_HDR_MIN_SIZE + @as(u16, @intCast(payload.len)),
    ));
    try zlink.ethernet.buildFrame(&buf, dst_mac, src_mac, zlink.ethernet.ETHER_TYPE_IPV4);

    var out: [160]u8 = [_]u8{0} ** 160;
    const frame = zlink.buffer.sliceConst(&buf);
    @memcpy(out[0..frame.len], frame);
    return out;
}

// 构建完整的 IPv4 UDP 帧（动态分配，支持任意载荷长度）
pub fn buildIpv4UdpFrame(
    allocator: @import("std").mem.Allocator,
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
        .length = zlink.udp.UDP_HDR_SIZE + @as(u16, @intCast(payload.len)),
        .checksum = 0,
    });
    try zlink.ipv4.write(&buf, zlink.ipv4.buildHeader(
        src_ip,
        dst_ip,
        @intFromEnum(zlink.Proto.udp),
        zlink.udp.UDP_HDR_SIZE + @as(u16, @intCast(payload.len)),
    ));
    try zlink.ethernet.buildFrame(&buf, dst_mac, src_mac, zlink.ethernet.ETHER_TYPE_IPV4);
    const frame = zlink.buffer.sliceConst(&buf);
    const out = try allocator.alloc(u8, frame.len);
    @memcpy(out, frame);
    allocator.free(storage);
    return out;
}

// 构建 IPv4 UDP 帧（栈数组方式，载荷限制在 128 字节内）
pub fn makeIpv4UdpFrame(
    src_mac: zlink.MacAddr,
    dst_mac: zlink.MacAddr,
    src_ip: zlink.Ipv4Addr,
    dst_ip: zlink.Ipv4Addr,
    src_port: zlink.Port,
    dst_port: zlink.Port,
    payload: []const u8,
) ![128]u8 {
    var storage: [128]u8 = [_]u8{0} ** 128;
    var buf = zlink.buffer.Buffer{
        .buf_addr = storage[0..].ptr,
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
        .length = zlink.udp.UDP_HDR_SIZE + @as(u16, @intCast(payload.len)),
        .checksum = 0,
    });
    try zlink.ipv4.write(&buf, zlink.ipv4.buildHeader(
        src_ip,
        dst_ip,
        @intFromEnum(zlink.Proto.udp),
        zlink.udp.UDP_HDR_SIZE + @as(u16, @intCast(payload.len)),
    ));
    try zlink.ethernet.buildFrame(&buf, dst_mac, src_mac, zlink.ethernet.ETHER_TYPE_IPV4);

    var out: [128]u8 = [_]u8{0} ** 128;
    const frame = zlink.buffer.sliceConst(&buf);
    @memcpy(out[0..frame.len], frame);
    return out;
}
