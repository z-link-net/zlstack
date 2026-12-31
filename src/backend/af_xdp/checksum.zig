//! 校验和计算模块，提供 IPv4/TCP 校验和计算功能
const std = @import("std");

const builtin = @import("builtin");

// 以大端序获取 16 位整数
pub fn be16At(buf: []const u8, off: usize) u16 {
    return (@as(u16, buf[off]) << 8) | @as(u16, buf[off + 1]);
}

// 以大端序写入 16 位整数
pub fn putBe16(buf: []u8, off: usize, v: u16) void {
    buf[off] = @intCast((v >> 8) & 0xff);
    buf[off + 1] = @intCast(v & 0xff);
}

// 校验和累加值的 16 位反码折叠
pub fn onesComplementFold(sum_in: u32) u16 {
    var sum = sum_in;
    while ((sum >> 16) != 0) sum = (sum & 0xffff) + (sum >> 16);
    const low: u16 = @intCast(sum & 0xffff);
    return ~low;
}

// 计算 16 位字累加和，用于 IP/TCP 校验和（支持 128-bit SIMD 向量化与 64-bit 块展开）
pub fn sumWords16(data: []const u8) u32 {
    var sum: u64 = 0;
    var i: usize = 0;

    // 128-bit SIMD 优化路径 (兼容 x86_64 SSE/AVX，每次并行吞吐 16 字节)
    if (builtin.cpu.arch.isX86()) {
        while (i + 15 < data.len) : (i += 16) {
            const chunk: @Vector(16, u8) = data[i..][0..16].*;
            const even = @shuffle(u8, chunk, undefined, @Vector(8, i32){ 0, 2, 4, 6, 8, 10, 12, 14 });
            const odd = @shuffle(u8, chunk, undefined, @Vector(8, i32){ 1, 3, 5, 7, 9, 11, 13, 15 });

            const even32: @Vector(8, u32) = even;
            const odd32: @Vector(8, u32) = odd;

            const shift: @Vector(8, u5) = @splat(8);
            const partial = (even32 << shift) + odd32;
            sum += @reduce(.Add, partial);
        }
    }

    // 64-bit 块累加展开处理剩余字节 (4 words/iter)
    while (i + 7 < data.len) : (i += 8) {
        const w0 = std.mem.readInt(u16, data[i..][0..2], .big);
        const w1 = std.mem.readInt(u16, data[i + 2 ..][0..2], .big);
        const w2 = std.mem.readInt(u16, data[i + 4 ..][0..2], .big);
        const w3 = std.mem.readInt(u16, data[i + 6 ..][0..2], .big);
        sum += @as(u64, w0) + @as(u64, w1) + @as(u64, w2) + @as(u64, w3);
    }

    while (i + 1 < data.len) : (i += 2) {
        sum += std.mem.readInt(u16, data[i..][0..2], .big);
    }
    // 处理最后一个奇数字节
    if (i < data.len) sum += (@as(u32, data[i]) << 8);

    // 将 64 位累加和折叠到 32 位
    while ((sum >> 32) != 0) {
        sum = (sum & 0xffffffff) + (sum >> 32);
    }

    return @intCast(sum);
}

// 修正 IPv4 UDP 数据帧的校验和：仅在 UDP checksum 字段为 0（未计算/待卸载）时计算。
// AF_XDP 标准 TX 描述符无法携带校验和卸载元数据，因此软件补齐，避免 v4 无效零校验和。
pub fn fixupIpv4UdpChecksum(frame: []u8) void {
    if (frame.len < 42) return; // eth(14) + ip(20) + udp(8)
    if (be16At(frame, 12) != 0x0800) return;
    const ip_off: usize = 14;
    const vihl = frame[ip_off];
    if ((vihl >> 4) != 4) return;
    const ihl = (@as(usize, vihl & 0x0f)) * 4;
    if (ihl < 20 or frame.len < ip_off + ihl + 8) return;
    if (frame[ip_off + 9] != 17) return; // UDP
    const total_len = be16At(frame, ip_off + 2);
    if (total_len < ihl + 8) return;
    const ip_total: usize = @intCast(total_len);
    if (frame.len < ip_off + ip_total) return;
    const udp_off = ip_off + ihl;
    const udp_len = ip_total - ihl;
    if (be16At(frame, udp_off + 6) != 0) return;
    // IPv4 头校验和若也为 0 则先补齐
    if (be16At(frame, ip_off + 10) == 0) {
        const ip_sum = onesComplementFold(sumWords16(frame[ip_off .. ip_off + ihl]));
        putBe16(frame, ip_off + 10, ip_sum);
    }
    var pseudo_sum: u64 = 0;
    pseudo_sum += sumWords16(frame[ip_off + 12 .. ip_off + 16]);
    pseudo_sum += sumWords16(frame[ip_off + 16 .. ip_off + 20]);
    pseudo_sum += 0x0011; // protocol UDP
    pseudo_sum += @as(u32, @intCast(udp_len));
    pseudo_sum += sumWords16(frame[udp_off .. udp_off + udp_len]);
    while ((pseudo_sum >> 32) != 0) {
        pseudo_sum = (pseudo_sum & 0xffffffff) + (pseudo_sum >> 32);
    }
    const folded = onesComplementFold(@intCast(pseudo_sum));
    putBe16(frame, udp_off + 6, if (folded == 0) 0xFFFF else folded);
}

// 修正 IPv4 TCP 数据帧的校验和
// 在发送前如果内核没有处理校验和，需要手动计算
pub fn fixupIpv4TcpChecksum(frame: []u8) void {
    if (frame.len < 54) return; // 最小以太网帧 + IP + TCP 头部长度
    const ether_type = be16At(frame, 12);
    if (ether_type != 0x0800) return; // 仅处理 IPv4

    const ip_off: usize = 14;
    const vihl = frame[ip_off];
    if ((vihl >> 4) != 4) return;
    const ihl = (@as(usize, vihl & 0x0f)) * 4;
    if (ihl < 20 or frame.len < ip_off + ihl) return;
    if (frame[ip_off + 9] != 6) return; // 仅处理 TCP (Protocol 6)

    const total_len = be16At(frame, ip_off + 2);
    if (total_len < ihl) return;
    const ip_total: usize = @intCast(total_len);
    if (frame.len < ip_off + ip_total) return;

    const tcp_off = ip_off + ihl;
    const tcp_len = ip_total - ihl;
    if (tcp_len < 20) return;

    // 1. 计算并写入 IP 校验和
    putBe16(frame, ip_off + 10, 0);
    const ip_sum = onesComplementFold(sumWords16(frame[ip_off .. ip_off + ihl]));
    putBe16(frame, ip_off + 10, ip_sum);

    // 2. 计算 TCP 校验和 (包含伪头部)
    putBe16(frame, tcp_off + 16, 0);
    var pseudo_sum: u64 = 0;
    pseudo_sum += sumWords16(frame[ip_off + 12 .. ip_off + 16]); // 源 IP
    pseudo_sum += sumWords16(frame[ip_off + 16 .. ip_off + 20]); // 目的 IP
    pseudo_sum += 0x0006; // 协议类型 (TCP)
    pseudo_sum += @as(u32, @intCast(tcp_len)); // TCP 长度
    pseudo_sum += sumWords16(frame[tcp_off .. tcp_off + tcp_len]); // TCP 报文内容
    // 折叠 64 位累加和到 32 位再进行 onesComplementFold
    while ((pseudo_sum >> 32) != 0) {
        pseudo_sum = (pseudo_sum & 0xffffffff) + (pseudo_sum >> 32);
    }
    const tcp_sum = onesComplementFold(@intCast(pseudo_sum));
    putBe16(frame, tcp_off + 16, tcp_sum);
}

test "checksum: fixupIpv4UdpChecksum fills zero IPv4 UDP checksum" {
    var frame = [_]u8{0} ** 50;
    // Ethernet: IPv4
    frame[12] = 0x08;
    frame[13] = 0x00;
    // IPv4 header @14: v4 ihl=5, total_len=36 (20+8+8), proto=17(UDP), src/dst
    frame[14] = 0x45;
    frame[16] = 0x00;
    frame[17] = 36;
    frame[23] = 17;
    frame[26] = 10; frame[27] = 0; frame[28] = 0; frame[29] = 1;
    frame[30] = 10; frame[31] = 0; frame[32] = 0; frame[33] = 2;
    // UDP header @34: src=1234 dst=443 len=16 checksum=0
    frame[34] = 0x04; frame[35] = 0xD2;
    frame[36] = 0x01; frame[37] = 0xBB;
    frame[38] = 0x00; frame[39] = 16;
    frame[46] = 0xAB;
    frame[47] = 0xCD; frame[48] = 0xEF; frame[49] = 0x01;
    fixupIpv4UdpChecksum(&frame);
    try std.testing.expect(be16At(&frame, 40) != 0);
    try std.testing.expect(be16At(&frame, 24) != 0);
}
