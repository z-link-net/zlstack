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
