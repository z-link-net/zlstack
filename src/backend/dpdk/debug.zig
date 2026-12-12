//! DPDK 数据包调试模块。
//! 提供 RX/TX 数据包的日志打印功能，解析以太网、VLAN 标签及 IP/TCP/UDP 头部信息。

const std = @import("std");
const c = @import("c.zig");

// 打印接收数据包的摘要信息，包含长度、以太网类型、IP 协议及目标端口
pub fn logPacket(pkt_num: usize, data: []const u8) void {
    if (data.len < 14) return;

    const eth_type = (@as(u16, data[12]) << 8) | data[13];
    var l3_off: usize = 14;
    var actual_eth_type = eth_type;

    if (eth_type == 0x8100 and data.len >= 18) {
        actual_eth_type = (@as(u16, data[16]) << 8) | data[17];
        l3_off = 18;
    }

    if (actual_eth_type == 0x0800 and data.len >= l3_off + 20) {
        const ip_proto = data[l3_off + 9];
        const dst_port = if (ip_proto == 6 and data.len >= l3_off + 22)
            (@as(u16, data[l3_off + 20]) << 8) | data[l3_off + 21]
        else if (ip_proto == 17 and data.len >= l3_off + 22)
            (@as(u16, data[l3_off + 20]) << 8) | data[l3_off + 21]
        else
            0;

        std.log.info("DPDK: pkt#{} len={} eth_type=0x{x:0>4} proto={} dst_port={}", .{ pkt_num, data.len, actual_eth_type, ip_proto, dst_port });
    } else {
        std.log.info("DPDK: pkt#{} len={} eth_type=0x{x:0>4}", .{ pkt_num, data.len, actual_eth_type });
    }
}

// 打印发送数据包的详细信息，包含 MAC 地址、IP 协议及端口
pub fn logTxPacket(pkt_num: usize, buf: []const u8) void {
    if (buf.len < 14) return;

    const dst_mac = buf[0..6];
    const src_mac = buf[6..12];
    const eth_type = (@as(u16, buf[12]) << 8) | buf[13];
    var l3_off: usize = 14;
    var actual_eth_type = eth_type;

    if (eth_type == 0x8100 and buf.len >= 18) {
        actual_eth_type = (@as(u16, buf[16]) << 8) | buf[17];
        l3_off = 18;
    }

    if (actual_eth_type == 0x0800 and buf.len >= l3_off + 20) {
        const ip_proto = buf[l3_off + 9];
        const src_port = if (ip_proto == 6 or ip_proto == 17)
            (@as(u16, buf[l3_off + 20]) << 8) | buf[l3_off + 21]
        else
            0;
        const dst_port = if (ip_proto == 6 or ip_proto == 17)
            (@as(u16, buf[l3_off + 22]) << 8) | buf[l3_off + 23]
        else
            0;
        std.log.info("DPDK: TX pkt#{} len={} dst_mac={x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2} src_mac={x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2} proto={} src_port={} dst_port={}", .{ pkt_num, buf.len, dst_mac[0], dst_mac[1], dst_mac[2], dst_mac[3], dst_mac[4], dst_mac[5], src_mac[0], src_mac[1], src_mac[2], src_mac[3], src_mac[4], src_mac[5], ip_proto, src_port, dst_port });
    }
}
