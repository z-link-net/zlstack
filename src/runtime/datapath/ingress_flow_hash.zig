//! flow 键哈希与规范空键。
const std = @import("std");
const route_types = @import("ingress_route_types.zig");
const FlowKey = route_types.FlowKey;

pub fn zeroFlowKey() FlowKey {
    return .{ .src = [_]u8{0} ** 16, .dst = [_]u8{0} ** 16, .src_port = 0, .dst_port = 0, .protocol = 0, .address_len = 0 };
}

pub fn flowHash(key: FlowKey) usize {
    if (key.address_len == 4) {
        // IPv4 紧凑五元组快速哈希（13 字节固定数组，无任何对齐填充脏字节）
        var buf: [13]u8 = undefined;
        @memcpy(buf[0..4], key.src[12..16]);
        @memcpy(buf[4..8], key.dst[12..16]);
        std.mem.writeInt(u16, buf[8..10], key.src_port, .native);
        std.mem.writeInt(u16, buf[10..12], key.dst_port, .native);
        buf[12] = key.protocol;
        return @intCast(std.hash.Wyhash.hash(0, &buf));
    } else {
        // IPv6 全量 37 字节哈希（显式按有效字段字节切片计算，防对齐填充脏字节）
        var buf: [37]u8 = undefined;
        @memcpy(buf[0..16], &key.src);
        @memcpy(buf[16..32], &key.dst);
        std.mem.writeInt(u16, buf[32..34], key.src_port, .native);
        std.mem.writeInt(u16, buf[34..36], key.dst_port, .native);
        buf[36] = key.protocol;
        return @intCast(std.hash.Wyhash.hash(0, &buf));
    }
}
