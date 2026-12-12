//! 入站路由器的纯路由键/决策类型。
const std = @import("std");
const identity = @import("../core/object_identity.zig");

pub const AppRuntimeHandle = identity.AppRuntimeHandle;

pub const RouteRejectReason = error{
    InvalidCapacity,
    FlowTableFull,
    ListenerTableFull,
    ListenerNotFound,
    RuntimeUnavailable,
    StaleGeneration,
    AddressInUse,
    InvalidProtocol,
    TooManyListeners,
};

pub const FlowKey = struct {
    src: [16]u8,
    dst: [16]u8,
    src_port: u16,
    dst_port: u16,
    protocol: u8,
    address_len: u8,

    pub fn init(src: [16]u8, src_port: u16, dst: [16]u8, dst_port: u16, protocol: u8, address_len: u8) FlowKey {
        const first = std.mem.order(u8, &src, &dst) == .lt or
            (std.mem.eql(u8, &src, &dst) and src_port <= dst_port);
        return if (first)
            .{ .src = src, .dst = dst, .src_port = src_port, .dst_port = dst_port, .protocol = protocol, .address_len = address_len }
        else
            .{ .src = dst, .dst = src, .src_port = dst_port, .dst_port = src_port, .protocol = protocol, .address_len = address_len };
    }

    pub fn eql(self: FlowKey, other: FlowKey) bool {
        return std.mem.eql(u8, &self.src, &other.src) and std.mem.eql(u8, &self.dst, &other.dst) and
            self.src_port == other.src_port and self.dst_port == other.dst_port and
            self.protocol == other.protocol and self.address_len == other.address_len;
    }

    pub fn ipv4(src: u32, src_port: u16, dst: u32, dst_port: u16, protocol: u8) FlowKey {
        var src_bytes = [_]u8{0} ** 16;
        var dst_bytes = [_]u8{0} ** 16;
        std.mem.writeInt(u32, src_bytes[12..16], src, .big);
        std.mem.writeInt(u32, dst_bytes[12..16], dst, .big);
        return init(src_bytes, src_port, dst_bytes, dst_port, protocol, 4);
    }

    pub fn ipv6(src: [16]u8, src_port: u16, dst: [16]u8, dst_port: u16, protocol: u8) FlowKey {
        return init(src, src_port, dst, dst_port, protocol, 16);
    }
};

test "ingress_router: FlowKey 布局（tools/flow_skew_probe.zig 依赖逐字节一致）" {
    // 五元组偏斜离线夹具（设计 20261106 §4.3-3／§8.6）在仓库外复刻了本结构体做哈希穷举；
    // 一旦字段增删或换序，副本就会算出另一套落片分布，而“预测 vs 实测”仍然看起来正常。
    //
    // 锁定方式是 golden hash，不是 @offsetOf：Zig 0.16 会按对齐重排字段（实测 size=38
    // align=2，但 src_port=0、dst_port=2、src=4、dst=20、protocol=36、address_len=37），
    // 偏移常量既写不对也不代表语义；而喂给 Wyhash 的字节序列一旦因字段/端序/排序规则
    // 变化而变，哈希必变 ⇒ 工具与生产在这里同时红。
    try std.testing.expectEqual(@as(usize, 38), @sizeOf(FlowKey));
    try std.testing.expectEqual(@as(usize, 2), @alignOf(FlowKey));

    // 真机向量：client .31:43303 → SUT .148:9443/udp。与工具内的 comptime 断言共用同一常数。
    const a = FlowKey.ipv4(0xC0A8021F, 43303, 0xC0A80294, 9443, 17);
    try std.testing.expectEqual(@as(u64, 0x106f700fcad7084a), std.hash.Wyhash.hash(0, std.mem.asBytes(&a)));

    // 方向不变性也必须成立（哈希输入已把两端排序），否则离线穷举的桶号没有意义。
    const b = FlowKey.ipv4(0xC0A80294, 9443, 0xC0A8021F, 43303, 17);
    try std.testing.expectEqualSlices(u8, std.mem.asBytes(&a), std.mem.asBytes(&b));
}

pub const ListenerKey = struct {
    port: u16,
    protocol: u8,

    pub fn tcp(port: u16) ListenerKey {
        return .{ .port = port, .protocol = 6 };
    }

    pub fn udp(port: u16) ListenerKey {
        return .{ .port = port, .protocol = 17 };
    }

    pub fn eql(self: ListenerKey, other: ListenerKey) bool {
        return self.port == other.port and self.protocol == other.protocol;
    }
};

/// 新流决策的结果不存在含糊的 null 情况。
/// 既有亲和与新发布的亲和都会返回 `routed`；
/// 调用方需要时可用 lookupExisting 区分这两种情况，
/// 但权威路由失败绝不等同于 legacy miss。
pub const RouteDecision = union(enum) {
    no_listener,
    routed: AppRuntimeHandle,
    rejected: RouteRejectReason,
};

/// 新流决策结果，包含本次调用是否发布了
/// 亲和。当下游移交失败时，消费方可移除路由，
/// 而不打扰已建立的流。
pub const RouteDecisionWithPublication = struct {
    decision: RouteDecision,
    published: bool = false,
};

pub const SLOT_EMPTY: u8 = 0;
pub const SLOT_USED: u8 = 1;
pub const SLOT_TOMBSTONE: u8 = 2;
