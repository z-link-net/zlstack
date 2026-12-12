//! 测试断言辅助函数模块
//! 提供 TCP/UDP 帧状态、完成事件、快照内容等验证函数。

const std = @import("std");
const zig_api = @import("../../abi/zig_api.zig");
const zlink = @import("zlink");

/// 验证连接的 TCP 状态
pub fn expectTcpState(conn_id: u64, state: zlink.TcpState) !void {
    const info = zig_api.debugConn(conn_id) orelse return error.Unexpected;
    const actual = info.tcp_state orelse return error.Unexpected;
    try std.testing.expectEqual(state, actual);
}

/// 验证 TCP 帧包含指定的标志位
pub fn expectTcpFlags(frame: []const u8, required_mask: u8) !void {
    if (frame.len <= 14 + 20 + 13) return error.Unexpected;
    const flags = frame[14 + 20 + 13];
    try std.testing.expect((flags & required_mask) == required_mask);
}

/// 验证 DebugFrameSummary 中的 TCP 摘要信息
pub fn expectTcpSummary(summary: zig_api.DebugFrameSummary, src_ip: u32, dst_ip: u32, src_port: ?u16, dst_port: ?u16, flags: ?u8, payload_len: usize) !void {
    try std.testing.expectEqual(@as(?u8, 6), summary.ip_proto);
    try std.testing.expectEqual(@as(?u32, src_ip), summary.src_ip);
    try std.testing.expectEqual(@as(?u32, dst_ip), summary.dst_ip);
    if (src_port) |port| try std.testing.expectEqual(@as(?u16, port), summary.src_port);
    if (dst_port) |port| try std.testing.expectEqual(@as(?u16, port), summary.dst_port);
    if (flags) |tcp_flags| try std.testing.expectEqual(@as(?u8, tcp_flags), summary.tcp_flags);
    try std.testing.expectEqual(@as(?usize, payload_len), summary.payload_len);
}

/// 验证 DebugFrameSummary 中的 UDP 摘要信息
pub fn expectUdpSummary(summary: zig_api.DebugFrameSummary, src_ip: u32, dst_ip: u32, src_port: u16, dst_port: u16, payload_len: usize) !void {
    try std.testing.expectEqual(@as(?u8, 17), summary.ip_proto);
    try std.testing.expectEqual(@as(?u32, src_ip), summary.src_ip);
    try std.testing.expectEqual(@as(?u32, dst_ip), summary.dst_ip);
    try std.testing.expectEqual(@as(?u16, src_port), summary.src_port);
    try std.testing.expectEqual(@as(?u16, dst_port), summary.dst_port);
    try std.testing.expectEqual(@as(?usize, payload_len), summary.payload_len);
}

// 验证 DebugCompletionInfo 中的 accept 事件
pub fn expectCompletionAccept(listener_id: u64, item: zig_api.DebugCompletionInfo) !void {
    try std.testing.expectEqual(@as(@TypeOf(item.typ), .accept_ready), item.typ);
    try std.testing.expectEqual(listener_id, item.listener_id.?);
}

/// 验证完成事件列表中不存在指定类型的事件
pub fn expectNoCompletionType(out: []zig_api.DebugCompletionInfo, typ: @TypeOf(out[0].typ)) !void {
    for (out) |item| {
        try std.testing.expect(item.typ != typ);
    }
}

/// 验证快照文本包含所有指定字符串
pub fn expectSnapshotContains(text: []const u8, needles: []const []const u8) !void {
    for (needles) |needle| {
        try std.testing.expect(std.mem.indexOf(u8, text, needle) != null);
    }
}

// 验证快照文本包含至少一个指定字符串
pub fn expectSnapshotAny(text: []const u8, needles: []const []const u8) !void {
    for (needles) |needle| {
        if (std.mem.indexOf(u8, text, needle) != null) return;
    }
    return error.Unexpected;
}

pub fn expectAfXdpBasicSnapshot(text: []const u8) !void {
    try expectSnapshotContains(text, &[_][]const u8{
        "active_backend=af_xdp",
        "backend_init_ok=true",
        "backend_tx_pkts=",
        "backend_rx_pkts=",
        "runtime_pending_depth=",
        "runtime_completion_depth=",
        "af_xdp_rx_dropped=",
    });
}

pub fn expectAfXdpRealPreflightSnapshot(text: []const u8) !void {
    try expectAfXdpBasicSnapshot(text);
}

pub fn expectTcpSmokeSnapshot(text: []const u8) !void {
    try expectSnapshotContains(text, &[_][]const u8{ "active_backend=", "backend_tx_pkts=", "runtime_completion_depth=" });
}

pub fn expectUdpSmokeSnapshot(text: []const u8) !void {
    try expectSnapshotContains(text, &[_][]const u8{ "active_backend=", "backend_rx_pkts=", "runtime_pending_depth=" });
}
