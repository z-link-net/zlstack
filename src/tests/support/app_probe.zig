//! 应用探测辅助模块
//! 提供测试用的 UDP echo 客户端和 TCP 客户端封装，
//! 以及强制单 Worker 单队列的环境变量配置。

const std = @import("std");
const zig_api = @import("../../abi/zig_api.zig");
extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;

// 强制使用单 Worker 单队列模式（用于可预测的测试环境）
pub fn enforceSingleWorkerSingleQueue() void {
    _ = setenv("ZLSTACK_WORKERS", "1", 1);
    _ = setenv("ZLSTACK_AFFINITY", "none", 1);
    _ = setenv("ZLSTACK_AF_XDP_QUEUE", "0", 1);
}

/// UDP echo 测试客户端封装
pub const UdpEchoApp = struct {
    handle: zig_api.UdpHandle,
    local_port: u16,

    pub fn init(local_port: u16) !UdpEchoApp {
        return .{ .handle = try zig_api.udpOpen(local_port), .local_port = local_port };
    }

    pub fn send(self: UdpEchoApp, dst_ip: u32, dst_port: u16, payload: []const u8) !usize {
        return zig_api.udpSendTo(self.handle, dst_ip, dst_port, payload);
    }

    pub fn recv(self: UdpEchoApp, out: []u8) !zig_api.UdpRecv {
        return zig_api.udpRecv(self.handle, out);
    }

    pub fn close(self: UdpEchoApp) !void {
        try zig_api.udpClose(self.handle);
    }
};

pub const TcpClientApp = struct {
    handle: zig_api.ConnHandle,

    pub fn init(flow_id: u64) !TcpClientApp {
        const remote_ip: u32 = 0x0A000002;
        const remote_port: u16 = @as(u16, @intCast((flow_id % 64511) + 1024));
        return .{ .handle = try zig_api.connect(remote_ip, remote_port) };
    }

    pub fn send(self: TcpClientApp, payload: []const u8) !usize {
        return zig_api.send(self.handle, payload);
    }

    pub fn recv(self: TcpClientApp, out: []u8) !usize {
        return zig_api.recv(self.handle, out);
    }

    pub fn close(self: TcpClientApp) !void {
        try zig_api.close(self.handle);
    }
};
