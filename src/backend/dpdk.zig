//! DPDK 后端模块入口。
//! 根据构建选项决定是否启用 DPDK 后端：开启时编译到 dpdk/main.zig，否则编译为空实现（dummy）。

const std = @import("std");
const build_options = @import("build_options");
const trait = @import("trait.zig");
const is_dpdk = std.mem.eql(u8, build_options.backend, "dpdk");

const impl = if (is_dpdk) @import("dpdk/main.zig") else struct {
    pub fn init(allocator: std.mem.Allocator, config: anytype) anyerror!void {
        _ = allocator;
        _ = config;
    }
    pub fn deinit() void {}
    pub fn send(buf: []const u8) anyerror!usize {
        _ = buf;
        return 0;
    }
    pub fn recv(out: []u8) anyerror!usize {
        _ = out;
        return 0;
    }
    pub fn sendBatch(bufs: anytype) anyerror!usize {
        _ = bufs;
        return 0;
    }
    pub fn recvBatch(out: anytype, out_lens: anytype) anyerror!usize {
        _ = out;
        _ = out_lens;
        return 0;
    }
    pub fn poll(timeout: i32) anyerror!usize {
        _ = timeout;
        return 0;
    }
    pub fn stats() trait.BackendStats {
        return .{};
    }
    pub const ops = trait.BackendOps{
        .init = dummyInit,
        .deinit = dummyDeinit,
        .send = dummySend,
        .recv = dummyRecv,
        .sendBatch = dummySendBatch,
        .recvBatch = dummyRecvBatch,
        .poll = dummyPoll,
        .stats = dummyStats,
        .capabilities = dummyCapabilities,
    };
};

// 空实现函数（DPDK 未编译时使用）
fn dummyInit() anyerror!void {}
fn dummyDeinit() void {}
fn dummySend(buf: []const u8) anyerror!usize {
    _ = buf;
    return 0;
}
fn dummyRecv(out: []u8) anyerror!usize {
    _ = out;
    return 0;
}
fn dummySendBatch(bufs: [][]const u8) anyerror!usize {
    _ = bufs;
    return 0;
}
fn dummyRecvBatch(out: [][]u8, out_lens: []usize) anyerror!usize {
    _ = out;
    _ = out_lens;
    return 0;
}
fn dummyPoll(timeout: i32) anyerror!usize {
    _ = timeout;
    return 0;
}
fn dummyStats() trait.BackendStats {
    return .{};
}
// DPDK 未编译（dummy）：无任何能力，保守默认（全不支持/同步）。
fn dummyCapabilities() trait.BackendCapabilities {
    return .{};
}

pub const init = impl.init;
pub const deinit = impl.deinit;
pub const send = impl.send;
pub const recv = impl.recv;
pub const sendBatch = impl.sendBatch;
pub const recvBatch = impl.recvBatch;
pub const poll = impl.poll;
pub const stats = impl.stats;
pub const ops = impl.ops;
