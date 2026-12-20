//! zig_api_worker.zig — zlstack ABI Worker 模式与连接状态查询
//
//! Task 7.2: 从 zig_api.zig 拆出的 Worker 模式管理、连接状态查询、
//! TCP 标志类型导出以及调试辅助函数。全部为无状态薄包装，
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。

const std = @import("std");
const config_mod = @import("../config.zig");
const bootstrap = @import("../runtime/core/bootstrap.zig");
const runtime = @import("../runtime/core/init.zig");
const zig_api_socket = @import("zig_api_socket.zig");
const zig_api_diag = @import("zig_api_diag.zig");

const getShard = zig_api_socket.getShard;
const decodeIndex = zig_api_socket.decodeIndex;
const debugConn = zig_api_diag.debugConn;

// 重新导出调用方需要的类型
pub const ConnHandle = u64;

/// 连接状态枚举
pub const ConnState = enum {
    init,
    bound,
    listening,
    connecting,
    connected,
    closing,
    closed,
    fallback,
};

/// Worker 模式类型重新导出
pub const WorkerMode = config_mod.WorkerMode;

/// Worker 统计信息结构
pub const WorkerStats = struct {
    mode: []const u8,
    rx_workers: u16,
    processing_workers: u16,
    total_packets: usize,
    qps: u32,
    dispatch_enabled: bool,
};

// 设置 worker 模式（支持 one_to_one / many_to_many / adaptive）
pub fn setWorkerMode(mode: []const u8) bool {
    const cfg = bootstrap.config();

    if (std.ascii.eqlIgnoreCase(mode, "one_to_one")) {
        cfg.worker_mode = .one_to_one;
    } else if (std.ascii.eqlIgnoreCase(mode, "many_to_many")) {
        cfg.worker_mode = .many_to_many;
    } else if (std.ascii.eqlIgnoreCase(mode, "adaptive")) {
        cfg.worker_mode = .adaptive;
    } else {
        return false;
    }

    return true;
}

pub fn getWorkerMode() []const u8 {
    return switch (bootstrap.config().worker_mode) {
        .one_to_one => "one_to_one",
        .many_to_many => "many_to_many",
        .adaptive => "adaptive",
    };
}

// 获取 worker 统计信息
pub fn getWorkerStats() WorkerStats {
    const rt = runtime.getOrInit();
    return .{
        .mode = getWorkerMode(),
        .rx_workers = @intCast(rt.rx_workers.len),
        .processing_workers = @intCast(rt.processing_workers.len),
        .total_packets = rt.getTotalPackets(),
        .qps = rt.adaptive_monitor.estimateQps(),
        .dispatch_enabled = rt.adaptive_monitor.dispatch_enabled,
    };
}

/// 通过句柄获取连接状态
pub fn getState(conn_id: ConnHandle) ConnState {
    return getStateById(conn_id);
}

pub fn getStateById(conn_id: u64) ConnState {
    const rt = runtime.getOrInit();
    const shard = getShard(rt, conn_id) orelse return .closed;
    const index = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(index) orelse return .closed;
    return @enumFromInt(@intFromEnum(conn.state));
}

pub fn debugTcpStateName(conn_id: ConnHandle) ?[]const u8 {
    const info = debugConn(conn_id) orelse return null;
    return if (info.tcp_state) |state| @tagName(state) else null;
}
