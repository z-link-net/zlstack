//! zig_api_diag.zig — zlstack ABI 调试快照导出与统计查询
//
//! 2026-09-09: 从 zig_api.zig 拆出的调试/诊断函数。
//! 全部为 runtime.StackRuntime 的薄包装，无内部状态依赖，
//! 可由 zig_api.zig re-export 以保持 ABI 表面不变。
const runtime = @import("../runtime/core/init.zig");

pub const ConnHandle = u64;
pub const ListenerHandle = u64;
pub const DebugConnInfo = runtime.DebugConnInfo;
pub const DebugRuntimeInfo = runtime.DebugRuntimeInfo;
pub const DebugCompletionInfo = runtime.DebugCompletionInfo;
pub const DebugFrameSummary = runtime.DebugFrameSummary;
pub const DebugAfXdpInfo = runtime.DebugAfXdpInfo;

/// 获取连接的调试信息
pub fn debugConn(conn_id: ConnHandle) ?DebugConnInfo {
    return runtime.getOrInit().debugConn(conn_id);
}

/// 获取运行时全局调试信息
pub fn debugRuntime() DebugRuntimeInfo {
    return runtime.getOrInit().debugRuntime();
}

pub fn debugRecentCompletions(out: []DebugCompletionInfo) usize {
    return runtime.getOrInit().debugRecentCompletions(out);
}

pub fn debugRecentTestRx(out: []DebugFrameSummary) usize {
    return runtime.getOrInit().debugRecentTestRx(out);
}

/// 获取最近发送的测试帧摘要
pub fn debugRecentTestTx(out: []DebugFrameSummary) usize {
    return runtime.getOrInit().debugRecentTestTx(out);
}

/// 获取 AF_XDP 后端调试信息
pub fn debugAfXdp() ?DebugAfXdpInfo {
    return runtime.getOrInit().debugAfXdp();
}

pub fn debugListener(listener_id: ListenerHandle) ?runtime.DebugListenerInfo {
    return runtime.getOrInit().debugListener(listener_id);
}

pub fn listenerReady(listener_id: ListenerHandle) bool {
    const info = debugListener(listener_id) orelse return false;
    return info.ingress_ready;
}
