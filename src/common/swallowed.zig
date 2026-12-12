//! swallowed.zig — 管理面/观测面“不得不吞掉的错误”统一计数点。
//
//! 规范：热路径/回调路径禁止裸 `catch {}`。确实没有返回通道时，至少累加
//! 一个原子计数，避免客户端断开、写失败等问题在生产环境中完全不可见。
//! 新增分类时同步扩展 Site；SLOT_COUNT 有余量并有编译期断言。

const std = @import("std");

pub const Site = enum(u8) {
    /// 管理面/观测面写响应失败（客户端提前断开、EPIPE 等）。
    mgmt_io,
    /// 管理面清理/关闭失败。
    mgmt_close,
    /// 线程让出失败（仅避免裸 catch，不影响重试）。
    thread_yield,
    /// ABI 边界尽力而为的清理/关闭失败。
    abi_best_effort,
    /// 观测/追踪路径的尽力而为写失败。
    observability_best_effort,
    /// IPC/UDS 清理路径的尽力而为失败。
    ipc_best_effort,
    /// 运行时/worker 路径的尽力而为失败。
    runtime_best_effort,
    /// 后端（AF_XDP 等）路径的尽力而为失败。
    backend_best_effort,
    /// 其它无明确分类的尽力而为失败。
    best_effort,
};

const SLOT_COUNT = 16;

var counters = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** SLOT_COUNT;

comptime {
    if (@typeInfo(Site).@"enum".fields.len > SLOT_COUNT) @compileError("Site 分类超过 SLOT_COUNT");
}

/// 记录一次吞错（不关心旧值）。
pub inline fn note(site: Site) void {
    _ = counters[@intFromEnum(site)].fetchAdd(1, .monotonic);
}

/// 读取某个吞错点的累计次数（诊断用）。
pub inline fn count(site: Site) u64 {
    return counters[@intFromEnum(site)].load(.monotonic);
}

/// 所有吞错点的累计总数。
pub fn total() u64 {
    var sum: u64 = 0;
    for (&counters) |*c| sum += c.load(.monotonic);
    return sum;
}

test "swallowed: counters accumulate per site" {
    const before = count(.mgmt_io);
    note(.mgmt_io);
    try std.testing.expectEqual(before + 1, count(.mgmt_io));
    try std.testing.expect(total() >= 1);
}
