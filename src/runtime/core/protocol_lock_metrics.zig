//! 协议锁（`AppProtocolRuntime.protocol_lock`）的调用方归因量纲。
//!
//! 为什么要这个模块（立项 20261106 特性二）：既有 `protocol_lock_contended_acquires`
//! 不区分调用方，所以"观测面取锁占多大比例"永远无法定量 —— 评审稿 §12.6 只能声明
//! "两族同量级、不能归给观测面"。本模块提供角色 threadlocal 与按角色分组的计数结构，
//! 使归因只需在**入口**标注一次，即可覆盖该入口的全部嵌套取锁点（41 个点里 33 个
//! 因此零改动）。
//!
//! 为什么放在 `runtime/core` 而不是 `runtime/app`：`runtime/core/runtime_debug.zig`（导出
//! 侧）与 `runtime/app/app_protocol_runtime.zig`（计数侧）需要同一个枚举与结构体，
//! 而前者是被广泛引用的叶子模块 —— 让叶子模块反向依赖 AppProtocolRuntime 这个重模块
//! 会形成导入环风险。本模块只依赖 std，处于可被两侧安全引用的最低层。
//!
//! 归因前提（必须与 `lockProtocol`/`unlockProtocol` 的既有 threadlocal 采样假设一致）：
//! 同线程 lock/unlock 配对。若该前提被破坏，持有量会计入 `hold_unattributed` 而不是
//! 静默漏计 —— 可见性优先于精确性。
const std = @import("std");

pub const Caller = enum(u8) {
    /// 报文与 SDK 数据面（默认角色；未标注的取锁点全部计入这里）。
    datapath,
    /// mgmt 命令处理线程的文本导出（`show listeners` / `show sockets`）。
    mgmt,
    /// 聚合刷新与周期采样（`debugRuntime`、`updateProcFiles`）。`export` 是 Zig 关键字，
    /// 成员名写成 `@"export"`（`@tagName` 仍为 "export"，与 `caller_names` 对齐）。
    @"export",
    /// `/metrics` Prometheus 文本导出。
    metrics,
    /// 协议命令通道执行（`drainProtocolCommands`、`notifyPendingCompletions`）。
    control,
    COUNT,
};

pub const CALLER_COUNT: usize = @intFromEnum(Caller.COUNT);

/// 角色名，按枚举顺序，供日志与导出对齐下标使用。
pub const caller_names = [_][]const u8{
    "datapath", "mgmt", "export", "metrics", "control",
};

test "protocol_lock_metrics: caller 枚举顺序与名字表一致" {
    try std.testing.expectEqual(caller_names.len, CALLER_COUNT);
    for (caller_names, 0..) |name, i| {
        try std.testing.expectEqualStrings(name, @tagName(@as(Caller, @enumFromInt(i))));
    }
}

/// 导出用的值语义快照（与 `ProtocolLockDiagnostics` 同口径的 5 个量，按角色分组）。
pub const CallerStats = struct {
    sampled_acquires: u64 = 0,
    contended_acquires: u64 = 0,
    wait_ns: u64 = 0,
    sampled_holds: u64 = 0,
    hold_ns: u64 = 0,

    pub fn add(self: *CallerStats, other: CallerStats) void {
        self.sampled_acquires += other.sampled_acquires;
        self.contended_acquires += other.contended_acquires;
        self.wait_ns += other.wait_ns;
        self.sampled_holds += other.sampled_holds;
        self.hold_ns += other.hold_ns;
    }
};

/// 运行时计数器（多线程共享同一 runtime，所以必须原子）。
pub const CallerCounters = struct {
    sampled_acquires: std.atomic.Value(u64) = .init(0),
    contended_acquires: std.atomic.Value(u64) = .init(0),
    wait_ns: std.atomic.Value(u64) = .init(0),
    sampled_holds: std.atomic.Value(u64) = .init(0),
    hold_ns: std.atomic.Value(u64) = .init(0),

    pub fn snapshot(self: *const CallerCounters) CallerStats {
        return .{
            .sampled_acquires = self.sampled_acquires.load(.monotonic),
            .contended_acquires = self.contended_acquires.load(.monotonic),
            .wait_ns = self.wait_ns.load(.monotonic),
            .sampled_holds = self.sampled_holds.load(.monotonic),
            .hold_ns = self.hold_ns.load(.monotonic),
        };
    }
};

/// 当前线程的取锁角色。默认即数据面 ⇒ 数据面取锁点无需任何改动。
threadlocal var current_caller: Caller = .datapath;

/// 进入某角色的作用域；返回旧角色以便退出时恢复（支持嵌套）。纯 threadlocal 读写，无原子。
pub fn enterCaller(caller: Caller) Caller {
    const prev = current_caller;
    current_caller = caller;
    return prev;
}

/// 退出角色作用域，恢复 `enterCaller` 返回的旧值。
pub fn exitCaller(prev: Caller) void {
    current_caller = prev;
}

/// 当前角色，供 `lockProtocol`/`unlockProtocol` 落组。
pub fn currentCaller() Caller {
    return current_caller;
}

/// 把按角色分组的计数格式为 `[a,b,c,d,e]`（下标序＝`caller_names`），用于单行日志。
/// 不开新日志行而是括展既有 `APP_PROTOCOL_LOCK|` 行（评审稿 §11.5 自扰纪律）。
/// `buf` 不够用时返回空串而不 panic：宁可少一个字段，也不能让采样线程崩溃。
pub fn formatCountArray(buf: []u8, values: []const u64) []const u8 {
    if (buf.len < 2) return "";
    var off: usize = 0;
    buf[off] = '[';
    off += 1;
    for (values, 0..) |v, i| {
        if (i != 0) {
            if (off >= buf.len) return "";
            buf[off] = ',';
            off += 1;
        }
        const s = std.fmt.bufPrint(buf[off..], "{d}", .{v}) catch return "";
        off += s.len;
    }
    if (off >= buf.len) return "";
    buf[off] = ']';
    return buf[0 .. off + 1];
}

/// 协议锁竞争诊断的完整状态：聚合量与按调用方细分同属一个生命周期。
pub const LockMetrics = struct {
    sampled_acquires: std.atomic.Value(u64) = .init(0),
    contended_acquires: std.atomic.Value(u64) = .init(0),
    wait_ns: std.atomic.Value(u64) = .init(0),
    sampled_holds: std.atomic.Value(u64) = .init(0),
    hold_ns: std.atomic.Value(u64) = .init(0),
    by_caller: [CALLER_COUNT]CallerCounters = [_]CallerCounters{.{}} ** CALLER_COUNT,
    hold_unattributed: std.atomic.Value(u64) = .init(0),
};

test "protocol_lock_metrics: formatCountArray 输出带括号且与名字表等长" {
    var buf: [64]u8 = undefined;
    const vals = [_]u64{ 0, 12, 345, 1000000, 7 };
    const text = formatCountArray(&buf, &vals);
    try std.testing.expectEqualStrings("[0,12,345,1000000,7]", text);
    try std.testing.expectEqual(CALLER_COUNT, vals.len);
}

test "protocol_lock_metrics: 角色标注支持嵌套且不残留" {
    const before = currentCaller();
    const p1 = enterCaller(.mgmt);
    defer exitCaller(p1);
    try std.testing.expectEqual(Caller.mgmt, currentCaller());
    const p2 = enterCaller(.metrics);
    try std.testing.expectEqual(Caller.mgmt, p2);
    exitCaller(p2);
    try std.testing.expectEqual(Caller.mgmt, currentCaller());
    exitCaller(p1);
    try std.testing.expectEqual(before, currentCaller());
}
