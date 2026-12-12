//! 数据面热路径日志限流。
//!
//! 复用 `common/log.zig` 的 `RateLimiter`（单调时钟 + 抑制计数），按线程本地
//! 预算限频：
//! - `warn`：每线程每个窗口最多输出 1 条，窗口 = 1s / `warn_budget`（约 31ms），
//!   等效每线程每秒最多 32 条；输出时附带本窗口被抑制的相似告警数量。
//! - `err` 刻意不提供限流入口：测试门禁以 `log.err` 计数判定失败，
//!   对 err 限流会让持续故障在门禁中静默漏报。
//!
//! 热路径（逐包/逐批次）统一使用本模块；启动、配置、生命周期等低频路径
//! 继续直接使用 `std.log`。

const std = @import("std");
const log_mod = @import("log.zig");

/// 每线程每秒可输出的 warn 上限。
pub const warn_budget: u32 = 32;

/// `RateLimiter` 以「间隔」表达预算：1s / 32 ≈ 31.25ms 放行一条。
threadlocal var limiter: log_mod.RateLimiter = log_mod.RateLimiter.init(
    @as(i64, std.time.ns_per_s / warn_budget),
);

pub fn warn(comptime fmt: []const u8, args: anytype) void {
    log_mod.warnRateLimited(&limiter, fmt, args);
}

test "rate_limit_log: 同一窗口内只放行一条并累计抑制数" {
    // 直接验证底层 limiter 语义，避免依赖真实时间窗口。
    var probe = log_mod.RateLimiter.init(1000);
    const t0: i64 = 1_000_000;
    try std.testing.expect(probe.shouldEmit(t0) != null);
    try std.testing.expectEqual(@as(?usize, null), probe.shouldEmit(t0 + 10));
    try std.testing.expectEqual(@as(?usize, null), probe.shouldEmit(t0 + 20));
    const emitted = probe.shouldEmit(t0 + 1000);
    try std.testing.expectEqual(@as(usize, 2), emitted.?);
}
