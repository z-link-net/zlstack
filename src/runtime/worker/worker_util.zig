//! worker_util.zig — AppRuntimeWorker 纯叶子工具函数
//
//! 2026-09-09: 从巨石源文件 app_runtime_worker.zig 拆出的
//! 无状态工具函数。这些函数不依赖 AppRuntimeWorker 实例状态，
//! 可独立单测并降低巨石文件的耦合面。
const std = @import("std");

/// 单调时钟纳秒。返回 0 表示时钟读取失败（与旧实现语义一致）。
/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
pub const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

/// 协议所有权在物理 RX 准入后决定。QueueOwner 仅在兼容/遗留投影下
/// 推进其 Engine；typed App 流量由 AppRuntime/AppShard 推进。
pub fn queueOwnerMayDriveProtocol(app_shard_owner: bool, legacy_active: bool) bool {
    return !app_shard_owner or legacy_active;
}

/// Worker 进入"无进展"看门狗判定前的空闲连续计数阈值。
pub const idle_streak_threshold: u32 = 256;

/// B4：用协议引擎下一到期时间约束空闲退避睡眠时长（纯函数，可控时钟单测）。
///
/// backoff_ns 为既有三档退避上限（worker_idle_sleep_min_us/med_us/max_ms）；
/// next_deadline 为 engine.nextDeadline()（单调 ns 缓存字段，null=无挂起定时器）；
/// now_ns 为当前单调时钟。返回 min(backoff_ns, next_deadline -| now_ns)：
/// - 无定时器（null）→ 保持 backoff（保守，不延长睡眠，空闲 CPU 行为不变）；
/// - 定时器已到期（deadline<=now）→ 0（调用方据此跳过 futex 立即重驱动）；
/// - 定时器在未来 → 睡到到期为止（精确触发 RTO/TLP/persist，不睡过 deadline）。
///
/// 安全：engine.deadline 由本 shard worker 在 advance（持协议锁）时唯一更新；
/// 睡前无锁读与既有 shardProtocolWorkPending 探针同 precedent。生产者新定时器
/// 经命令通道→bump wake_seq→futex 提前唤醒→下轮 drive 刷新 deadline；lost-wakeup
/// guard（睡前重查队列）仍由调用方负责，本函数只缩短超时绝不绕过 guard。
pub fn computeDeadlineCappedSleep(backoff_ns: u64, next_deadline: ?u64, now_ns: u64) u64 {
    const deadline = next_deadline orelse return backoff_ns;
    const until = deadline -| now_ns; // 饱和减：deadline<=now → 0，不回绕
    return @min(backoff_ns, until);
}

const testing = std.testing;

test "worker_util: monotonicNowNs returns a plausible nonzero monotonic value" {
    const t0 = monotonicNowNs();
    try testing.expect(t0 > 0);
    const t1 = monotonicNowNs();
    try testing.expect(t1 >= t0);
}

test "worker_util: queueOwnerMayDriveProtocol logic" {
    try testing.expect(queueOwnerMayDriveProtocol(false, false));
    try testing.expect(queueOwnerMayDriveProtocol(true, true));
    try testing.expect(!queueOwnerMayDriveProtocol(true, false));
}

// B4 可控时钟并发测试：computeDeadlineCappedSleep 纯函数覆盖
// 睡前入队/timer 提前/ring 满可写/completion 迟到/低负载首包/公平性。
// 用固定 now_ns 与 deadline 模拟可控时钟，不依赖真实 futex/墙钟。

test "worker_util: B4 timer 提前——deadline 早于 backoff 则睡到到期" {
    const now: u64 = 1_000_000_000; // 1s 单调基准
    const backoff: u64 = 10 * std.time.ns_per_ms; // 长空闲档 10ms
    // RTO/TLP 定时器 2ms 后到期：睡眠须被截到 2ms，不睡过 deadline。
    try testing.expectEqual(@as(u64, 2 * std.time.ns_per_ms), computeDeadlineCappedSleep(backoff, now + 2 * std.time.ns_per_ms, now));
    // 亚毫秒定时器（100us）：精确截断。
    try testing.expectEqual(@as(u64, 100 * std.time.ns_per_us), computeDeadlineCappedSleep(backoff, now + 100 * std.time.ns_per_us, now));
}

test "worker_util: B4 timer 已到期——deadline<=now 返回 0 立即重驱动" {
    const now: u64 = 5_000_000_000;
    const backoff: u64 = 10 * std.time.ns_per_ms;
    // 恰好到期 → 0（调用方 sleep_ns>0 分支跳过 → spinLoopHint → 立即 drive）。
    try testing.expectEqual(@as(u64, 0), computeDeadlineCappedSleep(backoff, now, now));
    // 已过期（deadline<now）→ 饱和减不回绕 → 0。
    try testing.expectEqual(@as(u64, 0), computeDeadlineCappedSleep(backoff, now - 1, now));
    try testing.expectEqual(@as(u64, 0), computeDeadlineCappedSleep(backoff, 0, now));
}

test "worker_util: B4 无定时器/ring 满可写/completion 迟到——null 保持 backoff" {
    const now: u64 = 2_000_000_000;
    // 无挂起定时器（nextDeadline=null）：保持既有退避，不延长睡眠。
    // ring 满可写/completion 迟到属非定时器工作，由 lost-wakeup guard 重查+
    // 生产者 wake_seq 唤醒处理，不依赖 deadline；故 null 时 backoff 原样保留。
    try testing.expectEqual(@as(u64, 100 * std.time.ns_per_us), computeDeadlineCappedSleep(100 * std.time.ns_per_us, null, now));
    try testing.expectEqual(@as(u64, 1 * std.time.ns_per_ms), computeDeadlineCappedSleep(1 * std.time.ns_per_ms, null, now));
    try testing.expectEqual(@as(u64, 10 * std.time.ns_per_ms), computeDeadlineCappedSleep(10 * std.time.ns_per_ms, null, now));
}

test "worker_util: B4 低负载首包——deadline 远于 backoff 则 backoff 封顶" {
    const now: u64 = 3_000_000_000;
    // keepalive 定时器 50ms 后才到期，但短间隙档 backoff=100us：
    // 睡眠仍被 backoff 封顶（保持低负载首包快速响应，不因远 deadline 长睡）。
    try testing.expectEqual(@as(u64, 100 * std.time.ns_per_us), computeDeadlineCappedSleep(100 * std.time.ns_per_us, now + 50 * std.time.ns_per_ms, now));
    // backoff=0（纯忙轮询配置）→ 无论 deadline 均 0。
    try testing.expectEqual(@as(u64, 0), computeDeadlineCappedSleep(0, now + 50 * std.time.ns_per_ms, now));
    try testing.expectEqual(@as(u64, 0), computeDeadlineCappedSleep(0, null, now));
}

test "worker_util: B4 公平性——多 shard 独立 deadline 互不干扰" {
    const now: u64 = 4_000_000_000;
    const backoff: u64 = 10 * std.time.ns_per_ms;
    // shard0 定时器 1ms、shard1 定时器 5ms、shard2 无定时器：
    // 各 shard 独立截断，一个 shard 的远/无 deadline 不影响另一个的近 deadline。
    try testing.expectEqual(@as(u64, 1 * std.time.ns_per_ms), computeDeadlineCappedSleep(backoff, now + 1 * std.time.ns_per_ms, now));
    try testing.expectEqual(@as(u64, 5 * std.time.ns_per_ms), computeDeadlineCappedSleep(backoff, now + 5 * std.time.ns_per_ms, now));
    try testing.expectEqual(@as(u64, backoff), computeDeadlineCappedSleep(backoff, null, now));
}

test "worker_util: B4 单调性——deadline 越近睡眠越短， never 超过 backoff" {
    const now: u64 = 6_000_000_000;
    const backoff: u64 = 10 * std.time.ns_per_ms;
    var prev: u64 = backoff;
    // deadline 从远到近扫描：睡眠时长单调不增，且恒 <= backoff。
    const offsets = [_]u64{ 50 * std.time.ns_per_ms, 10 * std.time.ns_per_ms, 5 * std.time.ns_per_ms, 1 * std.time.ns_per_ms, 100 * std.time.ns_per_us, 0 };
    for (offsets) |off| {
        const s = computeDeadlineCappedSleep(backoff, now + off, now);
        try testing.expect(s <= backoff);
        try testing.expect(s <= prev);
        prev = s;
    }
    try testing.expectEqual(@as(u64, 0), prev);
}
