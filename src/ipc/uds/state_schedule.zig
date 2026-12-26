//! UDS 调度 / 唤醒标志组。
//!
//! 从 state.zig 拆出（其余全局组）：TX 工作位、TX 派发待处理位、
//! shard 睡眠/唤醒合并位与 UDP ARP 重试期限。函数仍留在 state.zig，
//! 通过本模块读写，避免与 tx_dispatches 等存储形成循环依赖。

const std = @import("std");
const limits = @import("limits.zig");
const MAX_SHARDS = limits.MAX_SHARDS;
const PaddedAtomic = @import("../../common/cache_line_atomic.zig").PaddedAtomic;
const PaddedBool = PaddedAtomic(bool, false);

/// 每 shard 热调度标志合并到同一 64B cache line：
/// forwardShmTraffic + drainTxTraffic 每轮都会读 tx_work_pending /
/// tx_dispatch_has_work / udp_arp_retry_deadline，retry_work_pending
/// 原在 retry_wake 单独一行；原 4 条跨核行访问/轮合并为 1 条。
/// 字段顺序固定为 64B（comptime 校验），数组元素按 64B 步长隔离 shard。
pub const ShardScheduleHot = struct {
    /// 全局 TX 工作待处理标志（per-shard）。drainTxTraffic 快速跳过锁+循环。
    /// noteAppTxReady 设置，对应 shard 的 drainTxTraffic 消费后清除。
    tx_work_pending: std.atomic.Value(bool) = .init(false),
    /// TX dispatch 队列有待处理条目标志（per-shard）。
    /// tryEnqueueTxNoWake 设置，drainTargetTxDispatch 排空队列后清除。
    /// forwardShmTraffic 通过此标志跳过空调用；force_check 兜底防漏标。
    tx_dispatch_has_work: std.atomic.Value(bool) = .init(false),
    /// UDS 重试有待处理工作（原 retry_wake.shared.retry_work_pending）。
    retry_work_pending: std.atomic.Value(bool) = .init(false),
    /// 连接所属 shard 有待处理的 delivery ACK。
    /// 生产者 tryEnqueueDeliveryAck 置位；消费者 swap 取走并排空。
    delivery_ack_pending: std.atomic.Value(bool) = .init(false),
    /// UDP ARP 重试 deadline（maxInt=未设置）。
    udp_arp_retry_deadline: std.atomic.Value(u64) = .init(std.math.maxInt(u64)),
    _pad: [52]u8 = undefined,
};

comptime {
    if (@sizeOf(ShardScheduleHot) != 64) @compileError("ShardScheduleHot must be exactly 64 bytes");
    if (@offsetOf(ShardScheduleHot, "tx_work_pending") >= 64 or
        @offsetOf(ShardScheduleHot, "tx_dispatch_has_work") >= 64 or
        @offsetOf(ShardScheduleHot, "retry_work_pending") >= 64 or
        @offsetOf(ShardScheduleHot, "delivery_ack_pending") >= 64 or
        @offsetOf(ShardScheduleHot, "udp_arp_retry_deadline") >= 64)
        @compileError("ShardScheduleHot fields must share one cache line");
}

/// 每 shard TX drain 采样节拍（原 tx_drain.zig 顶层 threadlocal）。
/// 仅对应 shard 的 owner 线程读写，无需原子；按 64B 隔离避免多 shard false sharing。
pub const DrainTick = struct {
    value: u32 = 0,
    _pad: [60]u8 = undefined,
};

pub const ScheduleState = struct {
    /// 每 shard 热调度标志（独立 64B 行，请通过单行一次性读取）。
    hot: [MAX_SHARDS]ShardScheduleHot align(64) = [_]ShardScheduleHot{.{}} ** MAX_SHARDS,

    /// 每 shard TX drain 采样节拍（force_scan / poll_pending / 采样门控共用）。
    drain_tick: [MAX_SHARDS]DrainTick align(64) = [_]DrainTick{.{}} ** MAX_SHARDS,

    /// 各 shard 的 IO worker 是否正阻塞在 poll 中（空闲退避）。
    /// 由 waitOn 在进入阻塞 poll 前设置、返回后清除。
    /// 跨 shard TX dispatch / app TX 数据到达时，若目标 shard 正在睡眠，
    /// 必须恢复 eventfd_write 唤醒它（busy-poll 模式下可跳过该 syscall）。
    /// seq_cst 保证"设置 sleeping → 重新检查 has_work"与
    /// "store has_work → 检查 sleeping" 之间无丢失唤醒（Dekker 互斥模式）。
    shard_sleeping: [MAX_SHARDS]PaddedBool = [_]PaddedBool{.{}} ** MAX_SHARDS,

    /// 当 Queue Owner 睡眠时合并重复的生产者通知。
    /// worker 在 poll 返回后清除该边沿；tx_work_pending 仍是
    /// 持久工作指示，睡眠转换时的双重检查处理竞态。
    shard_wake_pending: [MAX_SHARDS]PaddedBool = [_]PaddedBool{.{}} ** MAX_SHARDS,
};

/// UDS 调度/唤醒标志唯一状态实例（原 5 个模块级数组收敛为单一结构体）。
pub var flags: ScheduleState = .{};
