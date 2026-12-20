//! UDS 调度 / 唤醒标志组。
//!
//! 从 state.zig 拆出（其余全局组）：TX 工作位、TX 派发待处理位、
//! shard 睡眠/唤醒合并位与 UDP ARP 重试期限。函数仍留在 state.zig，
//! 通过本模块读写，避免与 tx_dispatches 等存储形成循环依赖。

const std = @import("std");
const limits = @import("limits.zig");
const MAX_SHARDS = limits.MAX_SHARDS;

pub const ScheduleState = struct {
    /// 全局 TX 工作待处理标志（per-shard）。drainTxTraffic 快速跳过锁+循环。
    /// noteAppTxReady 设置，对应 shard 的 drainTxTraffic 消费后清除。
    tx_work_pending: [MAX_SHARDS]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** MAX_SHARDS,

    udp_arp_retry_deadline: [MAX_SHARDS]std.atomic.Value(u64) = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(std.math.maxInt(u64))} ** MAX_SHARDS,

    /// drainTxTraffic 全局互斥标志已移除：每个 app 的 SHM TX ring 由固定
    /// drain shard 独占消费（app.drain_shard，register_app 时按 app_id 静态
    /// 分配），多 app 时 TX drain 负载按 shard 分布，不再是 shard 0 单点。
    /// TX dispatch 队列有待处理条目标志（per-shard）。
    /// tryEnqueueTxNoWake 设置，drainTargetTxDispatch 排空队列后清除。
    /// forwardShmTraffic 通过此标志跳过 3.58M 次/秒的空调用，消除 373% CPU 浪费。
    /// race 安全性：force_check 每 64 轮兜底，保证漏标不会永久卡住条目。
    tx_dispatch_has_work: [MAX_SHARDS]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** MAX_SHARDS,

    /// 各 shard 的 IO worker 是否正阻塞在 poll 中（空闲退避）。
    /// 由 waitOn 在进入阻塞 poll 前设置、返回后清除。
    /// 跨 shard TX dispatch / app TX 数据到达时，若目标 shard 正在睡眠，
    /// 必须恢复 eventfd_write 唤醒它（busy-poll 模式下可跳过该 syscall）。
    /// seq_cst 保证"设置 sleeping → 重新检查 has_work"与
    /// "store has_work → 检查 sleeping" 之间无丢失唤醒（Dekker 互斥模式）。
    shard_sleeping: [MAX_SHARDS]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** MAX_SHARDS,

    /// 当 Queue Owner 睡眠时合并重复的生产者通知。
    /// worker 在 poll 返回后清除该边沿；tx_work_pending 仍是
    /// 持久工作指示，睡眠转换时的双重检查处理竞态。
    shard_wake_pending: [MAX_SHARDS]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** MAX_SHARDS,
};

/// UDS 调度/唤醒标志唯一状态实例（原 5 个模块级数组收敛为单一结构体）。
pub var flags: ScheduleState = .{};
