//! NAPI 风格 drain 状态机与处理阶段枚举定义。
const std = @import("std");

/// NAPI 风格 Drain 状态机——用于 processing worker 的 SHM drain 和 epoll_wait 自适应
/// 状态转换：SLEEPING → ACTIVE → BUSY/IDLE → SLEEPING
/// SLEEPING: pending=false, epoll_wait(-1) 真正休眠
/// ACTIVE: 刚被 notify 唤醒，正在 drain 中
/// BUSY: 连续多次非空，忙轮询模式（不 sleep）
/// IDLE: 连续多次为空，短超时 epoll_wait 退避
pub const DrainState = enum(u2) {
    sleeping = 0,
    active = 1,
    busy = 2,
    idle = 3,
};

/// 连续多少次非空后进入 BUSY 模式
pub const BUSY_THRESHOLD: u32 = 2;
/// 连续多少次为空后从 BUSY 降级到 ACTIVE（防止负载结束后永远停在 BUSY 烧 CPU）
pub const BUSY_DEGRADE_THRESHOLD: u32 = 16;
/// 连续多少次为空后进入 IDLE 模式
pub const IDLE_THRESHOLD: u32 = 4;
/// BUSY 模式下每次忙轮询的微秒数
pub const BUSY_POLL_US: u64 = 30;
/// BUSY 模式下最多忙轮询次数 (自适应用户态轮询，消灭内核上下文切换)
pub const BUSY_POLL_ITERATIONS: u32 = 64;

/// Processing Worker 各阶段定义——用于 latency histogram 索引
/// 阶段顺序对应 processShardEngine 内部的执行顺序：
/// dispatch_dequeue → ingest → advance → drain_signals → tx_agg → publish
/// shm_fwd 在 driveProcessingWorker 中独立计时
pub const PWorkerStage = enum(u3) {
    dispatch_dequeue = 0,
    ingest = 1,
    advance = 2,
    drain_signals = 3,
    tx_agg = 4,
    publish = 5,
    shm_fwd = 6,
};
pub const PW_LAT_STAGES = 7;

/// forwardShmTraffic 内部各子操作阶段——用于细分 SHM 数据面延迟
pub const ShmFwdStage = enum(u3) {
    reaped = 0,
    acks = 1,
    retry = 2,
    tx_traffic = 3,
    tx_dispatch = 4,
};
pub const SHM_FWD_STAGES: usize = @typeInfo(ShmFwdStage).@"enum".fields.len;
