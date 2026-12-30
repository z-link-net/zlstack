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
/// 每轮热循环（forwardShmTraffic / driveEngineInExecution / waitOn /
/// driveQueueLocalShard）频繁读写的调度与时钟字段。聚合到同一嵌套结构，
/// 使它们落在同一 cache line（原自动布局散布在 ~1.6MB 结构多处，
/// profile 中 drain_state/consecutive_empty 等字段访问占 forward 自采样 ~5%）。
pub const DrainHot = struct {
    // NAPI 状态机字段
    drain_state: DrainState = .active,
    consecutive_empty: u32 = 0,
    consecutive_nonempty: u32 = 0,
    idle_streak: u32 = 0,
    /// clock_gettime 节流缓存（KVM 下每次 ~15µs）。
    last_now_ns: u64 = 0,
    /// 最后收包时刻（纳秒）；500ms 无包才进入阻塞，事件驱动 poll 立即唤醒。
    last_rx_ns: u64 = 0,
    /// 基于时间的清理节流时间戳（纳秒）。
    last_cleanup_ns: u64 = 0,
    /// 上次写入 RuntimeEntry 的 heartbeat 时间戳（本地热字段）。
    /// last_now_ns 每 8 轮才刷新，仅在变化时写 EntrySlot 可省 7/8 冷行写。
    last_heartbeat_written_ns: u64 = 0,
    /// RX ingest 每轮写入的 EWMA 输入（原在 1.6MB worker 结构远端冷字段）。
    last_rx_count: usize = 0,
    last_queue_depth: usize = 0,
};
comptime {
    if (@sizeOf(DrainHot) > 64) @compileError("DrainHot must fit in one cache line");
}

/// §12.65 热配置快照：每轮热循环读取的标量从内嵌大 `Config` 结构
/// （数百字节、按子系统散布在多条 cache line，被逐包读写 churn 逐出后
/// 每轮重新 miss；driveEngineInExecution annotation 中 cfg 字段读取合计
/// ~7% local）镜像到同一条 64B 行。init 写一次、运行期不变——
/// `self.cfg = cfg.*` 唯一赋值点在 AppRuntimeWorker.init（无热重载路径）。
pub const CfgHot = struct {
    batch_size: u32 = 0,
    rx_poll_budget: u32 = 0,
    rx_owner_command_budget: u32 = 0,
    protocol_ingest_budget: u32 = 0,
    engine_event_budget: u32 = 0,
    timer_budget: u32 = 0,
    shm_delivery_budget: u32 = 0,
    tx_submit_budget: u32 = 0,
    reclaim_budget: u32 = 0,
    advance_time_budget_us: u32 = 0,
    ingress_flow_expire_interval_ms: u32 = 0,
    ingress_flow_expire_budget: u32 = 0,
    ingress_flow_idle_ms: u32 = 0,
    completion_poll_interval: u32 = 0,
    tx_flush_poll_interval: u32 = 0,
    zero_copy: bool = true,
    adaptive_batching: bool = true,
};
comptime {
    if (@sizeOf(CfgHot) > 64) @compileError("CfgHot must fit in one cache line");
}

/// 从配置值/指针构建热快照。
pub fn cfgHotFrom(cfg: anytype) CfgHot {
    return .{
        .batch_size = cfg.batch_size,
        .rx_poll_budget = cfg.rx_poll_budget,
        .rx_owner_command_budget = cfg.rx_owner_command_budget,
        .protocol_ingest_budget = cfg.protocol_ingest_budget,
        .engine_event_budget = cfg.engine_event_budget,
        .timer_budget = cfg.timer_budget,
        .shm_delivery_budget = cfg.shm_delivery_budget,
        .tx_submit_budget = cfg.tx_submit_budget,
        .reclaim_budget = cfg.reclaim_budget,
        .advance_time_budget_us = cfg.advance_time_budget_us,
        .ingress_flow_expire_interval_ms = cfg.ingress_flow_expire_interval_ms,
        .ingress_flow_expire_budget = cfg.ingress_flow_expire_budget,
        .ingress_flow_idle_ms = cfg.ingress_flow_idle_ms,
        .completion_poll_interval = cfg.completion_poll_interval,
        .tx_flush_poll_interval = cfg.tx_flush_poll_interval,
        .zero_copy = cfg.zero_copy,
        .adaptive_batching = cfg.adaptive_batching,
    };
}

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
