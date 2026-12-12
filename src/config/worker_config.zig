//! ZLStack 工作线程拓扑与调度配置
const std = @import("std");

/// 工作线程的 CPU 亲和性模式
pub const AffinityMode = enum {
    /// 无特定亲和性
    none,
    /// 基于流哈希的亲和性（类似 RSS）
    flow_hash,
    /// 每个工作线程固定到自己的本地核心
    core_local,
};

/// 队列到工作线程的映射模式
pub const WorkerMode = enum {
    /// 一对一模式 - 每个队列映射到一个工作线程（原始模式）
    one_to_one,
    /// N:M 模式 - 多个队列映射到多个工作线程（灵活模式）
    many_to_many,
    /// 自适应模式 - 根据负载自动切换
    adaptive,
};

/// 工作线程与拓扑调度配置
pub const WorkerConfig = struct {
    /// 工作线程数量
    workers: u16 = 1,
    /// 处理线程数量（0 表示自动检测或等于队列数）
    processing_workers: u16 = 0,
    /// CPU 亲和性模式
    affinity: AffinityMode = .flow_hash,
    /// 队列映射模式
    worker_mode: WorkerMode = .one_to_one,
    /// 每队列 RX 工作线程数
    rx_workers_per_queue: u16 = 1,
    /// SPSC 环形队列无锁通道使能
    rx_spsc: bool = true,
    /// AppShard 协议处理归属使能
    app_shard_protocol_owner: bool = true,
    /// 逻辑 AppShard 数量
    app_shard_count: u16 = 1,
    /// 类型化 TX 描述符门禁
    typed_tx_descriptor: bool = true,
    /// IO worker 空闲睡眠阈值 (微秒)
    io_idle_block_us: u64 = 1000,
    /// App worker 进入休眠前自旋空转轮数 (0=无工作立即休眠)
    worker_idle_spin_count: u32 = 16,
    /// App worker 一级空闲微休眠时长 (微秒)
    worker_idle_sleep_min_us: u32 = 100,
    /// App worker 二级空闲中度休眠时长 (微秒)
    worker_idle_sleep_med_us: u32 = 1000,
    /// App worker 三级深度休眠时长 (毫秒)
    worker_idle_sleep_max_ms: u32 = 10,
    /// 自适应低负载阈值
    adaptive_low_load_qps: u32 = 10000,
    /// 自适应高负载阈值
    adaptive_high_load_qps: u32 = 50000,
    /// 自适应采样间隔 (毫秒)
    adaptive_sample_interval_ms: u32 = 100,
    /// 压力感知重平衡
    pressure_aware_rebalance: bool = false,
    /// 压力感知生产门禁
    pressure_aware_production_enable: bool = false,
    /// 压力感知健康窗口 (毫秒)
    pressure_aware_health_window_ms: u32 = 1000,
};
