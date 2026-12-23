//! UDS 观测计数器（交付 / TX / 重试 / 锁竞争）。
//!
//! 从 state.zig 拆出（其余全局组）。所有字段保持原名称与原子类型，调用方
//! 通过本模块访问；容量常量复用 limits.zig，避免与 state 循环 import。

const std = @import("std");
const limits = @import("limits.zig");
const MAX_SHARDS = limits.MAX_SHARDS;

/// 轻量 Counter（不是 Histogram）：用于验证 dispatchTxEntry 是否一包一 wake
/// target_shard 分布：统计每个 shard 被 dispatch 的次数，验证是否适合 batch wake
/// wake batch 统计：为 batch wake 优化建立基线
/// 平均批量大小 = tx_dispatch_descriptors / tx_flush_dispatched
/// 每个 shard 被 wake 的次数。用于评估不同 RSS/queue/worker 配置下
/// batch wake 的收益空间：如果 wake 集中在少数 shard，合并空间大；
/// 如果分散到多个 shard，每个 shard 仍需独立 wake。
/// SHM RX ring 满时强制回收最旧槽位的次数（防投递死锁）（P0-STALL-FIX）。
/// TX flush 有效批量：每次 drainTxTrafficForApp 实际 dispatch 了多少个 descriptor。
/// 排除空 flush 干扰，只看有数据时的有效批量。
/// 与 tx_dispatch_descriptors 的区别：pop 后可能因 dispatchTxEntry 失败被丢弃，本计数器统计 pop 成功数。
/// FLAG_LENT 直接 UMEM 借出 TX 计数。
/// B5 链路证实：FLAG_UDP 描述符进入 daemon AF_XDP TX dispatch 的入口计数
/// （被调用次数，非结果计数）。与 tx_submit（AF_XDP TX egress 结局）成对，
/// 在 h3tls 纯 QUIC/UDP 负载下证明 QUIC provider→AF_XDP TX 通路已接通。
/// 分布式 drain 验证：每个 shard 实际执行的 drainTxTraffic 采样次数。
/// 多 app 时各 shard 应大致均匀增长；单点（全在 shard 0）表明分布失效。
pub const ObservabilityState = struct {
    tx_fallback_poll_drains: std.atomic.Value(u64) = .init(0),
    terminal_tx_drop: std.atomic.Value(u64) = .init(0),
    delivery_flush_calls: std.atomic.Value(u64) = .init(0),
    delivery_flush_empty: std.atomic.Value(u64) = .init(0),
    delivery_flush_shm_full: std.atomic.Value(u64) = .init(0),
    delivery_flush_efd_retry: std.atomic.Value(u64) = .init(0),
    delivery_retry_expired: std.atomic.Value(u64) = .init(0),
    delivery_flush_ack_full: std.atomic.Value(u64) = .init(0),
    delivery_flush_batch_hist: [11]std.atomic.Value(u64) = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** 11,
    delivery_flush_lock_contended: std.atomic.Value(u64) = .init(0), // rxPushShardDetailed 返回 .lock_contended 次数
    delivery_flush_partial: std.atomic.Value(u64) = .init(0), // 批次 committed_count>0 后遇失败的次数
    delivery_retry_age_max_ns: std.atomic.Value(u64) = .init(0), // retry backlog 最大排队年龄 gauge（ns）
    delivery_flush_ring_items: std.atomic.Value(u64) = .init(0), // 进入交付批次的 item 总数
    delivery_flush_ring_adjacent: std.atomic.Value(u64) = .init(0), // 与前驱同 Sub-Ring 的 item 数（可批量）
    tx_dispatch_descriptors: std.atomic.Value(u64) = .init(0), // tryEnqueueTx 成功次数
    eventfd_write_count: std.atomic.Value(u64) = .init(0), // writeEventFd 调用次数
    delivery_efd_skipped: std.atomic.Value(u64) = .init(0), // Task4: app 未睡眠跳过 write(eventfd)
    queue_full_count: std.atomic.Value(u64) = .init(0), // tryPush 失败（队列满）次数
    tx_dispatch_per_shard: [MAX_SHARDS]std.atomic.Value(u64) = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** MAX_SHARDS,
    tx_flush_calls: std.atomic.Value(u64) = .init(0), // drainTxTrafficForApp 总调用次数
    tx_flush_dispatched: std.atomic.Value(u64) = .init(0), // 产生了至少 1 次 dispatch 的调用次数
    wake_per_shard: [MAX_SHARDS]std.atomic.Value(u64) = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** MAX_SHARDS,
    direct_delivery_attempt: std.atomic.Value(u64) = .init(0), // tryDirectDelivery 调用次数
    direct_delivery_success: std.atomic.Value(u64) = .init(0), // 直接交付成功次数（recv_ready）
    direct_delivery_fallback_ring_full: std.atomic.Value(u64) = .init(0), // SHM RX ring 满回退
    direct_delivery_fallback_dead_efd: std.atomic.Value(u64) = .init(0), // eventfd 失效回退
    control_delivery_connected: std.atomic.Value(u64) = .init(0), // connected 通过 UDS 投递
    control_delivery_send_ready: std.atomic.Value(u64) = .init(0), // send_ready 通过 UDS 投递
    control_delivery_terminal: std.atomic.Value(u64) = .init(0), // terminal 通过 UDS 投递
    delivery_queue_depth_sum: std.atomic.Value(u64) = .init(0),
    shm_ring_force_reclaim: std.atomic.Value(u64) = .init(0),
    delivery_queue_depth_samples: std.atomic.Value(u64) = .init(0),
    delivery_queue_depth_max: std.atomic.Value(u64) = .init(0),
    tx_flush_items: std.atomic.Value(u64) = .init(0),
    tx_flush_lent_ok: std.atomic.Value(u64) = .init(0),
    /// Typed-RX 观测:物理缓冲收养次数与 engine-pool 克隆回退次数。
    rx_adopted_total: std.atomic.Value(u64) = .init(0),
    rx_clone_total: std.atomic.Value(u64) = .init(0),
    tx_flush_lent_failed: std.atomic.Value(u64) = .init(0),
    tx_udp_dispatched: std.atomic.Value(u64) = .init(0),
    g_apps_lock_calls: std.atomic.Value(u64) = .init(0), // lock 调用次数（采样）
    g_apps_lock_wait_ns: std.atomic.Value(u64) = .init(0), // 等待获取锁的累计纳秒（采样）
    g_apps_lock_spin_count: std.atomic.Value(u64) = .init(0), // tryLock 失败次数（竞争指标）
    drain_apps_lock_calls: std.atomic.Value(u64) = .init(0),
    drain_apps_lock_wait_ns: std.atomic.Value(u64) = .init(0),
    drain_tx_total: std.atomic.Value(u64) = .init(0), // drainTxTraffic 总调用次数（采样）
    drain_tx_empty: std.atomic.Value(u64) = .init(0), // 空返回次数（没有 dispatch 任何 descriptor）
    drain_tx_nonempty: std.atomic.Value(u64) = .init(0), // 非空返回次数（至少 dispatch 了 1 个 descriptor）
    drain_tx_per_shard: [MAX_SHARDS]std.atomic.Value(u64) = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** MAX_SHARDS,
    retry_delivery_queue_full: std.atomic.Value(u64) = .init(0), // delivery_queue.push 失败
    retry_delivery_alloc_fail: std.atomic.Value(u64) = .init(0), // makeRecvItem SHM 分配失败
    retry_delivery_no_pending: std.atomic.Value(u64) = .init(0), // 连接无待投递项
    retry_delivery_stale_conn: std.atomic.Value(u64) = .init(0), // app/conn 已消亡或 stopping（总数）
    retry_delivery_ok: std.atomic.Value(u64) = .init(0), // 重试投递成功
    retry_delivery_stale_no_app: std.atomic.Value(u64) = .init(0), // conn_apps[shard][local] == null
    retry_delivery_stale_stopping: std.atomic.Value(u64) = .init(0), // app.stopping
    retry_delivery_stale_retain: std.atomic.Value(u64) = .init(0), // retainProducer 失败
    retry_delivery_stale_efd: std.atomic.Value(u64) = .init(0), // rx_efd == -1
    retry_delivery_stale_removed: std.atomic.Value(u64) = .init(0), // 治理动作：closed+terminal_pending+owner 已释放 → 立即摘除
    route_fallback_count: std.atomic.Value(u64) = .init(0), // route 创建失败时的安全 fallback 计数
    tx_dispatch_wouldblock: std.atomic.Value(u64) = .init(0), // send 返回 WouldBlock
    tx_dispatch_sent_zero: std.atomic.Value(u64) = .init(0), // send 返回 0 字节
    tx_dispatch_partial_send: std.atomic.Value(u64) = .init(0), // send 返回 sent < len
    tx_dispatch_requeue_full: std.atomic.Value(u64) = .init(0), // WouldBlock 后 requeue 也失败
};

/// UDS 观测计数器唯一状态实例（原 61 个模块级原子收敛为单一结构体）。
pub var counters: ObservabilityState = .{};
