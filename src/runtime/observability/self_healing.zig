//! 看门狗触发的低风险主动自愈引擎。
const std = @import("std");
const runtime = @import("../core/runtime.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const uds_state_mod = @import("../../ipc/uds/state.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");

// P1-SELF-HEAL 2026-09-08 (Task5): 自愈安全熔断状态。
// 单周期（1s stats callback）内同一队列最多自愈 HEAL_CYCLE_FUSE 次，
// 防止停滞时自愈动作放大为忙循环风暴；周期推进会自动重置。
const HEAL_CYCLE_FUSE: u8 = 3;
const HEAL_WINDOW_NS: u64 = 1_000_000_000; // 1s 周期
var g_heal_count: u8 = 0;
var g_heal_window_start_ns: u64 = 0;
var g_heal_actions = std.atomic.Value(u64).init(0);

/// 看门狗主动自愈引擎（P1-SELF-HEAL 2026-09-08 (Task5)）。
/// 检测到前向进展丢失后按 StallCause 选择低风险、线程安全的
/// 恢复动作（从观测线程调用，不触碰 IO worker 的 thread-local ctx）：
/// - rx_fill_starved: 触发全队列 completion 处理（CAS-safe，回收 chunk
/// 回 UMEM free 池，RX 热路径据此补填 Fill Ring）
/// - tx_kick_stalled: 重新激活 TX：wakeAllTxDispatch + completion 回收
/// - worker_lost_wakeup: wakeAllTxDispatch 全量唤醒睡眠 drain shard
/// - softirq_starved: 仅 sched_yield() 出让 CPU，等待内核 NAPI 恢复
/// 数据面仍为纯 run-to-completion，本函数不做任何异步调度/堆分配（恪守
/// data_plane_no_future）。
pub fn triggerSelfHealing(cause: pipeline_counters.StallCause) void {
    const now_ns = runtime.monotonicNowNs();
    if (g_heal_window_start_ns == 0 or
        now_ns - g_heal_window_start_ns >= HEAL_WINDOW_NS)
    {
        g_heal_window_start_ns = now_ns;
        g_heal_count = 0;
    }
    if (g_heal_count >= HEAL_CYCLE_FUSE) {
        std.log.warn("SELF_HEAL fused: cause={any} actions_this_cycle={d} (≥{d})", .{ cause, g_heal_count, HEAL_CYCLE_FUSE });
        return;
    }
    g_heal_count += 1;

    switch (cause) {
        .rx_fill_starved => {
            // 完成环回收可把 TX 已释放的 chunk 送回 UMEM free 池；RX 热路径
            // 检测到 Fill Ring 水位低时自动从 reserve 补填。CAS-safe。
            af_xdp_backend.af_xdp.processAllCompletionRings();
            std.log.err("SELF_HEAL rx_fill_starved: forced completion ring recycle", .{});
        },
        .tx_kick_stalled => {
            uds_state_mod.wakeAllTxDispatch();
            af_xdp_backend.af_xdp.processAllCompletionRings();
            std.log.err("SELF_HEAL tx_kick_stalled: wakeAllTxDispatch + completion recycle", .{});
        },
        .worker_lost_wakeup => {
            uds_state_mod.wakeAllTxDispatch();
            std.log.err("SELF_HEAL worker_lost_wakeup: wakeAllTxDispatch", .{});
        },
        .softirq_starved => {
            _ = std.os.linux.sched_yield();
            std.log.err("SELF_HEAL softirq_starved: sched_yield", .{});
        },
        .unknown => {},
    }
    _ = g_heal_actions.fetchAdd(1, .monotonic);
}
