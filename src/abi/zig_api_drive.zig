//! zig_api_drive.zig — 事件循环驱动与 wait/waitOn
//
//! 从 zig_api.zig 拆出：drive* 推进函数与 wait/waitOn 轮询入口。
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。

const std = @import("std");
const config_access = @import("../config_access.zig");
const runtime = @import("../runtime/core/init.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const uds_state = @import("../ipc/uds/state.zig");
const txd = @import("../ipc/uds/tx_dispatch.zig");
const sched = @import("../ipc/uds/state_schedule.zig");
const shm_forward = @import("../ipc/uds/shm_forward.zig");
const swallowed = @import("../common/swallowed.zig");
const monotonicNowNs = @import("../common/util.zig").monotonicNowNs;
const v1_api = @import("v1_api.zig");
const processAllCompletions = v1_api.processAllCompletions;
const zig_api_io = @import("zig_api_io.zig");
const flushShardTx = zig_api_io.flushShardTx;
const ConnHandle = u64;

pub fn wait(timeout_ms: i32) !usize {
    const rt = runtime.getOrInit();
    _ = try rt.driveCompletions(timeout_ms);
    var total: usize = 0;
    for (rt.shards) |*shard| {
        total += shard.sessionTable().completionDepth();
    }
    return total;
}

/// 睡眠态阻塞 poll 的 µs 超时（仅 af_xdp）：按深/常规空闲档取
/// io_idle_(deep_)poll_timeout_us，并被毫秒档 effective_timeout 钳制
/// （只会提前唤醒，不会推迟 capUdpArp 定时器语义）。0=禁用，poll 走原毫秒路径。
fn blockingPollTimeoutNs(effective_timeout: i32, deep_idle: bool) u64 {
    const cfg = config_access.get();
    if (cfg.backend != .af_xdp or effective_timeout <= 0) return 0;
    const tier_us: u32 = if (deep_idle) cfg.io_idle_deep_poll_timeout_us else cfg.io_idle_poll_timeout_us;
    if (tier_us == 0) return 0;
    const ns: u64 = @as(u64, tier_us) * std.time.ns_per_us;
    const cap_ns: u64 = @as(u64, @intCast(effective_timeout)) * std.time.ns_per_ms;
    return @min(ns, cap_ns);
}

pub noinline fn waitOn(worker_id: u16, timeout_ms: i32) !usize {
    return waitOnImpl(worker_id, timeout_ms, true);
}

/// 忽略返回值的 IO worker 循环变体：跳过末尾 completionDepth()（SessionTable
/// completion 队列 head/tail 读取在 profile 中占 waitOn ~9% 采样）。
pub noinline fn waitOnNoCompletionDepth(worker_id: u16, timeout_ms: i32) !usize {
    return waitOnImpl(worker_id, timeout_ms, false);
}

fn waitOnImpl(worker_id: u16, timeout_ms: i32, comptime include_completion_depth: bool) !usize {
    // 早期工作线程启动期间可能进入 waitOn；使用 getOrInit() 以避免
    // 在单例运行时可见前的瞬时竞态中中止。
    const rt = runtime.getOrInit();

    if (worker_id >= rt.shards.len) return 0;
    const shard = &rt.shards[worker_id];
    // 单次快照读取运行期配置（config_access 热路径经 installed 原子指针 +
    // cmov；waitOn 内多处重复读取在 profile 中占 ~10% 采样）。
    const cfg_now = config_access.get();

    // 队列本地 Runtime 是活跃的数据面。仅 Queue Owner
    // 驱动其队列的 AF_XDP、协议状态、定时器与 TX。处理
    // 工作线程仍可用于迁移诊断，但不消费
    // 队列环，也不修改协议状态。
    if (rt.topology) |topo| {
        _ = topo;
        if (!shard.is_io_worker) {
            // wait_on_call_count 只用于本分支的 XSK map 健康检查计数；
            // IO worker 热路径不再每轮做该字段的读改写。
            shard.wait_on_call_count +%= 1;
            // P2-opt: Processing worker 回收所有队列的 TX completion。
            // 之前 processing worker 完全空闲（仅 nanosleep），导致 IO worker 独自承担
            // TX completion 回收。高压下 TX completion gap=852K → TX ring 耗尽 → P99=11.8s。
            // 现在 processing worker 通过 CAS-safe processAllCompletionRings 遍历所有队列，
            // offload IO worker 的 completion 回收负载。
            // 注意：不参与 drainTxTraffic（之前尝试导致 QPS 暴跌），仅处理 completion ring。
            // P3-attempt reverted: drainAllReapedTraffic 从 processing worker 调用导致
            // stale_conn=82% 风暴——processing worker 在 conn_apps 安装前弹出 connected 事件，
            // retryConnDelivery 返回 false (stale_conn)，1us sleep 下每秒百万次无效重试，
            // conn_apps_locks 锁竞争导致系统挂死。drainReapedTraffic 必须由拥有连接生命周期的
            // IO worker 调用，确保 accept IPC 完成后再投递事件。
            processAllCompletions();

            // XSK map 健康检查：每 ~5s（每 5000 次 waitOn 调用）检查一次。
            // XSK map 不支持 bpfMapLookupElem（返回 ENOTSUP），因此通过 RX 计数器
            // 流量异常间接判断 XSK 是否失效。仅当 RX 连续 ~30s 无变化时才重新注册。
            // 之前的实现基于 lookup 误判，每 500ms 产生 4 条虚假警告日志并浪费 CPU。
            if (cfg_now.backend == .af_xdp and shard.wait_on_call_count % @max(cfg_now.xsk_health_check_interval_calls, 1) == 0) {
                af_xdp.checkAndRestoreXskMapEntries();
            }

            // P-LEAK-FIX: Processing worker 必须清理自身 shard 上的已关闭连接。
            // mpsc_aggregate 模式下连接在 processing worker（有 protocolEngine）上创建，
            // close_conn IPC 也在 processing worker 上执行 markClosed。
            // 但原代码 processing worker 路径不调用 cleanupClosedConns，
            // 导致 closed 连接堆积在 close_pending_gc 中永不回收。
            // 注意：processing worker 不调用 driveCompletions，因此 last_now_ns 不会被
            // 更新，必须用 monotonicNowNs() 直接获取当前时间。
            {
                const cleanup_now_ns = monotonicNowNs();
                if (cleanup_now_ns -% shard.drain_hot.last_cleanup_ns >= @as(u64, cfg_now.processing_cleanup_interval_ms) * std.time.ns_per_ms) {
                    shard.drain_hot.last_cleanup_ns = cleanup_now_ns;
                    rt.cleanupClosedConns(shard);
                }
            }

            // P6-opt: 从 10ms 降到 1ms，减少 TX completion 积压。
            // 1000 并发压测显示 tx_kick gap=451K（仅 18% completion 被处理），
            // 10ms sleep → 100 cycles/s 不足以处理高压下的 TX completion 回收。
            // 1ms sleep → 1000 cycles/s，CPU 开销仅 ~0.5%（processing worker 无协议处理），
            // 但 completion 回收速度提升 10x，防止 TX ring 耗尽导致的 P99 尾延迟。
            _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = @intCast(@as(u64, cfg_now.processing_idle_sleep_us) * std.time.ns_per_us) }, null);
            return if (include_completion_depth) shard.sessionTable().completionDepth() else 0;
        }

        // P0-CPU-OPT 2026-08-01: IO worker 空闲退避——恢复多源阻塞 poll。
        // 之前回退为纯忙轮询（effective_timeout=0，DPDK 风格），无流量时
        // 4 个 IO worker 各占 99% CPU（总计 ~400% 空转）。
        //
        // 历史教训：旧版自适应机制（idle_streak >= 50 → sleep 1ms）导致
        // 跨 shard IPC 投递延迟 P99>13s，根因是阻塞 poll 只监听 xsk_fd，
        // 睡眠中的 shard 收不到 tx_dispatches 的 ready_efd 唤醒。
        //
        // 本次修复（三件套）：
        // 1. 阻塞 poll 同时监听 xsk_fd + tx_dispatches[shard].ready_efd
        // （见 af_xdp/main.zig poll 的 blocking_extra_fd）。
        // 2. tryEnqueueTxNoWake/flushTxWakes/noteAppTxReady 在目标 shard
        // 睡眠时恢复 eventfd_write（busy 时仍跳过 syscall 零开销）。
        // 3. 睡眠标志用 seq_cst Dekker 互斥模式，无丢失唤醒。
        //
        // 阈值 1000 次迭代 ≈ 1ms @ 1M iter/s：活跃流量（含低速率压测）
        // 每次收包都会重置 idle_streak，不会误入睡眠；真正空闲时 1ms 内
        // 进入阻塞，包到达立即唤醒（poll 在 xsk_fd 上返回），零延迟惩罚。
        //
        // P0-CPU-OPT 2026-08-01b: 空闲深度分级。
        // 实测阻塞 poll 周期 = 2 次上下文切换 + hrtimer，~1ms 超时下
        // 每线程 ~1000 poll/s 消耗 ~8% CPU（4 线程合计 ~32%）。
        // 持续空闲（streak >= 5000，约 5s）后把超时拉长到 5ms，
        // poll 频率降至 ~200/s，空闲 CPU 进一步降至 ~2%/线程。
        // 所有关键唤醒（XDP RX / 跨 shard efd / app TX efd）都是事件驱动，
        // 不受超时长度影响；5ms 仅影响非事件工作粒度（TCP 定时器、
        // retry、cleanup 均在其自身节流内，无正确性问题）。
        //
        // P0-CPU-OPT 2026-08-01c: 阈值权衡（并发瓶颈调查结论）。
        // A/B 实验（禁阻塞）显示中等负载（5000 rps，包间隔 ~1.6ms）下
        // 原阈值 1000（~1ms）导致频繁误阻塞，吞吐 4987→5973（-15%）。
        // 阈值 5000（~5ms @1M iter/s 忙轮询，或 ~0.4s @14K 轮/s）：
        // 中等负载（1250 请求/s/shard，每 ~11 轮 1 包）streak 远低于
        // 5000 → 永不阻塞，吞吐无损；
        // 极低负载（<280 请求/s/shard）进入阻塞，但此时吞吐需求低，
        // 延迟由事件驱动唤醒保证（xsk_fd + ready_efd 双源 poll）。
        // 空闲时 5000 次空迭代（~0.4s）后进入阻塞，CPU 400%→~16%。
        //
        // P0-FIX 2026-08-01d: 改为时间判定。旧 streak 基于轮次计数，忙轮询
        // 频率随负载变化（14K~1M 轮/s），中等负载（每 ~13 轮 1 包）下 streak
        // 峰值低不会阻塞，但负载不均/瞬时包间隙大时 streak 仍可冲过阈值 →
        // 周期性深度阻塞（gdb 实证 IO worker 压测中 poll(5ms)，P99 164→488ms、
        // 吞吐 5204→4489）。时间判定无频率依赖：500ms 无包才阻塞。
        const idle_since_ns = shard.drain_hot.last_now_ns -% shard.drain_hot.last_rx_ns;
        const idle_block_us = cfg_now.io_idle_block_us;
        const idle_block_ns: u64 = if (idle_block_us == 0) std.math.maxInt(u64) else @as(u64, idle_block_us) * std.time.ns_per_us;
        const idle_deep_ns: u64 = @as(u64, cfg_now.io_idle_deep_block_ms) * std.time.ns_per_ms;
        const idle_block_timeout: i32 = if (idle_since_ns >= idle_deep_ns)
            @intCast(cfg_now.io_idle_deep_poll_timeout_s)
        else
            @intCast(cfg_now.io_idle_poll_timeout_s);
        var effective_timeout: i32 = if (timeout_ms > 0) timeout_ms else (if (idle_since_ns >= idle_block_ns) idle_block_timeout else 0);
        const shard_idx_u = shard.shard_idx;
        // STAGE3:timeout<=0(忙轮询常态)时 cap 恒返回入参,跳过取钟。
        if (effective_timeout > 0) {
            effective_timeout = uds_state.capUdpArpPollTimeout(shard_idx_u, effective_timeout, monotonicNowNs());
        }
        if (cfg_now.backend != .af_xdp and effective_timeout > @as(i32, @intCast(cfg_now.io_idle_deep_poll_timeout_s))) effective_timeout = @intCast(cfg_now.io_idle_deep_poll_timeout_s);
        if (effective_timeout > 0) {
            uds_state.setShardSleeping(shard_idx_u, true);
            // 双检：发布睡眠标志后重新检查工作标志，防止 producer 在
            // busy→sleep 切换窗口内丢失唤醒（见 state.zig shard_sleeping）。
            // 覆盖跨 shard TX dispatch（全部 shard）与 app SHM TX
            // （按 app.drain_shard 分布，每个 shard 检查自己的标志）。
            const app_pending = if (shard_idx_u < uds_state.MAX_SHARDS)
                uds_state.prepareDrainShardSleep(shard_idx_u)
            else
                false;
            if (sched.flags.hot[shard_idx_u].tx_dispatch_has_work.load(.seq_cst) or
                sched.flags.hot[shard_idx_u].tx_work_pending.load(.seq_cst) or
                shard.app_lent_mailbox.depth() != 0 or app_pending)
            {
                uds_state.setShardSleeping(shard_idx_u, false);
                if (shard_idx_u < uds_state.MAX_SHARDS) uds_state.clearDrainShardSleep(shard_idx_u);
                effective_timeout = 0;
            }
        }
        // 阻塞 poll 的附加监听 fd：跨 shard TX dispatch ready_efd + app tx_efd 直连。
        // P0-WAKE-DIRECT: tx_efd 直连消灭 app→UDS worker→noteAppTxReady→
        // wakeSleepingShard→ready_efd 的多跳唤醒链，IO worker poll 直接感知
        // app 的 TX eventfd 写入。
        if (cfg_now.backend == .af_xdp and effective_timeout > 0) {
            if (shard_idx_u < uds_state.MAX_SHARDS) {
                af_xdp.setBlockingExtraFd(txd.tables.tx_dispatches[shard_idx_u].ready_efd);
                af_xdp.setBlockingTxEfd(uds_state.getShardAppTxEfd(shard_idx_u));
            }
            af_xdp.setBlockingPollTimeoutNs(blockingPollTimeoutNs(effective_timeout, idle_since_ns >= idle_deep_ns));
        }
        const work = rt.driveQueueLocalShard(worker_id, effective_timeout) catch |err| {
            if (effective_timeout > 0) {
                if (cfg_now.backend == .af_xdp) {
                    af_xdp.setBlockingExtraFd(-1);
                    af_xdp.setBlockingTxEfd(-1);
                    af_xdp.setBlockingPollTimeoutNs(0);
                }
                uds_state.setShardSleeping(shard_idx_u, false);
                if (shard_idx_u < uds_state.MAX_SHARDS) uds_state.clearDrainShardSleep(shard_idx_u);
            }
            return err;
        };
        if (effective_timeout > 0) {
            if (cfg_now.backend == .af_xdp) {
                af_xdp.setBlockingExtraFd(-1);
                af_xdp.setBlockingTxEfd(-1);
                af_xdp.setBlockingPollTimeoutNs(0);
            }
            uds_state.setShardSleeping(shard_idx_u, false);
            if (shard_idx_u < uds_state.MAX_SHARDS) uds_state.clearDrainShardSleep(shard_idx_u);
        }
        // P0-WAKE-DIRECT: tx_efd 直连唤醒后设置 tx_work_pending，
        // 使后续 drain 逻辑立即识别 TX 工作到达。
        if (af_xdp.consumeBlockingTxEfdFired()) {
            if (shard_idx_u < uds_state.MAX_SHARDS) {
                sched.flags.hot[shard_idx_u].tx_work_pending.store(true, .release);
            }
        }

        if (work > 0) {
            shard.drain_hot.idle_streak = 0;
            // 恢复 drain_state=.active 推进：让 forwardShmTraffic 能从 .active
            // 推进到 .busy（需 consecutive_nonempty >= BUSY_THRESHOLD=4）。
            // .busy 状态触发 BUSY poll 机制（shm_forward.zig），是高性能的关键。
            // 之前移除 drain_state=.active 导致 drain_state 停在 .idle，BUSY poll
            // 不触发，QPS 从 7602 降到 3752。
            //
            // 空闲 CPU 优化不在这里做 —— 由 .idle 状态的无连接 sleep 处理
            // （有连接时 spinLoopHint，无连接时多级 sleep）。
            shard.drain_hot.drain_state = .active;
            shard.drain_hot.consecutive_empty = 0;
            shard.drain_hot.consecutive_nonempty = 0;
        } else {
            // P0-FIX 2026-08-01: streak 只由 driveEngine 的 RX 判定管理
            // （ingestBackendRx 的 n_rx>0 → streak=0，无包 → +1）。
            // 旧代码这里再 +1 且用 work（completion 深度）判定——当
            // processing worker 抢先消费 completion 时 work==0 但实际
            // 有包被处理，导致 streak 虚增 → 中等负载（1100 请求/s/shard）
            // 每 ~350ms 误入一次阻塞 → 周期性延迟抖动（P99 380ms）+
            // 吞吐损失（5204→4489）。driveEngine 的 n_rx 判定是收包事实，
            // 不会误判。
            // 空闲退避阻塞 poll 已完成等待（work==0 且已 sleep 1ms），
            // 无需再 spinLoopHint。仅 busy-poll 模式（timeout=0）需要
            // 忙等自旋以保持亚毫秒延迟。
            // P2-PERF: 本机每核单线程(无 SMT 兄弟)，busy-poll 轮次间隙的
            // spinLoopHint(PAUSE) 在 profile 中占 waitOn 明显采样；空转即可。
            // (drain_state 仍由 driveEngine / forwardShmTraffic 维护与读取)
        }
        // 清理已在 driveQueueLocalShard 内每轮执行（cleanupClosedConns），
        // 此处不再重复做基于 last_now_ns/last_cleanup_ns 的 5ms 节流检查
        // （每轮两次远端字段 load 在 profile 中占 waitOn ~8.8% 采样）。
        return if (include_completion_depth) shard.sessionTable().completionDepth() else 0;
    }

    // one_to_one Reactor 模式：每个 Worker 拥有自己的 Engine
    if (shard.is_io_worker) {
        var effective_timeout = if (timeout_ms > 0)
            uds_state.capUdpArpPollTimeout(shard.shard_idx, timeout_ms, monotonicNowNs())
        else
            timeout_ms;
        // 新入队的截止时间也必须唤醒请求无限
        // 等待的调用方，包括没有额外唤醒 fd 的后端。
        if (effective_timeout < 0) effective_timeout = @intCast(cfg_now.io_idle_deep_poll_timeout_s);
        // 没有 AF_XDP 额外 fd 的后端在阻塞时仍须重新检查
        // 新插入的截止时间。
        if (cfg_now.backend != .af_xdp and effective_timeout > @as(i32, @intCast(cfg_now.io_idle_deep_poll_timeout_s))) effective_timeout = @intCast(cfg_now.io_idle_deep_poll_timeout_s);
        if (effective_timeout > 0) {
            uds_state.setShardSleeping(shard.shard_idx, true);
            const app_pending = if (shard.shard_idx < uds_state.MAX_SHARDS)
                uds_state.prepareDrainShardSleep(shard.shard_idx)
            else
                false;
            if (shard.shard_idx < uds_state.MAX_SHARDS and
                (app_pending or sched.flags.hot[shard.shard_idx].tx_work_pending.load(.seq_cst) or sched.flags.hot[shard.shard_idx].tx_dispatch_has_work.load(.seq_cst)))
            {
                uds_state.setShardSleeping(shard.shard_idx, false);
                uds_state.clearDrainShardSleep(shard.shard_idx);
                effective_timeout = 0;
            }
        }
        if (cfg_now.backend == .af_xdp and effective_timeout > 0) {
            const shard_idx_u = shard.shard_idx;
            if (shard_idx_u < uds_state.MAX_SHARDS) {
                af_xdp.setBlockingExtraFd(txd.tables.tx_dispatches[shard_idx_u].ready_efd);
            }
            const deep_idle = effective_timeout >= @as(i32, @intCast(cfg_now.io_idle_deep_poll_timeout_s));
            af_xdp.setBlockingPollTimeoutNs(blockingPollTimeoutNs(effective_timeout, deep_idle));
        }
        _ = shard.driveCompletions(&rt.backend, effective_timeout) catch |err| {
            if (cfg_now.backend == .af_xdp and effective_timeout > 0) {
                af_xdp.setBlockingExtraFd(-1);
                af_xdp.setBlockingPollTimeoutNs(0);
            }
            if (effective_timeout > 0) {
                uds_state.setShardSleeping(shard.shard_idx, false);
                if (shard.shard_idx < uds_state.MAX_SHARDS) uds_state.clearDrainShardSleep(shard.shard_idx);
            }
            return err;
        };
        if (cfg_now.backend == .af_xdp and effective_timeout > 0) {
            af_xdp.setBlockingExtraFd(-1);
            af_xdp.setBlockingPollTimeoutNs(0);
        }
        if (effective_timeout > 0) {
            uds_state.setShardSleeping(shard.shard_idx, false);
            if (shard.shard_idx < uds_state.MAX_SHARDS) uds_state.clearDrainShardSleep(shard.shard_idx);
        }
    } else {
        if (timeout_ms > 0) {
            _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = @as(i64, timeout_ms) * 1_000_000 }, null);
        }
    }
    _ = shm_forward.forwardShmTraffic(@intCast(shard.shard_idx), cfg_now);
    // STAGE3:advance 与 cleanup 共用一次取钟(原每轮两次 vdso 调用)。
    const tail_now_ns = monotonicNowNs();
    if (shard.protocolEngine()) |engine| {
        shard.runtime_context.advance(tail_now_ns) catch {
            swallowed.note(.abi_best_effort);
        };
        flushShardTx(rt, engine);
    }
    {
        const cleanup_now_ns = tail_now_ns;
        if (cleanup_now_ns -% shard.drain_hot.last_cleanup_ns >= @as(u64, cfg_now.io_cleanup_interval_ms) * std.time.ns_per_ms) {
            shard.drain_hot.last_cleanup_ns = cleanup_now_ns;
            rt.cleanupClosedConns(shard);
        }
    }
    return if (include_completion_depth) shard.sessionTable().completionDepth() else 0;
}

///// 驱动事件循环一次，返回可用事件数
pub fn driveOnce() !usize {
    return driveOnceTimeout(0);
}

/// 内部辅助：带 timeout 的 drive_once（Phase 5 poll API 使用）
/// timeout_ms < 0 表示阻塞；0 表示非阻塞；> 0 表示最长等待毫秒数
pub fn driveOnceTimeout(timeout_ms: i32) !usize {
    const rt = runtime.get();
    if (timeout_ms < 0) {
        // 阻塞模式：直接调 driveOnce（无 timeout 概念）
        _ = try rt.driveOnce();
    } else {
        _ = try rt.driveCompletions(timeout_ms);
    }
    var total: usize = 0;
    for (rt.shards) |*shard| {
        total += shard.sessionTable().completionDepth();
    }
    return total;
}

/// 轻量驱动：引擎推进 + 发布事件（跳过 poll 系统调用）
/// 适用于忙时循环，确保引擎产生的事件能及时被 reap() 收割
pub fn driveAndPublish() !usize {
    const rt = runtime.get();
    _ = try rt.driveAndPublish();
    var total: usize = 0;
    for (rt.shards) |*shard| {
        total += shard.sessionTable().completionDepth();
    }
    return total;
}

pub fn driveAndPublishOn(worker_id: u16) !usize {
    const rt = runtime.get();
    if (worker_id >= rt.shards.len) return 0;
    _ = try rt.driveAndPublishOn(worker_id);
    return rt.shards[worker_id].sessionTable().completionDepth();
}

pub fn driveAt(now_ns: u64) !usize {
    const rt = runtime.get();
    _ = try rt.driveAt(now_ns);
    var total: usize = 0;
    for (rt.shards) |*shard| {
        total += shard.sessionTable().completionDepth();
    }
    return total;
}

/// 驱动与连接句柄关联的 Queue Owner。
/// 这对真实 AF_XDP 是必需的，其后端上下文是队列本地的。
pub fn driveAtOn(conn_id: ConnHandle, now_ns: u64) !usize {
    const rt = runtime.get();
    const shard = rt.shardForConn(conn_id) orelse return error.BadFd;
    return rt.driveAtOnQueue(shard.queue_id, now_ns);
}
