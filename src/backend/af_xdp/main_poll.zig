//! AF_XDP poll 主循环与空闲唤醒安全网（从 af_xdp/main.zig 拆分）
//! 包含 poll() 主体、阻塞 poll 辅助、XDP socket 统计诊断与 Fill Ring 应急补货。
//! 该模块通过受控循环 import 访问 main.zig 的共享全局状态（current_ctx / real_contexts /
//! loopback / init_ok / ensureLazyInit / processCompletionRing / ensureMapRegistered）。
const std = @import("std");
const config_access = @import("../../config_access.zig");
const counters = @import("counters.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const tx_path = @import("tx_path.zig");
const types_mod = @import("types.zig");
const umem = @import("umem.zig");
const debug = @import("debug.zig");
const sim = @import("sim.zig");

const main = @import("main.zig");

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

const zero_wakeup_buf = [_]u8{0};

inline fn periodicPollTick(poll_count: u64, interval: u32) bool {
    if (interval == 0) return false;
    const interval_u64 = @as(u64, interval);
    if ((interval_u64 & (interval_u64 - 1)) == 0) {
        return (poll_count & (interval_u64 - 1)) == 0;
    }
    return poll_count % interval_u64 == 0;
}

const XDP_STATISTICS = 7;
pub const xdp_statistics = extern struct {
    rx_dropped: u64,
    rx_invalid_descs: u64,
    tx_invalid_descs: u64,
    rx_ring_full: u64,
    rx_fill_ring_empty_descs: u64,
    tx_ring_empty_descs: u64,
};

pub fn getGlobalRxDrops() u64 {
    if (config_access.get().af_xdp_sim) {
        return sim.sim_rx_dropped.load(.acquire);
    }
    if (!main.init_ok) return 0;
    var total: u64 = 0;
    for (main.real_contexts) |*ctx| {
        if (ctx.xsk_fd) |fd| {
            var stats_val: xdp_statistics = undefined;
            var optlen: std.os.linux.socklen_t = @sizeOf(xdp_statistics);
            const rc = std.os.linux.getsockopt(fd, std.os.linux.SOL.XDP, XDP_STATISTICS, @ptrCast(&stats_val), &optlen);
            if (std.os.linux.errno(rc) == .SUCCESS) {
                total += stats_val.rx_dropped;
            }
        }
    }
    return total;
}

fn doSysPoll(pfd: *std.posix.pollfd, timeout: i32) usize {
    counters.incPollSysCalls();
    return std.os.linux.poll(@ptrCast(pfd), 1, timeout);
}

fn doSysPollMulti(pfds: []std.posix.pollfd, timeout: i32) usize {
    counters.incPollSysCalls();
    return std.os.linux.poll(pfds.ptr, pfds.len, timeout);
}

fn doSysPollNs(pfds: []std.posix.pollfd, timeout_ns: u64) usize {
    counters.incPollSysCalls();
    var ts = std.os.linux.timespec{
        .sec = @intCast(timeout_ns / std.time.ns_per_s),
        .nsec = @intCast(timeout_ns % std.time.ns_per_s),
    };
    return std.os.linux.syscall5(
        std.os.linux.SYS.ppoll,
        @intFromPtr(pfds.ptr),
        pfds.len,
        @intFromPtr(&ts),
        0,
        @sizeOf(std.os.linux.sigset_t),
    );
}

/// IO worker 线程局部轮询状态（原 5 个分散 threadlocal 合并为单实例，守顶层变量棘轮）。
/// 每个 IO worker 线程各自持有，无需跨线程同步。
const PollTls = struct {
    /// STAGE3 共享的 RX 静默连续轮计数：yield 退避、NAPI 快速路径与节流统一
    /// 使用同一活跃度信号（单轮 ring 空不代表静默——包被即时消费）。
    rx_quiet_streak: u32 = 0,
    /// 阻塞 poll 时的附加监听 fd（跨 shard TX dispatch ready_efd）。
    /// 由 waitOn（IO worker 空闲退避）在调用 driveCompletions 前设置。
    blocking_extra_fd: i32 = -1,
    /// 阻塞 poll 时的 app TX eventfd 直连监听。
    /// 消灭 app→UDS worker→noteAppTxReady→wakeSleepingShard→ready_efd 的多跳
    /// 唤醒链：IO worker 直接 poll app 的 tx_efd，eventfd write 后立即返回。
    blocking_tx_efd: i32 = -1,
    /// 标记本次 poll 是否因 tx_efd 触发（供调用方设置 tx_work_pending）。
    blocking_tx_efd_fired: bool = false,
    /// 睡眠态阻塞 poll 的 µs 粒度超时（0=回退 poll() 毫秒超时）。
    /// 实测（ixgbe zero-copy 内核路径）：包进入 RX ring 时 poll(xsk_fd) 几乎
    /// 不早返回，睡眠唤醒实际靠超时——1ms/5ms 超时直接给低中载首包加
    /// ~0.5-5ms 延迟（strace 实证 c1 场景 poll 大量 =0 Timeout）。waitOn 按
    /// io_idle_(deep_)poll_timeout_us 分档下发，用 ppoll 把唤醒延迟压到 µs 级；
    /// eventfd/ready_efd 事件唤醒不受影响，timeout 上限仍被毫秒档钳制。
    blocking_poll_timeout_ns: u64 = 0,
};
threadlocal var poll_tls: PollTls = .{};

pub fn setBlockingExtraFd(fd: i32) void {
    poll_tls.blocking_extra_fd = fd;
}

pub fn setBlockingTxEfd(fd: i32) void {
    poll_tls.blocking_tx_efd = fd;
}

/// 读取并清除 tx_efd 触发标记。返回 true 表示本次阻塞 poll 因 app
/// TX eventfd 写入而唤醒，调用方应设置 tx_work_pending。
pub fn consumeBlockingTxEfdFired() bool {
    const fired = poll_tls.blocking_tx_efd_fired;
    poll_tls.blocking_tx_efd_fired = false;
    return fired;
}

pub fn setBlockingPollTimeoutNs(ns: u64) void {
    poll_tls.blocking_poll_timeout_ns = ns;
}

/// 排空 eventfd 计数，避免计数器残留导致下次 poll 立即返回（忙轮询）。
fn drainBlockingEfd(fd: i32) void {
    var count: u64 = undefined;
    while (true) {
        const rc = std.os.linux.read(fd, @ptrCast(&count), @sizeOf(u64));
        const err = std.os.linux.errno(rc);
        if (err == .SUCCESS or err == .AGAIN) return;
        if (err != .INTR) return;
    }
}

/// 周期性 XSK map 注册重试（noinline：ensureMapRegistered 内联展开会带入
/// pathExists 的 384B 栈缓冲与大量冷分支，显著放大 poll 栈帧/序言开销）。
noinline fn periodicEnsureMapRegistered() void {
    main.ensureMapRegistered();
}

/// 模拟模式 poll（冷路径，移出热函数以缩小栈帧/寄存器保存）。
noinline fn pollSimMode(timeout_ms: i32) usize {
    if (main.loopback.available() > 0) return 1;
    if (timeout_ms > 0) {
        var pfd = std.posix.pollfd{
            .fd = main.current_ctx.?.xsk_fd orelse return 0,
            .events = std.posix.POLL.IN,
            .revents = 0,
        };
        const rc = doSysPoll(&pfd, timeout_ms);
        if (rc > 0) counters.incPollWake();
    }
    return if (main.loopback.available() > 0) @as(usize, 1) else @as(usize, 0);
}

/// Client 模式 poll（冷路径：无 AF_XDP socket 时 nanosleep 模拟等待）。
noinline fn pollClientMode(timeout_ms: i32) usize {
    if (timeout_ms > 0) {
        const nsec: isize = @as(isize, @intCast(@as(u64, @intCast(timeout_ms)) * 1_000_000));
        var req = std.os.linux.timespec{ .sec = 0, .nsec = nsec };
        _ = std.os.linux.nanosleep(&req, null);
    }
    return if (main.loopback.available() > 0) @as(usize, 1) else @as(usize, 0);
}

noinline fn failBadStage(stage: debug.InitStage) error{BackendUnavailable} {
    std.log.warn("POLL ERROR: stage != real_ready (stage={})", .{stage});
    return error.BackendUnavailable;
}

noinline fn failOwnerMismatch(queue: u32) error{BackendUnavailable} {
    std.log.err("poll: queue owner mismatch queue={}", .{queue});
    return error.BackendUnavailable;
}

inline fn rxHasData(ctx: *const types_mod.RealCtx) bool {
    if (ctx.rx_ring) |rx| {
        const cons = rx.consumer.*;
        const prod = @atomicLoad(u32, rx.producer, .acquire);
        return cons != prod;
    }
    return false;
}

/// 阻塞等待 RX 事件（含跨 shard ready_efd 与 app tx_efd 直连）。冷路径
/// （timeout_ms > 0）独立成函数，避免 poll 热路径承担 pfds 栈帧与 poll
/// syscall 分支的寄存器压力。
/// P0-WAKE-DIRECT: 新增 tx_efd 直连 poll，消灭 app→UDS worker→
/// noteAppTxReady→wakeSleepingShard→ready_efd 的多跳唤醒链。
noinline fn blockingWaitForRx(ctx: *types_mod.RealCtx, timeout_ms: i32) bool {
    if (rxHasData(ctx)) return true;
    const fd = ctx.xsk_fd orelse return false;
    const extra_fd = poll_tls.blocking_extra_fd;
    const tx_fd = poll_tls.blocking_tx_efd;
    poll_tls.blocking_tx_efd_fired = false;
    var pfds: [3]std.posix.pollfd = undefined;
    var nfds: usize = 1;
    pfds[0] = .{
        .fd = fd,
        .events = std.posix.POLL.IN,
        .revents = 0,
    };
    var extra_idx: usize = 0;
    var tx_idx: usize = 0;
    if (extra_fd != -1) {
        extra_idx = nfds;
        pfds[nfds] = .{
            .fd = extra_fd,
            .events = std.posix.POLL.IN,
            .revents = 0,
        };
        nfds += 1;
    }
    if (tx_fd != -1) {
        tx_idx = nfds;
        pfds[nfds] = .{
            .fd = tx_fd,
            .events = std.posix.POLL.IN,
            .revents = 0,
        };
        nfds += 1;
    }
    const prc = if (poll_tls.blocking_poll_timeout_ns > 0)
        doSysPollNs(pfds[0..nfds], poll_tls.blocking_poll_timeout_ns)
    else
        doSysPollMulti(pfds[0..nfds], timeout_ms);
    if (prc > 0) counters.incPollWake();
    // 跨 shard 唤醒后排空 eventfd 计数器，防止残留导致下一轮 poll 立即返回。
    if (extra_fd != -1 and (pfds[extra_idx].revents & std.posix.POLL.IN) != 0) {
        drainBlockingEfd(extra_fd);
    }
    // app tx_efd 直连唤醒：排空计数并标记，调用方据此设置 tx_work_pending。
    if (tx_fd != -1 and (pfds[tx_idx].revents & std.posix.POLL.IN) != 0) {
        drainBlockingEfd(tx_fd);
        poll_tls.blocking_tx_efd_fired = true;
        return true;
    }
    return rxHasData(ctx);
}

/// 周期性 AF_XDP socket 统计诊断（仅 debug=true 且每 4096 次 poll 触发）。
noinline fn logDebugStats(ctx: *types_mod.RealCtx) void {
    if (ctx.xsk_fd) |fd| {
        var stats_val: xdp_statistics = undefined;
        var optlen: std.os.linux.socklen_t = @sizeOf(xdp_statistics);
        const rc = std.os.linux.getsockopt(fd, std.os.linux.SOL.XDP, XDP_STATISTICS, @ptrCast(&stats_val), &optlen);
        if (std.os.linux.errno(rc) == .SUCCESS) {
            const fill = ctx.fill_ring.?;
            const f_prod = @atomicLoad(u32, fill.producer, .acquire);
            const f_cons = @atomicLoad(u32, fill.consumer, .acquire);
            const fill_lvl = f_prod -% f_cons;
            const rx = ctx.rx_ring.?;
            const r_cons = rx.consumer.*;
            const r_prod = @atomicLoad(u32, rx.producer, .acquire);
            const rx_occ = r_prod -% r_cons;
            const tx = ctx.tx_ring.?;
            const t_prod = @atomicLoad(u32, tx.producer, .acquire);
            const t_cons = @atomicLoad(u32, tx.consumer, .acquire);
            const tx_occ = t_prod -% t_cons;
            // 检测到内核报告的tx_invalid时递增用户态计数器
            if (stats_val.tx_invalid_descs > 0) {
                pipeline_counters.incTxInvalid();
            }

            // Completion ring 占用
            const comp = ctx.comp_ring.?;
            const c_cons = @atomicLoad(u32, comp.consumer, .acquire);
            const c_prod = @atomicLoad(u32, comp.producer, .acquire);
            const cq_occ = c_prod -% c_cons;

            // TX region 使用情况
            const tx_region_total = ctx.tx_region_chunks;
            const tx_alloc_c_local = ctx.tx_alloc_idx;
            const tx_completed_c_local = ctx.tx_completed_idx.load(.monotonic);
            const tx_desc_busy = if (tx_alloc_c_local >= tx_completed_c_local) tx_alloc_c_local - tx_completed_c_local else 0;

            // 更新 tx_region_peak
            if (tx_desc_busy > 0) {
                const prev_peak = ctx.tx_region_peak.load(.monotonic);
                if (tx_desc_busy > prev_peak) {
                    _ = ctx.tx_region_peak.cmpxchgStrong(prev_peak, @intCast(tx_desc_busy), .monotonic, .monotonic);
                }
            }
            const tx_region_peak_val = ctx.tx_region_peak.load(.monotonic);

            // 从 pipeline_counters 读取累计值
            const pc = pipeline_counters.g_pipeline;
            const tx_alloc_c = pc.tx_alloc.load(.monotonic);
            const tx_submit_c = pc.tx_submit.load(.monotonic);
            const cq_completion_c = pc.cq_completion.load(.monotonic);
            const tx_free_c = pc.tx_free.load(.monotonic);
            const tx_invalid_c = pc.tx_invalid.load(.monotonic);
            const tx_ring_full_c = pc.tx_ring_full.load(.monotonic);
            const tx_enqueue_c = pc.tx_enqueue.load(.monotonic);
            // tx_desc_busy_global = submit - completion (在途描述符 = TX region 实际占用)
            const tx_desc_busy_global = if (tx_submit_c >= cq_completion_c) tx_submit_c - cq_completion_c else 0;
            // completion 延迟
            const tx_completion_max_ns = pc.tx_completion_max_ns.load(.monotonic);
            const tx_submit_ts = pc.tx_submit_ts.load(.monotonic);
            const tx_completion_ts = pc.tx_completion_ts.load(.monotonic);
            // 当前 completion lag = now - last_submit_ts（仅当有在途描述符时有意义）
            const comp_lag_us: u64 = if (tx_desc_busy_global > 0 and tx_submit_ts > 0)
                (if (tx_completion_ts > tx_submit_ts) (tx_completion_ts - tx_submit_ts) / std.time.ns_per_us else 0)
            else
                0;
            const comp_max_us = tx_completion_max_ns / std.time.ns_per_us;

            const fill_reserve_peak = ctx.fill_reserve_peak.load(.monotonic);
            std.log.warn("XDP_DIAG|q={}|rx_drop={}|rx_invalid={}|tx_invalid_kern={}|rx_ring_full={}|fill_empty={}|fill_lvl={}|reserve_peak={}|rx_occ={}|tx_occ={}|cq_occ={}|tx_enqueue={}|tx_alloc={}|tx_submit={}|cq_completion={}|tx_region_used={}|tx_region_total={}|tx_region_peak={}|tx_comp_lag_us={}|tx_comp_max_us={}|tx_free={}|tx_invalid_usr={}|tx_ring_full={}", .{
                ctx.queue,                  stats_val.rx_dropped,   stats_val.rx_invalid_descs,
                stats_val.tx_invalid_descs, stats_val.rx_ring_full, stats_val.rx_fill_ring_empty_descs,
                fill_lvl,                   fill_reserve_peak,      rx_occ,
                tx_occ,                     cq_occ,                 tx_enqueue_c,
                tx_alloc_c,                 tx_submit_c,            cq_completion_c,
                tx_desc_busy,               tx_region_total,        tx_region_peak_val,
                comp_lag_us,                comp_max_us,            tx_free_c,
                tx_invalid_c,               tx_ring_full_c,
            });
            // Ring 索引是队列局部的。上面的 pipeline 计数器是进程级的。
            std.log.warn("XDP_TX_QUEUE|q={}|tx_prod={}|tx_cons={}|cq_prod={}|cq_cons={}|region_alloc={}|region_cq={}|invalid_kern={}", .{
                ctx.queue, t_prod, t_cons, c_prod, c_cons, tx_alloc_c_local, tx_completed_c_local, stats_val.tx_invalid_descs,
            });
        }
    }
}

/// Fill Ring 低水位应急补充（每 64 轮 poll 检查一次；热路径只保留门控，
/// 避免每轮读取内核侧 fill.consumer 共享缓存行）。
noinline fn refillFillRingIfLow(ctx: *types_mod.RealCtx) void {
    const fill = ctx.fill_ring orelse return;
    const f_prod = @atomicLoad(u32, fill.producer, .acquire);
    const f_cons = @atomicLoad(u32, fill.consumer, .acquire);
    const fill_level = f_prod -% f_cons;

    if (fill_level < 256) {
        // 尝试从 FreeRing 补充（zero_copy 模式下 FreeRing 有待回收的 UMEM frame）
        // 如果 FreeRing 补充后仍然过低，从 fill_reserve_next 补充未使用的 RX region chunk
        const f2_prod = @atomicLoad(u32, fill.producer, .acquire);
        const f2_cons = @atomicLoad(u32, fill.consumer, .acquire);
        const fill2_level = f2_prod -% f2_cons;
        if (fill2_level < 256) {
            const reserve = ctx.fill_reserve_next;
            const tx_base = ctx.tx_region_base_chunk;
            if (reserve < tx_base) {
                const fill_avail = (fill.mask + 1) -% (f2_prod -% f2_cons);
                if (fill_avail > 0) {
                    const to_refill = @min(fill_avail, tx_base - reserve);
                    var fi: u32 = 0;
                    while (fi < to_refill) : (fi += 1) {
                        const chunk_idx = reserve + fi;
                        const fill_addr = (@as(u64, chunk_idx) * umem.UMEM_CHUNK_SIZE) + umem.getUmemHeadroom();
                        fill.desc[(f2_prod + fi) & fill.mask] = fill_addr;
                    }
                    @atomicStore(u32, fill.producer, f2_prod +% to_refill, .release);
                    ctx.fill_reserve_next += to_refill;
                    const prev_peak = ctx.fill_reserve_peak.load(.monotonic);
                    if (ctx.fill_reserve_next > prev_peak) {
                        _ = ctx.fill_reserve_peak.cmpxchgStrong(prev_peak, ctx.fill_reserve_next, .monotonic, .monotonic);
                    }
                    std.log.warn("poll: Fill Ring emergency replenished {d} chunks from reserve (next={d})", .{ to_refill, ctx.fill_reserve_next });
                }
            }
        }

        // 日志节流：每 1024 次只输出 1 次，避免 7M+ warning 淹没日志
        ctx.fill_low_log_tick +%= 1;
        if (ctx.fill_low_log_tick % 1024 == 0) {
            var rx_info: u32 = 0;
            if (ctx.rx_ring) |rx| {
                const r_cons = rx.consumer.*;
                const r_prod = @atomicLoad(u32, rx.producer, .acquire);
                rx_info = r_prod -% r_cons;
            }
            std.log.warn("poll: Fill Ring low level={}, RX ring occ={}, queue={}", .{
                fill2_level, rx_info, ctx.queue,
            });
        }
    }
}

/// 时间下限节流的 NAPI 救活 kick（候选轮次由配置决定，独立于热路径栈帧）。
noinline fn maybeTimeThrottledKick(ctx: *types_mod.RealCtx) void {
    const now_ns_kick = monotonicNowNs();
    const min_interval_ns = @as(u64, config_access.get().af_xdp_napi_kick_min_interval_us) * std.time.ns_per_us;
    if (now_ns_kick == 0 or now_ns_kick -% ctx.last_napi_kick_ns < min_interval_ns) return;
    ctx.last_napi_kick_ns = now_ns_kick;
    counters.incPollNeedWakeup();
    if (ctx.xsk_fd) |fd| {
        _ = std.os.linux.sendto(fd, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
        // P0-STALL-FIX 2026-08-25: busy-poll 模式也要调用 doSysPoll(0)。
        // sendto() 在 fill ring 满时无效（NEED_WAKEUP flag 未设置），
        // 而 HW RX 环卡住时恰好 fill ring 是满的。doSysPoll(0) 通过
        // poll(xsk_fd, 0) 触发 xsk_poll() -> napi_schedule()，无条件
        // 调度 NAPI，使驱动从 fill ring 移动缓冲到 HW RX 环。
        var pfd = std.posix.pollfd{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 };
        _ = doSysPoll(&pfd, 0);
    }
}

/// 空闲阻塞模式（timeout_ms > 0）的 100ms 周期安全网唤醒。
noinline fn idlePeriodicWakeup(ctx: *types_mod.RealCtx) void {
    const now_ns = monotonicNowNs();
    if (now_ns == 0) return;
    const now_us: u64 = now_ns / std.time.ns_per_us;
    const last_wake = ctx.last_idle_wakeup_us.load(.monotonic);
    const interval_us = @as(u64, config_access.get().af_xdp_idle_wakeup_interval_us);
    if (interval_us == 0) return;
    if (now_us -% last_wake < interval_us) return;
    _ = ctx.last_idle_wakeup_us.store(now_us, .monotonic);
    counters.incPollNeedWakeup();
    if (ctx.xsk_fd) |fd| {
        _ = std.os.linux.sendto(fd, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
        // P0-STALL-FIX: 空闲模式下同时调用 doSysPoll(0)。
        // sendto() 在 fill ring 满时无效（NEED_WAKEUP flag 未设置），
        // doSysPoll(0) 通过 xsk_poll() 无条件触发 napi_schedule()。
        // 空闲模式下调用频率低（100ms 一次），开销可忽略。
        var pfd = std.posix.pollfd{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 };
        _ = doSysPoll(&pfd, 0);
    }
}

pub fn poll(timeout_ms: i32) !usize {
    const stage = debug.init_stage.load(.acquire);
    if (stage != .real_ready) {
        counters.incPollCalls();
        if (stage == .sim_ready) return pollSimMode(timeout_ms);
        if (stage == .unavailable) return pollClientMode(timeout_ms);
        return failBadStage(stage);
    }
    // 稳态热路径：lazy_init_done 仅在 teardown/绑定失败时清零（见 lifecycle.closeOneCtx），
    // 为真时无需每轮重复调用 ensureLazyInit 读取 ctx/xsk_fd 状态。
    if (!main.lazy_init_done) {
        main.ensureLazyInit() catch {
            counters.incPollCalls();
            return error.BackendUnavailable;
        };
    }
    const ctx = main.current_ctx orelse {
        counters.incPollCalls();
        return error.BackendUnavailable;
    };
    // 本函数内 poll_fd_calls 只由本轮递增；后续配置化周期检查
    // 全部复用 tick 短路，避免每轮重复掩码/配置读取。
    const poll_fd_calls = ctx.poll_fd_calls +% 1;
    ctx.poll_fd_calls = poll_fd_calls;
    const cfg = config_access.get();
    const napi_kick_interval = cfg.af_xdp_napi_kick_interval_rounds;
    const napi_tick = periodicPollTick(poll_fd_calls, napi_kick_interval);
    const tick64 = (poll_fd_calls & 63) == 0;
    if (tick64) {
        // g_poll_calls 每 64 轮批量累加一次（原先每轮 TLS 读写占 poll 自采样 ~8%）。
        counters.addPollCalls(64);
        // P0-8QUEUE-FIX: 周期性重试 XSK map 注册。注册成功后的 callback 会
        // 触发全局 listener projection；每轮重复执行会把 bitset 扫描放进 RX
        // 热路径，因此只保留有界重试窗口。
        if ((poll_fd_calls & 1023) == 0) periodicEnsureMapRegistered();
    }
    types_mod.assertOwnerBound(ctx) catch return failOwnerMismatch(ctx.queue);

    // P0-诊断: 周期性输出 AF_XDP socket 级别统计（每 4096 次 poll 输出一次）。
    // 默认关闭：压测中每队列持续 getsockopt + 大行 warn 格式化会进入 5MB 级日志，
    // 明显消耗 CPU 并放大尾延迟；仅在 debug=true 时开启。先判轮次再读配置，
    // 避免每轮 config_access.get() 加载。
    if (tick64 and (poll_fd_calls & 4095) == 0 and cfg.debug) {
        logDebugStats(ctx);
    }

    // ROOT-CAUSE-FIX 2026-07-28: 周期性 sched_yield() 防止 softirq 饥饿。
    // use_need_wakeup=false 下 NAPI 靠 IRQ → softirq 调度。4 shard busy-poll
    // 占满 CPU，softirq 被 deferred 到 ksoftirqd，NAPI 长时间不被调度 → RX stall。
    // sched_yield() 是 syscall，返回时内核检查并执行 pending softirq，
    // 让 NAPI 有机会被调度。
    //
    // P0-STALL-FIX 2026-08-01: 自适应 sched_yield 频率。
    // 活跃和静默两档的阈值、周期均由 Config 控制，默认值保持既有策略。
    // 这解决了压测冷却期 NAPI 饥饿导致的 AF_XDP stall，同时不影响活跃期吞吐。
    // 同时降低空闲期 CPU 使用率（yield 让出 CPU 给其他任务）。
    var rx_nonempty = false;
    if (ctx.rx_ring) |rx| {
        // STAGE3:直接使用文件级共享 threadlocal 活跃度计数(见 rx_quiet_streak)。
        // 检测空闲：如果 RX ring 为空，增加 idle_count，否则重置
        const r_cons = rx.consumer.*;
        const r_prod = @atomicLoad(u32, rx.producer, .acquire);
        rx_nonempty = r_prod -% r_cons != 0;
        if (rx_nonempty) {
            poll_tls.rx_quiet_streak = 0;
        } else {
            poll_tls.rx_quiet_streak +%= 1;
        }
    }
    // P0-STALL-FIX 2026-08-01: 自适应 sched_yield 频率。
    // 活跃和静默流量使用独立的配置周期。
    // §12.68: 实测 c200 下批次间隙使 streak 常态达到 quiet 阈值，
    // yield（perf tracepoint: sched_yield 96k/s，99% 来自本调用；含
    // syscall+schedule+re-account）。静默间隔收紧为 256 轮（8x 降频），
    // active 1024 保留；softirq/NAPI 仍有 IRQ 返回路径、1ms 下界 kick 与
    // tick64 fill 救活兜底，出让周期上界 ~0.2ms。
    if (cfg.af_xdp_sched_yield_enabled) {
        const quiet = poll_tls.rx_quiet_streak >= cfg.af_xdp_sched_yield_quiet_streak;
        const interval = if (quiet)
            cfg.af_xdp_sched_yield_quiet_interval
        else
            cfg.af_xdp_sched_yield_active_interval;
        if (periodicPollTick(poll_fd_calls, interval)) {
            _ = std.os.linux.sched_yield();
        }
    }
    // §12.69: 移除 tick64 条件 NAPI 救活 kick。§12.67 的 streak>=64 门控仍
    // 在 c200 下高频成立：round 速率 ~1M/s/worker，streak>=64 仅 ≈64µs 无包，
    // 在 20k req/s/queue（平均间隔 50µs）的批次间隙里常态满足，实测仍占
    // sendto 的 ~66%（~60k/s/进程）。而 NAPI 停摆恢复已有更准确的
    // maybeTimeThrottledKick（配置轮次候选 + 配置时间下限，固定 sendto +
    // poll(xsk_fd,0)）与 idlePeriodicWakeup（阻塞模式配置间隔）兜底，
    // 恢复延迟上界 ≤1ms（§12.58 既定目标）。fill 低水位补充仍由
    // ingest 路径的 doRecvBatchPkt + tick64 refillFillRingIfLow 负责。

    main.processCompletionRingForCtx(ctx);

    // 归还的 UMEM 帧由同轮 driveEngine->recvBatchPkt(doRecvBatchPkt) 中的
    // flushPendingForCtx 统一冲入 Fill Ring；poll 内不再重复 drainQueue
    // （同为每轮调用，profile 中 free_ring drainQueue 曾占 ~1.5% daemon 采样）。

    // P1-稳定性: 检查并补充 Fill Ring（每 64 轮一次；RX 路径内仍有低水位检查兜底）
    if (tick64) refillFillRingIfLow(ctx);

    tx_path.flushTxKickForCtx(ctx);

    // 活跃路径复用本轮开头读取的 RX ring 状态；timeout_ms>0 的阻塞等待
    // 在 blockingWaitForRx 内先复核 RX ring 再 poll(xsk_fd)/ready_efd。
    if (timeout_ms > 0) {
        if (blockingWaitForRx(ctx, timeout_ms)) return 1;
    } else if (rx_nonempty) {
        return 1;
    }

    // ROOT-CAUSE-FIX: RX path stall 修复（v2 — 修正 poll(0) 无效问题）。
    //
    // 问题链（高压下系统挂起的根因）：
    // 1. use_need_wakeup=true 时，内核 NAPI 处理完一批包后会进入休眠
    // 2. NAPI 休眠后，新到达 NIC 的包不会被 deliver 到 AF_XDP RX ring
    // 3. 内核仅在 fill ring 低水位或 TX ring 有待发送时才设置 XDP_RING_NEED_WAKEUP
    // 4. 当 fill ring 满（fill_lvl=32768）且 TX ring 空时，NEED_WAKEUP flag 不被设置
    // 5. 之前的修复仅在 need_wakeup=true 时调用 sendto()，flag 不设置时 sendto 不执行
    // 6. 之前的 poll(0) 是非阻塞的，内核 6.14 的 xsk_poll() 在 NEED_WAKEUP 未设置时
    // 不会调用 napi_schedule()，因此 poll(0) 无法唤醒 NAPI
    // 7. 结果：NAPI 休眠后无法被唤醒，包滞留 NIC，系统挂起
    //
    // 修复策略（无条件节流 sendto 唤醒）：
    // A. 保留 need_wakeup flag 检查：flag 设置时立即 sendto() 唤醒（快速路径）
    // B. 新增无条件节流 sendto()：每 NAPI_WAKEUP_THROTTLE 次 poll 调用一次 sendto()
    // sendto() 触发 xsk_wakeup() → napi_schedule()，无条件调度 NAPI
    // napi_schedule() 在 NAPI 已调度时是 no-op，不会重复调度
    // C. 移除无效的 poll(0) 调用（NEED_WAKEUP 未设置时不调度 NAPI）
    // D. timeout_ms > 0 时仍使用 poll(timeout) 阻塞等待（事件驱动模式）
    //
    // 节流间隔选择：
    // - poll() 在忙轮询模式下约 1M calls/s
    // - 256 间隔 → ~4000 sendto/s → 每 250us 唤醒一次 NAPI
    // - 足够频繁保持 NAPI 活跃，又不会因 syscall 过多影响性能
    // NAPI 唤醒节流间隔。
    // 64 = 每 64 次 poll 调用一次 sendto() → ~16000 sendto/s → 每 62us 唤醒一次 NAPI。
    // 之前用 256 在高压下仍出现 NAPI 停调度（fill ring 满 + RX ring 空的 stall），
    // 降低到 64 确保更频繁的 napi_schedule()，防止 NAPI 被内核调度器长时间挂起。
    // P0-CPU-OPT 2026-08-01: 64 → 256。负载下 64 间隔 = 16K sendto/s = 12.5% CPU
    // （每 sendto ~8µs：fput+security+apparmor 等内核开销）。use_need_wakeup=false
    // 时 NAPI 靠 IRQ 活跃，sendto 只是安全网；256 间隔 = 4K sendto/s ≈ 3% CPU，
    // 且 idle 阻塞模式另有 1s 一次的安全网覆盖 NAPI 停摆恢复（P0-STALL-FIX）。
    // P0-CPU-OPT 2026-08-01: 64 → 1024。负载下 64 间隔 = 16K sendto/s = 12.5% CPU；
    // 1024 间隔 ≈ 14 sendto/s（@14K 轮/s），保留 NAPI 停摆恢复的安全网功能
    // （sendto→napi_schedule），开销可忽略。use_need_wakeup=false 时 NAPI 靠 IRQ
    // 活跃，sendto 只是兜底；idle 阻塞模式另有 1s 一次的安全网（P0-STALL-FIX）。
    // 注意：poll_fd_calls 已在 line 959 递增，此处直接使用

    // STAGE3(P0-STALL-FIX-2 2026-12-22): use_need_wakeup=false 下 fill 的
    // NEED_WAKEUP flag 粘滞不清，快速路径会退化为每轮 sendto；该部署由下方
    // 1ms 时间下限节流通道兜底。先判配置再读 fill.flags，关闭时省一次内核
    // 共享缓存行读取。
    if (config_access.get().af_xdp_use_need_wakeup) {
        if (ctx.fill_ring) |fill| {
            if ((fill.flags.* & 1) != 0) {
                counters.incPollNeedWakeup();
                if (ctx.xsk_fd) |fd| {
                    _ = std.os.linux.sendto(fd, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
                }
            }
        }
    }

    // 无条件节流唤醒：每 NAPI_WAKEUP_THROTTLE 次 poll 调用 sendto() 调度 NAPI。
    // 无论 use_need_wakeup 是 true 还是 false，都执行节流 sendto()：
    // - use_need_wakeup=true: NAPI 空闲时休眠，sendto() 唤醒它
    // - use_need_wakeup=false (busy-poll): NAPI 靠 IRQ 调度，但高压下 IRQ 可能
    // 被 softirq 抢占或 CPU 被占满，sendto() → napi_schedule() 作为安全网
    // sendto() 触发 xsk_wakeup() → napi_schedule()，napi_schedule() 在 NAPI
    // 已调度时是 no-op，不会重复调度。
    //
    // P0-CPU-OPT: 空闲模式（timeout_ms > 0）跳过节流 sendto()。
    // sendto() → napi_schedule() → NAPI 处理 RX ring → XSK fd 变为 readable
    // → 下一次 doSysPoll() 立即返回（spurious wakeup）→ poll 无法有效阻塞
    // → IO worker 每秒被唤醒 1000 次而非 100 次 → CPU 7% 而非 1%。
    // 空闲时 NIC IRQ 自然唤醒 NAPI，不需要 sendto() 安全网。
    //
    // P0-STALL-FIX 2026-08-01: 空闲模式保留低频 sendto() 安全网。
    // 实测：200 并发压测结束后（NAPI 恰好进入停摆状态、IRQ 无法恢复它），
    // 空闲阻塞模式完全跳过 sendto() → NAPI 永久停摆 → 新包不进 RX ring
    // → 服务卡死（curl 超时，xdp_hit 计数停止增长）。每 1s 一次的
    // sendto() → xsk_wakeup() → napi_schedule() 可恢复卡死的 NAPI，
    // 成本 ~2µs/s，可忽略。正常 NAPI 下 napi_schedule() 是 no-op，
    // 不会产生 spurious wakeup。
    // P0-STALL-FIX 2026-08-19: sendto() + doSysPoll(0) 双重唤醒。
    // use_need_wakeup=true 下 sendto() 检查 NEED_WAKEUP flag 并调用 xsk_wakeup()→napi_schedule()。
    // 但 fill ring 满时内核不设置 NEED_WAKEUP flag，sendto() 无效。
    // doSysPoll(0) 通过 poll(xsk_fd, 0) 触发 xsk_poll()→napi_schedule()，无条件调度 NAPI。
    // 两者互补：sendto 处理 fill ring 低水位场景，doSysPoll 处理 fill ring 满场景。
    if (timeout_ms <= 0) {
        // STAGE3(P0-STALL-FIX-3 2026-12-22): NAPI 救活 kick 时间下限节流；
        // 仅在配置的候选轮次取钟/检查，避免每轮 clock_gettime 与阈值比较。
        if (napi_tick) maybeTimeThrottledKick(ctx);
    } else {
        idlePeriodicWakeup(ctx);
    }

    // 之前 v3 在每次 poll 迭代都调用 doSysPoll(0)（poll 系统调用），
    // 试图通过 xsk_poll() 触发 napi_poll()，但：
    // 1. use_need_wakeup=false 时 xsk_poll() 不调用 napi_schedule()，无效
    // 2. 每次 poll() 系统调用开销导致 QPS 从 451 降到 107
    // 现在使用 use_need_wakeup=true + 小 fill ring，NEED_WAKEUP flag 会正确触发，
    // 上面的 sendto() fast path 和 throttled sendto() 负责唤醒 NAPI。
    // timeout_ms > 0（事件驱动模式）时仍由 line 849 的 doSysPoll 处理阻塞等待。

    return 0;
}
