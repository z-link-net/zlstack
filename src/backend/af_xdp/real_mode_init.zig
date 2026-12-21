//! AF_XDP 真实模式初始化模块
//! 探测真实 AF_XDP 设备并执行延迟初始化 (包括 XSK 创建、UMEM 注册和绑定)
const std = @import("std");
const config_access = @import("../../config_access.zig");
const util = @import("../../common/util.zig");
const zlink = @import("zlink");
const lifecycle = @import("lifecycle.zig");
const free_ring_manager = @import("free_ring_manager.zig");
const cfg_helpers = @import("config_helpers.zig");
const real_helpers = @import("real_mode_helpers.zig");
const bpf = @import("bpf.zig");
const debug = @import("debug.zig");
const types_mod = @import("types.zig");

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;
const swallowed = @import("../../common/swallowed.zig");

// 探测真实模式：解析接口、检测队列数、初始化上下文
pub fn probeRealMode(
    current_ctx: *?*types_mod.RealCtx,
    real_contexts: []types_mod.RealCtx,
    loopback: anytype,
) !void {
    const iface = config_access.get().af_xdp_iface orelse {
        debug.init_stage.store(.unavailable, .release);
        return error.BackendUnavailable;
    };

    const q = cfg_helpers.parseQueueId() orelse {
        debug.init_stage.store(.unavailable, .release);
        return error.BackendUnavailable;
    };
    if (q >= real_contexts.len) {
        debug.init_stage.store(.unavailable, .release);
        return error.BackendUnavailable;
    }
    lifecycle.setCurrentQueue(real_contexts, current_ctx, q);
    std.log.info("probeRealMode: queue={d} resolved", .{q});

    debug.init_stage.store(.real_probe_iface_checked, .release);
    std.log.info("probeRealMode: resolving ifindex for {s}...", .{iface});
    const ifindex = lifecycle.resolveIfindex(iface) catch {
        debug.init_stage.store(.unavailable, .release);
        return error.BackendUnavailable;
    };
    if (current_ctx.*) |ctx| {
        ctx.ifindex = ifindex;
    }

    // P0-8QUEUE-FIX: 将 ifindex 广播到所有配置的队列上下文。
    // 之前只设置 current_ctx (通常是 queue 0) 的 ifindex，
    // 导致 IO workers 1-7 的 real_contexts[i].ifindex = 0，
    // tryBindXsk 用 ifindex=0 调用 bind() 返回 EINVAL，
    // 3 次失败后触发 bind_short_circuit，XSK 永远无法注册到 XSKMAP。
    const queue_count = config_access.get().af_xdp_queue_count;
    const base_queue = config_access.get().af_xdp_queue;
    if (queue_count == 0 or base_queue >= real_contexts.len or queue_count > real_contexts.len - base_queue) {
        debug.init_stage.store(.unavailable, .release);
        return error.BackendUnavailable;
    }
    for (real_contexts[base_queue .. base_queue + queue_count]) |*ctx| {
        ctx.ifindex = ifindex;
    }
    std.log.info("probeRealMode: ifindex={} broadcast to {} queues, queue={d} iface={s}", .{ ifindex, queue_count, q, iface });

    debug.init_stage.store(.real_ready, .release);
    loopback.* = .{};
    std.log.info("probeRealMode: success (real mode, {} configured queues, {} array slots)", .{ queue_count, real_contexts.len });
}

// 确保延迟初始化完成：处理 PID 变化、创建 XSK、设置环、绑定
pub fn ensureLazyInit(
    current_ctx: *?*types_mod.RealCtx,
    real_contexts: []types_mod.RealCtx,
    g_cached_pid: *std.atomic.Value(i32),
    tl_pinned: *bool,
    lazy_init_done: *bool,
    setupXskRingsFn: *const fn () anyerror!void,
) !void {
    if (current_ctx.* == null) return error.BackendUnavailable;
    const ctx = current_ctx.*.?;

    // P0-FIX: 同一 queue ctx 的 bind 初始化互斥。
    // 单队列模式下所有 IO worker 共享 queue 0 的 RealCtx，若多个线程
    // 并发执行 openPlaceholderXsk/setupXskRings/tryBindXsk，会互相覆盖
    // xsk_fd/rings/umem 字段，导致内核投递失败（af_xdp_rx=0）。
    while (!ctx.bind_mutex.tryLock()) std.atomic.spinLoopHint();
    defer ctx.bind_mutex.unlock();
    // 二次检查：持锁后以共享 RealCtx 为完成事实。lazy_init_done 是
    // threadlocal，只能作为本线程的快路径标记；在多 IO worker 模式下
    // 不能用它判断另一个 worker 是否已经完成同一 queue 的 XSK bind。
    if (ctx.bind_ok and ctx.xsk_fd != null and ctx.xsk_fd.? != -1) {
        lazy_init_done.* = true;
        return;
    }

    // 支持 user-direct 模式：检查 ZLSTACK_DAEMON 或 ZLSTACK_DIRECT_MODE
    // ZLSTACK_DAEMON=1 表示 daemon 进程（传统模式）
    // ZLSTACK_DIRECT_MODE=1 表示 user-direct 进程（新模式，不依赖 IPC）
    const is_daemon = if (std.c.getenv("ZLSTACK_DAEMON")) |val|
        std.mem.eql(u8, std.mem.span(val), "1")
    else
        false;

    const is_direct_mode = if (std.c.getenv("ZLSTACK_DIRECT_MODE")) |val|
        std.mem.eql(u8, std.mem.span(val), "1") or std.ascii.eqlIgnoreCase(std.mem.span(val), "true")
    else
        false;

    if (!is_daemon and !is_direct_mode) {
        std.log.warn("ensureLazyInit: neither ZLSTACK_DAEMON nor ZLSTACK_DIRECT_MODE set, returning unavailable", .{});
        return error.BackendUnavailable;
    }

    const cached = g_cached_pid.load(.monotonic);
    const pid_now = if (cached != 0) cached else std.os.linux.getpid();
    if (cached == 0) g_cached_pid.store(pid_now, .monotonic);

    const now_ns = monotonicNowNs();
    if (ctx.bind_short_circuit) {
        // 短路熔断后，等待 30s 超时后自动重置，允许恢复。
        // 这解决了 pkill -9 后残留资源导致永久熔断的问题：
        // 内核释放旧 XSK fd 后，新进程的 bind 可以成功。
        const short_circuit_cooldown_ns: u64 = 30_000_000_000; // 30s
        if (ctx.bind_last_fail_ns != 0 and now_ns != 0 and
            now_ns - ctx.bind_last_fail_ns < short_circuit_cooldown_ns)
        {
            return error.BackendUnavailable;
        }
        std.log.warn("ensureLazyInit: bind short-circuit cooldown expired, resetting queue={} failures={}", .{ ctx.queue, ctx.bind_failures });
        ctx.bind_short_circuit = false;
        ctx.bind_failures = 0;
        ctx.bind_last_fail_ns = 0;
    }
    var backoff_ns = real_helpers.retryCooldownNs();
    switch (ctx.bind_failures) {
        0 => {},
        1 => backoff_ns *= 2,
        2 => backoff_ns *= 4,
        else => backoff_ns *= 8,
    }
    if (ctx.bind_last_fail_ns != 0 and now_ns != 0 and now_ns - ctx.bind_last_fail_ns < backoff_ns) {
        std.log.warn("ensureLazyInit: bind cooldown active queue={} elapsed_ns={} backoff_ns={} failures={}", .{ ctx.queue, now_ns - ctx.bind_last_fail_ns, backoff_ns, ctx.bind_failures });
        return error.BackendUnavailable;
    }
    if (ctx.bind_failures >= 3) {
        ctx.bind_short_circuit = true;
        std.log.err("ensureLazyInit: bind short-circuit engaged queue={} failures={} (will auto-reset after 30s)", .{ ctx.queue, ctx.bind_failures });
        return error.BackendUnavailable;
    }

    if (!tl_pinned.* and config_access.get().af_xdp_pin_cores) {
        const base_cpu: u32 = if (std.c.getenv("ZLSTACK_IO_CPU_BASE")) |v| blk: {
            const span = std.mem.span(v);
            break :blk std.fmt.parseInt(u32, span, 10) catch 1;
        } else 1;
        util.pinThreadToCore(base_cpu + ctx.queue) catch {
            swallowed.note(.backend_best_effort);
        };
        tl_pinned.* = true;
    }

    if (ctx.xsk_fd != null and ctx.init_pid != 0 and ctx.init_pid != pid_now) {
        const keep_ifindex = ctx.ifindex;
        const keep_queue = ctx.queue;
        const keep_umem = ctx.umem_bytes;
        const keep_rx = ctx.rx_entries;
        const keep_tx = ctx.tx_entries;

        const flush_result = free_ring_manager.flushAllPending(real_contexts);
        if (flush_result.hasRemaining() or flush_result.owner_mismatches != 0) {
            std.log.err("ensureLazyInit: FreeRing residual before PID context reset: {any}", .{flush_result});
        }
        lifecycle.closeRealCtx(real_contexts);
        ctx.ifindex = keep_ifindex;
        ctx.queue = keep_queue;
        ctx.umem_bytes = keep_umem;
        ctx.rx_entries = keep_rx;
        ctx.tx_entries = keep_tx;
        _ = try real_helpers.openPlaceholderXsk(current_ctx, g_cached_pid);
        lazy_init_done.* = false;
    }

    // 状态一致性检查：如果 lazy_init_done=true 但 XSK 实际未初始化，强制重置
    if (lazy_init_done.*) {
        // 检查 XSK 是否真正初始化（bind_ok 且 xsk_fd 有效）
        if (!ctx.bind_ok or ctx.xsk_fd == null or ctx.xsk_fd.? == -1) {
            std.log.warn("ensureLazyInit: lazy_init_done=true but XSK not initialized (bind_ok={} xsk_fd={any}), forcing reset", .{ ctx.bind_ok, ctx.xsk_fd });
        } else {
            // 延迟初始化已完成，跳过
            return;
        }
    }
    std.log.info("ensureLazyInit: starting for queue={} pid={}", .{ ctx.queue, pid_now });

    // 清理 XSKMAP 中该队列的陈旧条目（来自前一次崩溃的残留 XSK fd）
    const map_pin = config_access.get().af_xdp_xskmap_pin;
    if (map_pin) |pin| {
        bpf.deleteXskFromPinnedMap(ctx.queue, pin);
    }

    if (ctx.xsk_fd == null) {
        const is_xdp_fd = try real_helpers.openPlaceholderXsk(current_ctx, g_cached_pid);
        if (!is_xdp_fd) return error.BackendUnavailable;
    }

    try setupXskRingsFn();
    std.log.info("ensureLazyInit: setupXskRings done for queue={}", .{ctx.queue});

    real_helpers.tryBindXsk(current_ctx) catch |err| {
        // 仅探测型主机可能有接口但未挂载 XDP/XSKMAP。
        // 保留失败状态，不把预期中的测试跳过报告为致命错误。
        std.log.warn("ensureLazyInit: tryBindXsk unavailable for queue={} err={any}", .{ ctx.queue, err });
        ctx.bind_last_fail_ns = now_ns;
        ctx.bind_failures +%= 1;
        const keep_queue_val = ctx.queue;
        // 只关闭 XSK socket，不关闭 UMEM 环。UMEM 内存
        // 和环在重试之间保留，以便下一次
        // setupXskRings 调用为新 socket 重新注册 UMEM
        // 而不是分配新的内存区域。
        if (ctx.xsk_fd) |fd| {
            _ = std.os.linux.close(fd);
            ctx.xsk_fd = null;
        }
        ctx.bind_ok = false;
        ctx.map_registered = false;
        // 保留 umem_bytes，使 setupXskRings 可以复用现有 UMEM。
        // P0-8QUEUE-FIX: 不要清零 ifindex！
        ctx.ifindex = lifecycle.resolveIfindex(config_access.get().af_xdp_iface orelse "") catch 0;
        // 保留 queue 以便下次绑定仍用同一队列
        ctx.queue = keep_queue_val;
        return error.BackendUnavailable;
    };
    std.log.info("ensureLazyInit: tryBindXsk done for queue={}", .{ctx.queue});
    std.log.warn("XSK_STATUS: queue={} bind_ok={} xsk_fd={} map_registered={} umem_bytes={} ifindex={} bind_last_flags={}", .{
        ctx.queue, ctx.bind_ok, ctx.xsk_fd orelse -1, ctx.map_registered, ctx.umem_bytes, ctx.ifindex, ctx.bind_last_flags,
    });
    lazy_init_done.* = true;
}
