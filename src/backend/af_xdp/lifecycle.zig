//! AF_XDP 生命周期管理模块
//! 负责上下文切换、资源清理、ifindex 解析和 worker 绑定/解绑
const std = @import("std");
const util = @import("../../common/util.zig");
const types_mod = @import("types.zig");
const main_mod = @import("main.zig");

// 设置当前 worker 的队列上下文
pub fn setCurrentQueue(real_contexts: []types_mod.RealCtx, current_ctx: *?*types_mod.RealCtx, queue_id: u32) void {
    if (queue_id < real_contexts.len) {
        current_ctx.* = &real_contexts[queue_id];
        current_ctx.*.?.queue = queue_id;
    }
}

/// 选择队列并为当前线程建立 Queue Owner 身份。
/// 与 bindWorkerToQueue 不同，此函数不改变 CPU 亲和性或属主
/// 分配；它由同步的属主本地 API 驱动使用。
pub fn setCurrentBackendQueue(
    real_contexts: []types_mod.RealCtx,
    current_ctx: *?*types_mod.RealCtx,
    queue_id: u32,
    owner_id: u64,
) void {
    if (queue_id >= real_contexts.len) return;
    current_ctx.* = &real_contexts[queue_id];
    current_ctx.*.?.queue = queue_id;
    current_ctx.*.?.owner_id = owner_id;
}

// 获取指定队列的 UMEM 文件描述符
pub fn getUmemFd(real_contexts: []types_mod.RealCtx, queue_id: u32) ?i32 {
    if (queue_id >= real_contexts.len) return null;
    return real_contexts[queue_id].umem_fd;
}

// 获取指定队列的 XSK 文件描述符
pub fn getXskFd(real_contexts: []types_mod.RealCtx, queue_id: u32) ?i32 {
    if (queue_id >= real_contexts.len) return null;
    return real_contexts[queue_id].xsk_fd;
}

// 获取指定队列的 Mirror Ring 指针
pub fn getMirrorRing(real_contexts: []types_mod.RealCtx, queue_id: u32) ?*types_mod.MirrorRing {
    if (queue_id >= real_contexts.len) return null;
    return &real_contexts[queue_id].mirror_ring;
}

// 获取指定队列的 UMEM 映射基地址
pub fn getUmemMapPtr(real_contexts: []types_mod.RealCtx, queue_id: u32) ?[*]u8 {
    if (queue_id >= real_contexts.len) return null;
    return real_contexts[queue_id].umem_map_ptr;
}

// 关闭单个上下文中所有资源 (FD、内存映射、PacketBuf 等)
pub fn closeOneCtx(ctx: *types_mod.RealCtx) void {
    if (ctx.bind_ok) @import("real_mode_helpers.zig").clearSocketMode(ctx.queue);
    std.log.info("closeOneCtx: queue={} umem_bytes={} xsk_fd={any}", .{ ctx.queue, ctx.umem_bytes, ctx.xsk_fd });
    const debug = @import("debug.zig");
    const is_sim = debug.init_stage.load(.acquire) == .sim_ready;
    if (ctx.xsk_fd) |fd| {
        _ = std.os.linux.close(fd);
        ctx.xsk_fd = null;
    }
    if (ctx.umem_fd) |fd| {
        _ = std.os.linux.close(fd);
        ctx.umem_fd = null;
    }
    if (ctx.umem_mem) |m| {
        // sim 模式下 umem_mem 由 c_allocator 分配，不能用 munmap 释放
        if (is_sim) {
            std.heap.c_allocator.free(m);
        } else {
            std.posix.munmap(m);
        }
        ctx.umem_mem = null;
    }
    if (ctx.packet_bufs) |bufs| {
        std.heap.c_allocator.free(bufs);
        ctx.packet_bufs = null;
    }
    // sim 模式下 umem_map_ptr 与 umem_mem 指向同一块内存，已在上方释放，跳过
    if (!is_sim) {
        if (ctx.umem_map_ptr) |ptr| {
            const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
            std.posix.munmap(mem[0..ctx.umem_map_size]);
            ctx.umem_map_ptr = null;
            ctx.umem_map_size = 0;
        }
    } else {
        ctx.umem_map_ptr = null;
    }
    if (ctx.rx_map_ptr) |ptr| {
        const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
        std.posix.munmap(mem[0..ctx.rx_map_size]);
        ctx.rx_map_ptr = null;
        ctx.rx_map_size = 0;
    }
    if (ctx.tx_map_ptr) |ptr| {
        const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
        std.posix.munmap(mem[0..ctx.tx_map_size]);
        ctx.tx_map_ptr = null;
        ctx.tx_map_size = 0;
    }
    if (ctx.fill_map_ptr) |ptr| {
        const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
        std.posix.munmap(mem[0..ctx.fill_map_size]);
        ctx.fill_map_ptr = null;
        ctx.fill_map_size = 0;
    }
    if (ctx.comp_map_ptr) |ptr| {
        const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
        std.posix.munmap(mem[0..ctx.comp_map_size]);
        ctx.comp_map_ptr = null;
        ctx.comp_map_size = 0;
    }
    ctx.rx_ring = null;
    ctx.tx_ring = null;
    ctx.fill_ring = null;
    ctx.comp_ring = null;
    ctx.ifindex = 0;
    ctx.queue = 0;
    ctx.owner_id = null;
    ctx.umem_bytes = 0;
    ctx.rx_entries = 0;
    ctx.tx_entries = 0;
    ctx.poll_fd_calls = 0;
    // 重置 lazy_init_done 标志，防止下次启动时状态不一致
    main_mod.lazy_init_done = false;
    ctx.poll_fd_last_errno = 0;
    ctx.bind_attempted = false;
    ctx.bind_ok = false;
    ctx.map_registered = false;
    ctx.bind_last_errno = 0;
    ctx.bind_last_flags = 0;
    ctx.bind_calls = 0;
    ctx.bind_last_fail_ns = 0;
    ctx.bind_failures = 0;
    ctx.bind_short_circuit = false;
    ctx.tx_region_base_chunk = 0;
    ctx.tx_region_chunks = 0;
    ctx.init_pid = 0;
    ctx.umem_instance_gen +%= 1;
}

/// 拒绝标记为重启前 UMEM 实例代次的完成项。
pub fn acceptInstanceCompletion(ctx: *types_mod.RealCtx, instance_gen: u64) bool {
    if (instance_gen != ctx.umem_instance_gen) {
        ctx.stale_completions_rejected +%= 1;
        return false;
    }
    return true;
}

fn drainCompletionBeforeClose(ctx: *types_mod.RealCtx) bool {
    const debug = @import("debug.zig");
    if (debug.init_stage.load(.acquire) == .sim_ready) return true;
    if (ctx.comp_map_ptr == null or ctx.comp_ring == null or ctx.xsk_fd == null) return true;
    const xsk_fd = ctx.xsk_fd.?;
    const poll_driver = @import("xsk_poll_driver.zig");
    var round: usize = 0;
    var quiescent_rounds: usize = 0;
    var last_tx_pending: u32 = 0;
    var last_comp_pending: u32 = 0;

    while (round < 200) : (round += 1) {
        var tx_pending: u32 = 0;
        if (ctx.tx_ring) |tx| {
            const t_prod = tx.producer.*;
            const t_cons = @atomicLoad(u32, tx.consumer, .acquire);
            tx_pending = t_prod -% t_cons;
        }

        const comp = ctx.comp_ring orelse break;
        const c_cons = @atomicLoad(u32, comp.consumer, .acquire);
        const c_prod = @atomicLoad(u32, comp.producer, .acquire);
        const comp_pending = c_prod -% c_cons;

        last_tx_pending = tx_pending;
        last_comp_pending = comp_pending;

        if (tx_pending > 0 or comp_pending > 0) {
            quiescent_rounds = 0;
            _ = std.os.linux.sendto(xsk_fd, @ptrCast(&[_]u8{0}), 0, std.os.linux.MSG.DONTWAIT, null, 0);
            poll_driver.processCompletionRingForCtx(ctx);
            var req = std.os.linux.timespec{ .sec = 0, .nsec = 100 * 1000 };
            _ = std.os.linux.nanosleep(&req, null);
        } else {
            quiescent_rounds += 1;
            if (quiescent_rounds >= 5) break;
            var req = std.os.linux.timespec{ .sec = 0, .nsec = 50 * 1000 };
            _ = std.os.linux.nanosleep(&req, null);
        }
    }

    if (quiescent_rounds < 5) {
        ctx.drain_timed_out_count +%= 1;
        std.log.warn("AF_XDP drainCompletionBeforeClose timeout: tx_pending={} comp_pending={} rounds={}", .{
            last_tx_pending, last_comp_pending, round,
        });
        return false;
    }
    return true;
}

// 关闭所有真实模式上下文（只关闭已初始化的队列）
pub fn closeRealCtx(real_contexts: []types_mod.RealCtx) void {
    for (real_contexts) |*ctx| {
        if (ctx.umem_bytes > 0 or ctx.xsk_fd != null or ctx.umem_fd != null) {
            _ = drainCompletionBeforeClose(ctx);
        }
    }
    for (real_contexts) |*ctx| {
        // 只关闭已初始化的队列（避免关闭未初始化的队列导致内存泄漏）
        if (ctx.umem_bytes > 0 or ctx.xsk_fd != null or ctx.umem_fd != null) {
            closeOneCtx(ctx);
        }
    }
}

// 通过 if_nametoindex 将接口名称解析为 ifindex
pub fn resolveIfindex(iface: []const u8) !u32 {
    var ifbuf: [64]u8 = undefined;
    if (iface.len == 0 or iface.len + 1 > ifbuf.len) return error.BackendUnavailable;
    @memcpy(ifbuf[0..iface.len], iface);
    ifbuf[iface.len] = 0;
    const idx = std.c.if_nametoindex(@ptrCast(&ifbuf));
    if (idx == 0) return error.BackendUnavailable;
    return @intCast(idx);
}

// 检查文件系统中路径是否存在
pub fn pathExists(path: []const u8) bool {
    return util.pathExists(path);
}

// 将 worker 绑定到指定队列
pub fn bindWorkerToQueue(
    real_contexts: []types_mod.RealCtx,
    current_ctx: *?*types_mod.RealCtx,
    worker_id: usize,
    owner_id: u64,
    queue_id: u32,
    numa_node: u32,
    cpu_id: u32,
) !void {
    if (queue_id >= real_contexts.len) return error.InvalidQueueId;

    const ctx = &real_contexts[queue_id];
    ctx.worker_id = worker_id;
    ctx.owner_id = owner_id;
    ctx.queue = queue_id;
    ctx.numa_node = numa_node;
    ctx.cpu_id = cpu_id;

    current_ctx.* = ctx;

    // P1-稳定性: 设置Worker线程的CPU亲和性，确保与IRQ CPU匹配
    // ixgbe驱动要求IRQ/NAPI/XDP/XSK在同一CPU上才能正常工作
    // NUMA 对齐修复（2026-07-30）：移除 if (cpu_id < 8) 硬编码 guard，
    // 允许 IO worker 绑定到 CPU 8-15 (NUMA 1) 与 NIC IRQ 对齐。
    // 之前的 guard 阻止了 NUMA 感知配置，导致跨 NUMA DMA 访问。
    {
        const abi = @import("../../abi/zig_api.zig");
        abi.setCpuAffinity(cpu_id) catch |err| {
            std.log.warn("bindWorkerToQueue: setCpuAffinity(cpu={}) failed: {}", .{ cpu_id, err });
        };
        std.log.info("bindWorkerToQueue: worker={} queue={} cpu={} affinity set", .{ worker_id, queue_id, cpu_id });
    }

    std.log.info("bindWorkerToQueue: worker={} queue={} umem_bytes={} ctx_ptr=0x{x}", .{ worker_id, queue_id, ctx.umem_bytes, @intFromPtr(ctx) });
}

// 将 worker 从指定队列解绑
pub fn unbindWorkerFromQueue(
    real_contexts: []types_mod.RealCtx,
    current_ctx: *?*types_mod.RealCtx,
    queue_id: u32,
) void {
    if (queue_id >= real_contexts.len) return;

    const ctx = &real_contexts[queue_id];
    ctx.worker_id = 0;
    ctx.owner_id = null;
    ctx.queue = 0;
    ctx.numa_node = 0;
    ctx.cpu_id = 0;

    if (current_ctx.* != null and current_ctx.*.?.queue == queue_id) {
        current_ctx.* = null;
    }
}

test "lifecycle: setCurrentBackendQueue installs queue and owner identity" {
    var contexts = [_]types_mod.RealCtx{std.mem.zeroes(types_mod.RealCtx)} ** 2;
    var current: ?*types_mod.RealCtx = null;

    setCurrentBackendQueue(contexts[0..], &current, 1, 7);

    try std.testing.expect(current != null);
    try std.testing.expectEqual(@as(u32, 1), current.?.queue);
    try std.testing.expectEqual(@as(u64, 7), current.?.owner_id);
    try types_mod.assertOwner(current.?);
}

test "lifecycle: closeOneCtx advances umem instance generation and rejects stale completions" {
    var ctx = std.mem.zeroes(types_mod.RealCtx);
    ctx.umem_instance_gen = 1;
    const old_gen = ctx.umem_instance_gen;
    try std.testing.expect(acceptInstanceCompletion(&ctx, old_gen));

    closeOneCtx(&ctx);
    try std.testing.expectEqual(old_gen + 1, ctx.umem_instance_gen);
    try std.testing.expect(!acceptInstanceCompletion(&ctx, old_gen));
    try std.testing.expectEqual(@as(u64, 1), ctx.stale_completions_rejected);
    try std.testing.expect(acceptInstanceCompletion(&ctx, ctx.umem_instance_gen));
}
