//! XSK 轮询驱动（从 af_xdp/main.zig 拆分）
//! 包含 Completion Ring 处理：burst 读取、批量分类回收、CAS 安全并发。
//! 这些函数在 IO worker 和 processing worker 的轮询路径上调用。
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const build_options = @import("build_options");
const zlink = @import("zlink");
const counters = @import("counters.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const ring = @import("ring.zig");
const umem = @import("umem.zig");
const types_mod = @import("types.zig");

const RealCtx = types_mod.RealCtx;
const MAX_QUEUES = types_mod.MAX_QUEUES;

const CQ_DESC_BURST: u32 = build_options.cq_burst_size;
const CQ_BATCH_MAX: u32 = build_options.cq_batch_max;

/// 从 main.zig 引用全局状态（避免重复定义）
const main = @import("main.zig");
const current_ctx_ref = &main.current_ctx;
const real_contexts_ref = main.real_contexts;

/// 处理完成环 (Completion Ring) — burst 读取计数
fn completionBurstCount(remaining: u32, out_len: usize) u32 {
    return @intCast(@min(@as(usize, remaining), @min(out_len, @as(usize, CQ_DESC_BURST))));
}

test "xsk_poll_driver: completion processing is bounded while completion ring lags" {
    try std.testing.expectEqual(@as(u32, CQ_DESC_BURST), completionBurstCount(CQ_DESC_BURST + 17, CQ_DESC_BURST + 4));
    try std.testing.expectEqual(@as(u32, 3), completionBurstCount(3, CQ_DESC_BURST));
    try std.testing.expectEqual(@as(u32, 0), completionBurstCount(9, 0));
}

fn readCompletionBurst(comp: *const ring.XdpUmemRing, mask: u32, c_cons: u32, start: u32, remaining: u32, out: []u64) u32 {
    const burst = completionBurstCount(remaining, out.len);
    var j: u32 = 0;
    while (j < burst) : (j += 1) {
        out[j] = comp.desc[(c_cons +% start +% j) & mask];
    }
    return burst;
}

fn releaseCompletionRef(pb: *zlink.buffer.PacketBuf) void {
    // CQ 与提前中止/释放路径可能观察到同一描述符。避免
    // fetchSub(0)，它会回绕 u16 引用计数，并可能使后续回收
    // 再次看似存活。只有 1 -> 0 的转换才拥有释放回调。
    var old = @atomicLoad(u16, &pb.refcnt, .acquire);
    while (old != 0) {
        if (@cmpxchgWeak(u16, &pb.refcnt, old, old - 1, .acq_rel, .acquire) == null) {
            if (old == 1) {
                if (pb.free_cb) |cb| cb(pb);
            }
            return;
        }
        old = @atomicLoad(u16, &pb.refcnt, .acquire);
    }
}

test "xsk_poll_driver: completion reclaim does not underflow an already released buffer" {
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.refcnt = 0;
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(u16, 0), packet.refcnt);

    packet.refcnt = 2;
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(u16, 1), packet.refcnt);
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(u16, 0), packet.refcnt);
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(u16, 0), packet.refcnt);
}

test "xsk_poll_driver: late completion on freed buffer is no-op and does not fire free_cb (B2)" {
    var bytes: [64]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    var fired: usize = 0;
    packet.free_ctx = &fired;
    packet.free_cb = struct {
        fn cb(p: *zlink.buffer.PacketBuf) void {
            const count: *usize = @ptrCast(@alignCast(p.free_ctx.?));
            count.* += 1;
        }
    }.cb;
    // 已释放缓冲（refcnt=0）：迟到/重复 completion 必须 no-op，free_cb 不得触发。
    packet.refcnt = 0;
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(usize, 0), fired);
    try std.testing.expectEqual(@as(u16, 0), packet.refcnt);
    // 复用缓冲（refcnt=1）：completion 恰好触发 free_cb 一次（1->0 拥有释放）。
    packet.refcnt = 1;
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(usize, 1), fired);
    try std.testing.expectEqual(@as(u16, 0), packet.refcnt);
    // 复用释放后的第二次迟到 completion：再次 no-op，不二次释放。
    releaseCompletionRef(&packet);
    try std.testing.expectEqual(@as(usize, 1), fired);
    try std.testing.expectEqual(@as(u16, 0), packet.refcnt);
}

fn reclaimCompletionAddr(ctx: *RealCtx, addr: u64, tx_start: u32, tx_end: u32) void {
    const chunk_idx: usize = @intCast(addr >> umem.UMEM_CHUNK_SHIFT);
    // TX region chunk 在 XDP_ZEROCOPY 模式下由 tx_alloc_idx 循环复用。
    // checkTxRegionSpace() 通过 (tx_alloc_idx - tx_completed_idx) 控制反压。
    // 它们不属于 UMEM 回收池，不应该通过 refcnt + free_cb 放回 Fill Ring。
    if (chunk_idx >= tx_start and chunk_idx < tx_end) {
        _ = ctx.tx_completed_idx.fetchAdd(1, .monotonic);
        return;
    }
    if (ctx.packet_bufs) |bufs| {
        if (chunk_idx < bufs.len) {
            const pb = &bufs[chunk_idx];
            // P1-1-fix：在调用 free_cb 之前原子地认领一个在途引用。
            // 重复的 CQ/中止观察是空操作，
            // 而不是引用计数下溢或第二次逻辑释放。
            releaseCompletionRef(pb);
        }
    }
}

/// 处理完成环 (Completion Ring)
/// 当内核发送完数据包后，会将 UMEM 地址放入完成环，用户态在此回收这些地址
///
/// 优化：采用 burst 读取 + 批量分类回收策略，将 CQ ring 读取与 chunk 分类分离，
/// 提高缓存利用率和指令级并行度。
/// 有界处理：单次最多处理 CQ_BATCH_MAX 个 entry，避免高水位时单次遍历数千 entry 的长延迟。
/// CAS-safe — 使用 cmpxchg 原子声明 entries 后再处理，使 IO worker 和（P2-opt）
/// processing worker 可安全并发处理同一队列的 completion ring。
pub fn processCompletionRingForCtx(ctx: *RealCtx) void {
    const comp = ctx.comp_ring orelse return;
    const c_cons = @atomicLoad(u32, comp.consumer, .acquire);
    const c_prod = @atomicLoad(u32, comp.producer, .acquire);
    if (c_cons == c_prod) return;
    const total_available = c_prod -% c_cons;
    const to_process = @min(total_available, CQ_BATCH_MAX);

    // 修复 B4: 必须先在推进 consumer 之前从 CQ ring 快照读取描述符！
    // 否则先 CAS 推进 comp.consumer，内核驱动中断看到 consumer 前进后会立即覆写这些槽位。
    var snapshot: [CQ_BATCH_MAX]u64 = undefined;
    const mask = comp.mask;
    var i: u32 = 0;
    while (i < to_process) : (i += 1) {
        snapshot[i] = comp.desc[(c_cons +% i) & mask];
    }

    // CAS: 快照读取完成后，才原子推进 consumer 向内核发布消费确认
    const new_cons = c_cons +% to_process;
    if (@cmpxchgStrong(u32, comp.consumer, c_cons, new_cons, .release, .acquire) != null) {
        return; // 其他线程已抢先推进，安全丢弃本地快照，下一轮重试
    }

    counters.incCompletionReclaimed(to_process);
    pipeline_counters.incCqCompletion(to_process);

    // TX_COMPLETION_PIPELINE: 按队列的完成批次跟踪器（原子更新以消除 Z-16 数据竞争）
    _ = ctx.completion_poll_calls.fetchAdd(1, .monotonic);
    _ = ctx.completion_batch_sum.fetchAdd(to_process, .monotonic);
    var cur_max = ctx.completion_batch_max.load(.monotonic);
    while (to_process > cur_max) {
        cur_max = ctx.completion_batch_max.cmpxchgWeak(cur_max, to_process, .monotonic, .monotonic) orelse break;
    }

    const tx_start = ctx.tx_region_base_chunk;
    const tx_end = tx_start + ctx.tx_region_chunks;
    var j: u32 = 0;
    while (j < to_process) : (j += 1) {
        reclaimCompletionAddr(ctx, snapshot[j], tx_start, tx_end);
    }
}

pub fn processCompletionRing() void {
    if (main.current_ctx == null) return;
    const ctx = main.current_ctx.?;
    types_mod.assertOwner(ctx) catch {
        std.log.err("processCompletionRing: queue owner mismatch queue={}", .{ctx.queue});
        return;
    };
    processCompletionRingForCtx(ctx);
}

/// Processing worker 专用：遍历所有队列的 completion ring 并处理。
/// 由 processing worker 在 waitOn 中调用，offload IO worker 的 TX completion 回收负载。
/// Owner-first 治理 (Z-3): 默认由 IO worker (队列 owner) 独自回收本队列的 completion；
/// 仅当队列积压 (available >= 16) 或 TX 滞后 (tx_alloc - tx_completed >= 64) 时，
/// processing worker 才进行停滞兜底接管，彻底消除高频跨核 CAS 争抢。
pub fn processAllCompletionRings() void {
    const queue_count = bootstrap.config().af_xdp_queue_count;
    const base_queue = bootstrap.config().af_xdp_queue;
    for (0..queue_count) |offset| {
        const q = @as(usize, @intCast(base_queue)) + offset;
        if (q >= MAX_QUEUES) break;
        const ctx = &main.real_contexts[q];
        const comp = ctx.comp_ring orelse continue;

        // 检查是否有积压需要接管协助
        const c_cons = @atomicLoad(u32, comp.consumer, .acquire);
        const c_prod = @atomicLoad(u32, comp.producer, .acquire);
        if (c_cons == c_prod) continue;
        const available = c_prod -% c_cons;
        const tx_completed = ctx.tx_completed_idx.load(.monotonic);
        const tx_lag = ctx.tx_alloc_idx -% tx_completed;

        if (available >= 16 or tx_lag >= 64) {
            processCompletionRingForCtx(ctx);
        }
    }
}
