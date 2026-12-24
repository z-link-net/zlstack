//! 空闲环管理器
//! 负责将跨线程归还的 UMEM 地址安全地交给对应队列的 Fill ring owner。
const std = @import("std");
const zlink = @import("zlink");
const types_mod = @import("types.zig");
const counters = @import("counters.zig");
const rx_path = @import("rx_path.zig");
const swallowed = @import("../../common/swallowed.zig");

const MAX_ENQUEUE_RETRIES: usize = 8;

fn tryEnqueueFreeAddr(queue_id: u32, addr: u64, real_contexts: []types_mod.RealCtx) bool {
    if (queue_id >= real_contexts.len) return false;
    var f_ring = &real_contexts[queue_id].free_ring;
    while (!f_ring.mutex.tryLock()) std.atomic.spinLoopHint();

    const prod = f_ring.published_producer.load(.monotonic);
    const cons = f_ring.consumer.load(.acquire);
    const capacity = f_ring.mask + 1;
    if (prod -% cons >= capacity) {
        counters.incFreeRingFull();
        const pending_used = f_ring.pending_tail -% f_ring.pending_head;
        if (pending_used < f_ring.pending.len) {
            f_ring.pending[f_ring.pending_tail % f_ring.pending.len] = addr;
            f_ring.pending_tail +%= 1;
            f_ring.mutex.unlock();
            return true;
        } else {
            counters.incFreeRingDeferredOverflow();
            f_ring.mutex.unlock();
            return false;
        }
    }

    f_ring.desc[prod & f_ring.mask] = addr;
    const next = prod +% 1;
    f_ring.producer.store(next, .monotonic);
    f_ring.published_producer.store(next, .release);
    f_ring.mutex.unlock();
    counters.incFreeRingFlush();
    counters.addFreeRingFlushAddrs(1);
    return true;
}

fn enqueueFreeAddr(queue_id: u32, addr: u64, real_contexts: []types_mod.RealCtx) error{ InvalidQueue, FreeRingBackpressure }!void {
    if (queue_id >= real_contexts.len) return error.InvalidQueue;
    var retries: usize = 0;
    while (retries < MAX_ENQUEUE_RETRIES) : (retries += 1) {
        if (tryEnqueueFreeAddr(queue_id, addr, real_contexts)) return;
        std.atomic.spinLoopHint();
    }

    // 此处不要等待属主：属主可能就是调用者，
    // 在本回调自旋期间无法排空其 Fill ring。
    var f_ring = &real_contexts[queue_id].free_ring;
    while (!f_ring.mutex.tryLock()) std.atomic.spinLoopHint();
    defer f_ring.mutex.unlock();
    const used = f_ring.overflow_tail -% f_ring.overflow_head;
    if (used >= f_ring.overflow.len) return error.FreeRingBackpressure;
    f_ring.overflow[f_ring.overflow_tail % f_ring.overflow.len] = addr;
    f_ring.overflow_tail +%= 1;
    counters.incFreeRingDeferredOverflow();
    // 该地址现在归队列属主的溢出积压所有。它
    // 为可观测性而处于背压状态，但回调不得重试。
    return;
}

// 旧的按线程批量 API 保留为兼容性空操作。归还的
// 帧会立即发布，这样从不轮询 RX 的 worker 就无法
// 将另一队列的 UMEM 帧滞留在线程局部存储中。
pub fn flushLocalFreeBatch(queue_id: u32, real_contexts: []types_mod.RealCtx) void {
    _ = queue_id;
    _ = real_contexts;
}

// 确保当前队列的本地缓存已刷新（跨队列切换时调用）
pub fn ensureQueueFlushed(current_queue_id: ?u32, real_contexts: []types_mod.RealCtx) void {
    _ = current_queue_id;
    _ = real_contexts;
}

var backpressure_log_tick = std.atomic.Value(u64).init(0);

// 数据包释放回调函数，将待回收地址缓存到本地，达到批次大小或跨队列时刷入 FreeRing
pub fn packetFreeCallback(pkt: *zlink.buffer.PacketBuf, real_contexts: []types_mod.RealCtx) void {
    const free_ctx = pkt.free_ctx orelse return;
    const queue_id: u32 = pkt.owner_core;
    const addr = @as(u64, @intCast(@intFromPtr(free_ctx)));

    var retries: usize = 0;
    while (retries < 1024) : (retries += 1) {
        if (enqueueFreeAddr(queue_id, addr, real_contexts)) {
            pkt.free_ctx = null;
            return;
        } else |_| {
            counters.incFreeRingReclaimRetry();
            if (retries < 32) {
                std.atomic.spinLoopHint();
            } else {
                std.Thread.yield() catch {
                    swallowed.note(.thread_yield);
                };
            }
        }
    }

    // 当有界积压耗尽时，保持该地址可重试。
    // void 回调无法向调用者报告该错误。
    pkt.free_ctx = free_ctx;
    counters.incFreeRingReclaimTerminalFail();
    // B11-修复: 引入日志采样节流，每 1024 次输出一次，防止每包刷屏导致 IO/CPU 雪崩
    const tick = backpressure_log_tick.fetchAdd(1, .monotonic);
    if (tick % 1024 == 0) {
        std.log.err("AF_XDP FreeRing reclaim backpressure (sampled 1/1024, tick={}) queue={} addr=0x{x} err=FreeRingBackpressure", .{ tick, queue_id, addr });
    }
    return;
}

/// 显式归还 UMEM chunk 地址到队列的 FreeRing（用于异常/越界丢弃等未走 PacketBuf 释放路径的场景）
pub fn returnUmemAddr(queue_id: u32, addr: u64, real_contexts: []types_mod.RealCtx) void {
    var retries: usize = 0;
    while (retries < 1024) : (retries += 1) {
        if (enqueueFreeAddr(queue_id, addr, real_contexts)) {
            return;
        } else |_| {
            counters.incFreeRingReclaimRetry();
            if (retries < 32) {
                std.atomic.spinLoopHint();
            } else {
                std.Thread.yield() catch {
                    swallowed.note(.thread_yield);
                };
            }
        }
    }
    counters.incFreeRingReclaimTerminalFail();
    const tick = backpressure_log_tick.fetchAdd(1, .monotonic);
    if (tick % 1024 == 0) {
        std.log.err("AF_XDP returnUmemAddr backpressure (sampled 1/1024, tick={}) queue={} addr=0x{x} err=FreeRingBackpressure", .{ tick, queue_id, addr });
    }
}

// 刷新所有线程局部的 pending 缓存（用于关闭/退出时）
pub const FlushResult = struct {
    queues_seen: usize = 0,
    addresses_drained: usize = 0,
    pending_remaining: usize = 0,
    overflow_remaining: usize = 0,
    free_ring_remaining: usize = 0,
    owner_mismatches: usize = 0,

    pub fn hasRemaining(self: FlushResult) bool {
        return self.pending_remaining != 0 or self.overflow_remaining != 0 or self.free_ring_remaining != 0;
    }
};

const PendingCounts = struct { pending: usize, overflow: usize, ring: usize };

fn countPending(f_ring: *const types_mod.FreeRing) PendingCounts {
    return .{
        .pending = @intCast(f_ring.pending_tail -% f_ring.pending_head),
        .overflow = @intCast(f_ring.overflow_tail -% f_ring.overflow_head),
        .ring = @intCast(f_ring.published_producer.load(.acquire) -% f_ring.consumer.load(.acquire)),
    };
}

/// 空队列快路径内联到调用方，避免每轮 doRecvBatchPkt 承担 drainQueue 的
/// 栈帧/寄存器保存开销；仅确有 pending 时进入慢路径。
pub inline fn flushPendingForCtx(ctx: *types_mod.RealCtx) FlushResult {
    const initial = countPending(&ctx.free_ring);
    if (initial.pending == 0 and initial.overflow == 0 and initial.ring == 0) return .{};
    return drainQueueNonEmpty(ctx, initial);
}

fn drainQueue(ctx: *types_mod.RealCtx) FlushResult {
    return flushPendingForCtx(ctx);
}

fn drainQueueNonEmpty(ctx: *types_mod.RealCtx, initial: PendingCounts) FlushResult {
    types_mod.assertOwner(ctx) catch return .{ .queues_seen = 1, .owner_mismatches = 1 };

    var result = FlushResult{ .queues_seen = 1 };
    var before = initial;
    // Fill ring 可能小于延迟存储的数量，因此应重复，直到
    // 属主不再有进展。最终快照使背压
    // 可观测，而不是把不完整的冲刷当作成功。
    while (before.pending != 0 or before.overflow != 0 or before.ring != 0) {
        rx_path.flushFreeRing(ctx);
        const after = countPending(&ctx.free_ring);
        const drained = (before.pending -| after.pending) +
            (before.overflow -| after.overflow) +
            (before.ring -| after.ring);
        result.addresses_drained += drained;
        if (drained == 0) break;
        before = after;
    }

    result.pending_remaining = before.pending;
    result.overflow_remaining = before.overflow;
    result.free_ring_remaining = before.ring;
    return result;
}

pub fn flushAllPending(real_contexts: []types_mod.RealCtx) FlushResult {
    var result = FlushResult{};
    for (real_contexts) |*ctx| {
        const queue_result = drainQueue(ctx);
        result.queues_seen += queue_result.queues_seen;
        result.addresses_drained += queue_result.addresses_drained;
        result.pending_remaining += queue_result.pending_remaining;
        result.overflow_remaining += queue_result.overflow_remaining;
        result.free_ring_remaining += queue_result.free_ring_remaining;
        result.owner_mismatches += queue_result.owner_mismatches;
    }
    return result;
}

/// 只冲刷属主队列的 FreeRing（P0-CPU-OPT 2026-08-01）。
/// 原 flushAllPending 从每个 IO worker 遍历全部队列，对非属主队列的
/// published_producer/consumer 原子读命中其他 CPU 上的热缓存行，
/// 每次迭代产生 3 次跨核缓存行往返。空闲阻塞模式下每迭代 ~24µs 空转，
/// 4 个 worker 合计 9%+ CPU。属主队列的 FreeRing 由属主线程独占
/// （release callback 直接 publish 到 queue-owned FreeRing），
/// 非属主队列由各自 owner 处理，此线程冲刷是多余且昂贵的。

// 重置本地缓存状态（用于测试）
pub fn resetLocalFreeState() void {}

// 获取当前本地缓存的空闲地址数量（用于调试）
pub fn getLocalFreeCount() usize {
    return 0;
}

// 获取当前缓存所属的队列 ID（用于调试）
pub fn getLocalFreeQueueId() ?u32 {
    return null;
}

test "free_ring_manager: free ring full defers physical reclaim instead of dropping address" {
    var contexts = [_]types_mod.RealCtx{.{}};
    contexts[0].free_ring.mask = 0;
    contexts[0].free_ring.consumer.store(0, .monotonic);
    contexts[0].free_ring.producer.store(2, .monotonic);
    contexts[0].free_ring.published_producer.store(2, .monotonic);

    try enqueueFreeAddr(0, 0x1234, contexts[0..]);

    try std.testing.expectEqual(@as(u32, 0), contexts[0].free_ring.pending_head);
    try std.testing.expectEqual(@as(u32, 1), contexts[0].free_ring.pending_tail);
    try std.testing.expectEqual(@as(u64, 0x1234), contexts[0].free_ring.pending[0]);
    counters.flushAll();
}

test "free_ring_manager: free ring overflow backpressures until owner makes room" {
    var contexts = [_]types_mod.RealCtx{.{}};
    contexts[0].free_ring.mask = 0;
    contexts[0].free_ring.consumer.store(0, .monotonic);
    contexts[0].free_ring.producer.store(1, .monotonic);
    contexts[0].free_ring.published_producer.store(1, .monotonic);
    contexts[0].free_ring.pending_head = 0;
    contexts[0].free_ring.pending_tail = @intCast(contexts[0].free_ring.pending.len);

    try std.testing.expect(!tryEnqueueFreeAddr(0, 0xbeef, contexts[0..]));
    contexts[0].free_ring.consumer.store(1, .release);
    try enqueueFreeAddr(0, 0xbeef, contexts[0..]);

    counters.flushAll();
    const snapshot = counters.snapshot();
    try std.testing.expectEqual(@as(u64, 0xbeef), contexts[0].free_ring.desc[0]);
    try std.testing.expect(snapshot.free_ring_full > 0);
    try std.testing.expect(snapshot.free_ring_deferred_overflow > 0);
}

test "free_ring_manager: free ring owner path is bounded and preserves address for reclaim" {
    var contexts = [_]types_mod.RealCtx{.{}};
    contexts[0].free_ring.mask = 0;
    contexts[0].free_ring.consumer.store(0, .monotonic);
    contexts[0].free_ring.published_producer.store(1, .monotonic);
    contexts[0].free_ring.pending_tail = @intCast(contexts[0].free_ring.pending.len);

    try enqueueFreeAddr(0, 0xcafe, contexts[0..]);
    try std.testing.expectEqual(@as(u32, 1), contexts[0].free_ring.overflow_tail);
    try std.testing.expectEqual(@as(u64, 0xcafe), contexts[0].free_ring.overflow[0]);
}

test "free_ring_manager: flushAllPending drains pending overflow and FreeRing into Fill ring" {
    var contexts = [_]types_mod.RealCtx{.{}};
    var fill_prod: u32 = 0;
    var fill_cons: u32 = 0;
    var fill_flags: u32 = 0;
    var fill_desc = [_]u64{0} ** 4;
    contexts[0].owner_id = 1;
    contexts[0].queue = 0;
    contexts[0].worker_id = 0;
    contexts[0].fill_ring = .{
        .producer = &fill_prod,
        .consumer = &fill_cons,
        .desc = &fill_desc,
        .flags = &fill_flags,
        .mask = 3,
    };
    contexts[0].free_ring.mask = 1;
    contexts[0].free_ring.consumer.store(0, .monotonic);
    contexts[0].free_ring.desc[1] = 0x4444;
    contexts[0].free_ring.producer.store(2, .monotonic);
    contexts[0].free_ring.published_producer.store(2, .monotonic);
    try enqueueFreeAddr(0, 0x1111, contexts[0..]);
    contexts[0].free_ring.overflow[0] = 0x2222;
    contexts[0].free_ring.overflow_tail = 1;
    contexts[0].free_ring.consumer.store(1, .release);

    const result = flushAllPending(contexts[0..]);
    try std.testing.expect(!result.hasRemaining());
    try std.testing.expectEqual(@as(usize, 3), result.addresses_drained);
    try std.testing.expectEqual(@as(u32, 3), fill_prod);
    try std.testing.expectEqual(@as(u64, 0x1111), fill_desc[0]);
    try std.testing.expectEqual(@as(u64, 0x2222), fill_desc[1]);
    try std.testing.expectEqual(@as(u64, 0x4444), fill_desc[2]);
}

test "free_ring_manager: flushAllPending reports backlog when Fill ring cannot accept addresses" {
    var contexts = [_]types_mod.RealCtx{.{}};
    contexts[0].owner_id = 1;
    contexts[0].queue = 0;
    contexts[0].worker_id = 0;
    contexts[0].free_ring.pending[0] = 0x3333;
    contexts[0].free_ring.pending_tail = 1;

    const result = flushAllPending(contexts[0..]);
    try std.testing.expect(result.hasRemaining());
    try std.testing.expectEqual(@as(usize, 1), result.pending_remaining);
    try std.testing.expectEqual(@as(usize, 0), result.addresses_drained);
}

test "free_ring_manager: flushAllPending reports owner mismatch for a non-empty queue" {
    var contexts = [_]types_mod.RealCtx{.{}};
    contexts[0].free_ring.pending_tail = 1;

    const result = flushAllPending(contexts[0..]);
    try std.testing.expectEqual(@as(usize, 1), result.owner_mismatches);
    try std.testing.expect(!result.hasRemaining());
}

test "free_ring_manager: packet free callback ignores duplicate reclaim after successful enqueue" {
    var contexts = [_]types_mod.RealCtx{.{}};
    var pkt = zlink.buffer.PacketBuf.init(@ptrFromInt(0x1000));
    pkt.owner_core = 0;
    pkt.free_ctx = @ptrFromInt(0x2000);

    packetFreeCallback(&pkt, contexts[0..]);
    packetFreeCallback(&pkt, contexts[0..]);

    try std.testing.expectEqual(@as(u32, 1), contexts[0].free_ring.published_producer.load(.acquire));
    try std.testing.expectEqual(@as(u64, 0x2000), contexts[0].free_ring.desc[0]);
    try std.testing.expect(pkt.free_ctx == null);
    counters.flushAll();
}
