//! AF_XDP 接收路径实现
//! 提供 recv、recvBatch、flushFreeRing 和 doRecvBatchPkt 等接收功能
const std = @import("std");
const config_access = @import("../../config_access.zig");
const trait = @import("../trait.zig");
const zlink = @import("zlink");
const ring_mod = @import("../../common/ring.zig");
const counters = @import("counters.zig");
const ring = @import("ring.zig");
const sim = @import("sim.zig");
const debug = @import("debug.zig");
const umem = @import("umem.zig");
const types_mod = @import("types.zig");
const tap_mirror = @import("../../observability/tap_mirror.zig");
const free_ring_manager = @import("free_ring_manager.zig");
const main = @import("main.zig");
// 热路径 warn 统一限流（故障态下这些路径会 per-batch 刷屏）。
const rate_log = @import("../../common/rate_limit_log.zig");

const zero_wakeup_buf = [_]u8{0};
// 按线程的采样计数器：RX 快路径不得跨队列共享缓存行，
// 每个 IO 线程只记录最初的若干帧。
threadlocal var rx_frame_sample_count: u32 = 0;
threadlocal var rx_tcp_sample_count: u32 = 0;
var rx_chunk_claim_sample_count = std.atomic.Value(u32).init(0);
// P2-fix: RX 描述符越界 err 日志采样节流（1/1024）。异常/损坏描述符洪泛下逐包
// std.log.err 会刷屏并干扰真实告警；采样后首条仍会打印，累计计数通过
// counters.incDropCount 与 PIPELINE_AF_XDP 暴露。
var rx_descriptor_oob_sample_count = std.atomic.Value(u64).init(0);

const RealCtx = types_mod.RealCtx;

fn boundedRxBatchSize(available: u32, output_slots: u32, fill_used: u32, fill_capacity: u32) u32 {
    const fill_free_slots = fill_capacity -% fill_used;
    if (fill_free_slots == 0) return 0;
    return @min(available, @min(output_slots, fill_free_slots));
}

/// 为新 RX 租约认领一个 PacketBuf，且不覆盖活跃的协议
/// 视图。PacketBuf.refcnt 是现有 ABI 的一部分，因此认领使用与
/// AF_XDP 完成回收相同的原子 u16 语义。
fn claimRxPacketBuf(pb: *zlink.buffer.PacketBuf) bool {
    var old = @atomicLoad(u16, &pb.refcnt, .acquire);
    while (old == 0) {
        if (@cmpxchgWeak(u16, &pb.refcnt, 0, 1, .acq_rel, .acquire) == null) return true;
        old = @atomicLoad(u16, &pb.refcnt, .acquire);
    }
    return false;
}

test "rx_path: RX PacketBuf claim only admits a released chunk" {
    var bytes: [64]u8 = undefined;
    var pb = zlink.buffer.PacketBuf.init(&bytes);
    @atomicStore(u16, &pb.refcnt, 0, .release);
    try std.testing.expect(claimRxPacketBuf(&pb));
    try std.testing.expectEqual(@as(u16, 1), @atomicLoad(u16, &pb.refcnt, .acquire));
    try std.testing.expect(!claimRxPacketBuf(&pb));
    @atomicStore(u16, &pb.refcnt, 0, .release);
    try std.testing.expect(claimRxPacketBuf(&pb));
}

// 从 RX 环接收单个数据包 (委托给 recvBatch)
pub fn recv(out: []u8, current_ctx: *?*RealCtx, ensureLazyInitFn: *const fn () anyerror!void, loopback: *ring_mod.ByteRing(512 * 1024)) !usize {
    var batch = [_][]u8{out};
    var lens = [_]usize{0};
    const n = try recvBatch(batch[0..], lens[0..], current_ctx, ensureLazyInitFn, loopback);
    return if (n > 0) lens[0] else 0;
}

// 从 RX 环批量接收数据包 (支持模拟模式和真实模式)
pub fn recvBatch(out: [][]u8, out_lens: []usize, current_ctx: *?*RealCtx, ensureLazyInitFn: *const fn () anyerror!void, loopback: *ring_mod.ByteRing(512 * 1024)) !usize {
    if (debug.init_stage.load(.acquire) == .sim_ready) {
        var count: usize = 0;
        for (out, 0..) |buf, i| {
            const n = loopback.read(buf);
            if (n == 0) break;
            out_lens[i] = n;
            count += 1;
            counters.incRxPackets();
            _ = current_ctx.*.?.rx_packets.fetchAdd(1, .monotonic);
            _ = current_ctx.*.?.rx_bytes.fetchAdd(n, .monotonic);
        }
        if (count > 0) sim.sim_need_wakeup.store(false, .release);
        return count;
    }
    if (debug.init_stage.load(.acquire) != .real_ready) return error.BackendUnavailable;
    ensureLazyInitFn() catch return error.BackendUnavailable;
    types_mod.assertOwner(current_ctx.*.?) catch return error.BackendUnavailable;

    const rx = &current_ctx.*.?.rx_ring.?;
    const fill = &current_ctx.*.?.fill_ring.?;

    var cons = rx.consumer.*;
    const prod = @atomicLoad(u32, rx.producer, .acquire);

    const avail = prod -% cons;
    if (avail == 0) return 0;

    const fill_used = @atomicLoad(u32, fill.producer, .acquire) -% @atomicLoad(u32, fill.consumer, .acquire);
    const fill_free_slots = (fill.mask + 1) -% fill_used;
    // 每个已消费的 RX 描述符都必须有一个对应的 FillRing 槽位，
    // 才能被归还。绝不要覆盖内核拥有的 FillRing 条目。
    if (fill_free_slots == 0) {
        counters.incFillRingStarve();
        return 0;
    }
    const batch_size = boundedRxBatchSize(avail, @intCast(out.len), fill_used, fill.mask + 1);

    var i: u32 = 0;
    var valid_count: usize = 0;
    var total_rx_bytes: usize = 0;
    while (i < batch_size) : (i += 1) {
        const desc = rx.desc[(cons + i) & rx.mask];

        // 预取描述符地址（提前 2 个描述符）
        if (i + 2 < batch_size) {
            const next_desc2 = rx.desc[(cons + i + 2) & rx.mask];
            @prefetch(current_ctx.*.?.umem_map_ptr.? + next_desc2.addr, .{ .cache = .data, .rw = .read, .locality = 3 });
        }
        // 预取当前数据包数据（提前 1 个描述符）
        if (i + 1 < batch_size) {
            const next_desc = rx.desc[(cons + i + 1) & rx.mask];
            @prefetch(current_ctx.*.?.umem_map_ptr.? + next_desc.addr, .{ .cache = .data, .rw = .read, .locality = 2 });
        }

        const len = @min(desc.len, @as(u32, @intCast(out[valid_count].len)));
        // 边界检查: 防止 desc.addr + desc.len 越界 UMEM 映射区
        if (desc.addr + desc.len > current_ctx.*.?.umem_map_size) {
            counters.incDropCount();
            continue;
        }
        const pkt_ptr = current_ctx.*.?.umem_map_ptr.?[desc.addr .. desc.addr + desc.len];
        @memcpy(out[valid_count][0..len], pkt_ptr[0..len]);
        out_lens[valid_count] = len;
        valid_count += 1;
        total_rx_bytes += len;
    }

    cons +%= batch_size;
    @atomicStore(u32, rx.consumer, cons, .release);
    counters.addRxPackets(batch_size);
    _ = current_ctx.*.?.rx_packets.fetchAdd(valid_count, .monotonic);
    _ = current_ctx.*.?.rx_bytes.fetchAdd(total_rx_bytes, .monotonic);

    // Fill ring 回收所有已消费的描述符地址（包括被丢弃的）
    var f_prod = fill.producer.*;
    i = 0;
    while (i < batch_size) : (i += 1) {
        const desc = rx.desc[(cons -% batch_size +% i) & rx.mask];
        fill.desc[(f_prod + i) & fill.mask] = desc.addr;
    }
    f_prod +%= batch_size;
    @atomicStore(u32, fill.producer, f_prod, .release);
    var returned: u32 = 0;
    while (returned < batch_size) : (returned += 1) counters.incRxChunkFillReturn();

    return valid_count;
}

test "rx_path: RX batch stops before a full FillRing and preserves available capacity" {
    try std.testing.expectEqual(@as(u32, 0), boundedRxBatchSize(4, 4, 4, 4));
    try std.testing.expectEqual(@as(u32, 2), boundedRxBatchSize(4, 4, 2, 4));
    try std.testing.expectEqual(@as(u32, 1), boundedRxBatchSize(4, 1, 0, 4));
}

// 将 FreeRing 中的数据地址刷入 Fill Ring，补充空闲缓冲区
pub inline fn flushFreeRing(ctx: *RealCtx) void {
    types_mod.assertOwner(ctx) catch {
        std.log.err("flushFreeRing: queue owner mismatch queue={}", .{ctx.queue});
        return;
    };
    const fill = ctx.fill_ring orelse return;
    var f_ring = &ctx.free_ring;
    while (!f_ring.mutex.tryLock()) std.atomic.spinLoopHint();
    defer f_ring.mutex.unlock();
    const f_prod = @atomicLoad(u32, fill.producer, .acquire);
    const f_cons = @atomicLoad(u32, fill.consumer, .acquire);
    const fill_avail = (fill.mask + 1) -% (f_prod -% f_cons);
    if (fill_avail == 0) return;

    var written: u32 = 0;
    while (written < fill_avail and f_ring.pending_head != f_ring.pending_tail) : (written += 1) {
        const addr = f_ring.pending[f_ring.pending_head % f_ring.pending.len];
        fill.desc[(f_prod +% written) & fill.mask] = addr;
        f_ring.pending_head +%= 1;
    }

    while (written < fill_avail and f_ring.overflow_head != f_ring.overflow_tail) : (written += 1) {
        const addr = f_ring.overflow[f_ring.overflow_head % f_ring.overflow.len];
        fill.desc[(f_prod +% written) & fill.mask] = addr;
        f_ring.overflow_head +%= 1;
    }

    const cons = f_ring.consumer.load(.acquire);
    const prod = f_ring.published_producer.load(.acquire);
    const avail = prod -% cons;
    const ring_batch = @min(avail, fill_avail - written);
    var i: u32 = 0;
    while (i < ring_batch) : (i += 1) {
        const addr = f_ring.desc[(cons +% i) & f_ring.mask];
        fill.desc[(f_prod +% written +% i) & fill.mask] = addr;
    }
    written += ring_batch;
    if (written == 0) return;

    @atomicStore(u32, fill.producer, f_prod +% written, .release);
    var returned: u32 = 0;
    while (returned < written) : (returned += 1) counters.incRxChunkFillReturn();
    f_ring.consumer.store(cons +% ring_batch, .release);

    if (written >= ring.FREE_RING_KICK_THRESHOLD) {
        // 性能调优（2026-06-15）：busy-poll 模式下跳过 sendto 唤醒 syscall
        // busy-poll 模式下内核侧不会设置 XDP_WAKEUP_RX 标志，sendto 不会触发唤醒
        if (config_access.get().af_xdp_use_need_wakeup) {
            const flags = fill.flags.*;
            if ((flags & 1) != 0) {
                counters.incPollNeedWakeup();
                _ = std.os.linux.sendto(ctx.xsk_fd.?, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
            }
        }
    }
}

// 批量接收数据包并返回 PacketBuf 指针数组 (核心实现)
// flush_fn: 回调函数，用于在接收前刷新本地 free ring 缓存
fn dropFrameInfo(frame: []const u8) struct { sport: u16, seq: u32, flags: u8 } {
    if (frame.len < 54 or frame[12] != 0x08 or frame[13] != 0x00 or frame[23] != 6) return .{ .sport = 0, .seq = 0, .flags = 0 };
    const ihl: usize = @as(usize, frame[14] & 0x0f) * 4;
    if (ihl < 20 or frame.len < 14 + ihl + 20) return .{ .sport = 0, .seq = 0, .flags = 0 };
    const off = 14 + ihl;
    return .{
        .sport = (@as(u16, frame[off]) << 8) | frame[off + 1],
        .seq = std.mem.readInt(u32, frame[off + 4 ..][0..4], .big),
        .flags = frame[off + 13],
    };
}

var rx_drop_diag_oob = std.atomic.Value(u32).init(0);
var rx_drop_diag_bounds = std.atomic.Value(u32).init(0);
var rx_drop_diag_dup = std.atomic.Value(u32).init(0);
var rx_drop_diag_claim = std.atomic.Value(u32).init(0);

pub fn doRecvBatchPkt(
    out: []*anyopaque,
    current_ctx: *?*RealCtx,
    flush_fn: *const fn (u32) void,
    loopback: *ring_mod.ByteRing(512 * 1024),
) !usize {
    if (debug.init_stage.load(.acquire) == .sim_ready) {
        var count: usize = 0;
        while (count < out.len) : (count += 1) {
            const pb = &current_ctx.*.?.packet_bufs.?[count % 1024];
            if (!claimRxPacketBuf(pb)) break;
            const pkt_ptr = pb.buf_addr[pb.data_off..pb.buf_len];
            const n = loopback.read(pkt_ptr);
            if (n == 0) {
                @atomicStore(u16, &pb.refcnt, 0, .release);
                break;
            }
            pb.data_len = @intCast(n);
            out[count] = pb;
            counters.incRxPackets();
            _ = current_ctx.*.?.rx_packets.fetchAdd(1, .monotonic);
            _ = current_ctx.*.?.rx_bytes.fetchAdd(n, .monotonic);
        }
        if (count > 0) sim.sim_need_wakeup.store(false, .release);
        return count;
    }

    if (current_ctx.*.?.rx_ring == null) return 0;

    const ctx = current_ctx.*.?;
    types_mod.assertOwner(ctx) catch return error.BackendUnavailable;
    // 接收前刷新本地 free ring 缓存（由调用者确保已正确设置）
    flush_fn(ctx.queue);
    const rx = &ctx.rx_ring.?;
    const fill = &ctx.fill_ring.?;
    const packet_bufs = ctx.packet_bufs.?;
    const r_cons = @atomicLoad(u32, rx.consumer, .acquire);
    const r_prod = @atomicLoad(u32, rx.producer, .acquire);

    const available = r_prod -% r_cons;
    // 诊断日志：输出前 10 次 empty poll 的 RX ring 状态
    if (available == 0) {
        counters.incRecvEmptyPoll();
        if (counters.g_recv_empty_polls.load(.monotonic) <= 10) {
            std.log.info("doRecvBatchPkt: RX empty queue={} r_prod={} r_cons={} fill_prod={} fill_cons={}", .{ ctx.queue, r_prod, r_cons, fill.producer.*, fill.consumer.* });
        }
        return 0;
    }
    var batch_size: usize = 0;
    const f_prod = @atomicLoad(u32, fill.producer, .acquire);
    const f_cons = @atomicLoad(u32, fill.consumer, .acquire);
    const fill_used = f_prod -% f_cons;
    const fill_capacity = fill.mask + 1;
    const fill_free_slots = fill_capacity -% fill_used;

    const free_prod = ctx.free_ring.published_producer.load(.acquire);
    const free_cons = ctx.free_ring.consumer.load(.acquire);
    const free_avail = free_prod -% free_cons;

    if (fill_free_slots >= 256 and available > 0) {
        counters.incFillRingFlushNeeded();
        if (free_avail > 0) {
            flushFreeRing(ctx);
        }
    }
    // Fill Ring 可用条目过低时，从 fill_reserve_next 紧急补充未使用的 RX region chunk
    if (fill_used < 256 and available > 0) {
        const reserve = ctx.fill_reserve_next;
        const tx_base = ctx.tx_region_base_chunk;
        if (reserve < tx_base) {
            const r2_prod = @atomicLoad(u32, fill.producer, .acquire);
            const r2_cons = @atomicLoad(u32, fill.consumer, .acquire);
            const free_slots = fill_capacity -% (r2_prod -% r2_cons);
            if (free_slots > 0) {
                const to_refill = @min(free_slots, tx_base - reserve);
                var fi: u32 = 0;
                while (fi < to_refill) : (fi += 1) {
                    const chunk_idx = reserve + fi;
                    const fill_addr = (@as(u64, chunk_idx) * umem.UMEM_CHUNK_SIZE) + umem.getUmemHeadroom();
                    fill.desc[(r2_prod + fi) & fill.mask] = fill_addr;
                }
                @atomicStore(u32, fill.producer, r2_prod +% to_refill, .release);
                ctx.fill_reserve_next += to_refill;
                const prev_peak = ctx.fill_reserve_peak.load(.monotonic);
                if (ctx.fill_reserve_next > prev_peak) {
                    _ = ctx.fill_reserve_peak.cmpxchgStrong(prev_peak, ctx.fill_reserve_next, .monotonic, .monotonic);
                }
                ctx.fill_low_log_tick +%= 1;
                if (ctx.fill_low_log_tick % 128 == 0) {
                    std.log.warn("doRecvBatchPkt: Fill Ring reserve replenished {d} chunks (next={d})", .{ to_refill, ctx.fill_reserve_next });
                }
            }
        }
    }
    const n = @min(available, @as(u32, @intCast(out.len)));

    var batch_bytes: usize = 0;
    var valid_count: usize = 0;
    // 跟踪本批次已交付的 pb_idx，防止同一个 PacketBuf 被多次交付
    // P3-18-fix: 引入 512 位快速位过滤器 (seen_filter)，95%+ 情况下 1 次位运算即可判定无重复，消除 O(N^2) 线性扫描
    var seen_filter: [8]u64 = [_]u64{0} ** 8;
    var seen_pb_idxs: [256]u64 = undefined;
    var seen_count: usize = 0;
    while (batch_size < n) : (batch_size += 1) {
        const idx = (r_cons +% @as(u32, @intCast(batch_size))) & rx.mask;
        if (batch_size + 2 < n) {
            const pf_idx = (r_cons +% @as(u32, @intCast(batch_size + 2))) & rx.mask;
            const next_desc = rx.desc[pf_idx];
            @prefetch(ctx.umem_map_ptr.? + next_desc.addr, .{ .cache = .data, .rw = .read, .locality = 3 });
        }
        const desc = rx.desc[idx];
        const pb_idx = desc.addr >> umem.UMEM_CHUNK_SHIFT;
        // 边界检查: 防止 pb_idx 越界 packet_bufs 数组
        if (pb_idx >= packet_bufs.len) {
            counters.incDropCount();
            const diag_n = rx_drop_diag_oob.fetchAdd(1, .monotonic);
            if (diag_n < 16) std.log.warn("AFXDP_RX_DROP|reason=oob|q={d}|pb_idx={d}|addr=0x{x}|len={d}", .{ ctx.queue, pb_idx, desc.addr, desc.len });
            const oob_tick = rx_descriptor_oob_sample_count.fetchAdd(1, .monotonic);
            if (oob_tick % 1024 == 0) {
                std.log.err("AF_XDP RX descriptor address out of UMEM bounds (sampled 1/1024, oob_total={}) addr=0x{x} pb_idx={} max={}", .{ oob_tick + 1, desc.addr, pb_idx, packet_bufs.len });
            }
            const chunk_base_addr = (@as(u64, pb_idx) << umem.UMEM_CHUNK_SHIFT) + umem.getUmemHeadroom();
            if (chunk_base_addr < ctx.umem_map_size) {
                free_ring_manager.returnUmemAddr(ctx.queue, chunk_base_addr, main.real_contexts);
            }
            continue;
        }
        // 边界检查: 防止 desc.addr + desc.len 越界 UMEM 映射区
        if (desc.addr + desc.len > ctx.umem_map_size) {
            counters.incDropCount();
            const diag_n = rx_drop_diag_bounds.fetchAdd(1, .monotonic);
            if (diag_n < 16) std.log.warn("AFXDP_RX_DROP|reason=bounds|q={d}|pb_idx={d}|addr=0x{x}|len={d}", .{ ctx.queue, pb_idx, desc.addr, desc.len });
            // 修复 B5: 将有效的 UMEM chunk 基地址安全归还至 FreeRing，避免 Fill Ring 枯竭
            const chunk_base_addr = (@as(u64, pb_idx) << umem.UMEM_CHUNK_SHIFT) + umem.getUmemHeadroom();
            free_ring_manager.returnUmemAddr(ctx.queue, chunk_base_addr, main.real_contexts);
            continue;
        }
        // 重复检测: 先做 512-bit 快速位过滤；仅在命中位时进行严格线性比对
        const f_bit: usize = @as(usize, @intCast(pb_idx & 511));
        const f_word = f_bit >> 6;
        const f_mask = @as(u64, 1) << @intCast(f_bit & 63);
        var is_dup = false;
        if ((seen_filter[f_word] & f_mask) != 0) {
            for (seen_pb_idxs[0..seen_count]) |seen| {
                if (seen == pb_idx) {
                    is_dup = true;
                    break;
                }
            }
        } else {
            seen_filter[f_word] |= f_mask;
        }
        if (is_dup) {
            // 第一个描述符拥有唯一的回收能力。再次归还
            // 此地址会发布重复的 FillRing 条目。
            counters.incRxChunkDuplicate();
            counters.incDropCount();
            const diag_n = rx_drop_diag_dup.fetchAdd(1, .monotonic);
            if (diag_n < 16) {
                const frame = ctx.umem_map_ptr.?[desc.addr .. desc.addr + desc.len];
                const fi = dropFrameInfo(frame);
                std.log.warn("AFXDP_RX_DROP|reason=duplicate|q={d}|pb_idx={d}|addr=0x{x}|len={d}|port={d}|seq={d}|flags=0x{x}", .{ ctx.queue, pb_idx, desc.addr, desc.len, fi.sport, fi.seq, fi.flags });
            }
            continue;
        }
        if (seen_count < seen_pb_idxs.len) {
            seen_pb_idxs[seen_count] = pb_idx;
            seen_count += 1;
        }
        const pb = &packet_bufs[pb_idx];
        if (!claimRxPacketBuf(pb)) {
            // 活跃的 PacketBuf 的协议视图绝不能被覆盖。
            // 旧租约保留唯一的回收能力；再次发布
            // 此地址会产生重复的 FillRing 条目。
            counters.incRxChunkClaimFail();
            const diag_n = rx_drop_diag_claim.fetchAdd(1, .monotonic);
            if (diag_n < 16) {
                const frame = ctx.umem_map_ptr.?[desc.addr .. desc.addr + desc.len];
                const fi = dropFrameInfo(frame);
                std.log.warn("AFXDP_RX_DROP|reason=claim|q={d}|pb_idx={d}|addr=0x{x}|len={d}|port={d}|seq={d}|flags=0x{x}|refcnt={d}", .{ ctx.queue, pb_idx, desc.addr, desc.len, fi.sport, fi.seq, fi.flags, @atomicLoad(u16, &pb.refcnt, .acquire) });
            }
            const claim_sample = rx_chunk_claim_sample_count.fetchAdd(1, .monotonic);
            // 每 64 次采样一次，再叠加秒级限流防止多队列同时刷屏。
            if (claim_sample % 64 == 0) {
                rate_log.warn("RX_CHUNK_CLAIM_FAIL q={} pb_idx={} refcnt={} addr=0x{x} owner_core={} lease_q={} lease_gen={} lease_id={} free_cb={} free_ctx=0x{x} fill_lvl={d}", .{
                    ctx.queue,          pb_idx,                                       @atomicLoad(u16, &pb.refcnt, .acquire),                       desc.addr,
                    pb.owner_core,      pb.lease_queue,                               pb.lease_generation,                                          pb.lease_id,
                    pb.free_cb != null, if (pb.free_ctx) |fc| @intFromPtr(fc) else 0, if (ctx.fill_ring) |f| (f.producer.* -% f.consumer.*) else 0,
                });
            }
            counters.incDropCount();
            continue;
        }
        pb.data_off = @intCast(desc.addr & umem.UMEM_CHUNK_MASK);
        pb.data_len = @intCast(desc.len);
        // Fix: 必须设置 lease_queue 和 owner_core，否则 ingestPacketBatch 中的
        // `if (pkt.lease_queue != self.queue_id) continue` 会因过期值跳过所有包。
        // 原代码未设置这两个字段，导致首批包（默认 0）处理后，后续包全部被跳过，
        // 造成 af_xdp_rx 增加但 zlink_rx 不增加，系统在初始突发后完全停滞。
        pb.lease_queue = @intCast(ctx.queue);
        pb.owner_core = @intCast(ctx.queue);
        // recvBatchPkt 返回直接由该 UMEM 描述符支撑的 PacketBuf。
        // zero_copy 标志启用物理 UMEM 直接传输，
        // 并且 typed_rx_zero_copy 将该 UMEM 缓冲直接透传给
        // App Engine，无需中间 @memcpy。保留值回收
        // 能力，使终端释放回调恰好一次地通过
        // QueueOwner FreeRing 归还此描述符。
        pb.free_ctx = @ptrFromInt(desc.addr);

        if (config_access.get().debug) {
            const sample = rx_frame_sample_count;
            rx_frame_sample_count +%= 1;
            if (sample < 8) {
                const sample_len = @min(@as(usize, desc.len), @as(usize, 64));
                std.log.warn("AF_XDP_RX_FRAME sample={} q={} len={} bytes={x}", .{ sample, ctx.queue, desc.len, ctx.umem_map_ptr.?[desc.addr .. desc.addr + sample_len] });
            }
        }
        const frame = ctx.umem_map_ptr.?[desc.addr .. desc.addr + desc.len];
        @import("../../common/rx_retrans_trace.zig").observe(0, frame);
        if (tap_mirror.global_tap_mirror.enabled.load(.acquire)) {
            tap_mirror.global_tap_mirror.mirrorPacket(frame);
        }
        if (config_access.get().debug and desc.len >= 54 and frame[12] == 0x08 and frame[13] == 0x00 and frame[23] == 6) {
            const tcp_sample = rx_tcp_sample_count;
            rx_tcp_sample_count +%= 1;
            if (tcp_sample < 8) {
                std.log.warn("AF_XDP_RX_TCP sample={} q={} len={} bytes={x}", .{ tcp_sample, ctx.queue, desc.len, frame[0..@min(frame.len, 64)] });
            }
        }

        out[valid_count] = pb;
        valid_count += 1;
        batch_bytes += desc.len;
    }

    if (batch_size > 0) {
        counters.incRecvBatch(valid_count);
        @atomicStore(u32, rx.consumer, r_cons +% @as(u32, @intCast(batch_size)), .release);
        counters.addRxPackets(valid_count);
        _ = current_ctx.*.?.rx_packets.fetchAdd(valid_count, .monotonic);
        _ = current_ctx.*.?.rx_bytes.fetchAdd(batch_bytes, .monotonic);
    }

    return valid_count;
}
