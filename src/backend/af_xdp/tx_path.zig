//! AF_XDP 发送路径实现
//! 提供 send、sendBatch、doSendBatchPkt 和 flushTxKick 等发送功能
const std = @import("std");
const config_access = @import("../../config_access.zig");
const trait = @import("../trait.zig");
const zlink = @import("zlink");
const ring_mod = @import("../../common/ring.zig");
const counters = @import("counters.zig");
const pipeline_counters = @import("../../observability/pipeline_counters.zig");
const debug = @import("debug.zig");
const sim = @import("sim.zig");
const umem = @import("umem.zig");
const types_mod = @import("types.zig");
const checksum = @import("checksum.zig");
const cfg_helpers = @import("config_helpers.zig");
const tap_mirror = @import("../../observability/tap_mirror.zig");
// 热路径 warn 统一限流（故障态下这些路径会 per-batch 刷屏）。
const rate_log = @import("../../common/rate_limit_log.zig");
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;
const CTRL_TX_THRESHOLD = types_mod.CTRL_TX_THRESHOLD;

const zero_wakeup_buf = [_]u8{0};
var tx_frame_sample_count = std.atomic.Value(u32).init(0);

/// busy-poll 模式下 TX sendto 的最小间隔。默认 50us：把“同一批 pending TX
/// 在多个 flushTxKick 调用点被重复 sendto”和 11B 小响应逐包唤醒合并到最多
/// 20k kick/s/queue；低于典型 H1 每队列响应间隔（~100us），不额外抬高延迟。
/// 设为 0 可恢复旧的“每 poll/每批都 kick”行为（仅用于 A/B 对照）。
const DEFAULT_TX_KICK_INTERVAL_US: u64 = 50;
var tx_kick_interval_ns_cache = std.atomic.Value(u64).init(std.math.maxInt(u64));

fn txKickIntervalNs() u64 {
    const cached = tx_kick_interval_ns_cache.load(.monotonic);
    if (cached != std.math.maxInt(u64)) return cached;
    var us: u64 = DEFAULT_TX_KICK_INTERVAL_US;
    if (std.c.getenv("ZLSTACK_TX_KICK_INTERVAL_US")) |raw| {
        us = std.fmt.parseInt(u64, std.mem.span(raw), 10) catch DEFAULT_TX_KICK_INTERVAL_US;
        if (us > config_access.get().tx_kick_interval_us_cap) us = config_access.get().tx_kick_interval_us_cap;
    }
    const ns = us * std.time.ns_per_us;
    tx_kick_interval_ns_cache.store(ns, .monotonic);
    return ns;
}

/// 是否到了下一次 TX sendto：达到批量阈值，或距上次 kick 超过节流间隔。
/// interval_ns == 0 时总是 kick（兼容旧行为）。
pub inline fn txKickDue(last_ns: u64, now_ns: u64, interval_ns: u64, kick_count: u32, threshold: u32) bool {
    if (interval_ns == 0) return true;
    if (kick_count >= @max(threshold, 1)) return true;
    return now_ns -% last_ns >= interval_ns;
}

inline fn markTxKick(ctx: *RealCtx, now_ns: u64) void {
    ctx.tx_kick_last_ns.store(now_ns, .monotonic);
    ctx.tx_kick_pending = false;
    ctx.tx_kick_count = 0;
}

/// 每次真正 kick 后清理批量计数；节流关闭时不读取时钟，保持旧热路径开销。
inline fn noteTxKick(ctx: *RealCtx) void {
    if (txKickIntervalNs() != 0) {
        ctx.tx_kick_last_ns.store(monotonicNowNs(), .monotonic);
    }
    ctx.tx_kick_pending = false;
    ctx.tx_kick_count = 0;
}

fn sampleTxFrame(frame: []const u8, length: usize, queue: u32) void {
    if (tap_mirror.global_tap_mirror.enabled.load(.acquire)) {
        tap_mirror.global_tap_mirror.mirrorPacket(frame[0..length]);
    }
    if (!config_access.get().debug) return;
    const sample = tx_frame_sample_count.load(.monotonic);
    if (sample >= 8 or length < 14) return;
    if (tx_frame_sample_count.fetchAdd(1, .monotonic) >= 8) return;
    const n = @min(length, @as(usize, 64));
    std.log.warn("AF_XDP_TX_FRAME sample={} q={} len={} bytes={x}", .{ sample, queue, length, frame[0..n] });
}

fn kickXsk(fd: i32, queue: u32) void {
    const rc = std.os.linux.sendto(fd, @ptrCast(&zero_wakeup_buf), 0, std.os.linux.MSG.DONTWAIT, null, 0);
    const errno = std.os.linux.errno(rc);
    if (errno != .SUCCESS and errno != .AGAIN) {
        std.log.warn("AF_XDP_TX_KICK_FAILED q={} errno={} rc={}", .{ queue, @intFromEnum(errno), @as(isize, @bitCast(rc)) });
    }
}

const RealCtx = types_mod.RealCtx;

// 记录 TX 拷贝的统计信息 (调用次数、字节数、长度分布)
inline fn recordTxCopy(len: usize) void {
    counters.recordTxCopy(len);
    counters.recordTxCopyBucket(len);
}

/// TX region 背压：检查 in-flight TX (tx_submit - cq_completion) < tx_region_chunks
/// 防止 tx_alloc_idx 环形覆盖正在被内核处理的 chunk。
///
/// 背景：TX region 是环形复用缓冲区 (tx_alloc_idx % tx_region_chunks)，不依赖
/// reclaimCompletionAddr 显式回收。但 in-flight TX (已提交未完成) 可以远大于
/// TX ring 占用 (prod - cons)：内核读 TX ring (cons++) 后延迟写 completion ring
/// (c_prod++)，期间用户态继续提交，in-flight 持续增长。如果 in-flight 超过
/// tx_region_chunks，tx_alloc_idx 绕圈覆盖正在被内核处理的 chunk → 数据损坏/系统挂起。
///
/// 此函数在 TX region 接近耗尽时触发 completion ring 回收，如果仍满则返回 false。
inline fn checkTxRegionSpace(ctx: *RealCtx, process_completion_ring_fn: *const fn () void) bool {
    const tx_alloc_c = ctx.tx_alloc_idx;
    const tx_completed_c = ctx.tx_completed_idx.load(.monotonic);
    const tx_desc_busy = tx_alloc_c -% tx_completed_c;
    // 预留 1 个 chunk 的安全余量
    if (tx_desc_busy + 1 >= ctx.tx_region_chunks) {
        // TX region 接近耗尽，触发 completion ring 回收
        process_completion_ring_fn();
        const tx_completed_c2 = ctx.tx_completed_idx.load(.monotonic);
        const tx_desc_busy2 = tx_alloc_c -% tx_completed_c2;
        if (tx_desc_busy2 + 1 >= ctx.tx_region_chunks) {
            return false; // TX region 耗尽，调用方应跳过本次提交
        }
    }
    return true;
}

// 发送单个数据包到 TX 环
pub fn send(buf: []const u8, current_ctx: *?*RealCtx, ensureLazyInitFn: *const fn () anyerror!void, process_completion_ring_fn: *const fn () void, loopback: *ring_mod.ByteRing(512 * 1024)) !usize {
    if (debug.init_stage.load(.acquire) == .sim_ready) {
        const n = loopback.write(buf);
        if (n < buf.len) {
            _ = sim.sim_tx_invalid.fetchAdd(1, .monotonic);
            return error.WouldBlock;
        }
        _ = current_ctx.*.?.tx_packets.fetchAdd(1, .monotonic);
        _ = current_ctx.*.?.tx_bytes.fetchAdd(n, .monotonic);
        sim.sim_need_wakeup.store(true, .release);
        _ = sim.sim_fill_level.fetchAdd(1, .monotonic);
        _ = sim.sim_comp_level.fetchAdd(1, .monotonic);
        return n;
    }
    if (debug.init_stage.load(.acquire) != .real_ready) {
        rate_log.warn("TX send: stage not real_ready", .{});
        return error.BackendUnavailable;
    }
    ensureLazyInitFn() catch {
        rate_log.warn("TX send: ensureLazyInit failed", .{});
        return error.BackendUnavailable;
    };
    types_mod.assertOwner(current_ctx.*.?) catch return error.BackendUnavailable;

    const tx = &current_ctx.*.?.tx_ring.?;
    const tx_cap = current_ctx.*.?.tx_entries;

    var prod = tx.producer.*;
    const cons = @atomicLoad(u32, tx.consumer, .acquire);
    const tx_occ = prod -% cons;

    if (tx_occ >= tx_cap) {
        process_completion_ring_fn();
        const cons_retry = @atomicLoad(u32, tx.consumer, .acquire);
        if (prod -% cons_retry >= tx_cap) {
            counters.incDropCount();
            counters.incTxRingFull();
            pipeline_counters.incTxInvalid();
            pipeline_counters.incTxRingFull();
            const flags = tx.flags.*;
            if ((flags & 1) != 0) {
                counters.incTxWakeupSendto();
                _ = std.os.linux.sendto(current_ctx.*.?.xsk_fd.?, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
            }
            return 0;
        }
    }

    // TX region 背压：防止 in-flight TX 超过 TX region 容量导致 chunk 覆盖
    if (!checkTxRegionSpace(current_ctx.*.?, process_completion_ring_fn)) {
        counters.incDropCount();
        pipeline_counters.incTxRingFull();
        pipeline_counters.incTxInvalid();
        return 0;
    }

    const tx_buf_idx = current_ctx.*.?.tx_region_base_chunk + (current_ctx.*.?.tx_alloc_idx % current_ctx.*.?.tx_region_chunks);

    current_ctx.*.?.tx_alloc_idx +%= 1;
    pipeline_counters.incTxAlloc();
    // TX region chunk 由 tx_alloc_idx 环形管理。
    // 它们无需 refcnt 管理。
    const frame_base = (@as(u64, tx_buf_idx) * umem.UMEM_CHUNK_SIZE);
    const addr = frame_base + umem.getUmemHeadroom();

    const chunk_end = frame_base + umem.UMEM_CHUNK_SIZE;
    if (addr + buf.len > chunk_end) {
        pipeline_counters.incTxInvalid();
        return 0;
    }

    const pkt_ptr = current_ctx.*.?.umem_map_ptr.?[addr .. addr + buf.len];
    @memcpy(pkt_ptr, buf);

    var final_len: u32 = @intCast(buf.len);
    if (final_len < 60) {
        const pad_start = addr + final_len;
        @memset(current_ctx.*.?.umem_map_ptr.?[pad_start .. pad_start + (60 - final_len)], 0);
        final_len = 60;
    }
    tx.desc[prod & tx.mask] = .{ .addr = addr, .len = final_len, .options = 0 };
    sampleTxFrame(buf, buf.len, current_ctx.*.?.queue);
    prod +%= 1;
    pipeline_counters.incTxSubmit();
    @atomicStore(u32, tx.producer, prod, .release);
    pipeline_counters.recordTxSubmitTimestamp();
    _ = current_ctx.*.?.tx_packets.fetchAdd(1, .monotonic);
    _ = current_ctx.*.?.tx_bytes.fetchAdd(buf.len, .monotonic);
    current_ctx.*.?.tx_kick_count += 1;
    if (current_ctx.*.?.tx_kick_count >= current_ctx.*.?.tx_kick_threshold) {
        current_ctx.*.?.tx_kick_pending = true;
    }
    // ZEROCOPY: 仅 use_need_wakeup=true 时需要 sendto 通知内核启动 DMA。
    // use_need_wakeup=false（busy-poll 模式，当前配置）下 NAPI 靠 IRQ 自动
    // drain TX ring，此 sendto 只触发 xsk_wakeup→napi_schedule()，而 NAPI
    // 已在跑时是 no-op —— 纯浪费：实测每个 TX 包 ~93µs（fput/安全框架
    // 内核开销），5000 rps 时 ~2900 sendto/s ≈ 27% CPU，直接钳制吞吐。
    // 突发 TX（无 RX 驱动 NAPI）由 flushTxKick 的 tx_kick_threshold 兜底。
    if (config_access.get().zero_copy and config_access.get().af_xdp_use_need_wakeup) {
        if (current_ctx.*.?.xsk_fd) |fd| {
            counters.incTxWakeupSendto();
            _ = std.os.linux.sendto(fd, @ptrCast(&zero_wakeup_buf), 0, std.os.linux.MSG.DONTWAIT, null, 0);
        }
    }
    return buf.len;
}

// 批量发送数据包到 TX 环
pub fn sendBatch(bufs: [][]const u8, current_ctx: *?*RealCtx, ensureLazyInitFn: *const fn () anyerror!void, process_completion_ring_fn: *const fn () void, loopback: *ring_mod.ByteRing(512 * 1024)) !usize {
    if (debug.init_stage.load(.acquire) == .sim_ready) {
        var count: usize = 0;
        for (bufs) |buf| {
            const n = loopback.write(buf);
            if (n < buf.len) break;
            count += 1;
            _ = current_ctx.*.?.tx_packets.fetchAdd(1, .monotonic);
            _ = current_ctx.*.?.tx_bytes.fetchAdd(buf.len, .monotonic);
        }
        if (count > 0) sim.sim_need_wakeup.store(true, .release);
        return count;
    }
    if (debug.init_stage.load(.acquire) != .real_ready) return error.BackendUnavailable;
    ensureLazyInitFn() catch return error.BackendUnavailable;
    types_mod.assertOwner(current_ctx.*.?) catch return error.BackendUnavailable;

    const tx = &current_ctx.*.?.tx_ring.?;
    const tx_cap = current_ctx.*.?.tx_entries;

    var prod = tx.producer.*;
    const cons = @atomicLoad(u32, tx.consumer, .acquire);
    var tx_avail = tx_cap -% (prod -% cons);
    if (tx_avail == 0) {
        process_completion_ring_fn();
        const cons_retry = @atomicLoad(u32, tx.consumer, .acquire);
        tx_avail = tx_cap -% (prod -% cons_retry);
        if (tx_avail == 0) {
            counters.incDropCount();
            counters.incTxRingFull();
            pipeline_counters.incTxInvalid();
            pipeline_counters.incTxRingFull();
            rate_log.warn("TX sendBatch: ring full pkts={}", .{bufs.len});
            // ring 满时无条件 sendto 通知内核 drain TX
            counters.incTxWakeupSendto();
            kickXsk(current_ctx.*.?.xsk_fd.?, current_ctx.*.?.queue);
            return 0;
        }
    }

    const batch_size = @min(bufs.len, tx_avail);
    var count: usize = 0;
    while (count < batch_size) : (count += 1) {
        const buf = bufs[count];
        // TX region 背压：防止 in-flight TX 超过 TX region 容量导致 chunk 覆盖
        if (!checkTxRegionSpace(current_ctx.*.?, process_completion_ring_fn)) {
            counters.incDropCount();
            pipeline_counters.incTxRingFull();
            pipeline_counters.incTxInvalid();
            break;
        }
        const tx_buf_idx = current_ctx.*.?.tx_region_base_chunk + (current_ctx.*.?.tx_alloc_idx % current_ctx.*.?.tx_region_chunks);

        current_ctx.*.?.tx_alloc_idx +%= 1;
        pipeline_counters.incTxAlloc();
        // TX region chunk 由 tx_alloc_idx 环形管理。
        // 它们无需 refcnt 管理。
        const frame_base = (@as(u64, tx_buf_idx) * umem.UMEM_CHUNK_SIZE);
        const addr = frame_base + umem.getUmemHeadroom();
        const chunk_end = frame_base + umem.UMEM_CHUNK_SIZE;
        if (addr + buf.len > chunk_end) {
            pipeline_counters.incTxInvalid();
            break;
        }
        const pkt_ptr = current_ctx.*.?.umem_map_ptr.?[addr .. addr + buf.len];
        @memcpy(pkt_ptr, buf);
        recordTxCopy(buf.len);
        if (buf.len >= 42) {
            std.log.debug("[TX_UMEM_COPY] q={} addr=0x{x} len={} dst_mac={x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2} dip={d}.{d}.{d}.{d} dport={d}", .{
                current_ctx.*.?.queue, addr,                                    buf.len,
                buf[0],                buf[1],                                  buf[2],
                buf[3],                buf[4],                                  buf[5],
                buf[30],               buf[31],                                 buf[32],
                buf[33],               std.mem.readInt(u16, buf[36..38], .big),
            });
        }

        var final_len: u32 = @intCast(buf.len);
        if (final_len < 60) {
            const pad_start = addr + final_len;
            @memset(current_ctx.*.?.umem_map_ptr.?[pad_start .. pad_start + (60 - final_len)], 0);
            final_len = 60;
        }
        tx.desc[prod & tx.mask] = .{ .addr = addr, .len = final_len, .options = 0 };
        sampleTxFrame(buf, buf.len, current_ctx.*.?.queue);
        prod +%= 1;
        pipeline_counters.incTxSubmit();
    }

    if (count > 0) {
        counters.incSendBatch(count);
        @atomicStore(u32, tx.producer, prod, .release);
        pipeline_counters.recordTxSubmitTimestamp();
        _ = current_ctx.*.?.tx_packets.fetchAdd(count, .monotonic);
        var total_tx_bytes: usize = 0;
        var j: usize = 0;
        while (j < count) : (j += 1) total_tx_bytes += bufs[j].len;
        _ = current_ctx.*.?.tx_bytes.fetchAdd(total_tx_bytes, .monotonic);
        current_ctx.*.?.tx_kick_count += @intCast(count);
        current_ctx.*.?.tx_kick_pending = true;
        // 自适应 TX kick：threshold 快路径保持即时。§12.67：小批次
        // count<=2 立即 kick 无去重窗口（实测占 sendto ~21%：H1 每响应
        // batch=1 一次 syscall，NAPI 运行中为 no-op wake + spinlock）；
        // 改为同受 txKickIntervalNs 窗口门控，未到期由 flushTxKick 每轮
        // 兜底（同间隔判据），延迟上界不变、突发 TX 语义保留。
        const kick_now = current_ctx.*.?.tx_kick_count >= current_ctx.*.?.tx_kick_threshold or
            (count <= 2 and blk: {
                const iv = txKickIntervalNs();
                if (iv == 0) break :blk true;
                const now_ns = monotonicNowNs();
                break :blk now_ns -% current_ctx.*.?.tx_kick_last_ns.load(.monotonic) >= iv;
            });
        if (kick_now) {
            noteTxKick(current_ctx.*.?);
            if (current_ctx.*.?.xsk_fd) |fd| {
                counters.incTxWakeupSendto();
                kickXsk(fd, current_ctx.*.?.queue);
            }
        }
    }
    return count;
}

pub fn doSendBatchPkt(pkts: []*anyopaque, current_ctx: *?*RealCtx, ensureLazyInitFn: *const fn () anyerror!void, process_completion_ring_fn: *const fn () void, loopback: *ring_mod.ByteRing(512 * 1024)) !usize {
    if (debug.init_stage.load(.acquire) == .sim_ready) {
        var count: usize = 0;
        var total_tx_bytes: usize = 0;
        for (pkts) |p| {
            const pb: *zlink.buffer.PacketBuf = @ptrCast(@alignCast(p));
            const pb_data_off = pb.data_off;
            const pb_data_len = pb.data_len;
            const pkt_ptr = pb.buf_addr[pb_data_off .. pb_data_off + pb_data_len];
            const n = loopback.write(pkt_ptr);
            if (n < pkt_ptr.len) break;
            total_tx_bytes += pb_data_len;
            count += 1;
            // 回调可能同步回收或销毁 pb。本次调用之后
            // 不得再读取已接收数据包的任何字段。
            if (pb.free_cb) |cb| cb(pb);
        }
        if (count > 0) {
            sim.sim_need_wakeup.store(true, .release);
            _ = sim.sim_fill_level.fetchAdd(@intCast(count), .monotonic);
            _ = sim.sim_comp_level.fetchAdd(@intCast(count), .monotonic);
            _ = current_ctx.*.?.tx_packets.fetchAdd(count, .monotonic);
            _ = current_ctx.*.?.tx_bytes.fetchAdd(total_tx_bytes, .monotonic);
        }
        return count;
    }

    if (debug.init_stage.load(.acquire) != .real_ready) return error.BackendUnavailable;
    ensureLazyInitFn() catch return error.BackendUnavailable;
    types_mod.assertOwner(current_ctx.*.?) catch return error.BackendUnavailable;

    const tx = &current_ctx.*.?.tx_ring.?;
    const tx_cap = current_ctx.*.?.tx_entries;
    var prod = tx.producer.*;
    const cons = @atomicLoad(u32, tx.consumer, .acquire);
    var tx_avail = tx_cap -% (prod -% cons);
    if (tx_avail == 0) {
        process_completion_ring_fn();
        const cons_retry = @atomicLoad(u32, tx.consumer, .acquire);
        tx_avail = tx_cap -% (prod -% cons_retry);
        if (tx_avail == 0) {
            counters.incDropCount();
            counters.incTxRingFull();
            pipeline_counters.incTxInvalid();
            pipeline_counters.incTxRingFull();
            rate_log.warn("TX doSendBatchPkt: ring full pkts={}", .{pkts.len});
            // ring 满时无条件 sendto 通知内核 drain TX（use_need_wakeup=false 下 flags&1 永远为 0）
            counters.incTxWakeupSendto();
            _ = std.os.linux.sendto(current_ctx.*.?.xsk_fd.?, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
            return 0;
        }
    }

    const batch_size = @min(pkts.len, tx_avail);
    var count: usize = 0;
    var total_tx_bytes: usize = 0;
    while (count < batch_size) : (count += 1) {
        const pb: *zlink.buffer.PacketBuf = @ptrCast(@alignCast(pkts[count]));
        const pb_data_off = pb.data_off;
        const pb_data_len = pb.data_len;
        var tx_addr: u64 = 0;
        const tx_len: u32 = @intCast(pb_data_len);
        total_tx_bytes += pb_data_len;
        var copied = false;
        var is_inside = false;
        if (current_ctx.*.?.umem_map_ptr) |umem_ptr| {
            const base = @intFromPtr(umem_ptr);
            const end = base + current_ctx.*.?.umem_map_size;
            const ptr = @intFromPtr(pb.buf_addr);
            const data_start = ptr + pb_data_off;
            const data_end = data_start + pb_data_len;
            if (ptr >= base and ptr < end and data_end <= end) {
                is_inside = true;
            }
        }

        if (is_inside) {
            const addr = @intFromPtr(pb.buf_addr) - @intFromPtr(current_ctx.*.?.umem_map_ptr.?);
            tx_addr = @intCast(addr + pb_data_off);
            // COPY 与 ZEROCOPY 两种模式都会把 UMEM chunk 提交到 TX
            // ring。内核在完成之前可能尚未消费/拷贝它，
            // 因此两种模式都不得在构造期间回收该 PacketBuf。
            const chunk_idx: usize = @intCast(addr >> umem.UMEM_CHUNK_SHIFT);
            if (current_ctx.*.?.packet_bufs) |pkt_bufs| {
                if (chunk_idx < pkt_bufs.len) {
                    const cur_ref = @atomicLoad(u16, &pkt_bufs[chunk_idx].refcnt, .acquire);
                    if (cur_ref == 0) {
                        // B8-防护: 严禁将 refcnt==0 (已释放/未分配) 的 chunk 提交至内核 TX 环！
                        // 强制置 1 会使完成环错误触发双重回收，破坏 Fill Ring
                        counters.incDropCount();
                        pipeline_counters.incTxInvalid();
                        // 该 chunk 在上游已被提前释放（双重回收/租约腐蚀）。此处既不提交
                        // 也不触发回调（回调会对 refcnt==0 的 chunk 二次回收），故仅记录以便
                        // 定位上游腐蚀源；否则该防护完全静默、无法与正常背压区分。
                        rate_log.warn("TX doSendBatchPkt: B8 refcnt==0 guard dropped queue={} chunk={} has_cb={}", .{ current_ctx.*.?.queue, chunk_idx, pb.free_cb != null });
                        continue;
                    }
                }
            }
            if ((pb.ol_flags & (zlink.buffer.OL_TX_UDP_CSUM | zlink.buffer.OL_TX_CSUM)) != 0 or config_access.get().offload_tx_udp_checksum) {
                checksum.fixupIpv4UdpChecksum(current_ctx.*.?.umem_map_ptr.?[tx_addr .. tx_addr + pb_data_len]);
            }
            if ((pb.ol_flags & (zlink.buffer.OL_TX_TCP_CSUM | zlink.buffer.OL_TX_CSUM)) != 0 or config_access.get().offload_tx_tcp_checksum) {
                checksum.fixupIpv4TcpChecksum(current_ctx.*.?.umem_map_ptr.?[tx_addr .. tx_addr + pb_data_len]);
            }
        } else {
            // 外部缓冲区：从 UMEM TX 区域分配
            // TX region 背压：防止 in-flight TX 超过 TX region 容量导致 chunk 覆盖
            if (!checkTxRegionSpace(current_ctx.*.?, process_completion_ring_fn)) {
                counters.incDropCount();
                pipeline_counters.incTxRingFull();
                pipeline_counters.incTxInvalid();
                break;
            }
            const tx_buf_idx = current_ctx.*.?.tx_region_base_chunk + (current_ctx.*.?.tx_alloc_idx % current_ctx.*.?.tx_region_chunks);
            current_ctx.*.?.tx_alloc_idx +%= 1;
            pipeline_counters.incTxAlloc();
            // TX region chunk 由 tx_alloc_idx 环形管理。
            // 它们无需 refcnt 管理。
            const frame_base = (@as(u64, tx_buf_idx) * umem.UMEM_CHUNK_SIZE);
            tx_addr = frame_base + umem.getUmemHeadroom();
            const chunk_end = frame_base + umem.UMEM_CHUNK_SIZE;
            if (tx_addr + pb_data_len > chunk_end) {
                pipeline_counters.incTxInvalid();
                break;
            }
            const src = pb.buf_addr[pb_data_off .. pb_data_off + pb_data_len];
            const dst = current_ctx.*.?.umem_map_ptr.?[tx_addr .. tx_addr + pb_data_len];
            @memcpy(dst, src);
            recordTxCopy(pb_data_len);
            // AF_XDP 标准 TX 描述符无校验和卸载元数据：配置/标志要求卸载时必须软件补齐，
            // 否则会发出未计算校验和的帧。
            if ((pb.ol_flags & (zlink.buffer.OL_TX_TCP_CSUM | zlink.buffer.OL_TX_CSUM)) != 0 or config_access.get().offload_tx_tcp_checksum) {
                checksum.fixupIpv4TcpChecksum(dst);
            }
            if ((pb.ol_flags & (zlink.buffer.OL_TX_UDP_CSUM | zlink.buffer.OL_TX_CSUM)) != 0 or config_access.get().offload_tx_udp_checksum) {
                checksum.fixupIpv4UdpChecksum(dst);
            }
            copied = true;
        }

        var final_tx_len = tx_len;
        if (final_tx_len < 60) {
            const pad_start = tx_addr + final_tx_len;
            @memset(current_ctx.*.?.umem_map_ptr.?[pad_start .. pad_start + (60 - final_tx_len)], 0);
            final_tx_len = 60;
        }
        tx.desc[prod & tx.mask] = .{ .addr = tx_addr, .len = final_tx_len, .options = 0 };
        sampleTxFrame(current_ctx.*.?.umem_map_ptr.?[tx_addr .. tx_addr + final_tx_len], final_tx_len, current_ctx.*.?.queue);
        prod +%= 1;
        pipeline_counters.incTxSubmit();
        if (copied) if (pb.free_cb) |cb| cb(pb);
    }
    if (count > 0) {
        counters.incSendBatch(count);
        @atomicStore(u32, tx.producer, prod, .release);
        pipeline_counters.recordTxSubmitTimestamp();
        _ = current_ctx.*.?.tx_packets.fetchAdd(count, .monotonic);
        _ = current_ctx.*.?.tx_bytes.fetchAdd(total_tx_bytes, .monotonic);
        current_ctx.*.?.tx_kick_count += @intCast(count);
        current_ctx.*.?.tx_kick_pending = true;
        // 自适应 TX kick：见 sendBatch；§12.67 小批次受同一 interval 去重。
        const kick_now = current_ctx.*.?.tx_kick_count >= current_ctx.*.?.tx_kick_threshold or
            (count <= 2 and blk: {
                const iv = txKickIntervalNs();
                if (iv == 0) break :blk true;
                const now_ns = monotonicNowNs();
                break :blk now_ns -% current_ctx.*.?.tx_kick_last_ns.load(.monotonic) >= iv;
            });
        if (kick_now) {
            noteTxKick(current_ctx.*.?);
            if (current_ctx.*.?.xsk_fd) |fd| {
                counters.incTxWakeupSendto();
                kickXsk(fd, current_ctx.*.?.queue);
            }
        }
    }
    return count;
}

// 发送 TX kick 唤醒通知，通知内核处理 TX 环中的数据
//
// 修复（2026-07-17）：
// 当 use_need_wakeup=false 时，tx_kick_pending 标志可能被 poll() 中的
// flushTxKick 提前消费。若内核首次 sendto 未实际处理 TX（NAPI 繁忙/EGAIN），
// 后续不会再有 sendto 重试，导致 TX 描述符滞留 ring 中、completion ring 永远为 0。
//
// 修复策略：在 use_need_wakeup=false 模式下，只要 TX ring 有未完成描述符
// (producer - consumer > 0)，无条件 sendto 通知内核，作为重试机制。
// use_need_wakeup=true 模式保持原有 tx_kick_pending 节流逻辑。

/// 供已解引用 ctx 的调用方（main_poll.poll 入口已 orelse 检查）直接使用：
/// 省去每轮重新读取 threadlocal `current_ctx` 与 optional 检查。
pub fn flushTxKickForCtx(ctx: *RealCtx) void {
    const fd = ctx.xsk_fd orelse return;
    const tx_ring = ctx.tx_ring orelse return;

    if (config_access.get().af_xdp_use_need_wakeup) {
        // ROOT-CAUSE-FIX v2: 直接检查 TX ring 是否有待发送描述符。
        // 之前依赖 tx_kick_pending 标志，但该标志在 doSendBatchPkt 中设置，
        // 而 flushTxKick 在 poll() 中先于 doSendBatchPkt 调用，
        // 导致 tx_kick_pending 在 flushTxKick 检查时始终为 false。
        // 即使下一轮 poll 应该看到，但 tx_kick_pending 可能被其他路径清除。
        // 修复：直接检查 TX ring producer-consumer，有待发送包则无条件 sendto()。
        const t_prod = tx_ring.producer.*;
        const t_cons = @atomicLoad(u32, tx_ring.consumer, .acquire);
        const tx_pending = t_prod -% t_cons;
        if (tx_pending == 0) return; // TX ring 空，无需唤醒
        noteTxKick(ctx);
    } else {
        // busy-poll 模式：TX ring 有未完成描述符则 sendto 通知内核处理 TX
        // RX NAPI 唤醒由驱动/内核在忙轮询中自动处理，无需 sendto
        //
        // ZEROCOPY 关键修复（2026-07-30）：
        // ZEROCOPY 模式下，TX region chunk 被 NIC DMA 占用直到 completion 到达。
        // 如果 sendto 延迟（等待 16 个包累积），chunk 持续堆积导致 TX region 耗尽。
        // COPY 模式下不影响：内核 sendto 时立即拷贝数据并推进 consumer，chunk 即时复用。
        // 修复：ZEROCOPY 模式下 threshold=1，有任何 pending 立即 sendto 通知内核启动 DMA。
        // sendto 开销 ~1-5us，1000 QPS 下 1000 sendto/s = 1-5ms/s = 0.1-0.5% CPU，可接受。
        const t_prod = tx_ring.producer.*;
        const t_cons = @atomicLoad(u32, tx_ring.consumer, .acquire);
        const tx_pending = t_prod -% t_cons;
        // P0-CPU-OPT 2026-08-01: ZEROCOPY 下 threshold 从 1 恢复为 16。
        // threshold=1 意味着每个 TX 包一次 sendto（~93µs 内核开销含安全框架），
        // 5000 rps 时 ~2500 sendto/s ≈ 27% CPU，直接钳制吞吐（实测上限 ~6000/s）。
        // use_need_wakeup=false 下 NAPI 靠 IRQ 自动 drain TX ring：对称 HTTP
        // 流量中每个请求（RX）都会调度 NAPI 处理 TX，响应无需用户 kick 即发送。
        // 原 threshold=1 是 2026-07-30 为缓解 NAPI 停摆期 TX region 耗尽而设；
        // NAPI 停摆已有 idle 1s sendto 安全网 + checkAndRestoreXskMapEntries 兜底，
        // threshold=16 仅作为突发 TX（无 RX 驱动）的安全网，开销降 16x。
        if (tx_pending == 0) return;
        // P1-opt: 默认按 50us 时间窗合并同一批 pending TX 的重复 sendto；
        // 可用 ZLSTACK_TX_KICK_INTERVAL_US 覆盖（0=旧的每 poll 立即 kick）。
        // 配合移除 count<=2 逐包 kick，降低 H1 11B 小响应的唤醒/syscall 次数。
        const interval_ns = txKickIntervalNs();
        if (interval_ns == 0) {
            ctx.tx_kick_pending = false;
            ctx.tx_kick_count = 0;
        } else {
            const now_ns = monotonicNowNs();
            const last_ns = ctx.tx_kick_last_ns.load(.monotonic);
            if (!txKickDue(last_ns, now_ns, interval_ns, ctx.tx_kick_count, ctx.tx_kick_threshold)) return;
            markTxKick(ctx, now_ns);
        }
    }

    counters.incTxWakeupSendto();
    const rc = std.os.linux.sendto(fd, @ptrCast(&[_]u8{0}), 0, std.os.linux.MSG.DONTWAIT, null, 0);
    const eno = std.os.linux.errno(rc);
    if (eno != .SUCCESS and eno != .AGAIN) {
        rate_log.warn("AF_XDP TX flushTxKick sendto rc={} errno={}", .{
            @as(isize, @bitCast(rc)),
            @intFromEnum(eno),
        });
    }
}

pub fn flushTxKick(current_ctx: *?*RealCtx) void {
    const ctx = current_ctx.* orelse return;
    flushTxKickForCtx(ctx);
}

test "tx_path: txKickDue batches by threshold or interval" {
    // interval=0 保持旧行为：总是 kick
    try @import("std").testing.expect(txKickDue(100, 101, 0, 0, 16));
    // 未到阈值且未到时间：不 kick
    try @import("std").testing.expect(!txKickDue(100_000, 150_000, 100_000, 3, 16));
    // 达到批量阈值：立即 kick
    try @import("std").testing.expect(txKickDue(100_000, 101_000, 100_000, 16, 16));
    // 距上次 kick 超过间隔：兜底 kick（即使批量未满）
    try @import("std").testing.expect(txKickDue(100_000, 200_000, 100_000, 1, 16));
}
