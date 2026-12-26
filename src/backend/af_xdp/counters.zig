//! AF_XDP 全局计数器定义
//! 包含接收、发送、轮询、拷贝、丢包等各项性能计数器
const std = @import("std");

// 每线程本地计数器缓存（减少原子操作开销）
// 每 N 次更新后批量刷入全局原子计数器
const FLUSH_THRESHOLD: usize = 128;

// ============================================================================
// 已有本地缓存的计数器
// ============================================================================
threadlocal var tl_rx_seen_packets: usize = 0;
threadlocal var tl_g_drop_count: usize = 0;
threadlocal var tl_g_tx_copy_calls: usize = 0;
threadlocal var tl_g_tx_copy_bytes: usize = 0;
threadlocal var tl_g_recv_batch_calls: usize = 0;
threadlocal var tl_g_recv_batch_pkts: usize = 0;
threadlocal var tl_g_send_batch_calls: usize = 0;
threadlocal var tl_g_send_batch_pkts: usize = 0;

// ============================================================================
// 新增：高频 poll 计数器本地缓存
// ============================================================================
threadlocal var tl_g_poll_calls: u64 = 0;
threadlocal var tl_g_poll_sys_calls: u64 = 0;
threadlocal var tl_g_poll_sys_time_total_ns: u64 = 0;
threadlocal var tl_g_poll_wake_count: u64 = 0;
threadlocal var tl_g_empty_wakeup_count: u64 = 0;
threadlocal var tl_g_poll_need_wakeup_calls: u64 = 0;

// ============================================================================
// 新增：高频 ring 事件计数器本地缓存
// ============================================================================
threadlocal var tl_g_recv_empty_polls: u64 = 0;
threadlocal var tl_g_fill_ring_starve: u64 = 0;
threadlocal var tl_g_fill_ring_flush_needed: u64 = 0;
threadlocal var tl_g_free_ring_flush_calls: u64 = 0;
threadlocal var tl_g_free_ring_flush_addrs: u64 = 0;
threadlocal var tl_g_free_ring_kick_calls: u64 = 0;
threadlocal var tl_g_free_ring_full: u64 = 0;
threadlocal var tl_g_free_ring_deferred_overflow: u64 = 0;
// CQ 背压退化可观测：FreeRing 回收重试循环（1024 次 spin/yield）的累计重试次数
// 与终态失败次数（重试耗尽后放弃归还被 backpressure 的 UMEM chunk）。
threadlocal var tl_g_free_ring_reclaim_retries: u64 = 0;
threadlocal var tl_g_free_ring_reclaim_terminal_fail: u64 = 0;
threadlocal var tl_g_completion_reclaimed: u64 = 0;
threadlocal var tl_g_tx_ring_full: u64 = 0;
threadlocal var tl_g_tx_wakeup_sendto_calls: u64 = 0;
threadlocal var tl_g_tx_kick_busy_poll: u64 = 0;
threadlocal var tl_g_rx_chunk_claim_fail: u64 = 0;
threadlocal var tl_g_rx_chunk_duplicate: u64 = 0;
threadlocal var tl_g_rx_chunk_fill_return: u64 = 0;

// ============================================================================
// 新增：TX Copy 分布计数器本地缓存
// ============================================================================
threadlocal var tl_g_tx_copy_le_64: u64 = 0;
threadlocal var tl_g_tx_copy_65_128: u64 = 0;
threadlocal var tl_g_tx_copy_129_512: u64 = 0;
threadlocal var tl_g_tx_copy_gt_512: u64 = 0;

fn flushLocalRxPackets() void {
    const local = tl_rx_seen_packets;
    if (local == 0) return;
    _ = rx_seen_packets.fetchAdd(local, .monotonic);
    tl_rx_seen_packets = 0;
}

fn flushLocalDropCount() void {
    const local = tl_g_drop_count;
    if (local == 0) return;
    _ = g_drop_count.fetchAdd(local, .monotonic);
    tl_g_drop_count = 0;
}

fn flushLocalTxCopy() void {
    const calls = tl_g_tx_copy_calls;
    const bytes = tl_g_tx_copy_bytes;
    if (calls == 0 and bytes == 0) return;
    _ = g_tx_copy_calls.fetchAdd(calls, .monotonic);
    _ = g_tx_copy_bytes.fetchAdd(bytes, .monotonic);
    tl_g_tx_copy_calls = 0;
    tl_g_tx_copy_bytes = 0;
}

fn flushLocalRecvBatch() void {
    const calls = tl_g_recv_batch_calls;
    const pkts = tl_g_recv_batch_pkts;
    if (calls == 0 and pkts == 0) return;
    _ = g_recv_batch_calls.fetchAdd(calls, .monotonic);
    _ = g_recv_batch_pkts.fetchAdd(pkts, .monotonic);
    tl_g_recv_batch_calls = 0;
    tl_g_recv_batch_pkts = 0;
}

fn flushLocalSendBatch() void {
    const calls = tl_g_send_batch_calls;
    const pkts = tl_g_send_batch_pkts;
    if (calls == 0 and pkts == 0) return;
    _ = g_send_batch_calls.fetchAdd(calls, .monotonic);
    _ = g_send_batch_pkts.fetchAdd(pkts, .monotonic);
    tl_g_send_batch_calls = 0;
    tl_g_send_batch_pkts = 0;
}

// ============================================================================
// 新增：高频 poll 计数器刷新
// ============================================================================
fn flushLocalPollCalls() void {
    const local = tl_g_poll_calls;
    if (local == 0) return;
    _ = g_poll_calls.fetchAdd(local, .monotonic);
    tl_g_poll_calls = 0;
}

fn flushLocalPollSys() void {
    const calls = tl_g_poll_sys_calls;
    const time_total = tl_g_poll_sys_time_total_ns;
    if (calls == 0 and time_total == 0) return;
    _ = g_poll_sys_calls.fetchAdd(calls, .monotonic);
    _ = g_poll_sys_time_total_ns.fetchAdd(time_total, .monotonic);
    tl_g_poll_sys_calls = 0;
    tl_g_poll_sys_time_total_ns = 0;
}

fn flushLocalPollWake() void {
    const wake = tl_g_poll_wake_count;
    if (wake == 0) return;
    _ = g_poll_wake_count.fetchAdd(wake, .monotonic);
    tl_g_poll_wake_count = 0;
}

fn flushLocalEmptyWakeup() void {
    const local = tl_g_empty_wakeup_count;
    if (local == 0) return;
    _ = g_empty_wakeup_count.fetchAdd(local, .monotonic);
    tl_g_empty_wakeup_count = 0;
}

fn flushLocalPollNeedWakeup() void {
    const local = tl_g_poll_need_wakeup_calls;
    if (local == 0) return;
    _ = g_poll_need_wakeup_calls.fetchAdd(local, .monotonic);
    tl_g_poll_need_wakeup_calls = 0;
}

// ============================================================================
// 新增：高频 ring 事件计数器刷新
// ============================================================================
fn flushLocalRecvEmptyPolls() void {
    const local = tl_g_recv_empty_polls;
    if (local == 0) return;
    _ = g_recv_empty_polls.fetchAdd(local, .monotonic);
    tl_g_recv_empty_polls = 0;
}

fn flushLocalFillRingStarve() void {
    const local = tl_g_fill_ring_starve;
    if (local == 0) return;
    _ = g_fill_ring_starve.fetchAdd(local, .monotonic);
    tl_g_fill_ring_starve = 0;
}

fn flushLocalFillRingFlushNeeded() void {
    const local = tl_g_fill_ring_flush_needed;
    if (local == 0) return;
    _ = g_fill_ring_flush_needed.fetchAdd(local, .monotonic);
    tl_g_fill_ring_flush_needed = 0;
}

fn flushLocalFreeRingFlush() void {
    const calls = tl_g_free_ring_flush_calls;
    const addrs = tl_g_free_ring_flush_addrs;
    if (calls == 0 and addrs == 0) return;
    _ = g_free_ring_flush_calls.fetchAdd(calls, .monotonic);
    _ = g_free_ring_flush_addrs.fetchAdd(addrs, .monotonic);
    tl_g_free_ring_flush_calls = 0;
    tl_g_free_ring_flush_addrs = 0;
}

fn flushLocalFreeRingKick() void {
    const local = tl_g_free_ring_kick_calls;
    if (local == 0) return;
    _ = g_free_ring_kick_calls.fetchAdd(local, .monotonic);
    tl_g_free_ring_kick_calls = 0;
}

fn flushLocalFreeRingFull() void {
    const local = tl_g_free_ring_full;
    if (local == 0) return;
    _ = g_free_ring_full.fetchAdd(local, .monotonic);
    tl_g_free_ring_full = 0;
}

fn flushLocalFreeRingDeferredOverflow() void {
    const local = tl_g_free_ring_deferred_overflow;
    if (local == 0) return;
    _ = g_free_ring_deferred_overflow.fetchAdd(local, .monotonic);
    tl_g_free_ring_deferred_overflow = 0;
}

fn flushLocalFreeRingReclaim() void {
    const retries = tl_g_free_ring_reclaim_retries;
    const terminal = tl_g_free_ring_reclaim_terminal_fail;
    if (retries == 0 and terminal == 0) return;
    _ = g_free_ring_reclaim_retries.fetchAdd(retries, .monotonic);
    _ = g_free_ring_reclaim_terminal_fail.fetchAdd(terminal, .monotonic);
    tl_g_free_ring_reclaim_retries = 0;
    tl_g_free_ring_reclaim_terminal_fail = 0;
}

fn flushLocalCompletionReclaimed() void {
    const local = tl_g_completion_reclaimed;
    if (local == 0) return;
    _ = g_completion_reclaimed.fetchAdd(local, .monotonic);
    tl_g_completion_reclaimed = 0;
}

fn flushLocalTxRingFull() void {
    const local = tl_g_tx_ring_full;
    if (local == 0) return;
    _ = g_tx_ring_full.fetchAdd(local, .monotonic);
    tl_g_tx_ring_full = 0;
}

fn flushLocalTxWakeupSendto() void {
    const local = tl_g_tx_wakeup_sendto_calls;
    if (local == 0) return;
    _ = g_tx_wakeup_sendto_calls.fetchAdd(local, .monotonic);
    tl_g_tx_wakeup_sendto_calls = 0;
}

fn flushLocalTxKickBusyPoll() void {
    const local = tl_g_tx_kick_busy_poll;
    if (local == 0) return;
    _ = g_tx_kick_busy_poll.fetchAdd(local, .monotonic);
    tl_g_tx_kick_busy_poll = 0;
}

fn flushLocalRxChunkLifetime() void {
    const claim_fail = tl_g_rx_chunk_claim_fail;
    const duplicate = tl_g_rx_chunk_duplicate;
    const fill_return = tl_g_rx_chunk_fill_return;
    if (claim_fail == 0 and duplicate == 0 and fill_return == 0) return;
    _ = g_rx_chunk_claim_fail.fetchAdd(claim_fail, .monotonic);
    _ = g_rx_chunk_duplicate.fetchAdd(duplicate, .monotonic);
    _ = g_rx_chunk_fill_return.fetchAdd(fill_return, .monotonic);
    tl_g_rx_chunk_claim_fail = 0;
    tl_g_rx_chunk_duplicate = 0;
    tl_g_rx_chunk_fill_return = 0;
}

// ============================================================================
// 新增：TX Copy 分布计数器刷新
// ============================================================================
fn flushLocalTxCopyBucket() void {
    const le_64 = tl_g_tx_copy_le_64;
    const b65_128 = tl_g_tx_copy_65_128;
    const b129_512 = tl_g_tx_copy_129_512;
    const gt_512 = tl_g_tx_copy_gt_512;
    if (le_64 == 0 and b65_128 == 0 and b129_512 == 0 and gt_512 == 0) return;
    _ = g_tx_copy_le_64.fetchAdd(le_64, .monotonic);
    _ = g_tx_copy_65_128.fetchAdd(b65_128, .monotonic);
    _ = g_tx_copy_129_512.fetchAdd(b129_512, .monotonic);
    _ = g_tx_copy_gt_512.fetchAdd(gt_512, .monotonic);
    tl_g_tx_copy_le_64 = 0;
    tl_g_tx_copy_65_128 = 0;
    tl_g_tx_copy_129_512 = 0;
    tl_g_tx_copy_gt_512 = 0;
}

// 增量更新 rx_seen_packets，带本地缓存和批量刷新
pub fn incRxPackets() void {
    tl_rx_seen_packets += 1;
    if (tl_rx_seen_packets >= FLUSH_THRESHOLD) flushLocalRxPackets();
}

// 批量增加 rx_seen_packets（用于 doRecvBatchPkt 按实际包数计数）
pub fn addRxPackets(count: usize) void {
    tl_rx_seen_packets += count;
    if (tl_rx_seen_packets >= FLUSH_THRESHOLD) flushLocalRxPackets();
}

// 增量更新 g_drop_count，带本地缓存和批量刷新
pub fn incDropCount() void {
    tl_g_drop_count += 1;
    if (tl_g_drop_count >= FLUSH_THRESHOLD) flushLocalDropCount();
}

// 更新 TX 拷贝统计，带本地缓存和批量刷新
pub fn recordTxCopy(len: usize) void {
    tl_g_tx_copy_calls += 1;
    tl_g_tx_copy_bytes += len;
    if (tl_g_tx_copy_calls >= FLUSH_THRESHOLD) flushLocalTxCopy();
}

// 更新接收批处理统计，带本地缓存和批量刷新
pub fn incRecvBatch(count: usize) void {
    tl_g_recv_batch_calls += 1;
    tl_g_recv_batch_pkts += count;
    if (tl_g_recv_batch_calls >= FLUSH_THRESHOLD) flushLocalRecvBatch();
}

// 更新发送批处理统计，带本地缓存和批量刷新
pub fn incSendBatch(count: usize) void {
    tl_g_send_batch_calls += 1;
    tl_g_send_batch_pkts += count;
    if (tl_g_send_batch_calls >= FLUSH_THRESHOLD) flushLocalSendBatch();
}

// ============================================================================
// 高频 poll 计数器（带本地缓存）
// ============================================================================

/// poll 调用计数（每轮 poll 调用一次）
pub fn incPollCalls() void {
    addPollCalls(1);
}

/// 批量累加 poll 调用计数（轮询热路径每 64 轮聚合一次，避免每轮 TLS 读写）
pub fn addPollCalls(count: u64) void {
    tl_g_poll_calls += count;
    if (tl_g_poll_calls >= FLUSH_THRESHOLD) flushLocalPollCalls();
}

/// poll 系统调用计数（实际进入内核的 poll）
pub fn incPollSysCalls() void {
    tl_g_poll_sys_calls += 1;
    if (tl_g_poll_sys_calls >= FLUSH_THRESHOLD) flushLocalPollSys();
}

/// poll 系统调用耗时累加（纳秒）
pub fn addPollSysTime(ns: u64) void {
    tl_g_poll_sys_time_total_ns += ns;
    if (tl_g_poll_sys_time_total_ns >= FLUSH_THRESHOLD * 1_000_000) flushLocalPollSys();
}

/// poll 唤醒计数
pub fn incPollWake() void {
    tl_g_poll_wake_count += 1;
    if (tl_g_poll_wake_count >= FLUSH_THRESHOLD) flushLocalPollWake();
}

/// 空唤醒计数（poll 唤醒但无数据）
pub fn incEmptyWakeup() void {
    tl_g_empty_wakeup_count += 1;
    if (tl_g_empty_wakeup_count >= FLUSH_THRESHOLD) flushLocalEmptyWakeup();
}

/// need_wakeup poll 调用计数
pub fn incPollNeedWakeup() void {
    tl_g_poll_need_wakeup_calls += 1;
    if (tl_g_poll_need_wakeup_calls >= FLUSH_THRESHOLD) flushLocalPollNeedWakeup();
}

// ============================================================================
// 高频 ring 事件计数器（带本地缓存）
// ============================================================================

/// RX 空 poll 计数
pub fn incRecvEmptyPoll() void {
    tl_g_recv_empty_polls += 1;
    if (tl_g_recv_empty_polls >= FLUSH_THRESHOLD) flushLocalRecvEmptyPolls();
}

/// Fill Ring 饥饿计数
pub fn incFillRingStarve() void {
    tl_g_fill_ring_starve += 1;
    if (tl_g_fill_ring_starve >= FLUSH_THRESHOLD) flushLocalFillRingStarve();
}

/// Fill Ring 需要刷新计数
pub fn incFillRingFlushNeeded() void {
    tl_g_fill_ring_flush_needed += 1;
    if (tl_g_fill_ring_flush_needed >= FLUSH_THRESHOLD) flushLocalFillRingFlushNeeded();
}

/// Free Ring 刷新计数
pub fn incFreeRingFlush() void {
    tl_g_free_ring_flush_calls += 1;
    if (tl_g_free_ring_flush_calls >= FLUSH_THRESHOLD) flushLocalFreeRingFlush();
}

/// Free Ring 刷新地址计数
pub fn addFreeRingFlushAddrs(count: usize) void {
    tl_g_free_ring_flush_addrs += count;
    if (tl_g_free_ring_flush_addrs >= FLUSH_THRESHOLD) flushLocalFreeRingFlush();
}

/// Free Ring 踢出计数
pub fn incFreeRingKick() void {
    tl_g_free_ring_kick_calls += 1;
    if (tl_g_free_ring_kick_calls >= FLUSH_THRESHOLD) flushLocalFreeRingKick();
}

/// Free Ring 满计数
pub fn incFreeRingFull() void {
    tl_g_free_ring_full += 1;
    if (tl_g_free_ring_full >= FLUSH_THRESHOLD) flushLocalFreeRingFull();
}

pub fn incFreeRingDeferredOverflow() void {
    tl_g_free_ring_deferred_overflow += 1;
    if (tl_g_free_ring_deferred_overflow >= FLUSH_THRESHOLD) flushLocalFreeRingDeferredOverflow();
}

/// FreeRing 回收重试计数（packetFreeCallback/returnUmemAddr 的 1024 次重试循环每轮 +1）
pub fn incFreeRingReclaimRetry() void {
    tl_g_free_ring_reclaim_retries += 1;
    if (tl_g_free_ring_reclaim_retries >= FLUSH_THRESHOLD) flushLocalFreeRingReclaim();
}

/// FreeRing 回收终态失败计数（1024 次重试耗尽后放弃归还的 UMEM chunk）
pub fn incFreeRingReclaimTerminalFail() void {
    tl_g_free_ring_reclaim_terminal_fail += 1;
    if (tl_g_free_ring_reclaim_terminal_fail >= FLUSH_THRESHOLD) flushLocalFreeRingReclaim();
}

/// Completion Ring 回收计数
pub fn incCompletionReclaimed(count: usize) void {
    tl_g_completion_reclaimed += count;
    if (tl_g_completion_reclaimed >= FLUSH_THRESHOLD) flushLocalCompletionReclaimed();
}

/// TX Ring 满计数
pub fn incTxRingFull() void {
    tl_g_tx_ring_full += 1;
    if (tl_g_tx_ring_full >= FLUSH_THRESHOLD) flushLocalTxRingFull();
}

/// TX wakeup sendto 计数
pub fn incTxWakeupSendto() void {
    tl_g_tx_wakeup_sendto_calls += 1;
    if (tl_g_tx_wakeup_sendto_calls >= FLUSH_THRESHOLD) flushLocalTxWakeupSendto();
}

/// TX kick busy poll 计数
pub fn incTxKickBusyPoll() void {
    tl_g_tx_kick_busy_poll += 1;
    if (tl_g_tx_kick_busy_poll >= FLUSH_THRESHOLD) flushLocalTxKickBusyPoll();
}

pub fn incRxChunkClaimFail() void {
    tl_g_rx_chunk_claim_fail += 1;
    if (tl_g_rx_chunk_claim_fail >= FLUSH_THRESHOLD) flushLocalRxChunkLifetime();
    // DIAG 2026-08-26: 节流打印确认调用（rx_path 的样本不出现，疑为格式化/输出问题）
    if (tl_g_rx_chunk_claim_fail % 256 == 1) {
        std.log.warn("CLAIM_FAIL_CALLED tl={d}", .{tl_g_rx_chunk_claim_fail});
    }
}

pub fn incRxChunkDuplicate() void {
    tl_g_rx_chunk_duplicate += 1;
    if (tl_g_rx_chunk_duplicate >= FLUSH_THRESHOLD) flushLocalRxChunkLifetime();
}

pub fn incRxChunkFillReturn() void {
    tl_g_rx_chunk_fill_return += 1;
    if (tl_g_rx_chunk_fill_return >= FLUSH_THRESHOLD) flushLocalRxChunkLifetime();
}

// ============================================================================
// TX Copy 分布计数器（带本地缓存）
// ============================================================================

/// 记录 TX Copy 长度分布
pub fn recordTxCopyBucket(len: usize) void {
    const idx = txCopyBucketIndex(len);
    switch (idx) {
        0 => {
            tl_g_tx_copy_le_64 += 1;
            if (tl_g_tx_copy_le_64 >= FLUSH_THRESHOLD) flushLocalTxCopyBucket();
        },
        1 => {
            tl_g_tx_copy_65_128 += 1;
            if (tl_g_tx_copy_65_128 >= FLUSH_THRESHOLD) flushLocalTxCopyBucket();
        },
        2 => {
            tl_g_tx_copy_129_512 += 1;
            if (tl_g_tx_copy_129_512 >= FLUSH_THRESHOLD) flushLocalTxCopyBucket();
        },
        else => {
            tl_g_tx_copy_gt_512 += 1;
            if (tl_g_tx_copy_gt_512 >= FLUSH_THRESHOLD) flushLocalTxCopyBucket();
        },
    }
}

// 强制刷新所有本地计数器到全局原子变量
pub fn flushAll() void {
    flushLocalRxPackets();
    flushLocalDropCount();
    flushLocalTxCopy();
    flushLocalRecvBatch();
    flushLocalSendBatch();
    // 刷新高频 poll 计数器
    flushLocalPollCalls();
    flushLocalPollSys();
    flushLocalPollWake();
    flushLocalEmptyWakeup();
    flushLocalPollNeedWakeup();
    // 刷新高频 ring 事件计数器
    flushLocalRecvEmptyPolls();
    flushLocalFillRingStarve();
    flushLocalFillRingFlushNeeded();
    flushLocalFreeRingFlush();
    flushLocalFreeRingKick();
    flushLocalFreeRingFull();
    flushLocalFreeRingDeferredOverflow();
    flushLocalFreeRingReclaim();
    flushLocalCompletionReclaimed();
    flushLocalTxRingFull();
    flushLocalTxWakeupSendto();
    flushLocalTxKickBusyPoll();
    flushLocalRxChunkLifetime();
    // 刷新 TX Copy 分布计数器
    flushLocalTxCopyBucket();
}

pub var rx_seen_packets: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
pub var g_poll_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_poll_wake_count: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_empty_wakeup_count: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_drop_count: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_copy_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_copy_bytes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_copy_le_64: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_copy_65_128: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_copy_129_512: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_copy_gt_512: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_recv_empty_polls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_fill_ring_starve: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_fill_ring_flush_needed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_flush_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_flush_addrs: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_kick_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_full: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_deferred_overflow: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_reclaim_retries: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_free_ring_reclaim_terminal_fail: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_completion_reclaimed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_recv_batch_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_recv_batch_pkts: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_send_batch_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_send_batch_pkts: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_poll_need_wakeup_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_ring_full: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_wakeup_sendto_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_tx_kick_busy_poll: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_rx_chunk_claim_fail: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_rx_chunk_duplicate: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_rx_chunk_fill_return: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_poll_sys_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_poll_sys_time_total_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
pub var g_poll_sys_time_max_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);

// 后端调试快照结构体，汇总所有计数器的当前值
pub const BackendDebugSnapshot = struct {
    recv_empty_polls: u64,
    fill_ring_starve: u64,
    free_ring_flush_calls: u64,
    free_ring_flush_addrs: u64,
    free_ring_kick_calls: u64,
    free_ring_full: u64,
    free_ring_deferred_overflow: u64,
    free_ring_reclaim_retries: u64,
    free_ring_reclaim_terminal_fail: u64,
    completion_reclaimed: u64,
    recv_batch_calls: u64,
    recv_batch_pkts: u64,
    send_batch_calls: u64,
    send_batch_pkts: u64,
    poll_need_wakeup_calls: u64,
    tx_ring_full: u64,
    tx_wakeup_sendto_calls: u64,
    tx_kick_busy_poll: u64,
    drop_count: u64,
    poll_sys_calls: u64,
    poll_sys_time_total_ns: u64,
    poll_sys_time_max_ns: u64,
    rx_chunk_claim_fail: u64,
    rx_chunk_duplicate: u64,
    rx_chunk_fill_return: u64,
};

// 获取所有计数器的快照
pub fn snapshot() BackendDebugSnapshot {
    return .{
        .recv_empty_polls = g_recv_empty_polls.load(.monotonic),
        .fill_ring_starve = g_fill_ring_starve.load(.monotonic),
        .free_ring_flush_calls = g_free_ring_flush_calls.load(.monotonic),
        .free_ring_flush_addrs = g_free_ring_flush_addrs.load(.monotonic),
        .free_ring_kick_calls = g_free_ring_kick_calls.load(.monotonic),
        .free_ring_full = g_free_ring_full.load(.monotonic),
        .free_ring_deferred_overflow = g_free_ring_deferred_overflow.load(.monotonic),
        .free_ring_reclaim_retries = g_free_ring_reclaim_retries.load(.monotonic),
        .free_ring_reclaim_terminal_fail = g_free_ring_reclaim_terminal_fail.load(.monotonic),
        .completion_reclaimed = g_completion_reclaimed.load(.monotonic),
        .recv_batch_calls = g_recv_batch_calls.load(.monotonic),
        .recv_batch_pkts = g_recv_batch_pkts.load(.monotonic),
        .send_batch_calls = g_send_batch_calls.load(.monotonic),
        .send_batch_pkts = g_send_batch_pkts.load(.monotonic),
        .poll_need_wakeup_calls = g_poll_need_wakeup_calls.load(.monotonic),
        .tx_ring_full = g_tx_ring_full.load(.monotonic),
        .tx_wakeup_sendto_calls = g_tx_wakeup_sendto_calls.load(.monotonic),
        .tx_kick_busy_poll = g_tx_kick_busy_poll.load(.monotonic),
        .drop_count = g_drop_count.load(.monotonic),
        .poll_sys_calls = g_poll_sys_calls.load(.monotonic),
        .poll_sys_time_total_ns = g_poll_sys_time_total_ns.load(.monotonic),
        .poll_sys_time_max_ns = g_poll_sys_time_max_ns.load(.monotonic),
        .rx_chunk_claim_fail = g_rx_chunk_claim_fail.load(.monotonic),
        .rx_chunk_duplicate = g_rx_chunk_duplicate.load(.monotonic),
        .rx_chunk_fill_return = g_rx_chunk_fill_return.load(.monotonic),
    };
}

/// 获取 TX Copy 长度分布的 bucket 索引
pub fn txCopyBucketIndex(len: usize) usize {
    if (len <= 64) return 0;
    if (len <= 128) return 1;
    if (len <= 512) return 2;
    return 3;
}

test "counters: free ring full counter flushes into debug snapshot" {
    const before = snapshot().free_ring_full;
    incFreeRingFull();
    flushAll();

    try std.testing.expectEqual(before + 1, snapshot().free_ring_full);
}

test "counters: free ring reclaim retry and terminal fail counters flush into debug snapshot" {
    const retries_before = snapshot().free_ring_reclaim_retries;
    const terminal_before = snapshot().free_ring_reclaim_terminal_fail;

    var i: usize = 0;
    while (i < 3) : (i += 1) incFreeRingReclaimRetry();
    incFreeRingReclaimTerminalFail();
    flushAll();

    try std.testing.expectEqual(retries_before + 3, snapshot().free_ring_reclaim_retries);
    try std.testing.expectEqual(terminal_before + 1, snapshot().free_ring_reclaim_terminal_fail);
}
