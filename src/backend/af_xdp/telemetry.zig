// ============================================================================
//! AF_XDP 后端遥测与调试快照模块
// ============================================================================
const std = @import("std");
const types = @import("types.zig");
const counters = @import("counters.zig");

pub const MAX_QUEUES = types.MAX_QUEUES;
pub const RealCtx = types.RealCtx;
pub const QueueTelemetry = types.QueueTelemetry;
pub const TxCopyTelemetry = types.TxCopyTelemetry;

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
    drop_count: u64,
    poll_sys_calls: u64,
    poll_sys_time_total_ns: u64,
    poll_sys_time_max_ns: u64,
    rx_chunk_claim_fail: u64,
    rx_chunk_duplicate: u64,
    rx_chunk_fill_return: u64,
};

pub fn debugBackendSnapshot() BackendDebugSnapshot {
    return .{
        .recv_empty_polls = counters.g_recv_empty_polls.load(.monotonic),
        .fill_ring_starve = counters.g_fill_ring_starve.load(.monotonic),
        .free_ring_flush_calls = counters.g_free_ring_flush_calls.load(.monotonic),
        .free_ring_flush_addrs = counters.g_free_ring_flush_addrs.load(.monotonic),
        .free_ring_kick_calls = counters.g_free_ring_kick_calls.load(.monotonic),
        .free_ring_full = counters.g_free_ring_full.load(.monotonic),
        .free_ring_deferred_overflow = counters.g_free_ring_deferred_overflow.load(.monotonic),
        .free_ring_reclaim_retries = counters.g_free_ring_reclaim_retries.load(.monotonic),
        .free_ring_reclaim_terminal_fail = counters.g_free_ring_reclaim_terminal_fail.load(.monotonic),
        .completion_reclaimed = counters.g_completion_reclaimed.load(.monotonic),
        .recv_batch_calls = counters.g_recv_batch_calls.load(.monotonic),
        .recv_batch_pkts = counters.g_recv_batch_pkts.load(.monotonic),
        .send_batch_calls = counters.g_send_batch_calls.load(.monotonic),
        .send_batch_pkts = counters.g_send_batch_pkts.load(.monotonic),
        .poll_need_wakeup_calls = counters.g_poll_need_wakeup_calls.load(.monotonic),
        .tx_ring_full = counters.g_tx_ring_full.load(.monotonic),
        .tx_wakeup_sendto_calls = counters.g_tx_wakeup_sendto_calls.load(.monotonic),
        .drop_count = counters.g_drop_count.load(.monotonic),
        .poll_sys_calls = counters.g_poll_sys_calls.load(.monotonic),
        .poll_sys_time_total_ns = counters.g_poll_sys_time_total_ns.load(.monotonic),
        .poll_sys_time_max_ns = counters.g_poll_sys_time_max_ns.load(.monotonic),
        .rx_chunk_claim_fail = counters.g_rx_chunk_claim_fail.load(.monotonic),
        .rx_chunk_duplicate = counters.g_rx_chunk_duplicate.load(.monotonic),
        .rx_chunk_fill_return = counters.g_rx_chunk_fill_return.load(.monotonic),
    };
}

/// TX_COMPLETION_PIPELINE: 按队列的完成 + FreeRing + TX ring 快照
pub const AfXdpQueueSnapshot = struct {
    completion_poll_calls: u64,
    completion_batch_sum: u64,
    completion_batch_max: u32,
    free_ring_pending: u32,
    free_ring_overflow: u32,
    free_ring_prod: u32,
    free_ring_cons: u32,
    tx_alloc_idx: u32,
    tx_completed_idx: u32,
    tx_region_peak: u32,
    tx_entries: u32,
};

pub fn queueSnapshot(real_contexts: []const RealCtx, queue_id: u32) ?AfXdpQueueSnapshot {
    if (queue_id >= MAX_QUEUES or queue_id >= real_contexts.len) return null;
    const ctx = &real_contexts[queue_id];
    if (ctx.xsk_fd == null) return null;
    const f_ring = &ctx.free_ring;
    const pending_used = f_ring.pending_tail -% f_ring.pending_head;
    const overflow_used = f_ring.overflow_tail -% f_ring.overflow_head;
    return .{
        .completion_poll_calls = ctx.completion_poll_calls.load(.monotonic),
        .completion_batch_sum = ctx.completion_batch_sum.load(.monotonic),
        .completion_batch_max = ctx.completion_batch_max.load(.monotonic),
        .free_ring_pending = pending_used,
        .free_ring_overflow = overflow_used,
        .free_ring_prod = f_ring.published_producer.load(.monotonic),
        .free_ring_cons = f_ring.consumer.load(.monotonic),
        .tx_alloc_idx = ctx.tx_alloc_idx,
        .tx_completed_idx = ctx.tx_completed_idx.load(.monotonic),
        .tx_region_peak = ctx.tx_region_peak.load(.monotonic),
        .tx_entries = ctx.tx_entries,
    };
}

pub fn debugTxCopyTelemetry() TxCopyTelemetry {
    return .{
        .copy_calls = counters.g_tx_copy_calls.load(.monotonic),
        .copy_bytes = counters.g_tx_copy_bytes.load(.monotonic),
        .copy_len_le_64 = counters.g_tx_copy_le_64.load(.monotonic),
        .copy_len_65_128 = counters.g_tx_copy_65_128.load(.monotonic),
        .copy_len_129_512 = counters.g_tx_copy_129_512.load(.monotonic),
        .copy_len_gt_512 = counters.g_tx_copy_gt_512.load(.monotonic),
    };
}

pub fn debugQueueTelemetry(real_contexts: []const RealCtx, queue_id: u32) QueueTelemetry {
    if (queue_id >= MAX_QUEUES or queue_id >= real_contexts.len) {
        return .{
            .rx_ring_occupancy = 0,
            .tx_ring_occupancy = 0,
            .fill_ring_occupancy = 0,
            .completion_ring_occupancy = 0,
            .mirror_ring_occupancy = 0,
            .free_ring_occupancy = 0,
        };
    }

    const ctx = &real_contexts[queue_id];

    const rx_occ: u64 = if (ctx.rx_ring) |rx| blk: {
        const prod = @atomicLoad(u32, rx.producer, .acquire);
        const cons = rx.consumer.*;
        break :blk prod -% cons;
    } else 0;

    const tx_occ: u64 = if (ctx.tx_ring) |tx| blk: {
        const prod = @atomicLoad(u32, tx.producer, .acquire);
        const cons = @atomicLoad(u32, tx.consumer, .acquire);
        break :blk prod -% cons;
    } else 0;

    const fill_occ: u64 = if (ctx.fill_ring) |fill| blk: {
        const prod = @atomicLoad(u32, fill.producer, .acquire);
        const cons = fill.consumer.*;
        break :blk prod -% cons;
    } else 0;

    const comp_occ: u64 = if (ctx.comp_ring) |comp| blk: {
        const prod = @atomicLoad(u32, comp.producer, .acquire);
        const cons = comp.consumer.*;
        break :blk prod -% cons;
    } else 0;

    const mirror_prod = ctx.mirror_ring.producer.load(.acquire);
    const mirror_cons = ctx.mirror_ring.consumer.load(.acquire);
    const free_prod = ctx.free_ring.published_producer.load(.acquire);
    const free_cons = ctx.free_ring.consumer.load(.acquire);

    return .{
        .rx_ring_occupancy = rx_occ,
        .tx_ring_occupancy = tx_occ,
        .fill_ring_occupancy = fill_occ,
        .completion_ring_occupancy = comp_occ,
        .mirror_ring_occupancy = mirror_prod -% mirror_cons,
        .free_ring_occupancy = free_prod -% free_cons,
    };
}
