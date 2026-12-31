//! P4 D4.4: App 退出时回收尚未被 AppShard 消费的 Shard-Direct TX 提交。
//!
//! 仅在对应 AppShard worker 已停止且无并发消费者时调用（AppContext.deinit）。
//! 约定：
//! - pending copy：归还 SHM buffer；
//! - pending lent：按 app_borrowed 归还 UMEM chunk；
//! - lane 中未消费描述符：copy 归还 SHM buffer，lent 归还到该 shard 的逻辑 lend 队列；
//! - pending 描述符仍留在 lane 原位，跳过避免重复归还。

const std = @import("std");
const zabi = @import("zlstack_abi");
const sd = zabi.shard_direct_shm;
const app_mod = @import("../../ipc/uds/app.zig");
const app_shard_mod = @import("app_shard.zig");
const App = app_mod.App;
const ShmDescriptor = zabi.ipc.ShmDescriptor;

fn releasePendingSlot(app: *App, pending: *app_shard_mod.DirectTxPending) void {
    if (!pending.active) return;
    if (pending.is_lent) {
        if (pending.generation != 0) {
            _ = app.shm_pool.lendReturnChunkForQueueWithGen(pending.lent_queue, pending.buf_index, pending.generation);
        }
    } else if (pending.buf_index != 0 and pending.buf_index < app.shm_pool.header.buffer_count) {
        app.shm_pool.releaseBuffer(pending.buf_index);
    }
    pending.* = .{};
}

pub fn releaseUnconsumedForShard(
    app: *App,
    shard_index: u16,
    pending_slots: []app_shard_mod.DirectTxPending,
    pending_mask: *u64,
    queue_count_in: u32,
) void {
    if (app.shard_direct_fd < 0) return;
    const layout = app.shard_direct_layout orelse return;
    const region = app.shard_direct_mapping orelse return;
    if (shard_index >= layout.shard_count) return;
    const header: *const sd.ShardDirectRegionHeader = @ptrCast(@alignCast(region.ptr));
    const generation = header.app_generation;
    const queue_count: u32 = @max(queue_count_in, 1);
    const logical_queue = @as(u32, shard_index) % queue_count;
    for (0..layout.worker_count) |worker_usize| {
        const worker: u16 = @intCast(worker_usize);
        const index = (@as(usize, worker) * @as(usize, layout.shard_count) + @as(usize, shard_index)) * 2 +
            @intFromEnum(sd.LaneKind.app_tx_submit);
        const lane = sd.laneControlPtr(region, layout, index);
        if (lane.capacity != layout.ring_capacity or
            lane.mask != layout.ring_mask or
            lane.kind != @intFromEnum(sd.LaneKind.app_tx_submit) or
            lane.worker_index != worker or
            lane.shard_index != shard_index or
            lane.epoch != generation)
        {
            continue;
        }
        const w = lane.write_index.load(.acquire);
        const r = lane.read_index.load(.acquire);
        if (w == r) continue;
        const depth = @min(w -% r, @as(u64, lane.capacity));
        var k: u64 = 0;
        while (k < depth) : (k += 1) {
            const position = r + k;
            const desc = sd.slotDescPtr(region, layout, index, position).*;
            const is_lent = desc.kind == @intFromEnum(sd.SubmitKind.lent_tx) and
                (desc.flags & ShmDescriptor.FLAG_LENT) != 0;
            if (is_lent) {
                if (desc.generation != 0) {
                    _ = app.shm_pool.lendReturnChunkForQueueWithGen(logical_queue, desc.buf_index, desc.generation);
                }
                continue;
            }
            const is_copy = desc.kind == @intFromEnum(sd.SubmitKind.copy_tx) and
                (desc.flags & ShmDescriptor.FLAG_LENT) == 0;
            if (is_copy and desc.buf_index != 0 and desc.buf_index < app.shm_pool.header.buffer_count) {
                app.shm_pool.releaseBuffer(desc.buf_index);
            }
        }
        lane.read_index.store(w, .release);
    }
    for (pending_slots) |*pending| {
        releasePendingSlot(app, pending);
    }
    pending_mask.* = 0;
}

test "shard_direct_cleanup: returns pending and unconsumed copy buffers and lent chunks" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/cleanup_pool", .{tmp.sub_path});
    var app: App = undefined;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.shard_direct_fd = 0;
    app.shard_direct_mapping = null;
    app.shard_direct_layout = null;

    app.shm_pool.header.lend_queue_count = 1;
    app.shm_pool.header.lend_queues[0].chunk_base = 1;
    app.shm_pool.header.lend_queues[0].chunk_count = 2;
    app.shm_pool.lendInitStack();
    const token0 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const token1 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    try testing.expectEqual(@as(u32, 0), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));

    const layout = try sd.computeLayout(1, 1, 4);
    const region = try testing.allocator.alignedAlloc(u8, std.mem.Alignment.fromByteUnits(4096), layout.total_size);
    defer testing.allocator.free(region);
    const header: *sd.ShardDirectRegionHeader = @ptrCast(@alignCast(region.ptr));
    sd.initHeader(header, 901, 11, layout);
    const lane = sd.laneControlPtr(region, layout, 0);
    lane.* = .{
        .capacity = layout.ring_capacity,
        .mask = layout.ring_mask,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.LaneKind.app_tx_submit),
        .epoch = 11,
    };
    app.shard_direct_mapping = region;
    app.shard_direct_layout = layout;

    const buf_a = app.shm_pool.allocBuffer() orelse return error.NoBuffer;
    const buf_b = app.shm_pool.allocBuffer() orelse return error.NoBuffer;
    const free_after_alloc = app.shm_pool.header.free_stack_top;
    try testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[buf_a].load(.acquire));
    try testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[buf_b].load(.acquire));

    const slot0 = sd.slotDescPtr(region, layout, 0, 0);
    slot0.* = .{
        .conn_id = 1,
        .buf_index = buf_a,
        .len = 16,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    const slot1 = sd.slotDescPtr(region, layout, 0, 1);
    slot1.* = .{
        .conn_id = 2,
        .buf_index = token0.chunk_idx,
        .generation = token0.generation,
        .len = 32,
        .flags = @intCast(ShmDescriptor.FLAG_LENT),
        .kind = @intFromEnum(sd.SubmitKind.lent_tx),
    };
    lane.write_index.store(2, .release);
    var pending_slots = [_]app_shard_mod.DirectTxPending{.{}} ** app_shard_mod.MAX_DIRECT_TX_PENDING;
    pending_slots[0] = .{
        .active = true,
        .conn_id = 3,
        .buf_index = buf_b,
        .offset = 0,
        .len = 8,
        .sent = 0,
    };
    var pending_mask: u64 = 1;
    releaseUnconsumedForShard(&app, 0, pending_slots[0..], &pending_mask, 1);
    try testing.expect(!pending_slots[0].active);
    try testing.expectEqual(@as(u64, 0), pending_mask);
    try testing.expectEqual(@as(u64, 2), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_a].load(.acquire));
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_b].load(.acquire));
    try testing.expectEqual(free_after_alloc + 2, app.shm_pool.header.free_stack_top);
    // token0 来自 lane 未消费描述符；token1 模拟 pending lent 归还。
    try testing.expectEqual(@as(u32, 1), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    pending_slots[0] = .{
        .active = true,
        .conn_id = 4,
        .buf_index = token1.chunk_idx,
        .len = 32,
        .generation = token1.generation,
        .is_lent = true,
        .lent_queue = 0,
    };
    pending_mask = 1;
    releaseUnconsumedForShard(&app, 0, pending_slots[0..], &pending_mask, 1);
    try testing.expect(!pending_slots[0].active);
    try testing.expectEqual(@as(u64, 0), pending_mask);
    try testing.expectEqual(@as(u32, 2), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    try testing.expect(zabi.shm_pool.lendFreeStackSnapshotComplete(app.shm_pool.header, app.shm_pool.lend_stack, 0));
}

test "shard_direct_cleanup: protocol-owned lent chunk survives exit cleanup until DMA completion" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/in_flight_pool", .{tmp.sub_path});
    var app: App = undefined;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.shard_direct_fd = 0;
    app.shard_direct_mapping = null;
    app.shard_direct_layout = null;

    app.shm_pool.header.lend_queue_count = 1;
    app.shm_pool.header.lend_queues[0].chunk_base = 1;
    app.shm_pool.header.lend_queues[0].chunk_count = 2;
    app.shm_pool.lendInitStack();
    const token = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    try testing.expectEqual(@as(u32, 1), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    // 协议接受：chunk 从 app_borrowed 转入 protocol_owned，随后 DMA 在途。
    try testing.expect(app.shm_pool.transitionChunkState(0, token.chunk_idx, token.generation, .app_borrowed, .protocol_owned, 0, 0));

    const layout = try sd.computeLayout(1, 1, 4);
    const region = try testing.allocator.alignedAlloc(u8, std.mem.Alignment.fromByteUnits(4096), layout.total_size);
    defer testing.allocator.free(region);
    const header: *sd.ShardDirectRegionHeader = @ptrCast(@alignCast(region.ptr));
    sd.initHeader(header, 901, 12, layout);
    const lane = sd.laneControlPtr(region, layout, 0);
    lane.* = .{
        .capacity = layout.ring_capacity,
        .mask = layout.ring_mask,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.LaneKind.app_tx_submit),
        .epoch = 12,
    };
    app.shard_direct_mapping = region;
    app.shard_direct_layout = layout;
    // 描述符已被 AppShard 消费（read_index 推进），chunk 所有权在协议/DMA 侧。
    const slot0 = sd.slotDescPtr(region, layout, 0, 0);
    slot0.* = .{
        .conn_id = 9,
        .buf_index = token.chunk_idx,
        .generation = token.generation,
        .len = 64,
        .flags = @intCast(ShmDescriptor.FLAG_LENT),
        .kind = @intFromEnum(sd.SubmitKind.lent_tx),
    };
    lane.write_index.store(1, .release);
    lane.read_index.store(1, .release);

    var pending_slots = [_]app_shard_mod.DirectTxPending{.{}} ** app_shard_mod.MAX_DIRECT_TX_PENDING;
    var pending_mask: u64 = 0;
    releaseUnconsumedForShard(&app, 0, pending_slots[0..], &pending_mask, 1);
    // 退出清理不得把协议/DMA 仍持有的 chunk 重复归还。
    try testing.expectEqual(@as(u64, 1), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(u32, 1), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    try testing.expect(!zabi.shm_pool.lendFreeStackSnapshotComplete(app.shm_pool.header, app.shm_pool.lend_stack, 0));

    // 延迟 DMA 完成时才归还 chunk（from_state=cq_completed 接受 protocol_owned）。
    try testing.expect(app.shm_pool.lendReturnInFlightWithGen(0, token.chunk_idx, token.generation));
    try testing.expectEqual(@as(u32, 2), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    try testing.expect(zabi.shm_pool.lendFreeStackSnapshotComplete(app.shm_pool.header, app.shm_pool.lend_stack, 0));
}
