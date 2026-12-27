//! UDS App TX LENT（UMEM 借出）排空辅助。
//! 从 tx_drain.zig 拆分：借出描述符校验、LENT 批量组装与冲刷。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const state_obs = @import("state_observability.zig");
const App = @import("app.zig").App;
const zabi = @import("zlstack_abi");
const ShmDescriptor = zabi.ipc.ShmDescriptor;

pub const APP_TX_BATCH_CAPACITY: usize = 32;

pub fn isRetryableAppSendError(err: anyerror) bool {
    return err == error.WouldBlock or err == error.NoMem;
}

const LentPayloadBounds = struct { start: usize, end: usize };

/// 在调用方把 payload 切片暴露给协议引擎之前，校验
/// App 分区与单个 UMEM chunk。
fn lentPayloadBounds(app_id: u32, app_base: u64, app_count: u32, backend_base: u32, backend_count: u32, chunk: u32, offset: u32, len: u32, umem_len: usize) ?LentPayloadBounds {
    if (app_id == 0 or app_id > state.MAX_APPS) return null;
    const per_app = backend_count / state.MAX_APPS;
    const expected_base = @as(u64, backend_base) + @as(u64, app_id - 1) * per_app;
    if (app_count != per_app or app_base != expected_base) return null;
    if (!zabi.shm_pool.validLendGeometry(app_base, app_count)) return null;
    if (chunk < app_base or chunk - app_base >= app_count) return null;
    if (chunk < backend_base or chunk - backend_base >= backend_count) return null;
    const chunk_size: usize = @import("../../backend/af_xdp/umem.zig").UMEM_CHUNK_SIZE;
    const headroom: usize = zabi.ipc.UMEM_HEADROOM;
    if (headroom > chunk_size) return null;
    const capacity = chunk_size - headroom;
    if (offset > capacity or len > capacity - offset) return null;
    const chunk_start = std.math.mul(usize, chunk, chunk_size) catch return null;
    const start = std.math.add(usize, chunk_start, headroom + offset) catch return null;
    const end = std.math.add(usize, start, len) catch return null;
    if (end > umem_len) return null;
    return .{ .start = start, .end = end };
}

test "tx_drain: lent payload stays within App partition and one chunk" {
    const testing = std.testing;
    const umem_len: usize = 8192 * 4096;
    const valid = lentPayloadBounds(1, 4096, 256, 4096, 4096, 4096, 0, 21, umem_len) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 4096 * 4096 + 256), valid.start);
    try testing.expectEqual(valid.start + 21, valid.end);
    try testing.expect(lentPayloadBounds(1, 4096, 256, 4096, 4096, 4352, 0, 1, umem_len) == null);
    try testing.expect(lentPayloadBounds(1, 4352, 256, 4096, 4096, 4352, 0, 1, umem_len) == null);
    try testing.expect(lentPayloadBounds(1, 4096, 256, 4096, 4096, 4096, 3839, 2, umem_len) == null);
    try testing.expect(lentPayloadBounds(1, 4096, 256, 4096, 4096, 4096, std.math.maxInt(u32), 1, umem_len) == null);
    try testing.expect(lentPayloadBounds(1, 4096, 256, 4096, 4096, 4096, 0, 21, 4096 * 4096) == null);
}

/// 处理 FLAG_LENT 直接 UMEM 借出 TX 描述符。
/// buf_index 是共享 UMEM 借出 chunk 序号（非 SHM buffer）；payload 已由 App
/// 直写在 chunk[headroom + offset ..] 处。daemon 读取该 payload 并以零拷贝
/// 路径（sendExternal 构建帧 + queue-0 owner 直提）提交。
/// 无论成败，本函数拥有该 chunk 的所有权并负责归还（成功时归还在途所有权
/// 转移到 owner completion 路径；失败时立即归还借出栈）。
fn dispatchLentDescriptor(app: *App, desc: ShmDescriptor) void {
    if (cfg_injection.get().backend != .af_xdp) return;
    const af_xdp = @import("../../backend/af_xdp/main.zig");
    const queue_count = @max(cfg_injection.get().af_xdp_queue_count, 1);
    const shard_idx = if (@import("../../runtime/app/app_handle.zig").resolve(desc.conn_id)) |b| b.shard_index else 0;
    const lend_queue = @as(u32, shard_idx) % queue_count;
    const physical_queue = @import("../../backend/af_xdp/lend_queue.zig").physical(cfg_injection.get().af_xdp_queue, queue_count, lend_queue) orelse {
        app.recordUnreclaimedLent(1);
        return;
    };
    const chunk_idx = desc.buf_index;
    const header = app.shm_pool.header;
    if (lend_queue >= header.lend_queue_count or lend_queue >= zabi.shm_pool.MAX_AF_XDP_QUEUES) {
        app.recordUnreclaimedLent(1);
        return;
    }
    const geom = &header.lend_queues[lend_queue];
    const base = af_xdp.getLendChunkBase(physical_queue);
    const count = af_xdp.getLendChunkCount(physical_queue);
    if (count == 0) {
        std.log.warn("FLAG_LENT descriptor dropped: lend pool disabled queue={} chunk={}", .{ lend_queue, chunk_idx });
        app.recordUnreclaimedLent(1);
        return;
    }
    const umem = af_xdp.getLendUmemSlice(physical_queue) orelse {
        std.log.warn("FLAG_LENT descriptor dropped: lend UMEM unavailable queue={} chunk={}", .{ lend_queue, chunk_idx });
        app.recordUnreclaimedLent(1);
        return;
    };
    const bounds = lentPayloadBounds(app.app_id, geom.chunk_base, geom.chunk_count, base, count, chunk_idx, desc.offset, desc.len, umem.len) orelse {
        std.log.warn("FLAG_LENT descriptor dropped: invalid App partition or payload chunk={} off={} len={}", .{ chunk_idx, desc.offset, desc.len });
        app.recordUnreclaimedLent(1);
        return;
    };
    const payload = umem[bounds.start..bounds.end];
    const generation = zabi.ipc.ShmDescriptor.unpackLendGeneration(desc.flags);
    const res = zig_api.sendLentForAppWithGen(app, desc.conn_id, chunk_idx, generation, payload) catch |err| {
        std.log.warn("AppRuntime FLAG_LENT send failed conn_id={} chunk={} err={any}", .{ desc.conn_id, chunk_idx, err });
        if (err != error.AlreadyClaimed) {
            _ = app.shm_pool.lendReturnChunkForQueueWithGen(lend_queue, chunk_idx, generation);
        }
        _ = state_obs.counters.tx_flush_lent_failed.fetchAdd(1, .monotonic);
        return;
    };
    if (!res.transferred_ownership) {
        if (res.bytes < payload.len) {
            var retry_desc = desc;
            retry_desc.offset += @intCast(res.bytes);
            retry_desc.len -= @intCast(res.bytes);
            if (app.enqueueTxRetry(retry_desc)) {
                _ = app.shm_pool.transitionChunkState(lend_queue, chunk_idx, generation, .app_borrowed, .retry_queued, @truncate(app.app_id), app.appGeneration());
                state.setAppTxScheduled(app, true);
            } else {
                _ = app.tx_retry_exhausted.fetchAdd(1, .monotonic);
                _ = app.shm_pool.lendReturnChunkForQueueWithGen(lend_queue, chunk_idx, generation);
                _ = state_obs.counters.tx_flush_lent_failed.fetchAdd(1, .monotonic);
            }
        } else {
            _ = app.shm_pool.lendReturnChunkForQueueWithGen(lend_queue, chunk_idx, generation);
        }
    }
    std.log.debug("FLAG_LENT dispatch ok conn_id={} chunk={} payload_len={} frame_len={}", .{ desc.conn_id, chunk_idx, desc.len, res.bytes });
    _ = state_obs.counters.tx_flush_lent_ok.fetchAdd(1, .monotonic);
}

pub const AppSendLentBatchItem = @import("../../runtime/app/app_protocol_runtime.zig").SendLentBatchItem;

pub fn prepareLentItem(app: *App, desc: ShmDescriptor) ?AppSendLentBatchItem {
    if (cfg_injection.get().backend != .af_xdp) return null;
    const af_xdp = @import("../../backend/af_xdp/main.zig");
    const queue_count = @max(cfg_injection.get().af_xdp_queue_count, 1);
    const shard_idx = if (@import("../../runtime/app/app_handle.zig").resolve(desc.conn_id)) |b| b.shard_index else 0;
    const lend_queue = @as(u32, shard_idx) % queue_count;
    const physical_queue = @import("../../backend/af_xdp/lend_queue.zig").physical(cfg_injection.get().af_xdp_queue, queue_count, lend_queue) orelse {
        app.recordUnreclaimedLent(1);
        return null;
    };
    const chunk_idx = desc.buf_index;
    const header = app.shm_pool.header;
    if (lend_queue >= header.lend_queue_count or lend_queue >= zabi.shm_pool.MAX_AF_XDP_QUEUES) {
        app.recordUnreclaimedLent(1);
        return null;
    }
    const geom = &header.lend_queues[lend_queue];
    const base = af_xdp.getLendChunkBase(physical_queue);
    const count = af_xdp.getLendChunkCount(physical_queue);
    if (count == 0) {
        std.log.warn("FLAG_LENT descriptor dropped: lend pool disabled queue={} chunk={}", .{ lend_queue, chunk_idx });
        app.recordUnreclaimedLent(1);
        return null;
    }
    const umem = af_xdp.getLendUmemSlice(physical_queue) orelse {
        std.log.warn("FLAG_LENT descriptor dropped: lend UMEM unavailable queue={} chunk={}", .{ lend_queue, chunk_idx });
        app.recordUnreclaimedLent(1);
        return null;
    };
    const bounds = lentPayloadBounds(app.app_id, geom.chunk_base, geom.chunk_count, base, count, chunk_idx, desc.offset, desc.len, umem.len) orelse {
        std.log.warn("FLAG_LENT descriptor dropped: invalid App partition or payload chunk={} off={} len={}", .{ chunk_idx, desc.offset, desc.len });
        app.recordUnreclaimedLent(1);
        return null;
    };
    const payload = umem[bounds.start..bounds.end];
    const generation = zabi.ipc.ShmDescriptor.unpackLendGeneration(desc.flags);
    return AppSendLentBatchItem{
        .handle = desc.conn_id,
        .chunk_idx = chunk_idx,
        .generation = generation,
        .data = payload,
    };
}

const SendAppLentBatchFn = *const fn (app: *App, items: []AppSendLentBatchItem) anyerror!void;

fn sendAppLentBatchProduction(app: *App, items: []AppSendLentBatchItem) anyerror!void {
    return zig_api.sendLentBatchMultiForApp(app, items);
}

/// 同步路径与 Stage1 异步收割共用的收尾：按逐项结果（或批次级错误）执行
/// 错误分类、retry FIFO 回填、chunk 归还/状态迁移与计数。异步路径收割
/// done 队列时对 slot 内的副本调用本函数，语义与同步返回完全一致。
pub fn finalizeLentBatchResults(app: *App, entries: []const ShmDescriptor, items: []AppSendLentBatchItem, batch_error: ?anyerror, retry_prefix: bool, did_dispatch: ?*bool) bool {
    if (items.len == 0) return false;
    const queue_count = @max(cfg_injection.get().af_xdp_queue_count, 1);

    var retry_pending = false;
    var retry_descs: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
    var retry_count: usize = 0;
    for (items, entries) |item, desc| {
        const shard_idx = if (@import("../../runtime/app/app_handle.zig").resolve(desc.conn_id)) |b| b.shard_index else 0;
        const lend_queue = @as(u32, shard_idx) % queue_count;
        const generation = zabi.ipc.ShmDescriptor.unpackLendGeneration(desc.flags);
        if (item.result_done) {
            if (item.result_error) |err| {
                if (err == error.AlreadyClaimed) {
                    _ = state_obs.counters.tx_flush_lent_failed.fetchAdd(1, .monotonic);
                    continue;
                }
                if (isRetryableAppSendError(err)) {
                    retry_pending = true;
                    retry_descs[retry_count] = desc;
                    retry_count += 1;
                } else {
                    std.log.warn("AppRuntime TX lent send failed conn_id={} chunk={} err={any}", .{ desc.conn_id, desc.buf_index, err });
                    _ = app.shm_pool.lendReturnChunkForQueueWithGen(lend_queue, desc.buf_index, generation);
                    _ = state_obs.counters.tx_flush_lent_failed.fetchAdd(1, .monotonic);
                }
                continue;
            }
            if (!item.transferred_ownership) {
                // sendLentLocked 使用了普通拷贝路径，因为该
                // payload 需要超过一个 TCP 帧。它尚未把 chunk
                // 所有权转移给 TX 完成路径。
                if (item.result_bytes < item.data.len) {
                    retry_pending = true;
                    var retry_desc = desc;
                    retry_desc.offset += @intCast(item.result_bytes);
                    retry_desc.len -= @intCast(item.result_bytes);
                    retry_descs[retry_count] = retry_desc;
                    retry_count += 1;
                } else {
                    _ = app.shm_pool.lendReturnChunkForQueueWithGen(lend_queue, desc.buf_index, generation);
                }
            }
            _ = state_obs.counters.tx_flush_lent_ok.fetchAdd(1, .monotonic);
            if (did_dispatch) |dd| dd.* = true;
        } else {
            if (batch_error == null or isRetryableAppSendError(batch_error.?)) {
                retry_pending = true;
                retry_descs[retry_count] = desc;
                retry_count += 1;
            } else {
                _ = app.shm_pool.lendReturnChunkForQueueWithGen(lend_queue, desc.buf_index, generation);
                _ = state_obs.counters.tx_flush_lent_failed.fetchAdd(1, .monotonic);
            }
        }
    }
    _ = queueLentRetryDescriptors(app, retry_descs[0..retry_count], retry_prefix);
    return retry_pending;
}

/// retry 描述符连续入队(队首或队尾由批次来源决定)+ chunk 状态迁移
/// app_borrowed→retry_queued;FIFO 耗尽时按不可回收记账并计失败。
/// 同步 finalize 与 Stage1 异步路径共用,保证两条路径的归还语义一致。
pub fn queueLentRetryDescriptors(app: *App, descs: []const ShmDescriptor, retry_prefix: bool) bool {
    if (descs.len == 0) return false;
    const queue_count = @max(cfg_injection.get().af_xdp_queue_count, 1);
    const retry_queued = if (retry_prefix)
        app.enqueueTxRetryFrontBatch(descs)
    else
        app.enqueueTxRetryBatch(descs);
    if (retry_queued) {
        for (descs) |r_desc| {
            const shard_idx = if (@import("../../runtime/app/app_handle.zig").resolve(r_desc.conn_id)) |b| b.shard_index else 0;
            const lend_q = @as(u32, shard_idx) % queue_count;
            const r_chunk = r_desc.buf_index;
            const r_gen = zabi.ipc.ShmDescriptor.unpackLendGeneration(r_desc.flags);
            _ = app.shm_pool.transitionChunkState(lend_q, r_chunk, r_gen, .app_borrowed, .retry_queued, @truncate(app.app_id), app.appGeneration());
        }
    } else {
        for (descs) |_| {
            // 描述符不标识其 UMEM 队列；连接
            // 所有权可能已消失，UMEM 索引可能重叠。
            app.recordUnreclaimedLent(1);
            _ = app.tx_retry_exhausted.fetchAdd(1, .monotonic);
            _ = state_obs.counters.tx_flush_lent_failed.fetchAdd(1, .monotonic);
        }
    }
    return retry_queued;
}

fn flushAppLentBatchWith(app: *App, entries: []const ShmDescriptor, items: []AppSendLentBatchItem, retry_prefix: bool, did_dispatch: ?*bool, send_batch: SendAppLentBatchFn) bool {
    if (items.len == 0) return false;
    var batch_error: ?anyerror = null;
    send_batch(app, items) catch |err| {
        batch_error = err;
    };
    return finalizeLentBatchResults(app, entries, items, batch_error, retry_prefix, did_dispatch);
}

pub fn flushAppLentBatch(app: *App, entries: []const ShmDescriptor, items: []AppSendLentBatchItem, retry_prefix: bool, did_dispatch: ?*bool) bool {
    return flushAppLentBatchWith(app, entries, items, retry_prefix, did_dispatch, sendAppLentBatchProduction);
}

test "tx_drain: lent TX error paths - partial copy fallback, backpressure, fatal errors and suffix retry" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/lent_tx_pool", .{tmp.sub_path});

    var app: App = undefined;
    app.app_id = 77;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    app.has_shm_pool = true;
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);
    app.tx_retry_lent_unreclaimed = .init(0);

    // 用 4 个 chunk 初始化借出队列 0
    app.shm_pool.header.lend_queue_count = 1;
    app.shm_pool.header.lend_queues[0].chunk_base = 100;
    app.shm_pool.header.lend_queues[0].chunk_count = 4;
    app.shm_pool.lendInitStackForQueue(0);

    const MockRunner = struct {
        fn mockSend(target_app: *App, items: []AppSendLentBatchItem) anyerror!void {
            _ = target_app;
            for (items) |*item| {
                if (item.chunk_idx == 100) {
                    // Case 1: 正常提交，转移所有权
                    item.result_done = true;
                    item.result_error = null;
                    item.result_bytes = item.data.len;
                    item.transferred_ownership = true;
                } else if (item.chunk_idx == 101) {
                    // Case 2: 复制回退部分写，接受 100 字节，剩余 156 字节需重试
                    item.result_done = true;
                    item.result_error = null;
                    item.result_bytes = 100;
                    item.transferred_ownership = false;
                } else if (item.chunk_idx == 102) {
                    // Case 3: 瞬态背压，可重试
                    item.result_done = true;
                    item.result_error = error.WouldBlock;
                } else if (item.chunk_idx == 103) {
                    // Case 4: 终止错误，不可重试
                    item.result_done = true;
                    item.result_error = error.BadFd;
                }
            }
        }
    };

    const t0 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const t1 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const t2 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const t3 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;

    const payload = "0123456789" ** 25 ++ "012345";
    var items = [_]AppSendLentBatchItem{
        .{ .handle = 1, .chunk_idx = t0.chunk_idx, .generation = t0.generation, .data = payload },
        .{ .handle = 1, .chunk_idx = t1.chunk_idx, .generation = t1.generation, .data = payload },
        .{ .handle = 1, .chunk_idx = t2.chunk_idx, .generation = t2.generation, .data = payload },
        .{ .handle = 1, .chunk_idx = t3.chunk_idx, .generation = t3.generation, .data = payload },
    };
    const entries = [_]ShmDescriptor{
        .{ .conn_id = 1, .buf_index = t0.chunk_idx, .offset = 0, .len = 256, .flags = ShmDescriptor.packLendFlags(t0.generation) },
        .{ .conn_id = 1, .buf_index = t1.chunk_idx, .offset = 0, .len = 256, .flags = ShmDescriptor.packLendFlags(t1.generation) },
        .{ .conn_id = 1, .buf_index = t2.chunk_idx, .offset = 0, .len = 256, .flags = ShmDescriptor.packLendFlags(t2.generation) },
        .{ .conn_id = 1, .buf_index = t3.chunk_idx, .offset = 0, .len = 256, .flags = ShmDescriptor.packLendFlags(t3.generation) },
    };

    var did_dispatch = false;
    const retry_pending = flushAppLentBatchWith(&app, &entries, &items, false, &did_dispatch, MockRunner.mockSend);
    try std.testing.expect(retry_pending);
    try std.testing.expect(did_dispatch);

    // 验证 t1 和 t2 进入 retry FIFO
    try std.testing.expectEqual(@as(usize, 2), app.tx_retry_count);

    // 检查 t1 的部分写重试描述符：只重试未接受后缀
    var retry1: ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&retry1));
    try std.testing.expectEqual(t1.chunk_idx, retry1.buf_index);
    try std.testing.expectEqual(@as(u32, 100), retry1.offset);
    try std.testing.expectEqual(@as(u32, 156), retry1.len);

    // 检查 t2 的背压描述符：完整重试
    var retry2: ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&retry2));
    try std.testing.expectEqual(t2.chunk_idx, retry2.buf_index);
    try std.testing.expectEqual(@as(u32, 0), retry2.offset);
    try std.testing.expectEqual(@as(u32, 256), retry2.len);
}

test "tx_drain: lent TX retry exhaustion accounts failed and unreclaimed descriptors" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/lent_tx_exhaust", .{tmp.sub_path});

    var app: App = undefined;
    app.app_id = 78;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    app.has_shm_pool = true;
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);
    app.tx_retry_lent_unreclaimed = .init(0);

    app.shm_pool.header.lend_queue_count = 1;
    app.shm_pool.header.lend_queues[0].chunk_base = 100;
    app.shm_pool.header.lend_queues[0].chunk_count = 4;
    app.shm_pool.lendInitStackForQueue(0);

    // 预填充重试 FIFO，使下一轮背压重试批次溢出。
    while (app.enqueueTxRetry(.{ .conn_id = 9, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 })) {}

    const MockWouldBlock = struct {
        fn mockSend(target_app: *App, items: []AppSendLentBatchItem) anyerror!void {
            _ = target_app;
            for (items) |*item| {
                item.result_done = true;
                item.result_error = error.WouldBlock;
            }
        }
    };

    const t0 = app.shm_pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    const payload = "0123456789" ** 4;
    var items = [_]AppSendLentBatchItem{
        .{ .handle = 1, .chunk_idx = t0.chunk_idx, .generation = t0.generation, .data = payload },
    };
    const entries = [_]ShmDescriptor{
        .{ .conn_id = 1, .buf_index = t0.chunk_idx, .offset = 0, .len = 40, .flags = ShmDescriptor.packLendFlags(t0.generation) },
    };

    const before_failed = state_obs.counters.tx_flush_lent_failed.load(.monotonic);
    const retry_pending = flushAppLentBatchWith(&app, &entries, &items, false, null, MockWouldBlock.mockSend);
    try std.testing.expect(retry_pending);
    try std.testing.expectEqual(@as(u64, 1), app.tx_retry_exhausted.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), app.tx_retry_lent_unreclaimed.load(.monotonic));
    try std.testing.expectEqual(before_failed + 1, state_obs.counters.tx_flush_lent_failed.load(.monotonic));
}
