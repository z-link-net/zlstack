//! Stage1 统一异步 TX 批次通道(SHM Ring Dataplane V2 方案)。
//! 从 tx_drain.zig / tx_drain_lent.zig 汇聚两条热路径的异步化:
//! - LENT 零拷贝批(send_lent_batch)与拷贝批(send_batch)共享 App 的
//!   done 队列、slot 池与 per-shard in-flight gate;
//! - 收割(reapAppAsyncCompletions)按命令 kind 分派到各自的 finalize,
//!   语义与同步路径逐项等价(错误分类/retry FIFO/buffer 与 chunk 归还/
//!   ingress 释放);
//! - 两个 dispatcher 均为「先收割、再提交、被拒退回 retry」,提交即返回。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const lent_mod = @import("tx_drain_lent.zig");
const App = @import("app.zig").App;
const zabi = @import("zlstack_abi");
const ShmDescriptor = zabi.ipc.ShmDescriptor;
const lent_lane = @import("../../runtime/app/lent_async_lane.zig");
const ProtocolCommand = @import("../../runtime/app/app_protocol_runtime.zig").ProtocolCommand;

const AppSendBatchItem = @import("../../runtime/app/app_protocol_runtime.zig").SendBatchItem;
const APP_TX_BATCH_CAPACITY = lent_mod.APP_TX_BATCH_CAPACITY;

/// 拷贝 TX 批次的共享 finalize:按逐项结果(或批次级错误)生成 retry 描述符
/// 与 buffer 释放集,并执行与同步路径一致的计数/日志。descs 为与 items 对齐
/// 的 ShmDescriptor 数组(同步调用方从 TxDispatchEntry 提取,.desc 字段)。
pub fn finalizeTxBatchResults(app: *App, descs: []const ShmDescriptor, items: []AppSendBatchItem, batch_error: ?anyerror, retry_prefix: bool, did_dispatch: ?*bool) bool {
    if (items.len == 0) return false;
    var retry_pending = false;
    var release_indices: [APP_TX_BATCH_CAPACITY]u32 = undefined;
    var release_count: usize = 0;
    var retry_descs: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
    var retry_count: usize = 0;

    for (items, descs) |item, desc| {
        if (item.result_done) {
            if (item.result_error) |err| {
                if (lent_mod.isRetryableAppSendError(err)) {
                    retry_pending = true;
                    var retry_desc = desc;
                    if (item.result_bytes > 0 and item.result_bytes < item.data.len) {
                        retry_desc.offset += @intCast(item.result_bytes);
                        retry_desc.len -= @intCast(item.result_bytes);
                    }
                    retry_descs[retry_count] = retry_desc;
                    retry_count += 1;
                } else {
                    std.log.warn("AppRuntime TX send failed conn_id={} err={any}", .{ item.handle, err });
                    if (desc.buf_index != 0) {
                        release_indices[release_count] = desc.buf_index;
                        release_count += 1;
                    }
                }
                continue;
            }
            if (item.result_bytes > item.data.len) {
                std.log.err("AppRuntime TX send returned too many bytes conn_id={} sent={} len={}", .{ item.handle, item.result_bytes, item.data.len });
                if (desc.buf_index != 0) {
                    release_indices[release_count] = desc.buf_index;
                    release_count += 1;
                }
            } else if (item.result_bytes < item.data.len) {
                retry_pending = true;
                var retry_desc = desc;
                retry_desc.offset += @intCast(item.result_bytes);
                retry_desc.len -= @intCast(item.result_bytes);
                retry_descs[retry_count] = retry_desc;
                retry_count += 1;
            } else if (desc.buf_index != 0) {
                if (did_dispatch) |dd| dd.* = true;
                release_indices[release_count] = desc.buf_index;
                release_count += 1;
            }
        } else {
            // 只有拥有者调用未以终态错误失败时,未触碰的后缀
            // 才可重试。瞬时批次级错误让描述符留待下一轮排空。
            if (batch_error == null or lent_mod.isRetryableAppSendError(batch_error.?)) {
                retry_pending = true;
                retry_descs[retry_count] = desc;
                retry_count += 1;
            } else {
                std.log.warn("AppRuntime TX batch send failed conn_id={} err={any}", .{ item.handle, batch_error.? });
                if (desc.buf_index != 0) {
                    release_indices[release_count] = desc.buf_index;
                    release_count += 1;
                }
            }
        }
    }
    const retry_queued = if (retry_prefix)
        app.enqueueTxRetryFrontBatch(retry_descs[0..retry_count])
    else
        app.enqueueTxRetryBatch(retry_descs[0..retry_count]);
    if (!retry_queued) {
        for (retry_descs[0..retry_count]) |retry_desc| {
            _ = app.tx_retry_exhausted.fetchAdd(1, .monotonic);
            std.log.err("AppRuntime TX retry FIFO exhausted conn_id={} (dropping response buffer)", .{retry_desc.conn_id});
            if (retry_desc.buf_index != 0) {
                release_indices[release_count] = retry_desc.buf_index;
                release_count += 1;
            }
        }
    }
    if (release_count > 0) {
        app.shm_pool.releaseBufferBatch(release_indices[0..release_count]);
    }
    return retry_pending;
}

/// 统一收割:done 队列同时携带 send_lent_batch 与 send_batch 两种命令,
/// 按 kind 选择槽位宿主类型与 finalize。单消费者身份 CAS 认领,与
/// teardown 排空互斥。返回本轮是否产生 retry(调用方保持 TX 调度)。
pub fn reapAppAsyncCompletions(app: *App) bool {
    const la = app.lent_async orelse return false;
    if (!la.tryClaimReap()) return false;
    defer la.releaseReap();
    const queue = if (la.done) |*q| q else return false;
    var retry_pending = false;
    var guard: usize = 0;
    while (queue.pop()) |cmd_opt| : (guard += 1) {
        // 防御:done 容量已 ≥ 两池 slot 总数,此上界仅异常路径防自旋。
        if (guard > lent_lane.LENT_ASYNC_DONE_CAPACITY) break;
        const cmd = cmd_opt orelse continue;
        var reaped_bytes: u64 = 0;
        switch (cmd.kind) {
            .send_lent_batch => {
                const slot = lent_lane.LentAsyncState.slotFromCommand(cmd) orelse continue;
                reaped_bytes = lentItemBytes(slot.items[0..slot.count]);
                if (lent_mod.finalizeLentBatchResults(app, slot.entries[0..slot.count], slot.items[0..slot.count], cmd.result_error, slot.retry_prefix, null)) retry_pending = true;
                if (slot.ingress) |ing| ing.releaseIngress();
                la.gateRelease(slot.gate_index);
                la.releaseSlot(slot);
            },
            .send_batch => {
                const slot = lent_lane.LentAsyncState.txbSlotFromCommand(cmd);
                reaped_bytes = copyItemBytes(slot.items[0..slot.count]);
                if (finalizeTxBatchResults(app, slot.entries[0..slot.count], slot.items[0..slot.count], cmd.result_error, slot.retry_prefix, null)) retry_pending = true;
                if (slot.ingress) |ing| ing.releaseIngress();
                la.gateRelease(slot.gate_index);
                la.releaseTxbSlot(slot);
            },
            else => {
                // 异步通道只投递上述两种 kind;出现其他 kind 说明命令被
                // 错误标记,保留 slot 不释放会拖住 gate,这里选择丢弃
                // 命令并计错(不触碰未知父类型)。
                std.log.warn("async done: unexpected command kind {} app={}", .{ @intFromEnum(cmd.kind), app.app_id });
            },
        }
        if (cmd.kind == .send_lent_batch or cmd.kind == .send_batch) {
            la.pending -= 1;
            la.noteReaped(reaped_bytes);
            _ = la.counters.reaped_batches.fetchAdd(1, .monotonic);
        }
    }
    return retry_pending;
}

fn lentItemBytes(items: []const lent_mod.AppSendLentBatchItem) u64 {
    var total: u64 = 0;
    for (items) |item| total += @intCast(item.data.len);
    return total;
}

fn copyItemBytes(items: []const AppSendBatchItem) u64 {
    var total: u64 = 0;
    for (items) |item| total += @intCast(item.data.len);
    return total;
}

/// 异步通道对该 App 是否可用(配置 + 后端 + 池就绪)。
pub fn copyAsyncEnabled(app: *App) bool {
    const cfg = cfg_injection.get();
    return cfg.lent_async_tx and cfg.backend == .af_xdp and app.lent_async != null;
}

/// 拷贝 TX 热派发:与 LENT 派发同形(先收割、组内异步提交、被拒整组
/// 按原相对顺序退回 retry FIFO,不释放 buffer;终态释放由收割 finalize 做)。
/// 返回 null 表示通道未就绪(lane disabled/closing/池未建),调用方整批
/// 回退同步路径。
pub fn flushCopyBatchDispatched(app: *App, entries: []const state.TxDispatchEntry, items: []AppSendBatchItem, retry_prefix: bool, did_dispatch: ?*bool) ?bool {
    if (items.len == 0) return false;
    var descs: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
    for (entries, 0..) |entry, i| descs[i] = entry.desc;
    var retry = reapAppAsyncCompletions(app);
    const r = zig_api.submitCopyBatchAsync(app, descs[0..items.len], items, retry_prefix);
    if (r.lane_unready) return null;
    if (r.submitted != 0) {
        if (did_dispatch) |dd| dd.* = true;
    }
    if (r.submitted != items.len) {
        var retry_descs: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
        var rc: usize = 0;
        for (descs[0..items.len], 0..) |desc, i| {
            if (!r.submitted_mask[i]) {
                retry_descs[rc] = desc;
                rc += 1;
            }
        }
        const queued = if (retry_prefix)
            app.enqueueTxRetryFrontBatch(retry_descs[0..rc])
        else
            app.enqueueTxRetryBatch(retry_descs[0..rc]);
        if (!queued) {
            for (retry_descs[0..rc]) |rd| {
                _ = app.tx_retry_exhausted.fetchAdd(1, .monotonic);
                std.log.warn("AppRuntime TX async retry FIFO exhausted conn_id={}", .{rd.conn_id});
            }
        }
        retry = true;
    }
    if (retry) state.setAppTxScheduled(app, true);
    return retry;
}

/// LENT 热派发(自 tx_drain_lent 迁入,改用统一收割)。
pub fn flushLentBatchDispatched(app: *App, entries: []const ShmDescriptor, items: []lent_mod.AppSendLentBatchItem, retry_prefix: bool, did_dispatch: ?*bool) bool {
    const cfg = cfg_injection.get();
    if (cfg.lent_async_tx and cfg.backend == .af_xdp and app.lent_async != null) {
        var retry = reapAppAsyncCompletions(app);
        const r = zig_api.submitLentBatchAsync(app, entries, items, retry_prefix);
        if (r.lane_unready) {
            const sync_retry = lent_mod.flushAppLentBatch(app, entries, items, retry_prefix, did_dispatch);
            if (sync_retry) state.setAppTxScheduled(app, true);
            return sync_retry;
        }
        if (r.submitted != 0) {
            if (did_dispatch) |dd| dd.* = true;
        }
        if (r.submitted != items.len) {
            var retry_descs: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
            var rc: usize = 0;
            for (entries, 0..) |desc, i| {
                if (!r.submitted_mask[i]) {
                    retry_descs[rc] = desc;
                    rc += 1;
                }
            }
            if (lent_mod.queueLentRetryDescriptors(app, retry_descs[0..rc], retry_prefix)) retry = true;
        }
        if (retry) state.setAppTxScheduled(app, true);
        return retry;
    }
    return lent_mod.flushAppLentBatch(app, entries, items, retry_prefix, did_dispatch);
}

/// App 销毁前收口:停止新异步提交,自旋排空 done 直至在途清零或超时。
/// 超时残留只释放 ingress 引用(teardown 不卡在 waitForIngress),
/// done/slot 内存刻意保留以防迟 push;chunk 由 quarantine 路径兜底。
pub fn shutdownLentAsync(app: *App) void {
    const la = app.lent_async orelse return;
    la.closing.store(true, .release);
    const util = @import("../../runtime/core/runtime_tx.zig");
    // allow-hardcoded: 应用销毁收口等待上限 100ms（未做配置项，仅 teardown 冷路径）。
    const deadline = util.monotonicNowNs() + std.time.ns_per_s / 10;
    while (la.pending != 0 and util.monotonicNowNs() < deadline) {
        if (!reapAppAsyncCompletions(app)) _ = std.os.linux.sched_yield();
    }
    if (la.pending == 0) return;
    if (la.tryClaimReap()) {
        defer la.releaseReap();
        const queue = if (la.done) |*q| q else return;
        while (la.pending != 0) {
            const cmd_opt = queue.pop() orelse break;
            const cmd: *ProtocolCommand = cmd_opt orelse continue;
            var reaped_bytes: u64 = 0;
            switch (cmd.kind) {
                .send_lent_batch => {
                    const slot = lent_lane.LentAsyncState.slotFromCommand(cmd) orelse continue;
                    reaped_bytes = lentItemBytes(slot.items[0..slot.count]);
                    if (slot.ingress) |ing| ing.releaseIngress();
                    la.releaseSlot(slot);
                },
                .send_batch => {
                    const slot = lent_lane.LentAsyncState.txbSlotFromCommand(cmd);
                    reaped_bytes = copyItemBytes(slot.items[0..slot.count]);
                    if (slot.ingress) |ing| ing.releaseIngress();
                    la.releaseTxbSlot(slot);
                },
                else => {},
            }
            la.pending -= 1;
            la.noteReaped(reaped_bytes);
        }
    }
}

// ---------------------------------------------------------------------------
// tests — finalize 语义对齐(与同步 fake 用例同构,验证异步收割复用同逻辑)
// ---------------------------------------------------------------------------

test "tx_batch_async: copy finalize retries partial, releases full, honors retry_prefix" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/copy_async_fin", .{tmp.sub_path});

    var app: App = undefined;
    app.app_id = 91;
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

    const data = "0123456789";
    var items = [_]AppSendBatchItem{
        // item0: 完整接受 → 释放 buffer
        .{ .handle = 1, .data = data, .result_bytes = data.len, .result_done = true },
        // item1: 部分接受 → 剩余后缀进 retry
        .{ .handle = 2, .data = data, .result_bytes = 4, .result_done = true },
        // item2: 未触碰 + 瞬时批次错误 → 整条进 retry
        .{ .handle = 3, .data = data },
    };
    const descs = [_]ShmDescriptor{
        .{ .conn_id = 1, .buf_index = 5, .offset = 0, .len = 10, .flags = 0 },
        .{ .conn_id = 2, .buf_index = 6, .offset = 0, .len = 10, .flags = 0 },
        .{ .conn_id = 3, .buf_index = 7, .offset = 0, .len = 10, .flags = 0 },
    };
    var did_dispatch = false;
    const retry = finalizeTxBatchResults(&app, &descs, &items, error.WouldBlock, false, &did_dispatch);
    try std.testing.expect(retry);
    try std.testing.expect(did_dispatch);
    try std.testing.expectEqual(@as(usize, 2), app.tx_retry_count);

    var r1: ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&r1));
    try std.testing.expectEqual(@as(u32, 4), r1.offset); // 部分写后缀
    try std.testing.expectEqual(@as(u32, 6), r1.len);
    var r2: ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&r2));
    try std.testing.expectEqual(@as(u32, 7), r2.buf_index); // 未触碰整条
    try std.testing.expect(!app.dequeueTxRetry(&r2));
}

test "tx_batch_async: app exit drains in-flight completion and clears pending diagnostics" {
    const testing = std.testing;
    var la = lent_lane.LentAsyncState{};
    try la.init(testing.allocator);
    defer la.deinit(testing.allocator);

    var app: App = undefined;
    app.app_id = 92;
    app.lent_async = &la;
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);
    app.tx_retry_lent_unreclaimed = .init(0);

    const slot = la.acquireSlot().?;
    slot.count = 0;
    slot.ingress = null;
    slot.gate_index = 0;
    slot.submitted_ts_ns = 123;
    try testing.expect(la.tryGateAcquire(0, slot));
    la.pending = 1;
    la.noteSubmitted(slot.submitted_ts_ns, 0);
    slot.command = .{
        .kind = .send_lent_batch,
        .handle = 0,
        .data = &.{},
        .async_done = true,
        .done_queue = &la.done.?,
    };
    try testing.expect(la.done.?.push(&slot.command));

    shutdownLentAsync(&app);
    try testing.expectEqual(@as(usize, 0), la.pending);
    try testing.expectEqual(@as(u64, 0), la.pending_visible.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), la.oldest_pending_ts_ns.load(.acquire));
    try testing.expectEqual(@as(u64, 0), la.inflight_bytes.load(.monotonic));
    try testing.expect(!slot.in_use);
    try testing.expect(la.tryGateAcquire(0, slot));
    la.gateRelease(0);
}
