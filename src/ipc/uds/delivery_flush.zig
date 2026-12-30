//! UDS App 交付冲刷（delivery_flush）
//! 从 server.zig 拆分：交付 ack/重试入队、已通知 efd 去重、
//! flushAppDelivery/AppDeliveries、丢弃条目的缓冲区释放与 SHM 环回收。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const state = @import("state.zig");
const state_obs = @import("state_observability.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const route_mod = @import("delivery_route.zig");
const app_mod = @import("app.zig");
const completion_scan = @import("completion_scan.zig");
const monotonicNowNs = @import("server.zig").monotonicNowNs;
const zabi = @import("zlstack_abi");
const close_conn = @import("close_conn.zig");
const tx_drain = @import("tx_drain.zig");
const log = @import("../../common/log.zig");

const App = app_mod.App;
var close_warn_limiter = log.RateLimiter.init(log.RateLimiter.DEFAULT_INTERVAL_NS);

fn drainCloseRingForApp(worker_id: u16, app: *App) void {
    // P2.2: 优先消费 AppControlShm 中的无锁 Close 条目
    var close_entries: [zabi.ipc.CLOSE_BATCH_MAX]zabi.shm_control.AppCloseEntry = undefined;
    while (true) {
        if (app.shm_pool.control_capacity == 0) break;
        const control = app.shm_pool.control_shm;
        const depth = control.close_write_index.load(.acquire) -% control.close_read_index.load(.monotonic);
        if (depth == 0) break;
        if (!tx_drain.legacyTxDrainedForClose(app)) {
            state.noteAppTxReady(app);
            return;
        }
        const count = app.shm_pool.popCloseBatchTrusted(close_entries[0..@min(depth, close_entries.len)]);
        if (count == 0) break;
        for (close_entries[0..count]) |entry| {
            const status = close_conn.processConnClose(worker_id, -1, entry.conn_id, app);
            if (status != 0) log.warnRateLimited(&close_warn_limiter, "SHM close failed app_id={} conn_id={} status={}", .{ app.app_id, entry.conn_id, status });
            if (cfg_injection.get().debug) std.log.warn("SHM close observed app_id={} conn_id={} status={}", .{ app.app_id, entry.conn_id, status });
        }
    }
    var conn_ids: [zabi.ipc.CLOSE_BATCH_MAX]u64 = undefined;
    while (true) {
        const header = app.shm_pool.header;
        const depth = header.close_write_index.load(.acquire) -% header.close_read_index.load(.monotonic);
        if (depth == 0) break;
        if (!tx_drain.legacyTxDrainedForClose(app)) {
            state.noteAppTxReady(app);
            return;
        }
        const count = app.shm_pool.closePopBatch(conn_ids[0..@min(depth, conn_ids.len)]);
        if (count == 0) break;
        for (conn_ids[0..count]) |cid| {
            const status = close_conn.processConnClose(worker_id, -1, cid, app);
            if (status != 0) log.warnRateLimited(&close_warn_limiter, "SHM close failed app_id={} conn_id={} status={}", .{ app.app_id, cid, status });
        }
    }
}

test "delivery_flush: legacy close remains queued until preceding TX is drained" {
    const fixture = @import("../../tests/support/uds_daemon_fixtures.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [128]u8 = undefined;
    const path = try std.fmt.bufPrintZ(&path_buffer, ".zig-cache/tmp/{s}/close", .{tmp.sub_path});
    var app = try fixture.makeUdsTestAppAt(path);
    defer app.deinit();
    const pool = &app.shm_pool;
    try std.testing.expect(pool.txPush(.{ .conn_id = 0, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }));
    try std.testing.expectEqual(@as(usize, 1), pool.closePushBatch(&.{0}));
    drainCloseRingForApp(0, &app);
    try std.testing.expectEqual(@as(u64, 0), pool.header.close_read_index.load(.acquire));
    var desc: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(pool.txPop(&desc));
    try std.testing.expect(tx_drain.legacyTxDrainedForClose(&app));
}

const NOTIFIED_EFD_SLOTS: usize = 1024;
var delivery_round_cursor: [128]usize = [_]usize{0} ** 128;
var last_delivery_age_warn_ms: u64 = 0;
const AppContextAlias = @import("../../runtime/app/app_context.zig").AppContext;

/// UDS 线程是每个 App 共享 RX ring 的唯一生产者。网络
/// shard 只把已物化的描述符入队到各 App 的 MPSC
/// 交付队列。
fn enqueueDeliveryAck(app: *App, item: app_mod.DeliveryItem) bool {
    item.validate(state.MAX_SHARDS) catch {
        std.log.err("rejecting invalid delivery route conn_id={}", .{item.conn_id});
        return false;
    };
    if (!item.ack_required) {
        if (item.route.domain() != .app_runtime) return false;
        app.delivery_ack_pending = null;
        return true;
    }
    route_mod.validateLegacyAckRoute(item.route, item.shard_idx, state.MAX_SHARDS) catch {
        std.log.err("rejecting non-physical delivery ACK route conn_id={}", .{item.conn_id});
        return false;
    };
    // 旧式 ACK 队列按物理 AppRuntimeWorker 索引。AppRuntime
    // 句柄使用独立的高位命名空间，需要专用的 ACK 路径。
    if (item.shard_idx >= state.MAX_SHARDS) return false;
    if (!state.tryEnqueueDeliveryAck(item.shard_idx, .{ .item = item })) return false;
    app.delivery_ack_pending = null;
    return true;
}
pub fn pushRetry(app: *App, item: app_mod.DeliveryItem) bool {
    if (app.delivery_pending == null) {
        app.delivery_pending = item;
        return true;
    }
    if (app.delivery_retry_count >= app.delivery_retry.len) return false;
    app.delivery_retry[app.delivery_retry_count] = item;
    app.delivery_retry_count += 1;
    return true;
}
fn pushBackRemaining(app: *App, batch: []const app_mod.DeliveryItem, from: usize) void {
    for (from..batch.len) |j| {
        // 在重试积压耗尽的严重洪峰下，干净地丢弃弹出的
        // 条目并释放其 buffer，以防 daemon 崩溃。
        if (!pushRetry(app, batch[j])) {
            releaseDroppedItemBuffer(app, batch[j]);
            _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
        }
    }
}
fn notifiedEfdContains(efds: *const [NOTIFIED_EFD_SLOTS]i32, efd: i32) bool {
    if (efd == 0) return false;
    const mask = NOTIFIED_EFD_SLOTS - 1;
    var idx = @as(usize, @intCast(@as(u32, @bitCast(efd)))) & mask;
    for (0..NOTIFIED_EFD_SLOTS) |_| {
        if (efds[idx] == efd) return true;
        if (efds[idx] == 0) return false;
        idx = (idx + 1) & mask;
    }
    return false;
}
fn notifiedEfdMark(efds: *[NOTIFIED_EFD_SLOTS]i32, efd: i32) void {
    if (efd == 0) return;
    const mask = NOTIFIED_EFD_SLOTS - 1;
    var idx = @as(usize, @intCast(@as(u32, @bitCast(efd)))) & mask;
    for (0..NOTIFIED_EFD_SLOTS) |_| {
        if (efds[idx] == 0 or efds[idx] == efd) {
            efds[idx] = efd;
            return;
        }
        idx = (idx + 1) & mask;
    }
    // 表已满：丢弃去重标记；后续写入是幂等的。
}
fn flushAppDelivery(app: *App) void {
    if (app.stopping.load(.acquire)) return;
    _ = state_obs.counters.delivery_flush_calls.fetchAdd(1, .monotonic);

    if (app.delivery_ack_pending) |item| {
        if (!enqueueDeliveryAck(app, item)) return;
    }

    if (app.delivery_wake_pending) |item| {
        switch (state.writeRxEfd(item)) {
            .ok => {
                app.delivery_wake_pending = null;
                if (item.ack_required) {
                    app.delivery_ack_pending = item;
                    if (!enqueueDeliveryAck(app, item)) return;
                }
            },
            .retry => return,
            .dropped => {
                // 描述符在记录唤醒重试之前已提交。
                // 因此它已在 RX ring 中可见，必须由 App 拆除回收，
                // 不能在此直接释放。
                app.delivery_wake_pending = null;
                if (item.ack_required) {
                    app.delivery_ack_pending = item;
                    if (!enqueueDeliveryAck(app, item)) return;
                }
                _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            },
        }
    }

    // 大多数重试唤醒是无害的合并边沿：生产者可能
    // 在此 worker 到达冲刷前已消费唯一条目。没有交付
    // 工作时避免触碰大型有界临时数组。
    // 队列长度只是提示；并发生产者会在同一
    // 边沿发布新的交付唤醒。
    if (app.delivery_pending == null and
        app.delivery_retry_count == 0 and
        app.delivery_queue.len() == 0)
    {
        _ = state_obs.counters.delivery_flush_empty.fetchAdd(1, .monotonic);
        return;
    }

    const BATCH_SIZE = 256;
    var batch: [BATCH_SIZE]app_mod.DeliveryItem = undefined;
    var batch_count: usize = 0;
    var pending_count: usize = 0;
    var retry_item_count: usize = 0;
    if (app.delivery_pending) |item| {
        batch[0] = item;
        batch_count = 1;
        pending_count = 1;
        app.delivery_pending = null;
    }

    const retry_count = @min(app.delivery_retry_count, BATCH_SIZE - batch_count);
    for (app.delivery_retry[0..retry_count], 0..) |item, index| {
        batch[batch_count + index] = item;
    }
    if (retry_count != 0) {
        const remaining = app.delivery_retry_count - retry_count;
        std.mem.copyForwards(app_mod.DeliveryItem, app.delivery_retry[0..remaining], app.delivery_retry[retry_count .. retry_count + remaining]);
        app.delivery_retry_count = remaining;
        batch_count += retry_count;
        retry_item_count = retry_count;
    }

    if (batch_count < BATCH_SIZE)
        batch_count += app.delivery_queue.popBatch(batch[batch_count..]);
    if (batch_count == 0) {
        _ = state_obs.counters.delivery_flush_empty.fetchAdd(1, .monotonic);
        return;
    }

    pipeline.incDeliveryBatchCalls();
    pipeline.incDeliveryBatchItems(batch_count);
    pipeline.recordDeliveryBatchMax(batch_count);
    if (pending_count > 0) pipeline.incDeliveryPendingItems(pending_count);
    if (retry_item_count > 0) pipeline.incDeliveryRetryItems(retry_item_count);

    // P0-DELIVERY-AGE 2026-08-02: 检查队列中最早 item 的排队年龄。
    // 若 >100ms 说明 RX→App 交付路径存在秒级排队延迟。
    const t_now = monotonicNowNs();
    var oldest_age: u64 = 0;
    // B1：测量连续同 Sub-Ring（projectedShard % header.shard_count）可批量占比，为「整批预发布
    // 是否值得」提供容量侧数据。顺序危害（notify/ACK 早退重复回退已发布项）见 findings.md B1，
    // 故保留逐项 push；此统计折叠进既有全批次年龄循环，不新增遍历、不干扰 push 热路径。
    var ring_adjacent: u64 = 0;
    var prev_sub_ring: usize = std.math.maxInt(usize);
    for (batch[0..batch_count]) |item| {
        if (item.enqueue_ns != 0) {
            const age = t_now -% item.enqueue_ns;
            if (age > oldest_age) oldest_age = age;
        }
        const sub_ring = @as(usize, item.route.projectedShard()) % @max(@as(usize, 1), app.shm_pool.header.shard_count);
        if (sub_ring == prev_sub_ring) ring_adjacent += 1;
        prev_sub_ring = sub_ring;
    }
    _ = state_obs.counters.delivery_flush_ring_items.fetchAdd(batch_count, .monotonic);
    _ = state_obs.counters.delivery_flush_ring_adjacent.fetchAdd(ring_adjacent, .monotonic);
    // B0：导出 retry backlog 最大排队年龄（此前仅 >100ms warn 日志，非计数）。
    if (oldest_age > 0) {
        _ = state_obs.counters.delivery_retry_age_max_ns.fetchMax(oldest_age, .monotonic);
    }
    if (oldest_age > 100 * std.time.ns_per_ms) {
        const t_now_ms = monotonicNowNs() / std.time.ns_per_ms;
        if (t_now_ms -| last_delivery_age_warn_ms >= 1000) {
            last_delivery_age_warn_ms = t_now_ms;
            std.log.warn("DELIVERY_AGE: oldest_age={d}ms batch={d} queue_depth={d} pending={d} retry={d}", .{
                oldest_age / std.time.ns_per_ms, batch_count, app.delivery_queue.len(), pending_count, retry_count,
            });
        }
    }

    // P0-优化: 每个 shard 只需标记一次，避免 per-item atomic store 污染 cache line
    {
        var marked_shards: [state.MAX_SHARDS]bool = [_]bool{false} ** state.MAX_SHARDS;
        var i: usize = 0;
        while (i < batch_count) : (i += 1) {
            const item = batch[i];
            if (item.route.domain() != .legacy_physical) continue;
            const idx = item.route.projectedShard();
            if (idx < state.MAX_SHARDS and !marked_shards[idx]) {
                marked_shards[idx] = true;
                state.markRetryWork(idx);
            }
        }
    }

    // P0-优化: 合并 eventfd write——同一批次内同一 rx_efd 只需写一次。
    // 用有界哈希集去重，避免逐项线性扫描在大量并发连接下退化为 O(n^2)。
    var i: usize = 0;
    var committed_count: usize = 0;
    var notified_efds: [NOTIFIED_EFD_SLOTS]i32 = [_]i32{0} ** NOTIFIED_EFD_SLOTS;
    const t_reserve_start = monotonicNowNs();
    var exited_early = false;
    while (i < batch_count) : (i += 1) {
        const item = batch[i];
        // MPSC: 采用专属 Sub-Ring 跨进程写入 (SpinLock 有界保护)
        const shard_idx = item.route.projectedShard();
        const push_res = app.shm_pool.rxPushShardDetailed(shard_idx, item.desc);
        if (push_res == .ok) {
            committed_count += 1;
        } else {
            if (committed_count != 0) {
                _ = state_obs.counters.delivery_flush_partial.fetchAdd(1, .monotonic); // B0：批次部分成功（已发布前缀后遇失败）
            }
            // B0：区分 push_lock 争用与环满（此前一律混计 delivery_flush_shm_full）
            state.recordDeliveryPushFailure(push_res == .lock_contended);
            reclaimShmRingSlot(app);
            if (!pushRetry(app, item)) {
                releaseDroppedItemBuffer(app, item);
            }
            pushBackRemaining(app, batch[0..batch_count], i + 1);
            exited_early = true;
            break;
        }

        const already_notified = notifiedEfdContains(&notified_efds, item.rx_efd);
        if (!already_notified) {
            const t_efd = monotonicNowNs();
            // P1-PERF 2026-09-08 (Task4): app 忙于轮询（未睡眠）时跳过
            // write(eventfd)；其 epoll/drainRxRing 自行消费已 commit 的 desc。
            // 睡眠 app 必须写 eventfd（唤醒），否则会睡满退避超时。
            // 注意：ring 非空不能作为跳过条件：Worker 可能在还有积压时已入睡眠。
            const skip_write = state.appDeliveryAwake(app, @as(usize, shard_idx), item.rx_efd);
            if (skip_write) {
                _ = state_obs.counters.delivery_efd_skipped.fetchAdd(1, .monotonic);
                notifiedEfdMark(&notified_efds, item.rx_efd);
            } else {
                switch (state.writeRxEfd(item)) {
                    .ok => {
                        _ = app.app_context.?.path_eventfd_ok.fetchAdd(1, .monotonic);
                        pipeline.incDeliveryEventfdUs((monotonicNowNs() - t_efd) / 1000);
                        notifiedEfdMark(&notified_efds, item.rx_efd);
                    },
                    .retry => {
                        _ = app.app_context.?.path_eventfd_retry.fetchAdd(1, .monotonic);
                        _ = state_obs.counters.delivery_flush_efd_retry.fetchAdd(1, .monotonic);
                        // 描述符已提交。只保留通知
                        // 令牌，下一轮重试写入。
                        app.delivery_wake_pending = item;
                        pushBackRemaining(app, batch[0..batch_count], i + 1);
                        exited_early = true;
                        break;
                    },
                    .dropped => {
                        _ = app.app_context.?.path_eventfd_dropped.fetchAdd(1, .monotonic);
                        // 即使旧 eventfd 已消失，描述符仍在 RX ring 中可见；
                        // 拆除会排空已提交的 buffer。
                        _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
                    },
                }
            }
        }

        // AppRuntime 交付已在其拥有 worker 上消费了 Engine 数据包。
        // 它不需要旧式物理 shard ACK；
        // 在此热路径上避免逐条路由校验与 ACK 队列尝试。
        // 旧式物理交付保留原始 ACK 顺序。
        if (item.ack_required) {
            app.delivery_ack_pending = item;
            if (!enqueueDeliveryAck(app, item)) {
                _ = state_obs.counters.delivery_flush_ack_full.fetchAdd(1, .monotonic);
                pushBackRemaining(app, batch[0..batch_count], i + 1);
                exited_early = true;
                break;
            }
        }
    }
    pipeline.incDeliveryRxReserveUs((monotonicNowNs() - t_reserve_start) / 1000);
    if (committed_count != 0) _ = app.app_context.?.path_delivery_committed.fetchAdd(committed_count, .monotonic);
    if (exited_early) return;
    // 批次直方图
    const bucket: usize = if (batch_count >= 1024) 10 else if (batch_count >= 512) 9 else if (batch_count >= 256) 8 else if (batch_count >= 128) 7 else if (batch_count >= 64) 6 else if (batch_count >= 32) 5 else if (batch_count >= 16) 4 else if (batch_count >= 8) 3 else if (batch_count >= 4) 2 else if (batch_count >= 2) 1 else 0;
    _ = state_obs.counters.delivery_flush_batch_hist[bucket].fetchAdd(1, .monotonic);
}
/// 释放被丢弃 delivery 条目持有的 SHM buffer（makeRecvItem 已 allocBuffer）。
/// terminal 条目 buf_index=0 无缓冲，releaseBuffer 自带越界保护。
fn releaseDroppedItemBuffer(app: *App, item: app_mod.DeliveryItem) void {
    if (item.desc.buf_index > 0 and item.desc.buf_index < app.shm_pool.ref_counts.len) {
        app.shm_pool.releaseBuffer(item.desc.buf_index);
    }
}
/// SHM RX ring 满时强制回收最旧槽位并释放其缓冲（P0-STALL-FIX 2026-08-01）。
/// 由 flushAppDelivery 的 rxReserve 失败分支调用（仅 UDS 线程）。
fn reclaimShmRingSlot(app: *App) void {
    const occ = app.shm_pool.rxRingOccupancy();
    if (occ >= app.shm_pool.ring_capacity) {
        if (app.shm_pool.forceReclaimRxSlot()) |dropped_desc| {
            if (dropped_desc.buf_index > 0 and dropped_desc.buf_index < app.shm_pool.ref_counts.len) {
                app.shm_pool.releaseBuffer(dropped_desc.buf_index);
            }
            _ = state_obs.counters.shm_ring_force_reclaim.fetchAdd(1, .monotonic);
        }
    } else if (occ == 0) {
        // P0-HEAL: 如果 occupancy 为 0（读指针已赶上写指针，ring 实为空），
        // 但 rxReserve 仍然返回 null（当前 slot.sequence != write_index），
        // 说明此前发生过多写竞争或序列号失步。
        // 此处防御性修复当前写槽位的 sequence 为 write_index，防止 daemon 陷入死锁重试循环。
        const w = app.shm_pool.header.rx_write_index.load(.monotonic);
        const slot = &app.shm_pool.rx_ring[w & app.shm_pool.ring_mask];
        if (slot.sequence.load(.acquire) != w) {
            slot.sequence.store(w, .release);
        }
    }
}
pub fn flushAppDeliveries(worker_id: u16) void {
    // 在注册表锁下快照该 worker 的 App，然后在排空
    // AppRuntime 数据/完成事件并拷入 SHM 之前释放锁。
    // 旧实现在最多 64 轮交付工作期间持有 global_apps_lock；
    // 在 3000/5000 并发下这会阻塞 accept/close
    // 处理器，使对端控制互斥锁看似停顿数秒。
    // 生产者引用让 App 在快照消费期间保持存活，
    // 与 drainTxTraffic 的所有权模式一致。
    const MAX_APPS = state.MAX_UDS_WORKER_APPS;
    var local_apps: [MAX_APPS]*App = undefined;
    const app_count = state.retainWorkerApps(worker_id, &local_apps);
    defer {
        for (local_apps[0..app_count]) |app| app.releaseProducer();
    }

    // P4 公平性：限制连续交付轮数。每轮已经
    // 有界地排空数据/完成事件批次；无界的重复排空
    // 会独占 UDS worker 并延迟 accept/close 控制消息。
    var tries: u32 = 0;
    var has_pending = true;
    var has_retry = false;
    const max_rounds: u32 = 4;
    const cursor_slot = @min(@as(usize, worker_id), delivery_round_cursor.len - 1);
    const start_idx = if (app_count == 0) 0 else delivery_round_cursor[cursor_slot] % app_count;
    while (has_pending and tries < max_rounds) : (tries += 1) {
        has_pending = false;
        has_retry = false;
        for (0..app_count) |offset| {
            const app = local_apps[(start_idx + offset) % app_count];
            if (app.app_context) |ctx| {
                completion_scan.drainAppRuntimeData(app, ctx);
                completion_scan.drainAppRuntimeCompletions(app, ctx);
            }
            flushAppDelivery(app);
            drainCloseRingForApp(worker_id, app);
            close_conn.drainDeferredUdsCloses(worker_id, app);
            if (app.delivery_pending != null or app.delivery_wake_pending != null or app.delivery_ack_pending != null) {
                has_pending = true;
            }
            if (app.delivery_retry_count > 0) {
                has_pending = true;
                has_retry = true;
            }
            if (app.delivery_queue.len() > 0) {
                has_pending = true;
            }
        }
    }
    if (app_count != 0) delivery_round_cursor[cursor_slot] = (start_idx + 1) % app_count;
    // P0-PERF: 若存在 delivery_retry 积压（SHM 满或背压），休眠 1ms 让出 CPU 避免忙轮询；
    // 普通轻度队列排队保持 10us 微秒级快速流转。
    if (has_pending) {
        const sleep_us: u64 = if (has_retry)
            cfg_injection.get().delivery_retry_sleep_us
        else
            cfg_injection.get().delivery_idle_sleep_us;
        const sleep_ns: u64 = sleep_us * std.time.ns_per_us;
        _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = @intCast(sleep_ns) }, null);
        state.signalDeliveryWorkForWorker(worker_id);
    }
}
