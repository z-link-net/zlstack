//! SHM 流量转发：RX 交付、TX 派发与完成事件回收。
const std = @import("std");
const build_options = @import("build_options");
const zabi = @import("zlstack_abi");
const zig_api = @import("../../abi/zig_api.zig");
const stats = @import("../../observability/stats.zig");
const trace = @import("../../observability/trace.zig");
const worker_stage = @import("../../runtime/worker/worker_stage.zig");
const app_mod = @import("app.zig");
const state = @import("state.zig");
const app_registry = @import("app_registry.zig");
const txd = @import("tx_dispatch.zig");
const sched = @import("state_schedule.zig");
const state_obs = @import("state_observability.zig");
const io = @import("io.zig");
const session_mod = @import("../../core/session.zig");
const conn_mod = @import("../../core/conn.zig");
const AppSendBatchItem = @import("../../runtime/app/app_protocol_runtime.zig").SendBatchItem;
const App = app_mod.App;
const DeliveryItem = app_mod.DeliveryItem;
const ShmDescriptor = zabi.ipc.ShmDescriptor;
const Handle = zabi.Handle;
const config = @import("../../config.zig");
const cfg_injection = @import("cfg_injection.zig");
inline fn txDispatchBudget(cfg: *const config.Config) usize {
    return @max(@as(usize, cfg.tx_submit_budget), 1);
}
const pipeline = @import("../../observability/pipeline_counters.zig");
const route_mod = @import("delivery_route.zig");
pub const drainTxTrafficForApp = tx_drain_mod.drainTxTrafficForApp;
pub const drainAllReapedTraffic = reaped_traffic_mod.drainAllReapedTraffic;
const traffic_retry_mod = @import("traffic_retry.zig");
const tx_drain_mod = @import("tx_drain.zig");
const reaped_traffic_mod = @import("reaped_traffic.zig");

fn terminalFlag(kind: conn_mod.TerminalKind) u32 {
    return switch (kind) {
        .closed => ShmDescriptor.FLAG_FIN,
        .reset => ShmDescriptor.FLAG_RST,
        .err => ShmDescriptor.FLAG_ERR,
        .none => unreachable,
    };
}

fn flagForDelivery(kind: conn_mod.DeliveryKind) u32 {
    return switch (kind) {
        .connected => ShmDescriptor.FLAG_CONNECTED,
        .send_ready => ShmDescriptor.FLAG_SEND_READY,
        .recv_ready => unreachable,
    };
}

pub fn makeControlItem(shard_idx: u16, conn_id: u64, rx_efd: i32, kind: conn_mod.DeliveryKind) DeliveryItem {
    const delivery_kind: app_mod.DeliveryKind = switch (kind) {
        .connected => .connected,
        .send_ready => .send_ready,
        .recv_ready => unreachable,
    };
    const desc = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = 0,
        .offset = 0,
        .len = 0,
        .flags = flagForDelivery(kind),
    };
    const safe_shard = shard_idx % route_mod.MAX_ROUTE_SHARDS;
    const route = route_mod.DeliveryRouteSidecarV1.legacy(safe_shard) catch {
        _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
        return DeliveryItem{
            .shard_idx = 0,
            .conn_id = conn_id,
            .kind = delivery_kind,
            .desc = desc,
            .rx_efd = rx_efd,
            .route = .{ .domain_tag = .legacy_physical, .physical_shard = 0 },
            .ack_required = true,
            .enqueue_ns = 0,
        };
    };
    return DeliveryItem.init(
        route,
        conn_id,
        delivery_kind,
        desc,
        rx_efd,
        true,
        0,
        state.MAX_SHARDS,
    ) catch {
        _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
        return DeliveryItem{
            .shard_idx = safe_shard,
            .conn_id = conn_id,
            .kind = delivery_kind,
            .desc = desc,
            .rx_efd = rx_efd,
            .route = route,
            .ack_required = true,
            .enqueue_ns = 0,
        };
    };
}

/// makeRecvItem 返回类型：区分无数据（退出循环）和分配失败（需要重试）。
const RecvItemResult = union(enum) {
    item: DeliveryItem,
    no_data, // zc.data.len == 0，TCP 接收缓冲区已空，无需重试
    alloc_fail, // SHM buffer 分配失败，需要重试
    recv_error, // recvZc 失败，需要重试
};

pub fn makeRecvItem(shard_idx: u16, app: *App, rx_efd: i32, conn_id: u64) RecvItemResult {
    const sampler = struct {
        threadlocal var tick: u32 = 0;
    };
    sampler.tick +%= 1;
    const sample_timing = (sampler.tick & 63) == 0;
    const t_alloc = if (sample_timing) pipeline.monotonicNowNs() else 0;
    const buf_idx = app.shm_pool.allocBufferWithWatermark(false) orelse return .alloc_fail;
    if (sample_timing) pipeline.incDeliveryAllocUs((pipeline.monotonicNowNs() - t_alloc) / 1000);
    const zc = zig_api.recvZc(conn_id) catch {
        app.shm_pool.releaseBuffer(buf_idx);
        return .recv_error;
    };
    if (zc.data.len == 0) {
        zig_api.releaseZcBuffer(zc.handle);
        app.shm_pool.releaseBuffer(buf_idx);
        return .no_data;
    }
    const buf_slice = app.shm_pool.getBufferSlice(buf_idx) orelse {
        zig_api.releaseZcBuffer(zc.handle);
        app.shm_pool.releaseBuffer(buf_idx);
        return .alloc_fail;
    };
    if (zc.data.len > buf_slice.len) {
        zig_api.releaseZcBuffer(zc.handle);
        app.shm_pool.releaseBuffer(buf_idx);
        return .alloc_fail;
    }

    const slice = buf_slice;
    const copy_len = zc.data.len;
    const t_copy = if (sample_timing) pipeline.monotonicNowNs() else 0;
    @memcpy(slice[0..copy_len], zc.data);
    if (sample_timing) pipeline.incDeliveryCopyUs((pipeline.monotonicNowNs() - t_copy) / 1000);
    pipeline.incDeliveryCopyBytes(copy_len);
    zig_api.releaseZcBuffer(zc.handle);
    const safe_shard = shard_idx % @as(u16, @intCast(state.MAX_SHARDS));
    const route = route_mod.DeliveryRouteSidecarV1.legacy(safe_shard) catch {
        app.shm_pool.releaseBuffer(buf_idx);
        return .recv_error;
    };
    const desc = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = buf_idx,
        .offset = 0,
        .len = @intCast(copy_len),
        .flags = 0,
    };
    const item = DeliveryItem.init(
        route,
        conn_id,
        .recv_ready,
        desc,
        rx_efd,
        true,
        pipeline.monotonicCoarseNs(),
        state.MAX_SHARDS,
    ) catch {
        app.shm_pool.releaseBuffer(buf_idx);
        return .recv_error;
    };
    return .{ .item = item };
}

pub fn makeTerminalItem(shard_idx: u16, conn: *conn_mod.Conn, rx_efd: i32, conn_id: u64) DeliveryItem {
    const desc = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = 0,
        .offset = 0,
        .len = 0,
        .flags = terminalFlag(conn.terminal),
    };
    const safe_shard = shard_idx % route_mod.MAX_ROUTE_SHARDS;
    const route = route_mod.DeliveryRouteSidecarV1.legacy(safe_shard) catch {
        _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
        return DeliveryItem{
            .shard_idx = 0,
            .conn_id = conn_id,
            .kind = .terminal,
            .desc = desc,
            .rx_efd = rx_efd,
            .route = .{ .domain_tag = .legacy_physical, .physical_shard = 0 },
            .ack_required = true,
            .enqueue_ns = pipeline.monotonicCoarseNs(),
        };
    };
    return DeliveryItem.init(
        route,
        conn_id,
        .terminal,
        desc,
        rx_efd,
        true,
        pipeline.monotonicCoarseNs(),
        state.MAX_SHARDS,
    ) catch {
        _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
        return DeliveryItem{
            .shard_idx = safe_shard,
            .conn_id = conn_id,
            .kind = .terminal,
            .desc = desc,
            .rx_efd = rx_efd,
            .route = route,
            .ack_required = true,
            .enqueue_ns = pipeline.monotonicCoarseNs(),
        };
    };
}

/// 尝试直接向 app 做 SHM 交付，绕过 MPSC 队列与 UDS worker。
/// 仅适用于 recv_ready 条目（数据交付）。若条目
/// 成功提交到 app 的 SHM RX ring 则返回 true。
/// 失败时返回 false —— 调用方应回退到 MPSC 队列路径。
/// SHM_RING_SPSC: 采用专属 per-shard SPSC Sub-Ring 并发无锁写入。
/// 各 IO worker 通过 item.route.projectedShard() 写入对应的分片 SPSC 环，
/// 单生产者写入消除 rx_write_index 竞争，无需 rx_drain_mutex 互斥。
pub fn tryDirectDelivery(app: *App, conn: *conn_mod.Conn, item: DeliveryItem) bool {
    if (item.kind != .recv_ready) return false;

    _ = state_obs.counters.direct_delivery_attempt.fetchAdd(1, .monotonic);

    // MPSC: 采用专属 Sub-Ring 并发写入 (SpinLock 有界保护)
    const shard_idx = item.route.projectedShard();
    const push_res = app.shm_pool.rxPushShardDetailed(shard_idx, item.desc);
    if (push_res != .ok) {
        // B0：区分 push_lock 争用与环满；direct_delivery_fallback_ring_full 仅非争用（真环满）时计
        state.recordDeliveryPushFailure(push_res == .lock_contended);
        if (push_res != .lock_contended) {
            _ = state_obs.counters.direct_delivery_fallback_ring_full.fetchAdd(1, .monotonic);
        }
        return false;
    }

    // P0-ORDERING: rxPush 内部已通过 .release 语义发布 descriptor 和 rx_write_index，
    // 保证消费者在 eventfd 唤醒后读到已发布的数据，无竞态。
    // 若 eventfd 写入失败（.dropped），数据仍在 ring 中，消费者下次 poll 可见。

    // P1-PERF 2026-09-08 (Task4): need_wakeup 闭环。
    // 应用侧忙于轮询（未睡眠）时，其 epoll/drainRxRing 会自行消费
    // 已 commit 的 desc，此处跳过 write(eventfd) 内核调用。
    // 睡眠 app 必须写 eventfd（唤醒），否则会睡满退避超时。
    // 注意：ring 非空不能作为跳过条件：Worker 可能在还有积压时已入睡眠。
    if (state.appDeliveryAwake(app, @as(usize, shard_idx), item.rx_efd)) {
        _ = state_obs.counters.delivery_efd_skipped.fetchAdd(1, .monotonic);
        conn.markQueuedWakeDelivered();
        _ = state_obs.counters.direct_delivery_success.fetchAdd(1, .monotonic);
        _ = state_obs.counters.retry_delivery_ok.fetchAdd(1, .monotonic);
        return true;
    }

    switch (state.writeRxEfd(item)) {
        .ok => {},
        .retry => {
            // eventfd counter full — app 未立即收到通知，但 descriptor
            // 已在 SHM RX ring 中，app 下次 poll 或下次 eventfd 读时可见。
        },
        .dropped => {
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            _ = state_obs.counters.direct_delivery_fallback_dead_efd.fetchAdd(1, .monotonic);
        },
    }

    // 标记为已交付（立即 ack，绕过交付 ack 队列）。
    // markQueuedWakeDelivered 不断言状态，因此无论描述符
    // 处于已物化还是已入队状态都可安全调用。
    conn.markQueuedWakeDelivered();

    _ = state_obs.counters.direct_delivery_success.fetchAdd(1, .monotonic);
    _ = state_obs.counters.retry_delivery_ok.fetchAdd(1, .monotonic);
    return true;
}

/// CONTROL-PLANE-GOVERNANCE: 当 app owner 已释放时立即摘除连接的重试意愿。
///
/// 背景：close IPC 处理（handler.zig:410-457）将 conn_apps[shard][local] 置为 null
/// 并调用 clearPendingReplay 清除所有 delivery 状态。但 close IPC 调用 zig_api.close
/// 触发引擎生成 closed 事件，该事件被 worker 回放后重新 noteTerminal，使 terminal
/// 永久 pending → isRetryable 永远为 true。同时，engine 可能在此之前发出
/// recv_ready/send_ready 事件，使连接在非 closed 状态下就拥有 pending delivery。
/// 无论哪种情况，app 已释放 → conn_apps 不会再回来 → 任何 delivery 都无法送达。
///
/// 治理：仅当连接正在关闭（terminal pending 或 state == .closed）且 conn_apps == null
/// 时，清除所有 pending delivery 状态，使 isRetryable → false，打破 stale 循环。
/// 新连接在 app 通过 accept IPC 注册前 conn_apps 暂时为 null，此时不能清除 delivery
///（否则 connected/recv_ready 事件永久丢失，数据永不投递）。
pub fn abandonStaleConnDelivery(conn: *conn_mod.Conn) void {
    if (conn.state == .closed or conn.terminalIsPending()) {
        // P1-PERF 2026-08-03: 不调用 clearTerminalPending() 以避免 engine 重复
        // noteTerminal 导致 retry 风暴。仅将 terminal_delivery 置 idle 但保留
        // self.terminal 字段，使 engine 的 noteTerminal 因 self.terminal != .none
        // 而提前返回，不再重复生成 terminal 事件。cleanupClosedConns 的 1s 超时
        // 兜底会最终清理该连接。
        if (conn.terminalIsPending()) {
            conn.terminal_delivery = .idle;
        }
        if (conn.connected_delivery == .pending) conn.connected_delivery = .idle;
        if (conn.recv_delivery == .pending) conn.recv_delivery = .idle;
        if (conn.send_delivery == .pending) conn.send_delivery = .idle;
        if (conn.hasStagedDescriptor() and !conn.hasMaterializedDescriptor()) {
            conn.clearNonTerminalStaged();
        }
        _ = state_obs.counters.retry_delivery_stale_removed.fetchAdd(1, .monotonic);
    } else {
        // P0-PERF 2026-08-04: 非关闭连接但 conn_apps == null（app 尚未注册）。
        // 清除 connected_delivery 防止 retry 循环持续重试同一连接（stale_conn=146/50%）。
        // connected 事件已通过 noteAcceptReady 通知 app，app 注册后通过 accept IPC
        // 响应获取连接，无需重放 connected delivery。
        // 保留 recv_ready/send_ready 等数据事件，app 注册后由 replayPendingForConn 重放。
        if (conn.connected_delivery == .pending) conn.connected_delivery = .idle;
        if (conn.hasStagedDescriptor() and !conn.hasMaterializedDescriptor() and conn.stagedDeliveryKind() == .connected) {
            conn.clearNonTerminalStaged();
        }
        _ = state_obs.counters.retry_delivery_stale_removed.fetchAdd(1, .monotonic);
    }
}

pub fn drainRetainedApps(
    shard_idx: u16,
    force_scan: bool,
    local_apps: *[state.MAX_DRAIN_APPS]*App,
    copy_count: usize,
    do_sample: bool,
    cfg: *const config.Config,
) bool {
    _ = shard_idx;

    // P0-1-fix: 确保所有 retain 的 app 在函数退出时 release
    defer {
        for (local_apps[0..copy_count]) |app| {
            app.releaseProducer();
        }
    }

    if (copy_count > 0) {
        var any_dispatch = false;
        for (local_apps[0..copy_count]) |app| {
            // retainProducer 成功意味着 stopping=false，无需重复检查
            // force_scan=true 时 drainTxTrafficForApp 绕过 schedule 检查，
            // 直接检查 SHM TX ring，修复连接关闭后 TX eventfd 失效导致的 drain stall。
            const app_force = force_scan or state.appHasTxPending(app);
            tx_drain_mod.drainTxTrafficForApp(app, app_force, cfg);
            any_dispatch = true;
        }
        if (do_sample) {
            if (any_dispatch) {
                _ = state_obs.counters.drain_tx_nonempty.fetchAdd(1, .monotonic);
            } else {
                _ = state_obs.counters.drain_tx_empty.fetchAdd(1, .monotonic);
            }
        }
        // drainTxTraffic 在扫描前消费工作位。切勿在此清除它：
        // 生产者可能已在此扫描期间发布了新工作。
        if (!force_scan) {
            for (local_apps[0..copy_count]) |app| {
                if (app.hasTxRetry() or app.shm_pool.header.tx_read_index.load(.monotonic) != app.shm_pool.header.tx_write_index.load(.monotonic)) {
                    state.setAppTxScheduled(app, true);
                    break;
                }
            }
        }
        return any_dispatch;
    } else {
        if (do_sample) {
            _ = state_obs.counters.drain_tx_empty.fetchAdd(1, .monotonic);
        }
        return false;
    }
}

/// 在其拥有 shard 上执行 TX。
/// 移除每条目的 global_apps_lock，使用无锁 ownership 检查（P0-优化）。
/// pointer read 在 x86-64 上是原子的，app.stopping 提供拆卸期间的额外保护。
/// stale entry 的 warn 日志降级为 debug，避免日志刷屏拖垮性能。
pub noinline fn drainTargetTxDispatch(shard_idx: u16, cfg: *const config.Config) bool {
    // P0-SLOWTRACE 2026-08-02: 捕获 tx_dispatch 偶发长尾（p99=32ms, max=65ms,
    // p50=0us）。单次调用超 8ms 时记录各等待点累计耗时 + 队列深度。
    // 只抓异常实例，不做持续统计——99% 的正常调用路径不产生日志。
    const trace_sample = blk: {
        const sampler = struct {
            threadlocal var tick: u32 = 0;
        };
        sampler.tick +%= 1;
        break :blk (sampler.tick & 63) == 0;
    };
    const t_entry = if (trace_sample) pipeline.monotonicNowNs() else 0;
    var st_deq_us: u64 = 0;
    var st_send_us: u64 = 0;
    var st_requeue_us: u64 = 0;
    var st_release_us: u64 = 0;
    var st_tail_us: u64 = 0;
    var slow_processed: usize = 0;
    var slow_conn_id: u64 = 0;
    var max_send_dur: u64 = 0;

    if (shard_idx >= state.MAX_SHARDS) return false;
    const dispatch = &txd.tables.tx_dispatches[shard_idx];
    // P1-fix: 使用 locked depth() 替代无锁 queue.count 读取。
    // 原无锁读取是 data race（Zig 内存模型下是 UB），编译器可能缓存读取值
    // 导致永远看到 count==0，即使 tryEnqueueTxNoWake 已 push 条目。
    // noinline 防止编译器将此函数内联到 forwardShmTraffic 循环中缓存读取。
    //
    // 在检查队列前消费观察到的通知。在空检查后用 CAS
    // 清除布尔值可能抹掉并发生产者的
    // true -> true 发布。与本次扫描竞态的生产者会保留其位。
    if (sched.flags.hot[shard_idx].tx_dispatch_has_work.load(.acquire)) {
        _ = sched.flags.hot[shard_idx].tx_dispatch_has_work.swap(false, .acq_rel);
    }
    if (dispatch.retry_head == null and state.txQueueDepth(shard_idx) == 0) {
        return false;
    }

    var processed: usize = 0;
    // 跟踪是否有数据写入 TCP 发送缓冲区（send 返回 >0），用于 forwardShmTraffic
    // 判断是否需要触发 IO worker 的二次 advance。
    var did_send: bool = false;
    // P0-CRITICAL-FIX 2026-08-01: 限制 WouldBlock 重试次数，防止无限循环。
    // 原代码 tryPush + continue 在所有 entry 都 WouldBlock 时形成无限 push-pop 循环
    // （12.7 亿次/30s = 100% CPU）。retry_head + break 会阻塞队列中后续 entry。
    // 正确方案：push 到队列尾部 + 限制重试次数，既不无限循环也不阻塞其他 entry。
    var wouldblock_retries: usize = 0;
    const WOULDBLOCK_RETRY_LIMIT: usize = 8;

    // 重新入队是描述符所有权协议的一部分。队列满
    // 不是终态发送失败：把保留条目留在目标拥有的
    // 重试槽中，使 SHM buffer 与生产者引用都不丢失。
    const requeue = struct {
        fn put(target: *state.TxDispatch, entry: state.TxDispatchEntry) void {
            const app = entry.app orelse return;
            if (target.queue.tryPush(entry)) return;
            _ = state_obs.counters.tx_dispatch_requeue_full.fetchAdd(1, .monotonic);
            // worker 在处理前移除 retry_head，因此该槽
            // 对每次正常重新入队都是空的。把条目留在此处
            // 使队列满背压持久化，而不是静默丢弃。
            if (target.retry_head == null) {
                target.retry_head = entry;
                return;
            }
            // 第二个被占用的重试槽表明 shard 重试溢出。
            // 干净地丢弃描述符，以在过载下保护 daemon 存活。
            std.log.warn("TX dispatch retry overflow on shard; dropping descriptor to protect daemon", .{});
            if (entry.desc.buf_index != 0 and entry.desc.buf_index < app.shm_pool.header.buffer_count) {
                app.shm_pool.releaseBuffer(entry.desc.buf_index);
            }
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            app.releaseProducer();
        }
    }.put;

    const budget = txDispatchBudget(cfg);
    while (processed < budget) : (processed += 1) {
        const t_deq = if (trace_sample) pipeline.monotonicNowNs() else 0;
        const entry = if (dispatch.retry_head) |h| blk: {
            dispatch.retry_head = null;
            break :blk h;
        } else state.dequeueTx(shard_idx) orelse break;
        const deq_us = if (trace_sample) (pipeline.monotonicNowNs() - t_deq) / 1000 else 0;
        st_deq_us +%= deq_us;
        pipeline.incTxDispatchDequeueUs(deq_us);
        const app = entry.app orelse {
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            continue;
        };
        const desc = entry.desc;
        slow_conn_id = desc.conn_id;
        slow_processed += 1;

        // P0-2-fix: entry 从 queue/retry_head 取出时已 retained（tryEnqueueTx 时 retain）。
        // 最终消费路径（continue 前）必须 releaseProducer。
        // requeue 路径（retry_head = entry 或 queue.tryPush）不 release，保持 retained。

        // ============================================================================
        // validate: ownership + buffer
        // ============================================================================
        const t_val = if (trace_sample) pipeline.monotonicNowNs() else 0;
        if (!tx_drain_mod.appStillOwnsTxEntry(entry, shard_idx)) {
            if (!app.stopping.load(.acquire) and desc.buf_index != 0 and desc.buf_index < app.shm_pool.header.buffer_count) {
                app.shm_pool.releaseBuffer(desc.buf_index);
            }
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchValidateUs(if (trace_sample) (pipeline.monotonicNowNs() - t_val) / 1000 else 0);
            continue;
        }
        if (desc.buf_index == 0 or desc.buf_index >= app.shm_pool.header.buffer_count) {
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchValidateUs(if (trace_sample) (pipeline.monotonicNowNs() - t_val) / 1000 else 0);
            continue;
        }
        const buffer = app.shm_pool.getBufferSlice(desc.buf_index) orelse {
            app.shm_pool.releaseBuffer(desc.buf_index);
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchValidateUs(if (trace_sample) (pipeline.monotonicNowNs() - t_val) / 1000 else 0);
            continue;
        };
        const offset: usize = desc.offset;
        const len: usize = desc.len;
        if (offset > buffer.len or len > buffer.len - offset) {
            app.shm_pool.releaseBuffer(desc.buf_index);
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchValidateUs(if (trace_sample) (pipeline.monotonicNowNs() - t_val) / 1000 else 0);
            continue;
        }
        pipeline.incTxDispatchValidateUs(if (trace_sample) (pipeline.monotonicNowNs() - t_val) / 1000 else 0);

        // ============================================================================
        // conn_lookup: session + engine
        // ============================================================================
        const t_lookup = if (trace_sample) pipeline.monotonicNowNs() else 0;
        const rt = zig_api.runtimeHandle();
        if (shard_idx >= rt.shards.len) {
            app.shm_pool.releaseBuffer(desc.buf_index);
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchConnLookupUs(if (trace_sample) (pipeline.monotonicNowNs() - t_lookup) / 1000 else 0);
            continue;
        }
        const conn = rt.shards[shard_idx].sessionTable().getConnByHandle(desc.conn_id) orelse {
            app.shm_pool.releaseBuffer(desc.buf_index);
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchConnLookupUs(if (trace_sample) (pipeline.monotonicNowNs() - t_lookup) / 1000 else 0);
            continue;
        };
        if (rt.shards[shard_idx].protocolEngine() == null or conn.zlink_conn == null) {
            if (rt.shards[shard_idx].protocolEngine() == null) {
                std.log.warn("TX_DROP: engine null shard_idx={} conn_id={}", .{ shard_idx, desc.conn_id });
            } else {
                std.log.warn("TX_DROP: zlink_conn null shard_idx={} conn_id={} conn_state={any}", .{ shard_idx, desc.conn_id, conn });
            }
            app.shm_pool.releaseBuffer(desc.buf_index);
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            pipeline.incTxDispatchConnLookupUs(if (trace_sample) (pipeline.monotonicNowNs() - t_lookup) / 1000 else 0);
            continue;
        }
        pipeline.incTxDispatchConnLookupUs(if (trace_sample) (pipeline.monotonicNowNs() - t_lookup) / 1000 else 0);

        // ============================================================================
        // send: zig_api.send
        // ============================================================================
        const t_send = if (trace_sample) pipeline.monotonicNowNs() else 0;
        const sent = zig_api.send(desc.conn_id, buffer[offset .. offset + len]) catch |err| {
            const t_send_dur = if (trace_sample) pipeline.monotonicNowNs() - t_send else 0;
            if (t_send_dur > max_send_dur) max_send_dur = t_send_dur;
            if (err == error.WouldBlock) {
                _ = state_obs.counters.tx_dispatch_wouldblock.fetchAdd(1, .monotonic);
                zig_api.processBackendCompletions();
                dispatch.retry_head = null;
                const t_req = if (trace_sample) pipeline.monotonicNowNs() else 0;
                requeue(dispatch, entry);
                const requeue_us = if (trace_sample) (pipeline.monotonicNowNs() - t_req) / 1000 else 0;
                st_requeue_us +%= requeue_us;
                pipeline.incTxDispatchRequeueUs(requeue_us);
                wouldblock_retries += 1;
                st_send_us +%= t_send_dur / 1000;
                pipeline.incTxDispatchSendUs(t_send_dur / 1000);
                if (wouldblock_retries >= WOULDBLOCK_RETRY_LIMIT) break;
                continue;
            }
            std.log.err("drainTargetTxDispatch: send error {any} conn_id={} shard_idx={}", .{ err, desc.conn_id, shard_idx });
            app.shm_pool.releaseBuffer(desc.buf_index);
            _ = state_obs.counters.terminal_tx_drop.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            app.releaseProducer();
            st_send_us +%= t_send_dur / 1000;
            pipeline.incTxDispatchSendUs(t_send_dur / 1000);
            continue;
        };
        const t_send_dur = if (trace_sample) pipeline.monotonicNowNs() - t_send else 0;
        if (t_send_dur > max_send_dur) max_send_dur = t_send_dur;
        // sent > 0：数据已写入 TCP 发送缓冲区
        did_send = true;
        if (sent == 0) {
            _ = state_obs.counters.tx_dispatch_sent_zero.fetchAdd(1, .monotonic);
            dispatch.retry_head = null;
            const t_req = if (trace_sample) pipeline.monotonicNowNs() else 0;
            requeue(dispatch, entry);
            const requeue_us = if (trace_sample) (pipeline.monotonicNowNs() - t_req) / 1000 else 0;
            st_requeue_us +%= requeue_us;
            pipeline.incTxDispatchRequeueUs(requeue_us);
            st_send_us +%= t_send_dur / 1000;
            pipeline.incTxDispatchSendUs(t_send_dur / 1000);
            wouldblock_retries += 1;
            if (wouldblock_retries >= WOULDBLOCK_RETRY_LIMIT) break;
            continue;
        }
        if (sent < len) {
            _ = state_obs.counters.tx_dispatch_partial_send.fetchAdd(1, .monotonic);
            var remainder = entry;
            remainder.desc.offset += @intCast(sent);
            remainder.desc.len -= @intCast(sent);
            dispatch.retry_head = null;
            const t_req = if (trace_sample) pipeline.monotonicNowNs() else 0;
            requeue(dispatch, remainder);
            const requeue_us = if (trace_sample) (pipeline.monotonicNowNs() - t_req) / 1000 else 0;
            st_requeue_us +%= requeue_us;
            pipeline.incTxDispatchRequeueUs(requeue_us);
            st_send_us +%= t_send_dur / 1000;
            pipeline.incTxDispatchSendUs(t_send_dur / 1000);
            continue;
        }
        // 发送成功
        st_send_us +%= t_send_dur / 1000;
        pipeline.incTxDispatchSendUs(t_send_dur / 1000);
        const t_rel = if (trace_sample) pipeline.monotonicNowNs() else 0;
        app.shm_pool.releaseBuffer(desc.buf_index);
        dispatch.retry_head = null;
        app.releaseProducer();
        const release_us = if (trace_sample) (pipeline.monotonicNowNs() - t_rel) / 1000 else 0;
        st_release_us +%= release_us;
        pipeline.incTxDispatchReleaseUs(release_us);
    }
    // P0-CPU-OPT 2026-08-02: 仅在 processing 后仍有剩余条目时设置 flag，
    // 消除 self-sustaining loop（1.57M calls/s → 88% shm_fwd CPU）。
    // 原实现在 function 入口无条件 targetTxReady，导致 tx_dispatch_has_work
    // 在队列空后仍被设置，下一轮 forwardShmTraffic 再次调用此函数。
    if (dispatch.retry_head != null or state.txQueueDepth(shard_idx) > 0) {
        const t_tail = if (trace_sample) pipeline.monotonicNowNs() else 0;
        _ = state.targetTxReady(shard_idx);
        st_tail_us +%= if (trace_sample) (pipeline.monotonicNowNs() - t_tail) / 1000 else 0;
    }
    const t_total_us = if (trace_sample) (pipeline.monotonicNowNs() - t_entry) / 1000 else 0;
    // P0-SLOWTRACE 2026-08-02: 只记录 >8ms 的异常实例。正常调用（p50=0us）
    // 不产生日志；异常实例带完整等待点分解，一次日志可定位卡点。
    if (t_total_us > 8000) {
        std.log.warn("TX_DISPATCH_SLOW: shard={} total={d}us processed={d} conn={d} | deq={d}us send={d}us max_send={d}us requeue={d}us release={d}us tail={d}us queue_depth={d} wouldblock_retries={d}", .{
            shard_idx,     t_total_us, slow_processed,                slow_conn_id,
            st_deq_us,     st_send_us, max_send_dur / 1000,           st_requeue_us,
            st_release_us, st_tail_us, state.txQueueDepth(shard_idx), wouldblock_retries,
        });
    }
    return did_send;
}

/// 重试一个已附加连接，且不清除其交付轮次。
pub fn replayPendingForConn(session: ?*session_mod.SessionTable, conn_id: u64) void {
    _ = session;
    const shard_idx: u16 = blk: {
        if (zig_api.classifyHandle(conn_id) != .legacy_physical) {
            if (@import("../../runtime/app/app_handle.zig").resolve(conn_id)) |binding| {
                const io_worker_count: usize = @intCast(cfg_injection.get().effectiveQueueCount());
                if (io_worker_count > 0) {
                    break :blk @intCast(binding.shard_index % io_worker_count);
                }
                break :blk binding.shard_index;
            }
            return;
        }
        break :blk Handle.decodeShard(conn_id);
    };
    if (shard_idx >= state.MAX_SHARDS) return;
    state.markRetryWork(shard_idx);
    state.armRetryTimer(shard_idx);
    state.signalRetryWork();
}

var shm_budget_cache = std.atomic.Value(usize).init(0);

/// SHM 单轮转发预算：默认 512，可用 ZLSTACK_SHM_FWD_BUDGET 覆盖（进程启动后首次读取）。
fn shmForwardBudget() usize {
    const cached = shm_budget_cache.load(.monotonic);
    if (cached != 0) return cached;
    var budget: usize = 512;
    if (std.c.getenv("ZLSTACK_SHM_FWD_BUDGET")) |raw| {
        budget = std.fmt.parseInt(usize, std.mem.span(raw), 10) catch 512;
        if (budget == 0) budget = 512;
    }
    shm_budget_cache.store(budget, .monotonic);
    return budget;
}

pub fn forwardShmTraffic(shard_idx: u16, cfg: *const config.Config) bool {
    return forwardShmTrafficBudgeted(shard_idx, shmForwardBudget(), cfg);
}

/// 合并采样/兜底检查节拍：同一线程局部计数供 1/64 延迟采样与 1/1024
/// tx_dispatch 兜底检查共用，减少每轮一次 TLS 读改写。
threadlocal var forward_shm_tick: u32 = 0;

pub fn forwardShmTrafficBudgeted(shard_idx: u16, shm_budget: usize, cfg: *const config.Config) bool {
    if (shard_idx >= state.MAX_SHARDS) {
        std.log.warn("shm_forward.forwardShmTraffic: INVALID shard_idx={} >= MAX_SHARDS={}", .{ shard_idx, state.MAX_SHARDS });
        return false;
    }

    // P1-opt: 移除了 DIAG_forwardShmTraffic 采样日志。

    // 获取 shard 的 shm_fwd_lat 直方图数组用于子操作计时。
    // Debug 构建默认启用 trace；forwardShmTraffic 是忙轮询热路径，若每轮
    // 为 5 个 ScopeTimer 调用 clock_gettime，会在 KVM 下消耗约 12% CPU。
    // 直方图只用于趋势定位，按 1/64 调用采样即可，保留统计能力而不让观测
    // 开销主导数据面。
    forward_shm_tick +%= 1;
    const fwd_tick = forward_shm_tick;
    const sample_lat = (fwd_tick & 63) == 0;
    const rt = zig_api.runtimeHandle();
    // 一次性解析 shard 指针并复用：AppRuntimeWorker 极大（~1.6MB 步长），
    // 原实现每处 rt.shards[shard_idx] 都重复 bounds 检查 + imul + 基址计算。
    const shard: ?*@TypeOf(rt.shards[0]) = if (shard_idx < rt.shards.len) &rt.shards[shard_idx] else null;
    const lat: ?*[worker_stage.SHM_FWD_STAGES]trace.LatencyHistogram = if (!sample_lat) null else if (shard) |sh| &sh.shm_fwd_lat else null;

    // 跟踪是否有数据通过 drainTargetTxDispatch → zig_api.send() 写入 TCP 发送缓冲区。
    // IO worker waitOn 用此返回值守卫"二次 advance"，SHM 空闲时跳过 O(connections) 遍历。
    var did_send: bool = false;

    // ── 子操作 1: drainReapedTraffic ──
    // IO worker 没有 engine；跳过以避免 reapOn 空检查开销
    // P0-优化: 先检查 completion queue depth，空队列时跳过 drainReapedTraffic + ScopeTimer
    if (shard) |sh| {
        if (sh.protocolEngine() != null and sh.sessionTable().hasPendingCompletions()) {
            const t = if (lat) |l| trace.ScopeTimer.start(&l[@intFromEnum(worker_stage.ShmFwdStage.reaped)]) else null;
            defer if (t) |timer| timer.stop();
            reaped_traffic_mod.drainReapedTraffic(shard_idx, shm_budget);
        }
    }

    // ── 子操作 2: drainDeliveryAcks ──
    // 快路径：仅在确有 ack 可排空时测量
    if (state.takeDeliveryAckWork(shard_idx)) {
        const t = if (lat) |l| trace.ScopeTimer.start(&l[@intFromEnum(worker_stage.ShmFwdStage.acks)]) else null;
        defer if (t) |timer| timer.stop();
        if (traffic_retry_mod.drainDeliveryAcks(shard_idx, shm_budget)) {
            state.markDeliveryAckWork(shard_idx);
        }
    }

    // ── 子操作 3: retryPendingForShard ──
    if (state.takeRetryWork(shard_idx)) {
        const t = if (lat) |l| trace.ScopeTimer.start(&l[@intFromEnum(worker_stage.ShmFwdStage.retry)]) else null;
        defer if (t) |timer| timer.stop();
        if (traffic_retry_mod.retryPendingForShard(shard_idx, shm_budget)) {
            state.markRetryWork(shard_idx);
            state.armRetryTimer(shard_idx);
        } else {
            state.disarmRetryTimer(shard_idx);
        }
    }

    // ── 子操作 4: drainTxTraffic ──
    const tx_did_work: bool = blk: {
        const t = if (lat) |l| trace.ScopeTimer.start(&l[@intFromEnum(worker_stage.ShmFwdStage.tx_traffic)]) else null;
        defer if (t) |timer| timer.stop();
        break :blk tx_drain_mod.drainTxTraffic(shard_idx, cfg);
    };

    // ── 子操作 5: drainTargetTxDispatch ──
    // P1-opt: 通过 tx_dispatch_has_work 原子标志跳过空调用。
    // 原实现无条件调用 drainTargetTxDispatch，在 IO worker 1us spin 下导致
    // 3.58M 次/秒空调用，消耗 373% CPU（ScopeTimer + 函数调用开销）。
    // force_check 每 64 轮兜底，防止 flag race 导致条目卡住。
    {
        // P0-CPU-OPT 2026-08-01: force_check 间隔从 64 增加到 256。
        // 原值 64 在 busy-poll ~1.69M 次/秒 循环中产生 26K 次/秒 force_check。
        // 5 个 shard × 26K × 30s = 3.96M 次空调用（54% shm_fwd CPU）。
        // 256 间隔将 force_check 降至 6.6K 次/秒/shard，4x 减少。
        // P0-CPU-OPT 2026-08-02: 增加到 1024，因为 targetTxReady 已在 function
        // 尾部按需设置，不再需要高频 force_check 兜底。
        // 延长至 1024 后 force_check 降至 1.6K 次/秒/shard，空调用再减 4x。
        const force_check = (fwd_tick & 1023) == 0;
        if (force_check or sched.flags.hot[shard_idx].tx_dispatch_has_work.load(.acquire)) {
            const t = if (lat) |l| trace.ScopeTimer.start(&l[@intFromEnum(worker_stage.ShmFwdStage.tx_dispatch)]) else null;
            defer if (t) |timer| timer.stop();
            did_send = drainTargetTxDispatch(shard_idx, cfg) or did_send;
        }
        if (tx_did_work) did_send = true;
    }

    if (build_options.ipc_tx_poll_fallback) {
        _ = state_obs.counters.tx_fallback_poll_drains.fetchAdd(1, .monotonic);
        _ = tx_drain_mod.drainTxTraffic(shard_idx, cfg);
    }

    if (shard) |sh| {
        if (tx_did_work) {
            sh.drain_hot.consecutive_nonempty += 1;
            sh.drain_hot.consecutive_empty = 0;
            if (sh.drain_hot.drain_state == .idle) {
                sh.drain_hot.drain_state = .active;
            }
            if (sh.drain_hot.drain_state == .active and sh.drain_hot.consecutive_nonempty >= worker_stage.BUSY_THRESHOLD) {
                sh.drain_hot.drain_state = .busy;
                sh.drain_state_busy_count += 1;
            }
        } else {
            sh.drain_hot.consecutive_empty += 1;
            sh.drain_hot.consecutive_nonempty = 0;
            if (sh.drain_hot.drain_state == .busy and sh.drain_hot.consecutive_empty >= worker_stage.BUSY_DEGRADE_THRESHOLD) {
                sh.drain_hot.drain_state = .active;
                sh.drain_hot.consecutive_empty = 0;
            }
            if (sh.drain_hot.drain_state == .active and sh.drain_hot.consecutive_empty >= worker_stage.IDLE_THRESHOLD) {
                sh.drain_hot.drain_state = .idle;
                sh.drain_state_idle_count += 1;
            }
        }
    }

    if (shard) |sh| {
        if (sh.drain_hot.drain_state == .busy and !tx_did_work and sh.drain_hot.idle_streak < 3) {
            var poll_iter: u32 = 0;
            while (poll_iter < worker_stage.BUSY_POLL_ITERATIONS) : (poll_iter += 1) {
                sh.busy_poll_loops += 1;
                zig_api.processBackendCompletions();
                std.atomic.spinLoopHint();
                if (tx_drain_mod.drainTxTraffic(shard_idx, cfg)) {
                    sh.drain_hot.consecutive_nonempty += 1;
                    sh.drain_hot.consecutive_empty = 0;
                    did_send = drainTargetTxDispatch(shard_idx, cfg) or did_send;
                    // 继续下一轮 busy poll
                    poll_iter = 0;
                }
            }
        }
    }
    return did_send;
}

test "shm_forward: drainTxTraffic drains only apps assigned to the shard" {
    // 分布式 app TX drain 过滤验证：
    // - 非 drain shard 不消费 app 的 SHM TX ring、不碰其唤醒标志
    // - drain shard 消费 ring；目标队列不可用时恢复 pending_head（无条目丢失）
    const path = "/dev/shm/zlstack_uds_drain_filter_test";
    _ = std.os.linux.unlink(path);
    var pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 64, 2048, 64, true);
    var app = App{
        .app_id = 2,
        .drain_shard = 1,
        .pid = 0,
        .socket_fd = -1,
        .has_shm_pool = true,
        .shm_pool = pool,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 64),
    };
    defer {
        // App.deinit 使用 c_allocator；测试队列用 testing.allocator，需手动清理
        app.shm_pool.unlink();
        app.shm_pool.close();
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
    }
    defer state.deinitTxDispatches(); // 复位 tx_schedules / tx_work_pending / counters

    // drainTxTraffic 使用 per-shard 固定槽位表，注册 app
    app_registry.registry.global_apps_lock.lock();
    try app_registry.registry.global_apps.append(std.heap.c_allocator, &app);
    state.addDrainApp(&app) catch |err| {
        _ = app_registry.registry.global_apps.pop();
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    app_registry.registry.global_apps_lock.unlock();
    defer {
        state.removeDrainApp(&app);
        app_registry.registry.global_apps_lock.lock();
        for (app_registry.registry.global_apps.items, 0..) |live_app, i| {
            if (live_app == &app) {
                _ = app_registry.registry.global_apps.swapRemove(i);
                break;
            }
        }
        app_registry.registry.global_apps_lock.unlock();
        state.pruneStoppedTxSchedules();
    }

    // app 向 SHM TX ring 写入一条 TX descriptor（目标 shard 0）
    const conn_id = zabi.Handle.encode(.conn, 1, 0);
    try std.testing.expect(pool.txPush(.{ .conn_id = conn_id, .buf_index = 1, .offset = 0, .len = 10, .flags = 0 }));
    _ = pool.header.flags.fetchOr(zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING, .seq_cst);
    // 生产路径：noteAppTxReady 创建 schedule 条目并设置 drain shard 唤醒标志
    state.noteAppTxReady(&app);
    try std.testing.expect(sched.flags.hot[1].tx_work_pending.load(.acquire));
    try std.testing.expect(!sched.flags.hot[0].tx_work_pending.load(.acquire));

    // 非 drain shard（shard 0）不触碰该 app：唤醒标志保持，ring 不被消费
    try std.testing.expect(!tx_drain_mod.drainTxTraffic(0, cfg_injection.get()));
    try std.testing.expect(sched.flags.hot[1].tx_work_pending.load(.acquire));

    // drain shard（shard 1）消费 ring；测试环境目标队列未初始化（ready_efd=-1），
    // 派发失败 → restoreTxSchedule 恢复 pending_head，条目不能丢失
    try std.testing.expect(tx_drain_mod.drainTxTraffic(1, cfg_injection.get()));
    try std.testing.expect(!sched.flags.hot[1].tx_work_pending.load(.acquire));
    const head = state.appPendingTxHead(&app) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(conn_id, head.desc.conn_id);
    try std.testing.expectEqual(@as(u16, 0), zabi.Handle.decodeShard(head.desc.conn_id));

    const saved_adaptive = state.shared.g_adaptive_poll_wake.swap(true, .acq_rel);
    defer state.shared.g_adaptive_poll_wake.store(saved_adaptive, .release);
    app.worker_count = 2;
    _ = pool.header.flags.fetchAnd(~zabi.shm_pool.ShmWakeFlags.APP_WORKER_SLEEPING_MASK, .seq_cst);
    try std.testing.expect(state.appIsAwakeForShard(&app, 0));
    const worker_bit_0 = zabi.shm_pool.ShmWakeFlags.appWorkerSleepingBit(0).?;
    _ = pool.header.flags.fetchOr(worker_bit_0, .seq_cst);
    try std.testing.expect(!state.appIsAwakeForShard(&app, 0));
    try std.testing.expect(state.appIsAwakeForShard(&app, 1));
    try std.testing.expect(!state.appIsAwakeForShard(&app, 2));

    try std.testing.expect((pool.header.flags.load(.seq_cst) & zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING) != 0);
    try std.testing.expect(!sched.flags.hot[1].tx_work_pending.load(.acquire));
    try std.testing.expect(state.drainShardHasPendingTx(1));
    var sampled_drain = false;
    for (0..16) |_| {
        if (tx_drain_mod.drainTxTraffic(1, cfg_injection.get())) {
            sampled_drain = true;
            break;
        }
    }
    try std.testing.expect(sampled_drain);
    try std.testing.expect(state.prepareDrainShardSleep(1));
    try std.testing.expect((pool.header.flags.load(.seq_cst) & zabi.shm_pool.ShmWakeFlags.DAEMON_SLEEPING) != 0);
    state.clearDrainShardSleep(1);
    try std.testing.expect((pool.header.flags.load(.seq_cst) & zabi.shm_pool.ShmWakeFlags.DAEMON_SLEEPING) == 0);
    _ = pool.header.flags.fetchAnd(~zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING, .seq_cst);
    try std.testing.expect(!state.drainShardHasPendingTx(1));
    try std.testing.expect(!state.prepareDrainShardSleep(1));
    try std.testing.expect((pool.header.flags.load(.seq_cst) & zabi.shm_pool.ShmWakeFlags.DAEMON_SLEEPING) != 0);
    state.clearDrainShardSleep(1);
}
