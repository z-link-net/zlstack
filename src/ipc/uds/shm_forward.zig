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
pub const drainAllReapedTraffic = reaped_traffic_mod.drainAllReapedTraffic;
const traffic_retry_mod = @import("traffic_retry.zig");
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

/// SHM 单轮转发预算：默认 512，可用 ZLSTACK_SHM_FWD_BUDGET 覆盖（进程启动后首次读取）。
fn shmForwardBudget() usize {
    const cached = state.shared.shm_fwd_budget.load(.monotonic);
    if (cached != 0) return cached;
    var budget: usize = 512;
    if (std.c.getenv("ZLSTACK_SHM_FWD_BUDGET")) |raw| {
        budget = std.fmt.parseInt(usize, std.mem.span(raw), 10) catch 512;
        if (budget == 0) budget = 512;
    }
    state.shared.shm_fwd_budget.store(budget, .monotonic);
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

    _ = cfg;

    return false;
}
