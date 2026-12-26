//! UDS 连接重试交付（traffic_retry）
//! 从 shm_forward.zig 拆分：连接级重试交付、交付/终止 ack 重试、
//! 重放重试轮次。
const std = @import("std");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const state_obs = @import("state_observability.zig");
const retry_wake = @import("retry_wake.zig");
const app_mod = @import("app.zig");
const conn_mod = @import("../../core/conn.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const route_mod = @import("delivery_route.zig");
const Handle = zabi.Handle;

const zabi = @import("zlstack_abi");
const App = app_mod.App;
const DeliveryItem = app_mod.DeliveryItem;
// 共享条目构造函数保留在 shm_forward.zig
const shm_forward_mod = @import("shm_forward.zig");
const makeControlItem = shm_forward_mod.makeControlItem;

const RetryContext = struct {
    shard_idx: u16,
    retryable: bool = false,
};
const makeRecvItem = shm_forward_mod.makeRecvItem;
const makeTerminalItem = shm_forward_mod.makeTerminalItem;
const tryDirectDelivery = shm_forward_mod.tryDirectDelivery;
const abandonStaleConnDelivery = shm_forward_mod.abandonStaleConnDelivery;

fn retryConnDelivery(shard_idx: u16, conn_id: u64, conn: *conn_mod.Conn) bool {
    const local_id: u64 = Handle.decodeLocalId(conn_id);
    if (shard_idx >= state.MAX_SHARDS or local_id >= state.MAX_CONNS_PER_SHARD) {
        _ = state_obs.counters.retry_delivery_stale_conn.fetchAdd(1, .monotonic);
        return false;
    }

    // P2-fix: 加锁前检查连接状态，提前跳过已关闭连接，避免 51% 无效锁获取。
    // conn.state 是 atomic ref 可安全无锁读取；closed 状态是终态不会回退。
    // FIX: 允许 terminal 事件（连接关闭通知）通过。原代码对所有 closed 连接直接返回
    // false，导致 terminal 事件永远无法送达 zlwebserver。zlwebserver 不知道连接已关闭，
    // 402 个孤儿连接堆积 + stale_conn=63% CPU 浪费在反复重试已关闭连接。
    if (conn.state == .closed and !conn.terminalIsPending() and conn.recv_delivery != .pending) {
        _ = state_obs.counters.retry_delivery_stale_conn.fetchAdd(1, .monotonic);
        // FIX: 返回 true 停止重试。返回 false 会导致 retry loop 空转。
        return true;
    }

    // Fix: 移除 conn_apps == null 无锁早期检查。
    // 原检查导致 67% false positive stale_conn：accept IPC 完成前 conn_apps 为 null，
    // 但连接已 ESTABLISHED 并有 TX 数据发送。TX 数据被误判为 stale 并重试，
    // 重试风暴导致 delivery total=16339（8x 于 2002 HTTP 响应）。
    // 加锁后的检查（line 140）是权威的：若 conn_apps 仍为 null 才是真正 stale。

    // P0-fix: 使用 per-shard 锁替代 global_apps_lock，消除 4-worker 跨 shard 争用。
    conn_state.tables.conn_apps_locks[shard_idx].lock();
    const app = conn_state.tables.conn_apps[shard_idx][local_id] orelse {
        conn_state.tables.conn_apps_locks[shard_idx].unlock();
        _ = state_obs.counters.retry_delivery_stale_conn.fetchAdd(1, .monotonic);
        _ = state_obs.counters.retry_delivery_stale_no_app.fetchAdd(1, .monotonic);

        // P0-CRITICAL-FIX：切勿在此调用 abandonStaleConnDelivery！
        // 在 TCP accept（数据到达时会生成 recv_ready）
        // 与 IPC accept_conn 完成之间的窗口内，conn_apps 为 null。
        // 若放弃它，会把 recv_delivery 清为 .idle，永久丢弃数据事件。
        // 改为返回 true 以阻止重试循环空转。交付保持 .pending。
        // 当 accept_conn 完成时，installConnAppStateAndReplay 调用 replayPendingForConn，
        // 唤醒重试循环，此时 conn_apps 会被填充！
        return true;
    };
    if (app.stopping.load(.acquire)) {
        conn_state.tables.conn_apps_locks[shard_idx].unlock();
        _ = state_obs.counters.retry_delivery_stale_conn.fetchAdd(1, .monotonic);
        _ = state_obs.counters.retry_delivery_stale_stopping.fetchAdd(1, .monotonic);
        abandonStaleConnDelivery(conn);
        return false;
    }
    if (!app.retainProducer()) {
        conn_state.tables.conn_apps_locks[shard_idx].unlock();
        _ = state_obs.counters.retry_delivery_stale_conn.fetchAdd(1, .monotonic);
        _ = state_obs.counters.retry_delivery_stale_retain.fetchAdd(1, .monotonic);
        abandonStaleConnDelivery(conn);
        return false;
    }
    const conn_rx_efd = conn_state.tables.conn_rx_eventfds[shard_idx][local_id];
    conn_state.tables.conn_apps_locks[shard_idx].unlock();
    defer app.releaseProducer();
    if (conn_rx_efd == -1 or app.stopping.load(.acquire)) {
        _ = state_obs.counters.retry_delivery_stale_conn.fetchAdd(1, .monotonic);
        _ = state_obs.counters.retry_delivery_stale_efd.fetchAdd(1, .monotonic);
        abandonStaleConnDelivery(conn);
        return false;
    }
    // Stage3-①: 表内共享通道 fd 归一化为该 shard 归属 worker 的 per-worker
    // RX eventfd（表存储保持共享 fd 语义，private_rx_conns_count 统计不受影响）。
    const rx_efd: i32 = if (conn_rx_efd == app.rx_efd) app.rxEfdForShard(shard_idx) else conn_rx_efd;

    // 已入队条目由 App 交付消费者拥有。已物化
    // 描述符仍属于该 shard，必须在不再从 engine
    // 读取数据包的情况下重试。
    // FIX: 对已关闭连接，跳过非 terminal 的 staged descriptor，直接投递 terminal 事件。
    // 原 code 对 closed 连接仍尝试投递 connected/recv_ready/send_ready，这些在 closed
    // 连接上无意义且阻塞 terminal 事件投递。clearNonTerminalStaged 清除非 terminal
    // staged descriptor，为 terminal 物化腾出空间（markTerminalDescriptorMaterialized
    // 断言 staged_desc == null）。
    if (conn.state == .closed and conn.hasStagedDescriptor() and conn.stagedDeliveryKind() != null) {
        if (conn.stagedDeliveryKind() != .recv_ready) {
            conn.clearNonTerminalStaged();
        }
    }
    if (conn.hasStagedDescriptor()) {
        if (!conn.hasMaterializedDescriptor()) {
            _ = state_obs.counters.retry_delivery_no_pending.fetchAdd(1, .monotonic);
            return false;
        }
        const desc = conn.staged_desc.?;
        const safe_shard_for_route = shard_idx % route_mod.MAX_ROUTE_SHARDS;
        const route = conn.stagedDeliveryRoute() orelse
            (route_mod.DeliveryRouteSidecarV1.legacy(safe_shard_for_route) catch {
                _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
                return false;
            });
        const item_kind: app_mod.DeliveryKind = if (conn.stagedDeliveryKind()) |kind| switch (kind) {
            .connected => .connected,
            .recv_ready => .recv_ready,
            .send_ready => .send_ready,
        } else .terminal;
        const item = DeliveryItem.init(
            route,
            conn_id,
            item_kind,
            desc,
            rx_efd,
            true,
            pipeline.monotonicNowNs(),
            state.MAX_SHARDS,
        ) catch {
            _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
            return false;
        };
        // P0-DIRECT-DELIVERY 2026-08-02: 优先尝试直接 SHM 交付，绕过 MPSC 队列和 UDS worker。
        // tryDirectDelivery 只处理 recv_ready 数据项；控制项（connected/send_ready/terminal）
        // 仍走既有 MPSC 队列路径。直接交付成功时跳过 queue push + signalDeliveryWorkForApp。
        if (!tryDirectDelivery(app, conn, item)) {
            if (!app.delivery_queue.push(item)) {
                pipeline.incShmPushFail();
                _ = state_obs.counters.retry_delivery_queue_full.fetchAdd(1, .monotonic);
                // P4-opt: closed 连接的 terminal 投递失败时返回 false，打破 tight retry loop。
                if (conn.state == .closed and item.kind == .terminal) return false;
                return true;
            }
            pipeline.incShmPushOk();
            // ── 控制面投递计数 ──
            if (item.kind == .connected) _ = state_obs.counters.control_delivery_connected.fetchAdd(1, .monotonic);
            if (item.kind == .send_ready) _ = state_obs.counters.control_delivery_send_ready.fetchAdd(1, .monotonic);
            if (item.kind == .terminal) _ = state_obs.counters.control_delivery_terminal.fetchAdd(1, .monotonic);
            if (item.kind == .terminal) {
                conn.markTerminalDescriptorQueuedWithRoute(desc, item.route);
            } else {
                conn.markDescriptorQueuedWithRoute(switch (item.kind) {
                    .connected => .connected,
                    .recv_ready => .recv_ready,
                    .send_ready => .send_ready,
                    .terminal => unreachable,
                }, desc, item.route);
            }
            state.signalDeliveryWorkForApp(app);
        }
        _ = state_obs.counters.retry_delivery_ok.fetchAdd(1, .monotonic);
        // P0-fix: 成功投递后恢复 cooldown，允许正常频率重试后续条目。
        if (shard_idx < state.MAX_SHARDS) {
            retry_wake.shared.retry_timers[shard_idx].cooldown_ms.store(2, .release);
        }
        return false;
    }
    const item: DeliveryItem = if (conn.terminalIsPending() and conn.recv_delivery != .pending)
        makeTerminalItem(shard_idx, conn, rx_efd, conn_id)
    else blk: {
        const kind = conn.nextPendingDelivery() orelse {
            if (conn.terminalIsPending()) {
                break :blk makeTerminalItem(shard_idx, conn, rx_efd, conn_id);
            }
            _ = state_obs.counters.retry_delivery_no_pending.fetchAdd(1, .monotonic);
            return false;
        };
        switch (kind) {
            .connected, .send_ready => break :blk makeControlItem(shard_idx, conn_id, rx_efd, kind),
            .recv_ready => {
                const result = makeRecvItem(shard_idx, app, rx_efd, conn_id);
                switch (result) {
                    .item => |i| break :blk i,
                    .no_data => {
                        conn.clearDelivery(.recv_ready);
                        if (conn.terminalIsPending()) {
                            break :blk makeTerminalItem(shard_idx, conn, rx_efd, conn_id);
                        }
                        _ = state_obs.counters.retry_delivery_no_pending.fetchAdd(1, .monotonic);
                        return false;
                    },
                    .alloc_fail, .recv_error => {
                        _ = state_obs.counters.retry_delivery_alloc_fail.fetchAdd(1, .monotonic);
                        // SHM pool 耗尽：使用更长冷却（100ms）让
                        // app 排空 buffer，避免 2ms 重试风暴。
                        if (shard_idx < state.MAX_SHARDS) {
                            retry_wake.shared.retry_timers[shard_idx].cooldown_ms.store(100, .release);
                        }
                        return true;
                    },
                }
            },
        }
    };
    if (item.kind == .terminal) {
        conn.markTerminalDescriptorMaterializedWithRoute(item.desc, item.route);
    } else {
        conn.markDescriptorMaterializedWithRoute(switch (item.kind) {
            .connected => .connected,
            .recv_ready => .recv_ready,
            .send_ready => .send_ready,
            .terminal => unreachable,
        }, item.desc, item.route);
    }
    // P0-DIRECT-DELIVERY 2026-08-02: 优先尝试直接 SHM 交付，绕过 MPSC 队列和 UDS worker。
    if (!tryDirectDelivery(app, conn, item)) {
        if (!app.delivery_queue.push(item)) {
            pipeline.incShmPushFail();
            _ = state_obs.counters.retry_delivery_queue_full.fetchAdd(1, .monotonic);
            // P4-opt: 同上 — closed 连接的 terminal 投递失败时打破 retry loop。
            if (conn.state == .closed and item.kind == .terminal) return false;
            return true;
        }
        pipeline.incShmPushOk();
        // ── 控制面投递计数 ──
        if (item.kind == .connected) _ = state_obs.counters.control_delivery_connected.fetchAdd(1, .monotonic);
        if (item.kind == .send_ready) _ = state_obs.counters.control_delivery_send_ready.fetchAdd(1, .monotonic);
        if (item.kind == .terminal) _ = state_obs.counters.control_delivery_terminal.fetchAdd(1, .monotonic);
        if (item.kind == .terminal) {
            conn.markTerminalDescriptorQueuedWithRoute(item.desc, item.route);
        } else {
            conn.markDescriptorQueuedWithRoute(switch (item.kind) {
                .connected => .connected,
                .recv_ready => .recv_ready,
                .send_ready => .send_ready,
                .terminal => unreachable,
            }, item.desc, item.route);
        }
        state.signalDeliveryWorkForApp(app);
    }
    _ = state_obs.counters.retry_delivery_ok.fetchAdd(1, .monotonic);
    // P0-fix: 成功投递后恢复 cooldown，允许正常频率重试后续条目。
    if (shard_idx < state.MAX_SHARDS) {
        retry_wake.shared.retry_timers[shard_idx].cooldown_ms.store(2, .release);
    }
    return false;
}

pub fn noteDeliveryAndRetry(shard_idx: u16, conn_id: u64, kind: conn_mod.DeliveryKind) void {
    const rt = zig_api.runtimeHandle();
    if (shard_idx >= rt.shards.len) return;
    const session = rt.shards[shard_idx].sessionTable();
    const conn = session.getConnByHandle(conn_id) orelse return;
    conn.noteDelivery(kind);
    // P6-opt: 跳过 staged 但非 materialized 的连接（.queued / .staged_wakeup_pending）。
    // 这些连接正在等待 app ack，重试只会命中 no_pending（28% delivery 浪费来源）。
    // 新数据在 app ack 后由 engine.advance() 重新生成 recv_ready 事件投递。
    if (conn.hasStagedDescriptor() and !conn.hasMaterializedDescriptor()) return;
    if (retryConnDelivery(shard_idx, conn_id, conn)) state.markRetryWork(shard_idx);
}

pub fn noteTerminalAndRetry(shard_idx: u16, conn_id: u64, kind: conn_mod.TerminalKind) void {
    const rt = zig_api.runtimeHandle();
    if (shard_idx >= rt.shards.len) return;
    const session = rt.shards[shard_idx].sessionTable();
    const conn = session.getConnByHandle(conn_id) orelse return;
    conn.noteTerminal(kind);
    // P6-opt: 对非 closed 连接，跳过 staged 但非 materialized 的重试。
    // closed 连接需要 clearNonTerminalStaged 为 terminal 腾出空间，不能跳过。
    if (conn.state != .closed and conn.hasStagedDescriptor() and !conn.hasMaterializedDescriptor()) return;
    if (retryConnDelivery(shard_idx, conn_id, conn)) state.markRetryWork(shard_idx);
}

fn retryConnection(ctx: *RetryContext, local_id: u64, conn: *conn_mod.Conn) void {
    // P4-opt: 快速跳过无 pending 数据的连接，避免 conn_apps_locks 获取 + retryConnDelivery 开销。
    // 5000 rps 压测显示 no_pending=225K（17%），每次都经过 lock→check→unlock 后才发现无数据。
    // 此处无锁检查（字段读）可过滤绝大多数空连接，仅对有实际待投递数据的连接调 retryConnDelivery。
    // 注意：closed+terminal_pending 的连接必须通过（terminal 事件需投递）。
    //
    // P6-opt: 跳过 staged 但非 materialized 的连接（.queued / .staged_wakeup_pending）。
    // 这些连接正在等待 app ack（drainDeliveryAcks → markQueuedWakeDelivered），
    // 重试完全无效。1000 并发压测显示 no_pending=217K(28%)，每次浪费 lock+lookup+retainProducer。
    // 消除此浪费可释放 ~28% delivery CPU 给 RX/TX 处理，降低 P99 并防止压测后 retry storm 卡死。
    if (conn.state != .closed) {
        if (!conn.hasStagedDescriptor() and conn.nextPendingDelivery() == null) return;
        // staged 但非 materialized = 等待 app ack，跳过
        if (conn.hasStagedDescriptor() and !conn.hasMaterializedDescriptor()) return;
    } else {
        // closed 连接
        // P1-PERF 2026-08-03: 无 terminal pending 且无 staged descriptor 且无 pending recv → 跳过
        if (!conn.terminalIsPending() and !conn.hasStagedDescriptor() and conn.recv_delivery != .pending) return;
        // 无 terminal pending 但有 staged descriptor → stale 连接，直接清理（保留 recv_ready）
        if (!conn.terminalIsPending() and conn.hasStagedDescriptor() and conn.stagedDeliveryKind() != .recv_ready) {
            conn.clearNonTerminalStaged();
            return;
        }
        if (conn.hasStagedDescriptor() and !conn.hasMaterializedDescriptor()) {
            const is_terminal_staged = (conn.stagedDeliveryKind() == null);
            if (is_terminal_staged or !conn.terminalIsPending()) return;
        }
    }
    const conn_id = Handle.encode(.conn, local_id, ctx.shard_idx);
    ctx.retryable = retryConnDelivery(ctx.shard_idx, conn_id, conn) or ctx.retryable;
}

fn replayRetryPass(shard_idx: u16, budget: usize) bool {
    const rt = zig_api.runtimeHandle();
    if (shard_idx >= rt.shards.len) return false;
    const session = rt.shards[shard_idx].sessionTable();
    var ctx = RetryContext{ .shard_idx = shard_idx };
    const visited = session.forEachRetryable(session.retryCursor(), budget, &ctx, retryConnection);
    // P5-fix: 仅当存在真正需要重试的投递失败时才返回 true（触发 markRetryWork）。
    // 原代码 `ctx.retryable or visited == budget` 在所有连接均为 stale_conn 时仍返回 true，
    // 导致 retry loop 无限循环（每秒 1273 次空转，88% 时间浪费在 reaping+retry）。
    // cursor 已在 forEachRetryable 内推进，下次有新事件触发 markRetryWork 时会从新位置继续。
    _ = visited;
    return ctx.retryable;
}

/// 返回 true 表示 budget 耗尽、可能仍有未排空的 ack（调用方须重新置位）。
pub fn drainDeliveryAcks(shard_idx: u16, budget: usize) bool {
    if (shard_idx >= state.MAX_SHARDS) return false;
    const rt = zig_api.runtimeHandle();
    if (shard_idx >= rt.shards.len) return false;
    const session = rt.shards[shard_idx].sessionTable();
    var b: usize = budget;
    while (b > 0) : (b -= 1) {
        const ack = state.dequeueDeliveryAck(shard_idx) orelse return false;
        ack.item.validate(state.MAX_SHARDS) catch continue;
        route_mod.validateLegacyAckRoute(ack.item.route, shard_idx, state.MAX_SHARDS) catch continue;
        const conn = session.getConnByHandle(ack.item.conn_id) orelse continue;
        if (!conn.hasStagedDescriptor()) continue;
        const staged = conn.staged_desc.?;
        const delivered = ack.item.desc;
        if (staged.conn_id != delivered.conn_id or
            staged.buf_index != delivered.buf_index or
            staged.offset != delivered.offset or
            staged.len != delivered.len or
            staged.flags != delivered.flags) continue;
        conn.markQueuedWakeDelivered();
        // 仅在确有工作时才尝试重试 —— 避免空闲 conn 每 ack 获取 global_apps_lock。
        // 注意：不在此处投机性 re-pend recv_ready。当 SHM pool 耗尽时，re-pend 会导致
        // retryConnDelivery 百万次空转调用 allocBuffer（99% alloc_fail），烧 CPU。
        // recv_ready 事件由 engine.advance() 在 TCP 接收缓冲区有新数据时自然生成。
        if (conn.terminalIsPending() or conn.nextPendingDelivery() != null) {
            if (retryConnDelivery(shard_idx, ack.item.conn_id, conn)) state.markRetryWork(shard_idx);
        }
        // P1-FIX 2026-08-03: app 已消费 SHM ring 槽位（ack 到达），腾出空间。
        // 唤醒对应 UDS worker 重试 App 级 delivery_retry 队列中因 ring 满
        // 而积压的 item（否则 retry 队列卡死，DELIVERY_AGE 秒级积压）。
        const ack_local = Handle.decodeLocalId(ack.item.conn_id);
        if (shard_idx < state.MAX_SHARDS and ack_local < state.MAX_CONNS_PER_SHARD) {
            conn_state.tables.conn_apps_locks[shard_idx].lock();
            const ack_app = conn_state.tables.conn_apps[shard_idx][ack_local];
            const ack_worker = if (ack_app) |a| a.uds_worker_id else null;
            conn_state.tables.conn_apps_locks[shard_idx].unlock();
            if (ack_worker) |w| state.signalDeliveryWorkForWorker(w);
        }
    }
    return true;
}
pub fn retryPendingForShard(shard_idx: u16, budget: usize) bool {
    return replayRetryPass(shard_idx, budget);
}
