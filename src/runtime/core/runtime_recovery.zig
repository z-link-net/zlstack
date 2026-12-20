//! Runtime 恢复（runtime_recovery）
//! 从 runtime.zig 拆分：queue rebind、runtime 恢复、stale runtime 扫描、
//! runtime 存活判定、关闭连接清理。
const std = @import("std");
const config_mod = @import("../../config.zig");
const bootstrap = @import("bootstrap.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const uds_state = @import("../../ipc/uds/state.zig");
const conn_state = @import("../../ipc/uds/state_conn.zig");
const worker_mod = @import("../worker/worker.zig");
const runtime_registry_mod = @import("runtime_registry.zig");
const StackRuntime = @import("runtime.zig").StackRuntime;
const monotonicNowNs = @import("runtime_tx.zig").monotonicNowNs;
const tx_helpers = @import("runtime_tx.zig");

/// 仅当所有生产者、邮箱、待处理 TX 与 detached 终止状态均已静默后，
/// 才重新绑定一个 QueueOwner。绑定发布是最后一步
/// 操作，因此整个排空期间陈旧能力始终被拒绝。
pub fn rebindQueue(
    self: *StackRuntime,
    queue_id: u32,
    backend_queue_id: u32,
    worker_id: u64,
    affinity: @import("binding_snapshot.zig").CoLocationDecision,
) !void {
    const shard = self.shardForQueue(queue_id) orelse return error.InvalidRuntime;
    const queue_runtime = shard.queue_runtime orelse return error.InvalidRuntime;
    // 在开始排空之前撤销 TX 准入。若仅在屏障之后
    // 撤销，生产者会在重绑定判定旧能力已静默期间
    // 重新填满邮箱。
    shard.runtime_context.revokeTxBinding();
    shard.runtime_context.stopRxProducers();

    var round: usize = 0;
    while (round < 16) : (round += 1) {
        _ = shard.drainTxOwnerCommands(self.config.worker_budget) catch return error.RebindBusy;
        while (shard.popPendingTxEnvelope()) |envelope| self.purgePendingTxEnvelope(envelope);
        var batch: [config_mod.GLOBAL_BATCH_SIZE]tx_envelope.TxEnvelope = undefined;
        while (true) {
            const count = shard.runtime_context.popTxBatch(shard.worker_id, &batch) catch break;
            if (count == 0) break;
            for (batch[0..count]) |envelope| self.purgePendingTxEnvelope(envelope);
        }
        _ = shard.purgePendingEngineTx();
        _ = self.claimDetachedFallbacks(queue_id);
        shard.processPendingFreePackets();
        if (shard.pendingEngineTxCount() == 0 and shard.teardownReady())
            break;
    }
    if (!shard.teardownReady()) return error.RebindBusy;
    shard.runtime_context.revokeTxBinding();
    try queue_runtime.bindBackendQueueWithAffinity(backend_queue_id, worker_id, affinity);
    shard.refreshTxBindingCapability();
}

/// 崩溃后恢复一个队列本地 Runtime。恢复刻意保持
/// 显式：除非租约回收、Context 重置与 Engine 重建全部成功，
/// 否则 Runtime 保持停止。
pub fn recoverRuntime(self: *StackRuntime, runtime_id: u16) runtime_registry_mod.RuntimeError!void {
    const entry = self.runtime_registry.get(runtime_id) orelse return error.InvalidRuntime;
    const queue_id = entry.queue_id orelse return error.InvalidRuntime;
    try self.runtime_registry.crash(runtime_id);
    const shard = self.shardForQueue(queue_id) orelse return error.InvalidRuntime;
    // 在重置崩溃的 Runtime 之前停止接受 TX 残余。
    // 待处理的引擎报文与类型化信封必须在其物理 owner 与
    // detached 账本仍存活时回收。
    _ = shard.purgePendingEngineTx();
    while (shard.popPendingTxEnvelope()) |envelope| {
        self.purgePendingTxEnvelope(envelope);
    }
    var tx_batch: [config_mod.GLOBAL_BATCH_SIZE]tx_envelope.TxEnvelope = undefined;
    while (true) {
        const count = shard.runtime_context.popTxBatch(shard.worker_id, &tx_batch) catch break;
        if (count == 0) break;
        for (tx_batch[0..count]) |envelope| self.purgePendingTxEnvelope(envelope);
    }
    _ = self.claimDetachedFallbacks(queue_id);
    var recovery_round: usize = 0;
    while (recovery_round < 16) : (recovery_round += 1) {
        for (self.shards) |*owner| {
            owner.processPendingFreePackets();
            _ = owner.drainTxOwnerCommands(self.config.worker_budget) catch return error.RuntimeRecoveryFailed;
        }
        // 在一个 QueueOwner 上处理的回调可能向另一个 QueueOwner
        // 入队逻辑终止动作。有界的重复遍历会弥合该跨分片间隙；
        // 若仍有残余，下面的就绪门闸仍会失败关闭。
    }
    _ = self.recoverRuntimeRxMailbox(runtime_id) catch return error.RuntimeRecoveryFailed;
    if (shard.queue_runtime) |queue_runtime| {
        _ = queue_runtime.recoverAfterRuntimeCrash(queue_runtime.ownerId()) catch return error.RuntimeRecoveryFailed;
        if (!queue_runtime.teardownReady()) {
            // 活跃的 detached 记录仍拥有回调/租约/owner
            // 动作。重启逻辑 Runtime 会使其旧
            // 绑定看起来仍存活，因此保持 Runtime 停止并失败关闭。
            return error.RuntimeRecoveryFailed;
        }
    }
    // RuntimeContext.recover 会销毁当前 Engine。普通 RX
    // 边车会钉住其来源的精确池代次，因此在物理 QueueOwner
    // 排空每个边车之前不要跨越该边界。
    // 这也能防止恢复流程替换 Engine 后，稍后通过新池
    // 释放旧的 PacketBuf。
    if (!shard.teardownReady()) return error.RuntimeRecoveryFailed;
    _ = self.runtime_pool.recover(runtime_id) catch return error.RuntimeRecoveryFailed;
    if (shard.is_io_worker and shard.initEngine(self.allocator, self.config) == null) {
        return error.RuntimeRecoveryFailed;
    }
    self.runtime_registry.restart(runtime_id) catch return error.RuntimeRecoveryFailed;
    if (self.runtime_pool.getByRuntimeId(runtime_id)) |context| {
        // 恢复会独立推进两个状态机。重新发布
        // registry 代次，使陈旧邮箱信封继续被拒绝，
        // 同时恢复后的上下文可以接受新的交接。
        context.setGeneration(self.runtime_registry.get(runtime_id).?.generation) catch return error.RuntimeRecoveryFailed;
    } else return error.RuntimeRecoveryFailed;
}

/// 显式恢复陈旧 Runtime，而不把恢复耦合到热路径。
/// 失败的 Runtime 保持停止，同时继续尝试其他陈旧 Runtime。
pub fn recoverStaleRuntimes(self: *StackRuntime, now_ns: u64, timeout_ns: u64) !usize {
    const max_stale_runtimes = 32;
    var stale_runtime_ids: [max_stale_runtimes]u16 = undefined;
    const stale_count = self.runtime_registry.collectStale(now_ns, timeout_ns, &stale_runtime_ids);
    var recovered: usize = 0;
    for (stale_runtime_ids[0..stale_count]) |runtime_id| {
        self.recoverRuntime(runtime_id) catch |err| {
            std.log.err("stale Runtime {} recovery failed: {}; Runtime remains stopped", .{ runtime_id, err });
            continue;
        };
        recovered += 1;
    }
    return recovered;
}

pub fn runtimeIsRunning(self: *StackRuntime, runtime_id: u16) bool {
    const entry = self.runtime_registry.get(runtime_id) orelse return false;
    return entry.state == .running;
}

/// 定期清理已关闭连接：回收 conn slot 并关闭已泄漏的 eventfd。
pub fn cleanupClosedConns(self: *StackRuntime, shard: *worker_mod.AppRuntimeWorker) void {
    const session = shard.sessionTable();
    const max = session.max_conns;
    if (max == 0 or session.free_conn_top >= max) return;

    // P1-fix: 增大清理预算，防止高压下 stale_conn 堆积导致 51% 重试命中死连接。
    // 原值 budget=64/scan_limit=512 在 400 连接高 churn 下不足，导致 cleanupClosedConns
    // 跟不上连接关闭速度，stale_conn 堆积至 51%，93% 时间浪费在 reap+retry。
    // P0-CPU-OPT 2026-08-01: budget 从 256 增至 512，scan_limit 从 2048 增至 4096。
    // 1000 rps 压测显示 stale_conn=18%（80510/441512），256 budget 不足以在 1s 窗口内
    // 清理所有 closed+terminal_pending 连接。512 budget 使每轮清理能力翻倍。
    const budget: usize = self.config.reclaim_gc_budget;
    const scan_limit: usize = self.config.reclaim_gc_scan_limit;
    // P2-fix: Terminal 超时兜底。app 停止或 delivery_queue 持续满时 terminal 事件
    // 无法投递，terminalIsPending() 永远为 true，连接 slot 永久泄漏。
    // P4-opt: 从 5s 降到 1s。5000 rps 压测显示 stale_conn=18%（235K/1.3M），
    // 5s 超时窗口内堆积大量 closed+terminal_pending 连接，retryConnDelivery 反复
    // 重试这些连接，35% delivery 调用浪费在 stale/no_pending 上。
    // 1s 超时将 stale 窗口缩短 5x，大幅减少无效重试。terminal 事件丢失影响极小：
    // zlwebserver 侧的连接超时（close_timeout）兜底孤儿连接清理。
    // P0-PERF 2026-08-04: 从 1s 恢复到 5s。1s 在 50 并发压测下导致 sess_miss=38
    // （连接被清理后数据包仍在到达），5s 窗口给足 terminal 投递时间，避免 session
    // 被过早回收。stale_conn 增长可通过 abandonStaleConnDelivery 的 connected 清理
    // 控制，不再依赖 1s 超时来减少 stale_conn。
    const TERMINAL_TIMEOUT_NS: u64 = @as(u64, self.config.reclaim_terminal_timeout_ms) * std.time.ns_per_ms;
    // close_conn/peer teardown 可能在未创建终止投递记录的情况下
    // 把物理连接标记为关闭。此时 terminal_noted_at_ns
    // 保持为零，terminalIsTimedOut() 便永远不会为真。在投递宽限期之后
    // 使用关闭时间戳作为有界兜底。
    const CLOSED_FORCE_TIMEOUT_NS: u64 = @as(u64, self.config.reclaim_closed_force_timeout_ms) * std.time.ns_per_ms;
    // P3-fix: 连接泄漏兜底。当引擎未生成 close 事件（如 FIN/RST 包被 AF_XDP RX 环丢弃），
    // 连接在 connected 状态永久停留。2 秒超时后强制关闭，防止连接表耗尽。
    const STALE_CONN_TIMEOUT_NS: u64 = @as(u64, self.config.reclaim_stale_conn_timeout_ms) * std.time.ns_per_ms;
    const now_ns = monotonicNowNs();
    var cleaned: usize = 0;
    var scanned: usize = 0;
    var idx = session.gc_cursor;
    // 诊断：分类统计被阻断回收的连接，用于定位 wedge 根因。
    var diag_visible: u64 = 0;
    var diag_blocked: u64 = 0;
    var diag_b_init: u64 = 0;
    var diag_b_closed_term_pending: u64 = 0;
    var diag_b_conn_no_ts: u64 = 0;
    var diag_b_conn_young: u64 = 0;
    var diag_b_other: u64 = 0;
    var diag_max_age_ns: u64 = 0;
    var diag_max_blocked_age_ns: u64 = 0;

    while (scanned < scan_limit and cleaned < budget) {
        scanned += 1;
        if (session.conn_in_use.isSet(idx)) {
            const conn = &session.conns[idx];
            // FIX: 仅当连接已关闭且无 pending terminal 事件时才回收。
            // 原 code 只检查 state == .closed 就 destroyConn，但 zlink 发出的
            // .closed/.reset/.err 事件需要通过 terminal 投递通知 zlwebserver。
            // 若 terminal 还在投递中（pending/materialized/queued/staged_wakeup_pending），
            // destroyConn 会导致 noteTerminalAndRetry 找不到连接，terminal 永久丢失，
            // zlwebserver 侧产生孤儿连接（已压测验证：51 个孤儿连接堆积）。
            // terminalIsPending() 在 markQueuedWakeDelivered 后变为 false，
            // 此时连接可安全回收。
            //
            // P2-fix: 增加 terminal 超时兜底。terminal 事件 pending 超过 5 秒后
            // 强制回收，防止 app 停止/eventfd 关闭/delivery_queue 满导致 slot 永久泄漏。
            // P3-fix: 增加连接泄漏兜底。connected 状态超过 30 秒且无终端事件，
            // 说明引擎未生成 close 事件（FIN/RST 包丢失），强制关闭。
            const closed_for = if (conn.closed_at_ns != 0 and now_ns >= conn.closed_at_ns)
                now_ns - conn.closed_at_ns
            else
                0;
            const closed_force_clean = conn.state == .closed and closed_for >= CLOSED_FORCE_TIMEOUT_NS;
            const can_clean = (conn.state == .closed and
                (!conn.terminalIsPending() or conn.terminalIsTimedOut(now_ns, TERMINAL_TIMEOUT_NS) or closed_force_clean)) or
                (conn.state == .connected and conn.connected_at_ns > 0 and
                    (now_ns -% conn.connected_at_ns) >= STALE_CONN_TIMEOUT_NS);
            // P1-PERF 2026-08-03: 引擎仍持有连接时不清除。
            // 如果 engine.close 尚未被调用（zlink_conn 非 null），
            // 销毁会导致引擎为新连接生成重复事件，引发 stale_conn 风暴。
            // P0-FORCE-GC 2026-08-19: terminal 超时后强制清除 zlink_conn。
            // 当 terminal 事件超时（TERMINAL_TIMEOUT_NS）后，引擎可能已经
            // 不会再发出 close 事件（FIN 丢失、eventfd 关闭等），zlink_conn
            // 永久非 null 导致连接 slot 永久泄漏，close_pending_gc 堆积。
            const engine_has_conn = conn.zlink_conn != null;
            const stale_connected = conn.state == .connected and conn.connected_at_ns > 0 and
                (now_ns -% conn.connected_at_ns) >= STALE_CONN_TIMEOUT_NS;
            const force_clean = can_clean and engine_has_conn and
                ((conn.state == .closed and conn.terminalIsTimedOut(now_ns, TERMINAL_TIMEOUT_NS)) or stale_connected);
            const force_clean_with_closed_fallback = can_clean and engine_has_conn and
                (force_clean or closed_force_clean);
            if (force_clean_with_closed_fallback) {
                // 强制解绑 zlink_conn，允许连接被回收
                if (conn.zlink_conn) |zconn| {
                    if (shard.protocolEngine()) |engine| {
                        engine.purgeConn(zconn);
                    }
                }
                session.unbindZlinkConn(idx);
            }
            const effective_can_clean = can_clean and (force_clean_with_closed_fallback or !engine_has_conn);
            if (effective_can_clean) {
                // P3-fix: 如果是连接泄漏兜底（connected 状态超时），先 markClosed 和
                // noteTerminal 以维持生命周期计数器一致性，再清理 UDS 状态。
                if (conn.state == .connected) {
                    conn.markClosed();
                    conn.noteTerminal(.closed);
                    conn.terminal_pending_behind_staged = false;
                }
                const si = shard.shard_idx;
                if (si < uds_state.MAX_SHARDS and idx < uds_state.MAX_CONNS_PER_SHARD) {
                    // P0-fix: 使用 per-shard 锁替代 global_apps_lock，消除跨 shard 争用。
                    conn_state.tables.conn_apps_locks[si].lock();
                    conn_state.tables.conn_apps[si][idx] = null;
                    const rx_efd = conn_state.tables.conn_rx_eventfds[si][idx];
                    const tx_efd = conn_state.tables.conn_tx_eventfds[si][idx];
                    if (rx_efd != -1) _ = std.os.linux.close(rx_efd);
                    if (tx_efd != -1) _ = std.os.linux.close(tx_efd);
                    conn_state.tables.conn_rx_eventfds[si][idx] = -1;
                    conn_state.tables.conn_tx_eventfds[si][idx] = -1;
                    uds_state.markTxEpollRegistryDirty();
                    conn_state.tables.conn_apps_locks[si].unlock();
                }
                session.destroyConn(idx);
                cleaned += 1;
            } else {
                diag_visible += 1;
                const age_ns = if (conn.connected_at_ns != 0 and now_ns >= conn.connected_at_ns) now_ns - conn.connected_at_ns else 0;
                if (age_ns > diag_max_age_ns) diag_max_age_ns = age_ns;
                if (age_ns > diag_max_blocked_age_ns) diag_max_blocked_age_ns = age_ns;
                diag_blocked += 1;
                if (conn.state == .init) {
                    diag_b_init += 1;
                } else if (conn.state == .closed and conn.terminalIsPending() and !conn.terminalIsTimedOut(now_ns, TERMINAL_TIMEOUT_NS) and !closed_force_clean) {
                    diag_b_closed_term_pending += 1;
                } else if (conn.state == .connected and conn.connected_at_ns == 0) {
                    diag_b_conn_no_ts += 1;
                } else if (conn.state == .connected) {
                    diag_b_conn_young += 1;
                } else {
                    diag_b_other += 1;
                }
            }
        }
        idx = (idx + 1) % max;
        if (idx == session.gc_cursor) break;
    }
    if (diag_blocked > 0) {
        // P0-PERF 2026-08-31: 原实现用调用次数节流（diag_tick % 400），在持续负载下
        // cleanupClosedConns 每轮热循环都会调用，且 diag_blocked 含健康的 in-flight
        // 连接，可能每秒刷数百上千条 RECLAIM_BLOCKED 日志。改为墙钟节流：同一 shard
        // 每 10 秒最多输出一次，且不统计 healthy .init/.connected 卡死（仅做展示）。
        const rec_diag = struct {
            threadlocal var last_log_ms: i64 = 0;
        };
        const now_ms_blk: i64 = blk: {
            var ts: std.os.linux.timespec = undefined;
            _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
            break :blk ts.sec * 1000 + @divTrunc(ts.nsec, 1_000_000);
        };
        // 仅节流打印，不改变真实卡死特征 b_closed_term_pending/b_other 的统计。
        if (now_ms_blk - rec_diag.last_log_ms >= 10_000) {
            rec_diag.last_log_ms = now_ms_blk;
            std.log.warn("RECLAIM_BLOCKED shard={d} visible={d} blocked={d} b_init={d} b_closed_term_pending={d} b_conn_no_ts={d} b_conn_young={d} b_other={d} cleaned={d} scanned={d} max_age_ms={d} max_blocked_age_ms={d}", .{
                shard.shard_idx,             diag_visible,                        diag_blocked, diag_b_init, diag_b_closed_term_pending,
                diag_b_conn_no_ts,           diag_b_conn_young,                   diag_b_other, cleaned,     scanned,
                diag_max_age_ns / 1_000_000, diag_max_blocked_age_ns / 1_000_000,
            });
        }
    }
    session.gc_cursor = idx;
}
