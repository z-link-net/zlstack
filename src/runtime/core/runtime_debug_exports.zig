//! 调试导出函数（runtime_debug_exports）
//! 从 runtime.zig 拆分：所有 debug* / afXdpQueueSnapshot 函数。
//! 这些函数通过 pub const 委托在 runtime.zig 中 re-export，
//! 调用方代码无需修改。
const std = @import("std");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const config_mod = @import("../../config.zig");
const worker_mod = @import("../worker/worker.zig");
const completion = @import("../../core/completion.zig");
const session_mod = @import("../../core/session.zig");
const tap_backend = @import("../../backend/tap.zig");
const af_xdp_backend = @import("../../backend/af_xdp.zig");
const debug_mod = @import("runtime_debug.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const runtime_registry_mod = @import("runtime_registry.zig");
const obs_stats = @import("../../observability/stats.zig");
const tx_helpers = @import("runtime_tx.zig");
const monotonicNowNs = tx_helpers.monotonicNowNs;
const lock_metrics = @import("protocol_lock_metrics.zig");

const StackRuntime = @import("runtime.zig").StackRuntime;

const DebugConnInfo = debug_mod.DebugConnInfo;
const DebugCompletionInfo = debug_mod.DebugCompletionInfo;
const DebugListenerInfo = debug_mod.DebugListenerInfo;
const DebugAfXdpInfo = debug_mod.DebugAfXdpInfo;
const DebugRuntimeInfo = debug_mod.DebugRuntimeInfo;
const DebugAppRuntimeInfo = debug_mod.DebugAppRuntimeInfo;
const DebugAppRuntimeSnapshot = debug_mod.DebugAppRuntimeSnapshot;
const DebugIoPlaneInfo = debug_mod.DebugIoPlaneInfo;
const DebugFrameSummary = tap_backend.DebugFrameSummary;

pub fn debugConn(self: *StackRuntime, conn_id: u64) ?DebugConnInfo {
    const shard = self.shardForConn(conn_id) orelse return null;
    const local_id = zabi.Handle.decodeLocalId(conn_id);
    const conn = shard.sessionTable().getConn(local_id) orelse return null;
    var tcp_state: ?zlink.TcpState = null;
    var remote_ip: u32 = 0;
    var remote_port: u16 = 0;
    var local_ip: u32 = 0;
    if (shard.protocolEngine()) |engine| {
        if (conn.zlink_conn) |zconn| {
            if (engine.sessions.getByConnHandle(zconn)) |session| {
                tcp_state = session.tcp_state;
                remote_ip = session.key.remote_ip;
                remote_port = session.key.remote_port;
                local_ip = session.key.local_ip;
            }
        }
    }
    return .{
        .conn_id = conn.id,
        .worker = conn.worker,
        .listener_id = conn.listener_id,
        .local_port = conn.local_port,
        .zlink_bound = conn.zlink_conn != null,
        .session_state = conn.state,
        .rx_ready = conn.flags.rx_ready,
        .tx_ready = conn.flags.tx_ready,
        .rx_bytes = conn.rx_bytes,
        .tx_bytes = conn.tx_bytes,
        .tcp_state = tcp_state,
        .remote_ip = remote_ip,
        .remote_port = remote_port,
        .local_ip = local_ip,
    };
}

pub fn debugListener(self: *StackRuntime, listener_id: u64) ?DebugListenerInfo {
    const shard = self.shardForListener(listener_id) orelse return null;
    const local_id = zabi.Handle.decodeLocalId(listener_id);
    const listener = shard.sessionTable().getListener(local_id) orelse return null;
    return .{
        .listener_id = listener.id,
        .worker = listener.worker,
        .port = listener.port,
        .active = listener.active,
        .zlink_bound = listener.runtime_state.zlink_listener_bound,
        .backend_queue_bound = listener.runtime_state.backend_queue_bound,
        .xskmap_registered = listener.runtime_state.xskmap_registered,
        .ingress_ready = listener.runtime_state.ingress_ready,
        .last_error = listener.runtime_state.last_error,
    };
}

pub fn debugRuntime(self: *StackRuntime) DebugRuntimeInfo {
    // 归因入口标注（立项 20261106 特性二）：本函数及其嵌套取锁点全部计入 export 角色。
    const prev_caller = lock_metrics.enterCaller(.@"export");
    defer lock_metrics.exitCaller(prev_caller);
    const bs = self.backend.stats();
    const pressure = self.pressureAwareCapability();
    var total_conns: usize = 0;
    var total_listeners: usize = 0;
    var ingress_ready_listener_count: usize = 0;
    var total_pending: usize = 0;
    var total_completion: usize = 0;
    var app_runtime_io_rx_batches: u64 = 0;
    var app_runtime_io_tx_batches: u64 = 0;
    for (self.shards) |*shard| {
        const sessions = shard.sessionTable();
        total_conns += sessions.countConns();
        total_listeners += sessions.countListeners();
        for (sessions.listeners, 0..) |listener, idx| {
            if (sessions.listener_in_use.isSet(idx) and listener.runtime_state.ingress_ready) {
                ingress_ready_listener_count += 1;
            }
        }
        total_pending += sessions.pendingDepth();
        total_completion += sessions.completionDepth();
        if (shard.queue_runtime) |queue_runtime| {
            app_runtime_io_rx_batches += queue_runtime.rxBatchCount();
            app_runtime_io_tx_batches += queue_runtime.txBatchCount();
        }
    }
    const app_mgr = @import("../app/app_context.zig").getAppStackManager();
    var live_apps: [16]*@import("../app/app_context.zig").AppContext = undefined;
    var live_count: usize = 0;
    {
        app_mgr.lock.lock();
        defer app_mgr.lock.unlock();
        var it_apps = app_mgr.apps.valueIterator();
        while (it_apps.next()) |ctx_ptr| {
            if (live_count < live_apps.len) {
                live_apps[live_count] = ctx_ptr.*;
                live_count += 1;
            }
        }
    }
    for (live_apps[0..live_count]) |ctx| {
        if (!ctx.retainIngress()) continue;
        defer ctx.releaseIngress();
        total_listeners += ctx.ports.items.len;
        ingress_ready_listener_count += ctx.ports.items.len;
        for (ctx.stack_runtime.app_shards) |*ashard| {
            ashard.protocol.lockProtocol();
            defer ashard.protocol.unlockProtocol();
            total_conns += ashard.protocol.context.sessions.countConns();
            total_pending += ashard.protocol.context.sessions.pendingDepth();
            total_completion += ashard.protocol.context.sessions.completionDepth();
        }
    }
    const detached = if (self.detached_tx_registry) |registry|
        registry.lifecycleStats()
    else
        detached_tx_ledger.LifecycleStats{};
    const schedule = self.queueScheduleAccounting();
    return .{
        .requested_backend = self.requested_backend,
        .active_backend = self.active_backend,
        // `workers` 包含预留的 AppRuntime 处理槽位。公开的
        // 诊断字段描述已配置的协议 worker，而不是内部
        // 迁移容量；暴露预留槽位曾破坏单 worker
        // AF_XDP/TAP 冒烟断言。
        .worker_count = self.config.workers,
        .shard_count = self.shards.len,
        .conn_count = total_conns,
        .listener_count = total_listeners,
        .ingress_ready_listener_count = ingress_ready_listener_count,
        .backend_tx_pkts = bs.tx_pkts,
        .backend_rx_pkts = bs.rx_pkts,
        .runtime_pending_depth = total_pending,
        .runtime_completion_depth = total_completion,
        .queue_schedule_rounds = schedule.rounds,
        .queue_schedule_ready_picks = schedule.ready_picks,
        .queue_schedule_fallback_picks = schedule.fallback_picks,
        .queue_schedule_backlog_samples = schedule.backlog_samples,
        .queue_schedule_backlog_peak = schedule.backlog_peak,
        .app_runtime_io_rx_batches = app_runtime_io_rx_batches,
        .app_runtime_io_tx_batches = app_runtime_io_tx_batches,
        .pressure_aware_configured = pressure.configured,
        .pressure_aware_production_enabled = pressure.production_enabled,
        .pressure_aware_enabled = pressure.enabled(),
        .pressure_aware_reason = pressure.reasonName(),
        .detached_pending = detached.pending,
        .detached_adopted = detached.adopted,
        .detached_in_flight = detached.in_flight,
        .detached_done = detached.done,
        .detached_aborted = detached.aborted,
        .detached_terminal_duplicate = detached.terminal_duplicate,
        .detached_source_unavailable = detached.source_unavailable,
        .detached_rebind_blocked = detached.rebind_blocked,
    };
}

pub fn debugAppRuntimeSnapshot(self: *const StackRuntime, out: []DebugAppRuntimeInfo) DebugAppRuntimeSnapshot {
    _ = self;
    return @import("../app/app_context.zig").getAppStackManager().debugAppRuntimeSnapshot(out);
}

pub fn debugAppRuntimes(self: *const StackRuntime, out: []DebugAppRuntimeInfo) usize {
    return self.debugAppRuntimeSnapshot(out).copied_count;
}

pub fn debugIoPlane(self: *const StackRuntime) DebugIoPlaneInfo {
    var info = DebugIoPlaneInfo{
        .running = self.is_event_loop_running.load(.acquire),
        .queue_count = if (self.topology) |topology|
            @intCast(@min(topology.queue_count, @as(u32, std.math.maxInt(u16))))
        else
            0,
        .flow_route_count = self.ingress_router.flowCount(),
        .listener_route_count = self.ingress_router.listenerCount(),
        .runtime_count = self.ingress_router.runtimeCount(),
        .failure_reason = self.ingress_router.failureReason(),
    };
    const cid_stats = self.ingress_router.cidRouteStats();
    info.cid_route_count = cid_stats.count;
    info.cid_route_capacity = cid_stats.capacity;
    info.cid_route_hits = cid_stats.hits;
    info.cid_route_misses = cid_stats.misses;
    info.cid_route_overwritten = cid_stats.overwritten;
    for (self.shards) |*shard| {
        if (!shard.is_io_worker) continue;
        if (info.physical_owner_count >= info.physical_owner_queue_ids.len) break;
        if (shard.queue_runtime) |queue_runtime| {
            const index = info.physical_owner_count;
            info.physical_owner_queue_ids[index] = queue_runtime.backendQueueId();
            info.physical_owner_ids[index] = queue_runtime.ownerId();
            info.physical_owner_count += 1;
            if (info.failure_reason == .none) info.failure_reason = shard.rx_batch.failureReason();
        }
    }
    if (info.queue_count == 0) info.queue_count = @intCast(@min(info.physical_owner_count, @as(usize, std.math.maxInt(u16))));
    return info;
}

pub fn debugRecentCompletions(self: *StackRuntime, out: []DebugCompletionInfo) usize {
    var total: usize = 0;
    for (self.shards, 0..) |*shard, shard_idx| {
        if (total >= out.len) break;
        var temp: [32]completion.Completion = undefined;
        const limit = @min(out.len - total, temp.len);
        const count = shard.sessionTable().completions.copyRecent(temp[0..limit]);
        for (temp[0..count], 0..) |item, i| {
            out[total + i] = .{
                .typ = item.typ,
                .worker = item.worker,
                .conn_id = if (item.conn_id) |c_id| zabi.Handle.encode(.conn, c_id, @intCast(shard_idx)) else null,
                .listener_id = if (item.listener_id) |l_id| zabi.Handle.encode(.listener, l_id, @intCast(shard_idx)) else null,
            };
        }
        total += count;
    }
    return total;
}

pub fn debugRecentTestRx(self: *StackRuntime, out: []DebugFrameSummary) usize {
    if (self.active_backend != .tap) return 0;
    return tap_backend.copyRecentRx(out);
}

pub fn debugRecentTestTx(self: *StackRuntime, out: []DebugFrameSummary) usize {
    if (self.active_backend != .tap) return 0;
    return tap_backend.copyRecentTx(out);
}

/// TX_COMPLETION_PIPELINE：每个队列的 completion + FreeRing + TX 环快照
pub fn afXdpQueueSnapshot(self: *StackRuntime, queue_id: u32) ?af_xdp_backend.AfXdpQueueSnapshot {
    if (self.requested_backend != .af_xdp and self.active_backend != .af_xdp) return null;
    return af_xdp_backend.queueSnapshot(queue_id);
}

pub fn debugAfXdp(self: *StackRuntime) ?DebugAfXdpInfo {
    if (self.requested_backend != .af_xdp and self.active_backend != .af_xdp) return null;
    const bsnap = af_xdp_backend.debugBackendSnapshot();
    return .{
        .stage_name = af_xdp_backend.debugStageName(),
        .wakeup_count = af_xdp_backend.debugWakeupCount(),
        .has_open_xsk = af_xdp_backend.debugHasOpenXsk(),
        .xsk_fd = af_xdp_backend.debugXskFd(),
        .ifindex = af_xdp_backend.debugIfindex(),
        .bind_attempted = af_xdp_backend.debugBindAttempted(),
        .bind_ok = af_xdp_backend.debugBindOk(),
        .map_registered = af_xdp_backend.debugMapRegistered(),
        .queue_id = af_xdp_backend.debugQueue(),
        .umem_bytes = af_xdp_backend.debugUmemBytes(),
        .umem_allocated = af_xdp_backend.debugUmemAllocated(),
        .rx_ring_ready = af_xdp_backend.debugRxRingReady(),
        .tx_ring_ready = af_xdp_backend.debugTxRingReady(),
        .rx_entries = af_xdp_backend.debugRxEntries(),
        .tx_entries = af_xdp_backend.debugTxEntries(),
        .poll_fd_calls = af_xdp_backend.debugPollFdCalls(),
        .poll_fd_last_errno = af_xdp_backend.debugPollFdLastErrno(),
        .bind_last_errno = af_xdp_backend.debugBindLastErrno(),
        .bind_last_flags = af_xdp_backend.debugBindLastFlags(),
        .bind_calls = af_xdp_backend.debugBindCalls(),
        .need_wakeup = af_xdp_backend.debugNeedWakeup(),
        .fill_level = af_xdp_backend.debugFillLevel(),
        .comp_level = af_xdp_backend.debugCompLevel(),
        .rx_seen_packets = af_xdp_backend.debugRxSeenPackets(),
        .rx_dropped = af_xdp_backend.debugRxDropped(),
        .tx_invalid = af_xdp_backend.debugTxInvalid(),
        .tx_wakeup_sendto_calls = af_xdp_backend.debugBackendSnapshot().tx_wakeup_sendto_calls,
        .completion_reclaimed = af_xdp_backend.debugBackendSnapshot().completion_reclaimed,
        .tx_ring_full = bsnap.tx_ring_full,
        .free_ring_full = bsnap.free_ring_full,
        .free_ring_deferred_overflow = bsnap.free_ring_deferred_overflow,
        .free_ring_reclaim_retries = bsnap.free_ring_reclaim_retries,
        .free_ring_reclaim_terminal_fail = bsnap.free_ring_reclaim_terminal_fail,
        .rx_dropped_sys = af_xdp_backend.getGlobalRxDrops(),
        .poll_sys_calls = af_xdp_backend.debugBackendSnapshot().poll_sys_calls,
        .poll_sys_time_total_ns = af_xdp_backend.debugBackendSnapshot().poll_sys_time_total_ns,
        .poll_sys_time_max_ns = af_xdp_backend.debugBackendSnapshot().poll_sys_time_max_ns,
        .rx_chunk_claim_fail = af_xdp_backend.debugBackendSnapshot().rx_chunk_claim_fail,
        .rx_chunk_duplicate = af_xdp_backend.debugBackendSnapshot().rx_chunk_duplicate,
        .rx_chunk_fill_return = af_xdp_backend.debugBackendSnapshot().rx_chunk_fill_return,
        .poll_calls = af_xdp_backend.debugPollCalls(),
    };
}
