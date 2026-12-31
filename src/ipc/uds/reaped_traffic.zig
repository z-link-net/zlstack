//! UDS 回收流量处理（reaped_traffic）
//! 从 shm_forward.zig 拆分：完成事件分类/路由/处理与排空。
const std = @import("std");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const conn_state = @import("state_conn.zig");
const app_registry = @import("app_registry.zig");
const stats = @import("../../observability/stats.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const Handle = zabi.Handle;
const app_mod = @import("app.zig");

const zabi = @import("zlstack_abi");
const traffic_retry = @import("traffic_retry.zig");

const TargetListener = struct {
    app: *app_mod.App,
    handle: u64,
};

fn findAppAndHandleForListener(listener_id: u64) ?TargetListener {
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();

    if (Handle.decodeType(listener_id) == .listener) {
        const sid = Handle.decodeShard(listener_id);
        const lid = Handle.decodeLocalId(listener_id);
        const rt = zig_api.runtimeHandle();
        if (sid < rt.shards.len) {
            if (rt.shards[sid].sessionTable().getListener(lid)) |l| {
                const port = l.port;
                for (app_registry.registry.global_apps.items) |app| {
                    if (app.app_context) |ctx| {
                        if (ctx.stack_runtime.ownsListenerPort(port)) {
                            if (ctx.stack_runtime.getListenerShardHandles(port)) |handles| {
                                const target_handle = if (sid < handles.len) handles[sid] else handles[0];
                                return .{ .app = app, .handle = target_handle };
                            }
                        }
                    }
                }
            }
        }
    }

    if (app_registry.registry.global_listeners.get(listener_id)) |app| {
        return .{ .app = app, .handle = listener_id };
    }

    for (app_registry.registry.global_apps.items) |app| {
        if (app.hasListener(listener_id)) {
            return .{ .app = app, .handle = listener_id };
        }
    }

    return null;
}

fn processControlReapedTrafficEvent(shard_idx: u16, ev: anytype) void {
    if (ev.typ == .accept_ready) {
        pipeline.incCtrlAcceptReceived();
        pipeline.incAcceptIpcPop();
        // NOTE: accept_ready 携带 listener_id，当前通过 UDS async 路径分发。
        // per-listener eventfd 优化已评估为非必要（UDS 路径延迟 < 10µs），不再计划迁移。
        const listener_id = ev.listener_id.?;
        if (findAppAndHandleForListener(listener_id)) |target| {
            pipeline.incAcceptPublish();
            target.app.noteAcceptReady(target.handle);
            state.signalRetryWork();
        } else {
            std.log.warn("shm_forward.processControlReapedTrafficEvent: NO app for listener_id={}", .{listener_id});
        }
        return;
    }

    const conn_id = ev.conn_id.?;
    if (ev.typ == .connected) {
        pipeline.incConnectedForwarded();
        if (ev.listener_id) |listener_id| {
            const local_id = Handle.decodeLocalId(conn_id);
            // P0-fix: conn_apps 使用 per-shard 锁，global_listeners 仍用 global_apps_lock。
            conn_state.tables.conn_apps_locks[shard_idx].lock();
            const app_for_conn = if (shard_idx < state.MAX_SHARDS and local_id < state.MAX_CONNS_PER_SHARD)
                conn_state.tables.conn_apps[shard_idx][local_id]
            else
                null;
            conn_state.tables.conn_apps_locks[shard_idx].unlock();

            if (app_for_conn == null) {
                if (findAppAndHandleForListener(listener_id)) |target| {
                    pipeline.incAcceptPublishViaConnected();
                    target.app.noteAcceptReady(target.handle);
                    state.signalRetryWork();
                } else {
                    std.log.warn("shm_forward.processControlReapedTrafficEvent: NO app for listener_id={} (connected)", .{listener_id});
                }
                // ROOT-CAUSE-FIX: 不再 return，继续执行 noteDeliveryAndRetry。
                // 原 return 导致 connected 事件从未被 noteDelivery 记录在连接上，
                // 后续 replayPendingForConn 时连接不可重放，connected 事件永久丢失。
                // 这造成 zlwebserver connected=0、close_timeout=256、stale_conn=96%。
                // 修复后：connected delivery 被 noted，conn_apps 为 null 时 retryConnDelivery
                // 返回 false（stale_conn），但连接标记为 retryable。
                // 当 accept_conn IPC 安装 conn_apps 后，replayPendingForConn 触发重放，
                // retryConnDelivery 成功，connected 事件最终送达 app。
            }
        }
        traffic_retry.noteDeliveryAndRetry(shard_idx, conn_id, .connected);
        return;
    }

    if (ev.typ == .send_ready) {
        traffic_retry.noteDeliveryAndRetry(shard_idx, conn_id, .send_ready);
    }
}

fn processDataReapedTrafficEvent(shard_idx: u16, ev: anytype) void {
    const conn_id = ev.conn_id.?;

    if (ev.typ == .recv_ready) {
        pipeline.incRecvReadyForwarded();
        traffic_retry.noteDeliveryAndRetry(shard_idx, conn_id, .recv_ready);
        return;
    }
    if (ev.typ == .closed) {
        pipeline.incClosedForwarded();
        pipeline.incCtrlCloseReceived();
        traffic_retry.noteTerminalAndRetry(shard_idx, conn_id, .closed);
    }
    if (ev.typ == .reset) traffic_retry.noteTerminalAndRetry(shard_idx, conn_id, .reset);
    if (ev.typ == .err) traffic_retry.noteTerminalAndRetry(shard_idx, conn_id, .err);
}

fn routeControlReapedTrafficEvent(shard_idx: u16, ev: anytype) void {
    if (ev.typ == .accept_ready or ev.typ == .connected or ev.typ == .send_ready) {
        _ = stats.globalStageStats().forward_shm_control_events.fetchAdd(1, .monotonic);
        processControlReapedTrafficEvent(shard_idx, ev);
        return;
    }
}

fn routeDataReapedTrafficEvent(shard_idx: u16, ev: anytype) void {
    if (ev.typ == .recv_ready or ev.typ == .closed or ev.typ == .reset or ev.typ == .err) {
        _ = stats.globalStageStats().forward_shm_data_events.fetchAdd(1, .monotonic);
        processDataReapedTrafficEvent(shard_idx, ev);
        return;
    }
}

fn handleReapedTrafficEvent(shard_idx: u16, ev: anytype) void {
    if (ev.typ == .accept_ready or ev.typ == .connected or ev.typ == .send_ready) {
        routeControlReapedTrafficEvent(shard_idx, ev);
        return;
    }
    if (ev.typ == .recv_ready or ev.typ == .closed or ev.typ == .reset or ev.typ == .err) {
        routeDataReapedTrafficEvent(shard_idx, ev);
        return;
    }
}

pub fn drainReapedTraffic(shard_idx: u16, budget: usize) void {
    var b: usize = budget;
    while (b > 0) : (b -= 1) {
        const ev = zig_api.reapOn(shard_idx) orelse break;
        handleReapedTrafficEvent(shard_idx, ev);
    }
}

/// Processing worker 专用 — 遍历所有 shard 的 completion queue 并排空 reaped traffic（P3-opt）。
///
/// 根因分析（5000 rps/host 压测）：
/// SHM_FWD_SUB 显示 reaped busy=1254%（占 shm_fwd 时间的 55%），是 IO worker 最大 CPU 消费者。
/// drainReapedTraffic 在 IO worker 的 forwardShmTraffic 中调用，阻塞 IO worker 使其无法
/// 及时处理 RX/TCP/TX。同时 processing worker（is_io_worker=false）在 waitOn 中仅执行
/// processAllCompletions + nanosleep(10us)，几乎完全空闲（completion ring 已排空 cq_occ=0）。
///
/// 修复：
/// 将 drainReapedTraffic 从 IO worker 卸载到空闲的 processing worker。
/// IO worker 的 forwardShmTraffic 跳过 drainReapedTraffic，专注于 RX/TCP/TX/SHM dispatch。
/// processing worker 在 waitOn 中调用 drainAllReapedTraffic 处理所有 shard 的 completion 事件。
///
/// 线程安全：
/// - completion.Queue.pop() 使用自旋锁，多线程并发 pop 安全（各自获取不同事件）
/// - retryConnDelivery 使用 per-shard conn_apps_locks，线程安全
/// - retainProducer/releaseProducer 保护 App 指针访问
pub fn drainAllReapedTraffic() void {
    const rt = zig_api.runtimeHandle();
    for (0..rt.shards.len) |s| {
        if (rt.shards[s].protocolEngine() == null) continue;
        if (!rt.shards[s].sessionTable().hasPendingCompletions()) continue;
        drainReapedTraffic(@intCast(s), 512);
    }
}
