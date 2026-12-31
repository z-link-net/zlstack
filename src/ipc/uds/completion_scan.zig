//! UDS AppRuntime 完成事件扫描（completion_scan）
//! 从 server.zig 拆分：AppRuntime 数据/完成事件扫描与消费、路径诊断、
//! 数据包载荷边界校验。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const state = @import("state.zig");
const state_obs = @import("state_observability.zig");
const route_mod = @import("delivery_route.zig");
const completion = @import("../../core/completion.zig");
const zabi = @import("zlstack_abi");
const app_mod = @import("app.zig");
const PacketBuf = @import("../../adapter/zlink_types.zig").PacketBuf;
const monotonicCoarseNs = @import("../../common/util.zig").monotonicCoarseNs;

const App = app_mod.App;

const CompletionProcessResult = enum { consumed, blocked };
const AppContextAlias = @import("../../runtime/app/app_context.zig").AppContext;
const DeliveryItemAlias = app_mod.DeliveryItem;

pub fn emitAppRuntimePathDiag(app: *App, ctx: *@import("../../runtime/app/app_context.zig").AppContext, now_ns: u64) void {
    // 周期路径诊断默认关闭，避免每秒在 UDS worker 上格式化多条大 warn 行。
    if (!cfg_injection.get().debug) return;
    if (ctx.path_diag_last_ns != 0 and now_ns -% ctx.path_diag_last_ns < std.time.ns_per_s) return;
    ctx.path_diag_last_ns = now_ns;
    const handle = app.app_runtime_handle orelse return;
    if (ctx.shm_rx_batch_stats_enabled) {
        for (&ctx.shm_rx_batch_stats, 0..) |*stats, ring| {
            const calls = stats.calls.load(.monotonic);
            if (calls == 0) continue;
            std.log.warn("SHM_RX_BATCH|app_id={}|generation={}|ring={}|calls={}|offered={}|committed={}|full={}|contended={}|deferred={}|dropped={}", .{
                app.app_id,                       handle.generation,           ring,                             calls,                           stats.offered.load(.monotonic),
                stats.committed.load(.monotonic), stats.full.load(.monotonic), stats.contended.load(.monotonic), stats.deferred.load(.monotonic), stats.dropped.load(.monotonic),
            });
        }
    }
    std.log.warn("APP_RUNTIME_PATH|app_id={}|slot={}|generation={}|uds_worker={}|client_worker={}|listeners={}|conns={}|completion_produced={}|completion_primary={}|completion_deferred={}|completion_polled={}|runtime_data_enqueued={}|runtime_data_deferred={}|runtime_data_polled={}|runtime_packet_mutated={}|delivery_enqueued={}|delivery_committed={}|eventfd_ok={}|eventfd_retry={}|eventfd_dropped={}|wake_requests={}|completion_depth={}|runtime_data_depth={}|runtime_rx_event_depth={}|deferred_completion={}|delivery_depth={}|delivery_retry={}|delivery_pending={}|delivery_wake_pending={}|delivery_ack_pending={}", .{
        app.app_id,                                  handle.slot,                                     handle.generation,                               app.uds_worker_id,                                     app.client_worker_id,
        app.listenerCount(),                         app.conns.items.len,                             ctx.path_completion_produced.load(.monotonic),   ctx.path_completion_primary_enqueued.load(.monotonic), ctx.path_completion_deferred.load(.monotonic),
        ctx.path_completion_polled.load(.monotonic), ctx.path_runtime_data_enqueued.load(.monotonic), ctx.path_runtime_data_deferred.load(.monotonic), ctx.path_runtime_data_polled.load(.monotonic),         ctx.path_runtime_packet_mutated.load(.monotonic),
        ctx.path_delivery_enqueued.load(.monotonic), ctx.path_delivery_committed.load(.monotonic),    ctx.path_eventfd_ok.load(.monotonic),            ctx.path_eventfd_retry.load(.monotonic),               ctx.path_eventfd_dropped.load(.monotonic),
        ctx.path_wake_requests.load(.monotonic),     ctx.completion_queue.len(),                      ctx.runtime_data_queue.len(),                    ctx.runtimeRxEventDepth(),                             ctx.hasDeferredCompletion(),
        app.delivery_queue.len(),                    app.delivery_retry_count,                        app.delivery_pending != null,                    app.delivery_wake_pending != null,                     app.delivery_ack_pending != null,
    });
    // UDP 数据面 per-shard 投递分布。Sub-Ring 序号 == daemon app shard 序号 ==
    // App worker 序号（zlcore shm.zig 的 s % w_step == wid 契约），因此这一行直接
    // 判定分片路由是否真的摊开：ok=[..,0,..] 且对应 worker 恒 0 ⇒ 断点在 daemon
    // 路由；ok 四个都有值但 App worker 仍 0 ⇒ 断点在 App 侧消费/唤醒。
    // busy 是同一 shard 维度上 typed RX 排空被 execution owner 挡掉的次数，
    // 用于把尾延迟归因到「跨线程 owner 争用」而不是「分片没收到流量」。
    const udp_buckets = ctx.udp_push_shard_ok.len;
    var udp_ok_buf: [udp_buckets * 12]u8 = undefined;
    var udp_fail_buf: [udp_buckets * 12]u8 = undefined;
    var busy_buf: [udp_buckets * 12]u8 = undefined;
    var udp_ok_len: usize = 0;
    var udp_fail_len: usize = 0;
    var busy_len: usize = 0;
    for (0..udp_buckets) |i| {
        const seg_ok = std.fmt.bufPrint(udp_ok_buf[udp_ok_len..], "{d},", .{ctx.udp_push_shard_ok[i].load(.monotonic)}) catch break;
        udp_ok_len += seg_ok.len;
        const seg_fail = std.fmt.bufPrint(udp_fail_buf[udp_fail_len..], "{d},", .{ctx.udp_push_shard_fail[i].load(.monotonic)}) catch break;
        udp_fail_len += seg_fail.len;
        const seg_busy = std.fmt.bufPrint(busy_buf[busy_len..], "{d},", .{ctx.drain_busy_shard[i].load(.monotonic)}) catch break;
        busy_len += seg_busy.len;
    }
    std.log.warn("UDP_PUSH|app_id={}|ok=[{s}]|fail=[{s}]|busy=[{s}]", .{ app.app_id, udp_ok_buf[0..udp_ok_len], udp_fail_buf[0..udp_fail_len], busy_buf[0..busy_len] });
    std.log.warn("APP_RUNTIME_HANDOFF|app_id={}|slot={}|generation={}|accept_attempts={}|accept_success={}|recv_event_enqueued={}|recv_event_deferred={}|recv_event_dropped={}|recv_materialize_attempts={}|recv_materialize_success={}|recv_materialize_would_block={}|recv_materialize_bad_fd={}|recv_materialize_other={}", .{
        app.app_id,                                         handle.slot,                                            handle.generation,
        ctx.path_accept_attempts.load(.monotonic),          ctx.path_accept_success.load(.monotonic),               ctx.path_recv_event_enqueued.load(.monotonic),
        ctx.path_recv_event_deferred.load(.monotonic),      ctx.path_recv_event_dropped.load(.monotonic),           ctx.path_recv_materialize_attempts.load(.monotonic),
        ctx.path_recv_materialize_success.load(.monotonic), ctx.path_recv_materialize_would_block.load(.monotonic), ctx.path_recv_materialize_bad_fd.load(.monotonic),
        ctx.path_recv_materialize_other.load(.monotonic),
    });
    std.log.warn("APP_RUNTIME_EVENTS|app_id={}|slot={}|generation={}|accept_ready={}|connected={}|recv_ready={}|send_ready={}|terminal={}|stale_closed={}", .{
        app.app_id,                                   handle.slot,                               handle.generation,
        ctx.path_event_accept_ready.load(.monotonic), ctx.path_event_connected.load(.monotonic), ctx.path_event_recv_ready.load(.monotonic),
        ctx.path_event_send_ready.load(.monotonic),   ctx.path_event_terminal.load(.monotonic),  ctx.path_event_closed_stale.load(.monotonic),
    });
    std.log.warn("APP_RUNTIME_BLOCKED|app_id={}|slot={}|generation={}|delivery_full={}|missing_eventfd={}|missing_handle={}|shm_alloc={}|shm_slice={}|invalid_runtime_packet={}|recv_would_block={}|recv_bad_fd={}|recv_runtime_not_ready={}|recv_other={}|recv_stale_consumed={}|recv_hint_retired={}|delivery_push={}", .{
        app.app_id,                                         handle.slot,                                       handle.generation,
        ctx.path_blocked_delivery_full.load(.monotonic),    ctx.path_blocked_missing_eventfd.load(.monotonic), ctx.path_blocked_missing_handle.load(.monotonic),
        ctx.path_blocked_shm_alloc.load(.monotonic),        ctx.path_blocked_shm_slice.load(.monotonic),       ctx.path_invalid_runtime_packet.load(.monotonic),
        ctx.path_blocked_recv_would_block.load(.monotonic), ctx.path_blocked_recv_bad_fd.load(.monotonic),     ctx.path_blocked_recv_runtime_not_ready.load(.monotonic),
        ctx.path_blocked_recv_other.load(.monotonic),       ctx.path_recv_stale_consumed.load(.monotonic),     ctx.path_recv_hint_retired.load(.monotonic),
        ctx.path_blocked_delivery_push.load(.monotonic),
    });
}
pub fn drainAppRuntimeData(app: *App, ctx: *@import("../../runtime/app/app_context.zig").AppContext) void {
    // RX 数据每次唤醒上限为 128 条，而完成事件交付使用
    // 1024。高并发下，有界的 runtime-data 队列因此
    // 即使 SHM/TX 健康也达到了 4096 条上限。保持
    // 队列有界，但消费与完成事件路径相当的批次。
    var budget: usize = @max(@as(usize, cfg_injection.get().completion_scan_budget), 1);
    while (budget > 0) : (budget -= 1) {
        const item = ctx.popRuntimeData() orelse break;
        _ = ctx.path_runtime_data_polled.fetchAdd(1, .monotonic);
        if (!ctx.beginRuntimeDataDelivery(item.lease.lease_id)) continue;
        ctx.noteRuntimePacketMutation(item, "uds_dequeue");
        const conn_id = item.event.conn_id orelse {
            ctx.releaseRuntimeLease(item.lease);
            continue;
        };
        var rx_efd = app.runtimeRxEventFd(conn_id) orelse {
            if (@import("../../runtime/app/app_handle.zig").global().resolve(conn_id) == null) {
                ctx.releaseRuntimeLease(item.lease);
                continue;
            }
            ctx.deferRuntimeData(item);
            break;
        };
        // Stage3-①: 共享通道 fd 直达 conn 归属 worker 的 per-worker efd。
        if (rx_efd == app.rx_efd) {
            if (@import("../../runtime/app/app_handle.zig").global().resolve(conn_id)) |binding| {
                rx_efd = app.rxEfdForShard(binding.shard_index);
            }
        }
        const buf_idx = app.shm_pool.allocBuffer() orelse {
            ctx.deferRuntimeData(item);
            break;
        };
        const dst = app.shm_pool.getBufferSlice(buf_idx) orelse {
            app.shm_pool.releaseBuffer(buf_idx);
            ctx.deferRuntimeData(item);
            break;
        };
        const packet = item.lease.packet;
        // 运行时数据包是拥有的 capability，但其热元数据在
        // completion 与回收竞态时仍可能过期/损坏。校验时
        // 不先做 u16 加法：旧的 slice 表达式在 AF_XDP 压力下
        // 会回绕并在 start > end 时 panic。
        const payload = runtimePacketPayload(packet) orelse {
            _ = ctx.path_invalid_runtime_packet.fetchAdd(1, .monotonic);
            if (!ctx.path_invalid_runtime_packet_sampled.swap(true, .acq_rel)) {
                std.log.warn("APP_RUNTIME_INVALID_PACKET|app_id={}|conn_id={}|data_off={}|data_len={}|buf_len={}", .{
                    app.app_id, conn_id, packet.data_off, packet.data_len, packet.buf_len,
                });
            }
            app.shm_pool.releaseBuffer(buf_idx);
            ctx.releaseRuntimeLease(item.lease);
            continue;
        };
        if (payload.len > dst.len) {
            app.shm_pool.releaseBuffer(buf_idx);
            ctx.releaseRuntimeLease(item.lease);
            continue;
        }
        @memcpy(dst[0..payload.len], payload);
        const route = route_mod.DeliveryRouteSidecarV1.appRuntime(
            ctx.stack_runtime.protocol.identity(),
            app.drain_shard,
        ) catch {
            app.shm_pool.releaseBuffer(buf_idx);
            ctx.releaseRuntimeLease(item.lease);
            continue;
        };
        const delivery = app_mod.DeliveryItem.init(
            route,
            conn_id,
            .recv_ready,
            .{ .conn_id = conn_id, .buf_index = buf_idx, .offset = 0, .len = @intCast(payload.len), .flags = 0 },
            rx_efd,
            false,
            monotonicCoarseNs(),
            state.MAX_SHARDS,
        ) catch {
            app.shm_pool.releaseBuffer(buf_idx);
            ctx.releaseRuntimeLease(item.lease);
            continue;
        };
        if (!app.delivery_queue.push(delivery)) {
            app.shm_pool.releaseBuffer(buf_idx);
            ctx.deferRuntimeData(item);
            break;
        }
        _ = ctx.path_delivery_enqueued.fetchAdd(1, .monotonic);
        ctx.noteRuntimePacketMutation(item, "uds_before_release");
        ctx.releaseRuntimeLease(item.lease);
        state.signalDeliveryWorkForApp(app);
    }
}
pub fn runtimePacketPayload(packet: *const PacketBuf) ?[]const u8 {
    if (packet.data_off > packet.buf_len) return null;
    if (packet.data_len > packet.buf_len - packet.data_off) return null;
    return packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
}
fn processAppRuntimeCompletion(app: *App, ctx: *@import("../../runtime/app/app_context.zig").AppContext, event: completion.Completion) CompletionProcessResult {
    if (event.typ == .accept_ready) {
        if (event.listener_id) |listener_id| {
            app.noteAcceptReady(listener_id);
            state.signalRetryWorkForApp(app);
        }
        return .consumed;
    }
    const conn_id = event.conn_id orelse return .consumed;
    const delivery_capacity = app.delivery_queue.capacity();
    if (delivery_capacity != 0 and app.delivery_queue.len() >= delivery_capacity - @min(@as(usize, 512), delivery_capacity)) {
        _ = ctx.path_blocked_delivery_full.fetchAdd(1, .monotonic);
        return .blocked;
    }
    var rx_efd = app.runtimeRxEventFd(conn_id) orelse {
        // accept_conn 可能与首个 recv/terminal 事件竞态。保留
        // 该事件，直到 App 安装好 eventfd 和 conn 映射。
        if (@import("../../runtime/app/app_handle.zig").global().resolve(conn_id) == null) {
            _ = ctx.path_blocked_missing_handle.fetchAdd(1, .monotonic);
            return .consumed;
        }
        _ = ctx.path_blocked_missing_eventfd.fetchAdd(1, .monotonic);
        return .blocked;
    };
    // Stage3-①: 共享通道 fd 直达 conn 归属 worker 的 per-worker efd。
    if (rx_efd == app.rx_efd) {
        if (@import("../../runtime/app/app_handle.zig").global().resolve(conn_id)) |binding| {
            rx_efd = app.rxEfdForShard(binding.shard_index);
        }
    }
    const route = route_mod.DeliveryRouteSidecarV1.appRuntime(
        ctx.stack_runtime.protocol.identity(),
        app.drain_shard,
    ) catch {
        _ = state_obs.counters.route_fallback_count.fetchAdd(1, .monotonic);
        return .consumed;
    };
    var kind: app_mod.DeliveryKind = .recv_ready;
    var desc: zabi.ipc.ShmDescriptor = .{ .conn_id = conn_id, .buf_index = 0, .offset = 0, .len = 0, .flags = 0 };
    switch (event.typ) {
        .recv_ready => {
            const buf_idx = app.shm_pool.allocBuffer() orelse {
                _ = ctx.path_blocked_shm_alloc.fetchAdd(1, .monotonic);
                return .blocked;
            };
            const slice = app.shm_pool.getBufferSlice(buf_idx) orelse {
                app.shm_pool.releaseBuffer(buf_idx);
                _ = ctx.path_blocked_shm_slice.fetchAdd(1, .monotonic);
                return .blocked;
            };
            const n = ctx.stack_runtime.recv(conn_id, slice) catch |err| {
                app.shm_pool.releaseBuffer(buf_idx);
                // completion 已从 AppRuntime 队列移除。
                // 回调路径通常会在此之前把 recv_ready
                // 物化到 runtime_data。如果第二次物化
                // 仍看到 WouldBlock，说明事件已过期
                // （或已被回调消费的数据包合并）。无限
                // 重新入队会造成 20ms 重试风暴并饿死
                // 控制/数据路径；协议拥有者会在新字节
                // 到达时发布新的 recv_ready。
                if (err == error.WouldBlock) {
                    _ = ctx.path_blocked_recv_would_block.fetchAdd(1, .monotonic);
                    return .consumed;
                } else if (ctx.noteRecvFailure(event, err, "uds_materialize")) {
                    // runtime 已回收该连接；
                    // 重放这个不透明 recv 事件无法取得进展。
                    return .consumed;
                } else {
                    state.signalRetryWork();
                }
                return .blocked;
            };
            if (n == 0) {
                app.shm_pool.releaseBuffer(buf_idx);
                return .consumed;
            }
            desc.buf_index = buf_idx;
            desc.len = @intCast(n);
        },
        .send_ready, .connected => {
            kind = .send_ready;
            desc.flags = zabi.ipc.ShmDescriptor.FLAG_SEND_READY;
        },
        .closed => {
            kind = .terminal;
            desc.flags = zabi.ipc.ShmDescriptor.FLAG_FIN;
        },
        .reset => {
            kind = .terminal;
            desc.flags = zabi.ipc.ShmDescriptor.FLAG_RST;
        },
        .err => {
            kind = .terminal;
            desc.flags = zabi.ipc.ShmDescriptor.FLAG_ERR;
        },
        else => return .consumed,
    }
    const item = app_mod.DeliveryItem.init(
        route,
        conn_id,
        kind,
        desc,
        rx_efd,
        false,
        monotonicCoarseNs(),
        state.MAX_SHARDS,
    ) catch {
        if (desc.buf_index != 0) app.shm_pool.releaseBuffer(desc.buf_index);
        return .consumed;
    };
    if (!app.delivery_queue.push(item)) {
        _ = ctx.path_blocked_delivery_push.fetchAdd(1, .monotonic);
        if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
        return .consumed;
    }
    _ = ctx.path_delivery_enqueued.fetchAdd(1, .monotonic);
    state.signalDeliveryWorkForApp(app);
    return .consumed;
}
pub fn drainAppRuntimeCompletions(app: *App, ctx: *@import("../../runtime/app/app_context.zig").AppContext) void {
    var budget: usize = @max(@as(usize, cfg_injection.get().completion_scan_budget), 1);
    // 暂时无法物化的事件不得阻止主队列的扫描。
    // 在本轮有界遍历中把阻塞事件保留在本地，然后
    // 按原始遇到顺序追加到延迟 FIFO。
    var blocked: [256]completion.Completion = undefined;
    var blocked_count: usize = 0;

    // 先检查重试，但绝不能让阻塞的延迟记录
    // 阻止扫描主 completion。剩余延迟记录
    // 在本次遍历转向主队列时仍留在 FIFO 中。
    while (budget > 0) {
        const event = ctx.popDeferredCompletion() orelse break;
        budget -= 1;
        _ = ctx.path_completion_polled.fetchAdd(1, .monotonic);
        if (processAppRuntimeCompletion(app, ctx, event) == .blocked) {
            if (blocked_count == blocked.len) {
                ctx.deferCompletion(event);
                break;
            }
            blocked[blocked_count] = event;
            blocked_count += 1;
        }
    }

    // 独立扫描主队列。这是关键的 HOL 防护：
    // 即使某个更早的 completion 正在等待 eventfd、
    // SHM buffer 或 RX 物化，accept_ready 与
    // 无关连接事件仍然可见。
    while (budget > 0) {
        const event = ctx.popPrimaryCompletion() orelse break;
        budget -= 1;
        _ = ctx.path_completion_polled.fetchAdd(1, .monotonic);
        if (processAppRuntimeCompletion(app, ctx, event) == .blocked) {
            if (blocked_count < blocked.len) {
                blocked[blocked_count] = event;
                blocked_count += 1;
            } else {
                ctx.deferCompletion(event);
            }
        }
    }

    for (blocked[0..blocked_count]) |event| {
        ctx.deferCompletion(event);
    }
}
