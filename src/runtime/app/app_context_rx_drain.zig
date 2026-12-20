//! AppContext 的 runtime RX 排空：单属主 Direct SHM 快路径与 recv_ready 物化。
//! 从 app_context.zig 拆分：单 Owner Direct SHM 快路径与 recv_ready 物化。
const std = @import("std");
const zabi = @import("zlstack_abi");
const App = @import("../../ipc/uds/app.zig").App;
const uds_state = @import("../../ipc/uds/state.zig");
const state_obs = @import("../../ipc/uds/state_observability.zig");
const app_context_mod = @import("app_context.zig");
const AppContext = app_context_mod.AppContext;

/// 单属主 Direct SHM 快路径：
/// AppShard Worker 直接从 TCP 接收缓冲区拉取数据并 commit 到 App 的 SHM RX 环。
/// 彻底绕过 UDS 转发线程与多级 MPSC 队列排队，零额外线程切换与零二次拷贝。
pub fn drainRuntimeRxEventsDirectShm(self: *AppContext, app: *App, shard_index: usize, budget: usize) usize {
    var processed: usize = 0;
    var wake_app_rx = false;
    var custom_efds: [16]i32 = undefined;
    var custom_efds_len: usize = 0;
    var local_buf_cache: [16]u32 = undefined;
    var local_buf_count: usize = 0;

    const allocBuf = struct {
        fn get(pool: *zabi.shm_pool.ShmPool, cache: []u32, count: *usize) ?u32 {
            if (count.* > 0) {
                count.* -= 1;
                return cache[count.*];
            }
            const got = pool.allocBufferBatch(cache, false);
            if (got == 0) return null;
            count.* = got - 1;
            return cache[count.*];
        }
        fn put(pool: *zabi.shm_pool.ShmPool, cache: []u32, count: *usize, buf_idx: u32) void {
            if (count.* < cache.len) {
                cache[count.*] = buf_idx;
                count.* += 1;
            } else {
                pool.releaseBuffer(buf_idx);
            }
        }
    };

    const flushUdpBatch = struct {
        fn run(
            ctx: *AppContext,
            app_ref: *App,
            s_idx: usize,
            c_id: u64,
            batch: []zabi.shm_pool.ShmUdpDesc,
            len: *usize,
            cache: []u32,
            cache_count: *usize,
            wake_rx: *bool,
            efds: []i32,
            efds_len: *usize,
        ) bool {
            const count = len.*;
            if (count == 0) return true;
            const UdpPushRes = @TypeOf(app_ref.shm_pool.udpPushShardBatch(0, &.{}));
            const ownership_active = app_ref.udp_ownership_active.load(.acquire);
            var states: [16]zabi.udp_ownership.BatchItemState = @splat(.quarantined);
            const res = if (ownership_active) blk: {
                const mapping = if (app_ref.udp_ownership_mapping) |*value| value else break :blk UdpPushRes{ .pushed = 0, .status = .ok };
                const pub_res = zabi.udp_ownership.publishOwnedBatch(&app_ref.shm_pool, mapping.table, s_idx, batch[0..count], states[0..count]) catch |err| {
                    std.log.warn("publishOwnedBatch failed: {any}", .{err});
                    @memset(states[0..count], .quarantined);
                    break :blk UdpPushRes{ .pushed = 0, .status = .ok };
                };
                break :blk UdpPushRes{ .pushed = pub_res.pushed, .status = pub_res.ring_status orelse .ok };
            } else app_ref.shm_pool.udpPushShardBatch(s_idx, batch[0..count]);
            if (res.pushed > 0) {
                ctx.recordUdpPushBatch(s_idx, true, res.pushed);
                _ = ctx.path_delivery_committed.fetchAdd(res.pushed, .monotonic);
                const custom_efd = app_ref.runtimeRxEventFd(c_id);
                if (custom_efd == null or custom_efd.? == app_ref.rx_efd or custom_efd.? < 0) {
                    wake_rx.* = true;
                } else {
                    const efd = custom_efd.?;
                    var found = false;
                    for (efds[0..efds_len.*]) |e| {
                        if (e == efd) {
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        if (efds_len.* < efds.len) {
                            efds[efds_len.*] = efd;
                            efds_len.* += 1;
                        } else {
                            wake_rx.* = true;
                        }
                    }
                }
            }
            if (res.pushed < count) {
                const fail_count = count - res.pushed;
                ctx.recordUdpPushBatch(s_idx, false, fail_count);
                var u_idx = res.pushed;
                while (u_idx < count) : (u_idx += 1) {
                    if (app_context_mod.canRecycleUnpublishedUdp(ownership_active, states[u_idx])) {
                        allocBuf.put(&app_ref.shm_pool, cache, cache_count, batch[u_idx].slot_id);
                    } else {
                        std.log.warn("UDP slot {} retained after ambiguous publication state {any}", .{ batch[u_idx].slot_id, states[u_idx] });
                    }
                }
                len.* = 0;
                return false;
            }
            len.* = 0;
            return true;
        }
    };

    defer {
        if (local_buf_count > 0) {
            app.shm_pool.releaseBufferBatch(local_buf_cache[0..local_buf_count]);
        }
        if (wake_app_rx and app.rx_efd != -1) {
            if (!uds_state.appIsAwake(app)) {
                var val: u64 = 1;
                _ = std.os.linux.write(app.rx_efd, @ptrCast(&val), @sizeOf(u64));
                _ = self.path_eventfd_ok.fetchAdd(1, .monotonic);
            }
        }
        for (custom_efds[0..custom_efds_len]) |efd| {
            if (efd != -1 and efd != app.rx_efd) {
                var val: u64 = 1;
                _ = std.os.linux.write(efd, @ptrCast(&val), @sizeOf(u64));
                _ = self.path_eventfd_ok.fetchAdd(1, .monotonic);
            }
        }
    }

    // 优先排空本 shard 上一轮因满环或锁争用留下的待发布描述符，
    // 在 pending 清空前不得从 zlink 继续消费新包，确保字节与终态严格保序。
    while (self.peekShardPendingDirectShm(shard_index)) |pending_desc| {
        const push_res = app.shm_pool.rxPushShardDetailed(shard_index, pending_desc);
        if (push_res == .ok) {
            self.popShardPendingDirectShm(shard_index);
            _ = self.path_delivery_committed.fetchAdd(1, .monotonic);
            AppContext.noteDirectShmWakeTarget(app, pending_desc.conn_id, &wake_app_rx, &custom_efds, &custom_efds_len);
            if (pending_desc.flags != 0) {
                self.finalizeTerminalDescriptor(pending_desc.conn_id);
            }
            processed += 1;
            if (processed >= budget) return processed;
        } else {
            AppContext.recordDirectShmPushFailure(push_res);
            return processed;
        }
    }

    while (processed < budget) : (processed += 1) {
        const event = self.popRuntimeRxEventForShard(shard_index) orelse break;
        _ = self.path_recv_materialize_attempts.fetchAdd(1, .monotonic);
        const conn_id = event.conn_id orelse continue;

        const is_udp = self.stack_runtime.shardMayHaveUdpConns(shard_index) and
            (self.stack_runtime.udpPortForShard(shard_index, conn_id) != null);
        std.log.debug("[APP_CONTEXT_EVENT] shard={} typ={any} conn_id={} is_udp={}", .{ shard_index, event.typ, conn_id, is_udp });
        if (is_udp) {
            var udp_batch: [16]zabi.shm_pool.ShmUdpDesc = undefined;
            var udp_batch_len: usize = 0;

            while (true) {
                const buf_idx = allocBuf.get(&app.shm_pool, &local_buf_cache, &local_buf_count) orelse {
                    if (!flushUdpBatch.run(self, app, shard_index, conn_id, &udp_batch, &udp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {}
                    _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
                    _ = self.pushShardRxEvent(shard_index, event);
                    return processed;
                };

                const dst = app.shm_pool.getBufferSlice(buf_idx) orelse {
                    allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                    if (!flushUdpBatch.run(self, app, shard_index, conn_id, &udp_batch, &udp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {}
                    _ = self.pushShardRxEvent(shard_index, event);
                    return processed;
                };

                const meta = self.stack_runtime.shardRecvUdpCopyForPendingEvent(shard_index, conn_id, dst) catch |err| {
                    allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                    if (!flushUdpBatch.run(self, app, shard_index, conn_id, &udp_batch, &udp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {
                        _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
                        _ = self.pushShardRxEvent(shard_index, event);
                        return processed;
                    }
                    if (err == error.WouldBlock) {
                        break;
                    } else if (self.noteRecvFailure(event, err, "direct_shm_udp")) {
                        if (err == error.BadFd or err == error.NotFound) {
                            _ = self.path_recv_materialize_bad_fd.fetchAdd(1, .monotonic);
                        }
                    } else {
                        _ = self.path_recv_materialize_other.fetchAdd(1, .monotonic);
                        _ = self.pushShardRxEvent(shard_index, event);
                    }
                    break;
                };

                if (meta.bytes_copied == 0) {
                    allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                    if (!flushUdpBatch.run(self, app, shard_index, conn_id, &udp_batch, &udp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {
                        _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
                        _ = self.pushShardRxEvent(shard_index, event);
                        return processed;
                    }
                    break;
                }

                _ = self.path_recv_materialize_success.fetchAdd(1, .monotonic);

                udp_batch[udp_batch_len] = zabi.shm_pool.ShmUdpDesc{
                    .slot_id = buf_idx,
                    .data_offset = 0,
                    .data_len = @intCast(meta.bytes_copied),
                    .src_ip = meta.src_ip,
                    .src_port = meta.src_port,
                    .dst_port = meta.dst_port,
                    .flags = 0,
                    .gso_size = 0,
                    .rsvd = 0,
                };
                udp_batch_len += 1;

                if (udp_batch_len == udp_batch.len) {
                    if (!flushUdpBatch.run(self, app, shard_index, conn_id, &udp_batch, &udp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {
                        _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
                        _ = self.pushShardRxEvent(shard_index, event);
                        return processed;
                    }
                }
            }
            continue;
        }

        const flushTcpBatch = struct {
            fn run(
                ctx: *AppContext,
                app_ref: *App,
                s_idx: usize,
                batch: []zabi.ipc.ShmDescriptor,
                len: *usize,
                cache: []u32,
                cache_count: *usize,
                wake_rx: *bool,
                efds: []i32,
                efds_len: *usize,
            ) bool {
                const count = len.*;
                if (count == 0) return true;
                const res = app_ref.shm_pool.rxPushShardBatch(s_idx, batch[0..count]);
                if (res.pushed > 0) {
                    _ = ctx.path_delivery_committed.fetchAdd(res.pushed, .monotonic);
                    for (batch[0..res.pushed]) |committed| {
                        AppContext.noteDirectShmWakeTarget(app_ref, committed.conn_id, wake_rx, efds, efds_len);
                    }
                }
                len.* = 0;
                const stats = if (ctx.shm_rx_batch_stats_enabled)
                    &ctx.shm_rx_batch_stats[s_idx % zabi.shm_pool.MAX_SHM_SHARDS]
                else
                    null;
                if (stats) |metrics| {
                    _ = metrics.calls.fetchAdd(1, .monotonic);
                    _ = metrics.offered.fetchAdd(count, .monotonic);
                    _ = metrics.committed.fetchAdd(res.pushed, .monotonic);
                }
                if (res.pushed < count) {
                    AppContext.recordDirectShmPushFailure(res.status);
                    var dropped: usize = 0;
                    for (batch[res.pushed..count]) |pending| {
                        if (!ctx.pushShardPendingDirectShm(s_idx, pending)) {
                            allocBuf.put(&app_ref.shm_pool, cache, cache_count, pending.buf_index);
                            dropped += 1;
                        }
                    }
                    if (stats) |metrics| {
                        const failure = if (res.status == .ring_full) &metrics.full else &metrics.contended;
                        _ = failure.fetchAdd(1, .monotonic);
                        _ = metrics.deferred.fetchAdd(count - res.pushed - dropped, .monotonic);
                        _ = metrics.dropped.fetchAdd(dropped, .monotonic);
                    }
                    return false;
                }
                return true;
            }
        };

        // TCP: 循环排空该连接接收队列中的所有数据包，避免合并事件导致后续包残留在协议栈
        var tcp_processed: usize = 0;
        var packets_consumed: usize = 0;
        var tcp_batch: [16]zabi.ipc.ShmDescriptor = undefined;
        var tcp_batch_len: usize = 0;
        while (true) {
            const buf_idx = allocBuf.get(&app.shm_pool, &local_buf_cache, &local_buf_count) orelse {
                _ = flushTcpBatch.run(self, app, shard_index, &tcp_batch, &tcp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len);
                _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
                _ = self.pushShardRxEvent(shard_index, event);
                return processed;
            };

            const dst = app.shm_pool.getBufferSlice(buf_idx) orelse {
                allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                _ = flushTcpBatch.run(self, app, shard_index, &tcp_batch, &tcp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len);
                _ = self.pushShardRxEvent(shard_index, event);
                return processed;
            };

            const n = self.stack_runtime.shardRecvCopyForPendingEvent(shard_index, conn_id, dst) catch |err| {
                allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                if (!flushTcpBatch.run(self, app, shard_index, &tcp_batch, &tcp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {
                    _ = self.pushShardRxEvent(shard_index, event);
                    return processed;
                }
                if (err == error.WouldBlock) {
                    // 重复的 recv 提示是正常的：
                    // 该分支会排空该 conn 的所有 pending 包，
                    // 因此同一 conn 已入队的其他 completion
                    // 已无数据可读。重入这类事件会使其
                    // 在分片队列中永久轮转
                    // （实测每个物化事件约尝试 29-120 次），
                    // 且四个这样的自旋 App worker 在第二个
                    // 端口激活后会互相饿死。改为探测 conn 队列：
                    // 仅当确实有数据 pending 时才重入，
                    // 否则退役该提示。此点之后到达的包
                    // 总会推入新 completion，
                    // 因此不会丢失。
                    _ = self.path_recv_materialize_would_block.fetchAdd(1, .monotonic);
                    if (packets_consumed == 0) {
                        if (self.stack_runtime.shardHasPendingRecv(shard_index, conn_id)) {
                            _ = self.pushShardRxEvent(shard_index, event);
                        } else {
                            _ = self.path_recv_hint_retired.fetchAdd(1, .monotonic);
                        }
                        return processed;
                    }
                    break;
                } else if (self.noteRecvFailure(event, err, "direct_shm")) {
                    if (err == error.BadFd or err == error.NotFound) {
                        _ = self.path_recv_materialize_bad_fd.fetchAdd(1, .monotonic);
                    }
                } else {
                    _ = self.path_recv_materialize_other.fetchAdd(1, .monotonic);
                    _ = self.pushShardRxEvent(shard_index, event);
                }
                break;
            };

            packets_consumed += 1;
            if (n == 0) {
                allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                continue;
            }
            tcp_processed += 1;

            _ = self.path_recv_materialize_success.fetchAdd(1, .monotonic);

            const desc = zabi.ipc.ShmDescriptor{
                .conn_id = conn_id,
                .buf_index = buf_idx,
                .offset = 0,
                .len = @intCast(n),
                .flags = 0,
            };

            if (self.direct_shm_tcp_batch_enabled) {
                tcp_batch[tcp_batch_len] = desc;
                tcp_batch_len += 1;
                if (tcp_batch_len == tcp_batch.len) {
                    if (!flushTcpBatch.run(self, app, shard_index, &tcp_batch, &tcp_batch_len, &local_buf_cache, &local_buf_count, &wake_app_rx, &custom_efds, &custom_efds_len)) {
                        _ = self.pushShardRxEvent(shard_index, event);
                        return processed;
                    }
                }
            } else {
                // W1 单条回退路径
                const push_res = app.shm_pool.rxPushShardDetailed(shard_index, desc);
                if (push_res == .ok) {
                    _ = self.path_delivery_committed.fetchAdd(1, .monotonic);
                    AppContext.noteDirectShmWakeTarget(app, conn_id, &wake_app_rx, &custom_efds, &custom_efds_len);
                } else {
                    AppContext.recordDirectShmPushFailure(push_res);
                    if (!self.pushShardPendingDirectShm(shard_index, desc)) {
                        allocBuf.put(&app.shm_pool, &local_buf_cache, &local_buf_count, buf_idx);
                    }
                    _ = self.pushShardRxEvent(shard_index, event);
                    return processed;
                }
            }
        }
    }
    return processed;
}

/// 在 App worker 上为一个分片物化 recv_ready。这是唯一允许
/// 为 RuntimeData 调用 recvPacket/cloneRuntimePacket 的路径。
/// 每个分片 worker 只物化自己 Engine 产生的事件，
/// 因此连接状态绝不会被外部分片线程触碰。
pub fn drainRuntimeRxEvents(self: *AppContext, shard_index: usize, budget: usize) usize {
    if (!self.udp_delivery_gate.tryEnter()) return 0;
    defer self.udp_delivery_gate.leave();
    if (self.app_opaque) |ptr| {
        const app: *App = @ptrCast(@alignCast(ptr));
        if (!app.stopping.load(.acquire) and !app.pool_closed) {
            return self.drainRuntimeRxEventsDirectShm(app, shard_index, budget);
        }
        self.releaseShardPendingDirectShm(shard_index, app);
    }
    var processed: usize = 0;
    var wake_pending = false;
    while (processed < budget) : (processed += 1) {
        const event = self.popRuntimeRxEventForShard(shard_index) orelse break;
        _ = self.path_recv_materialize_attempts.fetchAdd(1, .monotonic);
        const conn_id = event.conn_id orelse continue;
        // pending 事件变体在一次协议锁内完成 closed/session
        // 检查与物化。因此与该 worker 竞争的 close/reclaim
        // 会变成终态过期事件，
        // 而不是 ABI 风格的 BadFd 观测。
        const stable = self.stack_runtime.recvPacketOwnedCopyForPendingEventOnShard(conn_id, shard_index) catch |err| {
            if (err == error.WouldBlock) {
                _ = self.path_recv_materialize_would_block.fetchAdd(1, .monotonic);
                _ = self.path_blocked_recv_would_block.fetchAdd(1, .monotonic);
                _ = self.pushShardRxEvent(shard_index, event);
                break;
            } else if (self.noteRecvFailure(event, err, "runtime_worker")) {
                if (err == error.BadFd or err == error.NotFound) {
                    _ = self.path_recv_materialize_bad_fd.fetchAdd(1, .monotonic);
                }
            } else {
                _ = self.path_recv_materialize_other.fetchAdd(1, .monotonic);
                self.deferCompletion(event);
                wake_pending = true;
            }
            continue;
        };
        _ = self.path_recv_materialize_success.fetchAdd(1, .monotonic);
        if (!self.admitRuntimeLease(stable.lease_id)) {
            _ = self.stack_runtime.releasePacketOnOwner(stable, stable.lease_id);
            continue;
        }
        var item = self.snapshotRuntimePacket(stable);
        item.event = event;
        if (!self.enqueueRuntimeData(item)) {
            _ = self.path_runtime_data_deferred.fetchAdd(1, .monotonic);
            self.releaseRuntimeLeaseOnOwner(item.lease);
            wake_pending = true;
        } else {
            _ = self.path_runtime_data_enqueued.fetchAdd(1, .monotonic);
            wake_pending = true;
        }
    }
    // 每个排空批次只合并一次 UDS 唤醒：投递唤醒本身
    // 已在状态侧合并，且 worker 在一次唤醒中排空整个
    // 已入队批次。这从 App worker 热循环中移除了
    // 每个 recv 事件最多一次 eventfd 写入系统调用。
    if (wake_pending) self.wake();
    return processed;
}
