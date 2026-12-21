//! 聚合 TX 派发与 detached 回滚（tx_aggregate）。
//! 从 runtime.zig 拆分：typed TX envelope 派发、engine TX 聚合、
//! detached lease 回滚路径。TxExecutionMode/DetachedRollbackOutcome 随迁。
const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");
const worker_mod = @import("../worker/worker.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const trace = @import("../../observability/trace.zig");
const rate_limit_log = @import("../../common/rate_limit_log.zig");
const tx_helpers = @import("../core/runtime_tx.zig");
const StackRuntime = @import("../core/runtime.zig").StackRuntime;
const txQueueIdForPacket = tx_helpers.txQueueIdForPacket;
const monotonicNowNs = tx_helpers.monotonicNowNs;

/// 兼容路径 TX 分派模式：direct 直交 / mailbox 邮箱（仅记录调度意图）。
pub const TxExecutionMode = enum { direct, mailbox };

/// detached rollback 结果。owner_action_enqueued 表示回收动作已入队。
const DetachedRollbackOutcome = enum { owner_action_enqueued, local_restored, failed };

/// 共享 typed TX 投递接缝。同置与跨核投递均使用
/// RuntimeContext 经能力校验的邮箱；mode 仅记录调度
/// 意图，绝不授予归属。
pub fn dispatchTxEnvelope(
    self: *StackRuntime,
    target: *worker_mod.AppRuntimeWorker,
    producer_owner_id: u64,
    envelope: tx_envelope.TxEnvelope,
    mode: TxExecutionMode,
) !void {
    _ = self;
    _ = mode;
    try target.runtime_context.submitTxChecked(producer_owner_id, envelope);
}

pub fn deferPhysicalPacket(self: *StackRuntime, packet: *zlink.buffer.PacketBuf) bool {
    const physical_owner_idx: usize = packet.owner_core;
    if (physical_owner_idx >= self.shards.len) return false;
    const worker = &self.shards[physical_owner_idx];
    worker.deferDetachedPhysicalPacket(packet);
    return true;
}

pub fn aggregateEngineTx(self: *StackRuntime, source: *worker_mod.AppRuntimeWorker, engine: *zlink.Engine) !usize {
    var total: usize = 0;
    var pkt_buf: [config_mod.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined;
    while (true) {
        const n = engine.flushTx(&pkt_buf);
        if (n == 0) break;
        pipeline.incTxEnqueue(@intCast(n));
        // P0-PERF: 批量时间戳——原实现每包调用 monotonicNowNs()（一次 clock_gettime
        // 系统调用），在 128 包/批的场景下产生 128 次 syscall。改为批量只调用一次，
        // 同一批内所有包共享同一时间戳，误差 < 1µs（协议定时器精度 1ms）。
        const batch_now_ns = monotonicNowNs();
        for (pkt_buf[0..n]) |pkt| {
            if (source.queue_id >= @import("../app/app_context.zig").AppStackManager.RUNTIME_ID_BASE) {
                const app_ctx = @import("../app/app_context.zig").getAppStackManager().getAppContextForRuntime(@intCast(source.queue_id)) orelse {
                    engine.pool.free(pkt);
                    continue;
                };
                if (!app_ctx.stack_runtime.retainTx()) {
                    engine.pool.free(pkt);
                    continue;
                }
                pkt.free_cb = @import("../app/app_runtime.zig").AppRuntime.appPacketFreeCallback;
                pkt.free_ctx = @ptrCast(app_ctx.stack_runtime);
            }
            var qid = txQueueIdForPacket(engine, pkt) orelse if (source.queue_id < self.shards.len) source.queue_id else 0;
            if (source.queue_id >= @import("../app/app_context.zig").AppStackManager.RUNTIME_ID_BASE) {
                // AppRuntime 没有物理队列。通过哈希包的稳定元组
                // 保持 flow 亲和，绝不哈希其变化的 TCP
                // 序列号。
                qid = if (tx_helpers.flowHashForPacket(pkt)) |hash|
                    @intCast(hash % @as(u32, @intCast(@max(self.shards.len, 1))))
                else
                    @intCast(pkt.seq % @as(u32, @intCast(@max(self.shards.len, 1))));
            }
            if (self.topology) |topo| {
                qid = @intCast(qid % topo.queue_count);
            }
            if (qid >= self.shards.len) {
                freeAggregatedPacket(self, source, pkt);
                continue;
            }
            const target = &self.shards[qid];
            var descriptor_item = descriptor.PacketDescriptor{
                .queue_id = qid,
                .buffer_id = @as(u32, @truncate(@intFromPtr(pkt))),
                .offset = pkt.data_off,
                .length = pkt.data_len,
                .flow_hash = pkt.seq,
                .timestamp_ns = batch_now_ns,
            };
            const lease = if (source.queue_runtime) |queue_runtime| blk: {
                queue_runtime.ensureProtocolLease(source.worker_id, descriptor_item.buffer_id) catch |err| {
                    if (err != error.InvalidTransition) {
                        std.log.err("aggregateEngineTx: protocol lease registration failed buffer={} err={}", .{ descriptor_item.buffer_id, err });
                        freeAggregatedPacket(self, source, pkt);
                        continue;
                    }
                };
                break :blk queue_runtime.detachTxLeaseWithPacketForPhysicalQueue(
                    source.worker_id,
                    descriptor_item,
                    pkt,
                    (target.queue_runtime orelse {
                        std.log.err("aggregateEngineTx: target queue runtime unavailable queue={}", .{qid});
                        freeAggregatedPacket(self, source, pkt);
                        continue;
                    }).queueIdentity(),
                ) catch |err| {
                    std.log.err("aggregateEngineTx: TX lease detach failed buffer={} err={}", .{ descriptor_item.buffer_id, err });
                    const failed_lease = @import("../../io/buffer_lease.zig").BufferLease{
                        .buffer_id = descriptor_item.buffer_id,
                        .generation = pkt.lease_generation,
                        .lease_id = pkt.lease_id,
                        .owner = .tx,
                        .owner_queue = source.queue_id,
                        .physical_owner_core = pkt.owner_core,
                        .completion_relinquished = true,
                    };
                    rollbackDetachedLeaseAndReclaim(self, source, descriptor_item, pkt, failed_lease);
                    continue;
                };
            } else {
                self.freePacket(pkt);
                continue;
            };
            descriptor_item.lease_id = lease.lease_id;
            descriptor_item.generation = lease.generation;
            pkt.lease_queue = @intCast(qid);
            pkt.lease_generation = lease.generation;
            pkt.lease_id = lease.lease_id;
            pkt.completion_cb = if (source.queue_id >= @import("../app/app_context.zig").AppStackManager.RUNTIME_ID_BASE)
                null
            else
                worker_mod.AppRuntimeWorker.txCompletionCallback;
            const envelope = if (source.queue_runtime) |queue_runtime| blk: {
                const target_runtime = target.queue_runtime orelse {
                    std.log.err("aggregateEngineTx: target queue runtime unavailable queue={}", .{qid});
                    rollbackDetachedLeaseAndReclaim(self, source, descriptor_item, pkt, lease);
                    continue;
                };
                var result = queue_runtime.txEnvelopeFromLeaseForPhysicalQueue(
                    descriptor_item,
                    pkt,
                    lease,
                    target_runtime.queueIdentity(),
                ) catch |err| {
                    std.log.err("aggregateEngineTx: typed TX envelope construction failed buffer={} err={}", .{ descriptor_item.buffer_id, err });
                    // txEnvelopeFromLeaseForPhysicalQueue 只具体化
                    // envelope；它不拥有回滚。在返回物理缓冲前
                    // 中止稳定 detached 记录。
                    rollbackDetachedLeaseAndReclaim(self, source, descriptor_item, pkt, lease);
                    continue;
                };
                const target_snapshot = target_runtime.bindingSnapshot() orelse {
                    std.log.err("aggregateEngineTx: target binding unavailable queue={}", .{qid});
                    rollbackDetachedLeaseAndReclaim(self, source, descriptor_item, pkt, lease);
                    continue;
                };
                result.attachBinding(target_snapshot) catch |err| {
                    std.log.err("aggregateEngineTx: target binding attach failed queue={} err={}", .{ qid, err });
                    rollbackDetachedLeaseAndReclaim(self, source, descriptor_item, pkt, lease);
                    continue;
                };
                break :blk result;
            } else {
                freeAggregatedPacket(self, source, pkt);
                continue;
            };
            const submit_result = self.dispatchTxEnvelope(
                target,
                source.worker_id,
                envelope,
                if (source.worker_id == target.worker_id) .direct else .mailbox,
            );
            if (submit_result) |_| {
                _ = target.tx_agg_enqueued.fetchAdd(1, .monotonic);
                trace.emit(.tx_agg_push, 0, 1);
            } else |err| switch (err) {
                error.QueueFull => {
                    // 将 typed envelope、租约、PacketBuf 与绑定
                    // 能力保留在目标拥有的重试账本中。在此释放会
                    // 把邮箱背压变成丢包。
                    if (target.retainPendingTxEnvelope(envelope)) {
                        std.log.debug("aggregateEngineTx: target mailbox full; retained typed TX queue={} pkt_seq={}", .{ qid, pkt.seq });
                        trace.emit(.tx_agg_push, 0, 1);
                    } else {
                        rate_limit_log.warn("aggregateEngineTx: target TX retry ledger full queue={} pkt_seq={}", .{ qid, pkt.seq });
                        self.purgePendingTxEnvelope(envelope);
                        trace.emit(.drop, 0, 1);
                    }
                },
                error.StaleBinding, error.TxLaneUnavailable => {
                    rate_limit_log.warn("aggregateEngineTx: typed TX target unavailable queue={} pkt_seq={} err={}", .{ qid, pkt.seq, err });
                    self.purgePendingTxEnvelope(envelope);
                    trace.emit(.drop, 0, 1);
                },
            }
        }
        total += n;
    }
    return total;
}

fn freeAggregatedPacket(self: *StackRuntime, source: *worker_mod.AppRuntimeWorker, pkt: *zlink.buffer.PacketBuf) void {
    if (source.queue_id >= @import("../app/app_context.zig").AppStackManager.RUNTIME_ID_BASE) {
        @import("../app/app_runtime.zig").AppRuntime.freePacketWithoutLease(pkt);
        return;
    }
    self.freePacket(pkt);
}

fn rollbackDetachedLeaseBeforeEnvelope(
    self: *StackRuntime,
    source: *worker_mod.AppRuntimeWorker,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    lease: @import("../../io/buffer_lease.zig").BufferLease,
) DetachedRollbackOutcome {
    const runtime = source.queue_runtime orelse return .failed;
    if (self.detached_tx_registry != null) {
        if (runtime.detachedHandleForBuffer(item.buffer_id)) |handle| {
            var terminal_item = item;
            terminal_item.queue_id = @intCast(packet.owner_core);
            var envelope = tx_envelope.TxEnvelope{
                .descriptor = terminal_item,
                .packet = packet,
                .source_queue_id = source.queue_id,
                .lease = lease,
            };
            envelope.attachDetached(handle) catch |err| {
                std.log.err("rollbackDetachedLeaseBeforeEnvelope: detached handle attach failed queue={} buffer={} err={}", .{ source.queue_id, item.buffer_id, err });
                return .failed;
            };
            if (!self.abortDetachedEnvelope(&envelope, packet)) {
                std.log.err("rollbackDetachedLeaseBeforeEnvelope: owner action enqueue failed queue={} buffer={}", .{ source.queue_id, item.buffer_id });
                return .failed;
            }
            return .owner_action_enqueued;
        }
        std.log.err("rollbackDetachedLeaseBeforeEnvelope: registry handle missing queue={} buffer={}", .{ source.queue_id, item.buffer_id });
        return .failed;
    }
    if (runtime.abortDetachedTx(source.worker_id, item)) |_| {
        return .local_restored;
    } else |_| {
        runtime.restoreDetachedTxLease(source.worker_id, item, packet, lease) catch |err| {
            std.log.err("rollbackDetachedLeaseBeforeEnvelope: rollback failed queue={} buffer={} err={}", .{ source.queue_id, item.buffer_id, err });
            return .failed;
        };
        return .local_restored;
    }
}

fn rollbackDetachedLeaseAndReclaim(
    self: *StackRuntime,
    source: *worker_mod.AppRuntimeWorker,
    item: descriptor.PacketDescriptor,
    packet: *zlink.buffer.PacketBuf,
    lease: @import("../../io/buffer_lease.zig").BufferLease,
) void {
    switch (rollbackDetachedLeaseBeforeEnvelope(self, source, item, packet, lease)) {
        .owner_action_enqueued => return,
        .local_restored => {
            packet.completion_cb = null;
            self.freePacket(packet);
        },
        .failed => {
            if (!deferPhysicalPacket(self, packet)) {
                packet.completion_cb = null;
                self.freePacket(packet);
            }
        },
    }
}

/// 冲刷每 shard TX 聚合队列：弹出 typed TX envelope，收养
/// detached 租约，提交到 backend，并保留未发送 envelope 以便
/// 重试。返回已发送包总数。
pub fn flushTxAggQueue(self: *StackRuntime, io_shard: *worker_mod.AppRuntimeWorker) !usize {
    io_shard.retryPendingTxEnvelopes();
    var total: usize = 0;
    var envelopes: [config_mod.GLOBAL_BATCH_SIZE]tx_envelope.TxEnvelope = undefined;
    while (true) {
        const n = try io_shard.runtime_context.popTxBatch(io_shard.worker_id, &envelopes);
        if (n == 0) break;
        trace.emit(.tx_agg_pop, 0, @intCast(n));
        var count: usize = 0;
        for (envelopes[0..n]) |*envelope| {
            if (!envelope.valid(io_shard.queue_id)) {
                std.log.err("flushTxAggQueue: invalid typed TX envelope queue={}", .{io_shard.queue_id});
                self.purgePendingTxEnvelope(envelope.*);
                continue;
            }
            const pkt = envelope.packet.?;
            if (io_shard.queue_runtime) |queue_runtime| {
                if (envelope.detachedHandle()) |handle| {
                    const phase = handle.snapshot() catch {
                        self.purgePendingTxEnvelope(envelope.*);
                        continue;
                    };
                    if (phase.phase == .PENDING) {
                        queue_runtime.adoptTxEnvelope(io_shard.worker_id, envelope) catch |err| {
                            std.log.err("flushTxAggQueue: typed TX lease adopt failed queue={} err={}", .{ io_shard.queue_id, err });
                            self.purgePendingTxEnvelope(envelope.*);
                            continue;
                        };
                    } else if (phase.phase != .ADOPTED) {
                        std.log.err("flushTxAggQueue: detached TX envelope phase is not submit-ready queue={} phase={}", .{ io_shard.queue_id, phase.phase });
                        self.purgePendingTxEnvelope(envelope.*);
                        continue;
                    }
                } else if (!envelope.adopted) {
                    // 仅兼容的 envelope 仍使用其显式
                    // legacy 投影。注册表支持的 envelope 绝不
                    // 进入此分支，因为它们携带稳定句柄。
                    queue_runtime.adoptTxEnvelope(io_shard.worker_id, envelope) catch |err| {
                        std.log.err("flushTxAggQueue: typed TX lease adopt failed queue={} err={}", .{ io_shard.queue_id, err });
                        self.purgePendingTxEnvelope(envelope.*);
                        continue;
                    };
                }
                if (envelope.detachedHandle() != null) {
                    queue_runtime.beginTxSubmit(io_shard.worker_id, envelope.descriptor) catch |err| {
                        std.log.err("flushTxAggQueue: detached TX submit transition failed queue={} buffer={} err={}", .{ io_shard.queue_id, envelope.descriptor.buffer_id, err });
                        self.purgePendingTxEnvelope(envelope.*);
                        continue;
                    };
                }
            } else {
                self.purgePendingTxEnvelope(envelope.*);
                continue;
            }
            io_shard.tx_raw[count] = pkt;
            io_shard.tx_packets[count] = pkt;
            // 保持租约元数据与压缩后的包批次对齐。
            // 无效/收养失败的 envelope 已在上方跳过。
            envelopes[count] = envelope.*;
            count += 1;
        }
        if (count == 0) continue;
        trace.emit(.tx_push, 0, @intCast(count));
        var sent: usize = 0;
        if (self.backend.sendBatchPkt != null) {
            // AF_XDP 可能在 send() 内同步调用 free/完成回调。
            // 在跨越该边界前捕获回调归属；
            // 返回时已接受的 PacketBuf 元数据可能已失效。
            var had_free_cb: [config_mod.GLOBAL_BATCH_SIZE]bool = undefined;
            for (io_shard.tx_packets[0..count], 0..) |packet, i| {
                had_free_cb[i] = packet.free_cb != null;
            }
            sent = @min(self.tx_output_sink.send(io_shard.queue_id, io_shard.tx_packets[0..count]), count);
            for (io_shard.tx_packets[0..sent], 0..) |packet, i| {
                if (!had_free_cb[i]) self.freePacket(packet);
            }
        } else {
            for (0..count) |i| {
                io_shard.tx_slices[i] = io_shard.tx_packets[i].buf_addr[io_shard.tx_packets[i].data_off .. io_shard.tx_packets[i].data_off + io_shard.tx_packets[i].data_len];
            }
            sent = self.tx_output_sink.send(io_shard.queue_id, io_shard.tx_packets[0..count]);
        }
        sent = @min(sent, count);
        if (self.backend.sendBatchPkt == null) {
            for (io_shard.tx_packets[0..sent]) |p| {
                self.freePacket(p);
            }
        }
        trace.emit(.tx_send, 0, @intCast(sent));
        // 终端属主规则唯一：暴露
        // sendBatchPkt 的 backend 拥有带 free_cb 的包，并从其
        // free/CQ 回调完成它们。所有其他包由 freePacket 完成，
        // 它在物理释放前调用同一 txCompletionCallback。
        // 绝不在此单独调用 completeTx；那样会竞争或重复
        // 回调，并将 AppIoLane 槽搁置在 .completion。
        for (io_shard.tx_packets[sent..count], sent..) |p, envelope_index| {
            const pending_envelope = envelopes[envelope_index];
            if (pending_envelope.detachedHandle() != null) {
                if (io_shard.queue_runtime) |queue_runtime| {
                    queue_runtime.requeueUnsentTx(io_shard.worker_id, pending_envelope.descriptor) catch |err| {
                        rate_limit_log.warn("flushTxAggQueue: unsent detached TX requeue failed queue={} buffer={} err={}", .{ io_shard.queue_id, pending_envelope.descriptor.buffer_id, err });
                        self.purgePendingTxEnvelope(pending_envelope);
                        continue;
                    };
                }
            }
            if (!io_shard.retainPendingTxEnvelope(pending_envelope)) {
                rate_limit_log.warn("flushTxAggQueue: typed TX retry ledger full queue={} buffer={}", .{ io_shard.queue_id, pending_envelope.descriptor.buffer_id });
                self.purgePendingTxEnvelope(pending_envelope);
            }
            _ = p;
        }
        total += sent;
        _ = io_shard.tx_agg_dequeued.fetchAdd(count, .monotonic);
        // mpsc_aggregate 路径：flushShardTx 里的 incTxKick 不会被调用，
        // 必须在此补上，否则 watchdog 看到的 tx_kick 恒为 0。
        if (sent > 0) pipeline.incTxKick(@intCast(sent));
    }
    // 仅在确有包提交时请求 backend kick；空轮询不触发 sendto。
    if (total > 0) self.tx_output_sink.kick(io_shard.queue_id);
    return total;
}
