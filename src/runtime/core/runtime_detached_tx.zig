//! Detached TX 生命周期管理（从 runtime.zig 第二轮拆分）
//! 包含 detached 绑定能力转换、detached 信封中止、
//! pending TX 清除、detached 兜底声明等函数。
const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");
const worker_mod = @import("../worker/worker.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const tx_owner_command = @import("../datapath/tx_owner_command.zig");
const StackRuntime = @import("runtime.zig").StackRuntime;
const binding_snapshot = @import("binding_snapshot.zig");
const swallowed = @import("../../common/swallowed.zig");

fn detachedBindingCapability(capability: binding_snapshot.BindingCapability) detached_tx_ledger.BindingCapability {
    return .{
        .runtime = .{ .slot = capability.runtime.slot, .generation = capability.runtime.generation },
        .queue = .{
            .domain = .physical_queue,
            .slot = capability.queue.slot,
            .generation = capability.queue.generation,
        },
        .binding_epoch = capability.binding_epoch,
        .token = capability.token,
    };
}

fn enqueueDetachedPhysicalAction(
    self: *StackRuntime,
    handle: detached_tx_ledger.DetachedTxHandle,
    receipt: detached_tx_ledger.TerminalReceipt,
    packet: *zlink.buffer.PacketBuf,
) bool {
    const physical_idx: usize = packet.owner_core;
    if (physical_idx >= self.shards.len) return false;
    const worker = &self.shards[physical_idx];
    const physical_queue = if (worker.queue_runtime) |queue_runtime| blk: {
        const queue = queue_runtime.queueIdentity();
        break :blk detached_tx_ledger.ObjectIdentity{
            .domain = .physical_queue,
            .slot = queue.slot,
            .generation = queue.generation,
        };
    } else blk: {
        const snapshot = handle.snapshot() catch return false;
        break :blk snapshot.metadata.physical_queue;
    };
    const command = tx_owner_command.TxOwnerCommand{ .physical_fallback_reclaim = .{
        .handle = handle,
        .receipt = receipt,
        .physical_queue = physical_queue,
    } };
    return worker.enqueueTxOwnerWork(command, packet);
}

pub fn abortDetachedEnvelope(
    self: *StackRuntime,
    envelope: *const tx_envelope.TxEnvelope,
    packet: *zlink.buffer.PacketBuf,
) bool {
    const registry = self.detached_tx_registry orelse return false;
    const handle = envelope.detachedHandle() orelse return false;
    const target = self.shardForQueue(envelope.descriptor.queue_id);
    const snapshot = handle.snapshot() catch |err| {
        std.log.warn("abortDetachedEnvelope: stale detached handle buffer={} err={}", .{ envelope.descriptor.buffer_id, err });
        return true;
    };
    var source_rollback_worker: ?*worker_mod.AppRuntimeWorker = null;

    const receipt = switch (snapshot.phase) {
        .ADOPTED, .IN_FLIGHT => blk: {
            var witness = registry.witness(handle) catch return false;
            witness.abort() catch |err| {
                std.log.warn("abortDetachedEnvelope: target abort claim failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                return false;
            };
            break :blk registry.claimTerminal(handle, .abort, null) catch |err| {
                std.log.warn("abortDetachedEnvelope: target abort terminal claim failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                return false;
            };
        },
        .RESERVED, .DETACHING => blk: {
            break :blk registry.claimPhysicalFallback(handle) catch |err| {
                if (err == error.InvalidTransition and snapshot.terminal_kind != .none) {
                    const pending = registry.pendingTerminalReceipt(handle) catch return false;
                    break :blk pending;
                }
                std.log.warn("abortDetachedEnvelope: detached fallback claim failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                return false;
            };
        },
        .PENDING => blk: {
            var witness = registry.witness(handle) catch return false;
            witness.rollback() catch |err| {
                std.log.warn("abortDetachedEnvelope: source rollback claim failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                return false;
            };
            const pending = registry.claimTerminal(handle, .rollback, null) catch |err| {
                std.log.warn("abortDetachedEnvelope: source rollback terminal claim failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                return false;
            };
            source_rollback_worker = self.shardForQueue(snapshot.metadata.binding_capability.queue.slot);
            break :blk pending;
        },
        .ADOPTING, .ABORTING => blk: {
            break :blk registry.claimPhysicalFallback(handle) catch |err| {
                if (err == error.InvalidTransition and snapshot.terminal_kind != .none) {
                    const pending = registry.pendingTerminalReceipt(handle) catch return false;
                    break :blk pending;
                }
                std.log.warn("abortDetachedEnvelope: detached fallback claim failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                return false;
            };
        },
        .ABORTED, .ORPHANED, .DONE => registry.pendingTerminalReceipt(handle) catch return false,
        .COMPLETING => return false,
    };

    switch (receipt.kind) {
        .abort => {
            if (target) |target_worker| {
                if (target_worker.queue_runtime) |target_runtime| {
                    if (target_runtime.bindingCapability()) |capability| {
                        const current = detachedBindingCapability(capability);
                        const recorded = snapshot.target_binding_capability;
                        if (recorded != null and current.eql(recorded.?)) {
                            const command = tx_owner_command.TxOwnerCommand{ .target_abort = .{
                                .handle = handle,
                                .receipt = receipt,
                                .target = current,
                            } };
                            // 目标 QueueOwner 必须在物理 owner 回收 PacketBuf 之前
                            // 释放其逻辑租约。
                            if (target_worker.enqueueTxOwnerWork(command, packet)) return true;
                        }
                    }
                }
            }
            // 已重绑定或不可用的目标无法校验历史能力。
            // 直接路由到物理 owner，而不是入队一个
            // 只会永远重试陈旧状态的命令。
            return enqueueDetachedPhysicalAction(self, handle, receipt, packet);
        },
        .rollback => {
            if (source_rollback_worker) |source_worker| {
                if (source_worker.queue_runtime) |source_runtime| {
                    if (source_runtime.bindingCapability()) |capability| {
                        const current = detachedBindingCapability(capability);
                        if (current.eql(snapshot.metadata.binding_capability)) {
                            const command = tx_owner_command.TxOwnerCommand{ .source_rollback = .{
                                .handle = handle,
                                .receipt = receipt,
                                .source = current,
                            } };
                            // 源 owner 恢复并释放逻辑
                            // 租约；随后物理 owner 回收缓冲区。
                            if (source_worker.enqueueTxOwnerWork(command, packet)) return true;
                        }
                    }
                }
            }
            // 源身份不可用或源邮箱已满。
            // 回滚回执仍是唯一胜者，并在不解除引用旧源通道的情况下
            // 进行物理回收。
            registry.noteSourceUnavailable();
            return enqueueDetachedPhysicalAction(self, handle, receipt, packet);
        },
        .completion, .none => return false,
    }
}

pub fn purgePendingTxEnvelopes(self: *StackRuntime) usize {
    var purged: usize = 0;
    for (self.shards) |*shard| {
        while (shard.popPendingTxEnvelope()) |envelope| {
            self.purgePendingTxEnvelope(&envelope);
            purged += 1;
        }
        var batch: [config_mod.GLOBAL_BATCH_SIZE]tx_envelope.TxEnvelope = undefined;
        while (true) {
            const count = shard.runtime_context.popTxBatch(shard.worker_id, &batch) catch break;
            if (count == 0) break;
            for (batch[0..count]) |*envelope| {
                self.purgePendingTxEnvelope(envelope);
                purged += 1;
            }
        }
    }
    return purged;
}

pub fn purgePendingTx(self: *StackRuntime) usize {
    var purged: usize = 0;
    for (self.shards) |*shard| {
        purged += shard.purgePendingEngineTx();
    }
    purged += self.purgePendingTxEnvelopes();
    return purged;
}

fn detachedSnapshotTouchesQueue(snapshot: detached_tx_ledger.Snapshot, queue_id: u32) bool {
    if (snapshot.metadata.binding_capability.queue.slot == queue_id or
        snapshot.metadata.physical_queue.slot == queue_id or
        @as(u32, snapshot.metadata.physical_owner_core) == queue_id)
        return true;
    if (snapshot.target_binding_capability) |target| return target.queue.slot == queue_id;
    return false;
}

pub fn claimDetachedFallbacks(self: *StackRuntime, queue_filter: ?u32) usize {
    const registry = self.detached_tx_registry orelse return 0;
    const active = registry.activeCount();
    if (active == 0) return 0;
    const handles = self.allocator.alloc(detached_tx_ledger.DetachedTxHandle, active) catch return 0;
    defer self.allocator.free(handles);
    const count = registry.collectActiveHandles(handles);
    var claimed: usize = 0;
    for (handles[0..count]) |handle| {
        const snapshot = handle.snapshot() catch continue;
        if (queue_filter) |queue_id| {
            if (!detachedSnapshotTouchesQueue(snapshot, queue_id)) continue;
        }
        if (snapshot.owner_action_pending or snapshot.terminal_kind != .none) continue;
        const physical_idx: usize = if (snapshot.metadata.physical_owner_core == std.math.maxInt(u16))
            snapshot.metadata.physical_queue.slot
        else
            snapshot.metadata.physical_owner_core;
        if (physical_idx >= self.shards.len or self.shards[physical_idx].queue_runtime == null) continue;
        const physical_worker = &self.shards[physical_idx];
        const receipt = registry.claimPhysicalFallback(handle) catch |err| switch (err) {
            error.InvalidTransition, error.TerminalAlreadyClaimed, error.StaleHandle => continue,
            else => {
                std.log.warn("detached TX recovery fallback claim failed slot={} err={}", .{ handle.key.slot, err });
                continue;
            },
        };
        const physical_queue = if (physical_worker.queue_runtime) |queue_runtime| blk: {
            const queue = queue_runtime.queueIdentity();
            break :blk detached_tx_ledger.ObjectIdentity{ .domain = .physical_queue, .slot = queue.slot, .generation = queue.generation };
        } else snapshot.metadata.physical_queue;
        const command = tx_owner_command.TxOwnerCommand{ .physical_fallback_reclaim = .{
            .handle = handle,
            .receipt = receipt,
            .physical_queue = physical_queue,
        } };
        if (physical_worker.enqueueTxOwnerWorkOptional(command, null)) claimed += 1;
    }
    return claimed;
}

/// 在所有携带指针的队列排空之后选出终止兜底胜者。
/// 这并不表示已确认物理回收：记录会保持活跃，
/// 直到其 QueueOwner 回调解析完 PacketBuf 边车。
pub fn claimAllDetachedFallbacks(self: *StackRuntime) usize {
    return self.claimDetachedFallbacks(null);
}

pub fn purgePendingTxEnvelope(self: *StackRuntime, input: *const tx_envelope.TxEnvelope) void {
    const envelope = input;
    const packet = envelope.packet orelse {
        if (envelope.detachedHandle()) |handle| {
            if (self.detached_tx_registry) |registry| {
                _ = registry.claimPhysicalFallback(handle) catch |err| switch (err) {
                    error.InvalidTransition, error.TerminalAlreadyClaimed => {},
                    else => std.log.warn("purgePendingTxEnvelope: pointerless detached fallback claim failed buffer={} err={}", .{ envelope.descriptor.buffer_id, err }),
                };
            }
            // 在物理 QueueOwner 解析报文边车之前，账本会带着待处理
            // owner 动作保持活跃。绝不能仅凭缓冲区身份
            // 伪造回收确认。
            std.log.warn("purgePendingTxEnvelope: detached envelope has no PacketBuf buffer={}", .{envelope.descriptor.buffer_id});
        }
        return;
    };
    if (envelope.detachedHandle() != null) {
        if (!self.abortDetachedEnvelope(envelope, packet)) {
            std.log.warn("purgePendingTxEnvelope: detached owner action deferred queue={} buffer={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id });
            // 即使 owner 邮箱拒绝了仅含值的动作，终止回执也可能已被声明。
            // 保持物理回调存活，并从物理 owner 的队列重试；
            // 该回调可以重新发现稳定的 detached 句柄
            // 与已持久化的回执，
            // 而无需保留已弹出的信封本身。
            packet.completion_cb = null;
            const physical_owner_idx: usize = packet.owner_core;
            if (physical_owner_idx < self.shards.len) {
                self.shards[physical_owner_idx].deferDetachedPhysicalPacket(packet);
            } else {
                std.log.err("purgePendingTxEnvelope: detached physical owner queue unavailable queue={} buffer={} owner_core={}", .{
                    envelope.descriptor.queue_id,
                    envelope.descriptor.buffer_id,
                    physical_owner_idx,
                });
            }
            return;
        }
        // QueueOwner 命令现在同时拥有逻辑终止变更与
        // 物理回收。不要在此调用 freePacket：那会在
        // 规范 owner 动作执行之前重入迟到的回调。
        packet.completion_cb = null;
        return;
    }
    if (envelope.adopted) {
        if (self.shardForQueue(envelope.descriptor.queue_id)) |target| {
            if (target.queue_runtime) |queue_runtime| {
                // 信封在后端 completion 之前被保留。它仍处于
                // 目标 .tx 所有权下，因此终止清除必须中止
                // TX 租约，而不是伪造成功完成。
                queue_runtime.abortTx(target.worker_id, envelope.descriptor) catch |err| {
                    if (err != error.UnknownBuffer) {
                        std.log.warn("purgePendingTxEnvelope: adopted abort failed queue={} buffer={} err={}", .{ envelope.descriptor.queue_id, envelope.descriptor.buffer_id, err });
                    }
                };
            }
        }
        packet.completion_cb = null;
    } else {
        // 信封仍拥有 detached 源租约。在通过源
        // QueueOwner 归还物理缓冲区之前释放该投影；
        // 绝不要尝试在目标队列上完成它。
        if (envelope.source_queue_id <= std.math.maxInt(u16)) {
            packet.lease_queue = @intCast(envelope.source_queue_id);
        } else {
            std.log.warn("purgePendingTxEnvelope: source queue exceeds legacy packet projection queue={}", .{envelope.source_queue_id});
        }
        var detached = envelope.lease;
        detached.release(detached.lease_id) catch {
            swallowed.note(.runtime_best_effort);
        };
        packet.completion_cb = null;
    }
    self.freePacket(packet);
}
