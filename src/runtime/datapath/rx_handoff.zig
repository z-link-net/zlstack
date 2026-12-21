//! RX 移交（rx_handoff）。
//! 从 runtime.zig 拆分：typed RX 跨 Runtime 移交、abandoned RX 回收、
//! runtime RX mailbox 排空/恢复。
const std = @import("std");
const rx_envelope = @import("../../io/rx_envelope.zig");
const zlink = @import("zlink");
const worker_mod = @import("../worker/worker.zig");
const app_io_lane = @import("../app/app_io_lane.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const object_identity = @import("../core/object_identity.zig");
const StackRuntime = @import("../core/runtime.zig").StackRuntime;
const monotonicNowNs = @import("../core/runtime_tx.zig").monotonicNowNs;
const tx_helpers = @import("../core/runtime_tx.zig");
const swallowed = @import("../../common/swallowed.zig");

/// 显式、可选的 RX 移交事务。它有意不由
/// RX 准入或完成循环调用：调用方选择目标
/// Runtime 并提供其当前世代。
pub fn handoffRx(
    self: *StackRuntime,
    source_queue_id: u32,
    packet: *zlink.buffer.PacketBuf,
    target_runtime_id: u16,
    target_generation: u32,
) !bool {
    return self.handoffRxWithMetadata(source_queue_id, packet, target_runtime_id, target_generation, 0, 0);
}

pub fn handoffRxWithMetadata(
    self: *StackRuntime,
    source_queue_id: u32,
    packet: *zlink.buffer.PacketBuf,
    target_runtime_id: u16,
    target_generation: u32,
    flow_hash: u64,
    timestamp_ns: u64,
) !bool {
    const source_entry = self.runtimeForQueue(source_queue_id) orelse return error.InvalidRuntime;
    if (source_entry.state != .running) return error.RuntimeNotReady;
    const source_shard = self.shardForQueue(source_entry.queue_id orelse return error.InvalidRuntime) orelse return error.InvalidRuntime;
    var source_runtime = if (source_shard.queue_runtime) |runtime| runtime else return error.InvalidRuntime;

    const target_entry = self.runtime_registry.get(target_runtime_id) orelse return error.InvalidRuntime;
    if (target_entry.state != .running or target_entry.generation != target_generation)
        return error.RuntimeNotReady;
    const target_queue_id = target_entry.queue_id orelse return error.InvalidRuntime;
    const target_shard = self.shardForQueue(target_queue_id) orelse return error.InvalidRuntime;
    _ = target_shard.queue_runtime orelse return error.InvalidRuntime;
    const target_context = self.runtime_pool.getByRuntimeId(target_runtime_id) orelse return error.InvalidRuntime;
    const target_handle = object_identity.AppRuntimeHandle.init(target_runtime_id, target_generation) catch return error.RuntimeNotReady;
    if (!target_context.handle().same(target_handle)) return error.RuntimeNotReady;

    const envelope = try source_runtime.detachRxLeaseWithMetadata(source_shard.worker_id, packet, target_runtime_id, target_generation, flow_hash, timestamp_ns);
    target_context.submitRxValidated(source_runtime, envelope) catch |err| {
        source_runtime.enqueueRxOwnerCommand(.{ .abort_and_requeue = .{
            .envelope = envelope,
            .descriptor = envelope.descriptor,
        } }) catch |rollback_err| {
            std.log.err("RX handoff rollback command enqueue failed source_queue={} err={}", .{ source_queue_id, rollback_err });
            return rollback_err;
        };
        if (err == error.MailboxFull) return false;
        return err;
    };
    // 邮箱接受仅转移 envelope。源账本保持
    // 待处理，直到 drainRuntimeRx 在目标中收养该租约。
    return true;
}

fn reclaimAbandonedRx(self: *StackRuntime, envelope: rx_envelope.RxEnvelope) void {
    _ = self;
    var abandoned = envelope.lease;
    abandoned.release(abandoned.lease_id) catch {
        swallowed.note(.runtime_best_effort);
    };
    if (envelope.packet) |packet| {
        // 此残留路径上没有 Queue Owner。只有
        // PacketBuf 的物理属主回调可在此回收它；从此
        // Runtime 选择任意 Engine 池会在错误属主上释放，
        // 并可能破坏 AF_XDP fill ring。
        // 将回调入口快照与 QueueOwner sidecar
        // 退役串行化。物理 RX 条目必须保留其注册标记
        // 与 free_ctx，直到 physicalRxFreeCallback 获取其读者
        // pin；通用回调可在调用前禁用。
        app_io_lane.lockPhysicalRxCallbackEntry();
        const callback = packet.free_cb;
        const original_ctx = packet.free_ctx;
        const physical_rx = packet.completion_cb == app_io_lane.physicalRxCallbackRegistrationMarker;
        if (callback == null) {
            app_io_lane.unlockPhysicalRxCallbackEntry();
            std.log.err("reclaimAbandonedRx: packet has no physical-owner callback 0x{x}", .{@intFromPtr(packet)});
            return;
        }
        if (!physical_rx) {
            packet.free_cb = null;
            packet.completion_cb = null;
        }
        app_io_lane.unlockPhysicalRxCallbackEntry();
        callback.?(packet);
        if (!physical_rx) {
            app_io_lane.lockPhysicalRxCallbackEntry();
            if (packet.completion_cb != app_io_lane.physicalRxCallbackRegistrationMarker and
                packet.free_ctx == original_ctx)
            {
                packet.free_ctx = null;
            }
            app_io_lane.unlockPhysicalRxCallbackEntry();
        }
    }
}

fn rollbackRxHandoff(
    self: *StackRuntime,
    source_shard: ?*worker_mod.AppRuntimeWorker,
    target_runtime: *app_io_lane.AppIoLane,
    envelope: rx_envelope.RxEnvelope,
) void {
    var source_ledger_missing = source_shard == null;
    if (source_shard) |source| {
        if (source.queue_runtime) |source_runtime| {
            source_runtime.enqueueRxOwnerCommand(.{ .abort_and_requeue = .{
                .envelope = envelope,
                .descriptor = envelope.descriptor,
            } }) catch |err| {
                std.log.err("RX handoff rollback command enqueue failed source_queue={} err={}", .{ envelope.source_queue_id, err });
                return;
            };
            return;
        } else {
            source_ledger_missing = true;
        }
    }
    if (!source_ledger_missing) return;

    // 指针迭代：leases 为 32768 槽大数组，按值迭代会把整张表复制到栈上。
    for (&target_runtime.leases) |*slot| {
        if (slot.used and slot.lease.buffer_id == envelope.lease.buffer_id) return;
    }
    reclaimAbandonedRx(self, envelope);
}

/// 仅消费一个 RuntimeContext 的 RX 邮箱。这是显式控制
/// API，有意不与 driveCompletions 耦合。
pub fn drainRuntimeRx(self: *StackRuntime, runtime_id: u16, budget: usize) !usize {
    const entry = self.runtime_registry.get(runtime_id) orelse return error.InvalidRuntime;
    const generation = entry.generation;
    const queue_id = entry.queue_id orelse return error.InvalidRuntime;
    const target_shard = self.shardForQueue(queue_id) orelse return error.InvalidRuntime;
    const target_runtime = if (target_shard.queue_runtime) |runtime| runtime else return error.InvalidRuntime;
    const context = self.runtime_pool.getByRuntimeId(runtime_id) orelse return error.InvalidRuntime;
    var consumer_token = target_shard.rxConsumerToken();
    if (consumer_token == runtime_context_mod.RuntimeContext.RX_NO_CONSUMER) {
        consumer_token = try context.claimRxConsumer(target_shard.rxConsumerId());
    }

    var consumed: usize = 0;
    while (consumed < budget) {
        const envelope = (try context.popRxOwned(consumer_token)) orelse break;
        const source_entry = self.runtimeForQueue(envelope.source_queue_id);
        const source_shard = if (source_entry) |source| self.shardForQueue(source.queue_id orelse 0) else null;
        const source_runtime = if (source_shard) |source| source.queue_runtime else null;
        const target_handle = context.handle();
        const envelope_valid = if (source_runtime) |runtime| blk: {
            runtime.validateRxHandoff(envelope, target_handle) catch break :blk false;
            break :blk true;
        } else false;
        const valid_target = entry.state == .running and
            context.handle().slot == @as(u32, runtime_id) and
            context.handle().generation == generation and
            envelope_valid and
            source_entry != null and source_entry.?.state == .running;

        if (!valid_target) {
            rollbackRxHandoff(self, source_shard, target_runtime, envelope);
            continue;
        }

        const local = target_runtime.adoptRxLeaseOnQueue(
            source_runtime orelse return error.InvalidRuntime,
            target_shard.worker_id,
            envelope,
            queue_id,
            target_handle,
        ) catch |err| {
            rollbackRxHandoff(self, source_shard, target_runtime, envelope);
            if (err == error.OutOfMemory) return err;
            continue;
        };
        const packet = envelope.packet orelse return error.InvalidRuntime;
        target_shard.ingestRuntimeRxPacket(packet, monotonicNowNs()) catch |err| {
            target_runtime.abortAdoptedRx(target_shard.worker_id, envelope) catch {
                swallowed.note(.runtime_best_effort);
            };
            rollbackRxHandoff(self, source_shard, target_runtime, envelope);
            if (err == error.OutOfMemory) return err;
            continue;
        };
        if (source_shard) |source| {
            if (source.queue_runtime) |source_queue_runtime| {
                context.enqueueRxOwnerCommand(source_queue_runtime, .{ .commit = .{
                    .envelope = envelope,
                } }) catch |err| {
                    std.log.err("RX handoff commit command enqueue failed source_queue={} err={}", .{ envelope.source_queue_id, err });
                    target_runtime.abortAdoptedRx(target_shard.worker_id, envelope) catch |rollback_err| {
                        std.log.err("RX target rollback failed target_runtime={} err={}", .{ runtime_id, rollback_err });
                    };
                    rollbackRxHandoff(self, source_shard, target_runtime, envelope);
                    return err;
                };
            }
        }
        _ = local;
        consumed += 1;
    }
    return consumed;
}

/// 回滚已被 Runtime 邮箱接受但尚未收养的 envelope。
/// 邮箱归 Runtime 所有，而源移交账本仍归
/// Queue Owner 所有，因此必须在 RuntimeContext 恢复前运行。
pub fn recoverRuntimeRxMailbox(self: *StackRuntime, runtime_id: u16) !usize {
    const entry = self.runtime_registry.get(runtime_id) orelse return error.InvalidRuntime;
    const queue_id = entry.queue_id orelse return error.InvalidRuntime;
    const target_shard = self.shardForQueue(queue_id) orelse return error.InvalidRuntime;
    const target_runtime = if (target_shard.queue_runtime) |runtime| runtime else return error.InvalidRuntime;
    const context = self.runtime_pool.getByRuntimeId(runtime_id) orelse return error.InvalidRuntime;
    context.stopRxProducers();
    var consumer_token = target_shard.rxConsumerToken();
    if (consumer_token == runtime_context_mod.RuntimeContext.RX_NO_CONSUMER) {
        consumer_token = try context.claimRxConsumer(target_shard.rxConsumerId());
    }

    var recovered: usize = 0;
    while (try context.popRxOwned(consumer_token)) |envelope| {
        const source_entry = self.runtimeForQueue(envelope.source_queue_id);
        const source_shard = if (source_entry) |source|
            self.shardForQueue(source.queue_id orelse 0)
        else
            null;
        rollbackRxHandoff(self, source_shard, target_runtime, envelope);
        recovered += 1;
    }
    return recovered;
}
