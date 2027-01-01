//! TX 排队、发送与回收（tx_egress）。
//
// 从 app_runtime_worker.zig 提取的 TX 出站路径：
// - TX Owner 命令队列（enqueue/drain/execute）
// - Typed TX descriptor 批量入队
// - Pending TX envelope 保留与重试
// - backend 批量发送与回收（flushEngineTx/sendTxBatch）
// - 跨 core 物理回调延迟与 detached 终端 fallback 辅助
//
// 这些函数接收 *AppRuntimeWorker 参数（与 physical_rx_reclaim.zig 相同模式），
// app_runtime_worker.zig 的同名方法变为薄委托。
const std = @import("std");
const bootstrap = @import("../core/bootstrap.zig");
const builtin = @import("builtin");
const zlink = @import("zlink");
const config = @import("../../config.zig");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;
const physical_rx_reclaim = @import("physical_rx_reclaim.zig");
const tx_owner_work = @import("tx_owner_work.zig");
const TxOwnerWork = tx_owner_work.TxOwnerWork;
const tx_owner_command = @import("tx_owner_command.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const detached_reclaim = @import("detached_reclaim_directory.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const typed_tx_descriptor = @import("../../io/typed_tx_descriptor.zig");
const typed_tx_fair_scheduler = @import("../../io/typed_tx_fair_scheduler.zig");
const runtime_tx = @import("../core/runtime_tx.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const trace = @import("../../observability/trace.zig");
const rate_limit_log = @import("../../common/rate_limit_log.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const backend_select = @import("../../backend/select.zig");
const lent_tx_mod = @import("lent_tx_queue.zig");
const ingress_parser = @import("ingress_parser.zig");
const swallowed = @import("../../common/swallowed.zig");

pub fn detachedBindingCapability(capability: @import("../core/binding_snapshot.zig").BindingCapability) detached_tx_ledger.BindingCapability {
    return .{
        .runtime = .{
            .slot = capability.runtime.slot,
            .generation = capability.runtime.generation,
        },
        .queue = .{
            .domain = .physical_queue,
            .slot = capability.queue.slot,
            .generation = capability.queue.generation,
        },
        .binding_epoch = capability.binding_epoch,
        .token = capability.token,
    };
}

pub fn setTerminalIdentity(work: *TxOwnerWork, handle: detached_tx_ledger.DetachedTxHandle, receipt: detached_tx_ledger.TerminalReceipt) void {
    work.ledger = handle.ledger;
    work.key = handle.key;
    work.instance_nonce = handle.instance_nonce;
    work.receipt_kind = receipt.kind;
    work.receipt_token = receipt.token;
    work.receipt_lease_id = receipt.lease_id;
}

pub fn handleFromWork(work: TxOwnerWork) detached_tx_ledger.DetachedTxHandle {
    return .{ .ledger = work.ledger.?, .instance_nonce = work.instance_nonce, .key = work.key };
}

pub fn receiptFromWork(work: TxOwnerWork) detached_tx_ledger.TerminalReceipt {
    return .{
        .ledger = work.ledger.?,
        .instance_nonce = work.instance_nonce,
        .key = work.key,
        .kind = work.receipt_kind,
        .token = work.receipt_token,
        .lease_id = work.receipt_lease_id,
    };
}

pub fn terminalWork(command: tx_owner_command.TxOwnerCommand, packet: ?*zlink.buffer.PacketBuf) TxOwnerWork {
    var work = TxOwnerWork{ .kind = .terminal, .packet = packet };
    switch (command) {
        .source_rollback => |value| {
            work.action = .source_rollback;
            setTerminalIdentity(&work, value.handle, value.receipt);
            work.destination = value.source;
        },
        .target_abort => |value| {
            work.action = .target_abort;
            setTerminalIdentity(&work, value.handle, value.receipt);
            work.destination = value.target;
        },
        .complete => |value| {
            work.action = .complete;
            setTerminalIdentity(&work, value.handle, value.receipt);
            work.destination = value.owner;
        },
        .physical_fallback_reclaim => |value| {
            work.action = .physical_fallback_reclaim;
            setTerminalIdentity(&work, value.handle, value.receipt);
            work.physical_queue = value.physical_queue;
        },
        .finalize_ack => |value| {
            work.action = .finalize_ack;
            setTerminalIdentity(&work, value.handle, value.receipt);
        },
    }
    return work;
}

pub fn enqueueTxOwnerWork(
    self: *AppRuntimeWorker,
    command: tx_owner_command.TxOwnerCommand,
    packet: *zlink.buffer.PacketBuf,
) bool {
    return enqueueTxOwnerWorkOptional(self, command, packet);
}

/// 无指针恢复命令。物理 QueueOwner 仅通过
/// runtime 拥有的回收目录解析其 PacketBuf。
pub fn enqueueTxOwnerWorkOptional(
    self: *AppRuntimeWorker,
    command: tx_owner_command.TxOwnerCommand,
    packet: ?*zlink.buffer.PacketBuf,
) bool {
    const queue_runtime = self.queue_runtime orelse return false;
    const capability = queue_runtime.bindingCapability() orelse return false;
    const registry = self.detached_tx_registry orelse return false;
    const pin = registry.pin(command.handle(), .callback) catch return false;
    var work = terminalWork(command, packet);
    work.callback_pin_token = pin.token;
    if (self.tx_owner_commands.pushWithCapability(
        self.worker_id,
        capability,
        work,
    )) return true;
    pin.unpin() catch |err| {
        std.log.err("TX owner callback pin release after enqueue failure failed queue={} err={}", .{ self.queue_id, err });
    };
    return false;
}

pub fn requeueTxOwnerWork(self: *AppRuntimeWorker, work: TxOwnerWork) bool {
    const queue_runtime = self.queue_runtime orelse return false;
    const capability = queue_runtime.bindingCapability() orelse return false;
    return self.tx_owner_commands.pushWithCapability(self.worker_id, capability, work);
}

pub fn releaseCallbackPin(self: *AppRuntimeWorker, work: TxOwnerWork) void {
    if (work.callback_pin_token == 0) return;
    const registry = self.detached_tx_registry orelse return;
    const pin = detached_tx_ledger.DetachedTxPin{
        .ledger = registry,
        .key = work.key,
        .instance_nonce = work.instance_nonce,
        .kind = .callback,
        .token = work.callback_pin_token,
    };
    pin.unpin() catch |err| switch (err) {
        error.InvalidPin, error.StaleHandle => {},
        else => std.log.err("TX owner callback pin release failed queue={} err={}", .{ self.queue_id, err }),
    };
}

pub fn enqueueSourceDetach(
    self: *AppRuntimeWorker,
    item: @import("../../dispatch/descriptor_dispatch.zig").PacketDescriptor,
    physical_queue: detached_tx_ledger.ObjectIdentity,
    packet: *zlink.buffer.PacketBuf,
) bool {
    const queue_runtime = self.queue_runtime orelse return false;
    const capability = queue_runtime.bindingCapability() orelse return false;
    return self.tx_owner_commands.pushWithCapability(
        self.worker_id,
        capability,
        .{ .kind = .source_detach, .item = item, .physical_queue = physical_queue, .packet = packet },
    );
}

pub fn enqueueSourceComplete(self: *AppRuntimeWorker, packet: *zlink.buffer.PacketBuf) bool {
    const queue_runtime = self.queue_runtime orelse return false;
    const capability = queue_runtime.bindingCapability() orelse return false;
    return self.tx_owner_commands.pushWithCapability(
        self.worker_id,
        capability,
        .{ .kind = .source_complete, .packet = packet },
    );
}

pub fn executeSourceComplete(self: *AppRuntimeWorker, request: TxOwnerWork) !void {
    const packet = request.packet orelse return error.InvalidTransition;
    const queue_runtime = self.queue_runtime orelse return error.InvalidTransition;
    try queue_runtime.completeTxPacket(self.worker_id, packet);
    if (!physical_rx_reclaim.reclaimPhysicalBuffer(packet, self.protocolEngine(), self.shard_idx))
        return error.BackendUnavailable;
}

pub fn executeSourceDetach(self: *AppRuntimeWorker, request: TxOwnerWork) !void {
    const rt = @import("../core/init.zig").getOrNull() orelse return error.RuntimeUnavailable;
    const packet = request.packet orelse return error.InvalidTransition;
    const source_runtime = self.queue_runtime orelse return error.InvalidTransition;
    const target_idx: usize = request.physical_queue.slot;
    if (target_idx >= rt.shards.len) return error.InvalidTransition;
    const target_worker = &rt.shards[target_idx];
    const target_runtime = target_worker.queue_runtime orelse return error.InvalidTransition;
    const target_identity = target_runtime.queueIdentity();
    if (request.physical_queue.domain != .physical_queue or
        request.physical_queue.slot != target_identity.slot or
        request.physical_queue.generation != target_identity.generation)
        return error.StaleBinding;
    var envelope = try source_runtime.detachTxEnvelopeForPhysicalQueue(
        self.worker_id,
        request.item,
        packet,
        target_runtime.queueIdentity(),
    );
    const target_snapshot = target_runtime.bindingSnapshot() orelse {
        if (envelope.detachedHandle()) |handle| {
            terminalizeDetachedPhysicalFallback(
                rt,
                rt.detached_tx_registry orelse return error.InvalidTransition,
                handle,
                packet,
                target_idx,
            );
        }
        return error.InvalidTransition;
    };
    try envelope.attachBinding(target_snapshot);
    envelope.descriptor.queue_id = @intCast(target_idx);
    target_worker.runtime_context.submitTxChecked(target_worker.worker_id, &envelope) catch |err| {
        if (envelope.detachedHandle()) |handle| {
            terminalizeDetachedPhysicalFallback(
                rt,
                rt.detached_tx_registry orelse return err,
                handle,
                packet,
                target_idx,
            );
        }
        return err;
    };
}

pub fn commandFromWork(work: TxOwnerWork) tx_owner_command.TxOwnerCommand {
    const handle = handleFromWork(work);
    const receipt = receiptFromWork(work);
    return switch (work.action) {
        .source_rollback => .{ .source_rollback = .{ .handle = handle, .receipt = receipt, .source = work.destination } },
        .target_abort => .{ .target_abort = .{ .handle = handle, .receipt = receipt, .target = work.destination } },
        .complete => .{ .complete = .{ .handle = handle, .receipt = receipt, .owner = work.destination } },
        .physical_fallback_reclaim => .{ .physical_fallback_reclaim = .{ .handle = handle, .receipt = receipt, .physical_queue = work.physical_queue } },
        .finalize_ack => .{ .finalize_ack = .{ .handle = handle, .receipt = receipt } },
    };
}

pub fn executeTxOwnerWork(self: *AppRuntimeWorker, work: TxOwnerWork) !void {
    switch (work.kind) {
        .source_detach => return executeSourceDetach(self, work),
        .source_complete => return executeSourceComplete(self, work),
        .terminal => {},
    }
    const command = commandFromWork(work);
    _ = try command.validate();
    const registry = self.detached_tx_registry orelse return error.InvalidTransition;
    const handle = command.handle();
    var packet = work.packet;
    if (self.detached_reclaim_directory) |directory| {
        const resolved = if (command.action() == .physical_fallback_reclaim)
            try directory.resolveForPhysicalOwner(handle, work.physical_queue)
        else
            try directory.resolve(handle);
        if (packet) |carried| {
            if (carried != resolved.packet) return error.WitnessMismatch;
        }
        packet = resolved.packet;
    } else if (packet == null) {
        return error.InvalidTransition;
    }
    const packet_ptr = packet orelse return error.InvalidTransition;
    const receipt = command.receipt();
    switch (command) {
        .complete => |complete_command| {
            const queue_runtime = self.queue_runtime orelse return error.InvalidTransition;
            try queue_runtime.completeDetachedTerminal(
                self.worker_id,
                complete_command.handle,
                complete_command.receipt,
                packet_ptr,
            );
        },
        .target_abort => |abort_command| {
            const queue_runtime = self.queue_runtime orelse return error.InvalidTransition;
            try queue_runtime.abortDetachedTerminal(
                self.worker_id,
                abort_command.handle,
                abort_command.receipt,
                packet_ptr,
            );
        },
        .source_rollback => |rollback_command| {
            const queue_runtime = self.queue_runtime orelse return error.InvalidTransition;
            try queue_runtime.rollbackDetachedTerminal(
                self.worker_id,
                rollback_command.handle,
                rollback_command.receipt,
                packet_ptr,
            );

            // 源逻辑恢复与物理回收可能属于
            // 不同 QueueOwner。将后者作为第二条
            // 仅值命令路由，而非从源属主释放。
            const physical_idx: usize = packet_ptr.owner_core;
            const rt = @import("../core/init.zig").getOrNull() orelse {
                releaseCallbackPin(self, work);
                return error.RuntimeUnavailable;
            };
            if (physical_idx != self.shard_idx) {
                if (physical_idx >= rt.shards.len) {
                    releaseCallbackPin(self, work);
                    return error.RuntimeUnavailable;
                }
                const physical_worker = &rt.shards[physical_idx];
                const snapshot = rollback_command.handle.snapshot() catch {
                    releaseCallbackPin(self, work);
                    return error.RuntimeUnavailable;
                };
                const queue_identity = if (physical_worker.queue_runtime) |physical_runtime| blk: {
                    const queue = physical_runtime.queueIdentity();
                    break :blk detached_tx_ledger.ObjectIdentity{
                        .domain = .physical_queue,
                        .slot = queue.slot,
                        .generation = queue.generation,
                    };
                } else snapshot.metadata.physical_queue;
                const physical_command = tx_owner_command.TxOwnerCommand{ .physical_fallback_reclaim = .{
                    .handle = rollback_command.handle,
                    .receipt = rollback_command.receipt,
                    .physical_queue = queue_identity,
                } };
                if (!enqueueTxOwnerWork(physical_worker, physical_command, packet_ptr)) {
                    releaseCallbackPin(self, work);
                    deferPhysicalCallback(rt, physical_idx, @ptrCast(packet_ptr));
                } else {
                    releaseCallbackPin(self, work);
                }
                return;
            }
        },
        .physical_fallback_reclaim, .finalize_ack => {},
    }
    if (command.action() == .physical_fallback_reclaim) {
        if (@import("../core/init.zig").getOrNull()) |rt| {
            const snapshot = command.handle().snapshot() catch null;
            if (snapshot) |value| {
                const buffer_id = value.metadata.buffer_identity.slot;
                const lease_id = value.metadata.lease_id;
                for (rt.shards) |*shard| {
                    if (shard.queue_runtime) |queue_runtime| {
                        queue_runtime.dropDetachedHandleByIdentity(buffer_id, lease_id);
                    }
                }
            }
        }
    }
    const won = try registry.beginPhysicalReclaim(receipt);
    if (!won) {
        releaseCallbackPin(self, work);
        return;
    }
    var resolved_sidecar: ?detached_reclaim.Resolved = null;
    if (self.detached_reclaim_directory) |directory| {
        const queue = self.queue_runtime orelse {
            try registry.resetPhysicalReclaim(receipt);
            return error.InvalidTransition;
        };
        const identity = queue.queueIdentity();
        const resolved = directory.resolveForPhysicalOwner(handle, .{
            .domain = .physical_queue,
            .slot = identity.slot,
            .generation = identity.generation,
        }) catch |err| {
            try registry.resetPhysicalReclaim(receipt);
            return err;
        };
        if (resolved.packet != packet_ptr) {
            try registry.resetPhysicalReclaim(receipt);
            return error.WitnessMismatch;
        }
        resolved_sidecar = resolved;
    }
    packet_ptr.completion_cb = null;
    if (!physical_rx_reclaim.reclaimPhysicalBuffer(packet_ptr, self.protocolEngine(), self.shard_idx)) {
        try registry.resetPhysicalReclaim(receipt);
        return error.BackendUnavailable;
    }
    if (resolved_sidecar) |resolved| {
        self.detached_reclaim_directory.?.removeAfterReclaim(resolved) catch |err| {
            // PacketBuf 已被回收；保留 sidecar
            // 作为失败关闭的关闭阻塞，而非陷阱。
            std.log.err("physical reclaim completed but sidecar removal failed queue={} err={}", .{ self.shard_idx, err });
        };
    }
    try registry.ownerActionDone(receipt);
    registry.unpinOne(command.handle(), .lease) catch |err| switch (err) {
        error.InvalidPin => {},
        else => return err,
    };
    releaseCallbackPin(self, work);
    registry.finishTerminal(receipt) catch |err| switch (err) {
        error.TerminalNotReady => {},
        else => return err,
    };
}

pub fn rerouteTerminalToPhysical(self: *AppRuntimeWorker, work: TxOwnerWork) bool {
    _ = self;
    if (work.kind != .terminal or work.action == .physical_fallback_reclaim) return false;
    const packet = work.packet orelse return false;
    const rt = @import("../core/init.zig").getOrNull() orelse return false;
    const physical_idx: usize = packet.owner_core;
    if (physical_idx >= rt.shards.len) return false;
    const physical_worker = &rt.shards[physical_idx];
    const handle = handleFromWork(work);
    const physical_queue = if (physical_worker.queue_runtime) |queue_runtime| blk: {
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
    var fallback = work;
    fallback.action = .physical_fallback_reclaim;
    fallback.physical_queue = physical_queue;
    // 移动仅值工作项时保留现有回调 pin token。
    // 获取第二个 pin 会使重试计入取决于
    // 哪个邮箱接受了改道命令。
    return requeueTxOwnerWork(physical_worker, fallback);
}

/// 仅从 QueueOwner 执行循环排空终端动作。数值
/// 属主 ID 不用于替代此分派器上下文。
pub noinline fn drainTxOwnerCommands(self: *AppRuntimeWorker, budget: usize) !usize {
    var works: [64]TxOwnerWork = undefined;
    const limit = @min(budget, works.len);
    const count = try self.tx_owner_commands.popBatch(self.worker_id, works[0..limit]);
    for (works[0..count]) |work| {
        executeTxOwnerWork(self, work) catch |err| {
            if (work.kind == .terminal) {
                // 已消失或陈旧的逻辑属主无法消费此
                // 回执。将同一 pinned 工作项移到物理
                // QueueOwner；backend 不可用的物理工作保留在其
                // 当前队列以正常重试。
                if (err != error.BackendUnavailable and rerouteTerminalToPhysical(self, work))
                    continue;
                if (requeueTxOwnerWork(self, work)) continue;

                std.log.err("TX owner command retry queue full queue={} err={}", .{ self.queue_id, err });
                releaseCallbackPin(self, work);
                if (work.packet) |packet| {
                    if (@import("../core/init.zig").getOrNull()) |rt| {
                        deferPhysicalCallback(rt, packet.owner_core, @ptrCast(packet));
                    }
                }
            } else {
                std.log.err("TX owner command execution failed queue={} err={}", .{ self.queue_id, err });
            }
        };
    }
    return count;
}

/// 排空 P7 仅值描述符。QueueOwner 校验 App 句柄，
/// 从其自身池分配物理 PacketBuf，并拥有所有后续
/// TX 完成/回收。此处不跨越任何 App 指针或逻辑租约。
pub fn drainTypedTxDescriptors(self: *AppRuntimeWorker, engine: *zlink.Engine, budget: usize) usize {
    var drained: usize = 0;
    var remaining = budget;
    const data_budget = typed_tx_fair_scheduler.dataBudget(
        self.cfg.tx_submit_budget,
        if (self.cfg.tx_submit_budget_bytes == 0) std.math.maxInt(u32) else self.cfg.tx_submit_budget_bytes,
        .{
            .control_packets = self.cfg.app_tx_control_reserved_packets,
            .control_bytes = self.cfg.app_tx_control_reserved_bytes,
            .reclaim_packets = self.cfg.app_tx_reclaim_reserved_packets,
            .reclaim_bytes = self.cfg.app_tx_reclaim_reserved_bytes,
            .lent_packets = self.cfg.app_tx_lent_reserved_packets,
            .lent_bytes = self.cfg.app_tx_lent_reserved_bytes,
        },
    );
    var remaining_bytes: u32 = data_budget.bytes;
    remaining = @min(remaining, @as(usize, data_budget.packets));
    const descriptors = self.app_tx_descriptor_scratch;
    // 先把并发 mailbox 的有界批次转移到 QueueOwner 本地 per-App 调度器。
    // 调度器只由当前 owner 线程访问，避免把 App 公平性逻辑放回生产者锁。
    while (self.app_tx_fair_scheduler.len() < self.app_tx_fair_scheduler.capacity() and
        self.app_tx_descriptor_mailbox.depth() != 0)
    {
        const free_slots = self.app_tx_fair_scheduler.capacity() - self.app_tx_fair_scheduler.len();
        const count = self.app_tx_descriptor_mailbox.popBatch(descriptors[0..@min(descriptors.len, free_slots)]);
        if (count == 0) break;
        for (descriptors[0..count]) |item| {
            if (!self.app_tx_fair_scheduler.push(item)) {
                std.log.err("typed TX fair scheduler rejected a descriptor after mailbox pop queue={}", .{self.queue_id});
                if (item.packet) |packet| {
                    if (packet.free_cb) |cb| cb(packet);
                }
                _ = self.app_tx_descriptor_drops.fetchAdd(1, .monotonic);
            }
        }
    }
    while (remaining > 0) {
        const item = self.app_tx_fair_scheduler.popLimited(remaining_bytes) orelse break;
        {
            const app_context = @import("../app/app_context.zig").getAppStackManager().getAppContextForRuntimeHandleRetained(item.app) orelse {
                _ = self.app_tx_stale_drops.fetchAdd(1, .monotonic);
                _ = self.app_tx_descriptor_drops.fetchAdd(1, .monotonic);
                remaining -= 1;
                continue;
            };
            defer app_context.releaseIngress();
            if (!app_context.is_running.load(.acquire) or
                !app_context.stack_runtime.runtimeHandle().same(item.app) or
                item.target_queue_id != self.queue_id or
                item.len > typed_tx_descriptor.MAX_PAYLOAD_BYTES)
            {
                if (item.packet) |pkt| {
                    if (pkt.free_cb) |cb| cb(pkt);
                }
                std.log.debug("[TX_DESCRIPTOR_DROP] target_qid={} self_qid={} len={} max_len={}", .{ item.target_queue_id, self.queue_id, item.len, typed_tx_descriptor.MAX_PAYLOAD_BYTES });
                _ = self.app_tx_descriptor_drops.fetchAdd(1, .monotonic);
                remaining -= 1;
                continue;
            }
            const packet: *zlink.buffer.PacketBuf = if (item.packet) |pkt| blk: {
                pkt.owner_core = @intCast(self.queue_id);
                break :blk pkt;
            } else blk: {
                const pkt = engine.pool.alloc(@intCast(self.queue_id), item.len) catch {
                    _ = self.app_tx_alloc_drops.fetchAdd(1, .monotonic);
                    _ = self.app_tx_descriptor_drops.fetchAdd(1, .monotonic);
                    remaining -= 1;
                    continue;
                };
                pkt.data_off = engine.pool.packet_headroom;
                pkt.data_len = item.len;
                pkt.l2_len = item.l2_len;
                pkt.l3_len = item.l3_len;
                pkt.l4_len = item.l4_len;
                pkt.ol_flags = item.ol_flags;
                pkt.seq = item.seq;
                @memcpy(pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len], item.data());
                break :blk pkt;
            };
            // 立项 20261106 特性一（设计 §4.1.4）：出向 Server Initial/Handshake 长头自带
            // (客户端 DCID → 服务端 SCID) 映射对。命中入口已登记的 Dc → 登记 scid→同一
            // shard，使随后客户端 Handshake（其 DCID=Ds）能命中同片，保 same-source 不变量。
            // 归属只取 hit.shard_index（§1.2：禁用 self.shard_idx，索引空间不同）。
            // 偏移由 `extractQuicLongHeaderTx` 决定：元数据全零（真机常态，App 侧不填
            // l2/l3/l4）时从帧字节定位——旧版直接用 l2+l3+l4 会使学习点永不触发
            // （实测 learn_egress=0，见该函数注释）。仅门控非 flow_hash 时启用；稳态 1-RTT
            // 全短头 ⇒ 秒回 null，零登记零时钟读。
            if (self.cfg.quic_new_conn_placement != .flow_hash) {
                if (ingress_parser.packetData(packet)) |frame| {
                    if (ingress_parser.extractQuicLongHeaderTx(
                        frame,
                        packet.l2_len,
                        packet.l3_len,
                        packet.l4_len,
                        ingress_parser.QUIC_MAX_CID_LEN,
                    )) |lh| {
                        // route_router 优先，否则回落全局 runtime（与 rx_ingress.activeIngressRouter 同源）。
                        const cid_router = if (self.route_router) |r|
                            r
                        else if (@import("../core/init.zig").getOrNull()) |rt|
                            rt.ingress_router
                        else
                            null;
                        if (cid_router) |rtr| {
                            // 逐环可定位（20261107）：learn_egress=0 的两种成因——“根本没解出
                            // 长头”与“解出了但反查 miss”——必须能用一个计数区分，否则只能猜。
                            rtr.recordCidTxLongParsed();
                            const learn_now = runtime_tx.monotonicNowNs();
                            if (rtr.lookupCidRoute(lh.dcid, learn_now)) |hit| {
                                // 出向 SCID 学习：登记 scid → 入口 placement 选中的同一 shard。
                                rtr.registerCidRoute(item.app, hit.shard_index, lh.scid, learn_now);
                                rtr.recordCidLearnEgress();
                            }
                        }
                    }
                }
            }
            if (!engine.tx.tx_ring.push(packet)) {
                if (packet.free_cb) |cb| {
                    cb(packet);
                } else {
                    engine.pool.free(packet);
                }
                _ = self.app_tx_ring_drops.fetchAdd(1, .monotonic);
                _ = self.app_tx_descriptor_drops.fetchAdd(1, .monotonic);
                remaining -= 1;
                continue;
            }
            const d = item.data();
            if (d.len >= 42) {
                std.log.debug("[TX_PKT_DUMP] dst_mac={x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2} src_mac={x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2} etype={x:0>4} sip={d}.{d}.{d}.{d} dip={d}.{d}.{d}.{d} sport={d} dport={d}", .{
                    d[0],                                  d[1],  d[2],  d[3],                                  d[4],                                  d[5],
                    d[6],                                  d[7],  d[8],  d[9],                                  d[10],                                 d[11],
                    std.mem.readInt(u16, d[12..14], .big), d[26], d[27], d[28],                                 d[29],                                 d[30],
                    d[31],                                 d[32], d[33], std.mem.readInt(u16, d[34..36], .big), std.mem.readInt(u16, d[36..38], .big),
                });
            }
            drained += 1;
            remaining_bytes -|= item.len;
            std.log.debug("[TX_CHAIN_2] qid={} drained len={} target={} l2={} l3={} l4={}", .{ self.queue_id, item.len, item.target_queue_id, item.l2_len, item.l3_len, item.l4_len });
            _ = self.app_tx_descriptor_drained.fetchAdd(1, .monotonic);
            _ = self.app_tx_descriptor_bytes.fetchAdd(item.len, .monotonic);
        }
        remaining -= 1;
    }
    return drained;
}

/// 借出 chunk completion 归还回调。packet_bufs[chunk_idx] 的
/// free_cb 被替换为本回调（owner 侧安装），TX completion 后 releaseCompletionRef
/// 1→0 触发：把 chunk 归还 App 的 SHM lend 空闲栈，并释放投递时附加的
/// producer 引用，使 App 及其 SHM pool 可以在所有在途 chunk 返回后销毁。
///
/// 回调从 TX completion 触发，没有 `TxEgress` 实例可读 `self.cfg`；因此在
/// 安装回调时快照进程静态的 AF_XDP queue 基址/数量，避免热路径直接读
/// `bootstrap.config()`。基址与数量在配置冻结后不再变化；用原子读写以消除
/// 多 worker 写入与 completion 线程读取之间的数据竞争。
var lend_queue_base = std.atomic.Value(u32).init(0);
var lend_queue_count = std.atomic.Value(u32).init(0);

fn lentReturnCallback(pkt: *zlink.buffer.PacketBuf) void {
    const app: *@import("../../ipc/uds/app.zig").App = @ptrCast(@alignCast(pkt.free_ctx));
    const chunk_idx: u32 = @truncate(pkt.lease_id);
    const generation: u32 = pkt.lease_generation;
    const queue_id: u32 = pkt.lease_queue;
    // D4.7: 物理 DMA 完成后扣减在途字节/帧并记录提交到完成延迟。
    if (@import("../core/init.zig").getOrNull()) |rt| {
        if (rt.shardForQueue(queue_id)) |worker| {
            worker.lent_tx_accounting.noteCompleted(pkt.data_len, pkt.tx_time_ns, runtime_tx.monotonicNowNs());
        }
    }
    const logical_queue = @import("../../backend/af_xdp/lend_queue.zig").logical(lend_queue_base.load(.acquire), lend_queue_count.load(.acquire), queue_id) orelse {
        app.releaseProducer();
        return;
    };
    _ = app.shm_pool.transitionChunkState(logical_queue, chunk_idx, generation, .tx_submitted, .cq_completed, 0, 0);
    finishLentReturn(app, chunk_idx, logical_queue, generation, @import("../../backend/af_xdp/main.zig").getLendArbiter(queue_id));
}

fn finishLentReturn(app: anytype, chunk_idx: u32, queue_id: u32, generation: u32, arbiter: anytype) void {
    // 最后一个生产者引用释放后，拆除可能立即
    // 销毁 App 及其 SHM 池。保持到发布完成。
    defer app.releaseProducer();
    if (chunk_idx == 0 or !app.shm_pool.lendReturnInFlightWithGen(queue_id, chunk_idx, generation)) return;

    // Phase 8 / Task 12.2: 借出块完成归还后通知 LendArbiter 推进水位
    if (arbiter) |arb| {
        arb.returnAndPublish(app.shm_pool.header);
    }
}

test "tx_egress: stale lent completion does not update arbiter" {
    const Probe = struct {
        const Self = @This();
        live: bool = true,
        published: bool = false,
        shm_pool: struct {
            header: *bool,
            fn lendReturnInFlightWithGen(_: *@This(), _: u32, _: u32, _: u32) bool {
                return false;
            }
        },
        fn releaseProducer(self: *Self) void {
            self.live = false;
        }
        fn returnAndPublish(self: *Self, _: *bool) void {
            self.published = true;
        }
    };
    var probe: Probe = undefined;
    probe = .{ .shm_pool = .{ .header = &probe.live } };
    finishLentReturn(&probe, 100, 0, 1, @as(?*Probe, &probe));
    try std.testing.expect(!probe.published);
    try std.testing.expect(!probe.live);
}

test "tx_egress: lent completion keeps producer alive through arbiter publication" {
    const Probe = struct {
        const Self = @This();
        live: bool = true,
        published: bool = false,
        shm_pool: struct {
            header: *bool,
            fn lendReturnChunkForQueue(_: *@This(), _: u32, _: u32) void {}
            fn lendReturnInFlightWithGen(_: *@This(), _: u32, _: u32, _: u32) bool {
                return true;
            }
        },
        fn releaseProducer(self: *Self) void {
            self.live = false;
        }
        fn returnAndPublish(self: *Self, live: *bool) void {
            std.debug.assert(live.*);
            self.published = true;
        }
    };
    var probe: Probe = undefined;
    probe = .{ .shm_pool = .{ .header = &probe.live } };
    finishLentReturn(&probe, 1, 0, 0, @as(?*Probe, &probe));
    try std.testing.expect(probe.published);
    try std.testing.expect(!probe.live);
}

test "tx_egress: lent return skips chunk 0 and releases producer without arbiter (B2)" {
    const Probe = struct {
        const Self = @This();
        live: bool = true,
        returned: bool = false,
        published: bool = false,
        shm_pool: struct {
            header: *bool,
            returned: *bool,
            fn lendReturnChunkForQueue(self: *@This(), _: u32, _: u32) void {
                self.returned.* = true;
            }
            fn lendReturnInFlightWithGen(self: *@This(), _: u32, _: u32, _: u32) bool {
                self.returned.* = true;
                return true;
            }
        },
        fn releaseProducer(self: *Self) void {
            self.live = false;
        }
        fn returnAndPublish(self: *Self, live: *bool) void {
            std.debug.assert(live.*);
            self.published = true;
        }
    };
    var probe: Probe = undefined;
    probe = .{ .shm_pool = .{ .header = &probe.live, .returned = &probe.returned } };
    // chunk_idx=0 为保留基址：跳过归还，但 producer 仍释放;null arbiter 不发布。
    finishLentReturn(&probe, 0, 0, 0, @as(?*Probe, null));
    try std.testing.expect(!probe.returned);
    try std.testing.expect(!probe.published);
    try std.testing.expect(!probe.live);
    // 非零 chunk + null arbiter：归还 chunk、释放 producer，但不发布水位。
    probe.live = true;
    finishLentReturn(&probe, 5, 0, 0, @as(?*Probe, null));
    try std.testing.expect(probe.returned);
    try std.testing.expect(!probe.published);
    try std.testing.expect(!probe.live);
}

test "tx_egress: late or duplicate lent completion settles chunk once without double return" {
    const zabi = @import("zlstack_abi");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/lent_dup_cq", .{tmp.sub_path});

    var pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    defer {
        pool.unlink();
        pool.close();
    }
    pool.header.lend_queue_count = 1;
    pool.header.lend_queues[0].chunk_base = 100;
    pool.header.lend_queues[0].chunk_count = 2;
    pool.lendInitStackForQueue(0);

    const tok = pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    try std.testing.expect(pool.transitionChunkState(0, tok.chunk_idx, tok.generation, .app_borrowed, .protocol_owned, 1, 1));
    try std.testing.expect(pool.transitionChunkState(0, tok.chunk_idx, tok.generation, .protocol_owned, .tx_submitted, 1, 1));

    const ArbiterProbe = struct {
        const Self = @This();
        publishes: usize = 0,
        fn returnAndPublish(self: *Self, _: *zabi.shm_pool.ShmPoolHeader) void {
            self.publishes += 1;
        }
    };
    const AppWrapper = struct {
        const Self = @This();
        shm_pool: zabi.shm_pool.ShmPool,
        releases: usize = 0,
        fn releaseProducer(self: *Self) void {
            self.releases += 1;
        }
    };

    var arb = ArbiterProbe{};
    var wrapper = AppWrapper{ .shm_pool = pool };

    // 首次完成将 tx_submitted -> cq_completed 转换并只返回一次。
    try std.testing.expect(wrapper.shm_pool.transitionChunkState(0, tok.chunk_idx, tok.generation, .tx_submitted, .cq_completed, 0, 0));
    finishLentReturn(&wrapper, tok.chunk_idx, 0, tok.generation, @as(?*ArbiterProbe, &arb));
    try std.testing.expectEqual(@as(usize, 1), arb.publishes);
    try std.testing.expectEqual(@as(usize, 1), wrapper.releases);
    try std.testing.expectEqual(@as(u32, 2), wrapper.shm_pool.header.lend_queues[0].free_count.load(.acquire));

    // 同一 (chunk_idx, generation) 的重复/迟到完成必须拒绝且不双重归还。
    try std.testing.expect(!wrapper.shm_pool.transitionChunkState(0, tok.chunk_idx, tok.generation, .tx_submitted, .cq_completed, 0, 0));
    finishLentReturn(&wrapper, tok.chunk_idx, 0, tok.generation, @as(?*ArbiterProbe, &arb));
    try std.testing.expectEqual(@as(usize, 1), arb.publishes);
    try std.testing.expectEqual(@as(usize, 2), wrapper.releases);
    try std.testing.expectEqual(@as(u32, 2), wrapper.shm_pool.header.lend_queues[0].free_count.load(.acquire));
}

fn retainLentPublishApp(apps: anytype, count: *usize, app: anytype) void {
    for (apps[0..count.*]) |existing| {
        if (existing == app) return;
    }
    if (count.* == apps.len or !app.retainProducer()) return;
    apps[count.*] = app;
    count.* += 1;
}

test "tx_egress: lent batch publication retains unique apps and rejects stopping apps" {
    const Probe = struct {
        refs: usize = 1,
        stopping: bool = false,
        fn retainProducer(self: *@This()) bool {
            if (self.stopping) return false;
            self.refs += 1;
            return true;
        }
        fn releaseProducer(self: *@This()) void {
            self.refs -= 1;
        }
    };
    var app: Probe = .{};
    var stopping: Probe = .{ .stopping = true };
    var apps: [2]*Probe = undefined;
    var count: usize = 0;
    retainLentPublishApp(apps[0..], &count, &app);
    retainLentPublishApp(apps[0..], &count, &app);
    retainLentPublishApp(apps[0..], &count, &stopping);
    try std.testing.expectEqual(@as(usize, 1), count);
    app.releaseProducer(); // Completion releases the descriptor's reference.
    try std.testing.expectEqual(@as(usize, 1), app.refs);
    for (apps[0..count]) |retained| retained.releaseProducer();
    try std.testing.expectEqual(@as(usize, 0), app.refs);
    try std.testing.expectEqual(@as(usize, 1), stopping.refs);
}

/// 排空直接 UMEM 借出 TX 项。
/// 每个 chunk 已由 AppShard worker 构建好完整帧（zlink sendExternal），此处
/// 直接提交 packet_bufs[chunk_idx] 到本 engine TX ring（is_inside 零拷贝），
/// 并安装归还回调。TX ring 满或几何校验失败时归还 chunk 并释放引用
/// （数据未上送；TCP 丢帧由 sendExternal 的 rtx 镜像重传覆盖）。
pub noinline fn drainLentTx(self: *AppRuntimeWorker, engine: *zlink.Engine, budget: usize) usize {
    const af_xdp = @import("../../backend/af_xdp/main.zig");
    const queue_id = self.queue_id;
    const cfg = self.cfg;
    const logical_queue = @import("../../backend/af_xdp/lend_queue.zig").logical(cfg.af_xdp_queue, cfg.af_xdp_queue_count, queue_id) orelse return 0;
    // 为完成回调快照进程静态队列映射。
    lend_queue_base.store(cfg.af_xdp_queue, .release);
    lend_queue_count.store(cfg.af_xdp_queue_count, .release);
    const bufs = af_xdp.getPacketBufs(queue_id) orelse return 0;
    const base = af_xdp.getLendChunkBase(queue_id);
    const count = af_xdp.getLendChunkCount(queue_id);
    if (count == 0) return 0;
    var drained: usize = 0;
    var items: [512]lent_tx_mod.LentTxItem = undefined;
    var apps: [16]*@import("../../ipc/uds/app.zig").App = undefined;
    var app_count: usize = 0;
    defer for (apps[0..app_count]) |app| app.releaseProducer();
    while (drained < budget) {
        const n = self.app_lent_mailbox.popBatch(items[0..@min(items.len, budget - drained)]);
        if (n == 0) break;
        for (items[0..n]) |item| {
            const app = item.app orelse continue;
            retainLentPublishApp(apps[0..], &app_count, app);
            if (item.logical_queue != logical_queue) {
                app.recordUnreclaimedLent(1);
                app.releaseProducer();
                _ = self.app_lent_invalid_drops.fetchAdd(1, .monotonic);
                continue;
            }
            if (item.chunk_idx < base or item.chunk_idx >= base + count or item.chunk_idx >= bufs.len) {
                _ = app.shm_pool.transitionChunkState(logical_queue, item.chunk_idx, item.generation, .protocol_owned, .cq_completed, item.app_id, @truncate(item.app_generation));
                _ = app.shm_pool.lendReturnInFlightWithGen(logical_queue, item.chunk_idx, item.generation);
                app.releaseProducer();
                _ = self.app_lent_invalid_drops.fetchAdd(1, .monotonic);
                continue;
            }
            const pb = &bufs[item.chunk_idx];
            pb.data_off = 0;
            pb.data_len = item.frame_len;
            pb.l2_len = item.l2_len;
            pb.l3_len = item.l3_len;
            pb.l4_len = item.l4_len;
            pb.ol_flags = item.ol_flags;
            pb.refcnt = 1;
            pb.lease_generation = item.generation;
            pb.lease_id = item.chunk_idx;
            pb.lease_queue = @intCast(queue_id);
            if (!af_xdp.installLentReturnCallback(queue_id, item.chunk_idx, lentReturnCallback, @ptrCast(app))) {
                pb.refcnt = 0;
                _ = app.shm_pool.transitionChunkState(logical_queue, item.chunk_idx, item.generation, .protocol_owned, .cq_completed, item.app_id, @truncate(item.app_generation));
                _ = app.shm_pool.lendReturnInFlightWithGen(logical_queue, item.chunk_idx, item.generation);
                app.releaseProducer();
                _ = self.app_lent_invalid_drops.fetchAdd(1, .monotonic);
                continue;
            }
            pb.tx_time_ns = runtime_tx.monotonicNowNs();
            if (!engine.tx.tx_ring.push(pb)) {
                pb.refcnt = 0;
                pb.free_cb = null;
                pb.free_ctx = null;
                _ = app.shm_pool.transitionChunkState(logical_queue, item.chunk_idx, item.generation, .protocol_owned, .cq_completed, item.app_id, @truncate(item.app_generation));
                _ = app.shm_pool.lendReturnInFlightWithGen(logical_queue, item.chunk_idx, item.generation);
                app.releaseProducer();
                _ = self.app_lent_ring_drops.fetchAdd(1, .monotonic);
                continue;
            }
            _ = app.shm_pool.transitionChunkState(logical_queue, item.chunk_idx, item.generation, .protocol_owned, .tx_submitted, item.app_id, @truncate(item.app_generation));
            self.lent_tx_accounting.noteSubmitted(pb.data_len);
            drained += 1;
            _ = self.app_lent_drained.fetchAdd(1, .monotonic);
            _ = self.app_lent_bytes.fetchAdd(pb.data_len, .monotonic);
        }
    }
    if (drained > 0) {
        if (af_xdp.getLendArbiter(queue_id)) |arb| {
            var headers: [16]*@import("zlstack_abi").shm_pool.ShmPoolHeader = undefined;
            for (apps[0..app_count], 0..) |app, i| headers[i] = app.shm_pool.header;
            arb.acquireAndPublish(@intCast(drained), headers[0..app_count]);
        }
    }
    return drained;
}

pub fn refreshTxBindingCapability(self: *AppRuntimeWorker) void {
    const capability = if (self.queue_runtime) |queue_runtime|
        queue_runtime.bindingCapability()
    else
        null;
    self.tx_agg_queue.setBindingCapability(capability);
    self.tx_owner_commands.setBindingCapability(capability);
}

/// 回收已排入重试数组但从未被
/// backend 接受的 engine 包。这些包尚无 backend 完成
/// 声明，因此归还缓冲前清除完成回调；
/// 否则关闭会把未发送包变成假完成。
pub fn purgePendingEngineTx(self: *AppRuntimeWorker) usize {
    const count = self.pending_tx_count;
    if (count == 0) return 0;
    const engine = self.protocolEngine();
    for (self.pending_tx[0..count]) |packet| {
        packet.completion_cb = null;
        if (packet.free_cb) |free_cb| {
            packet.free_cb = null;
            free_cb(packet);
        } else if (engine) |owner_engine| {
            owner_engine.pool.free(packet);
        } else {
            rate_limit_log.warn("pending TX packet has no physical pool queue={}", .{self.queue_id});
        }
    }
    self.pending_tx_count = 0;
    return count;
}

pub fn pendingEngineTxCount(self: *const AppRuntimeWorker) usize {
    return self.pending_tx_count;
}

/// 当邮箱准入或 backend 发送暂时不可用时，保留
/// typed TX envelope。这保留包、租约与绑定
/// 纪元，供后续 QueueOwner 重试。
pub fn retainPendingTxEnvelope(self: *AppRuntimeWorker, envelope: *const tx_envelope.TxEnvelope) bool {
    self.pending_tx_envelope_lock.lock();
    defer self.pending_tx_envelope_lock.unlock();
    if (self.pending_tx_envelope_count == self.pending_tx_envelopes.len) return false;
    const tail = (self.pending_tx_envelope_head + self.pending_tx_envelope_count) % self.pending_tx_envelopes.len;
    self.pending_tx_envelopes[tail] = envelope.*;
    self.pending_tx_envelope_count += 1;
    self.pending_tx_envelope_hint.store(self.pending_tx_envelope_count, .release);
    self.runtime_context.exec_hot.pending_tx_retry.store(true, .release);
    return true;
}

/// 环形 FIFO 出队：只推进头指针，不再 memmove 剩余元素（O(1)）。
fn dropPendingTxEnvelopeHead(self: *AppRuntimeWorker) void {
    std.debug.assert(self.pending_tx_envelope_count > 0);
    self.pending_tx_envelope_count -= 1;
    if (self.pending_tx_envelope_count == 0) {
        self.pending_tx_envelope_head = 0;
    } else {
        self.pending_tx_envelope_head = (self.pending_tx_envelope_head + 1) % self.pending_tx_envelopes.len;
    }
    self.pending_tx_envelope_hint.store(self.pending_tx_envelope_count, .release);
}

pub fn pendingTxEnvelopeHint(self: *const AppRuntimeWorker) usize {
    return self.pending_tx_envelope_hint.load(.acquire);
}

/// 通过同一能力感知的目标邮箱重试保留的
/// envelope。邮箱满则保持 FIFO 不变，供下次属主
/// 迭代。
pub fn retryPendingTxEnvelopes(self: *AppRuntimeWorker) void {
    self.pending_tx_envelope_lock.lock();
    defer self.pending_tx_envelope_lock.unlock();
    while (self.pending_tx_envelope_count != 0) {
        const envelope = &self.pending_tx_envelopes[self.pending_tx_envelope_head];
        var submit_ready = true;
        if (envelope.detachedHandle()) |handle| {
            const snapshot = handle.snapshot() catch null;
            submit_ready = if (snapshot) |value|
                switch (value.phase) {
                    .PENDING, .ADOPTED => value.terminal_kind == .none,
                    else => false,
                }
            else
                false;
        }
        if (!submit_ready) {
            dropPendingTxEnvelopeHead(self);
            if (@import("../core/init.zig").getOrNull()) |runtime| {
                runtime.purgePendingTxEnvelope(envelope);
            } else {
                rate_limit_log.warn("AppRuntimeWorker detached TX retry has no global reclaim runtime queue={}", .{self.queue_id});
            }
            continue;
        }
        const submit_result = self.runtime_context.submitTxChecked(self.worker_id, envelope);
        if (submit_result) |_| {
            dropPendingTxEnvelopeHead(self);
            continue;
        } else |err| switch (err) {
            error.QueueFull => break,
            error.StaleBinding, error.TxLaneUnavailable => {
                dropPendingTxEnvelopeHead(self);
                if (@import("../core/init.zig").getOrNull()) |runtime| {
                    runtime.purgePendingTxEnvelope(envelope);
                } else {
                    rate_limit_log.warn("AppRuntimeWorker stale TX envelope has no global reclaim runtime queue={}", .{self.queue_id});
                }
                continue;
            },
        }
    }
}

/// 为终端关闭处理移除一个保留 envelope。调用方
/// 在此互斥锁之外执行物理 QueueOwner 回收。
pub fn popPendingTxEnvelope(self: *AppRuntimeWorker) ?tx_envelope.TxEnvelope {
    self.pending_tx_envelope_lock.lock();
    defer self.pending_tx_envelope_lock.unlock();
    if (self.pending_tx_envelope_count == 0) return null;
    const envelope = self.pending_tx_envelopes[self.pending_tx_envelope_head];
    dropPendingTxEnvelopeHead(self);
    return envelope;
}

pub fn flushEngineTx(self: *AppRuntimeWorker, engine: *zlink.Engine, backend: *const @import("../../backend/trait.zig").BackendOps) !usize {
    const cfg = self.cfg_hot;
    const tx_batch_target: u32 = 64;
    const tx_force_flush_stride: u32 = 1;
    var total_sent: usize = 0;
    var budget: usize = cfg.tx_submit_budget;
    const poll_interval: u32 = @max(@as(u32, 1), cfg.tx_flush_poll_interval);
    self.stats_sample_tick +%= 1;
    const do_sample = self.stats_sample_tick % 64 == 0;

    // 在从 engine ring 排空任何新内容前，重试上次部分发送遗留的
    // 待处理 TX 包。否则瞬时 AF_XDP
    // TX ring 阻塞会悄悄丢包（→ TCP 重传 → 14 s P99）。
    if (self.pending_tx_count > 0) {
        budget -|= self.pending_tx_count;
        const pending = self.pending_tx[0..self.pending_tx_count];
        const sent = try sendTxBatch(self, engine, backend, pending, do_sample);
        total_sent += sent;
        if (sent < pending.len) {
            // 仍然拥塞：压缩剩余待处理项供下次调用
            const remain = pending[sent..];
            std.mem.copyForwards(*zlink.buffer.PacketBuf, self.pending_tx[0..remain.len], remain);
            self.pending_tx_count = remain.len;
            return total_sent;
        }
        self.pending_tx_count = 0;
        if (budget == 0 or engine.tx.tx_ring.depth() == 0) return total_sent;
    }

    while (budget > 0) {
        self.tx_flush_poll_tick +%= 1;
        const tx_depth = engine.tx.tx_ring.depth();
        if (tx_depth == 0) {
            if (do_sample) self.shard_stage_stats.tx_flush_empty_breaks += 1;
            break;
        }
        if (poll_interval == 1 or (self.tx_flush_poll_tick % poll_interval) == 1) {
            const tx_poll_t0 = if (do_sample) runtime_tx.monotonicNowNs() else 0;
            _ = backend.poll(0) catch {
                swallowed.note(.runtime_best_effort);
            };
            if (do_sample) {
                const tx_poll_ns: u64 = runtime_tx.monotonicNowNs() - tx_poll_t0;
                self.shard_stage_stats.tx_flush_poll_calls += 1;
                self.shard_stage_stats.tx_flush_poll_ns += tx_poll_ns;
            }
        }
        if (!builtin.is_test and tx_depth < tx_batch_target and (self.tx_flush_poll_tick % tx_force_flush_stride) != 0) {
            break;
        }
        var drained: usize = 0;
        while (drained < @min(budget, config.GLOBAL_BATCH_SIZE)) {
            const batch_limit = @min(@min(budget, config.GLOBAL_BATCH_SIZE) - drained, config.GLOBAL_BATCH_SIZE);
            const tx_engine_t0 = if (do_sample) runtime_tx.monotonicNowNs() else 0;
            const n = engine.flushTx(self.tx_packets[drained .. drained + batch_limit]);
            if (do_sample) {
                const tx_engine_ns: u64 = runtime_tx.monotonicNowNs() - tx_engine_t0;
                self.shard_stage_stats.tx_flush_engine_ns += tx_engine_ns;
            }
            if (n == 0) {
                if (drained == 0 and do_sample) self.shard_stage_stats.tx_flush_empty_breaks += 1;
                break;
            }
            if (do_sample) self.shard_stage_stats.tx_flush_iterations += 1;
            drained += n;
            trace.emit(.tx_push, 0, @intCast(n));
            if (drained >= tx_batch_target) break;
            if (engine.tx.tx_ring.depth() == 0) break;
        }
        if (drained == 0) break;
        pipeline.incTxEnqueue(@intCast(drained));

        const sent = try sendTxBatch(self, engine, backend, self.tx_packets[0..drained], do_sample);
        if (sent > 0) total_sent += sent;
        budget -|= sent;

        if (sent < drained) {
            // Backend TX ring 拥塞。保存未发送包供下次
            // flushEngineTx 调用，而非释放（丢弃）它们。
            const unsent = self.tx_packets[sent..drained];
            @memcpy(self.pending_tx[0..unsent.len], unsent);
            self.pending_tx_count = unsent.len;
            if (do_sample) self.shard_stage_stats.tx_backend_send_partial += 1;
            break;
        }
    }
    if (budget == 0) {
        self.shard_stage_stats.tx_budget_yields += 1;
    }
    if (total_sent > 0 or self.pending_tx_count > 0) {
        if (backend.flushTxKick) |kick| kick();
    }
    return total_sent;
}

/// 将一批 TX 包发送到 backend 并释放成功发送的
/// 包。返回 backend 接受的包数。
pub fn sendTxBatch(self: *AppRuntimeWorker, engine: *zlink.Engine, backend: *const @import("../../backend/trait.zig").BackendOps, packets: []const *zlink.buffer.PacketBuf, do_sample: bool) !usize {
    const tx_send_t0 = if (do_sample) runtime_tx.monotonicNowNs() else 0;
    // B3 只读能力检查：标注 TX 退化原因，不重路由 sendBatchPkt 权威分支。
    // 生产 AF_XDP 指针批量接线→reason=none→计数 inert；能力不足保持复制/错误路径。
    const caps = backend_select.capabilitiesOf(backend.*);
    const decision = backend_select.evaluateTxCapability(caps, backend.sendBatchPkt != null);
    if (decision.reason != .none) execution_paths.recordTxCapabilityDegraded();
    var sent_count: usize = 0;
    var had_free_cb: [config.GLOBAL_BATCH_SIZE]bool = undefined;
    if (backend.sendBatchPkt) |send_pkt| {
        for (packets, 0..) |p, i| {
            self.tx_raw[i] = @ptrCast(p);
            // AF_XDP 拷贝/零拷贝 backend 可能在 sendBatchPkt 内
            // 同步调用 free/完成回调。在进入 backend 前
            // 捕获归属位；绝不在其返回后检查
            // 可能已释放的 PacketBuf。
            had_free_cb[i] = p.free_cb != null;
        }
        sent_count = @min(try send_pkt(self.tx_raw[0..packets.len]), packets.len);
        if (do_sample) self.shard_stage_stats.tx_backend_send_calls += 1;
        // sendBatchPkt 拥有已接受前缀。COPY 与 ZEROCOPY 模式下
        // 驻留 UMEM 的包在完成环前保持 in-flight；
        // 外部缓冲按 backend 回调
        // 契约释放。worker 不得在此检查回调拥有的条目。
    } else {
        for (0..packets.len) |i| {
            self.tx_slices[i] = packets[i].buf_addr[packets[i].data_off .. packets[i].data_off + packets[i].data_len];
        }
        sent_count = backend.sendBatch(self.tx_slices[0..packets.len]) catch 0;
        if (do_sample) self.shard_stage_stats.tx_backend_send_calls += 1;
    }
    trace.emit(.tx_send, 0, @intCast(sent_count));
    if (sent_count > 0) {
        if (self.queue_runtime) |queue_runtime| {
            queue_runtime.noteTx(self.worker_id) catch |err| {
                // Backend 接受已转移归属。
                // 诊断记账失败不能传播给会将该
                // 已接受前缀视为未发送的调用方。
                std.log.err("TX owner assertion failed after acceptance queue={} worker={}: {}", .{ self.queue_id, self.worker_id, err });
            };
        }
    }
    if (do_sample) {
        const tx_send_ns: u64 = runtime_tx.monotonicNowNs() - tx_send_t0;
        self.shard_stage_stats.tx_backend_send_ns += tx_send_ns;
        self.shard_stage_stats.tx_backend_send_pkts += @intCast(sent_count);
    }
    // 释放已发送包：
    // sendBatch 路径：backend 已拷贝字节，因此此 worker 释放
    // 每个已接受原件。
    // sendBatchPkt 路径：带回调的已接受条目属于
    // backend/完成环；只有预捕获的无回调池包
    // 仍归 worker 所有。
    if (backend.sendBatchPkt == null) {
        for (0..sent_count) |i| {
            packets[i].completion_cb = null;
            if (packets[i].free_cb) |cb| {
                cb(packets[i]);
            } else {
                engine.pool.free(packets[i]);
            }
        }
    } else {
        for (0..sent_count) |i| {
            // 回调拥有的前缀可能已同步释放
            // PacketBuf。只有预捕获的无回调
            // 条目仍归此 worker 所有。
            if (!had_free_cb[i]) {
                packets[i].completion_cb = null;
                engine.pool.free(packets[i]);
            }
        }
    }
    return sent_count;
}

pub fn deferPhysicalCallback(rt: anytype, physical_owner_idx: usize, buf: *zlink.buffer.Buffer) void {
    if (physical_owner_idx >= rt.shards.len) return;
    const worker = &rt.shards[physical_owner_idx];
    // 经由属主的溢出感知移交路由。此前无界
    // 自旋在推入线程即队列自身消费者时会死锁
    // （QueueOwner 从内联 free 回调重入 pending_frees）。
    worker.deferPendingFree(@ptrCast(buf));
}

pub fn terminalizeDetachedPhysicalFallback(
    rt: anytype,
    registry: *detached_tx_ledger.DetachedTxLedger,
    handle: detached_tx_ledger.DetachedTxHandle,
    buf: *zlink.buffer.Buffer,
    physical_owner_idx: usize,
) void {
    if (physical_owner_idx >= rt.shards.len) return;
    const physical_worker = &rt.shards[physical_owner_idx];
    const snapshot = handle.snapshot() catch return;
    const receipt = registry.claimPhysicalFallback(handle) catch |err| {
        if (err != error.InvalidTransition and err != error.TerminalAlreadyClaimed) {
            std.log.err(
                "crossCoreFreeCallback: physical detached fallback claim failed queue={} buffer={} err={}",
                .{ physical_owner_idx, @as(u32, @truncate(@intFromPtr(buf))), err },
            );
        }
        return;
    };
    const physical_queue = if (physical_worker.queue_runtime) |queue_runtime| blk: {
        const queue = queue_runtime.queueIdentity();
        break :blk detached_tx_ledger.ObjectIdentity{
            .domain = .physical_queue,
            .slot = queue.slot,
            .generation = queue.generation,
        };
    } else snapshot.metadata.physical_queue;
    const command = tx_owner_command.TxOwnerCommand{ .physical_fallback_reclaim = .{
        .handle = handle,
        .receipt = receipt,
        .physical_queue = physical_queue,
    } };
    if (!enqueueTxOwnerWork(physical_worker, command, @ptrCast(buf))) {
        std.log.err(
            "crossCoreFreeCallback: physical detached fallback owner queue full queue={} buffer={}",
            .{ physical_owner_idx, @as(u32, @truncate(@intFromPtr(buf))) },
        );
        deferPhysicalCallback(rt, physical_owner_idx, buf);
    }
}
