//! 跨核分离（detached）终态回调的归属与回收逻辑。
const std = @import("std");
const zlink = @import("zlink");
const tx_egress = @import("../datapath/tx_egress.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const tx_owner_command = @import("../datapath/tx_owner_command.zig");
const queue_runtime_mod = @import("app_io_lane.zig");
const physical_rx_reclaim = @import("../datapath/physical_rx_reclaim.zig");

const freePhysicalBuffer = physical_rx_reclaim.freePhysicalBuffer;

pub fn detachedBindingCapability(capability: @import("../core/binding_snapshot.zig").BindingCapability) detached_tx_ledger.BindingCapability {
    return tx_egress.detachedBindingCapability(capability);
}

pub fn deferPhysicalCallback(rt: anytype, physical_owner_idx: usize, buf: *zlink.buffer.Buffer) void {
    tx_egress.deferPhysicalCallback(rt, physical_owner_idx, buf);
}

pub fn terminalizeDetachedPhysicalFallback(
    rt: anytype,
    registry: *detached_tx_ledger.DetachedTxLedger,
    handle: detached_tx_ledger.DetachedTxHandle,
    buf: *zlink.buffer.Buffer,
    physical_owner_idx: usize,
) void {
    tx_egress.terminalizeDetachedPhysicalFallback(rt, registry, handle, buf, physical_owner_idx);
}

pub fn claimDetachedCompletion(
    registry: *detached_tx_ledger.DetachedTxLedger,
    handle: detached_tx_ledger.DetachedTxHandle,
) detached_tx_ledger.LedgerError!detached_tx_ledger.TerminalReceipt {
    const snapshot = try handle.snapshot();
    if (snapshot.terminal_kind != .none) return registry.terminalReceipt(handle);
    var witness = try registry.witness(handle);
    switch (snapshot.phase) {
        .ADOPTED => try witness.inFlight(),
        .IN_FLIGHT, .COMPLETING => {},
        else => return error.InvalidTransition,
    }
    if (snapshot.phase != .COMPLETING) try witness.completing();
    return registry.claimTerminal(handle, .completion, snapshot.metadata.lease_id);
}

pub fn findDetachedHandleForPhysicalCallback(
    registry: ?*detached_tx_ledger.DetachedTxLedger,
    packet_ticket: u64,
    buffer_generation: u32,
    lease_id: u64,
    physical_owner_core: u16,
    physical_owner_idx: usize,
) detached_tx_ledger.LedgerError!?detached_tx_ledger.DetachedTxHandle {
    const ledger = registry orelse return null;
    return ledger.findByPacketWitnessForPhysicalOwner(
        packet_ticket,
        buffer_generation,
        lease_id,
        physical_owner_core,
    ) catch |err| {
        std.log.err(
            "crossCoreFreeCallback: detached witness lookup failed queue={} ticket={} err={}",
            .{ physical_owner_idx, packet_ticket, err },
        );
        return err;
    };
}

pub fn enqueuePendingDetachedTerminal(
    rt: anytype,
    handle: detached_tx_ledger.DetachedTxHandle,
    packet: *zlink.buffer.PacketBuf,
    physical_owner_idx: usize,
) bool {
    const registry = rt.detached_tx_registry orelse return false;
    const receipt = registry.pendingTerminalReceipt(handle) catch return false;
    if (physical_owner_idx >= rt.shards.len) return false;
    const worker = &rt.shards[physical_owner_idx];
    const queue_runtime = worker.queue_runtime orelse return false;
    switch (receipt.kind) {
        .completion => {
            const capability = queue_runtime.bindingCapability() orelse
                return enqueuePhysicalFallbackForReceipt(rt, handle, receipt, packet, physical_owner_idx);
            const command = tx_owner_command.TxOwnerCommand{ .complete = .{
                .handle = handle,
                .receipt = receipt,
                .owner = detachedBindingCapability(capability),
            } };
            return worker.enqueueTxOwnerWork(command, packet);
        },
        .abort => {
            const capability = queue_runtime.bindingCapability() orelse {
                terminalizeDetachedPhysicalFallback(rt, registry, handle, @ptrCast(packet), physical_owner_idx);
                return true;
            };
            const command = tx_owner_command.TxOwnerCommand{ .target_abort = .{
                .handle = handle,
                .receipt = receipt,
                .target = detachedBindingCapability(capability),
            } };
            return worker.enqueueTxOwnerWork(command, packet);
        },
        .rollback => {
            return enqueuePhysicalFallbackForReceipt(rt, handle, receipt, packet, physical_owner_idx);
        },
        .none => return false,
    }
}

pub fn abortDetachedAndEnqueuePhysicalFallback(
    rt: anytype,
    target: *queue_runtime_mod.AppIoLane,
    handle: detached_tx_ledger.DetachedTxHandle,
    packet: *zlink.buffer.PacketBuf,
    physical_owner_idx: usize,
) bool {
    const receipt = target.abortDetachedRecord(target.ownerId(), handle) catch |err| {
        std.log.err(
            "crossCoreFreeCallback: detached abort failed queue={} buffer={} err={}",
            .{ physical_owner_idx, @as(u32, @truncate(@intFromPtr(packet))), err },
        );
        return false;
    };
    if (!enqueuePhysicalFallbackForReceipt(rt, handle, receipt, packet, physical_owner_idx)) {
        std.log.err(
            "crossCoreFreeCallback: physical fallback enqueue failed queue={} buffer={}",
            .{ physical_owner_idx, @as(u32, @truncate(@intFromPtr(packet))) },
        );
        return false;
    }
    return true;
}

pub fn enqueuePhysicalFallbackForReceipt(
    rt: anytype,
    handle: detached_tx_ledger.DetachedTxHandle,
    receipt: detached_tx_ledger.TerminalReceipt,
    packet: *zlink.buffer.PacketBuf,
    physical_owner_idx: usize,
) bool {
    if (physical_owner_idx >= rt.shards.len) return false;
    const worker = &rt.shards[physical_owner_idx];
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
pub fn crossCoreFreeCallback(buf: *zlink.buffer.Buffer) void {
    const rt = @import("../core/init.zig").get();
    const logical_owner_idx: usize = buf.lease_queue;
    const physical_owner_idx: usize = buf.owner_core;
    const buffer_id = @as(u32, @truncate(@intFromPtr(buf)));
    const physical_engine = if (buf.free_ctx) |ctx|
        @as(*zlink.Engine, @ptrCast(@alignCast(ctx)))
    else if (physical_owner_idx < rt.shards.len)
        rt.shards[physical_owner_idx].protocolEngine()
    else
        null;

    // 在触碰逻辑 owner 之前先解析不可变的包见证。
    // 若该 owner 已消失，物理回调仍可在不解引用
    // 旧 AppIoLane 或 AppRuntime 的情况下
    // 将注册表记录终态化。
    var detached_handle: ?detached_tx_ledger.DetachedTxHandle = null;
    if (rt.detached_reclaim_directory) |directory| {
        detached_handle = directory.findByPacketWitness(
            @ptrCast(buf),
            buf.lease_generation,
            buf.lease_id,
            buf.owner_core,
        ) catch |err| {
            std.log.err("crossCoreFreeCallback: reclaim directory witness lookup failed queue={} err={}", .{ physical_owner_idx, err });
            return;
        };
        // 目录支撑的 runtime 在源权威转移前已预留 sidecar。
        // 缺失 sidecar 意味着损坏或陈旧回调；
        // fail closed，而不是创建一个可能复制
        // detached 权威的新源 detach。
        if (detached_handle == null) {
            // 每个普通 RX 缓冲区在分配时都安装了其队列本地 reclaim 回调。
            // 因此到达此分支意味着 detached 回调丢失了其已认证 sidecar；
            // 绝不伪造账本记录
            // 或释放未知包。
            std.log.err(
                "crossCoreFreeCallback: no reclaim sidecar for physical callback queue={} generation={} lease={}",
                .{ physical_owner_idx, buf.lease_generation, buf.lease_id },
            );
            return;
        }
    }

    // 仅兼容的 runtime 没有 sidecar 目录。其旧式注册表见证查找
    // 无法从 PacketBuf 指针推导 reclaim ticket，
    // 因此不要把指针低 32 位当作逻辑 ID。
    if (rt.detached_reclaim_directory == null and rt.detached_tx_registry != null) return;

    // 已存在的 detached 记录具有权威性。
    // 它可能代表重放/迟到回调，或已放弃该 lease 的源 lane；
    // 绝不对同一源槽位二次 detach。
    if (detached_handle) |handle| {
        const snapshot = handle.snapshot() catch return;
        switch (snapshot.phase) {
            .ADOPTED, .IN_FLIGHT, .COMPLETING => {
                if (physical_owner_idx >= rt.shards.len) return;
                const target_runtime = rt.shards[physical_owner_idx].queue_runtime orelse {
                    terminalizeDetachedPhysicalFallback(
                        rt,
                        rt.detached_tx_registry orelse return,
                        handle,
                        buf,
                        physical_owner_idx,
                    );
                    return;
                };
                const target_binding = target_runtime.bindingCapability() orelse {
                    terminalizeDetachedPhysicalFallback(
                        rt,
                        rt.detached_tx_registry orelse return,
                        handle,
                        buf,
                        physical_owner_idx,
                    );
                    return;
                };
                const registry = rt.detached_tx_registry orelse return;
                const receipt = claimDetachedCompletion(registry, handle) catch |err| {
                    std.log.err(
                        "crossCoreFreeCallback: detached completion claim failed queue={} buffer={} err={}",
                        .{ physical_owner_idx, buffer_id, err },
                    );
                    return;
                };
                const command = tx_owner_command.TxOwnerCommand{ .complete = .{
                    .handle = handle,
                    .receipt = receipt,
                    .owner = detachedBindingCapability(target_binding),
                } };
                if (!rt.shards[physical_owner_idx].enqueueTxOwnerWork(command, @ptrCast(buf))) {
                    std.log.err(
                        "crossCoreFreeCallback: detached completion owner queue full queue={} buffer={}",
                        .{ physical_owner_idx, buffer_id },
                    );
                    deferPhysicalCallback(rt, physical_owner_idx, buf);
                }
            },
            .DONE, .ABORTED, .ORPHANED => {
                // 终态胜者可能在 owner mailbox 填满前刚被认领。
                // 重建持久化 receipt 并重试同一 owner 动作；
                // 迟到回调绝不能选择相竞争的
                // 终态路径。
                if (snapshot.owner_action_pending and
                    !enqueuePendingDetachedTerminal(rt, handle, @ptrCast(buf), physical_owner_idx))
                    deferPhysicalCallback(rt, physical_owner_idx, buf);
            },
            .RESERVED, .DETACHING, .PENDING, .ADOPTING, .ABORTING => {
                terminalizeDetachedPhysicalFallback(
                    rt,
                    rt.detached_tx_registry orelse return,
                    handle,
                    buf,
                    physical_owner_idx,
                );
            },
        }
        return;
    }

    // 在此终态回调中包元数据具有权威性。
    // 特别是 offset/length 描述的是存活载荷，而不是
    // 旧回调所用的清零兼容 descriptor。
    const source_item = @import("../../dispatch/descriptor_dispatch.zig").PacketDescriptor{
        .queue_id = @intCast(logical_owner_idx),
        .buffer_id = buffer_id,
        .offset = buf.data_off,
        .length = buf.data_len,
        .flow_hash = buf.seq,
        .timestamp_ns = 0,
        .generation = buf.lease_generation,
        .lease_id = buf.lease_id,
    };

    if (logical_owner_idx >= rt.shards.len) {
        std.log.err("crossCoreFreeCallback: invalid logical owner queue={} buffer={} and no detached witness", .{ logical_owner_idx, buffer_id });
        return;
    }
    const source_runtime = rt.shards[logical_owner_idx].queue_runtime orelse {
        std.log.err("crossCoreFreeCallback: logical owner queue={} has no AppIoLane and no detached witness buffer={}", .{ logical_owner_idx, buffer_id });
        return;
    };

    // 若物理与逻辑 owner 已经匹配，完成仍经由 AppIoLane 状态机
    // 路由，使共享 token 在 pool 回收前
    // 恰好被认领一次。
    if (logical_owner_idx == physical_owner_idx) {
        if (rt.detached_tx_registry != null) {
            if (!rt.shards[logical_owner_idx].enqueueSourceComplete(@ptrCast(buf))) {
                std.log.err("crossCoreFreeCallback: same-queue completion owner queue full queue={} buffer={}", .{ logical_owner_idx, buffer_id });
            }
            return;
        }
        source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |err| {
            if (err != error.UnknownBuffer) {
                std.log.err("crossCoreFreeCallback: same-queue completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, err });
            }
        };
        freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
        return;
    }

    const target_runtime = if (physical_owner_idx < rt.shards.len)
        rt.shards[physical_owner_idx].queue_runtime
    else
        null;
    if (target_runtime == null) {
        if (rt.detached_tx_registry != null) {
            std.log.err("crossCoreFreeCallback: physical target queue={} unavailable for typed TX buffer={}", .{ physical_owner_idx, buffer_id });
            return;
        }
        // 没有可收养的目标账本。当前逻辑 owner 仍然权威，
        // 因此直接完成它，而不是把 lease detach 到
        // 虚无。
        std.log.err("crossCoreFreeCallback: physical target queue={} unavailable for buffer={}", .{ physical_owner_idx, buffer_id });
        source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |err| {
            if (err != error.UnknownBuffer) {
                std.log.err("crossCoreFreeCallback: source fallback completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, err });
            }
        };
        freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
        return;
    }

    const target = target_runtime.?;
    if (rt.detached_tx_registry != null) {
        const target_queue = target.queueIdentity();
        const detached_queue: detached_tx_ledger.ObjectIdentity = .{
            .domain = .physical_queue,
            .slot = target_queue.slot,
            .generation = target_queue.generation,
        };
        if (!rt.shards[logical_owner_idx].enqueueSourceDetach(source_item, detached_queue, @ptrCast(buf))) {
            std.log.err("crossCoreFreeCallback: source detach owner queue full source_queue={} buffer={}", .{ logical_owner_idx, buffer_id });
            deferPhysicalCallback(rt, physical_owner_idx, buf);
        }
        return;
    }
    // 先 detach，保留源 lease 副本用于回滚。
    // 目标 AppRuntimeIo 身份是显式的，因为先前的 handoff 可能已改变
    // 逻辑 owner 而未改变物理 pool。
    var envelope = source_runtime.detachTxEnvelopeForPhysicalQueue(
        source_runtime.ownerId(),
        source_item,
        buf,
        target.queueIdentity(),
    ) catch |err| {
        std.log.err("crossCoreFreeCallback: typed source detach failed source_queue={} target_queue={} buffer={} err={}", .{ logical_owner_idx, physical_owner_idx, buffer_id, err });
        if (rt.detached_tx_registry != null) {
            // typed detach 失败并非兼容完成。
            // 把物理 reclaim 留给 owner/恢复路径；
            // 绝不要从失败的转移重建源权威。
            return;
        }
        if (err == error.DetachRollbackFailed) {
            // 源回滚未能证明所有权已恢复。保持活跃包为
            // 回调驱动并 fail closed。
            deferPhysicalCallback(rt, physical_owner_idx, buf);
            return;
        }
        source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |completion_err| {
            if (completion_err != error.UnknownBuffer) {
                std.log.err("crossCoreFreeCallback: source detach fallback completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, completion_err });
            }
        };
        freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
        return;
    };
    // 仅为 null 注册表路径保留兼容投影；
    // 注册表支撑的清理使用下方稳定的 detached 句柄。
    const detached_lease = envelope.lease;
    const detached_item = envelope.descriptor;
    // 目标物理绑定（而非源逻辑 lane）拥有此跨核完成 handoff 的
    // TX 能力。
    if (target.bindingSnapshot()) |snapshot| {
        envelope.attachBinding(snapshot) catch |err| {
            std.log.err("crossCoreFreeCallback: target binding attach failed source_queue={} target_queue={} buffer={} err={}", .{ logical_owner_idx, physical_owner_idx, buffer_id, err });
            if (envelope.detachedHandle()) |handle| {
                // 目标 abort 只选择终态 receipt。
                // 物理 QueueOwner 必须回收活跃 sidecar。
                if (!abortDetachedAndEnqueuePhysicalFallback(rt, target, handle, @ptrCast(buf), physical_owner_idx)) {
                    deferPhysicalCallback(rt, physical_owner_idx, buf);
                }
            } else {
                source_runtime.restoreDetachedTxLease(source_runtime.ownerId(), detached_item, buf, detached_lease) catch |rollback_err| {
                    std.log.err("crossCoreFreeCallback: binding-failure source rollback failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, rollback_err });
                    deferPhysicalCallback(rt, physical_owner_idx, buf);
                    return;
                };
                source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |completion_err| {
                    if (completion_err != error.UnknownBuffer) {
                        std.log.err("crossCoreFreeCallback: binding-failure source completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, completion_err });
                    }
                };
                freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
            }
            return;
        };
    } else {
        std.log.err("crossCoreFreeCallback: target binding unavailable source_queue={} target_queue={} buffer={}", .{ logical_owner_idx, physical_owner_idx, buffer_id });
        if (envelope.detachedHandle()) |handle| {
            if (!abortDetachedAndEnqueuePhysicalFallback(rt, target, handle, @ptrCast(buf), physical_owner_idx)) {
                deferPhysicalCallback(rt, physical_owner_idx, buf);
            }
        } else {
            source_runtime.restoreDetachedTxLease(source_runtime.ownerId(), detached_item, buf, detached_lease) catch |rollback_err| {
                std.log.err("crossCoreFreeCallback: unavailable-binding source rollback failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, rollback_err });
                deferPhysicalCallback(rt, physical_owner_idx, buf);
                return;
            };
            source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |completion_err| {
                if (completion_err != error.UnknownBuffer) {
                    std.log.err("crossCoreFreeCallback: unavailable-binding source completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, completion_err });
                }
            };
            freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
        }
        return;
    }
    // 收养寻址到物理目标 AppRuntimeIo。代际、lease ID、
    // offset 与 length 仍取自 PacketBuf。
    envelope.descriptor.queue_id = @intCast(physical_owner_idx);

    target.adoptTxEnvelope(target.ownerId(), &envelope) catch |err| {
        std.log.err("crossCoreFreeCallback: target typed adoption rolled back source_queue={} target_queue={} buffer={} err={}", .{ logical_owner_idx, physical_owner_idx, buffer_id, err });
        if (envelope.detachedHandle()) |handle| {
            // 注册表支撑的收养已放弃源认领；
            // abort 选择 receipt，随后物理 owner 回收。
            if (!abortDetachedAndEnqueuePhysicalFallback(rt, target, handle, @ptrCast(buf), physical_owner_idx)) {
                deferPhysicalCallback(rt, physical_owner_idx, buf);
            }
        } else {
            source_runtime.restoreDetachedTxLease(source_runtime.ownerId(), detached_item, buf, detached_lease) catch |rollback_err| {
                std.log.err("crossCoreFreeCallback: source lease rollback failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, rollback_err });
                deferPhysicalCallback(rt, physical_owner_idx, buf);
                return;
            };
            // 回滚之后跟随一次普通源完成，为兼容适配器保留
            // 无泄漏的终态路径。
            source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |completion_err| {
                if (completion_err != error.UnknownBuffer) {
                    std.log.err("crossCoreFreeCallback: rolled-back source completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, completion_err });
                }
            };
            freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
        }
        return;
    };

    // 目标收养已提交。在归还物理缓冲区之前，
    // 通过目标槽位的源 CompletionToken 副本完成。
    target.completeTxPacket(target.ownerId(), buf) catch |err| {
        if (err != error.UnknownBuffer) {
            std.log.err("crossCoreFreeCallback: target completion failed target_queue={} buffer={} err={}", .{ physical_owner_idx, buffer_id, err });
            if (envelope.detachedHandle()) |handle| {
                // 注册表支撑的完成失败在目标 owner 上解决。
                // 源认领已移入墓碑，
                // 绝不能通过旧源 lane
                // 恢复或完成。
                if (target.abortTx(target.ownerId(), envelope.descriptor)) |_| {
                    const registry = rt.detached_tx_registry orelse return;
                    const receipt = registry.pendingTerminalReceipt(handle) catch |receipt_err| {
                        std.log.err("crossCoreFreeCallback: detached completion abort receipt unavailable queue={} buffer={} err={}", .{ physical_owner_idx, buffer_id, receipt_err });
                        deferPhysicalCallback(rt, physical_owner_idx, buf);
                        return;
                    };
                    if (!enqueuePhysicalFallbackForReceipt(rt, handle, receipt, @ptrCast(buf), physical_owner_idx)) {
                        deferPhysicalCallback(rt, physical_owner_idx, buf);
                    }
                    return;
                } else |abort_err| {
                    if (!abortDetachedAndEnqueuePhysicalFallback(rt, target, handle, @ptrCast(buf), physical_owner_idx)) {
                        std.log.err("crossCoreFreeCallback: detached terminal fallback failed queue={} buffer={} abort={}", .{ physical_owner_idx, buffer_id, abort_err });
                        deferPhysicalCallback(rt, physical_owner_idx, buf);
                    }
                    return;
                }
            } else {
                target.abortTx(target.ownerId(), envelope.descriptor) catch |abort_err| {
                    std.log.err("crossCoreFreeCallback: target adoption abort failed queue={} buffer={} err={}", .{ physical_owner_idx, buffer_id, abort_err });
                };
                source_runtime.restoreDetachedTxLease(source_runtime.ownerId(), detached_item, buf, detached_lease) catch |rollback_err| {
                    std.log.err("crossCoreFreeCallback: source lease rollback after completion failure failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, rollback_err });
                    deferPhysicalCallback(rt, physical_owner_idx, buf);
                    return;
                };
                source_runtime.completeTxPacket(source_runtime.ownerId(), buf) catch |completion_err| {
                    if (completion_err != error.UnknownBuffer) {
                        std.log.err("crossCoreFreeCallback: source rollback completion failed queue={} buffer={} err={}", .{ logical_owner_idx, buffer_id, completion_err });
                    }
                };
            }
        }
    };
    if (envelope.detachedHandle()) |handle| {
        const registry = rt.detached_tx_registry orelse return;
        const receipt = registry.pendingTerminalReceipt(handle) catch |receipt_err| {
            std.log.err("crossCoreFreeCallback: detached completion receipt unavailable queue={} buffer={} err={}", .{ physical_owner_idx, buffer_id, receipt_err });
            deferPhysicalCallback(rt, physical_owner_idx, buf);
            return;
        };
        if (!enqueuePhysicalFallbackForReceipt(rt, handle, receipt, @ptrCast(buf), physical_owner_idx)) {
            deferPhysicalCallback(rt, physical_owner_idx, buf);
        }
        return;
    }
    freePhysicalBuffer(buf, physical_engine, physical_owner_idx);
}
