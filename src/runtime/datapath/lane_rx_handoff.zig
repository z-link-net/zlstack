//! RX 握手与 Owner 命令处理（lane_rx_handoff）。
//
// 从 app_io_lane.zig 提取的 RX 握手与 source-owner 命令处理：
// - pending RX handoff slot 分配/查询/终结（freePendingRxSlot* / pendingRxSlot* / clearPendingRxSlot）
// - RX 握手验证（validateRxHandoff / validateRxOwnerEnvelope / expectedRxTarget）
// - source-owner 命令执行（executeRxOwnerCommand / drainRxOwnerCommands / executeAbortAndRequeue / executeCommit）
// - 崩溃恢复与残留回收（recoverAfterRuntimeCrash / drainRxReclaimRequests / reclaimPhysicalPacket）
//
// 这些函数接收 *AppIoLane 参数（与 lane_lease_manager.zig 相同模式），
// app_io_lane.zig 的同名方法变为薄委托。
const std = @import("std");
const zlink = @import("zlink");
const log = @import("../../common/log.zig");
const lane_mod = @import("../app/app_io_lane.zig");
const AppIoLane = lane_mod.AppIoLane;
const lane_lease_manager = @import("lane_lease_manager.zig");
const PendingRxHandoff = lane_mod.AppIoLane.PendingRxHandoff;
const RxHandoffLedger = lane_mod.AppIoLane.RxHandoffLedger;
const LaneError = lane_mod.LaneError;
const rx_envelope = @import("../../io/rx_envelope.zig");
const rx_owner_command = @import("rx_owner_command.zig");
const typed_identity = @import("../core/object_identity.zig");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const lockPhysicalRxCallbackEntry = lane_mod.lockPhysicalRxCallbackEntry;
const unlockPhysicalRxCallbackEntry = lane_mod.unlockPhysicalRxCallbackEntry;
const physicalRxCallbackRegistrationMarker = lane_mod.physicalRxCallbackRegistrationMarker;

var rx_lease_warn_limiter = log.RateLimiter.init(log.RateLimiter.DEFAULT_INTERVAL_NS);

const PhysicalRxCallbackBridge = lane_mod.PhysicalRxCallbackBridge;
var commit_gate_miss_sample = std.atomic.Value(u32).init(0);

pub fn freePendingRxSlotForBuffer(self: *AppIoLane, buffer_id: u32) ?*PendingRxHandoff {
    const mask = RxHandoffLedger - 1;
    var idx = @as(usize, @intCast(buffer_id % RxHandoffLedger));
    var tombstone: ?*PendingRxHandoff = null;
    var probes: usize = 0;
    while (probes < RxHandoffLedger) : (probes += 1) {
        const pending = &self.pending_rx[idx];
        if (!pending.used) {
            if (pending.tombstone) {
                if (tombstone == null) tombstone = pending;
            } else {
                return tombstone orelse pending;
            }
        }
        idx = (idx + 1) & mask;
    }
    return tombstone;
}

pub fn freePendingRxSlot(self: *AppIoLane) ?*PendingRxHandoff {
    for (&self.pending_rx) |*pending| {
        if (!pending.used) return pending;
    }
    return null;
}

pub fn pendingRxSlot(self: *AppIoLane, envelope: *const rx_envelope.RxEnvelope) ?*PendingRxHandoff {
    const mask = RxHandoffLedger - 1;
    const buffer_id = envelope.descriptor.buffer_id;
    var idx = @as(usize, @intCast(buffer_id % RxHandoffLedger));
    var probes: usize = 0;
    while (probes < RxHandoffLedger) : (probes += 1) {
        const pending = &self.pending_rx[idx];
        if (pending.used and
            envelope.lease.completion_incarnation != 0 and
            pending.envelope.lease.completion_incarnation == envelope.lease.completion_incarnation and
            pending.envelope.descriptor.buffer_id == buffer_id and
            pending.envelope.descriptor.generation == envelope.descriptor.generation and
            pending.envelope.descriptor.lease_id == envelope.descriptor.lease_id and
            pending.envelope.target_runtime_id == envelope.target_runtime_id and
            pending.envelope.target_generation == envelope.target_generation)
        {
            return pending;
        }
        if (!pending.used and !pending.tombstone) return null;
        idx = (idx + 1) & mask;
    }
    return null;
}

/// `pendingRxSlot` 的紧凑票据版本。匹配字段必须与 `pendingRxSlot`
/// 逐一对应（completion_incarnation/buffer_id/generation/lease_id/
/// target_runtime_id/target_generation），以保证“按票据解析 == 按内嵌
/// envelope 解析”的语义等价。
pub fn pendingRxSlotByTicket(self: *AppIoLane, ticket: rx_owner_command.RxHandoffTicket) ?*PendingRxHandoff {
    const mask = RxHandoffLedger - 1;
    const buffer_id = ticket.buffer_id;
    var idx = @as(usize, @intCast(buffer_id % RxHandoffLedger));
    var probes: usize = 0;
    while (probes < RxHandoffLedger) : (probes += 1) {
        const pending = &self.pending_rx[idx];
        if (pending.used and
            ticket.completion_incarnation != 0 and
            pending.envelope.lease.completion_incarnation == ticket.completion_incarnation and
            pending.envelope.descriptor.buffer_id == buffer_id and
            pending.envelope.descriptor.generation == ticket.generation and
            pending.envelope.descriptor.lease_id == ticket.lease_id and
            pending.envelope.target_runtime_id == ticket.target_runtime_id and
            pending.envelope.target_generation == ticket.target_generation)
        {
            return pending;
        }
        if (!pending.used and !pending.tombstone) return null;
        idx = (idx + 1) & mask;
    }
    return null;
}

/// 调用方在整个终端转换期间持有 pending.reclaim_lock。
pub fn clearPendingRxSlotLocked(self: *AppIoLane, pending: *PendingRxHandoff) void {
    pending.used = false;
    pending.tombstone = true;
    if (pending.reclaim_requested.swap(false, .acq_rel)) {
        _ = self.pending_reclaims.fetchSub(1, .acq_rel);
    }
}

pub fn clearPendingRxSlot(self: *AppIoLane, pending: *PendingRxHandoff) void {
    pending.reclaim_lock.lock();
    defer pending.reclaim_lock.unlock();
    clearPendingRxSlotLocked(self, pending);
}

/// 匹配项返回时其槽锁仍被持有；由调用方释放。
fn lockPendingRxSlot(self: *AppIoLane, envelope: *const rx_envelope.RxEnvelope) ?*PendingRxHandoff {
    const mask = RxHandoffLedger - 1;
    const buffer_id = envelope.descriptor.buffer_id;
    var idx = @as(usize, @intCast(buffer_id % RxHandoffLedger));
    for (0..RxHandoffLedger) |_| {
        const pending = &self.pending_rx[idx];
        pending.reclaim_lock.lock();
        const matched = pending.used and
            envelope.lease.completion_incarnation != 0 and
            pending.envelope.lease.completion_incarnation == envelope.lease.completion_incarnation and
            pending.envelope.descriptor.buffer_id == buffer_id and
            pending.envelope.descriptor.generation == envelope.descriptor.generation and
            pending.envelope.descriptor.lease_id == envelope.descriptor.lease_id and
            pending.envelope.target_runtime_id == envelope.target_runtime_id and
            pending.envelope.target_generation == envelope.target_generation;
        const end = !pending.used and !pending.tombstone;
        if (matched) return pending;
        pending.reclaim_lock.unlock();
        if (end) return null;
        idx = (idx + 1) & mask;
    }
    return null;
}

/// 依据源 AppRuntimeIo 的活动
/// 待处理账本校验排队的 RX envelope。envelope cookie/token 仅作数据；
/// 用于校验的属主 cookie 与完成 token 来自
/// detach 时捕获的源账本槽。
pub fn validateRxHandoff(
    self: *const AppIoLane,
    envelope: *const rx_envelope.RxEnvelope,
    expected_target: typed_identity.AppRuntimeHandle,
) !void {
    if (!self.isLive()) return error.InvalidDescriptor;
    const pending = lockPendingRxSlot(@constCast(self), envelope) orelse {
        return error.StaleLease;
    };
    defer pending.reclaim_lock.unlock();
    const token = pending.completion_token;
    const typed = envelope.typed_lease orelse {
        return error.InvalidDescriptor;
    };
    if (typed.completion_token != token) {
        return error.InvalidDescriptor;
    }
    if (envelope.ledger_owner_cookie == null or
        envelope.ledger_owner_cookie.? != pending.source_owner_cookie)
    {
        return error.InvalidDescriptor;
    }
    const snapshot = self.bindingSnapshot() orelse return error.InvalidDescriptor;
    envelope.validateBinding(snapshot) catch {
        return error.InvalidDescriptor;
    };
    envelope.validateTypedBoundary(self.backend_queue_id, expected_target, null) catch {
        return error.InvalidDescriptor;
    };
    lane_lease_manager.validateCompletionToken(self, token, envelope.descriptor.buffer_id, envelope.descriptor.generation) catch {
        return error.InvalidDescriptor;
    };
}

pub fn pending_rx_count(self: *const AppIoLane) usize {
    var count: usize = 0;
    for (&@constCast(self).pending_rx) |*pending| {
        pending.reclaim_lock.lock();
        count += @intFromBool(pending.used);
        pending.reclaim_lock.unlock();
    }
    return count;
}

/// 将 detached RX envelope 标记为属主侧终端回收。这是
/// App 拆除期间有界邮箱满时的回退；属主在其
/// 串行化上下文上排空该标记，此前源账本仍是
/// 权威。
pub fn requestRxReclaim(self: *AppIoLane, envelope: *const rx_envelope.RxEnvelope) !void {
    const pending = lockPendingRxSlot(self, envelope) orelse return error.StaleLease;
    defer pending.reclaim_lock.unlock();
    if (envelope.packet == null) return error.InvalidDescriptor;
    if (!pending.reclaim_requested.load(.monotonic)) {
        _ = self.pending_reclaims.fetchAdd(1, .acq_rel);
        pending.reclaim_requested.store(true, .release);
    }
    if (self.owner_rx_owner_hot) |slot| slot.store(true, .release);
}

/// 在 backend 适配器上终端回收待处理的 typed RX envelope。
/// 与 abort-and-requeue 不同，此路径绝不向被拆除的
/// 入站 lane 发布描述符。
pub fn reclaimRxHandoff(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !void {
    try self.assertOwner(owner_id);
    try validateRxOwnerEnvelope(self, envelope, null);
    const pending = pendingRxSlot(self, envelope) orelse return error.StaleLease;
    const packet = pending.envelope.packet orelse return error.InvalidDescriptor;
    try self.completeRxCopy(owner_id, envelope);
    reclaimPhysicalPacket(packet);
}

/// 排空属主侧终端回收请求。
/// 仅当源租约与 PacketBuf 都
/// 终端回收后，请求才被消费，因此属主瞬时错误仍可重试。
pub fn drainRxReclaimRequests(self: *AppIoLane, owner_id: u64, budget: *usize) !usize {
    var processed: usize = 0;
    if (budget.* == 0 or self.pending_reclaims.load(.monotonic) == 0) return 0;
    for (&self.pending_rx) |*pending| {
        if (budget.* == 0) break;
        if (!pending.used or !pending.reclaim_requested.load(.acquire)) continue;
        // 引用账本槽内 envelope，省去每条残留回收一次 424B 拷贝。
        reclaimRxHandoff(self, owner_id, &pending.envelope) catch |err| {
            std.log.warn("AppIoLane RX residual reclaim deferred queue={} err={}", .{ self.backend_queue_id, err });
            continue;
        };
        budget.* -= 1;
        processed += 1;
    }
    return processed;
}

/// 入队源属主 RX 终端动作。此操作只触及
/// 有界邮箱；绝不从生产者线程改动源
/// 账本。
pub fn enqueueRxOwnerCommand(self: *AppIoLane, command: rx_owner_command.RxOwnerCommand) !void {
    const capability = self.bindingCapability() orelse return error.NotOwner;
    if (!self.rx_owner_commands.pushWithCapability(0, capability, command)) return error.QueueFull;
    if (self.owner_rx_owner_hot) |slot| slot.store(true, .release);
}

/// 批量入队同源 RX 终端动作：一次锁 + 一次 static_head 更新。
/// 返回实际入队条数（0..commands.len；未入队尾部由调用方回滚）。
pub fn enqueueRxOwnerCommands(self: *AppIoLane, commands: []const rx_owner_command.RxOwnerCommand) usize {
    if (commands.len == 0) return 0;
    const capability = self.bindingCapability() orelse return 0;
    const pushed = self.rx_owner_commands.pushBatchWithCapabilityRef(0, capability, commands);
    if (pushed > 0) {
        if (self.owner_rx_owner_hot) |slot| slot.store(true, .release);
    }
    return pushed;
}

pub fn rxOwnerCommandDepth(self: *const AppIoLane) usize {

    // OwnerMailbox 的深度操作逻辑上是 const；邮箱 API
    // 可变仅因其底层队列使用原子状态。
    return @constCast(&self.rx_owner_commands).depth();
}

pub fn expectedRxTarget(envelope: *const rx_envelope.RxEnvelope) !typed_identity.AppRuntimeHandle {
    const target = envelope.target_identity orelse return error.InvalidDescriptor;
    if (target.domain != .app_runtime or target.generation == 0) return error.InvalidDescriptor;
    return .{ .slot = target.slot, .generation = target.generation };
}

pub fn descriptorIdentityMatches(
    command_descriptor: descriptor.PacketDescriptor,
    envelope_descriptor: descriptor.PacketDescriptor,
) bool {
    return command_descriptor.queue_id == envelope_descriptor.queue_id and
        command_descriptor.buffer_id == envelope_descriptor.buffer_id and
        command_descriptor.offset == envelope_descriptor.offset and
        command_descriptor.length == envelope_descriptor.length and
        command_descriptor.flow_hash == envelope_descriptor.flow_hash and
        command_descriptor.timestamp_ns == envelope_descriptor.timestamp_ns and
        command_descriptor.flags == envelope_descriptor.flags and
        command_descriptor.generation == envelope_descriptor.generation and
        command_descriptor.lease_id == envelope_descriptor.lease_id;
}

pub fn validateRxOwnerEnvelope(
    self: *const AppIoLane,
    envelope: *const rx_envelope.RxEnvelope,
    command_descriptor: ?descriptor.PacketDescriptor,
) !void {
    if (envelope.source_queue_id != self.backend_queue_id) return error.InvalidDescriptor;
    if (envelope.descriptor.generation == 0 or envelope.descriptor.lease_id == 0)
        return error.InvalidDescriptor;
    const physical = envelope.physical_queue_identity orelse return error.InvalidDescriptor;
    if (!physical.same(self.queueIdentity())) return error.InvalidDescriptor;
    const target = try expectedRxTarget(envelope);
    validateRxHandoff(self, envelope, target) catch return error.InvalidDescriptor;
    if (command_descriptor) |item| {
        if (!descriptorIdentityMatches(item, envelope.descriptor)) return error.InvalidDescriptor;
    }
}

pub fn reclaimPhysicalPacket(packet: *zlink.buffer.PacketBuf) void {

    // 通用/legacy 回调在调用前被禁用，保留
    // 其同步清理语义，且不基于陈旧的
    // 函数指针比较做任何回调后写入。物理 RX sidecar
    // 改为宣告私有注册标记；worker 桥接
    // 在整个兼容包装期间持有属主 pin。
    //
    // 在持有 QueueOwner sidecar 退役所用同一把锁时，
    // 复制回调与桥接两个入口点。尤其不要
    // 在解锁后经由 PhysicalRxReclaim 字段调用：
    // QueueOwner 可能在锁释放后立即清空 free_ctx 并销毁该
    // sidecar。
    lockPhysicalRxCallbackEntry();
    const callback = packet.free_cb;
    const original_ctx = packet.free_ctx;
    const physical_rx = packet.completion_cb == physicalRxCallbackRegistrationMarker;
    var wrapper_begin: ?*const fn (*zlink.buffer.PacketBuf, *anyopaque) bool = null;
    var wrapper_done: ?*const fn (*zlink.buffer.PacketBuf, *anyopaque) void = null;
    var bridge_ctx: ?*anyopaque = null;
    if (physical_rx) {
        const ctx = packet.free_ctx orelse {
            // 缺失上下文表示陈旧/损坏。不要清除可能已属于
            // 此 PacketBuf 新占用者的字段。
            unlockPhysicalRxCallbackEntry();
            return;
        };
        const bridge: *const PhysicalRxCallbackBridge = @ptrCast(@alignCast(ctx));
        bridge_ctx = ctx;
        wrapper_begin = bridge.wrapper_begin;
        wrapper_done = bridge.wrapper_done;
    } else {
        packet.completion_cb = null;
        if (callback != null) packet.free_cb = null;
    }
    if (physical_rx and !wrapper_begin.?(packet, bridge_ctx.?)) {
        // 陈旧/畸形的物理 sidecar 采取失败关闭。不要
        // 对无法认证的条目执行通用清理。
        unlockPhysicalRxCallbackEntry();
        return;
    }
    unlockPhysicalRxCallbackEntry();

    if (callback) |free_callback| free_callback(packet);

    if (physical_rx) {
        // wrapper_done 在回调返回且此
        // 包装完成所有 PacketBuf 访问后调用。桥接会保持
        // sidecar 与 worker 存活至该时点。
        wrapper_done.?(packet, bridge_ctx.?);
        return;
    }

    // 对 countReclaim 等回调保留兼容行为：
    // 回调后如旧清除上下文。
    // 回调入口本身已在上方禁用，因此故意安装
    // 替换的回调不会被此处覆盖。
    if (callback != null) {
        lockPhysicalRxCallbackEntry();
        // 只清除本次调用观察到的上下文。若
        // 回调发布了新上下文或物理 sidecar 标记，
        // 则不要触碰该替换条目。
        if (packet.completion_cb != physicalRxCallbackRegistrationMarker and
            packet.free_ctx == original_ctx)
        {
            packet.free_ctx = null;
        }
        unlockPhysicalRxCallbackEntry();
    }
}

pub fn executeAbortAndRequeue(
    self: *AppIoLane,
    owner_id: u64,
    envelope: *const rx_envelope.RxEnvelope,
    command_descriptor: descriptor.PacketDescriptor,
) rx_owner_command.Result {
    validateRxOwnerEnvelope(self, envelope, command_descriptor) catch return .stale_rejected;
    const packet = envelope.packet orelse return .stale_rejected;

    self.abortRxHandoff(owner_id, envelope) catch return .stale_rejected;
    var restored = command_descriptor;
    restored.queue_id = self.backend_queue_id;
    restored.buffer_id = @as(u32, @truncate(@intFromPtr(packet)));
    restored.offset = packet.data_off;
    restored.length = packet.data_len;
    restored.generation = packet.lease_generation;
    restored.lease_id = packet.lease_id;
    if (!self.ingress.push(restored)) {
        // abortRxHandoff 已使该精确源租约归协议所有；
        // 在调用唯一物理回收回调前释放它。
        self.releaseRxLease(owner_id, restored, packet) catch |err| {
            log.warnRateLimited(&rx_lease_warn_limiter, "lane_rx_handoff: failed to release RX lease during ingress push failure: {}", .{err});
        };
        reclaimPhysicalPacket(packet);
        return .reclaimed;
    }

    return .requeued;
}

pub fn executeCommit(
    self: *AppIoLane,
    owner_id: u64,
    envelope: *const rx_envelope.RxEnvelope,
    adopted: bool,
) rx_owner_command.Result {
    _ = owner_id;
    if (adopted) {
        // 零拷贝收养：物理缓冲已交给 App
        // Engine，其处理帧时会推进 data_off/data_len，
        // 因此载荷描述符不再匹配。仅按
        // buffer 身份 + 完成 token 关闭源账本；
        // 缓冲经由自身物理回收回调返回。
        const pending = pendingRxSlot(self, envelope) orelse return .stale_rejected;
        const typed = envelope.typed_lease orelse return .stale_rejected;
        if (pending.completion_token != typed.completion_token) return .stale_rejected;
        clearPendingRxSlot(self, pending);
        if (lane_lease_manager.leaseSlotById(self, envelope.lease.buffer_id)) |slot| lane_lease_manager.markLeaseFreeSlot(self, slot);
        return .committed;
    }
    validateRxOwnerEnvelope(self, envelope, null) catch return .stale_rejected;
    const pending = pendingRxSlot(self, envelope) orelse return .stale_rejected;
    const pc = @import("../../observability/execution_path_counters.zig");
    if (envelope.packet) |packet| {
        if (packet.lease_queue == self.backend_queue_id and packet.lease_id == envelope.lease.lease_id) {
            // 拷贝模式移交：源属主终止 detached
            // 租约并在此回收原始 PacketBuf。
            var detached = pending.envelope.lease;
            detached.release(detached.lease_id) catch return .stale_rejected;
            clearPendingRxSlot(self, pending);
            if (lane_lease_manager.leaseSlotById(self, envelope.lease.buffer_id)) |slot| lane_lease_manager.markLeaseFreeSlot(self, slot);
            reclaimPhysicalPacket(packet);
            pc.recordCommitGateReclaim();
            return .committed;
        } else {
            // 租约身份不匹配意味着源移交已在别处
            // 被回收：采样该异常。
            if (packet.lease_id != envelope.lease.lease_id) {
                pc.recordCommitGateMiss();
                const miss_sample = commit_gate_miss_sample.fetchAdd(1, .monotonic);
                if (miss_sample < 8) {
                    std.log.warn("COMMIT_GATE_MISS sample={} q={} buf_id={} pkt_lease_q={} pkt_lease_id={} env_lease_q={} env_lease_id={} bk_queue_id={}", .{
                        miss_sample,             self.backend_queue_id, envelope.lease.buffer_id,
                        packet.lease_queue,      packet.lease_id,       envelope.lease.owner_queue,
                        envelope.lease.lease_id, self.backend_queue_id,
                    });
                }
            }
        }
    }
    clearPendingRxSlot(self, pending);
    return .committed;
}

/// 在 backend 适配器的串行化上下文上执行一条命令。校验
/// 使用待处理账本与完整 typed 身份，绝不使用生产者 ID。
/// 命令仅携带紧凑身份票据；权威 envelope 从源待处理账本按同一
/// 身份元组解析（`pendingRxSlotByTicket` 与 `pendingRxSlot` 匹配字段严格
/// 一致，且槽仅由本次属主 drain 释放，故命令处理前 pending.envelope
/// 恒为生产者当初的快照 → 语义等价，同时避免内嵌 424B envelope）。
pub fn executeRxOwnerCommand(
    self: *AppIoLane,
    owner_id: u64,
    command: rx_owner_command.RxOwnerCommand,
) !rx_owner_command.Result {
    try self.assertOwner(owner_id);
    const pending = pendingRxSlotByTicket(self, command.ticket()) orelse return .stale_rejected;
    // 直接引用账本内 envelope（*const），避免每命令一次 424B 值拷贝。
    const envelope = &pending.envelope;
    return switch (command) {
        .abort_and_requeue => |abort| executeAbortAndRequeue(self, owner_id, envelope, abort.descriptor),
        .commit => |commit| executeCommit(self, owner_id, envelope, commit.adopted),
    };
}

/// 排空有界源属主命令。陈旧/重放的命令
/// 按 `stale_rejected` 消费；绝不改动更新的租约纪元。
pub fn drainRxOwnerCommands(self: *AppIoLane, owner_id: u64, budget: usize) !usize {
    try self.assertOwner(owner_id);
    var processed: usize = 0;
    // 持续积压时，终态回收也须取得同一轮预算中的一个名额。
    if (budget != 0 and self.pending_reclaims.load(.acquire) != 0) {
        const reserve_reclaim = budget > 1 or self.rx_reclaim_next;
        if (budget == 1) self.rx_reclaim_next = !self.rx_reclaim_next;
        if (reserve_reclaim) {
            var reserve: usize = 1;
            processed = try drainRxReclaimRequests(self, owner_id, &reserve);
        }
    }
    var stale_rejected: usize = 0;
    var commands: [64]rx_owner_command.RxOwnerCommand = undefined;
    while (processed < budget) {
        const count = try self.rx_owner_commands.popBatch(
            owner_id,
            commands[0..@min(commands.len, budget - processed)],
        );
        if (count == 0) break;
        for (commands[0..count]) |command| {
            const result = try executeRxOwnerCommand(self, owner_id, command);
            if (result == .stale_rejected) stale_rejected += 1;
            processed += 1;
        }
    }
    if (processed < budget) {
        var remaining = budget - processed;
        processed += try drainRxReclaimRequests(self, owner_id, &remaining);
    }
    if (stale_rejected != 0) {
        const stale_sample = struct {
            var logged: std.atomic.Value(u32) = std.atomic.Value(u32).init(0);
        };
        const n = stale_sample.logged.fetchAdd(1, .monotonic);
        if (n < 8) {
            std.log.warn("stale RX owner commands rejected queue={} owner={} count={} pending={} cmd_depth={}", .{ self.backend_queue_id, owner_id, stale_rejected, pending_rx_count(self), self.rx_owner_commands.depth() });
        }
    }
    return processed;
}

/// 回收 Runtime 崩溃后仍拥有的所有租约。这是
/// backend 适配器操作：它使协议/TX/完成归属失效，
/// 且不允许失败的 Runtime 回收物理缓冲。
pub fn recoverAfterRuntimeCrash(self: *AppIoLane, owner_id: u64) !usize {
    try self.assertOwner(owner_id);
    var reclaimed: usize = 0;
    for (&self.pending_rx) |*pending| {
        if (!pending.used) continue;
        const packet = pending.envelope.packet;
        var restored = pending.envelope.lease;
        restored.abortRx(restored.lease_id) catch |err| switch (err) {
            error.InvalidTransition, error.StaleLease => {
                clearPendingRxSlot(self, pending);
                continue;
            },
            else => return err,
        };
        restored.release(restored.lease_id) catch |err| switch (err) {
            error.AlreadyReleased => {},
            else => return err,
        };
        if (lane_lease_manager.leaseSlotById(self, restored.buffer_id)) |slot| lane_lease_manager.markLeaseFreeSlot(self, slot);
        clearPendingRxSlot(self, pending);
        if (packet) |physical| reclaimPhysicalPacket(physical);
        reclaimed += 1;
    }
    for (&self.leases) |*slot| {
        if (!slot.used) continue;
        if (self.detached_tx_registry != null and
            self.detachedHandleForBuffer(slot.lease.buffer_id) != null)
        {
            // 此终端见证归 detached 账本所有，而非
            // 崩溃的 lane。保持投影不变，直到
            // 物理回调/属主回退确认该记录。
            continue;
        }
        slot.lease.release(slot.lease.lease_id) catch |err| switch (err) {
            error.AlreadyReleased => {},
            else => return err,
        };
        lane_lease_manager.markLeaseFreeSlot(self, slot);
        reclaimed += 1;
    }
    return reclaimed;
}
