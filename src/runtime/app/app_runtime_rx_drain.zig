//! 从 app_runtime.zig 拆分（纯搬移，行为逐字节一致）：typed RX drain 路径（drainTypedRx / shardDrainTypedRx 及 SPSC 变体）。
const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");
const runtime_lanes = @import("app_runtime_lanes.zig");
const AppRuntime = @import("app_runtime.zig").AppRuntime;
const rx_envelope = @import("../../io/rx_envelope.zig");
const app_lane_mod = @import("app_io_lane.zig");
const rx_owner_command = @import("../datapath/rx_owner_command.zig");

const RX_PROTOCOL_LOCK_SLICE: usize = 8;

/// AppShard 主动从所属 SPSC lane 批量拉取 typed RX envelope。
pub fn drainTypedRx(self: *AppRuntime, now_ns: u64, budget: usize) !usize {
    return shardDrainTypedRx(self, 0, now_ns, budget);
}

/// AppShard 只通过所属 SPSC lane 判断是否有 RX 数据。
pub inline fn shardHasTypedRxPending(self: *const AppRuntime, shard_index: usize) bool {
    return self.lanes.hasReadyRxForShard(shard_index);
}

pub fn shardDrainTypedRx(self: *AppRuntime, shard_index: usize, now_ns: u64, budget: usize) !usize {
    return shardDrainTypedRxSpscWithCargo(self, shard_index, now_ns, budget, AppRuntime.rxCargo);
}

const PendingCommit = struct {
    cmds: [RX_PROTOCOL_LOCK_SLICE]rx_owner_command.RxOwnerCommand = undefined,
    envs: [RX_PROTOCOL_LOCK_SLICE]*const rx_envelope.RxEnvelope = undefined,
    cargos: [RX_PROTOCOL_LOCK_SLICE]*zlink.buffer.PacketBuf = undefined,
    adopted: [RX_PROTOCOL_LOCK_SLICE]bool = undefined,
    count: usize = 0,
    source: ?*app_lane_mod.AppIoLane = null,
};

/// 将累积的同源 commit 命令批量写入源邮箱（一次锁 + 一次头更新）。
/// 若邮箱容量不足发生截断：回收未入队尾部的 cargo（非 adopted）、
/// 截断 cloned/consumed 并回滚对应 envelope。
fn flushPendingCommits(
    self: *AppRuntime,
    engine: *zlink.Engine,
    now_ns: u64,
    pending: *PendingCommit,
    cloned: []*zlink.buffer.PacketBuf,
    cloned_count: *usize,
    consumed: *usize,
) void {
    const count = pending.count;
    if (count == 0) return;
    const source = pending.source.?;
    const pushed = source.enqueueRxOwnerCommands(pending.cmds[0..count]);
    if (pushed < count) {
        const failed = count - pushed;
        std.log.warn("RX_COMMIT_PARTIAL|pushed={d}|count={d}|failed={d}", .{ pushed, count, failed });
        for (pending.adopted[pushed..count], pending.cargos[pushed..count]) |is_adopted, cargo| {
            if (!is_adopted) engine.pool.free(cargo);
        }
        cloned_count.* -= failed;
        consumed.* -= failed;
        if (cloned_count.* != 0) {
            engine.ingestBatch(cloned[0..cloned_count.*], now_ns);
            cloned_count.* = 0;
        }
        for (pending.envs[pushed..count]) |env| {
            _ = self.rollbackTypedRx(source, env);
        }
    }
    pending.count = 0;
    pending.source = null;
}

/// 用于确定性准入失败测试的编译期物化器接缝。
pub fn shardDrainTypedRxSpscWithCargo(
    self: *AppRuntime,
    shard_index: usize,
    now_ns: u64,
    budget: usize,
    comptime materialize: anytype,
) !usize {
    const shard = &self.app_shards[shard_index];
    const context = shard.protocol.context;
    const engine = context.protocolEngine() orelse return error.RuntimeNotReady;
    // 直接读取 lane 本地快照，空轮无需获取协议锁。
    if (!self.lanes.hasReadyRxForShard(shard_index)) {
        return 0;
    }
    const owner_id = try context.enterConfiguredExecutionRetry(256);
    defer context.leaveExecution(owner_id) catch |err| {
        std.log.err("AppRuntime shard SPSC RX execution owner release failed app_id={} shard={} owner={} err={}", .{ self.app_id, shard_index, owner_id, err });
    };
    // 与 shardDrainTypedRx 相同的跨线程串行化：RX 入站会修改
    // Engine 的 timer/rtx，而 IO-worker 的 send() 路径同样
    // 在协议锁下触及它们。
    self.app_shards[shard_index].protocol.lockProtocol();
    var protocol_locked = true;
    defer if (protocol_locked) self.app_shards[shard_index].protocol.unlockProtocol();
    var consumed: usize = 0;
    var cloned: [RX_PROTOCOL_LOCK_SLICE]*zlink.buffer.PacketBuf = undefined;
    var cloned_count: usize = 0;
    var admissions: [config_mod.GLOBAL_BATCH_SIZE]runtime_lanes.AppRuntimeBackendBindings.SpscPop = undefined;
    var pending = PendingCommit{};
    while (consumed < budget) {
        const n = self.lanes.popReservedRxBatchForShard(shard_index, &self.rx_spsc_cursors[shard_index], admissions[0..@min(admissions.len, budget - consumed)]);
        if (n == 0) break;
        // 指针迭代：admissions 槽内的权威值在批量循环期间保持有效，
        // 避免每包一次 SpscPop(≈432B)/envelope(424B) 的按值拷贝。
        for (admissions[0..n], 0..) |*admitted, admission_index| {
            const source = admitted.source;
            const envelope = &admitted.envelope;
            if (envelope.packet) |frame_packet| @import("../../common/rx_retrans_trace.zig").observe(4, frame_packet.head());
            if (pending.count != 0 and pending.source.? != source) {
                flushPendingCommits(self, engine, now_ns, &pending, cloned[0..], &cloned_count, &consumed);
            }
            source.validateRxHandoff(envelope, context.handle()) catch |verr| {
                std.log.warn("RX_DRAIN_DROP|tag=validate|err={s}|shard={d}", .{ @errorName(verr), shard_index });
                _ = self.rollbackTypedRx(source, envelope);
                continue;
            };
            const packet = envelope.packet orelse {
                @import("../../common/rx_retrans_trace.zig").logDrop("no_packet", null);
                _ = self.rollbackTypedRx(source, envelope);
                continue;
            };
            if (consumed == 0) self.noteRxRingAge(envelope.descriptor.timestamp_ns, now_ns);
            // §12.80: 移除每包 [PORT_TRACK] 调试分支（曾占本函数 16% local）。
            std.log.debug("[SPSC_POP] shard={} pkt_len={} pkt_off={}", .{ shard_index, packet.data_len, packet.data_off });
            const materialized = materialize(self, engine, packet) catch |err| {
                flushPendingCommits(self, engine, now_ns, &pending, cloned[0..], &cloned_count, &consumed);
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                @import("../../common/rx_retrans_trace.zig").logDrop(@errorName(err), packet.head());
                _ = self.rollbackTypedRx(source, envelope);
                if (self.rx_clone_fail_count < 8) {
                    self.rx_clone_fail_count += 1;
                    std.log.warn("AppRuntime SPSC RX materialize failed app_id={} shard={} len={} err={s} pkt_off={} pkt_len={} buf_len={}", .{ self.app_id, shard_index, packet.data_len, @errorName(err), packet.data_off, packet.data_len, packet.buf_len });
                }
                if (err == error.OutOfMemory) {
                    for (admissions[admission_index + 1 .. n]) |*remaining| {
                        _ = self.rollbackTypedRx(remaining.source, &remaining.envelope);
                    }
                    return err;
                }
                continue;
            };
            const cargo = materialized.cargo;
            const adopted = materialized.adopted;
            const cmd = context.rxOwnerCommitCommand(envelope, adopted) catch |cerr| {
                @import("../../common/rx_retrans_trace.zig").logDrop(@errorName(cerr), cargo.head());
                flushPendingCommits(self, engine, now_ns, &pending, cloned[0..], &cloned_count, &consumed);
                if (!adopted) engine.pool.free(cargo);
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                _ = self.rollbackTypedRx(source, envelope);
                continue;
            };
            // 累积 commit（同源），凑满协议锁切片或换源时一次批量入队：
            // 大幅减少 static_head 写频与生产者锁获取。
            pending.cmds[pending.count] = cmd;
            pending.envs[pending.count] = envelope;
            pending.cargos[pending.count] = cargo;
            pending.adopted[pending.count] = adopted;
            pending.source = source;
            pending.count += 1;
            cloned[cloned_count] = cargo;
            cloned_count += 1;
            consumed += 1;
            if (cloned_count == cloned.len) {
                flushPendingCommits(self, engine, now_ns, &pending, cloned[0..], &cloned_count, &consumed);
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                self.app_shards[shard_index].protocol.unlockProtocol();
                protocol_locked = false;
                if (consumed < budget) {
                    self.app_shards[shard_index].protocol.lockProtocol();
                    protocol_locked = true;
                }
            }
        }
        // admissions 数组下一轮会被 popReservedRxBatchForShard 覆盖，
        // 故每轮 batch 末尾必须 flush（pending.envs 指向这些槽）。
        flushPendingCommits(self, engine, now_ns, &pending, cloned[0..], &cloned_count, &consumed);
    }
    flushPendingCommits(self, engine, now_ns, &pending, cloned[0..], &cloned_count, &consumed);
    if (cloned_count != 0) engine.ingestBatch(cloned[0..cloned_count], now_ns);
    if (self.cfg.debug and self.rx_ingest_diag_count < 8 and consumed > 0) {
        self.rx_ingest_diag_count += 1;
        std.log.warn("SPSC_INGEST_DIAG: app_id={} shard={} engine_ptr=0x{x} consumed={} pool_free={}", .{ self.app_id, shard_index, @intFromPtr(engine), consumed, engine.pool.available() });
    }
    return consumed;
}
