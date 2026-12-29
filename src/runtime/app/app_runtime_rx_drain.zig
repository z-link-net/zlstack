//! 从 app_runtime.zig 拆分（纯搬移，行为逐字节一致）：typed RX drain 路径（drainTypedRx / shardDrainTypedRx 及 SPSC 变体）。
const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");
const runtime_lanes = @import("app_runtime_lanes.zig");
const runtime_context = @import("../core/runtime_context.zig");
const AppRuntime = @import("app_runtime.zig").AppRuntime;
const rx_envelope = @import("../../io/rx_envelope.zig");
const app_lane_mod = @import("app_io_lane.zig");
const rx_owner_command = @import("../datapath/rx_owner_command.zig");

const RX_PROTOCOL_LOCK_SLICE: usize = 8;

/// 消费本 App Runtime mailbox 接收的 typed RX envelope。
/// 当前 App Engine 获得一份 App 自有拷贝；源 AppRuntimeIo
/// 的 lease 在拷贝被接纳且源
/// handoff 提交之前始终保持权威。原始 PacketBuf/SHM 入站作为兜底。
pub fn drainTypedRx(self: *AppRuntime, now_ns: u64, budget: usize) !usize {
    if (self.lanes.rxSpscEnabled()) return shardDrainTypedRxSpsc(self, 0, now_ns, budget);
    const engine = self.protocol.context.protocolEngine() orelse return error.RuntimeNotReady;
    const owner_id = try self.protocol.context.enterConfiguredExecutionRetry(256);
    defer self.protocol.context.leaveExecution(owner_id) catch |err| {
        std.log.err("AppRuntime typed RX execution owner release failed app_id={} owner={} err={}", .{ self.app_id, owner_id, err });
    };
    self.retryRxResiduals();
    if (self.rx_residual_count != 0) return 0;
    const consumer_token = if (self.rx_consumer_token != runtime_context.RuntimeContext.RX_NO_CONSUMER)
        self.rx_consumer_token
    else if (self.app_shards.len > 0 and self.app_shards[0].rx_consumer_token != runtime_context.RuntimeContext.RX_NO_CONSUMER)
        self.app_shards[0].rx_consumer_token
    else
        try self.protocol.context.claimRxConsumer(self.rxConsumerId());
    self.rx_consumer_token = consumer_token;
    if (self.app_shards.len > 0) self.app_shards[0].rx_consumer_token = consumer_token;
    var consumed: usize = 0;
    var cloned: [config_mod.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined;
    var cloned_count: usize = 0;
    while (consumed < budget) {
        const envelope = (try self.protocol.context.popRxOwned(consumer_token)) orelse break;
        const source = self.lanes.sourceForBackendQueue(envelope.source_queue_id) catch |err| {
            if (self.lanes.sourceForBackendQueueAny(envelope.source_queue_id)) |stale_source| {
                if (!self.rollbackTypedRx(stale_source, &envelope)) return consumed;
            } else {
                _ = self.retainRxResidual(&envelope);
                return consumed;
            }
            std.log.warn("App Runtime typed RX lane unavailable app_id={} queue={} err={}", .{ self.app_id, envelope.source_queue_id, err });
            continue;
        };
        source.validateRxHandoff(&envelope, self.protocol.context.handle()) catch |err| {
            if (!self.rollbackTypedRx(source, &envelope)) return consumed;
            std.log.warn("App Runtime typed RX validation failed app_id={} queue={} err={}", .{ self.app_id, envelope.source_queue_id, err });
            continue;
        };
        const packet = envelope.packet orelse {
            if (!self.rollbackTypedRx(source, &envelope)) return consumed;
            continue;
        };
        if (consumed == 0) self.noteRxRingAge(envelope.descriptor.timestamp_ns, now_ns);
        const materialized = self.rxCargo(engine, packet) catch |err| {
            if (cloned_count != 0) {
                engine.ingestBatch(cloned[0..cloned_count], now_ns);
                cloned_count = 0;
            }
            if (!self.rollbackTypedRx(source, &envelope)) return consumed;
            if (err == error.OutOfMemory) return err;
            continue;
        };
        const cargo = materialized.cargo;
        if (materialized.adopted) {
            self.protocol.context.enqueueRxOwnerCommand(source, &envelope, .{ .commit = true }) catch |err| {
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                if (!self.rollbackTypedRx(source, &envelope)) return consumed;
                if (err == error.OutOfMemory) return err;
                continue;
            };
        } else {
            self.protocol.context.enqueueRxOwnerCommand(source, &envelope, .{ .commit = false }) catch |err| {
                engine.pool.free(cargo);
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                if (!self.rollbackTypedRx(source, &envelope)) return consumed;
                if (err == error.OutOfMemory) return err;
                continue;
            };
        }
        cloned[cloned_count] = cargo;
        cloned_count += 1;
        consumed += 1;
        if (cloned_count == cloned.len) {
            engine.ingestBatch(cloned[0..cloned_count], now_ns);
            cloned_count = 0;
        }
    }
    if (cloned_count != 0) engine.ingestBatch(cloned[0..cloned_count], now_ns);
    return consumed;
}

fn drainTypedRxSpsc(self: *AppRuntime, now_ns: u64, budget: usize) !usize {
    const engine = self.protocol.context.protocolEngine() orelse return error.RuntimeNotReady;
    const owner_id = try self.protocol.context.enterConfiguredExecutionRetry(256);
    defer self.protocol.context.leaveExecution(owner_id) catch |err| {
        std.log.err("AppRuntime SPSC RX execution owner release failed app_id={} owner={} err={}", .{ self.app_id, owner_id, err });
    };
    var consumed: usize = 0;
    var cloned: [config_mod.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined;
    var cloned_count: usize = 0;
    var admissions: [config_mod.GLOBAL_BATCH_SIZE]runtime_lanes.AppRuntimeBackendBindings.SpscPop = undefined;
    while (consumed < budget) {
        const n = self.lanes.popReservedRxBatchForShard(0, &self.rx_spsc_cursors[0], admissions[0..@min(admissions.len, budget - consumed)]);
        if (n == 0) break;
        for (admissions[0..n], 0..) |*admitted, admission_index| {
            const source = admitted.source;
            const envelope = &admitted.envelope;
            source.validateRxHandoff(envelope, self.protocol.context.handle()) catch {
                _ = self.rollbackTypedRx(source, envelope);
                continue;
            };
            const packet = envelope.packet orelse {
                _ = self.rollbackTypedRx(source, envelope);
                continue;
            };
            if (consumed == 0) self.noteRxRingAge(envelope.descriptor.timestamp_ns, now_ns);
            const materialized = self.rxCargo(engine, packet) catch |err| {
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                _ = self.rollbackTypedRx(source, envelope);
                if (err == error.OutOfMemory) {
                    for (admissions[admission_index + 1 .. n]) |*remaining| {
                        _ = self.rollbackTypedRx(remaining.source, &remaining.envelope);
                    }
                    return err;
                }
                continue;
            };
            const cargo = materialized.cargo;
            if (materialized.adopted) {
                self.protocol.context.enqueueRxOwnerCommand(source, envelope, .{ .commit = true }) catch {
                    if (cloned_count != 0) {
                        engine.ingestBatch(cloned[0..cloned_count], now_ns);
                        cloned_count = 0;
                    }
                    _ = self.rollbackTypedRx(source, envelope);
                    continue;
                };
            } else {
                self.protocol.context.enqueueRxOwnerCommand(source, envelope, .{ .commit = false }) catch {
                    engine.pool.free(cargo);
                    if (cloned_count != 0) {
                        engine.ingestBatch(cloned[0..cloned_count], now_ns);
                        cloned_count = 0;
                    }
                    _ = self.rollbackTypedRx(source, envelope);
                    continue;
                };
            }
            cloned[cloned_count] = cargo;
            cloned_count += 1;
            consumed += 1;
            if (cloned_count == cloned.len) {
                engine.ingestBatch(cloned[0..cloned_count], now_ns);
                cloned_count = 0;
            }
        }
    }
    if (cloned_count != 0) engine.ingestBatch(cloned[0..cloned_count], now_ns);
    return consumed;
}

/// drainTypedRx 的 per-shard 变体。作用于指定 shard 的
/// RuntimeContext（engine、RX mailbox、执行 owner）。源 lane
/// 的 rollback 与残留仍通过 AppRuntime 共享。
/// STAGE3: 与 shardDrainTypedRx 空轮快退条件等价的 inline 预检。
/// 空轮占比 99.3%,原每轮调用链(shardDrainTypedRx→Spsc→SpscWithCargo)
/// 的空检查曾占 daemon 指令 ~8%;循环层先做此单原子读预检,空则免调用。
pub inline fn shardHasTypedRxPending(self: *const AppRuntime, shard_index: usize) bool {
    if (self.lanes.rxSpscEnabled()) {
        return self.lanes.rxSpscReadyDepthForShard(shard_index) != 0;
    }
    if (self.rx_residual_count != 0) return true;
    if (shard_index >= self.app_shards.len) return false;
    const context = self.app_shards[shard_index].protocol.context;
    return context.rxDepth() != 0;
}

pub fn shardDrainTypedRx(self: *AppRuntime, shard_index: usize, now_ns: u64, budget: usize) !usize {
    const shard = &self.app_shards[shard_index];
    if (self.lanes.rxSpscEnabled()) return shardDrainTypedRxSpsc(self, shard_index, now_ns, budget);
    const context = shard.protocol.context;
    const engine = context.protocolEngine() orelse return error.RuntimeNotReady;
    // rxDepth() 是原子 mailbox 快照。空快照只是
    // 提示，生产者在此检查上竞争时会由 worker 的
    // 下一次唤醒/轮次处理；这里避免协议锁可消除
    // RX 入站与 IO-worker send() 之间常见的空轮争用。
    if (self.rx_residual_count == 0 and context.rxDepth() == 0) return 0;
    const owner_id = try context.enterConfiguredExecutionRetry(256);
    defer context.leaveExecution(owner_id) catch |err| {
        std.log.err("AppRuntime shard typed RX execution owner release failed app_id={} shard={} owner={} err={}", .{ self.app_id, shard_index, owner_id, err });
    };
    // RX 入站在协议锁下会修改 Engine（timer/rtx/session 状态），
    // 而 IO-worker 的 TX 路径 send() 也会修改同一 Engine。保持
    // 每次 Engine 访问都持锁，但在小切片之间释放，
    // 避免 RX 突发独占 send/drive 而阻塞全部 512 个包。
    self.app_shards[shard_index].protocol.lockProtocol();
    var protocol_locked = true;
    defer if (protocol_locked) self.app_shards[shard_index].protocol.unlockProtocol();
    self.retryRxResiduals();
    if (self.rx_residual_count != 0) return 0;
    const consumer_token = if (shard.rx_consumer_token != runtime_context.RuntimeContext.RX_NO_CONSUMER)
        shard.rx_consumer_token
    else
        try context.claimRxConsumer(shard.rxConsumerId());
    shard.rx_consumer_token = consumer_token;
    var consumed: usize = 0;
    var cloned: [RX_PROTOCOL_LOCK_SLICE]*zlink.buffer.PacketBuf = undefined;
    var cloned_count: usize = 0;
    while (consumed < budget) {
        const envelope = (try context.popRxOwned(consumer_token)) orelse break;
        const source = self.lanes.sourceForBackendQueue(envelope.source_queue_id) catch |err| {
            if (self.lanes.sourceForBackendQueueAny(envelope.source_queue_id)) |stale_source| {
                if (!self.rollbackTypedRx(stale_source, &envelope)) return consumed;
            } else {
                _ = self.retainRxResidual(&envelope);
                return consumed;
            }
            std.log.warn("App Runtime shard typed RX lane unavailable app_id={} shard={} queue={} err={}", .{ self.app_id, shard_index, envelope.source_queue_id, err });
            continue;
        };
        source.validateRxHandoff(&envelope, context.handle()) catch |err| {
            if (!self.rollbackTypedRx(source, &envelope)) return consumed;
            std.log.warn("App Runtime shard typed RX validation failed app_id={} shard={} queue={} err={}", .{ self.app_id, shard_index, envelope.source_queue_id, err });
            continue;
        };
        const packet = envelope.packet orelse {
            if (!self.rollbackTypedRx(source, &envelope)) return consumed;
            continue;
        };
        if (consumed == 0) self.noteRxRingAge(envelope.descriptor.timestamp_ns, now_ns);
        const materialized = self.rxCargo(engine, packet) catch |err| {
            if (cloned_count != 0) {
                engine.ingestBatch(cloned[0..cloned_count], now_ns);
                cloned_count = 0;
            }
            if (!self.rollbackTypedRx(source, &envelope)) return consumed;
            if (err == error.OutOfMemory) return err;
            continue;
        };
        const cargo = materialized.cargo;
        if (materialized.adopted) {
            context.enqueueRxOwnerCommand(source, &envelope, .{ .commit = true }) catch |err| {
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                if (!self.rollbackTypedRx(source, &envelope)) return consumed;
                if (err == error.OutOfMemory) return err;
                continue;
            };
        } else {
            context.enqueueRxOwnerCommand(source, &envelope, .{ .commit = false }) catch |err| {
                engine.pool.free(cargo);
                if (cloned_count != 0) {
                    engine.ingestBatch(cloned[0..cloned_count], now_ns);
                    cloned_count = 0;
                }
                if (!self.rollbackTypedRx(source, &envelope)) return consumed;
                if (err == error.OutOfMemory) return err;
                continue;
            };
        }
        cloned[cloned_count] = cargo;
        cloned_count += 1;
        consumed += 1;
        if (cloned_count == cloned.len) {
            engine.ingestBatch(cloned[0..cloned_count], now_ns);
            cloned_count = 0;
            self.app_shards[shard_index].protocol.unlockProtocol();
            protocol_locked = false;
            if (consumed < budget) {
                self.app_shards[shard_index].protocol.lockProtocol();
                protocol_locked = true;
            }
        }
    }
    if (cloned_count != 0) {
        if (self.rx_ingest_diag_count < 16) {
            const packet = cloned[0];
            const data = packet.buf_addr + packet.data_off;
            self.rx_ingest_diag_count += 1;
            std.log.warn("APP_RX_INGEST_DIAG app_id={} shard={} engine=0x{x} count={} off={} len={} buf_len={} bytes={x}", .{
                self.app_id,
                shard_index,
                @intFromPtr(engine),
                cloned_count,
                packet.data_off,
                packet.data_len,
                packet.buf_len,
                data[0..@min(@as(usize, packet.data_len), @as(usize, 64))],
            });
        }
        engine.ingestBatch(cloned[0..cloned_count], now_ns);
    }
    return consumed;
}

pub fn shardDrainTypedRxSpsc(self: *AppRuntime, shard_index: usize, now_ns: u64, budget: usize) !usize {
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
    // SPSC 路径不会写入 RuntimeContext.rxDepth()。改用
    // 其 lane 本地快照以避免空轮获取协议锁；
    // 生产者在竞争该提示时会唤醒下一 worker 轮次。
    if (self.lanes.rxSpscReadyDepthForShard(shard_index) == 0) {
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
