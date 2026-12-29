//! 从 AppProtocolRuntime 拆出的 App 协议 I/O 路径。
const std = @import("std");
const util = @import("../../common/util.zig");
const completion = @import("../../core/completion.zig");
const session_mod = @import("../../core/session.zig");
const engine_factory = @import("../core/protocol_engine_factory.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const identity = @import("../core/object_identity.zig");
const app_handle = @import("app_handle.zig");
const lock_metrics = @import("../core/protocol_lock_metrics.zig");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const mpsc_queue = @import("../core/mpsc_queue.zig");
const protocol_reclaim = @import("../datapath/protocol_reclaim.zig");
const protocol_command_lane = @import("../datapath/protocol_command_lane.zig");
const uds_app = @import("../../ipc/uds/app.zig");
const uds_state = @import("../../ipc/uds/state.zig");
const lent_tx_mod = @import("../datapath/lent_tx_queue.zig");
const swallowed = @import("../../common/swallowed.zig");
const protocol_types = @import("app_protocol_types.zig");
const SendLentResult = protocol_types.SendLentResult;
const connKey = protocol_types.connKey;
const PROTOCOL_EVENT_LOCK_SLICE = protocol_types.PROTOCOL_EVENT_LOCK_SLICE;
const PROTOCOL_COMMAND_BATCH_CAPACITY = protocol_types.PROTOCOL_COMMAND_BATCH_CAPACITY;
const PROTOCOL_COMMAND_LOCK_SLICE = protocol_types.PROTOCOL_COMMAND_LOCK_SLICE;
const DEFERRED_EVENT_CAPACITY = protocol_types.DEFERRED_EVENT_CAPACITY;

pub fn driveWithBudget(self: anytype, now_ns: u64, budget: usize) !void {
    if (!self.isActive()) return error.RuntimeNotReady;
    const owner_id = try self.context.enterConfiguredExecutionRetry(128);
    defer self.context.leaveExecution(owner_id) catch |err| {
        std.log.err("AppProtocolRuntime drive execution owner release failed owner={} err={}", .{ owner_id, err });
    };

    var remaining = budget;
    var advance = true;
    while (remaining != 0) {
        var batch: [256]completion.Completion = undefined;
        var batch_count: usize = 0;

        self.lockProtocol();
        if (advance) {
            const time_budget_ns = @as(u64, self.cfg.advance_time_budget_us) * std.time.ns_per_us;
            self.context.advanceWithTimeBudget(now_ns, @max(@as(usize, self.cfg.timer_budget), 1), time_budget_ns) catch |err| {
                self.unlockProtocol();
                return err;
            };
            const signal_budget = @min(remaining, PROTOCOL_EVENT_LOCK_SLICE);
            const signal_count = self.drainEngineSignalsBoundedLocked(signal_budget) catch |err| {
                self.unlockProtocol();
                return err;
            };
            remaining -= @min(signal_count, remaining);
            advance = false;
        }
        if (self.completion_fn != null and remaining != 0) {
            const batch_limit = @min(batch.len, remaining);
            while (batch_count < batch_limit) : (batch_count += 1) {
                batch[batch_count] = self.pollCompletion() orelse break;
            }
            remaining -= batch_count;
        }
        self.unlockProtocol();

        // Completion sink 可能调用 recv/recvPacket，从而重新获取协议锁。
        // 绝不可在持有该锁时调用外部 sink；先前的实现曾在 recv_ready 上死锁。
        if (self.completion_fn) |callback| {
            const user_data = self.completion_user_data orelse return error.CompletionSinkUnavailable;
            for (batch[0..batch_count]) |event| callback(user_data, event);
        }
        if (batch_count == 0) break;
    }
}

pub fn acceptLocked(self: anytype, handle: u64) !u64 {
    const listener_id = try self.decodeObject(handle, .listener);
    const listener = self.context.sessions.getListener(listener_id) orelse return error.BadFd;
    const conn_id = self.context.sessions.accept(listener_id) orelse blk: {
        // SYN-cookie 完成由 App zlink listener 入队，而非兼容 SessionTable。
        // 从 Engine 拉取它，并在返回 ABI 前物化 App 自有的 session。
        const engine = self.context.protocolEngine() orelse return error.BadFd;
        var zconn: ?zlink.ConnHandle = null;
        if (listener.zlink_listener) |zl| {
            while (true) {
                const c = engine.accept(zl) catch |err| switch (err) {
                    error.NotFound, error.WouldBlock => null,
                    else => return err,
                };
                if (c) |conn_h| {
                    if (self.context.sessions.conn_by_zlink_slot.contains(conn_h.slot)) {
                        continue;
                    }
                    zconn = conn_h;
                }
                break;
            }
        }
        if (zconn == null and listener.zlink_listener6 != null) {
            const zl6 = listener.zlink_listener6.?;
            while (true) {
                const c = engine.accept(zl6) catch |err| switch (err) {
                    error.NotFound, error.WouldBlock => null,
                    else => return err,
                };
                if (c) |conn_h| {
                    if (self.context.sessions.conn_by_zlink_slot.contains(conn_h.slot)) {
                        continue;
                    }
                    zconn = conn_h;
                }
                break;
            }
        }
        const active_zconn = zconn orelse return error.WouldBlock;
        const accepted = try self.context.sessions.createAcceptedConn(
            active_zconn.slot,
            @intCast(self.app.slot),
            listener_id,
            listener.port,
        );
        errdefer self.context.sessions.destroyConn(accepted);
        try self.context.sessions.bindZlinkConn(accepted, active_zconn);
        if (self.context.sessions.getConn(accepted)) |session| {
            session.markConnected();
            session.flags.accept_queued = true;
        }
        break :blk accepted;
    };
    const conn = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
    if (conn.zlink_conn == null) {
        const engine = self.context.protocolEngine() orelse return error.BadFd;
        var zconn_opt: ?zlink.ConnHandle = null;
        if (listener.zlink_listener) |zl| {
            zconn_opt = engine.accept(zl) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
        }
        if (zconn_opt == null and listener.zlink_listener6 != null) {
            zconn_opt = engine.accept(listener.zlink_listener6.?) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
        }
        const zconn = zconn_opt orelse return error.WouldBlock;
        try self.context.sessions.bindZlinkConn(conn_id, zconn);
    }
    if (conn.state != .connected) {
        conn.markConnected();
    }
    if (conn.zlink_conn) |zconn| {
        const had_recv = try self.replayDeferredEventsForConn(zconn, conn_id);
        if (!had_recv) {
            if (self.context.protocolEngine()) |engine| {
                if (conn.flags.rx_ready or engine.hasReadablePackets(zconn)) {
                    conn.flags.rx_ready = true;
                    conn.noteDelivery(.recv_ready);
                    try self.context.sessions.pushCompletion(.{
                        .typ = .recv_ready,
                        .worker = @intCast(self.app.slot),
                        .conn_id = conn_id,
                        .listener_id = conn.listener_id,
                    });
                    uds_state.markRetryWork(@intCast(self.app.slot));
                    uds_state.signalRetryWork();
                }
            }
        }
    }
    return self.opaqueObject(.conn, conn_id);
}

pub fn sendToLockedWithIdentity(self: anytype, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8, retry_handle: ?*u64) !usize {
    var zconn_opt: ?zlink.ConnHandle = null;
    var conn_id_found: ?u64 = null;

    if (handle_or_port >= 0xFFFF_0000_0000_0000) {
        const cid = self.decodeConn(handle_or_port) catch return error.BadFd;
        const conn = self.context.sessions.getConn(cid) orelse return error.BadFd;
        if (conn.protocol != .udp or conn.state == .closed) return error.BadFd;
        zconn_opt = conn.zlink_conn orelse return error.BadFd;
        conn_id_found = cid;
    }

    if (zconn_opt == null) {
        const port: u16 = @truncate(handle_or_port & 0xFFFF);
        for (self.udp_ports.items()) |entry| {
            if (entry.port == port or port == 0) {
                if (self.context.sessions.getConn(entry.conn_id)) |conn| {
                    zconn_opt = conn.zlink_conn;
                    conn_id_found = entry.conn_id;
                    break;
                }
            }
        }
    }

    const zconn = zconn_opt orelse {
        std.log.err("AppProtocolRuntime.sendTo: unable to find UDP zconn for handle_or_port=0x{x}", .{handle_or_port});
        return error.BadFd;
    };

    const engine = self.context.protocolEngine() orelse return error.NotSupported;
    const n = engine.sendTo(zconn, dst_ip, dst_port, data) catch |err| blk: {
        if (err == error.ArpIncomplete) {
            @import("../core/arp_preload.zig").preloadFromKernel(engine, self.arp_iface);
            break :blk engine.sendTo(zconn, dst_ip, dst_port, data) catch |retry_err| {
                if (retry_err == error.ArpIncomplete) {
                    if (retry_handle) |out| {
                        if (conn_id_found) |cid| out.* = self.opaqueObject(.conn, cid) catch 0;
                    }
                    self.requestUdpNeighborLocked(engine, dst_ip);
                } else {
                    std.log.err("[ENGINE_SENDTO_ERR] after preload err={any}", .{retry_err});
                }
                return retry_err;
            };
        }
        if (err != error.NoMem and err != error.WouldBlock) {
            std.log.err("[ENGINE_SENDTO_ERR] handle_or_port=0x{x} dst_ip={x} dst_port={} err={any}", .{ handle_or_port, dst_ip, dst_port, err });
        }
        return err;
    };
    if (conn_id_found) |cid| {
        try self.context.sessions.noteSend(cid, n);
    }
    return n;
}

pub fn sendLentLocked(self: anytype, app: *uds_app.App, handle: u64, chunk_idx: u32, generation: u32, data: []const u8) !SendLentResult {
    const conn_id = self.decodeConn(handle) catch |err| {
        std.log.err("AppProtocolRuntime.sendLentLocked decodeConn failed handle=0x{x} err={any}", .{ handle, err });
        return error.BadFd;
    };
    return sendLentResolvedLocked(self, app, conn_id, chunk_idx, generation, data);
}

/// shard-direct 消费端已解析连接：跳过二次 decode，语义与 sendLentLocked 相同。
pub fn sendLentResolvedLocked(self: anytype, app: *uds_app.App, conn_id: u64, chunk_idx: u32, generation: u32, data: []const u8) !SendLentResult {
    const session = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
    const zconn = session.zlink_conn orelse return error.BadFd;
    const engine = self.context.protocolEngine() orelse return error.NotSupported;

    const af_xdp = @import("../../backend/af_xdp/main.zig");
    const queue_count = @max(self.cfg.af_xdp_queue_count, 1);
    const lend_queue = @as(u32, self.shard_index) % queue_count;
    const physical_queue = @import("../../backend/af_xdp/lend_queue.zig").physical(self.cfg.af_xdp_queue, queue_count, lend_queue) orelse return error.BackendUnavailable;
    const base = af_xdp.getLendChunkBase(physical_queue);
    const count = af_xdp.getLendChunkCount(physical_queue);
    if (count == 0) return error.NotSupported;
    if (chunk_idx < base or chunk_idx >= base + count) {
        std.log.err("AppProtocolRuntime.sendLentLocked chunk out of lend range chunk={} base={} count={} queue={}", .{ chunk_idx, base, count, lend_queue });
        return error.BadFd;
    }
    const umem = af_xdp.getLendUmemSlice(physical_queue) orelse return error.BackendUnavailable;
    const header = app.shm_pool.header;
    if (lend_queue >= header.lend_queue_count or lend_queue >= zabi.shm_pool.MAX_AF_XDP_QUEUES) return error.BadFd;
    const geom = &header.lend_queues[lend_queue];
    if (!validLentAppPayload(app.app_id, geom.chunk_base, geom.chunk_count, base, count, chunk_idx, umem, data)) return error.BadFd;
    const chunk_off = @as(usize, chunk_idx) * 4096;
    if (chunk_off + 4096 > umem.len) return error.BadFd;
    return sendLentValidatedLocked(self, app, conn_id, zconn, engine, chunk_idx, generation, lend_queue, physical_queue, umem, chunk_off, data);
}

/// shard-direct 消费端已在 `LentGeometry` 内完成几何/应用分区与切片边界校验：
/// 复用解析结果，跳过重复的配置读取、物理队列映射与 `validLentAppPayload`。
pub fn sendLentPreparedLocked(
    self: anytype,
    app: *uds_app.App,
    conn_id: u64,
    chunk_idx: u32,
    generation: u32,
    lend_queue: u32,
    physical_queue: u32,
    umem: []u8,
    data: []const u8,
) !SendLentResult {
    const session = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
    const zconn = session.zlink_conn orelse return error.BadFd;
    const engine = self.context.protocolEngine() orelse return error.NotSupported;
    if (lend_queue >= zabi.shm_pool.MAX_AF_XDP_QUEUES) return error.BadFd;
    const chunk_off = @as(usize, chunk_idx) * 4096;
    if (chunk_off + 4096 > umem.len) return error.BadFd;
    return sendLentValidatedLocked(self, app, conn_id, zconn, engine, chunk_idx, generation, lend_queue, physical_queue, umem, chunk_off, data);
}

fn sendLentValidatedLocked(
    self: anytype,
    app: *uds_app.App,
    conn_id: u64,
    zconn: zlink.ConnHandle,
    engine: *zlink.Engine,
    chunk_idx: u32,
    generation: u32,
    lend_queue: u32,
    physical_queue: u32,
    umem: []u8,
    chunk_off: usize,
    data: []const u8,
) !SendLentResult {
    // 在 sendExternal 推进 TCP 状态或在该借出 chunk 内移动载荷之前，
    // 先检查归属与邮箱容量。
    const global_runtime = @import("../core/init.zig").getOrNull() orelse return error.BackendUnavailable;
    const owner = global_runtime.shardForQueue(physical_queue) orelse return error.BackendUnavailable;
    if (owner.app_lent_mailbox.depth() >= lent_tx_mod.LENT_MAILBOX_CAPACITY) return error.WouldBlock;

    if (!app.shm_pool.transitionChunkState(lend_queue, chunk_idx, generation, .app_borrowed, .protocol_owned, @truncate(app.app_id), app.appGeneration())) return error.AlreadyClaimed;
    const chunk_buf = umem[chunk_off .. chunk_off + 4096];

    if (!app.retainProducer()) {
        _ = app.shm_pool.transitionChunkState(lend_queue, chunk_idx, generation, .protocol_owned, .app_borrowed, @truncate(app.app_id), app.appGeneration());
        return error.BadFd;
    }
    var retained = true;
    defer if (retained) app.releaseProducer();

    const frame_len = engine.sendExternal(zconn, chunk_buf, data) catch |err| {
        if (err == error.NotSupported) {
            // 单个借出 chunk 无法承载拆分式 TCP 发送。拷贝路径报告载荷
            // 字节，因此 drain 可按序保留并重试该借出描述符未发送的剩余部分。
            const copy_res = self.sendResolvedLocked(conn_id, data);
            _ = app.shm_pool.transitionChunkState(lend_queue, chunk_idx, generation, .protocol_owned, .app_borrowed, @truncate(app.app_id), app.appGeneration());
            const copy_sent = copy_res catch |copy_err| return copy_err;
            return SendLentResult{
                .bytes = copy_sent,
                .transferred_ownership = false,
            };
        }
        _ = app.shm_pool.transitionChunkState(lend_queue, chunk_idx, generation, .protocol_owned, .app_borrowed, @truncate(app.app_id), app.appGeneration());
        return err;
    };
    const bytes_sent: u64 = @intCast(frame_len);

    // 投递到 lend_queue owner。owner 直接把 chunk 提交到其
    // engine TX ring。竞态下投递失败时，TCP 已持有 RTX 镜像；
    // 返回 payload 长度让 drain 归还 chunk，避免重发同一序号。
    const item = lent_tx_mod.LentTxItem{
        .app = app,
        .chunk_idx = chunk_idx,
        .logical_queue = lend_queue,
        .generation = generation,
        .app_id = @truncate(app.app_id),
        .app_generation = app.appGeneration(),
        .frame_len = @intCast(frame_len),
        .l2_len = 14,
        .l3_len = if (chunk_buf[14] == 0x45) @as(u8, 20) else @as(u8, 40),
        .l4_len = 20,
        .ol_flags = 0,
    };
    if (!publishLentAndWake(owner, item, uds_state.wakeShard)) {
        // 竞争的生产者在预检查后填满了邮箱。TCP 已接受这些字节并持有
        // RTX 镜像；报告载荷已接受并归还这个未使用的借出 chunk。
        _ = app.shm_pool.transitionChunkState(lend_queue, chunk_idx, generation, .protocol_owned, .app_borrowed, @truncate(app.app_id), app.appGeneration());
        self.context.sessions.noteSend(conn_id, data.len) catch {
            swallowed.note(.runtime_best_effort);
        };
        return SendLentResult{
            .bytes = data.len,
            .transferred_ownership = false,
        };
    }
    retained = false;
    self.context.sessions.noteSend(conn_id, data.len) catch {
        swallowed.note(.runtime_best_effort);
    };
    return SendLentResult{
        .bytes = bytes_sent,
        .transferred_ownership = true,
    };
}

pub fn processEvent(self: anytype, event: zlink.Event) !?completion.Completion {
    if (event.l4_proto == .udp) {
        std.log.debug("[PROCESS_EVENT] shard={} typ={any} conn={any} l4={any}", .{ self.shard_index, event.typ, event.conn, event.l4_proto });
    }
    const listener_id = if (event.listener) |listener| self.context.sessions.lookupListenerByZlink(listener) else null;
    if (event.typ == .accept_ready) {
        const listener = listener_id orelse blk: {
            var iter = self.listeners.valueIterator();
            if (iter.next()) |first_listener| break :blk first_listener.*;
            break :blk null;
        } orelse return null;
        return .{
            .typ = .accept_ready,
            .worker = @intCast(self.app.slot),
            .listener_id = listener,
        };
    }
    if (event.conn) |zconn| {
        if (self.context.sessions.lookupConnByZlink(zconn)) |conn_id| {
            const session = self.context.sessions.getConn(conn_id) orelse return null;
            // close() 保留 SessionTable 槽与不透明绑定直到 daemon 侧回收。
            // 在该 close 之前已入队的非终态事件已过期，不得变成新的
            // App recv/send 完成事件。
            if (session.state == .closed and
                event.typ != .closed and event.typ != .reset and event.typ != .err)
            {
                return null;
            }
            return switch (event.typ) {
                .connected => blk: {
                    session.markConnected();
                    break :blk .{ .typ = .connected, .worker = @intCast(self.app.slot), .conn_id = conn_id, .listener_id = session.listener_id };
                },
                .recv_ready => .{ .typ = .recv_ready, .worker = @intCast(self.app.slot), .conn_id = conn_id, .listener_id = session.listener_id },
                .send_ready => .{ .typ = .send_ready, .worker = @intCast(self.app.slot), .conn_id = conn_id, .listener_id = session.listener_id },
                .closed => blk: {
                    session.markClosed();
                    self.context.sessions.pushStale(@intCast(conn_id));
                    if (session.zlink_conn) |zc| {
                        if (self.context.protocolEngine()) |engine| {
                            engine.purgeConn(zc);
                        }
                        self.context.sessions.unbindZlinkConn(conn_id);
                    }
                    break :blk .{ .typ = .closed, .worker = @intCast(self.app.slot), .conn_id = conn_id, .listener_id = session.listener_id };
                },
                .reset => blk: {
                    session.markClosed();
                    self.context.sessions.pushStale(@intCast(conn_id));
                    if (session.zlink_conn) |zc| {
                        if (self.context.protocolEngine()) |engine| {
                            engine.purgeConn(zc);
                        }
                        self.context.sessions.unbindZlinkConn(conn_id);
                    }
                    break :blk .{ .typ = .reset, .worker = @intCast(self.app.slot), .conn_id = conn_id, .listener_id = session.listener_id };
                },
                .err => blk: {
                    session.markClosed();
                    self.context.sessions.pushStale(@intCast(conn_id));
                    if (session.zlink_conn) |zc| {
                        if (self.context.protocolEngine()) |engine| {
                            engine.purgeConn(zc);
                        }
                        self.context.sessions.unbindZlinkConn(conn_id);
                    }
                    break :blk .{ .typ = .err, .worker = @intCast(self.app.slot), .conn_id = conn_id, .listener_id = session.listener_id };
                },
                else => null,
            };
        }
        // 连接尚未被 accept（zconn 未绑定到 session）
        const key = connKey(zconn);
        if (event.typ == .closed or event.typ == .reset or event.typ == .err) {
            // 若对端在 App accept 之前已关闭/重置，则从 Engine 中清除该连接！
            if (self.context.protocolEngine()) |engine| {
                engine.purgeConn(zconn);
            }
            _ = self.deferred_events.remove(key);
            return null;
        }

        if (event.typ == .connected or event.typ == .recv_ready or event.typ == .send_ready) {
            const gop = try self.deferred_events.getOrPut(key);
            if (!gop.found_existing) {
                gop.value_ptr.* = .{};
            }
            switch (event.typ) {
                .connected => {
                    gop.value_ptr.connected = true;
                    if (event.listener) |l| gop.value_ptr.listener = l;
                },
                .recv_ready => gop.value_ptr.recv_ready = true,
                .send_ready => gop.value_ptr.send_ready = true,
                else => {},
            }
            if (event.typ == .connected or event.typ == .recv_ready) {
                const l_id = listener_id orelse blk: {
                    if (self.context.protocolEngine()) |engine| {
                        if (engine.sessions.getByConnHandle(zconn)) |s| {
                            if (self.listeners.get(s.key.local_port)) |l| {
                                break :blk l;
                            }
                        }
                    }
                    var iter = self.listeners.valueIterator();
                    if (iter.next()) |first_listener| break :blk first_listener.*;
                    break :blk null;
                };
                if (l_id) |target_listener| {
                    return .{
                        .typ = .accept_ready,
                        .worker = @intCast(self.app.slot),
                        .listener_id = target_listener,
                    };
                }
            }
        }
        return null;
    }
    return null;
}

/// 校验 App 的 lend 分区恰好匹配物理队列分配，供普通与预解析发送共用。
pub fn validLentAppGeometry(app_id: u32, app_base: u64, app_count: u32, backend_base: u32, backend_count: u32) bool {
    if (app_id == 0 or app_id > uds_state.MAX_APPS) return false;
    const per_app = backend_count / uds_state.MAX_APPS;
    const expected_base = @as(u64, backend_base) + @as(u64, app_id - 1) * per_app;
    return app_base == expected_base and app_count == per_app and zabi.shm_pool.validLendGeometry(app_base, app_count);
}

pub fn validLentAppPayload(app_id: u32, app_base: u64, app_count: u32, backend_base: u32, backend_count: u32, chunk: u32, umem: []u8, data: []const u8) bool {
    if (!validLentAppGeometry(app_id, app_base, app_count, backend_base, backend_count)) return false;
    if (chunk < app_base or chunk - app_base >= app_count) return false;
    const chunk_size: usize = @import("../../backend/af_xdp/umem.zig").UMEM_CHUNK_SIZE;
    const chunk_start = std.math.mul(usize, chunk, chunk_size) catch return false;
    const chunk_end = std.math.add(usize, chunk_start, chunk_size) catch return false;
    if (chunk_end > umem.len or zabi.ipc.UMEM_HEADROOM > chunk_size) return false;
    const base = @intFromPtr(umem.ptr);
    const first = std.math.add(usize, base, chunk_start + zabi.ipc.UMEM_HEADROOM) catch return false;
    const end = std.math.add(usize, base, chunk_end) catch return false;
    const addr = @intFromPtr(data.ptr);
    return addr >= first and addr <= end and data.len <= end - addr;
}

pub fn publishLentAndWake(owner: anytype, item: anytype, wake: anytype) bool {
    if (!owner.app_lent_mailbox.push(item)) return false;
    // 物理属主可能已阻塞在 poll 中。先发布工作再唤醒其分片，
    // 使睡眠转换不会把它搁置。
    wake(owner.shard_idx);
    return true;
}

pub fn replayDeferredEventsForConn(self: anytype, zconn: zlink.ConnHandle, conn_id: u64) !bool {
    const key = connKey(zconn);
    if (self.deferred_events.fetchRemove(key)) |entry| {
        const mask = entry.value;
        const session = self.context.sessions.getConn(conn_id) orelse return false;
        if (session.state == .closed) return false;

        var pushed = false;
        if (mask.connected) {
            session.markConnected();
            session.noteDelivery(.connected);
            try self.context.sessions.pushCompletion(.{
                .typ = .connected,
                .worker = @intCast(self.app.slot),
                .conn_id = conn_id,
                .listener_id = session.listener_id,
            });
            pushed = true;
        }
        if (mask.recv_ready) {
            session.flags.rx_ready = true;
            session.noteDelivery(.recv_ready);
            try self.context.sessions.pushCompletion(.{
                .typ = .recv_ready,
                .worker = @intCast(self.app.slot),
                .conn_id = conn_id,
                .listener_id = session.listener_id,
            });
            pushed = true;
        }
        if (mask.send_ready) {
            session.flags.tx_ready = true;
            session.noteDelivery(.send_ready);
            try self.context.sessions.pushCompletion(.{
                .typ = .send_ready,
                .worker = @intCast(self.app.slot),
                .conn_id = conn_id,
                .listener_id = session.listener_id,
            });
            pushed = true;
        }
        if (pushed) {
            uds_state.markRetryWork(@intCast(self.app.slot));
            uds_state.signalRetryWork();
        }
        return mask.recv_ready;
    }
    return false;
}

pub fn closeLocked(self: anytype, handle: u64) !void {
    const binding = app_handle.global().resolve(handle) orelse return error.BadFd;
    if (!binding.runtime.same(self.app)) return error.BadFd;
    switch (binding.object_type) {
        .listener => {
            const listener = self.context.sessions.getListener(binding.local_id) orelse return error.BadFd;
            _ = self.listeners.remove(listener.port);
            self.context.sessions.destroyListener(binding.local_id);
            app_handle.global().unbindObject(self.app, .listener, self.shard_index, binding.local_id);
        },
        .conn => {
            const conn = self.context.sessions.getConn(binding.local_id) orelse return error.BadFd;
            if (conn.zlink_conn) |zconn| {
                if (self.context.protocolEngine()) |engine| {
                    engine.close(zconn) catch {
                        engine.purgeConn(zconn);
                    };
                }
                _ = self.deferred_events.remove(connKey(zconn));
            }
            if (conn.physical_protocol_registration) {
                conn.physical_protocol_registration = false;
            }
            if (conn.protocol == .udp) self.udp_ports.removeConn(@intCast(binding.local_id));
            // 保留 SessionTable 槽与不透明能力凭据，直到
            // reclaimClosedConns() 观测到终态投递或其有界超时。
            // App worker 的 recv_ready 事件是值完成事件，此处可能仍在途。
            conn.markClosed();
            self.context.sessions.pushStale(@intCast(binding.local_id));
        },
    }
}

pub fn recvCopyForPendingEvent(self: anytype, handle: u64, out: []u8) !usize {
    self.lockProtocol();
    defer self.unlockProtocol();
    const conn_id = self.decodeConn(handle) catch |err| {
        if (isStaleRecvError(err)) return error.Closed;
        self.sampleRecvCopyFailure("decode", handle, null, err, null);
        return err;
    };
    const session = self.context.sessions.getConn(conn_id) orelse {
        return error.Closed;
    };
    if (session.state == .closed) return error.Closed;
    const zconn = session.zlink_conn orelse {
        return error.Closed;
    };
    const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
    const packet = engine.recvPacket(zconn) catch |err| {
        if (isStaleRecvError(err)) return error.Closed;
        self.sampleRecvCopyFailure("engine_recv", handle, conn_id, err, null);
        return err;
    };
    var release_packet = true;
    defer if (release_packet) engine.releaseRxPacket(packet);
    if (packet.refcnt == 0) {
        self.sampleRecvCopyFailure("packet_released", handle, conn_id, error.Closed, packet);
        release_packet = false;
        return error.Closed;
    }
    if (!engine.getPool().validatePacketData(packet) and packet.free_cb == null) {
        const err = error.BadFd;
        self.sampleRecvCopyFailure("packet_validate", handle, conn_id, err, packet);
        return err;
    }
    const bytes = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
    const count = @min(bytes.len, out.len);
    @memcpy(out[0..count], bytes[0..count]);
    try self.context.sessions.noteRecv(conn_id, count);
    return count;
}

pub fn isStaleRecvError(err: anyerror) bool {
    return err == error.BadFd or err == error.NotFound or err == error.Closed or err == error.Reset;
}
