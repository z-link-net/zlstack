//! worker_event_dispatch.zig — AppRuntimeWorker 协议事件消费与控制面派发
//!
//! 将 zlink.Event（accept_ready, connected, recv_ready, send_ready, closed, reset, err）
//! 消费并映射到 SessionTable 会话状态流转与 completion.Completion 投递。
//! 实现控制面事件派发与 worker_loop 数据面驱动（TX flush / RX ingest）的严格解耦。

const std = @import("std");
const zlink = @import("zlink");
const completion = @import("../../core/completion.zig");
const trace = @import("../../observability/trace.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;
const worker_util = @import("worker_util.zig");
const monotonicNowNs = worker_util.monotonicNowNs;
const uds_state = @import("../../ipc/uds/state.zig");
const conn_state = @import("../../ipc/uds/state_conn.zig");

/// 排空 engine 事件并按类型推进 worker 会话状态。
/// 返回累计处理的事件数。
pub fn drainEngineSignals(self: *AppRuntimeWorker, budget: usize) !usize {
    const engine = self.protocolEngine() orelse return 0;
    if (budget == 0) return 0;
    var total_drained: usize = 0;
    while (total_drained < budget) {
        const event_cap = @min(self.zlink_events.len, budget - total_drained);
        const n = engine.pollEvents(self.zlink_events[0..event_cap]);
        if (n == 0) break;
        var batch_count: usize = 0;
        for (self.zlink_events[0..n]) |ev| {
            // 流水线计数器：按事件类型分类计数
            // 使用 zlink.EventType 直接匹配（zabi.EventType 的整数值不同）
            switch (ev.typ) {
                .accept_ready => {
                    self.pc_batch.incTcpSyn();
                    self.pc_batch.incListenerMatch();
                    self.pc_batch.incAcceptReadyDrained();
                },
                .connected => self.pc_batch.incConnectedDrained(),
                .recv_ready => self.pc_batch.incRecvReadyDrained(),
                .closed => self.pc_batch.incClosedDrained(),
                else => {},
            }
            if (try processSingleEvent(self, ev)) |comp| {
                switch (comp.typ) {
                    .accept_ready => self.pc_batch.incAcceptCompletionPushed(),
                    .connected => self.pc_batch.incConnectedCompletionPushed(),
                    else => {},
                }
                self.stack_comps[batch_count] = comp;
                batch_count += 1;
            } else {
                std.log.debug("drainEngineSignals: worker={} processSingleEvent returned NULL for ev.typ={any}", .{ self.worker_id, ev.typ });
            }
        }
        if (batch_count > 0) {
            self.sessionTable().pushCompletionBatch(self.stack_comps[0..batch_count]) catch |err| {
                pipeline.incCompletionPushFull();
                return err;
            };
            self.pc_batch.incCompletionPushOk(batch_count);
            uds_state.signalRetryWork();
        }
        total_drained += n;
        if (n < event_cap) break;
    }
    return total_drained;
}

/// 预算排空 engine 信号，并记录预算耗尽让步统计。
pub fn drainEngineSignalsBudgeted(self: *AppRuntimeWorker, budget: usize) !usize {
    const drained = try drainEngineSignals(self, budget);
    if (budget != 0 and drained >= budget) self.shard_stage_stats.event_budget_yields += 1;
    return drained;
}

/// engine 事件 → worker 会话状态推进 + Completion。返回 null 表示无需投递。
pub fn processSingleEvent(self: *AppRuntimeWorker, ev: zlink.Event) !?completion.Completion {
    var worker_id: u16 = self.worker_id;
    var listener_id: ?u64 = null;
    if (ev.listener) |listener| {
        listener_id = self.sessionTable().lookupListenerByZlink(listener);
    }
    if (listener_id == null) {
        if (ev.conn) |conn| {
            if (self.protocolEngine()) |eng| {
                if (eng.sessions.getByConnHandle(conn)) |s| {
                    listener_id = self.sessionTable().findListenerByPort(s.key.local_port);
                }
            }
        }
    }
    if (ev.conn) |conn| {
        if (self.sessionTable().lookupConnByZlink(conn)) |id| {
            if (self.sessionTable().getConn(id)) |session_conn| {
                worker_id = session_conn.worker;
                switch (ev.typ) {
                    .connected => {
                        if (session_conn.listener_id) |l_id| {
                            if (!session_conn.flags.accept_queued) {
                                try self.sessionTable().queueAccept(l_id, id);
                                session_conn.flags.accept_queued = true;
                            }
                        }
                        session_conn.markConnected();
                        const comp = completion.Completion{ .typ = .connected, .worker = worker_id, .conn_id = id, .listener_id = session_conn.listener_id };
                        return comp;
                    },
                    .recv_ready => {
                        session_conn.flags.rx_ready = true;
                        return .{ .typ = .recv_ready, .worker = worker_id, .conn_id = id, .listener_id = session_conn.listener_id };
                    },
                    .send_ready => {
                        session_conn.flags.tx_ready = true;
                        return .{ .typ = .send_ready, .worker = worker_id, .conn_id = id, .listener_id = session_conn.listener_id };
                    },
                    .closed => {
                        session_conn.markClosed();
                        session_conn.noteTerminal(.closed);
                        const has_app = blk: {
                            if (self.shard_idx < uds_state.MAX_SHARDS and id < uds_state.MAX_CONNS_PER_SHARD) {
                                conn_state.tables.conn_apps_locks[self.shard_idx].lock();
                                defer conn_state.tables.conn_apps_locks[self.shard_idx].unlock();
                                break :blk conn_state.tables.conn_apps[self.shard_idx][id] != null;
                            }
                            break :blk false;
                        };
                        if (!has_app) {
                            self.sessionTable().pushStale(@intCast(id));
                            self.shard_gc.pushClosed(self.sessionTable(), @intCast(id), monotonicNowNs());
                            if (session_conn.zlink_conn) |zc| {
                                if (self.protocolEngine()) |engine| {
                                    engine.purgeConn(zc);
                                }
                                self.sessionTable().unbindZlinkConn(id);
                            }
                        }
                        trace.emit(.conn_close, id, 0);
                        return .{ .typ = .closed, .worker = worker_id, .conn_id = id, .listener_id = session_conn.listener_id };
                    },
                    .reset => {
                        session_conn.markClosed();
                        self.sessionTable().pushStale(@intCast(id));
                        self.shard_gc.pushClosed(self.sessionTable(), @intCast(id), monotonicNowNs());
                        session_conn.noteTerminal(.reset);
                        if (session_conn.zlink_conn) |zc| {
                            if (self.protocolEngine()) |engine| {
                                engine.purgeConn(zc);
                            }
                            self.sessionTable().unbindZlinkConn(id);
                        }
                        trace.emit(.conn_close, id, 0);
                        return .{ .typ = .reset, .worker = worker_id, .conn_id = id, .listener_id = session_conn.listener_id };
                    },
                    .err => {
                        session_conn.markClosed();
                        self.sessionTable().pushStale(@intCast(id));
                        self.shard_gc.pushClosed(self.sessionTable(), @intCast(id), monotonicNowNs());
                        session_conn.noteTerminal(.err);
                        if (session_conn.zlink_conn) |zc| {
                            if (self.protocolEngine()) |engine| {
                                engine.purgeConn(zc);
                            }
                            self.sessionTable().unbindZlinkConn(id);
                        }
                        trace.emit(.conn_error, id, 0);
                        return .{ .typ = .err, .worker = worker_id, .conn_id = id, .listener_id = session_conn.listener_id };
                    },
                    else => return null,
                }
            } else {
                std.log.warn("processSingleEvent: getConn(id) returned NULL for id={}", .{id});
            }
            return null;
        } else {
            std.log.debug("processSingleEvent: lookupConnByZlink returned NULL for slot={} (new connection)", .{conn.slot});
        }
        switch (ev.typ) {
            .accept_ready => {
                const l_id = listener_id orelse return null;
                return .{ .typ = .accept_ready, .worker = worker_id, .listener_id = l_id, .conn_id = null };
            },
            .connected, .recv_ready => {
                if (listener_id) |l_id| {
                    if (self.sessionTable().conn_by_zlink_slot.get(conn.slot)) |existing_id| {
                        if (self.sessionTable().getConn(existing_id)) |c| {
                            if (c.state != .closed) {
                                c.zlink_conn = conn;
                                self.sessionTable().updateLookupCache(conn.slot, existing_id);
                                if (ev.typ == .recv_ready) {
                                    c.flags.rx_ready = true;
                                    c.noteDelivery(.recv_ready);
                                    return .{ .typ = .recv_ready, .worker = c.worker, .conn_id = existing_id, .listener_id = l_id };
                                }
                                return null;
                            }
                        }
                    }
                    const listener = self.sessionTable().getListener(l_id) orelse return null;
                    const id = try self.sessionTable().createAcceptedConn(conn.slot, worker_id, l_id, listener.port);
                    self.pc_batch.incSocketCreate();
                    trace.emit(.conn_accept, id, 0);
                    if (self.sessionTable().getConn(id)) |c| {
                        c.zlink_conn = conn;
                        self.sessionTable().conn_by_zlink_slot.put(conn.slot, @intCast(id)) catch |err| {
                            std.log.err("processSingleEvent.connected: conn_by_zlink_slot.put failed: {}", .{err});
                            self.sessionTable().destroyConn(id);
                            return err;
                        };
                        self.sessionTable().updateLookupCache(conn.slot, id);
                        c.markConnected();
                        if (ev.typ == .recv_ready) {
                            c.flags.rx_ready = true;
                            c.noteDelivery(.recv_ready);
                        }
                    } else {
                        std.log.err("processSingleEvent.connected: getConn returned null for id={}", .{id});
                    }
                    if (self.pending_conn_fifo_count < worker_mod.pending_conn_fifo_capacity) {
                        const slot = self.pending_conn_fifo_head % worker_mod.pending_conn_fifo_capacity;
                        self.pending_conn_fifo_ids[slot] = id;
                        self.pending_conn_fifo_listeners[slot] = l_id;
                        self.pending_conn_fifo_head +%= 1;
                        self.pending_conn_fifo_count +%= 1;
                    } else {
                        std.log.warn("pending_conn_fifo full, dropping oldest pending conn slot", .{});
                        const slot = self.pending_conn_fifo_tail % worker_mod.pending_conn_fifo_capacity;
                        self.pending_conn_fifo_ids[slot] = id;
                        self.pending_conn_fifo_listeners[slot] = l_id;
                        self.pending_conn_fifo_tail +%= 1;
                        self.pending_conn_fifo_head +%= 1;
                    }
                    try self.sessionTable().queueAccept(l_id, id);
                    if (self.sessionTable().getConn(id)) |c| c.flags.accept_queued = true;
                    if (ev.typ == .recv_ready) {
                        try self.sessionTable().pushCompletion(.{
                            .typ = .recv_ready,
                            .worker = worker_id,
                            .conn_id = id,
                            .listener_id = listener_id,
                        });
                        uds_state.markRetryWork(worker_id);
                        uds_state.signalRetryWork();
                    }
                    return .{ .typ = .connected, .worker = worker_id, .conn_id = id, .listener_id = listener_id };
                } else {
                    const id = try self.sessionTable().createConn(conn.slot, worker_id);
                    if (self.sessionTable().getConn(id)) |c| {
                        c.markConnected();
                        c.zlink_conn = conn;
                        self.sessionTable().conn_by_zlink_slot.put(conn.slot, @intCast(id)) catch |err| {
                            std.log.err("processSingleEvent.connected: conn_by_zlink_slot.put failed: {}", .{err});
                            self.sessionTable().destroyConn(id);
                            return err;
                        };
                        self.sessionTable().updateLookupCache(conn.slot, id);
                        if (ev.typ == .recv_ready) {
                            c.flags.rx_ready = true;
                            c.noteDelivery(.recv_ready);
                        }
                        return .{ .typ = .connected, .worker = worker_id, .conn_id = id, .listener_id = null };
                    }
                }
                return null;
            },
            else => return null,
        }
    }
    if (ev.typ == .recv_ready and ev.conn == null) {
        if (self.pending_conn_fifo_count > 0) {
            const slot = self.pending_conn_fifo_tail % worker_mod.pending_conn_fifo_capacity;
            const id = self.pending_conn_fifo_ids[slot];
            const l_id = self.pending_conn_fifo_listeners[slot];
            self.pending_conn_fifo_tail +%= 1;
            self.pending_conn_fifo_count -%= 1;
            if (self.sessionTable().getConn(id)) |session_conn| {
                session_conn.flags.rx_ready = true;
                return .{ .typ = .recv_ready, .worker = session_conn.worker, .conn_id = id, .listener_id = l_id };
            }
        }
        return null;
    }
    if (ev.typ == .accept_ready and ev.conn == null) {
        const l_id = listener_id orelse return null;
        return .{ .typ = .accept_ready, .worker = worker_id, .listener_id = l_id, .conn_id = null };
    }
    return null;
}
