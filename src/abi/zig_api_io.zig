//! zig_api_io.zig — 数据面收发与零拷贝缓冲释放
//
//! 从 zig_api.zig 拆出：send/recv 及批量、零拷贝、App 直写路径。
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。

const std = @import("std");
const config_access = @import("../config_access.zig");
const runtime = @import("../runtime/core/init.zig");
const pipeline = @import("../observability/pipeline_counters.zig");
const zlink = @import("../adapter/zlink_types.zig");
const af_xdp = @import("../backend/af_xdp/main.zig");
const swallowed = @import("../common/swallowed.zig");
const zig_api_socket = @import("zig_api_socket.zig");
const SendRequest = zig_api_socket.SendRequest;
const ZcBuffer = zig_api_socket.ZcBuffer;
const getShard = zig_api_socket.getShard;
const decodeIndex = zig_api_socket.decodeIndex;
const decodeShard = zig_api_socket.decodeShard;
const zig_api_handles = @import("zig_api_handles.zig");
const getAppContextForHandle = zig_api_handles.getAppContextForHandle;
const resolveAppContextForHandle = zig_api_handles.resolveAppContextForHandle;
const classifyHandle = zig_api_handles.classifyHandle;
const Runtime = runtime.StackRuntime;
const ConnHandle = u64;

pub fn send(conn_id: ConnHandle, buf: []const u8) !usize {
    if (try getAppContextForHandle(conn_id)) |ctx| {
        defer ctx.releaseIngress();
        return ctx.stack_runtime.send(conn_id, buf);
    }
    const t0 = pipeline.monotonicNowNs();
    // 与 accept/recvBatchZC 同一约定：无效句柄 + 运行时未初始化时返回
    // error.BadFd，而非经 runtime.get() 的 unreachable panic 崩溃 daemon。
    const rt = runtime.getOrNull() orelse return error.BadFd;
    const shard = getShard(rt, conn_id) orelse return error.BadFd;
    shard.shard_stage_stats.zig_api_send_calls += 1;
    const index = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
    const engine = shard.protocolEngine() orelse return error.NotSupported;
    const zconn = conn.zlink_conn orelse return error.BadFd;
    if (engine.sessions.getByConnHandle(zconn)) |s| {
        if (s.tcp_state == .syn_sent) {
            return error.WouldBlock;
        }
    }
    pipeline.incZigApiSendSetupUs((pipeline.monotonicNowNs() - t0) / 1000);

    const t1 = pipeline.monotonicNowNs();
    const n = engine.send(zconn, buf) catch |err| switch (err) {
        error.WouldBlock, error.NoMem => {
            flushShardTx(rt, engine);
            if (engine.send(zconn, buf)) |retry_n| {
                pipeline.incZigApiSendEngineUs((pipeline.monotonicNowNs() - t1) / 1000);
                const t2 = pipeline.monotonicNowNs();
                try shard.sessionTable().noteSend(index, retry_n);
                pipeline.incResponseSend();
                pipeline.incZigApiSendNotifyUs((pipeline.monotonicNowNs() - t2) / 1000);
                return retry_n;
            } else |retry_err| {
                if (retry_err == error.WouldBlock or retry_err == error.NoMem) {
                    return error.WouldBlock;
                }
                return error.BadFd;
            }
        },
        else => return error.BadFd,
    };
    const t_send_end = pipeline.monotonicNowNs();
    pipeline.incZigApiSendEngineUs((t_send_end - t1) / 1000);
    // P0-SLOWTRACE 2026-08-02: 捕获单次 engine.send > 8ms 的极端异常。
    // tx_dispatch 长尾 100% 集中在 send，需定位是哪个 conn 的哪一步卡住。
    if (t_send_end - t1 > 8 * std.time.ns_per_ms) {
        std.log.warn("SEND_SLOW: conn={d} shard={d} len={d} engine_send={d}us ret={d}", .{
            conn_id, shard.shard_idx, buf.len, (t_send_end - t1) / 1000, n,
        });
    }

    const t2 = pipeline.monotonicNowNs();
    try shard.sessionTable().noteSend(index, n);
    pipeline.incResponseSend();
    pipeline.incZigApiSendNotifyUs((pipeline.monotonicNowNs() - t2) / 1000);
    return n;
}

// 刷新 shard 的发送缓冲区，将待发送数据写入后端
pub fn flushShardTx(rt: *Runtime, engine: *zlink.Engine) void {
    if (rt.topology) |topo| {
        if (topo.mode == .spmc_fanout) {
            for (rt.shards) |*shard| {
                if (shard.protocolEngine() == engine) {
                    if (!shard.is_io_worker) {
                        _ = rt.aggregateEngineTx(shard, engine) catch {
                            swallowed.note(.abi_best_effort);
                        };
                        return;
                    }
                    break;
                }
            }
        }
    }
    for (rt.shards) |*shard| {
        if (shard.protocolEngine() != engine) continue;
        _ = shard.flushEngineTx(engine, &rt.backend) catch |err| {
            std.log.err("flushShardTx failed queue={} err={}", .{ shard.queue_id, err });
        };
        return;
    }
}

/// 公共 API：立即刷新所有 shard 的 TX 缓冲区
/// 用于 forwardShmTraffic 发送数据后立即触发网络发送
pub fn flushAllTx() void {
    const rt = runtime.getOrNull() orelse return;
    for (rt.shards) |*shard| {
        if (shard.protocolEngine()) |engine| {
            flushShardTx(rt, engine);
        }
    }
}

pub fn sendBatch(conn_id: ConnHandle, bufs: []const []const u8) !usize {
    var sent_reqs: usize = 0;
    for (bufs) |buf| {
        _ = send(conn_id, buf) catch |err| {
            if (sent_reqs > 0) return sent_reqs;
            return err;
        };
        sent_reqs += 1;
    }
    return sent_reqs;
}

pub fn sendBatchMulti(reqs: []const SendRequest) !usize {
    var sent_reqs: usize = 0;
    for (reqs) |req| {
        _ = send(req.conn_id, req.buf) catch |err| {
            if (sent_reqs > 0) return sent_reqs;
            return err;
        };
        sent_reqs += 1;
    }
    return sent_reqs;
}

/// 内部守护进程 TX 排空入口。批次条目已由
/// App SHM 池支撑，并在该同步 owner 命令
/// 返回前保持有效，因此为整个批次解析/持有一次 App 上下文。
pub fn sendBatchMultiForApp(items: []@import("../runtime/app/app_protocol_runtime.zig").SendBatchItem) !void {
    if (items.len == 0) return;
    const ctx = (try resolveAppContextForHandle(items[0].handle)) orelse return error.BadFd;
    defer ctx.releaseIngress();
    try ctx.stack_runtime.sendBatchForDispatch(items);
}

/// 守护进程 TX 排空的批量 UDP sendTo 入口。所有条目在
/// 目标 AppShard 上单次获取协议锁的情况下处理，替代
/// 先前逐个描述符调用 sendTo() 各自独立获取/释放
/// 锁的做法。若有条目需要重试则返回 true。
pub fn sendToBatchMultiForApp(app: *@import("../ipc/uds/app.zig").App, items: []@import("../runtime/app/app_protocol_runtime.zig").SendToBatchItem) bool {
    if (items.len == 0) return false;
    const ctx = app.app_context orelse return false;
    return ctx.stack_runtime.sendToBatchForDispatch(items);
}

/// daemon TX drain 入口——把 FLAG_LENT 描述符的 UMEM 借出 payload
/// 零拷贝提交。payload 直接指向共享 UMEM 借出 chunk 内数据（由 App 直写）。
/// 返回帧长度（>payload 长度）；错误时调用方须归还 chunk 并回退拷贝路径。
pub fn sendLentForAppWithGen(app: *@import("../ipc/uds/app.zig").App, handle: u64, chunk_idx: u32, generation: u32, payload: []const u8) !@import("../runtime/app/app_protocol_runtime.zig").SendLentResult {
    const ctx = (try resolveAppContextForHandle(handle)) orelse return error.BadFd;
    defer ctx.releaseIngress();
    return ctx.stack_runtime.sendLentWithGen(app, handle, chunk_idx, generation, payload);
}

pub fn sendLentForApp(app: *@import("../ipc/uds/app.zig").App, handle: u64, chunk_idx: u32, payload: []const u8) !@import("../runtime/app/app_protocol_runtime.zig").SendLentResult {
    return sendLentForAppWithGen(app, handle, chunk_idx, 0, payload);
}

fn retainLentAppContext(app: *@import("../ipc/uds/app.zig").App, handle: u64) !*@import("../runtime/app/app_context.zig").AppContext {
    // 两条路径都必须获取 ingress 引用：直接的 app_context
    // 指针本身不是已持有的引用。无条件释放它
    // 曾导致 ingress_refs 下溢，并无限期搁置 app 拆除。
    const ctx = if (app.app_context) |direct| blk: {
        if (!direct.retainIngress()) return error.BadFd;
        break :blk direct;
    } else (try resolveAppContextForHandle(handle)) orelse return error.BadFd;
    return ctx;
}

/// 守护进程 TX 排空的批量 UMEM 借出零拷贝入口。
pub fn sendLentBatchMultiForApp(app: *@import("../ipc/uds/app.zig").App, items: []@import("../runtime/app/app_protocol_runtime.zig").SendLentBatchItem) !void {
    if (items.len == 0) return;
    const ctx = try retainLentAppContext(app, items[0].handle);
    defer ctx.releaseIngress();
    try ctx.stack_runtime.sendLentBatch(app, items);
}

/// Stage1 异步 LENT 批次提交结果。`submitted_mask[i]` 为 true 表示
/// items[i] 已作为槽位命令进入 lane FIFO(由 done 队列收割路径收尾);
/// 未提交项由调用方按原顺序退回 retry FIFO,保持连接内字节序。
/// `lane_unready` 表示本批完全不可异步(runtime 未就绪),调用方应整批
/// 回退同步路径。
pub const LentAsyncSubmitResult = struct {
    submitted: usize = 0,
    submitted_mask: [32]bool = [_]bool{false} ** 32,
    lane_unready: bool = false,
};

/// Stage1:异步提交一批 LENT 描述符。按目标 AppShard 对连续同 shard 段
/// 分组,每组占一个 App 静态槽位与该 shard 的 in-flight gate:
/// - 提交即返回,不等待协议执行(消灭 waitProtocolCommand 逐批同步往返);
/// - 每组独立 retain ingress 引用,由收割 finalize 释放;
/// - gate 忙 / 无空闲槽 / lane 拒绝入队 → 该组保持未提交,退回 retry。
/// 顺序性:同 shard 同时至多 1 个在途批次,lane FIFO 保证组间执行顺序;
/// 被拒组整组连续退回,组内相对顺序不变。
pub fn submitLentBatchAsync(app: *@import("../ipc/uds/app.zig").App, entries: []const @import("zlstack_abi").ipc.ShmDescriptor, items: []const @import("../runtime/app/app_protocol_runtime.zig").SendLentBatchItem, retry_prefix: bool) LentAsyncSubmitResult {
    var res = LentAsyncSubmitResult{};
    const lent_lane = @import("../runtime/app/lent_async_lane.zig");
    if (items.len == 0 or items.len > lent_lane.LENT_ASYNC_BATCH_CAPACITY) return res;
    const la = app.lent_async orelse {
        res.lane_unready = true;
        return res;
    };
    if (la.closing.load(.acquire)) {
        res.lane_unready = true;
        return res;
    }
    const queue = if (la.done) |*q| q else {
        res.lane_unready = true;
        return res;
    };
    const ctx0 = retainLentAppContext(app, items[0].handle) catch {
        res.lane_unready = true;
        return res;
    };
    defer ctx0.releaseIngress();
    const stack_rt = ctx0.stack_runtime;
    if (!stack_rt.protocol_command_lane_enabled.load(.acquire)) {
        res.lane_unready = true;
        return res;
    }
    const submitted_ns = pipeline.monotonicNowNs();
    var start: usize = 0;
    while (start < items.len) {
        const proto = stack_rt.protocolForHandle(items[start].handle) orelse stack_rt.protocol;
        var end = start + 1;
        while (end < items.len) : (end += 1) {
            const p2 = stack_rt.protocolForHandle(items[end].handle) orelse stack_rt.protocol;
            if (p2 != proto) break;
        }
        const n = end - start;
        var batch_bytes: u64 = 0;
        for (items[start..end]) |item| batch_bytes += @intCast(item.data.len);
        const gate = lent_lane.LentAsyncState.gateForShard(@as(usize, proto.shard_index));
        const slot = la.acquireSlot() orelse {
            start = end;
            continue;
        };
        if (!la.tryGateAcquire(gate, slot)) {
            la.releaseSlot(slot);
            start = end;
            continue;
        }
        slot.gate_index = gate;
        const gctx = retainLentAppContext(app, items[start].handle) catch {
            la.gateRelease(gate);
            la.releaseSlot(slot);
            start = end;
            continue;
        };
        slot.retry_prefix = retry_prefix;
        slot.ingress = gctx;
        slot.count = n;
        slot.submitted_ts_ns = submitted_ns;
        @memcpy(slot.entries[0..n], entries[start..end]);
        @memcpy(slot.items[0..n], items[start..end]);
        slot.command = .{
            .kind = .send_lent_batch,
            .handle = 0,
            .data = &.{},
            .lent_batch = slot.items[0..n],
            .app = app,
            .async_done = true,
            .done_queue = queue,
        };
        proto.enqueueProtocolCommand(&slot.command) catch {
            gctx.releaseIngress();
            la.gateRelease(gate);
            la.releaseSlot(slot);
            start = end;
            continue;
        };
        la.pending += 1;
        la.noteSubmitted(submitted_ns, batch_bytes);
        _ = la.counters.submitted_batches.fetchAdd(1, .monotonic);
        _ = la.counters.submitted_items.fetchAdd(@intCast(n), .monotonic);
        for (start..end) |i| res.submitted_mask[i] = true;
        res.submitted += n;
        start = end;
    }
    return res;
}

/// Stage1:异步提交一批拷贝 TX(send_batch)描述符。分组/gate/退避逻辑与
/// submitLentBatchAsync 对称,共享同一 done 队列与 gate 表,kind 为
/// .send_batch;buffer 释放与 retry 由收割 finalize(uds 层)执行。
pub fn submitCopyBatchAsync(app: *@import("../ipc/uds/app.zig").App, descs: []const @import("zlstack_abi").ipc.ShmDescriptor, items: []const @import("../runtime/app/app_protocol_runtime.zig").SendBatchItem, retry_prefix: bool) LentAsyncSubmitResult {
    var res = LentAsyncSubmitResult{};
    const lent_lane = @import("../runtime/app/lent_async_lane.zig");
    if (items.len == 0 or items.len > lent_lane.LENT_ASYNC_BATCH_CAPACITY or descs.len != items.len) return res;
    const la = app.lent_async orelse {
        res.lane_unready = true;
        return res;
    };
    if (la.closing.load(.acquire)) {
        res.lane_unready = true;
        return res;
    }
    const queue = if (la.done) |*q| q else {
        res.lane_unready = true;
        return res;
    };
    const ctx0 = resolveAppContextForHandle(items[0].handle) catch {
        res.lane_unready = true;
        return res;
    } orelse {
        res.lane_unready = true;
        return res;
    };
    defer ctx0.releaseIngress();
    const stack_rt = ctx0.stack_runtime;
    if (!stack_rt.protocol_command_lane_enabled.load(.acquire)) {
        res.lane_unready = true;
        return res;
    }
    const submitted_ns = pipeline.monotonicNowNs();
    var start: usize = 0;
    while (start < items.len) {
        const proto = stack_rt.protocolForHandle(items[start].handle) orelse stack_rt.protocol;
        var end = start + 1;
        while (end < items.len) : (end += 1) {
            const p2 = stack_rt.protocolForHandle(items[end].handle) orelse stack_rt.protocol;
            if (p2 != proto) break;
        }
        const n = end - start;
        var batch_bytes: u64 = 0;
        for (items[start..end]) |item| batch_bytes += @intCast(item.data.len);
        const gate = lent_lane.LentAsyncState.gateForShard(@as(usize, proto.shard_index));
        const slot = la.acquireTxbSlot() orelse {
            start = end;
            continue;
        };
        if (!la.tryGateAcquire(gate, slot)) {
            la.releaseTxbSlot(slot);
            start = end;
            continue;
        }
        slot.gate_index = gate;
        const gctx = resolveAppContextForHandle(items[start].handle) catch {
            la.gateRelease(gate);
            la.releaseTxbSlot(slot);
            start = end;
            continue;
        } orelse {
            la.gateRelease(gate);
            la.releaseTxbSlot(slot);
            start = end;
            continue;
        };
        slot.retry_prefix = retry_prefix;
        slot.ingress = gctx;
        slot.count = n;
        slot.submitted_ts_ns = submitted_ns;
        @memcpy(slot.entries[0..n], descs[start..end]);
        @memcpy(slot.items[0..n], items[start..end]);
        slot.command = .{
            .kind = .send_batch,
            .handle = 0,
            .data = &.{},
            .batch = slot.items[0..n],
            .app = app,
            .async_done = true,
            .done_queue = queue,
        };
        proto.enqueueProtocolCommand(&slot.command) catch {
            gctx.releaseIngress();
            la.gateRelease(gate);
            la.releaseTxbSlot(slot);
            start = end;
            continue;
        };
        la.pending += 1;
        la.noteSubmitted(submitted_ns, batch_bytes);
        _ = la.counters.submitted_batches.fetchAdd(1, .monotonic);
        _ = la.counters.submitted_items.fetchAdd(@intCast(n), .monotonic);
        for (start..end) |i| res.submitted_mask[i] = true;
        res.submitted += n;
        start = end;
    }
    return res;
}

test "zig_api: lent batch context retains and releases direct ingress ownership" {
    const context_mod = @import("../runtime/app/app_context.zig");
    const app_runtime = @import("../runtime/app/app_runtime.zig");
    const identity = @import("../runtime/app/app_handle.zig");
    var cfg = config_access.get().*;
    cfg.backend = .tap;
    const handle = try identity.AppRuntimeHandle.init(context_mod.AppStackManager.RUNTIME_ID_BASE + 25, 1);
    const stack = try app_runtime.AppRuntime.createWithHandle(std.testing.allocator, 725, handle, cfg);
    const ctx = try context_mod.AppContext.init(std.testing.allocator, 725, stack);
    defer ctx.deinit();
    var app: @import("../ipc/uds/app.zig").App = undefined;
    app.app_context = ctx;
    const retained = try retainLentAppContext(&app, 0);
    const refs = ctx.ingress_refs.load(.acquire);
    retained.releaseIngress();
    try std.testing.expectEqual(@as(u32, 1), refs);
    try std.testing.expectEqual(@as(u32, 0), ctx.ingress_refs.load(.acquire));
    _ = ctx.stopIngress();
    try std.testing.expectError(error.BadFd, retainLentAppContext(&app, 0));
}

pub fn recv(conn_id: ConnHandle, out: []u8) !usize {
    if (try getAppContextForHandle(conn_id)) |ctx| {
        defer ctx.releaseIngress();
        return ctx.stack_runtime.recv(conn_id, out);
    }
    // 与 accept/send/recvBatchZC 同一约定：无效句柄 + 运行时未初始化时返回
    // error.BadFd，而非经 runtime.get() 的 unreachable panic 崩溃 daemon。
    const rt = runtime.getOrNull() orelse return error.BadFd;
    const shard = getShard(rt, conn_id) orelse return error.BadFd;
    shard.shard_stage_stats.zig_api_recv_calls += 1;
    const index = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
    const engine = shard.protocolEngine() orelse return error.NotSupported;
    const zconn = conn.zlink_conn orelse return error.BadFd;

    const pkt = engine.recvPacket(zconn) catch |err| switch (err) {
        error.WouldBlock => return error.WouldBlock,
        else => return error.BadFd,
    };
    defer engine.releaseRxPacket(pkt);

    const is_umem = @import("../backend/af_xdp.zig").packetSlice(pkt) != null;
    if (!is_umem and !engine.getPool().ownsPacketData(pkt)) {
        return error.BadFd;
    }

    const data = blk: {
        // 优先通过 packetSlice 获取 UMEM 内的数据（AF_XDP 零拷贝路径）
        if (@import("../backend/af_xdp.zig").packetSlice(pkt)) |slice| {
            break :blk slice;
        }
        // 回退：直接使用 buf_addr（非 UMEM 路径，如 TAP/sim 模式）
        if (pkt.data_off > pkt.buf_len or pkt.data_len > pkt.buf_len - pkt.data_off) {
            return error.BadFd;
        }
        break :blk pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len];
    };

    const copy_len = @min(out.len, data.len);
    @memcpy(out[0..copy_len], data[0..copy_len]);

    try shard.sessionTable().noteRecv(index, copy_len);
    // CONTRACT: 移除内联统计，由异步采样器处理
    if (copy_len > 0) pipeline.incRequestBegin();
    return copy_len;
}

// 零拷贝接收数据，返回直接引用底层缓冲区的 ZcBuffer
pub fn recvZc(conn_id: ConnHandle) !ZcBuffer {
    if (try getAppContextForHandle(conn_id)) |ctx| {
        defer ctx.releaseIngress();
        const result = try ctx.stack_runtime.recvZc(conn_id);
        return .{ .data = result.data, .handle = result.handle };
    }
    // 与 accept/send/recv/recvBatchZC 同一约定：无效句柄 + 运行时未初始化时
    // 返回 error，而非经 runtime.get() 的 unreachable panic 崩溃 daemon。
    const rt = runtime.getOrNull() orelse return error.BadFd;
    const shard_idx_decoded = decodeShard(conn_id);
    const shard = getShard(rt, conn_id) orelse {
        std.log.err("PATH1 getShard_fail conn_id={} shards_len={} decoded_shard={}", .{ conn_id, rt.shards.len, shard_idx_decoded });
        return error.BadFd;
    };
    const local_id = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(local_id) orelse {
        std.log.err("PATH2 getConn_fail conn_id={} shard={} qid={} local_id={}", .{ conn_id, shard_idx_decoded, shard.queue_id, local_id });
        return error.BadFd;
    };
    const engine = shard.protocolEngine() orelse {
        std.log.err("PATH3 no_engine conn_id={} shard={} qid={} local_id={}", .{ conn_id, shard_idx_decoded, shard.queue_id, local_id });
        return error.NotSupported;
    };
    const zconn = conn.zlink_conn orelse {
        std.log.err("PATH4 no_zlink_conn conn_id={} shard={} qid={} local_id={} conn_state={s} conn_worker={} conn_flags={b}", .{ conn_id, shard_idx_decoded, shard.queue_id, local_id, @tagName(conn.state), conn.worker, @as(u8, @bitCast(conn.flags)) });
        return error.BadFd;
    };

    const pkt = engine.recvPacket(zconn) catch |err| switch (err) {
        error.WouldBlock => return error.WouldBlock,
        else => {
            std.log.err("PATH5 recvPacket_fail conn_id={} shard={} err={s}", .{ conn_id, shard_idx_decoded, @errorName(err) });
            return error.BadFd;
        },
    };

    const is_umem = @import("../backend/af_xdp.zig").packetSlice(pkt) != null;
    if (!is_umem and !engine.getPool().ownsPacketData(pkt)) {
        engine.releaseRxPacket(pkt);
        return error.BadFd;
    }

    const data = blk: {
        if (@import("../backend/af_xdp.zig").packetSlice(pkt)) |slice| {
            break :blk slice;
        }
        if (pkt.data_off > pkt.buf_len or pkt.data_len > pkt.buf_len - pkt.data_off) {
            std.log.err("PATH6 invalid_pkt_bounds conn_id={} shard={} data_off={} data_len={} buf_len={}", .{ conn_id, shard_idx_decoded, pkt.data_off, pkt.data_len, pkt.buf_len });
            return error.BadFd;
        }
        break :blk pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len];
    };

    try shard.sessionTable().noteRecv(local_id, data.len);
    // 与 recv()/recvBatchZC() 保持一致：成功拷贝/交付数据时递增 request_begin，
    // 否则 watchdog 看到的 http_req 恒为 0，BASELINE 永远无法捕获。
    if (data.len > 0) pipeline.incRequestBegin();
    return .{
        .data = data,
        .handle = pkt,
    };
}

// 批量零拷贝接收，一次获取多个数据包到 out_buffers 中
pub fn recvBatchZC(conn_id: ConnHandle, out_buffers: []ZcBuffer) !usize {
    // 批量 ZC 尚无等价的 AppRuntime 邮箱。对
    // 不透明/运行时句柄采取 fail-closed，而非把其 token 当作物理
    // 分片解码；调用方可通过 AppRuntime 路径重复调用 recvZc。
    switch (classifyHandle(conn_id)) {
        .active_app, .legacy_app => return error.NotSupported,
        .stale_opaque => return error.BadFd,
        else => {},
    }
    const rt = runtime.get();
    const shard = getShard(rt, conn_id) orelse return error.BadFd;
    const index = decodeIndex(conn_id);
    const conn = shard.sessionTable().getConn(index) orelse return error.BadFd;
    const engine = shard.protocolEngine() orelse return error.BadFd;
    const zconn = conn.zlink_conn orelse return error.BadFd;

    var pkts: [128]?*zlink.buffer.PacketBuf = undefined;
    const max_pull = @min(out_buffers.len, pkts.len);
    const n = try engine.recvBatch(zconn, pkts[0..max_pull]);

    var total_len: usize = 0;
    for (pkts[0..n], 0..) |opt_pkt, i| {
        if (opt_pkt) |pkt| {
            const is_umem = @import("../backend/af_xdp.zig").packetSlice(pkt) != null;
            if (!is_umem and !engine.getPool().ownsPacketData(pkt)) {
                for (pkts[0..n]) |to_release| {
                    if (to_release) |rpkt| engine.releaseRxPacket(rpkt);
                }
                return error.BadFd;
            }
            out_buffers[i] = .{
                .data = pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len],
                .handle = pkt,
            };
            total_len += pkt.data_len;
        }
    }

    try shard.sessionTable().noteRecv(index, total_len);
    // CONTRACT: 移除内联统计，由异步采样器处理
    if (total_len > 0) pipeline.incRequestBegin();
    return n;
}

// 释放零拷贝接收缓冲区，归还给底层内存池
// SocketApiAdapter: 释放零拷贝缓冲区
pub fn releaseZcBuffer(handle: *anyopaque) void {
    const pkt: *zlink.buffer.PacketBuf = @ptrCast(@alignCast(handle));

    const app_manager = @import("../runtime/app/app_context.zig").getAppStackManager();
    if (pkt.owner_core >= @import("../runtime/app/app_context.zig").AppStackManager.RUNTIME_ID_BASE) {
        if (app_manager.getAppContextForRuntime(pkt.owner_core)) |ctx| {
            ctx.stack_runtime.releasePacket(pkt);
            return;
        }
    }

    const rt = runtime.getOrInit();

    // 从packet的owner_core获取正确的shard
    const shard_idx = pkt.owner_core;
    if (shard_idx >= rt.shards.len) {
        std.log.err("releaseZcBuffer: invalid owner_core {} in packet", .{shard_idx});
        return;
    }

    const shard = &rt.shards[shard_idx];
    var retries: u32 = 0;
    while (!shard.pending_frees.push(pkt)) {
        retries += 1;
        if (retries < 100) {
            std.atomic.spinLoopHint();
        } else {
            var ts = std.os.linux.timespec{ .sec = 0, .nsec = 1000 };
            _ = std.os.linux.nanosleep(&ts, null);
        }
    }
}
