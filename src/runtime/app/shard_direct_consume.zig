//! P3 D3.3/D3.6/D3.7: AppShard 直接消费 Shard-Direct copy TX lane。
//!
//! AppShard worker 在 owner 内校验并消费提交，直接调用本分片协议发送；
//! partial/WouldBlock 保留 pending 并在后续轮次重试，不转换为等待式命令。
//! D3.7: 每轮按包数/字节/时间预算消费，跨 worker lane 轮转，并统计
//! lane 排队年龄与协议发送时长；close barrier 查询同连接在途提交。

const std = @import("std");
const zabi = @import("zlstack_abi");
const sd = zabi.shard_direct_shm;
const app_mod = @import("../../ipc/uds/app.zig");
const app_ctx_mod = @import("app_context.zig");
const app_shard_mod = @import("app_shard.zig");
const config_mod = @import("../../config.zig");
const af_xdp = @import("../../backend/af_xdp/main.zig");
const lend_queue_mod = @import("../../backend/af_xdp/lend_queue.zig");
const umem_mod = @import("../../backend/af_xdp/umem.zig");
const primitives = @import("../../io/shard_direct_primitives.zig");
const monotonicNowNs = @import("../core/runtime_tx.zig").monotonicNowNs;
const App = app_mod.App;
const AppContext = app_ctx_mod.AppContext;
const ShmDescriptor = zabi.ipc.ShmDescriptor;

const SendOutcome = union(enum) {
    complete,
    partial: usize,
    retry,
    terminal,
};

const LentSendOutcome = struct {
    kind: enum { transferred, complete_copy, partial, retry, terminal, already_claimed },
    bytes: usize = 0,
};

const LentSlice = struct {
    slice: []u8,
    logical_queue: u32,
};

const DirectTxDelta = struct {
    consumed: u64 = 0,
    bytes: u64 = 0,
    dropped: u64 = 0,
    retries: u64 = 0,
    lane_age_sum: u64 = 0,
    lane_age_max: u64 = 0,
    send_ns_sum: u64 = 0,
    send_ns_max: u64 = 0,
    budget_yields: u64 = 0,
    pending_full: u64 = 0,

    fn addLaneAge(self: *@This(), age: u64) void {
        if (age == 0) return;
        self.lane_age_sum +%= age;
        self.lane_age_max = @max(self.lane_age_max, age);
    }

    fn addSendNs(self: *@This(), send_ns: u64) void {
        self.send_ns_sum +%= send_ns;
        self.send_ns_max = @max(self.send_ns_max, send_ns);
    }

    fn flush(self: *DirectTxDelta, ctx: *AppContext) void {
        if (self.consumed != 0) _ = ctx.direct_tx_consumed.fetchAdd(self.consumed, .monotonic);
        if (self.bytes != 0) _ = ctx.direct_tx_bytes.fetchAdd(self.bytes, .monotonic);
        if (self.dropped != 0) _ = ctx.direct_tx_dropped.fetchAdd(self.dropped, .monotonic);
        if (self.retries != 0) _ = ctx.direct_tx_retries.fetchAdd(self.retries, .monotonic);
        if (self.lane_age_sum != 0) _ = ctx.direct_tx_lane_age_ns_sum.fetchAdd(self.lane_age_sum, .monotonic);
        if (self.lane_age_max != 0) _ = ctx.direct_tx_lane_age_ns_max.fetchMax(self.lane_age_max, .monotonic);
        if (self.send_ns_sum != 0) _ = ctx.direct_tx_send_ns_sum.fetchAdd(self.send_ns_sum, .monotonic);
        if (self.send_ns_max != 0) _ = ctx.direct_tx_send_ns_max.fetchMax(self.send_ns_max, .monotonic);
        if (self.budget_yields != 0) _ = ctx.direct_tx_budget_yields.fetchAdd(self.budget_yields, .monotonic);
        if (self.pending_full != 0) _ = ctx.direct_tx_pending_full.fetchAdd(self.pending_full, .monotonic);
    }
};

fn isRetryable(err: anyerror) bool {
    return err == error.WouldBlock or err == error.NoMem or err == error.ArpIncomplete;
}

pub fn laneIndex(layout: sd.Layout, worker: u16, shard: u16) usize {
    return (@as(usize, worker) * @as(usize, layout.shard_count) + @as(usize, shard)) * 2 +
        @intFromEnum(sd.LaneKind.app_tx_submit);
}

fn appOf(ctx: *AppContext) ?*App {
    const raw = ctx.getApp() orelse return null;
    return @ptrCast(@alignCast(raw));
}

fn advance(lane: *sd.ShardDirectLaneControl, position: u64) void {
    lane.read_index.store(position + 1, .release);
}

fn queueAgeNs(enqueue_ns: u64, now_ns: u64) u64 {
    if (enqueue_ns == 0 or now_ns <= enqueue_ns) return 0;
    return now_ns - enqueue_ns;
}

fn sendTcpSlice(protocol: anytype, conn_id: u64, payload: []const u8) SendOutcome {
    // 发送前先做一次不打印错误的 decode，之后复用 local_id 直接进入 session，
    // 避免热路径二次 seqlock 解析与查找。
    const local_id = protocol.decodeConn(conn_id) catch return .terminal;
    const n = protocol.sendResolvedLocked(local_id, payload) catch |err| {
        if (isRetryable(err)) return .retry;
        return .terminal;
    };
    if (n >= payload.len) return .complete;
    if (n == 0) return .retry;
    return .{ .partial = n };
}

fn lentPayloadSlice(
    app: *App,
    cfg: *const config_mod.Config,
    shard_index: u16,
    chunk_idx: u32,
    offset: u32,
    len: u32,
) ?LentSlice {
    const queue_count: u32 = @max(cfg.af_xdp_queue_count, 1);
    const lend_queue = @as(u32, shard_index) % queue_count;
    const physical_queue = lend_queue_mod.physical(cfg.af_xdp_queue, queue_count, lend_queue) orelse return null;
    const base = af_xdp.getLendChunkBase(physical_queue);
    const count = af_xdp.getLendChunkCount(physical_queue);
    if (count == 0) return null;
    const umem = af_xdp.getLendUmemSlice(physical_queue) orelse return null;
    const header = app.shm_pool.header;
    if (lend_queue >= header.lend_queue_count or lend_queue >= zabi.shm_pool.MAX_AF_XDP_QUEUES) return null;
    const geom = &header.lend_queues[lend_queue];
    if (!zabi.shm_pool.validLendGeometry(geom.chunk_base, geom.chunk_count)) return null;
    if (chunk_idx < base or chunk_idx >= base + count) return null;
    if (chunk_idx < geom.chunk_base or chunk_idx - geom.chunk_base >= geom.chunk_count) return null;
    const chunk_size: usize = umem_mod.UMEM_CHUNK_SIZE;
    const headroom: usize = zabi.ipc.UMEM_HEADROOM;
    if (headroom > chunk_size) return null;
    const capacity = chunk_size - headroom;
    if (offset > capacity or len > capacity - offset) return null;
    const chunk_start = std.math.mul(usize, chunk_idx, chunk_size) catch return null;
    const start = std.math.add(usize, chunk_start, headroom + offset) catch return null;
    const end = std.math.add(usize, start, len) catch return null;
    if (end > umem.len) return null;
    return .{ .slice = umem[start..end], .logical_queue = lend_queue };
}

fn sendLentSlice(
    protocol: anytype,
    app: *App,
    conn_id: u64,
    chunk_idx: u32,
    generation: u32,
    payload: []const u8,
) LentSendOutcome {
    const local_id = protocol.decodeConn(conn_id) catch return .{ .kind = .terminal };
    const res = protocol.sendLentResolvedLocked(app, local_id, chunk_idx, generation, payload) catch |err| {
        if (err == error.AlreadyClaimed) return .{ .kind = .already_claimed };
        if (isRetryable(err)) return .{ .kind = .retry };
        return .{ .kind = .terminal };
    };
    if (res.transferred_ownership) return .{ .kind = .transferred, .bytes = res.bytes };
    if (res.bytes < payload.len) return .{ .kind = .partial, .bytes = res.bytes };
    return .{ .kind = .complete_copy, .bytes = res.bytes };
}

fn returnLentChunk(app: *App, logical_queue: u32, chunk_idx: u32, generation: u32) void {
    _ = app.shm_pool.lendReturnChunkForQueueWithGen(logical_queue, chunk_idx, generation);
}

fn sendUdp(ctx: *AppContext, conn_id: u64, payload: []const u8) SendOutcome {
    const dst_ip: u32 = @truncate(conn_id >> 32);
    const dst_port: u16 = @truncate((conn_id >> 16) & 0xFFFF);
    const handle_or_port: u16 = @truncate(conn_id & 0xFFFF);
    const n = ctx.stack_runtime.sendTo(handle_or_port, dst_ip, dst_port, payload) catch |err| {
        if (isRetryable(err)) return .retry;
        return .terminal;
    };
    if (n >= payload.len) return .complete;
    if (n == 0) return .retry;
    // UDP 数据报必须整包提交；部分发送按放弃处理以避免重发重复前缀。
    return .terminal;
}

/// worker 睡眠前/循环内的廉价待处理探测（含未到期 pending）。
pub fn hasPendingInShard(ctx: *AppContext, shard_index: u16) bool {
    if (!ctx.shard_direct_active.load(.acquire)) return false;
    const app = appOf(ctx) orelse return false;
    const layout = app.shard_direct_layout orelse return false;
    const region = app.shard_direct_mapping orelse return false;
    if (shard_index >= layout.shard_count) return false;
    if (shard_index < ctx.stack_runtime.app_shards.len) {
        if (ctx.stack_runtime.app_shards[shard_index].hasDirectPending()) return true;
    }
    for (0..layout.worker_count) |worker| {
        const index = laneIndex(layout, @intCast(worker), shard_index);
        const lane = sd.laneControlPtr(region, layout, index);
        if (lane.write_index.load(.acquire) != lane.read_index.load(.acquire)) return true;
    }
    return false;
}

/// D6.7: 是否现在可执行（新 lane 描述符或到期 pending）。未到期 pending 不阻止 futex 睡眠。
pub fn hasRunnableInShard(ctx: *AppContext, shard_index: u16, now_ns: u64) bool {
    if (!ctx.shard_direct_active.load(.acquire)) return false;
    if (shard_index >= ctx.stack_runtime.app_shards.len) return false;
    const app = appOf(ctx) orelse return false;
    const layout = app.shard_direct_layout orelse return false;
    const region = app.shard_direct_mapping orelse return false;
    if (shard_index >= layout.shard_count) return false;
    const shard = &ctx.stack_runtime.app_shards[shard_index];
    std.debug.assert(shard.isOwnerThread());
    var pending_mask = shard.direct_tx_pending_mask;
    while (pending_mask != 0) {
        const slot: usize = @intCast(@ctz(pending_mask));
        pending_mask &= pending_mask - 1;
        const p = &shard.direct_tx_pending[slot];
        if (p.active and !p.has_older and p.next_retry_ns <= now_ns) return true;
    }
    if (shard.direct_tx_backoff_until_ns > now_ns) return false;
    for (0..layout.worker_count) |worker| {
        const index = laneIndex(layout, @intCast(worker), shard_index);
        const lane = sd.laneControlPtr(region, layout, index);
        if (lane.write_index.load(.acquire) != lane.read_index.load(.acquire)) return true;
    }
    return false;
}

/// D6.7: 协议/IO 侧有进展（RX/ACK/timer/命令）时，取消可运行 head pending 的退避，
/// 让无 credit/部分发送连接在窗口或归还事件到达后尽快恢复，而非等满 50us。
pub fn kickPendingRetries(ctx: *AppContext, shard_index: u16) void {
    if (!ctx.shard_direct_active.load(.acquire)) return;
    if (shard_index >= ctx.stack_runtime.app_shards.len) return;
    const shard = &ctx.stack_runtime.app_shards[shard_index];
    std.debug.assert(shard.isOwnerThread());
    shard.direct_tx_backoff_until_ns = 0;
    var pending_mask = shard.direct_tx_pending_mask;
    while (pending_mask != 0) {
        const slot: usize = @intCast(@ctz(pending_mask));
        pending_mask &= pending_mask - 1;
        const p = &shard.direct_tx_pending[slot];
        if (p.active and !p.has_older and p.next_retry_ns != 0) p.next_retry_ns = 0;
    }
}

/// 最近的 pending 重试截止时间（用于截断 idle 睡眠）。
pub fn nextRetryDeadlineNs(ctx: *AppContext, shard_index: u16) ?u64 {
    if (!ctx.shard_direct_active.load(.acquire)) return null;
    if (shard_index >= ctx.stack_runtime.app_shards.len) return null;
    const shard = &ctx.stack_runtime.app_shards[shard_index];
    std.debug.assert(shard.isOwnerThread());
    var min_deadline: ?u64 = null;
    var pending_mask = shard.direct_tx_pending_mask;
    while (pending_mask != 0) {
        const slot: usize = @intCast(@ctz(pending_mask));
        pending_mask &= pending_mask - 1;
        const p = &shard.direct_tx_pending[slot];
        if (!p.active or p.has_older) continue;
        if (min_deadline == null or p.next_retry_ns < min_deadline.?) min_deadline = p.next_retry_ns;
    }
    if (shard.direct_tx_backoff_until_ns > monotonicNowNs()) {
        if (min_deadline == null or shard.direct_tx_backoff_until_ns < min_deadline.?) {
            min_deadline = shard.direct_tx_backoff_until_ns;
        }
    }
    return min_deadline;
}

/// D3.6 close barrier：判断指定连接是否仍有已发布但未消费的 copy TX。
/// 只扫描该连接匹配的描述符（不是用一次空环推断无在途），并覆盖当前 pending；
/// UDP 描述符的 conn_id 是编码目标地址，不参与 TCP close barrier。
pub fn hasPendingForConnInShard(ctx: *AppContext, shard_index: u16, conn_id: u64) bool {
    if (!ctx.shard_direct_active.load(.acquire)) return false;
    if (shard_index >= ctx.stack_runtime.app_shards.len) return false;
    const app = appOf(ctx) orelse return false;
    const layout = app.shard_direct_layout orelse return false;
    const region = app.shard_direct_mapping orelse return false;
    if (shard_index >= layout.shard_count) return false;
    const shard = &ctx.stack_runtime.app_shards[shard_index];
    std.debug.assert(shard.isOwnerThread());
    if (shard.hasTcpDirectPendingForConn(conn_id)) return true;
    const header: *const sd.ShardDirectRegionHeader = @ptrCast(@alignCast(region.ptr));
    const generation = header.app_generation;
    for (0..layout.worker_count) |worker_usize| {
        const worker: u16 = @intCast(worker_usize);
        const index = laneIndex(layout, worker, shard_index);
        const lane = sd.laneControlPtr(region, layout, index);
        if (lane.kind != @intFromEnum(sd.LaneKind.app_tx_submit) or
            lane.worker_index != worker or
            lane.shard_index != shard_index or
            lane.epoch != generation)
        {
            continue;
        }
        const w = lane.write_index.load(.acquire);
        const r = lane.read_index.load(.acquire);
        if (w == r) continue;
        const depth = @min(w -% r, @as(u64, lane.capacity));
        var k: u64 = 0;
        while (k < depth) : (k += 1) {
            const desc = sd.slotDescPtr(region, layout, index, r + k);
            if (desc.conn_id != conn_id) continue;
            if (desc.kind != @intFromEnum(sd.SubmitKind.copy_tx) and
                desc.kind != @intFromEnum(sd.SubmitKind.lent_tx))
            {
                continue;
            }
            if ((desc.flags & ShmDescriptor.FLAG_UDP) != 0) continue;
            return true;
        }
    }
    return false;
}

/// D6.7: 无 credit/部分发送后的 pending 重试间隔（避免无事件时忙重试）。
pub const DIRECT_TX_PENDING_RETRY_NS: u64 = 50 * std.time.ns_per_us;

fn pendingRetryDelayNs(cfg: *const config_mod.Config) u64 {
    const us = @max(cfg.shard_direct_pending_retry_us, 1);
    return @as(u64, us) * std.time.ns_per_us;
}

fn storeDirectPending(
    shard: *app_shard_mod.AppShardRuntime,
    desc: sd.ShardDirectSubmitDesc,
    r: u64,
    is_lent: bool,
    lent_queue: u32,
    is_udp: bool,
    sent: u32,
    next_retry_ns: u64,
) bool {
    const slot = shard.allocDirectPendingSlot() orelse return false;
    shard.direct_tx_pending[slot] = .{
        .active = true,
        .lane_index = 0,
        .position = r,
        .conn_id = desc.conn_id,
        .buf_index = desc.buf_index,
        .offset = desc.buf_offset,
        .len = desc.len,
        .sent = sent,
        .enqueue_ns = desc.enqueueNs(),
        .generation = desc.generation,
        .is_lent = is_lent,
        .lent_queue = lent_queue,
        .next_retry_ns = next_retry_ns,
        .is_udp = is_udp,
    };
    shard.direct_tx_pending_mask |= (@as(u64, 1) << @intCast(slot));
    const depth: u32 = @intCast(shard.directPendingCount());
    if (depth > shard.direct_pending_high_water) shard.direct_pending_high_water = depth;
    shard.attachDirectPendingConn(slot);
    return true;
}

/// 消费本 AppShard 的 copy TX 提交，最多处理 `budget` 条，
/// 并受 `tx_submit_budget_bytes` / `tx_submit_budget_time_us` 约束。
/// D6.7: 阻塞连接移入 per-connection pending slab 并立即推进 lane read_index；
/// 同连接后缀进入 pending 链保持顺序，其他连接/lane 继续推进；未到期 pending
/// 通过 next_retry_ns 截断 idle 睡眠，不忙重试。
pub fn drainForShard(ctx: *AppContext, shard_index: u16, budget: usize) usize {
    if (budget == 0) return 0;
    if (!ctx.shard_direct_active.load(.acquire)) return 0;
    if (shard_index >= ctx.stack_runtime.app_shards.len) return 0;
    const app = appOf(ctx) orelse return 0;
    const layout = app.shard_direct_layout orelse return 0;
    const region = app.shard_direct_mapping orelse return 0;
    if (shard_index >= layout.shard_count) return 0;
    const header: *const sd.ShardDirectRegionHeader = @ptrCast(@alignCast(region.ptr));
    const generation = header.app_generation;
    const shard = &ctx.stack_runtime.app_shards[shard_index];
    std.debug.assert(shard.isOwnerThread());
    const protocol = shard.protocol;
    const now_start = monotonicNowNs();

    var has_work = false;
    var due_mask = shard.direct_tx_pending_mask;
    while (due_mask != 0) {
        const slot: usize = @intCast(@ctz(due_mask));
        due_mask &= due_mask - 1;
        const p = &shard.direct_tx_pending[slot];
        if (p.active and !p.has_older and p.next_retry_ns <= now_start) {
            has_work = true;
            break;
        }
    }
    if (!has_work) {
        for (0..layout.worker_count) |worker| {
            const index = laneIndex(layout, @intCast(worker), shard_index);
            const lane = sd.laneControlPtr(region, layout, index);
            if (lane.write_index.load(.acquire) != lane.read_index.load(.acquire)) {
                has_work = true;
                break;
            }
        }
    }
    if (!has_work) return 0;

    const cfg = &ctx.stack_runtime.cfg;
    const retry_delay_ns = pendingRetryDelayNs(cfg);
    const max_packets: u32 = @intCast(@min(budget, @as(usize, std.math.maxInt(u32))));
    const max_bytes: u32 = if (cfg.tx_submit_budget_bytes == 0)
        std.math.maxInt(u32)
    else
        cfg.tx_submit_budget_bytes;
    const max_time_ns: u64 = if (cfg.tx_submit_budget_time_us == 0)
        24 * 60 * 60 * std.time.ns_per_s
    else
        @as(u64, cfg.tx_submit_budget_time_us) * std.time.ns_per_us;
    var window = primitives.BudgetWindow.init(max_packets, max_bytes, max_time_ns, now_start);

    var items: usize = 0;
    var delta = DirectTxDelta{};
    defer delta.flush(ctx);
    var protocol_locked = false;
    var owner_id: ?u64 = null;
    defer {
        if (protocol_locked) protocol.unlockProtocol();
        if (owner_id) |id| {
            protocol.context.leaveExecution(id) catch |err| {
                std.log.warn("shard_direct: leaveExecution failed shard={} owner={} err={any}", .{ shard_index, id, err });
            };
        }
    }

    // 1) 处理每连接 head pending（!has_older）：成功/终态解除链并推进下一个同连接 pending；
    //    阻塞时设置 next_retry_ns 并继续处理其他 pending/lane。
    var pending_iter_mask = shard.direct_tx_pending_mask;
    while (pending_iter_mask != 0) {
        const slot_index: usize = @intCast(@ctz(pending_iter_mask));
        pending_iter_mask &= pending_iter_mask - 1;
        const p = &shard.direct_tx_pending[slot_index];
        if (!p.active or p.has_older) continue;
        const now_ns = monotonicNowNs();
        if (p.next_retry_ns > now_ns) continue;
        if (items >= budget) break;
        const remaining_len = p.len - p.sent;
        const charge_bytes: u32 = @min(remaining_len, window.max_bytes);
        if (!window.tryCharge(1, charge_bytes, now_ns)) {
            delta.budget_yields += 1;
            break;
        }
        const enqueue_ns = p.enqueue_ns;
        delta.addLaneAge(queueAgeNs(enqueue_ns, now_ns));
        if (p.is_udp) {
            const buffer = app.shm_pool.getBufferSlice(p.buf_index) orelse {
                shard.detachDirectPending(slot_index);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                continue;
            };
            const start = @as(usize, p.offset) + @as(usize, p.sent);
            const end = @as(usize, p.offset) + @as(usize, p.len);
            if (end > buffer.len or start > end) {
                app.shm_pool.releaseBuffer(p.buf_index);
                shard.detachDirectPending(slot_index);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                continue;
            }
            if (protocol_locked) {
                protocol.unlockProtocol();
                protocol_locked = false;
            }
            const send_t0 = monotonicNowNs();
            const outcome = sendUdp(ctx, p.conn_id, buffer[start..end]);
            delta.addSendNs(monotonicNowNs() -| send_t0);
            switch (outcome) {
                .complete => {
                    app.shm_pool.releaseBuffer(p.buf_index);
                    const total_len = p.len;
                    shard.detachDirectPending(slot_index);
                    delta.consumed += 1;
                    delta.bytes += total_len;
                    items += 1;
                },
                .terminal => {
                    app.shm_pool.releaseBuffer(p.buf_index);
                    shard.detachDirectPending(slot_index);
                    delta.dropped += 1;
                    delta.consumed += 1;
                    items += 1;
                },
                .retry, .partial => {
                    delta.retries += 1;
                    p.next_retry_ns = now_ns + retry_delay_ns;
                },
            }
            continue;
        }
        if (p.is_lent) {
            if (owner_id == null) {
                owner_id = protocol.context.enterConfiguredExecutionRetry(64) catch {
                    delta.retries += 1;
                    p.next_retry_ns = now_ns + retry_delay_ns;
                    continue;
                };
            }
            if (!protocol_locked) {
                protocol.lockProtocol();
                protocol_locked = true;
            }
            const remaining_off = p.offset + p.sent;
            const lent = lentPayloadSlice(app, cfg, shard_index, p.buf_index, remaining_off, remaining_len) orelse {
                returnLentChunk(app, p.lent_queue, p.buf_index, p.generation);
                shard.detachDirectPending(slot_index);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                continue;
            };
            const send_t0 = monotonicNowNs();
            const outcome = sendLentSlice(protocol, app, p.conn_id, p.buf_index, p.generation, lent.slice);
            delta.addSendNs(monotonicNowNs() -| send_t0);
            switch (outcome.kind) {
                .transferred => {
                    const total_len = p.len;
                    shard.detachDirectPending(slot_index);
                    delta.consumed += 1;
                    delta.bytes += total_len;
                    items += 1;
                },
                .complete_copy => {
                    returnLentChunk(app, p.lent_queue, p.buf_index, p.generation);
                    const total_len = p.len;
                    shard.detachDirectPending(slot_index);
                    delta.consumed += 1;
                    delta.bytes += total_len;
                    items += 1;
                },
                .terminal => {
                    returnLentChunk(app, p.lent_queue, p.buf_index, p.generation);
                    shard.detachDirectPending(slot_index);
                    delta.dropped += 1;
                    delta.consumed += 1;
                    items += 1;
                },
                .already_claimed => {
                    shard.detachDirectPending(slot_index);
                    delta.dropped += 1;
                    delta.consumed += 1;
                    items += 1;
                },
                .partial => {
                    p.sent += @intCast(outcome.bytes);
                    delta.retries += 1;
                    p.next_retry_ns = now_ns + retry_delay_ns;
                },
                .retry => {
                    delta.retries += 1;
                    p.next_retry_ns = now_ns + retry_delay_ns;
                },
            }
            continue;
        }
        if (owner_id == null) {
            owner_id = protocol.context.enterConfiguredExecutionRetry(64) catch {
                delta.retries += 1;
                p.next_retry_ns = now_ns + retry_delay_ns;
                continue;
            };
        }
        if (!protocol_locked) {
            protocol.lockProtocol();
            protocol_locked = true;
        }
        const buffer = app.shm_pool.getBufferSlice(p.buf_index) orelse {
            shard.detachDirectPending(slot_index);
            delta.dropped += 1;
            delta.consumed += 1;
            items += 1;
            continue;
        };
        const start = @as(usize, p.offset) + @as(usize, p.sent);
        const end = @as(usize, p.offset) + @as(usize, p.len);
        if (end > buffer.len or start > end) {
            app.shm_pool.releaseBuffer(p.buf_index);
            shard.detachDirectPending(slot_index);
            delta.dropped += 1;
            delta.consumed += 1;
            items += 1;
            continue;
        }
        const send_t0 = monotonicNowNs();
        const outcome = sendTcpSlice(protocol, p.conn_id, buffer[start..end]);
        delta.addSendNs(monotonicNowNs() -| send_t0);
        switch (outcome) {
            .complete => {
                app.shm_pool.releaseBuffer(p.buf_index);
                const total_len = p.len;
                shard.detachDirectPending(slot_index);
                delta.consumed += 1;
                delta.bytes += total_len;
                items += 1;
            },
            .terminal => {
                app.shm_pool.releaseBuffer(p.buf_index);
                shard.detachDirectPending(slot_index);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
            },
            .partial => |n| {
                p.sent += @intCast(n);
                delta.retries += 1;
                p.next_retry_ns = now_ns + retry_delay_ns;
            },
            .retry => {
                delta.retries += 1;
                p.next_retry_ns = now_ns + retry_delay_ns;
            },
        }
    }

    // 2) 消费 lane 头部：立即推进 read_index（阻塞时所有权移入 pending slab），
    //    同连接有 pending 时新描述符进入同连接 pending 链尾部，保证后缀顺序。
    const worker_count: usize = @max(@as(usize, layout.worker_count), 1);
    main_loop: while (items < budget) {
        const loop_now_ns = monotonicNowNs();
        if (window.exhausted(loop_now_ns)) {
            delta.budget_yields += 1;
            break :main_loop;
        }
        var found = false;
        const start = @as(usize, shard.direct_tx_cursor) % worker_count;
        for (0..worker_count) |worker_offset| {
            const worker_usize = (start + worker_offset) % worker_count;
            const worker: u16 = @intCast(worker_usize);
            const index = laneIndex(layout, worker, shard_index);
            const lane = sd.laneControlPtr(region, layout, index);
            const w = lane.write_index.load(.acquire);
            const r = lane.read_index.load(.monotonic);
            if (w == r) continue;
            if (lane.capacity != layout.ring_capacity or
                lane.mask != layout.ring_mask or
                lane.kind != @intFromEnum(sd.LaneKind.app_tx_submit) or
                lane.worker_index != worker or
                lane.shard_index != shard_index or
                lane.epoch != generation)
            {
                lane.read_index.store(w, .release);
                continue;
            }
            found = true;
            shard.direct_tx_cursor = @intCast((worker_usize + 1) % worker_count);
            const desc = sd.slotDescPtr(region, layout, index, r).*;
            const now_ns = loop_now_ns;
            const is_lent = desc.kind == @intFromEnum(sd.SubmitKind.lent_tx) and
                (desc.flags & ShmDescriptor.FLAG_LENT) != 0;
            const is_copy = desc.kind == @intFromEnum(sd.SubmitKind.copy_tx) and
                (desc.flags & ShmDescriptor.FLAG_LENT) == 0;
            const route_ok = desc.worker_index == worker and desc.shard_index == shard_index;
            const desc_kind_ok = (is_lent or is_copy) and route_ok;
            const copy_buf_valid = desc.buf_index != 0 and desc.buf_index < app.shm_pool.header.buffer_count;
            const charge_bytes: u32 = if (desc_kind_ok and desc.len != 0 and (is_lent or copy_buf_valid))
                @min(desc.len, window.max_bytes)
            else
                0;
            if (!window.tryCharge(1, charge_bytes, now_ns)) {
                delta.budget_yields += 1;
                break :main_loop;
            }
            delta.addLaneAge(queueAgeNs(desc.enqueueNs(), now_ns));
            if (!desc_kind_ok) {
                advance(lane, r);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                break;
            }
            if (is_lent) {
                if (desc.generation == 0) {
                    app.recordUnreclaimedLent(1);
                    advance(lane, r);
                    delta.dropped += 1;
                    delta.consumed += 1;
                    items += 1;
                    break;
                }
                const lent = lentPayloadSlice(app, cfg, shard_index, desc.buf_index, desc.buf_offset, desc.len) orelse {
                    app.recordUnreclaimedLent(1);
                    advance(lane, r);
                    delta.dropped += 1;
                    delta.consumed += 1;
                    items += 1;
                    break;
                };
                if (shard.hasDirectPendingForConn(desc.conn_id)) {
                    if (!storeDirectPending(shard, desc, r, true, lent.logical_queue, false, 0, 0)) {
                        delta.pending_full += 1;
                        break;
                    }
                    advance(lane, r);
                    break;
                }
                if (owner_id == null) {
                    owner_id = protocol.context.enterConfiguredExecutionRetry(64) catch {
                        if (storeDirectPending(shard, desc, r, true, lent.logical_queue, false, 0, now_ns + retry_delay_ns)) {
                            advance(lane, r);
                            delta.retries += 1;
                        } else {
                            delta.pending_full += 1;
                        }
                        break;
                    };
                }
                if (!protocol_locked) {
                    protocol.lockProtocol();
                    protocol_locked = true;
                }
                const send_t0 = monotonicNowNs();
                const outcome = sendLentSlice(protocol, app, desc.conn_id, desc.buf_index, desc.generation, lent.slice);
                delta.addSendNs(monotonicNowNs() -| send_t0);
                switch (outcome.kind) {
                    .transferred => {
                        advance(lane, r);
                        delta.consumed += 1;
                        delta.bytes += desc.len;
                        items += 1;
                    },
                    .complete_copy => {
                        returnLentChunk(app, lent.logical_queue, desc.buf_index, desc.generation);
                        advance(lane, r);
                        delta.consumed += 1;
                        delta.bytes += desc.len;
                        items += 1;
                    },
                    .terminal => {
                        returnLentChunk(app, lent.logical_queue, desc.buf_index, desc.generation);
                        advance(lane, r);
                        delta.dropped += 1;
                        delta.consumed += 1;
                        items += 1;
                    },
                    .already_claimed => {
                        advance(lane, r);
                        delta.dropped += 1;
                        delta.consumed += 1;
                        items += 1;
                    },
                    .partial => {
                        if (storeDirectPending(shard, desc, r, true, lent.logical_queue, false, @intCast(outcome.bytes), now_ns + retry_delay_ns)) {
                            advance(lane, r);
                            delta.retries += 1;
                        } else {
                            delta.pending_full += 1;
                        }
                    },
                    .retry => {
                        if (storeDirectPending(shard, desc, r, true, lent.logical_queue, false, 0, now_ns + retry_delay_ns)) {
                            advance(lane, r);
                            delta.retries += 1;
                        } else {
                            delta.pending_full += 1;
                        }
                    },
                }
                break;
            }
            if (!copy_buf_valid) {
                advance(lane, r);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                break;
            }
            const buffer = app.shm_pool.getBufferSlice(desc.buf_index) orelse {
                advance(lane, r);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                break;
            };
            const buf_offset: usize = desc.buf_offset;
            const len: usize = desc.len;
            if (buf_offset > buffer.len or len > buffer.len - buf_offset) {
                app.shm_pool.releaseBuffer(desc.buf_index);
                advance(lane, r);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                break;
            }
            if (len == 0) {
                app.shm_pool.releaseBuffer(desc.buf_index);
                advance(lane, r);
                delta.dropped += 1;
                delta.consumed += 1;
                items += 1;
                break;
            }
            const payload = buffer[buf_offset .. buf_offset + len];

            if (desc.flags & ShmDescriptor.FLAG_UDP != 0) {
                if (protocol_locked) {
                    protocol.unlockProtocol();
                    protocol_locked = false;
                }
                const send_t0 = monotonicNowNs();
                const outcome = sendUdp(ctx, desc.conn_id, payload);
                delta.addSendNs(monotonicNowNs() -| send_t0);
                switch (outcome) {
                    .complete => {
                        app.shm_pool.releaseBuffer(desc.buf_index);
                        advance(lane, r);
                        delta.consumed += 1;
                        delta.bytes += desc.len;
                        items += 1;
                    },
                    .terminal => {
                        app.shm_pool.releaseBuffer(desc.buf_index);
                        advance(lane, r);
                        delta.dropped += 1;
                        delta.consumed += 1;
                        items += 1;
                    },
                    .retry, .partial => {
                        if (storeDirectPending(shard, desc, r, false, 0, true, 0, now_ns + retry_delay_ns)) {
                            advance(lane, r);
                            delta.retries += 1;
                        } else {
                            delta.pending_full += 1;
                        }
                    },
                }
                break;
            }

            if (shard.hasDirectPendingForConn(desc.conn_id)) {
                if (!storeDirectPending(shard, desc, r, false, 0, false, 0, 0)) {
                    delta.pending_full += 1;
                    break;
                }
                advance(lane, r);
                break;
            }
            if (owner_id == null) {
                owner_id = protocol.context.enterConfiguredExecutionRetry(64) catch {
                    if (storeDirectPending(shard, desc, r, false, 0, false, 0, now_ns + retry_delay_ns)) {
                        advance(lane, r);
                        delta.retries += 1;
                    } else {
                        delta.pending_full += 1;
                    }
                    break;
                };
            }
            if (!protocol_locked) {
                protocol.lockProtocol();
                protocol_locked = true;
            }
            const send_t0 = monotonicNowNs();
            const outcome = sendTcpSlice(protocol, desc.conn_id, payload);
            delta.addSendNs(monotonicNowNs() -| send_t0);
            switch (outcome) {
                .complete => {
                    app.shm_pool.releaseBuffer(desc.buf_index);
                    advance(lane, r);
                    delta.consumed += 1;
                    delta.bytes += desc.len;
                    items += 1;
                },
                .terminal => {
                    app.shm_pool.releaseBuffer(desc.buf_index);
                    advance(lane, r);
                    delta.dropped += 1;
                    delta.consumed += 1;
                    items += 1;
                },
                .retry => {
                    if (storeDirectPending(shard, desc, r, false, 0, false, 0, now_ns + retry_delay_ns)) {
                        advance(lane, r);
                        delta.retries += 1;
                    } else {
                        delta.pending_full += 1;
                    }
                },
                .partial => |n| {
                    if (storeDirectPending(shard, desc, r, false, 0, false, @intCast(n), now_ns + retry_delay_ns)) {
                        advance(lane, r);
                        delta.retries += 1;
                    } else {
                        delta.pending_full += 1;
                    }
                },
            }
            break;
        }
        if (!found) break :main_loop;
    }
    if (delta.pending_full != 0) {
        shard.direct_tx_backoff_until_ns = monotonicNowNs() + retry_delay_ns;
    } else {
        shard.direct_tx_backoff_until_ns = 0;
    }
    return items;
}

test "shard_direct_consume: lanes validate descriptors, reclaim buffers and recover pending" {
    const testing = std.testing;
    const config_access = @import("../../config_access.zig");
    const app_runtime_mod = @import("app_runtime.zig");
    const attach_mod = @import("../../ipc/uds/shard_direct_attach.zig");

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/pool", .{tmp.sub_path});
    var app: App = undefined;
    app.rx_efd = -1;
    app.tx_efd = -1;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.has_shm_pool = true;
    app.stopping = std.atomic.Value(bool).init(false);
    app.pool_closed = false;
    app.runtime_conns_count = std.atomic.Value(usize).init(0);
    app.shard_direct_fd = -1;
    app.shard_direct_mapping = null;
    app.shard_direct_layout = null;

    var cfg = config_access.get().*;
    cfg.backend = .tap;
    cfg.app_shard_count = 1;
    const runtime = try app_runtime_mod.AppRuntime.create(testing.allocator, 810, 1010, cfg);
    const ctx = try AppContext.init(testing.allocator, 810, runtime);
    defer ctx.deinit();
    ctx.app_opaque = &app;

    var attachment = try attach_mod.create(810, 7, 2, 1, 0, 4);
    defer attachment.destroy();
    app.shard_direct_mapping = attachment.mapping;
    app.shard_direct_layout = attachment.layout;
    ctx.shard_direct_active.store(true, .release);
    const layout = attachment.layout;
    const lane = sd.laneControlPtr(attachment.mapping, layout, 0);

    try testing.expect(!hasPendingInShard(ctx, 0));

    const slot0 = sd.slotDescPtr(attachment.mapping, layout, 0, 0);
    slot0.* = .{
        .conn_id = 1,
        .buf_index = 0,
        .buf_offset = 0,
        .len = 4,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(1, .release);
    try testing.expect(hasPendingInShard(ctx, 0));
    try testing.expect(hasPendingForConnInShard(ctx, 0, 1));
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 2));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 8));
    try testing.expectEqual(@as(u64, 1), lane.read_index.load(.acquire));
    try testing.expect(!hasPendingInShard(ctx, 0));
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 1), ctx.direct_tx_consumed.load(.monotonic));
    try testing.expectEqual(@as(u64, 1), ctx.direct_tx_dropped.load(.monotonic));

    const buf_idx = app.shm_pool.allocBuffer().?;
    try testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[buf_idx].load(.acquire));
    const slot1 = sd.slotDescPtr(attachment.mapping, layout, 0, 1);
    slot1.* = .{
        .conn_id = 2,
        .buf_index = buf_idx,
        .buf_offset = 2000,
        .len = 100,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    slot1.setEnqueueNs(@import("../core/runtime_tx.zig").monotonicNowNs() -| 1_000_000);
    lane.write_index.store(2, .release);
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 8));
    try testing.expectEqual(@as(u64, 2), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_idx].load(.acquire));
    try testing.expect(ctx.direct_tx_lane_age_ns_max.load(.monotonic) >= 900_000);

    const buf2 = app.shm_pool.allocBuffer().?;
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{
        .active = true,
        .conn_id = 3,
        .buf_index = buf2,
        .offset = 2048,
        .len = 1,
        .sent = 0,
    };
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 1;
    try testing.expect(hasPendingInShard(ctx, 0));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 8));
    try testing.expectEqual(@as(u64, 2), lane.read_index.load(.acquire));
    try testing.expect(!ctx.stack_runtime.app_shards[0].direct_tx_pending[0].active);
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf2].load(.acquire));
    // pending 描述符不再占用 lane 槽位；对齐后续测试读指针到 3。
    lane.read_index.store(3, .release);
    lane.write_index.store(3, .release);

    // 两个 worker lane 都积压：游标轮转使单轮预算下两 lane 均获得服务。
    const lane1_index = laneIndex(layout, 1, 0);
    const lane1 = sd.laneControlPtr(attachment.mapping, layout, lane1_index);
    const slot_lane0 = sd.slotDescPtr(attachment.mapping, layout, 0, 3);
    slot_lane0.* = .{
        .conn_id = 10,
        .buf_index = 0,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(4, .release);
    const slot_lane1 = sd.slotDescPtr(attachment.mapping, layout, lane1_index, 0);
    slot_lane1.* = .{
        .conn_id = 11,
        .buf_index = 0,
        .worker_index = 1,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane1.write_index.store(1, .release);
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 1), lane1.read_index.load(.acquire));
    try testing.expectEqual(@as(u64, 3), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 4), lane.read_index.load(.acquire));
    try testing.expect(!hasPendingInShard(ctx, 0));

    // lent 描述符在非 AF_XDP/tap 下无法解析 UMEM 几何：丢弃推进但不得把
    // chunk 序号误当 SHM buffer 释放。
    const free_before = app.shm_pool.header.free_stack_top;
    const consumed_before = ctx.direct_tx_consumed.load(.monotonic);
    const dropped_before = ctx.direct_tx_dropped.load(.monotonic);
    const slot_lent = sd.slotDescPtr(attachment.mapping, layout, 0, 4);
    slot_lent.* = .{
        .conn_id = 12,
        .buf_index = 1,
        .generation = 5,
        .len = 16,
        .worker_index = 0,
        .shard_index = 0,
        .flags = @intCast(zabi.ipc.ShmDescriptor.FLAG_LENT),
        .kind = @intFromEnum(sd.SubmitKind.lent_tx),
    };
    lane.write_index.store(5, .release);
    try testing.expect(hasPendingForConnInShard(ctx, 0, 12));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 5), lane.read_index.load(.acquire));
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 12));
    try testing.expectEqual(consumed_before + 1, ctx.direct_tx_consumed.load(.monotonic));
    try testing.expectEqual(dropped_before + 1, ctx.direct_tx_dropped.load(.monotonic));
    try testing.expectEqual(free_before, app.shm_pool.header.free_stack_top);

    // D4.3: copy/lent 混合描述符在同 lane 内严格按 FIFO 消费。
    const slot_mix0 = sd.slotDescPtr(attachment.mapping, layout, 0, 5);
    slot_mix0.* = .{
        .conn_id = 20,
        .buf_index = 0,
        .len = 4,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    const slot_mix1 = sd.slotDescPtr(attachment.mapping, layout, 0, 6);
    slot_mix1.* = .{
        .conn_id = 21,
        .buf_index = 1,
        .generation = 9,
        .len = 16,
        .worker_index = 0,
        .shard_index = 0,
        .flags = @intCast(zabi.ipc.ShmDescriptor.FLAG_LENT),
        .kind = @intFromEnum(sd.SubmitKind.lent_tx),
    };
    const slot_mix2 = sd.slotDescPtr(attachment.mapping, layout, 0, 7);
    slot_mix2.* = .{
        .conn_id = 22,
        .buf_index = 0,
        .len = 4,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(8, .release);
    try testing.expect(hasPendingForConnInShard(ctx, 0, 20));
    try testing.expect(hasPendingForConnInShard(ctx, 0, 21));
    try testing.expect(hasPendingForConnInShard(ctx, 0, 22));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 6), lane.read_index.load(.acquire));
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 20));
    try testing.expect(hasPendingForConnInShard(ctx, 0, 21));
    try testing.expect(hasPendingForConnInShard(ctx, 0, 22));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 7), lane.read_index.load(.acquire));
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 21));
    try testing.expect(hasPendingForConnInShard(ctx, 0, 22));
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 8), lane.read_index.load(.acquire));
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 22));
    try testing.expect(!hasPendingInShard(ctx, 0));

    // D6.7: lane0 存在未到期 pending 时，lane1（worker1）仍可继续消费，
    // 且未到期 pending 不视为可运行工作（不阻止睡眠/不忙重试）。
    const fut = @import("../core/runtime_tx.zig").monotonicNowNs() + 1_000_000_000;
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{
        .active = true,
        .conn_id = 31,
        .buf_index = 0,
        .len = 4,
        .next_retry_ns = fut,
    };
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 1;
    try testing.expect(!hasRunnableInShard(ctx, 0, @import("../core/runtime_tx.zig").monotonicNowNs()));
    try testing.expectEqual(@as(?u64, fut), nextRetryDeadlineNs(ctx, 0));
    const slot_lane1_tail = sd.slotDescPtr(attachment.mapping, layout, lane1_index, 1);
    slot_lane1_tail.* = .{
        .conn_id = 30,
        .buf_index = 0,
        .len = 4,
        .worker_index = 1,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane1.write_index.store(2, .release);
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 2), lane1.read_index.load(.acquire));
    try testing.expect(ctx.stack_runtime.app_shards[0].direct_tx_pending[0].active);
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{};
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 0;
    try testing.expectEqual(@as(?u64, null), nextRetryDeadlineNs(ctx, 0));
    try testing.expect(!hasPendingInShard(ctx, 0));

    // D6.7: 同 lane 内阻塞连接不阻塞其他连接；同连接后缀进入 pending 链保持顺序。
    const buf_a = app.shm_pool.allocBuffer().?;
    const buf_b = app.shm_pool.allocBuffer().?;
    const far_ns = @import("../core/runtime_tx.zig").monotonicNowNs() + 1_000_000_000;
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{
        .active = true,
        .conn_id = 40,
        .buf_index = buf_a,
        .offset = 2048,
        .len = 4,
        .next_retry_ns = far_ns,
    };
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 1;
    // 其他连接 conn41：即使 pending[0] 未到期，也在同 lane 正常消费（这里无真实连接 -> terminal 丢弃）。
    const slot_other = sd.slotDescPtr(attachment.mapping, layout, 0, 8);
    slot_other.* = .{
        .conn_id = 41,
        .buf_index = 0,
        .len = 4,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(9, .release);
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 9), lane.read_index.load(.acquire));
    try testing.expect(ctx.stack_runtime.app_shards[0].direct_tx_pending[0].active);

    // 同连接 conn40 的后缀描述符：进入 pending 链而不是在 lane 头阻塞。
    const slot_suffix = sd.slotDescPtr(attachment.mapping, layout, 0, 9);
    slot_suffix.* = .{
        .conn_id = 40,
        .buf_index = buf_b,
        .len = 4,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(10, .release);
    try testing.expectEqual(@as(usize, 0), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 10), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(i16, 1), ctx.stack_runtime.app_shards[0].direct_tx_pending[0].next_same_conn);
    try testing.expect(ctx.stack_runtime.app_shards[0].direct_tx_pending[1].active);
    try testing.expect(ctx.stack_runtime.app_shards[0].direct_tx_pending[1].has_older);
    try testing.expect(ctx.stack_runtime.app_shards[0].direct_pending_high_water >= 2);

    // 旧 pending 到期且因越界 buffer 被丢弃：解除链，后缀 pending 才变为可运行并被处理。
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0].next_retry_ns = 0;
    try testing.expectEqual(@as(usize, 2), drainForShard(ctx, 0, 8));
    try testing.expect(!ctx.stack_runtime.app_shards[0].direct_tx_pending[0].active);
    try testing.expect(!ctx.stack_runtime.app_shards[0].direct_tx_pending[1].active);
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_a].load(.acquire));
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_b].load(.acquire));
    try testing.expect(!hasPendingInShard(ctx, 0));

    // pending slab 满：有同连接 pending 的新描述符保留在 lane 头（有界背压），并计数。
    const buf_c = app.shm_pool.allocBuffer().?;
    const full_far = @import("../core/runtime_tx.zig").monotonicNowNs() + 1_000_000_000;
    for (&ctx.stack_runtime.app_shards[0].direct_tx_pending) |*p| {
        p.* = .{
            .active = true,
            .conn_id = 40,
            .buf_index = 0,
            .len = 0,
            .next_retry_ns = full_far,
        };
    }
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = ~@as(u64, 0);
    const slot_full = sd.slotDescPtr(attachment.mapping, layout, 0, 10);
    slot_full.* = .{
        .conn_id = 40,
        .buf_index = buf_c,
        .len = 4,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(11, .release);
    const full_before = ctx.direct_tx_pending_full.load(.monotonic);
    try testing.expectEqual(@as(usize, 0), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 10), lane.read_index.load(.acquire));
    try testing.expectEqual(full_before + 1, ctx.direct_tx_pending_full.load(.monotonic));
    try testing.expect(!hasRunnableInShard(ctx, 0, @import("../core/runtime_tx.zig").monotonicNowNs()));
    try testing.expect(nextRetryDeadlineNs(ctx, 0) != null);
    // 释放 pending slab 后同一描述符可被正常处理（无真实连接 -> terminal 丢弃并归还 buffer）。
    for (&ctx.stack_runtime.app_shards[0].direct_tx_pending) |*p| p.* = .{};
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 0;
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 11), lane.read_index.load(.acquire));
    try testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buf_c].load(.acquire));

    // 事件 kick：有协议/IO 进展时取消 head pending 退避，立即可重试。
    const far_kick = @import("../core/runtime_tx.zig").monotonicNowNs() + 1_000_000_000;
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{
        .active = true,
        .conn_id = 50,
        .buf_index = 0,
        .len = 0,
        .next_retry_ns = far_kick,
    };
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 1;
    try testing.expectEqual(@as(?u64, far_kick), nextRetryDeadlineNs(ctx, 0));
    kickPendingRetries(ctx, 0);
    try testing.expectEqual(@as(u32, 0), @as(u32, @truncate(ctx.stack_runtime.app_shards[0].direct_tx_pending[0].next_retry_ns)));
    try testing.expectEqual(@as(?u64, 0), nextRetryDeadlineNs(ctx, 0));
    try testing.expect(hasRunnableInShard(ctx, 0, @import("../core/runtime_tx.zig").monotonicNowNs()));
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{};
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 0;
    try testing.expect(!hasPendingInShard(ctx, 0));
    try testing.expectEqual(@as(usize, 0), ctx.stack_runtime.app_shards[0].directPendingCount());

    // D6.4/D5.4: 异常 worker/shard 描述符 fail-closed；陈旧 epoch lane 对齐读指针；
    // UDP pending 不参与 TCP close barrier；owner 线程绑定检查。
    try testing.expect(ctx.stack_runtime.app_shards[0].isOwnerThread());
    ctx.stack_runtime.app_shards[0].owner_thread_id.store(1, .release);
    try testing.expect(!ctx.stack_runtime.app_shards[0].isOwnerThread());
    ctx.stack_runtime.app_shards[0].owner_thread_id.store(0, .release);

    const consumed_before_bad = ctx.direct_tx_consumed.load(.monotonic);
    const dropped_before_bad = ctx.direct_tx_dropped.load(.monotonic);
    const slot_bad_worker = sd.slotDescPtr(attachment.mapping, layout, 0, 11);
    slot_bad_worker.* = .{
        .conn_id = 60,
        .buf_index = 0,
        .len = 4,
        .worker_index = 1,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(12, .release);
    try testing.expectEqual(@as(usize, 1), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 12), lane.read_index.load(.acquire));
    try testing.expectEqual(consumed_before_bad + 1, ctx.direct_tx_consumed.load(.monotonic));
    try testing.expectEqual(dropped_before_bad + 1, ctx.direct_tx_dropped.load(.monotonic));

    const slot_epoch = sd.slotDescPtr(attachment.mapping, layout, 0, 12);
    slot_epoch.* = .{
        .conn_id = 61,
        .buf_index = 0,
        .len = 4,
        .worker_index = 0,
        .shard_index = 0,
        .kind = @intFromEnum(sd.SubmitKind.copy_tx),
    };
    lane.write_index.store(13, .release);
    lane.epoch = 999;
    try testing.expectEqual(@as(usize, 0), drainForShard(ctx, 0, 1));
    try testing.expectEqual(@as(u64, 13), lane.read_index.load(.acquire));
    lane.epoch = 7;

    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{
        .active = true,
        .conn_id = 99,
        .buf_index = 0,
        .len = 4,
        .is_udp = true,
        .next_retry_ns = far_kick,
    };
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 1;
    try testing.expect(!hasPendingForConnInShard(ctx, 0, 99));
    try testing.expect(ctx.stack_runtime.app_shards[0].hasDirectPendingForConn(99));
    ctx.stack_runtime.app_shards[0].direct_tx_pending[0] = .{};
    ctx.stack_runtime.app_shards[0].direct_tx_pending_mask = 0;
}
