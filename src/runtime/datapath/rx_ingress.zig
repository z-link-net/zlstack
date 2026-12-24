//! RX 批量入站与路由（rx_ingress）。
//
// 从 app_runtime_worker.zig 提取的 RX 入站路径：
// - backend RX 批量接收（recvBackendRxBatch / ingestBackendRx / ingestBackendRxIntoScratch）
// - descriptor 准入与路由（admitRxDescriptors / submitTypedRxItem）
// - 批量 ingest（makeRxBatch / ingestPacketBatch / fastPathArpPackets）
// - ingress flow 过期（expireIngressFlows / activeIngressRouter）
//
// 这些函数接收 *AppRuntimeWorker 参数（与 physical_rx_reclaim.zig / tx_egress.zig 相同模式），
// app_runtime_worker.zig 的同名方法变为薄委托。
const std = @import("std");
const builtin = @import("builtin");
const zlink = @import("zlink");
const config = @import("../../config.zig");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;
const physical_rx_reclaim = @import("physical_rx_reclaim.zig");
const runtime_tx = @import("../core/runtime_tx.zig");
const rx_batch_mod = @import("rx_batch.zig");
const ingress_router_mod = @import("ingress_router.zig");
const ingress_parser = @import("ingress_parser.zig");
const trace = @import("../../observability/trace.zig");
const rate_limit_log = @import("../../common/rate_limit_log.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const queue_runtime_mod = @import("../app/app_io_lane.zig");
const swallowed = @import("../../common/swallowed.zig");

pub const packetData = ingress_parser.packetData;
pub const extractDestPort = ingress_parser.extractDestPort;
pub const extractFlowKey = ingress_parser.extractFlowKey;
pub const extractIngressFlowKey = ingress_parser.extractIngressFlowKey;
pub const isInitialTcpSyn = ingress_parser.isInitialTcpSyn;

pub const TypedSubmitResult = enum {
    /// 包元数据不是此 worker 可分类的 App flow。
    not_app,
    accepted,
    owner_pending,
    consumed,
};

/// 批量 typed-RX 延迟唤醒累积器：同一 batch 中多个包命中同一目标 shard 时
/// 只做一次 wakeWorker（seq fetchAdd + 可选 futex_wake），避免逐包唤醒。
/// 跨不同 AppContext 时先 flush 已累积目标。
pub const DeferredRxWakes = struct {
    ctx: ?*anyopaque = null,
    wake_fn: ?*const fn (*anyopaque, u16) void = null,
    mask: u64 = 0,

    pub fn note(
        self: *DeferredRxWakes,
        ctx: *anyopaque,
        wake_fn: *const fn (*anyopaque, u16) void,
        shard_index: u16,
    ) void {
        if (self.ctx) |existing| {
            if (existing != ctx) self.flush();
        }
        if (shard_index < 64) {
            self.ctx = ctx;
            self.wake_fn = wake_fn;
            self.mask |= @as(u64, 1) << @intCast(shard_index);
        } else {
            wake_fn(ctx, shard_index);
        }
    }

    pub fn flush(self: *DeferredRxWakes) void {
        if (self.ctx) |ctx| {
            if (self.wake_fn) |wake_fn| {
                var bits = self.mask;
                while (bits != 0) {
                    const shard: u16 = @intCast(@ctz(bits));
                    bits &= bits - 1;
                    wake_fn(ctx, shard);
                }
            }
        }
        self.ctx = null;
        self.wake_fn = null;
        self.mask = 0;
    }
};

fn wakeAppWorkerForShard(ctx_any: *anyopaque, shard_index: u16) void {
    const app_context_mod = @import("../app/app_context.zig");
    const ctx: *app_context_mod.AppContext = @ptrCast(@alignCast(ctx_any));
    ctx.wakeWorker(shard_index);
}

pub fn shouldReportPressure(count: usize) bool {
    return count == 1 or (count & (count - 1)) == 0;
}

pub fn boundedRxBatchLimit(global_batch: usize, configured_batch: usize, scratch_cap: usize, remaining_budget: usize) usize {
    return @min(@min(@min(global_batch, configured_batch), scratch_cap), remaining_budget);
}

pub fn consumeRxBudget(budget: usize, count: usize) !usize {
    if (count > budget) return error.BackendUnavailable;
    return budget - count;
}

pub fn recvBackendRxBatch(self: *AppRuntimeWorker, engine: ?*zlink.Engine, backend: @import("../../backend/trait.zig").BackendOps) !usize {
    const n = try ingestBackendRxIntoScratch(self, engine, backend, std.math.maxInt(usize));
    // mpsc_aggregate 路径：ingestBackendRx 会调用 incRxPackets，但本函数被
    // driveManyToMany 直接使用，必须在此补上计数器递增，否则 watchdog 看到的
    // rx_packets 恒为 0，BASELINE 永远无法捕获。
    if (n > 0) self.pc_batch.incRxPackets(n);
    return n;
}

pub fn makeRxBatch(self: *AppRuntimeWorker, count: usize, now_ns: u64) !void {
    self.rx_batch.clear();
    for (self.rx_packets[0..count]) |pkt| {
        // 存活时间戳只需批次粗粒度 IO 时钟
        // （driveCompletions 中收缩的 4 tick 时钟）；每包
        // clock_gettime 在高入站热路径上可测量到开销。
        // 只哈希固定 L2/L3/L4 头，不哈希载荷：载荷
        // 哈希对同一 flow 的每个包都不同，会污染
        // FlowScheduler 亲和表。
        const head = pkt.head();
        const flow_hash_len = @min(head.len, 64);
        // TCP 序列号与时间戳选项每个
        // 段都变化。复用稳定的五元组哈希，使一条连接
        // 保持一个 FlowScheduler 条目与 worker 亲和。
        const flow_hash = runtime_tx.flowHashForPacket(pkt) orelse
            std.hash.Wyhash.hash(0, head[0..flow_hash_len]);
        try self.rx_batch.append(.{
            .packet = pkt,
            .descriptor = .{
                .queue_id = self.queue_id,
                .buffer_id = @as(u32, @truncate(@intFromPtr(pkt))),
                .offset = pkt.data_off,
                .length = pkt.data_len,
                .flow_hash = flow_hash,
                .timestamp_ns = now_ns,
                .generation = pkt.lease_generation,
                .lease_id = pkt.lease_id,
            },
        });
    }
}

pub fn mapAdmissionReason(err: anyerror) rx_batch_mod.Reason {
    return switch (err) {
        error.InvalidDescriptor => .descriptor_invalid,
        error.InvalidTransition, error.StaleLease => .lease_invalid,
        error.NotOwner => .wrong_owner,
        error.QueueFull => .mailbox_full,
        error.LeaseTableFull, error.OutOfMemory => .allocation_failed,
        else => .allocation_failed,
    };
}

pub fn mapHandoffReason(err: anyerror) rx_batch_mod.Reason {
    return switch (err) {
        error.StaleGeneration => .stale_generation,
        error.StaleLease, error.InvalidLease => .lease_invalid,
        error.NotOwner => .wrong_owner,
        error.MailboxFull => .mailbox_full,
        error.InvalidRuntime, error.RuntimeNotReady => .runtime_unavailable,
        error.OutOfMemory => .allocation_failed,
        else => .runtime_unavailable,
    };
}

pub fn mapRouterReason(err: anyerror) rx_batch_mod.Reason {
    return switch (err) {
        error.FlowTableFull, error.ListenerTableFull => .allocation_failed,
        error.StaleGeneration => .stale_generation,
        error.RuntimeUnavailable => .runtime_unavailable,
        error.InvalidProtocol, error.AddressInUse => .descriptor_invalid,
        else => .runtime_unavailable,
    };
}

/// 释放已准入但不会到达协议引擎的项的队列本地
/// 描述符/租约。不匹配可能由 lane 头部较早的
/// 重排队描述符引起，因此先扫描并恢复
/// 中间描述符，再释放精确的当前租约。
pub fn releaseRejectedRxItem(self: *AppRuntimeWorker, item: *rx_batch_mod.Item) void {
    if (!item.admitted) return;
    _ = consumeAdmittedRxDescriptor(self, item);
}

pub fn admitRxDescriptors(self: *AppRuntimeWorker, batch: *rx_batch_mod.RxBatch) usize {
    const queue_runtime = (self.queue_runtime orelse return 0);
    var admitted: usize = 0;
    for (batch.items()) |*batch_item| {
        const pkt = batch_item.packet;
        const item = &batch_item.descriptor;
        _ = queue_runtime.admitPacket(self.worker_id, item.*, pkt, 1) catch |err| {
            batch_item.disposition = .rejected;
            const reason = mapAdmissionReason(err);
            batch_item.reason = reason;
            self.rx_batch.recordFailureReason(reason);
            rate_limit_log.warn("admitRxDescriptors: admitPacket failed queue={} buffer_id={} err={} (skipping packet)", .{ self.queue_id, item.buffer_id, err });
            continue;
        };
        item.generation = pkt.lease_generation;
        item.lease_id = pkt.lease_id;
        physical_rx_reclaim.syncPhysicalRxWitness(self, pkt);
        batch_item.admitted = true;
        batch_item.disposition = .local;
        batch_item.reason = .none;
        admitted += 1;
    }
    return admitted;
}

pub fn activeIngressRouter(self: *AppRuntimeWorker) ?*ingress_router_mod.IngressRouter {
    if (self.route_router) |router| return router;
    const runtime = @import("../core/init.zig").getOrNull() orelse return null;
    return runtime.ingress_router;
}

pub fn expireIngressFlows(self: *AppRuntimeWorker, now_ns: u64) void {
    if (!self.is_io_worker) return;
    if (now_ns < self.last_flow_expire_ns + @as(u64, self.cfg.ingress_flow_expire_interval_ms) * std.time.ns_per_ms) return;
    self.last_flow_expire_ns = now_ns;
    const router = activeIngressRouter(
        self,
    ) orelse return;
    const expired = router.expireIdle(
        now_ns,
        @as(u64, self.cfg.ingress_flow_idle_ms) * std.time.ns_per_ms,
        self.cfg.ingress_flow_expire_budget,
    );
    if (expired > 0) {
        std.log.debug("IngressRouter expired {} idle flows queue={} budget={}", .{ expired, self.queue_id, self.cfg.ingress_flow_expire_budget });
    }
}

pub fn rollbackPublishedIngressFlow(
    router: *ingress_router_mod.IngressRouter,
    key: ingress_router_mod.FlowKey,
    target: ingress_router_mod.AppRuntimeHandle,
) void {
    router.removeFlow(key, target) catch {
        swallowed.note(.runtime_best_effort);
    };
}

/// 恰好消费为某包准入的描述符。这延迟到
/// 路由分类之后，使 typed 移交在拒绝时能在其
/// 属主命令中保留源描述符。
pub fn popAdmittedRxDescriptor(self: *AppRuntimeWorker, item: *const rx_batch_mod.Item) bool {
    const source = self.queue_runtime orelse return false;
    // 在常规属主 FIFO 情况下，已准入项位于当前
    // 头部。消费它而无需分配/扫描大型回退
    // scratch 数组；不匹配则保持 lane 不变并落入
    // 现有的有界保序扫描。
    if (source.popExpected(self.worker_id, item.descriptor) catch |err| {
        std.log.err("popAdmittedRxDescriptor: expected pop failed queue={} buffer={} err={}", .{ self.queue_id, item.descriptor.buffer_id, err });
        return false;
    }) return true;
    var fallback_scratch: [64]@import("../../dispatch/descriptor_dispatch.zig").PacketDescriptor = undefined;
    const deferred = if (self.rx_deferred_scratch.len > 0)
        self.rx_deferred_scratch
    else
        fallback_scratch[0..];
    var deferred_count: usize = 0;
    while (deferred_count < deferred.len) {
        const popped = source.pop(self.worker_id) catch |err| {
            std.log.err("popAdmittedRxDescriptor: pop failed queue={} buffer={} err={}", .{ self.queue_id, item.descriptor.buffer_id, err });
            break;
        } orelse break;
        if (popped.buffer_id == item.descriptor.buffer_id and popped.queue_id == item.descriptor.queue_id) {
            for (deferred[0..deferred_count]) |descriptor_item| {
                source.requeue(self.worker_id, descriptor_item) catch |err| {
                    std.log.err("popAdmittedRxDescriptor: restore failed queue={} buffer={} err={}", .{ self.queue_id, descriptor_item.buffer_id, err });
                };
            }
            return true;
        }
        deferred[deferred_count] = popped;
        deferred_count += 1;
    }
    for (deferred[0..deferred_count]) |descriptor_item| {
        source.requeue(self.worker_id, descriptor_item) catch |err| {
            std.log.err("popAdmittedRxDescriptor: restore failed queue={} buffer={} err={}", .{ self.queue_id, descriptor_item.buffer_id, err });
        };
    }
    return false;
}

pub fn consumeAdmittedRxDescriptor(self: *AppRuntimeWorker, item: *rx_batch_mod.Item) bool {
    if (item.terminal_accounted) return true;
    if (!item.admitted) return false;
    const source = self.queue_runtime orelse {
        execution_paths.recordUnaccountedRelease();
        return false;
    };
    if (!popAdmittedRxDescriptor(self, item)) {
        execution_paths.recordUnaccountedRelease();
        return false;
    }
    source.releaseBuffer(self.worker_id, item.descriptor.buffer_id) catch {
        execution_paths.recordUnaccountedRelease();
        return false;
    };
    item.admitted = false;
    item.terminal_accounted = true;
    return true;
}

pub fn freeRejectedPacket(self: *AppRuntimeWorker, engine: *zlink.Engine, packet: *zlink.buffer.PacketBuf) void {
    _ = self;
    if (packet.free_cb) |callback| callback(packet) else engine.pool.free(packet);
}

pub fn claimProtocolOwner(item: *rx_batch_mod.Item, path: rx_batch_mod.IngressPath, owner: rx_batch_mod.ProtocolOwner) void {
    if (item.protocol_owner != .none and
        (item.protocol_owner != owner or item.ingress_path != path))
    {
        execution_paths.recordProtocolOwnerMismatch();
        return;
    }
    item.ingress_path = path;
    item.protocol_owner = owner;
}

pub fn recordIngressPath(self: *AppRuntimeWorker, item: *rx_batch_mod.Item, rejected: bool) void {
    if (item.path_recorded) {
        execution_paths.recordDuplicateIngest();
        return;
    }
    if (item.ingress_path != .typed_rx) return;
    const owner: execution_paths.ProtocolOwner = switch (item.protocol_owner) {
        .queue_owner => .queue_owner,
        .app_runtime => .app_runtime,
        .none => {
            execution_paths.recordProtocolOwnerMismatch();
            return;
        },
    };
    // P0-PERF: 批量化到 pc_batch，避免每包 3 次 atomic fetchAdd。
    self.pc_batch.recordIngressPathBatch(
        owner == .queue_owner,
        owner == .app_runtime,
        rejected,
    );
    item.path_recorded = true;
}

/// 面向测试兼容与非热路径调用方的直接（非批量）版本。
pub fn recordIngressPathDirect(item: *rx_batch_mod.Item, rejected: bool) void {
    if (item.path_recorded) {
        execution_paths.recordDuplicateIngest();
        return;
    }
    if (item.ingress_path != .typed_rx) return;
    const owner: execution_paths.ProtocolOwner = switch (item.protocol_owner) {
        .queue_owner => .queue_owner,
        .app_runtime => .app_runtime,
        .none => {
            execution_paths.recordProtocolOwnerMismatch();
            return;
        },
    };
    execution_paths.record(.typed, owner, rejected);
    item.path_recorded = true;
}

pub fn accountTerminal(item: *rx_batch_mod.Item) void {
    if (item.terminal_accounted) return;
    if (item.admitted) execution_paths.recordUnaccountedRelease();
    item.terminal_accounted = true;
}

pub fn recordQueueOwnerTerminal(self: *AppRuntimeWorker, item: *rx_batch_mod.Item, rejected: bool) void {
    _ = self;
    _ = rejected;
    accountTerminal(item);
}

/// 将 Router 选中的 App 包经由 typed 邮箱路由。返回
/// 非 `not_app` 结果表示该项是权威 App 流量（或
/// 显式的无 listener 兼容候选），且不得在 Router 失败后
/// 悄悄到达源 Engine。
pub fn submitTypedRxItem(self: *AppRuntimeWorker, engine: *zlink.Engine, item: *rx_batch_mod.Item, now_ns: u64) TypedSubmitResult {
    return submitTypedRxItemImpl(self, engine, item, now_ns, null);
}

fn submitTypedRxItemImpl(self: *AppRuntimeWorker, engine: *zlink.Engine, item: *rx_batch_mod.Item, now_ns: u64, deferred_wakes: ?*DeferredRxWakes) TypedSubmitResult {
    if (!self.is_io_worker) return .not_app;
    const packet = item.packet;
    const flow_key = extractIngressFlowKey(packet) orelse return .not_app;
    const router = activeIngressRouter(
        self,
    ) orelse {
        // 没有权威 Router 的可解析 App flow 不能
        // 归类为无 listener 的 legacy 包。应失败关闭，
        // 而不是让 Manager 投影或全局 Engine 接管。
        claimProtocolOwner(item, .typed_rx, .app_runtime);
        item.disposition = .rejected;
        item.reason = .runtime_unavailable;
        self.rx_batch.recordFailureReason(.runtime_unavailable);
        _ = consumeAdmittedRxDescriptor(self, item);
        freeRejectedPacket(self, engine, packet);
        return .consumed;
    };

    const port = extractDestPort(packet) orelse {
        claimProtocolOwner(item, .typed_rx, .app_runtime);
        item.disposition = .rejected;
        item.reason = .descriptor_invalid;
        self.rx_batch.recordFailureReason(.descriptor_invalid);
        _ = consumeAdmittedRxDescriptor(self, item);
        freeRejectedPacket(self, engine, packet);
        return .consumed;
    };
    const listener = switch (flow_key.protocol) {
        6 => ingress_router_mod.ListenerKey.tcp(port),
        17 => ingress_router_mod.ListenerKey.udp(port),
        else => unreachable,
    };

    // decideNew 是 Router 线性化的既有流/新流
    // 决策。它校验完整目标句柄，并在咨询 listener 前
    // 触及既有 flow 存活，因此 listener 重绑
    // 无法移动已建立的 flow。
    // Router 是权威；仅在显式 legacy 无 listener
    // 投影与诊断时咨询 Manager。
    const app_mgr = @import("../app/app_context.zig").getAppStackManager();
    const route_decision = if (isInitialTcpSyn(packet))
        router.decideNewConnectionWithPublication(flow_key, listener, now_ns)
    else
        router.decideNewWithPublication(flow_key, listener, now_ns);

    const target = switch (route_decision.decision) {
        // 此端口无 App 监听。该包不是 App 流量，因此
        // 保持物理 TAP 路径的常规本地 Engine 注入；不
        // 咨询 legacy Manager 投影，也不发布任何内容。
        .no_listener => return .not_app,
        .routed => |handle| handle,
        .rejected => |err| {
            claimProtocolOwner(item, .typed_rx, .app_runtime);
            item.disposition = .rejected;
            const reason = mapRouterReason(err);
            item.reason = reason;
            self.rx_batch.recordFailureReason(reason);
            _ = consumeAdmittedRxDescriptor(self, item);
            freeRejectedPacket(self, engine, packet);
            return .consumed;
        },
    };
    var handoff_committed = false;
    defer {
        if (route_decision.published and !handoff_committed) {
            rollbackPublishedIngressFlow(router, flow_key, target);
        }
    }

    claimProtocolOwner(item, .typed_rx, .app_runtime);

    const ctx = app_mgr.getAppContextForRuntimeHandleRetainedFast(target) orelse {
        // Router 选中了 App，但精确世代已不再
        // 可保留。这是权威拒绝，绝不是 legacy
        // 回退。
        item.disposition = .rejected;
        item.reason = .stale_generation;
        self.rx_batch.recordFailureReason(.stale_generation);
        _ = consumeAdmittedRxDescriptor(self, item);
        freeRejectedPacket(self, engine, packet);
        return .consumed;
    };
    defer ctx.releaseIngress();
    if (!ctx.stack_runtime.isRunning()) {
        item.disposition = .rejected;
        item.reason = .runtime_unavailable;
        self.rx_batch.recordFailureReason(.runtime_unavailable);
        ctx.recordFailureReason(.runtime_unavailable);
        _ = consumeAdmittedRxDescriptor(self, item);
        freeRejectedPacket(self, engine, packet);
        return .consumed;
    }

    const source = self.queue_runtime orelse {
        item.disposition = .rejected;
        item.reason = .runtime_unavailable;
        self.rx_batch.recordFailureReason(.runtime_unavailable);
        ctx.recordFailureReason(.runtime_unavailable);
        releaseRejectedRxItem(self, item);
        freeRejectedPacket(self, engine, packet);
        item.admitted = false;
        return .consumed;
    };
    const direct = if (source.bindingSnapshot()) |snapshot| snapshot.affinity.direct() else false;
    // 方案 B（设计评审 20261105）：QUIC 分片归属由显式 CID 登记表决定，不再用
    // “DCID 最低 1 bit + 端口奇偶”的公式——该公式输入只有 2 bit，单监听端口可达
    // 分片恒 ≤ 2，且与握手 Initial 的五元组路由不同源，会把 1-RTT 送到并未持有
    // 该连接的 shard 上。查找命中即回到连接归属分片；miss 时回退五元组路由并
    // 就地登记，使后续同连接报文命中。回退方向与建连包同源，因此天然正确。
    const shard_count = ctx.stack_runtime.shardCount();
    const quic_dcid = if (flow_key.protocol == 17 and shard_count > 1)
        ingress_parser.extractQuicShortDcid(packet, self.cfg.quic_dcid_len)
    else
        null;
    var target_shard = ctx.stack_runtime.shardForFlowKey(&flow_key);
    // 立项 20261107：按源 IP 的 QUIC Initial 分层诊断（纯观测，不影响任何判定）。
    // 判据是「Initial 长头」而非「Initial 且 SCID 为空」：真机抓包证实本仓库客户端
    // （zlbench→zlquic）的 Initial 一律带非空 SCID（TX 长头统一写 self.scid），
    // 旧判据会把首包全部丢掉。代价是 initial_new 含重传，但分层定位只需要
    // “这个源 IP 的 Initial 到底有没有到、有没有投出去”，含重传不影响结论。
    // 预门控直接复用已算好的 quic_dcid（只有短头能取到 DCID）：非空即 1-RTT，
    // 整体跳过，避免每包原子写污染数据面热路径。判据与 quic_new_conn_placement
    // 门控无关：flow_hash 模式（特性一关闭态）下同样要能回答归属问题。
    // handoff 结果由下方 defer 在函数退出时回写。
    var quic_src_bucket: ?usize = null;
    if (flow_key.protocol == 17 and shard_count > 1 and quic_dcid == null) {
        router.recordQuicSrcLadder(.udp_probe_seen);
        if (ingress_parser.extractQuicLongHeader(packet, ingress_parser.QUIC_MAX_CID_LEN)) |lh| {
            if (lh.kind != .initial) {
                router.recordQuicSrcLadder(.kind_not_initial);
            } else if (ingress_parser.packetV4SrcIp(packet)) |src_ip| {
                router.recordQuicSrcLadder(if (lh.scid.len == 0) .initial_scid_empty else .initial_scid_nonempty);
                quic_src_bucket = router.recordQuicSrcInitial(src_ip, target_shard);
                router.recordQuicSrcLadder(if (quic_src_bucket == null) .bucket_unavailable else .recorded);
            } else {
                router.recordQuicSrcLadder(.v4_src_unavailable);
            }
        } else {
            router.recordQuicSrcLadder(.long_hdr_parse_null);
        }
    }
    defer {
        if (quic_src_bucket) |bucket| router.recordQuicSrcHandoff(bucket, handoff_committed);
    }
    if (quic_dcid) |dcid| {
        var cid_owner_confirmed = false;
        if (router.lookupCidRoute(dcid, now_ns)) |hit| {
            // 只接受仍指向本 App 且落在有效分片范围内的条目；否则按 miss 自愈。
            if (hit.target.same(target) and @as(usize, hit.shard_index) < shard_count) {
                target_shard = @intCast(hit.shard_index);
                cid_owner_confirmed = true;
            }
        }
        // app_shard_count 类型为 u16，因此 target_shard 必然可无宽地回到 u16。
        if (!cid_owner_confirmed) router.registerCidRoute(target, @intCast(target_shard), dcid, now_ns);
    } else if (flow_key.protocol == 17 and shard_count > 1 and
        self.cfg.quic_new_conn_placement != .flow_hash)
    {
        // 立项 20261106 特性一（设计 §4.1.2）：Initial/Handshake 长头显式 placement。
        // 短头已在上面分支处理（长/短头判据互斥）；仅当门控非 flow_hash 时长头才参与
        // CID 路由——flow_hash 即特性一关闭态，行为与今天完全一致（零风险默认）。
        if (ingress_parser.extractQuicLongHeader(packet, ingress_parser.QUIC_MAX_CID_LEN)) |lh| {
            router.recordCidLongHdrParsed();
            var long_owner_confirmed = false;
            if (router.lookupCidRoute(lh.dcid, now_ns)) |hit| {
                // 命中即用登记 shard：长头由此获得命中能力（本特性核心收益）。
                if (hit.target.same(target) and @as(usize, hit.shard_index) < shard_count) {
                    target_shard = @intCast(hit.shard_index);
                    long_owner_confirmed = true;
                }
            }
            if (!long_owner_confirmed) {
                switch (lh.kind) {
                    .initial => {
                        // 客户端 Initial（首包与重传在本仓库同形：DCID 恒为原始 Dc，SCID 恒非空）。
                        // 【20261107 修复】旧门禁 `lh.scid.len == 0` 把非空 SCID 的 Initial 当成
                        // negotiation 重传而不换片；真机判据链实测一轮 614 个 Initial 全部
                        // initial_scid_nonempty，因此该门禁使 placement / 出向学习 / placement
                        // 直方图对本仓库客户端永不触发（配置静默失效）。判定体连同“必须同时
                        // 登记客户端 SCID 才能保住 same-source 不变量”的推演已下沉到
                        // `IngressRouter.placeQuicInitial`（可单测，见其注释）。
                        target_shard = router.placeQuicInitial(
                            target,
                            @intCast(target_shard),
                            lh.dcid,
                            lh.scid,
                            @intCast(shard_count),
                            self.cfg.quic_new_conn_placement,
                            now_ns,
                        );
                    },
                    else => {
                        // Handshake / 0-RTT 且 miss：五元组兜底 + 记 W1 唯一失效信号（≈0 门禁）。
                        // 不登记 Ds，避免污染出向 SCID 学习（f1d）应写入的正确 shard。
                        router.recordCidHandshakeMiss();
                    },
                }
            }
        }
    }
    if (flow_key.src_port == 20003 or flow_key.dst_port == 20003 or flow_key.src_port == 20006 or flow_key.dst_port == 20006) {
        std.log.warn("[PORT_TRACK] submitTypedRxItem port={} target_shard={} is_syn={}", .{
            if (flow_key.src_port == 8080) flow_key.dst_port else flow_key.src_port,
            target_shard,
            isInitialTcpSyn(packet),
        });
    }
    const spsc_reservation = if (!direct) blk: {
        break :blk ctx.stack_runtime.reserveRxEnvelopeToShard(target_shard, source) catch |err| {
            if (err == error.SpscDisabled) break :blk null;
            item.disposition = .rejected;
            item.reason = mapHandoffReason(err);
            self.rx_batch.recordFailureReason(item.reason);
            ctx.recordFailureReason(item.reason);
            releaseRejectedRxItem(self, item);
            freeRejectedPacket(self, engine, packet);
            return .consumed;
        };
    } else null;
    if (!direct and ctx.stack_runtime.lanes.rxSpscEnabled() and spsc_reservation == null) {
        item.disposition = .rejected;
        item.reason = .mailbox_full;
        self.rx_batch.recordFailureReason(.mailbox_full);
        ctx.recordFailureReason(.mailbox_full);
        execution_paths.recordLaneFull();
        releaseRejectedRxItem(self, item);
        freeRejectedPacket(self, engine, packet);
        return .consumed;
    }

    if (!popAdmittedRxDescriptor(self, item)) {
        if (spsc_reservation) |reservation| _ = ctx.stack_runtime.cancelReservedRx(reservation) catch {
            swallowed.note(.runtime_best_effort);
        };
        item.disposition = .rejected;
        item.reason = .lease_invalid;
        self.rx_batch.recordFailureReason(.lease_invalid);
        ctx.recordFailureReason(.lease_invalid);
        freeRejectedPacket(self, engine, packet);
        item.admitted = false;
        item.terminal_accounted = true;
        return .consumed;
    }

    const envelope = source.detachRxLeaseWithHandleAndMetadata(
        self.worker_id,
        packet,
        target,
        item.descriptor.flow_hash,
        item.descriptor.timestamp_ns,
    ) catch |err| {
        // DETACH_DIAG: 每秒 dump 一次 detach 失败的具体错误，定位停摆根因。
        const detach_diag = struct {
            threadlocal var last_ns: u64 = 0;
        };
        if (now_ns -| detach_diag.last_ns >= std.time.ns_per_s) {
            detach_diag.last_ns = now_ns;
            std.log.warn("DETACH_DIAG queue={} shard={} err={s} buffer_id={} lease_id={} pending={} cmd_depth={}", .{
                self.queue_id,
                target_shard,
                @errorName(err),
                item.descriptor.buffer_id,
                item.descriptor.lease_id,
                source.pending_rx_count(),
                source.rxOwnerCommandDepth(),
            });
        }
        if (spsc_reservation) |reservation| {
            ctx.stack_runtime.cancelReservedRx(reservation) catch |cancel_err| {
                ctx.stack_runtime.recordRxSpscRecoveryRequiredForShard(target_shard, source);
                std.log.err("submitTypedRxItem: RX SPSC reservation cancel failed queue={} err={}", .{ self.queue_id, cancel_err });
            };
        }
        source.releaseBuffer(self.worker_id, item.descriptor.buffer_id) catch {
            swallowed.note(.runtime_best_effort);
        };
        if (spsc_reservation != null) {
            ctx.stack_runtime.recordRxSpscSourceRestoreForShard(target_shard, source);
        }
        item.disposition = .rejected;
        const reason = mapHandoffReason(err);
        item.reason = reason;
        self.rx_batch.recordFailureReason(reason);
        ctx.recordFailureReason(reason);
        freeRejectedPacket(self, engine, packet);
        item.admitted = false;
        return .consumed;
    };
    // detachRxLease 在同一个 PacketBuf 上推进逻辑租约 ID；
    // 在任何直接或邮箱投递路径释放源移交前
    // 发布该新见证。
    physical_rx_reclaim.syncPhysicalRxWitness(self, packet);
    if (spsc_reservation != null) ctx.stack_runtime.recordRxSpscSourceDetachForShard(target_shard, source);
    item.admitted = false;
    if (direct) {
        ctx.stack_runtime.ingestRxDirect(
            target,
            target_shard,
            source,
            self.worker_id,
            envelope,
            now_ns,
        ) catch |err| {
            _ = source.executeRxOwnerCommand(self.worker_id, .{ .abort_and_requeue = .{
                .envelope = envelope,
                .descriptor = envelope.descriptor,
            } }) catch |rollback_err| {
                source.requestRxReclaim(envelope) catch {
                    swallowed.note(.runtime_best_effort);
                };
                rate_limit_log.warn("submitTypedRxItem: direct RX rollback deferred queue={} target={} err={}", .{ self.queue_id, target.slot, rollback_err });
            };
            item.disposition = .rejected;
            const reason = mapHandoffReason(err);
            item.reason = reason;
            self.rx_batch.recordFailureReason(reason);
            ctx.recordFailureReason(reason);
            item.admitted = false;
            return .consumed;
        };
        item.disposition = .typed_app;
        item.reason = .none;
        handoff_committed = true;
        return .accepted;
    }

    if (spsc_reservation) |reservation| {
        ctx.stack_runtime.commitReservedRx(reservation, envelope) catch |err| {
            ctx.stack_runtime.cancelReservedRx(reservation) catch |cancel_err| {
                ctx.stack_runtime.recordRxSpscRecoveryRequiredForShard(reservation.shard_index, source);
                std.log.err("submitTypedRxItem: RX SPSC commit rollback cancel failed queue={} err={}", .{ self.queue_id, cancel_err });
            };
            if (!ctx.stack_runtime.rollbackTypedRx(source, envelope)) {
                self.typed_rx_rollback_pressure +%= 1;
            }
            item.disposition = .rejected;
            item.reason = mapHandoffReason(err);
            self.rx_batch.recordFailureReason(item.reason);
            ctx.recordFailureReason(item.reason);
            item.admitted = false;
            return .owner_pending;
        };
    } else ctx.stack_runtime.submitRxEnvelopeToShard(target_shard, source, envelope) catch |err| {
        // 目标 AppRuntime 拥有回滚准入。若源
        // 属主命令邮箱已满，它将此精确 envelope 保留为
        // 残留；绕过该 API 会悄悄丢失租约。
        if (!ctx.stack_runtime.rollbackTypedRx(source, envelope)) {
            self.typed_rx_rollback_pressure +%= 1;
            if (shouldReportPressure(self.typed_rx_rollback_pressure)) {
                std.log.warn("submitTypedRxItem: App Runtime retained owner rollback residual queue={} target={} err={} pressure={}", .{ self.queue_id, target.slot, err, self.typed_rx_rollback_pressure });
            }
        }
        item.disposition = .rejected;
        const reason = mapHandoffReason(err);
        item.reason = reason;
        self.rx_batch.recordFailureReason(reason);
        ctx.recordFailureReason(reason);
        if (err == error.MailboxFull) execution_paths.recordLaneFull();
        if (err == error.StaleGeneration) execution_paths.recordGenerationStale();
        // detach 后源属主命令同时拥有描述符与包
        // 终端动作。不要在此释放或裸回退。
        item.admitted = false;
        return .owner_pending;
    };

    // lane/邮箱现在拥有 envelope，但 shard worker 可能
    // 停驻在空闲 futex：这是 typed RX 唯一的
    // 生产者侧唤醒边沿，typed RX 绕过了 engine 完成回调。
    if (deferred_wakes) |wakes| {
        wakes.note(@ptrCast(ctx), &wakeAppWorkerForShard, @intCast(target_shard));
    } else {
        ctx.wakeWorker(target_shard);
    }
    item.disposition = .typed_app;
    item.reason = .none;
    handoff_committed = true;
    return .accepted;
}

pub fn ingestPacketBatch(self: *AppRuntimeWorker, engine: *zlink.Engine, batch: *rx_batch_mod.RxBatch, now_ns: u64) void {
    if (batch.len() == 0) return;
    var deferred_rx_wakes = DeferredRxWakes{};
    defer deferred_rx_wakes.flush();
    var local_packets: [config.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined;
    var local_count: usize = 0;
    for (batch.items()) |*batch_item| {
        const pkt = batch_item.packet;
        if (batch_item.disposition == .rejected) {
            // RX_REJECT_DIAG: 每秒 dump 一个拒绝项的原因，定位停摆点。
            const reject_diag = struct {
                threadlocal var last_ns: u64 = 0;
            };
            if (now_ns -| reject_diag.last_ns >= std.time.ns_per_s) {
                reject_diag.last_ns = now_ns;
                std.log.warn("RX_REJECT_DIAG reason={s} ingress_path={s} owner={s} admitted={} buffer_id={} lease_id={}", .{
                    @tagName(batch_item.reason),
                    @tagName(batch_item.ingress_path),
                    @tagName(batch_item.protocol_owner),
                    batch_item.admitted,
                    batch_item.descriptor.buffer_id,
                    batch_item.descriptor.lease_id,
                });
            }
            recordIngressPath(self, batch_item, true);
            releaseRejectedRxItem(self, batch_item);
            freeRejectedPacket(self, engine, pkt);
            accountTerminal(batch_item);
            continue;
        }

        const typed_result = submitTypedRxItemImpl(self, engine, batch_item, now_ns, &deferred_rx_wakes);
        switch (typed_result) {
            .owner_pending, .consumed => {
                // SUBMIT_REJECT_DIAG: 每秒 dump 一个 submit 阶段拒绝项的原因。
                const submit_diag = struct {
                    threadlocal var last_ns: u64 = 0;
                };
                if (now_ns -| submit_diag.last_ns >= std.time.ns_per_s) {
                    submit_diag.last_ns = now_ns;
                    std.log.warn("SUBMIT_REJECT_DIAG result={s} reason={s} admitted={} buffer_id={} lease_id={} gen={}", .{
                        @tagName(typed_result),
                        @tagName(batch_item.reason),
                        batch_item.admitted,
                        batch_item.descriptor.buffer_id,
                        batch_item.descriptor.lease_id,
                        batch_item.descriptor.generation,
                    });
                }
                recordIngressPath(self, batch_item, true);
                accountTerminal(batch_item);
                continue;
            },
            .accepted => {
                if (batch_item.disposition == .typed_app) {
                    recordIngressPath(self, batch_item, false);
                    accountTerminal(batch_item);
                    continue;
                }
            },
            .not_app => {},
        }

        if (batch_item.disposition == .rejected) {
            recordIngressPath(self, batch_item, true);
            releaseRejectedRxItem(self, batch_item);
            freeRejectedPacket(self, engine, pkt);
            accountTerminal(batch_item);
            continue;
        }

        if (batch_item.disposition == .typed_app) {
            recordIngressPath(self, batch_item, false);
            accountTerminal(batch_item);
            continue;
        }

        // 非 App 流量（ARP 及其他物理引擎帧）保持
        // 常规本地 Engine 注入，无需任何 legacy 队列标记。
        if (!consumeAdmittedRxDescriptor(self, batch_item)) {
            std.log.err("ingestPacketBatch: source descriptor unavailable queue={} buffer={}", .{ self.queue_id, batch_item.descriptor.buffer_id });
            recordIngressPath(self, batch_item, true);
            accountTerminal(batch_item);
            freeRejectedPacket(self, engine, pkt);
            continue;
        }
        if (local_count == local_packets.len) {
            recordIngressPath(self, batch_item, true);
            accountTerminal(batch_item);
            freeRejectedPacket(self, engine, pkt);
            continue;
        }
        recordIngressPath(self, batch_item, false);
        accountTerminal(batch_item);
        local_packets[local_count] = pkt;
        local_count += 1;
    }
    if (local_count == 0) return;
    const source_packets = local_packets[0..local_count];
    // 逐包调试解码在启动期有用，但在高入站速率下是
    // 可测量的 Debug 构建热路径。每 64 批保留一个
    // 代表性包，使诊断仍可用，
    // 而无需解析并格式化每个包。
    if (builtin.mode == .Debug and self.stats_sample_tick & 63 == 0) {
        for (source_packets[0..1]) |pb| {
            const data = pb.head();
            if (data.len >= 14) {
                const dst_mac = data[0..6];
                const src_mac = data[6..12];
                const eth_type = (@as(u16, data[12]) << 8) | data[13];
                if (eth_type == 0x0800 and data.len >= 34) {
                    const proto = data[23];
                    const src_ip = data[26..30];
                    const dst_ip = data[30..34];
                    if (proto == 6 and data.len >= 54) {
                        const src_port = (@as(u16, data[34]) << 8) | data[35];
                        const dst_port = (@as(u16, data[36]) << 8) | data[37];
                        const tcp_flags = data[47];
                        const seq = std.mem.readInt(u32, data[38..42][0..4], .big);
                        const ack = std.mem.readInt(u32, data[42..46][0..4], .big);
                        std.log.debug("INGEST PACKET: len={} TCP src_ip={d}.{d}.{d}.{d}:{d} dst_ip={d}.{d}.{d}.{d}:{d} flags=0x{x} seq={} ack={} dst_mac={x}:{x}:{x}:{x}:{x}:{x}", .{ data.len, src_ip[0], src_ip[1], src_ip[2], src_ip[3], src_port, dst_ip[0], dst_ip[1], dst_ip[2], dst_ip[3], dst_port, tcp_flags, seq, ack, dst_mac[0], dst_mac[1], dst_mac[2], dst_mac[3], dst_mac[4], dst_mac[5] });
                    } else {
                        std.log.debug("INGEST PACKET: len={} IPv4 proto={} src_ip={d}.{d}.{d}.{d} dst_ip={d}.{d}.{d}.{d}", .{ data.len, proto, src_ip[0], src_ip[1], src_ip[2], src_ip[3], dst_ip[0], dst_ip[1], dst_ip[2], dst_ip[3] });
                    }
                } else {
                    if (eth_type == 0x0806 and data.len >= 42) {
                        const oper = (@as(u16, data[20]) << 8) | data[21];
                        const sha = data[22..28];
                        const spa = data[28..32];
                        const tha = data[32..38];
                        const tpa = data[38..42];
                        std.log.debug("INGEST ARP: oper={} sha={x:02}:{x:02}:{x:02}:{x:02}:{x:02}:{x:02} spa={d}.{d}.{d}.{d} tha={x:02}:{x:02}:{x:02}:{x:02}:{x:02}:{x:02} tpa={d}.{d}.{d}.{d}", .{ oper, sha[0], sha[1], sha[2], sha[3], sha[4], sha[5], spa[0], spa[1], spa[2], spa[3], tha[0], tha[1], tha[2], tha[3], tha[4], tha[5], tpa[0], tpa[1], tpa[2], tpa[3] });
                    } else {
                        std.log.debug("INGEST PACKET: len={} eth_type=0x{x} dst_mac={x}:{x}:{x}:{x}:{x}:{x} src_mac={x}:{x}:{x}:{x}:{x}:{x}", .{ data.len, eth_type, dst_mac[0], dst_mac[1], dst_mac[2], dst_mac[3], dst_mac[4], dst_mac[5], src_mac[0], src_mac[1], src_mac[2], src_mac[3], src_mac[4], src_mac[5] });
                    }
                }
            } else {
                std.log.debug("INGEST PACKET: short length={}", .{data.len});
            }
        }
    }

    if (!self.cfg.zero_copy) {
        var copied: [config.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined;
        var copied_count: usize = 0;
        for (source_packets) |pkt| {
            const clone = engine.pool.alloc(@intCast(self.queue_id), pkt.data_len) catch {
                if (pkt.free_cb) |cb| cb(pkt) else engine.pool.free(pkt);
                continue;
            };
            clone.data_off = engine.pool.packet_headroom;
            clone.data_len = pkt.data_len;
            clone.l2_len = pkt.l2_len;
            clone.l3_len = pkt.l3_len;
            clone.l4_len = pkt.l4_len;
            clone.ol_flags = pkt.ol_flags;
            @memcpy(
                clone.buf_addr[clone.data_off .. clone.data_off + clone.data_len],
                pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len],
            );
            if (pkt.free_cb) |cb| cb(pkt) else engine.pool.free(pkt);
            copied[copied_count] = clone;
            copied_count += 1;
        }
        if (copied_count > 0) {
            self.shard_stage_stats.zlink_ingest_calls += 1;
            engine.ingestBatch(copied[0..copied_count], now_ns);
        }
        self.shard_batch_stats.recordRx(source_packets.len);
        return;
    }

    self.shard_stage_stats.zlink_ingest_calls += 1;
    engine.ingestBatch(source_packets, now_ns);
    self.shard_batch_stats.recordRx(source_packets.len);
}

/// ARP 快速路径：在包进入 engine.processFrame 之前直接处理 ARP request。
/// 绕过 engine 状态机，防止 engine stall 时 ARP 超时导致 "No route to host"。
/// 返回剩余非 ARP 包数量；PacketBuf 和 descriptor 始终从同一 batch item 移除。
pub fn fastPathArpPackets(
    self: *AppRuntimeWorker,
    engine: *zlink.Engine,
    batch: *rx_batch_mod.RxBatch,
    now_ns: u64,
) usize {
    var index: usize = 0;

    while (index < batch.len()) {
        const item = batch.items()[index];
        const pkt = item.packet;
        if (item.disposition == .typed_app or item.disposition == .rejected) {
            index += 1;
            continue;
        }
        const arp_fast_path = @import("../core/arp_fast_path.zig");
        const data = pkt.head();
        if (data.len >= 42 and std.mem.readInt(u16, data[20..22], .big) == zlink.arp.ARP_OP_REPLY) {
            if (arp_fast_path.observeNeighbor(data, engine.cfg.iface.ip, engine.cfg.iface.mac)) |neighbor| {
                const manager = @import("../app/app_context.zig").getAppStackManager();
                manager.publishArpReply(neighbor.ip, neighbor.mac, engine.cfg.iface.ip, engine.cfg.iface.mac, now_ns);
            }
        }
        if (arp_fast_path.tryHandleArpFastPath(engine, self.queue_id, pkt, now_ns)) |reply| {
            // 释放原始 ARP request
            batch.items()[index].disposition = .rejected;
            batch.items()[index].reason = .none;
            releaseRejectedRxItem(self, &batch.items()[index]);
            if (pkt.free_cb) |cb| cb(pkt) else engine.pool.free(pkt);
            recordQueueOwnerTerminal(self, &batch.items()[index], false);

            // 推送 reply 到 engine TX ring（IO worker 会在 driveEngine 中 flush）
            if (!engine.tx.tx_ring.push(reply)) {
                freeRejectedPacket(self, engine, reply);
                self.pc_batch.incArpFastPathDropped();
            } else {
                self.pc_batch.incArpFastPathReply();
            }
            batch.removeAt(index);
            continue;
        }
        index += 1;
    }
    return batch.len();
}

pub fn ingestBackendRx(self: *AppRuntimeWorker, engine: *zlink.Engine, backend: @import("../../backend/trait.zig").BackendOps, now_ns: u64) !usize {
    var total_count: usize = 0;
    const cfg = self.cfg;
    // 带 EWMA 自适应批处理的 RX 轮询与协议注入。
    // 每 8 轮才读取跨核 ingress.depth() 并更新 EWMA，其余轮复用缓存预算
    // （消费者侧 SPSC 索引缓存行弹跳是 ingestBackendRx 最大自采样来源）。
    const adaptive_budget: usize = if (cfg.adaptive_batching) blk: {
        if (self.adaptive_tuner.shouldSampleUpdate()) {
            const q_depth = if (self.queue_runtime) |qr| qr.ingress.depth() else 0;
            break :blk self.adaptive_tuner.update(self.last_rx_count, q_depth);
        }
        break :blk self.adaptive_tuner.budget();
    } else cfg.protocol_ingest_budget;
    self.current_adaptive_budget = adaptive_budget;

    var ingest_budget: usize = adaptive_budget;
    const poll_budget: usize = if (cfg.adaptive_batching)
        @max(adaptive_budget / 2, 64)
    else
        @max(@as(usize, cfg.rx_poll_budget), 1);

    self.shard_stage_stats.backend_rx_calls += 1;
    while (ingest_budget > 0) {
        const poll_limit = @min(poll_budget, ingest_budget);
        const n = try ingestBackendRxIntoScratch(self, engine, backend, poll_limit);
        if (n == 0) break;
        if (n > poll_limit or n > ingest_budget) return error.BackendUnavailable;
        self.pc_batch.incRxPackets(n);
        try makeRxBatch(self, n, now_ns);
        // ── ARP 快速路径：在准入前拦截 ARP request ──
        // 绕过 engine.processFrame，防止 engine stall 时 ARP 超时。
        // 在 admitRxDescriptors 之前处理 ARP，ARP 包根本不会进入 source.ingress 队列，
        // 从而彻底杜绝 ARP 乱序弹出导致的 source.ingress FIFO 错位和 descriptor 堆积泄漏！
        const remaining = fastPathArpPackets(self, engine, &self.rx_batch, now_ns);
        if (remaining > 0) {
            _ = admitRxDescriptors(self, &self.rx_batch);
            ingestPacketBatch(self, engine, &self.rx_batch, now_ns);
        }
        total_count += n;
        ingest_budget = try consumeRxBudget(ingest_budget, n);
        if (ingest_budget == 0 and n != 0) {
            self.shard_stage_stats.ingest_budget_yields += 1;
        }
        if (n == poll_limit and poll_limit == poll_budget and ingest_budget != 0) {
            self.shard_stage_stats.rx_poll_yields += 1;
        }
    }
    self.last_rx_count = total_count;
    self.last_queue_depth = self.adaptive_tuner.cached_depth;
    return total_count;
}

pub fn ingestBackendRxIntoScratch(
    self: *AppRuntimeWorker,
    maybe_engine: ?*zlink.Engine,
    backend: @import("../../backend/trait.zig").BackendOps,
    max_packets: usize,
) !usize {
    const cfg = self.cfg;
    const scratch_cap = self.rx_scratch_slices.len;
    const batch_limit = boundedRxBatchLimit(config.GLOBAL_BATCH_SIZE, cfg.batch_size, scratch_cap, max_packets);
    if (batch_limit == 0) return 0;
    self.stats_sample_tick +%= 1;
    const do_sample = self.stats_sample_tick % 64 == 0;
    var n: usize = 0;
    if (backend.recvBatchPkt) |recv_pkt| {
        const backend_t0 = if (do_sample) runtime_tx.monotonicNowNs() else 0;
        n = recv_pkt(self.rx_raw[0..batch_limit]) catch 0;
        if (do_sample) {
            const backend_ns: u64 = runtime_tx.monotonicNowNs() - backend_t0;
            self.shard_stage_stats.backend_rx_calls += 1;
            self.shard_stage_stats.backend_rx_ns += backend_ns;
            if (backend_ns > self.shard_stage_stats.backend_rx_max_ns) {
                self.shard_stage_stats.backend_rx_max_ns = backend_ns;
            }
        }
        if (n == 0) return 0;
        if (n > batch_limit) return error.BackendUnavailable;
        if (self.queue_runtime) |queue_runtime| {
            queue_runtime.noteRx(self.worker_id) catch |err| {
                std.log.err("RX owner assertion failed queue={} worker={}: {}", .{ self.queue_id, self.worker_id, err });
                return error.BackendUnavailable;
            };
        }
        for (0..n) |i| {
            self.rx_packets[i] = @ptrCast(@alignCast(self.rx_raw[i]));
            if (maybe_engine) |rx_engine| {
                _ = physical_rx_reclaim.installPhysicalRxReclaim(self, rx_engine, self.rx_packets[i]);
            }
        }
        trace.emit(.rx_packet, 0, @intCast(n));
        return n;
    }
    const backend_t0 = if (do_sample) runtime_tx.monotonicNowNs() else 0;
    n = backend.recvBatch(self.rx_scratch_slices[0..batch_limit], self.rx_out_lens[0..batch_limit]) catch 0;
    if (do_sample) {
        const backend_ns: u64 = runtime_tx.monotonicNowNs() - backend_t0;
        self.shard_stage_stats.backend_rx_calls += 1;
        self.shard_stage_stats.backend_rx_ns += backend_ns;
        if (backend_ns > self.shard_stage_stats.backend_rx_max_ns) {
            self.shard_stage_stats.backend_rx_max_ns = backend_ns;
        }
    }
    if (n > batch_limit) return error.BackendUnavailable;
    if (n == 0) return 0;
    const engine = maybe_engine orelse return error.EngineMissing;
    var alloc_count: usize = 0;
    for (0..n) |i| {
        const pkt = engine.pool.alloc(@intCast(self.queue_id), @intCast(self.rx_out_lens[i])) catch break;
        const prior_lease_queue = pkt.lease_queue;
        const prior_lease_generation = pkt.lease_generation;
        const prior_lease_id = pkt.lease_id;
        const reclaim = self.allocator.create(physical_rx_reclaim.PhysicalRxReclaim) catch {
            // 尚未安装回调，因此这是正常的
            // QueueOwner 本地池归还，不会创建 sidecar。
            engine.pool.free(pkt);
            break;
        };
        reclaim.* = .{
            .callback_bridge = .{
                .wrapper_begin = physical_rx_reclaim.physicalRxCallbackWrapperBegin,
                .wrapper_done = physical_rx_reclaim.physicalRxCallbackWrapperDone,
            },
            .owner = self,
            .engine = engine,
            .packet = pkt,
            .owner_core = @intCast(self.queue_id),
            .lease_queue = prior_lease_queue,
            .lease_generation = prior_lease_generation,
            .lease_id = prior_lease_id,
            .physical_queue = self.queue_id,
            .state = .init(@intFromEnum(physical_rx_reclaim.PhysicalRxReclaimState.armed)),
        };
        pkt.lease_queue = @intCast(self.queue_id);
        pkt.owner_core = @intCast(self.queue_id);
        pkt.free_cb = physical_rx_reclaim.physicalRxFreeCallback;
        pkt.free_ctx = @ptrCast(reclaim);
        pkt.completion_cb = queue_runtime_mod.physicalRxCallbackRegistrationMarker;
        _ = self.physical_rx_refs.fetchAdd(1, .acq_rel);
        pkt.data_off = 128;
        @memcpy(pkt.buf_addr[pkt.data_off .. pkt.data_off + self.rx_out_lens[i]], self.rx_scratch_slices[i][0..self.rx_out_lens[i]]);
        pkt.data_len = @intCast(self.rx_out_lens[i]);
        pkt.ol_flags = zlink.buffer.OL_RX_CSUM_OK;
        self.rx_packets[alloc_count] = pkt;
        alloc_count += 1;
    }
    trace.emit(.rx_packet, 0, @intCast(alloc_count));
    return alloc_count;
}
