//! IO 面入站路由：既有 flow 亲和与新流分配。
//!
//! IngressRouter 仅持有路由元数据，不访问后端环、AppRuntimeIo 状态或协议引擎状态。
//! 流与监听器槽在初始化后固定，因此读者永远不会观察到已释放的路由存储。
//!
//! 所有路由负载由 `lock` 保护。槽状态刻意设计为纯值，而非独立的原子发布协议：
//! 因此查找、校验与变更共用一个由互斥锁定义的线性化点。
const std = @import("std");
const route_types = @import("ingress_route_types.zig");
pub const AppRuntimeHandle = route_types.AppRuntimeHandle;
pub const RouteRejectReason = route_types.RouteRejectReason;
pub const FlowKey = route_types.FlowKey;
pub const ListenerKey = route_types.ListenerKey;
pub const RouteDecision = route_types.RouteDecision;
pub const RouteDecisionWithPublication = route_types.RouteDecisionWithPublication;

const Mutex = @import("../../ipc/uds/app.zig").Mutex;
const rx_batch_mod = @import("rx_batch.zig");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const config_mod = @import("../../config.zig");

const flow_hash = @import("ingress_flow_hash.zig");
const flow_table = @import("ingress_flow_table.zig");
const listener_table = @import("ingress_listener_table.zig");
const listenerValidProtocol = listener_table.listenerValidProtocol;
const listenerHash = listener_table.listenerHash;
const findListenerSlot = listener_table.findListenerSlot;
const findListenerEntryLocked = listener_table.findListenerEntryLocked;
const findOrAllocListenerSlotLocked = listener_table.findOrAllocListenerSlotLocked;
pub const MAX_REUSEPORT_TARGETS = flow_table.MAX_REUSEPORT_TARGETS;
pub const FlowShard = flow_table.FlowShard;
pub const FlowEntry = flow_table.FlowEntry;
pub const ListenerEntry = flow_table.ListenerEntry;
pub const RuntimeRecord = flow_table.RuntimeRecord;
const zeroFlowKey = flow_hash.zeroFlowKey;
const flowHash = flow_hash.flowHash;
const SLOT_EMPTY = route_types.SLOT_EMPTY;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;
const DEFAULT_LISTENER_CAPACITY: usize = 1024;
const DEFAULT_RUNTIME_CAPACITY: usize = 1024;

/// QUIC CID 路由表：cid → (owner runtime, app shard_index)。
/// 方案 B（设计评审 20261105）：连接粘性由显式登记表决定而非 1-bit
/// DCID 公式。两个登记点（立项 20261106 特性一已落地，此前注释仅描述了预期）：
///   1) `rx_ingress.submitTypedRxItem` —— Initial 长头 placement miss 时就地登记 Dc→X；
///   2) `tx_egress.drainTypedTxDescriptors` —— 出向 Server Initial/Handshake 命中 Dc 后
///      从长头学习 scid→同一 shard（登记发生在 Initial 落片的那个 shard 上，故
///      握手/1-RTT 天然同片，保 same-source 不变量）。查找与 flow 表同构的 seqlock
/// 无锁读；写者持分片锁；生命周期由 unregisterRuntime 清扫 + idle 过期共同保障。
const ingress_cid = @import("ingress_cid.zig");
const ingress_runtime_table = @import("ingress_runtime_table.zig");
const cid_routes = @import("ingress_cid_routes.zig");
const listener_bind = @import("ingress_listener_bind.zig");
const flow_routing = @import("ingress_flow_routing.zig");
const shard_selection = @import("ingress_shard_selection.zig");
pub const CidRouteStats = cid_routes.CidRouteStats;
const quic_src = @import("ingress_quic_src.zig");
pub const CidShard = ingress_cid.CidShard;
pub const QuicSrcStats = ingress_cid.QuicSrcStats;
pub const QuicSrcLadder = ingress_cid.QuicSrcLadder;
pub const UdpPortReservation = ingress_cid.UdpPortReservation;
pub const CID_ROUTE_IDLE_NS = ingress_cid.CID_ROUTE_IDLE_NS;
pub const QUIC_SRC_BUCKETS = ingress_cid.QUIC_SRC_BUCKETS;
const CID_KEY_LEN = ingress_cid.CID_KEY_LEN;
const CidEntry = ingress_cid.CidEntry;
const CID_SHARD_BUCKETS = ingress_cid.CID_SHARD_BUCKETS;
const QUIC_SRC_SHARD_BUCKETS = ingress_cid.QUIC_SRC_SHARD_BUCKETS;
const cidHash = ingress_cid.cidHash;
const quicSrcHash = ingress_cid.quicSrcHash;
const RUNTIME_ID_BASE = ingress_cid.RUNTIME_ID_BASE;
const MAX_RUNTIME_IDS = ingress_cid.MAX_RUNTIME_IDS;
const RUNTIME_SLOT_LOOKUP_SIZE = ingress_cid.RUNTIME_SLOT_LOOKUP_SIZE;
const RUNTIME_SLOT_INVALID = ingress_cid.RUNTIME_SLOT_INVALID;
const UdpReservationEntry = ingress_cid.UdpReservationEntry;

pub const IngressRouter = struct {
    allocator: std.mem.Allocator,
    /// 生效配置快照指针（阶段 4：由 bootstrap 在生产创建点注入；测试为 null 时回退 bootstrap.config()）。
    cfg: ?*const config_mod.Config = null,
    shards: []FlowShard,
    cid_shards: []CidShard,
    listener_entries: []ListenerEntry,
    /// 每个 UDP 端口至多一个活动或已完成的预留（65536 个键）。
    /// 已完成条目在下次预留前一直保留重试身份。
    udp_reservations: std.AutoHashMap(u16, UdpReservationEntry),
    udp_reservation_generation: u64 = 0,
    runtimes: []RuntimeRecord,
    /// 直接索引表：runtime_slot_lookup[slot - RUNTIME_ID_BASE] →
    /// runtimes[] 数组下标；未注册时为 RUNTIME_SLOT_INVALID。
    /// 在 control_lock 下写入；在 findRuntimeFast 中无锁读取。
    runtime_slot_lookup: [RUNTIME_SLOT_LOOKUP_SIZE]std.atomic.Value(u16) = [_]std.atomic.Value(u16){std.atomic.Value(u16).init(RUNTIME_SLOT_INVALID)} ** RUNTIME_SLOT_LOOKUP_SIZE,
    control_lock: Mutex = .{},
    last_failure_reason: std.atomic.Value(u8) = std.atomic.Value(u8).init(@intFromEnum(rx_batch_mod.Reason.none)),
    cid_registered: std.atomic.Value(u64) = .init(0),
    cid_refreshed: std.atomic.Value(u64) = .init(0),
    cid_hits: std.atomic.Value(u64) = .init(0),
    cid_misses: std.atomic.Value(u64) = .init(0),
    cid_expired: std.atomic.Value(u64) = .init(0),
    cid_table_full: std.atomic.Value(u64) = .init(0),
    /// 同一 key 被不同 (target,shard) 覆盖的次数。持续增长意味着 quic_dcid_len
    /// 与 App 侧 SCID 真实长度不一致（截取前缀发生碰撞）或存在归属抖动。
    cid_overwritten: std.atomic.Value(u64) = .init(0),
    /// CID 路由决策的 per-shard 直方图（仅诊断，不参与归属判断）。
    cid_shard_hits: [CID_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** CID_SHARD_BUCKETS,
    cid_shard_registered: [CID_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** CID_SHARD_BUCKETS,
    /// 立项 20261106 特性一：每分片当前存活 CID 条目数（gauge，install +1 / tombstone·expire -1）。
    /// `least_loaded` placement 取 argmin 的依据；与 `cid_shard_registered`（累计量）不同。
    cid_shard_live: [CID_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** CID_SHARD_BUCKETS,
    /// round_robin / least_loaded 冷启动（全零）时的轮转计数器。
    cid_rr_counter: std.atomic.Value(u64) = .init(0),
    /// placement 实际落片直方图（主验收指标：新连接有没有被主动摊开）。
    cid_placement_by_shard: [CID_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** CID_SHARD_BUCKETS,
    /// RX 侧解析出的长头包数（Initial/Handshake，不含 Retry/VN）。
    cid_long_hdr_parsed: std.atomic.Value(u64) = .init(0),
    /// 出向 SCID 学习登记次数（tx_egress 学习点）。
    cid_learn_egress: std.atomic.Value(u64) = .init(0),
    /// TX 侧解出长头且 router 可达的次数（学习链逐环计数，区分“没解出”与“反查 miss”）。
    cid_tx_long_parsed: std.atomic.Value(u64) = .init(0),
    /// Handshake 长头 miss 回退五元组次数（W1 唯一失效信号，门禁要求 ≈ 0）。
    cid_learn_miss_handshake: std.atomic.Value(u64) = .init(0),
    /// 按源 IP 的新连接首包分层诊断（立项 20261107：定位「某些源 IP 整轮零请求」）。
    /// 直接映射表，key 为包头源 IPv4；仅观测，不参与任何路由或准入决策。
    quic_src_keys: [QUIC_SRC_BUCKETS]std.atomic.Value(u32) =
        [_]std.atomic.Value(u32){std.atomic.Value(u32).init(0)} ** QUIC_SRC_BUCKETS,
    quic_src_initial_new: [QUIC_SRC_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** QUIC_SRC_BUCKETS,
    quic_src_handoff_ok: [QUIC_SRC_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** QUIC_SRC_BUCKETS,
    quic_src_handoff_reject: [QUIC_SRC_BUCKETS]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** QUIC_SRC_BUCKETS,
    quic_src_placement: [QUIC_SRC_BUCKETS][QUIC_SRC_SHARD_BUCKETS]std.atomic.Value(u64) =
        [_][QUIC_SRC_SHARD_BUCKETS]std.atomic.Value(u64){[_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** QUIC_SRC_SHARD_BUCKETS} ** QUIC_SRC_BUCKETS,
    /// 判据链逐步计数（下标 = @intFromEnum(QuicSrcLadder)）。
    quic_src_ladder: [QuicSrcLadder.count]std.atomic.Value(u64) =
        [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** QuicSrcLadder.count,

    pub fn init(allocator: std.mem.Allocator, flow_capacity: usize) !*IngressRouter {
        return initWithCapacities(allocator, flow_capacity, DEFAULT_LISTENER_CAPACITY);
    }

    pub fn initWithCapacities(allocator: std.mem.Allocator, flow_capacity: usize, listener_capacity: usize) !*IngressRouter {
        if (flow_capacity == 0) return error.InvalidCapacity;
        const self = try allocator.create(IngressRouter);
        errdefer allocator.destroy(self);

        const num_shards: usize = if (flow_capacity >= 1024) 32 else 1;
        const per_shard_capacity: usize = @max(1, flow_capacity / num_shards);

        const shards = try allocator.alloc(FlowShard, num_shards);

        // CID 路由表容量：每连接可能有当前+上一个共 2 个 CID，按 2x 预留。
        const cid_capacity = flow_capacity * 2;
        const cid_shards = try allocator.alloc(CidShard, num_shards);
        errdefer allocator.free(cid_shards);
        var allocated_cid_shards: usize = 0;
        errdefer {
            for (cid_shards[0..allocated_cid_shards]) |*s| {
                allocator.free(s.entries);
            }
        }
        errdefer allocator.free(shards);
        for (cid_shards) |*s| {
            const per_cid_shard: usize = @max(1, cid_capacity / num_shards);
            const entries = try allocator.alloc(CidEntry, per_cid_shard);
            for (entries) |*entry| entry.* = .{};
            s.* = .{ .entries = entries };
            allocated_cid_shards += 1;
        }

        var allocated_shards: usize = 0;
        errdefer {
            for (shards[0..allocated_shards]) |*s| {
                allocator.free(s.flow_entries);
            }
        }

        for (shards) |*s| {
            const entries = try allocator.alloc(FlowEntry, per_shard_capacity);
            for (entries) |*entry| entry.* = .{};
            s.* = .{
                .flow_entries = entries,
                .lock = .{},
                .flow_count = 0,
                .flow_expire_cursor = 0,
            };
            allocated_shards += 1;
        }

        const real_listener_cap = std.math.ceilPowerOfTwo(usize, @max(16, listener_capacity)) catch 1024;
        const listener_entries = try allocator.alloc(ListenerEntry, real_listener_cap);
        errdefer allocator.free(listener_entries);
        for (listener_entries) |*entry| entry.* = .{};

        const runtimes = try allocator.alloc(RuntimeRecord, DEFAULT_RUNTIME_CAPACITY);
        errdefer allocator.free(runtimes);
        for (runtimes) |*entry| entry.* = .{};

        self.* = .{
            .allocator = allocator,
            .shards = shards,
            .cid_shards = cid_shards,
            .listener_entries = listener_entries,
            .udp_reservations = std.AutoHashMap(u16, UdpReservationEntry).init(allocator),
            .runtimes = runtimes,
            .control_lock = .{},
            .last_failure_reason = std.atomic.Value(u8).init(@intFromEnum(rx_batch_mod.Reason.none)),
        };
        return self;
    }

    pub fn deinit(self: *IngressRouter) void {
        for (self.shards) |*shard| {
            self.allocator.free(shard.flow_entries);
        }
        self.allocator.free(self.shards);
        for (self.cid_shards) |*shard| {
            self.allocator.free(shard.entries);
        }
        self.allocator.free(self.cid_shards);
        self.allocator.free(self.listener_entries);
        self.udp_reservations.deinit();
        self.allocator.free(self.runtimes);
        self.allocator.destroy(self);
    }

    pub inline fn shardForKey(self: *const IngressRouter, key: FlowKey) *FlowShard {
        if (self.shards.len == 1) return &@constCast(self).shards[0];
        const hash = flowHash(key);
        const idx = (hash >> 32) % self.shards.len;
        return &@constCast(self).shards[idx];
    }

    pub fn registerRuntime(self: *IngressRouter, handle: AppRuntimeHandle, pressure: u32) !void {
        return ingress_runtime_table.registerRuntime(self, handle, pressure);
    }

    fn updateSlotLookup(self: *IngressRouter, slot: u32, runtimes_index: u16) void {
        ingress_runtime_table.updateSlotLookup(self, slot, runtimes_index);
    }

    fn clearSlotLookup(self: *IngressRouter, slot: u32) void {
        ingress_runtime_table.clearSlotLookup(self, slot);
    }

    pub fn hasRuntime(self: *const IngressRouter, handle: AppRuntimeHandle) bool {
        return ingress_runtime_table.hasRuntime(self, handle);
    }

    pub fn setRuntimeHealth(self: *IngressRouter, handle: AppRuntimeHandle, healthy: bool, pressure: u32) !void {
        return ingress_runtime_table.setRuntimeHealth(self, handle, healthy, pressure);
    }

    pub fn unregisterRuntime(self: *IngressRouter, handle: AppRuntimeHandle) !void {
        return ingress_runtime_table.unregisterRuntime(self, handle);
    }

    pub fn runtimeCount(self: *const IngressRouter) usize {
        return ingress_runtime_table.runtimeCount(self);
    }

    fn validateTargetLocked(self: *const IngressRouter, target: AppRuntimeHandle) RouteRejectReason!void {
        return ingress_runtime_table.validateTargetLocked(self, target);
    }

    fn findRuntimeFast(self: *const IngressRouter, handle: AppRuntimeHandle) ?*const RuntimeRecord {
        return ingress_runtime_table.findRuntimeFast(self, handle);
    }

    pub fn runtimeHealthEpochLocked(self: *const IngressRouter, handle: AppRuntimeHandle) u64 {
        return ingress_runtime_table.runtimeHealthEpochLocked(self, handle);
    }

    pub fn runtimeHealthEpochFast(self: *const IngressRouter, handle: AppRuntimeHandle) u64 {
        return ingress_runtime_table.runtimeHealthEpochFast(self, handle);
    }

    fn runtimeRecordLocked(self: *const IngressRouter, handle: AppRuntimeHandle) RouteRejectReason!*RuntimeRecord {
        return ingress_runtime_table.runtimeRecordLocked(self, handle);
    }

    fn findRuntimeLocked(self: *const IngressRouter, handle: AppRuntimeHandle) ?*RuntimeRecord {
        return ingress_runtime_table.findRuntimeLocked(self, handle);
    }

    fn hasRuntimeSlotLocked(self: *const IngressRouter, slot: u32) bool {
        return ingress_runtime_table.hasRuntimeSlotLocked(self, slot);
    }

    // ============================================================================
    // QUIC CID 路由表（方案 B）公共 API
    // ============================================================================

    pub fn registerCidRoute(self: *IngressRouter, target: AppRuntimeHandle, shard_index: u16, cid: []const u8, now_ns: u64) void {
        cid_routes.registerCidRoute(self, target, shard_index, cid, now_ns);
    }

    pub const CidRouteHit = cid_routes.CidRouteHit;

    pub fn lookupCidRoute(self: *IngressRouter, cid: []const u8, now_ns: u64) ?CidRouteHit {
        return cid_routes.lookupCidRoute(self, cid, now_ns);
    }

    pub fn expireIdleCidRoutes(self: *IngressRouter, now_ns: u64, idle_ns: u64, budget: usize) usize {
        return cid_routes.expireIdleCidRoutes(self, now_ns, idle_ns, budget);
    }

    pub fn cidRouteStats(self: *const IngressRouter) cid_routes.CidRouteStats {
        return cid_routes.cidRouteStats(self);
    }

    pub fn cidLiveInc(self: *const IngressRouter, shard_index: u16) void {
        cid_routes.cidLiveInc(self, shard_index);
    }

    pub fn cidLiveDec(self: *const IngressRouter, shard_index: u16) void {
        cid_routes.cidLiveDec(self, shard_index);
    }

    pub fn recordCidLongHdrParsed(self: *IngressRouter) void {
        cid_routes.recordCidLongHdrParsed(self);
    }

    pub fn recordCidLearnEgress(self: *IngressRouter) void {
        cid_routes.recordCidLearnEgress(self);
    }

    pub fn recordCidTxLongParsed(self: *IngressRouter) void {
        cid_routes.recordCidTxLongParsed(self);
    }

    pub fn recordCidHandshakeMiss(self: *IngressRouter) void {
        cid_routes.recordCidHandshakeMiss(self);
    }

    pub fn recordCidPlacement(self: *IngressRouter, shard_index: u16) void {
        cid_routes.recordCidPlacement(self, shard_index);
    }

    /// 判据链计数：探针走没走到、在哪一环退出。仅观测，无锁无分配。
    pub fn recordQuicSrcLadder(self: *IngressRouter, step: QuicSrcLadder) void {
        quic_src.recordQuicSrcLadder(self, step);
    }

    pub fn quicSrcLadderStats(self: *const IngressRouter) [QuicSrcLadder.count]u64 {
        return quic_src.quicSrcLadderStats(self);
    }

    pub fn quicSrcLadderSelfCheck(self: *const IngressRouter) bool {
        return quic_src.quicSrcLadderSelfCheck(self);
    }

    pub fn recordQuicSrcInitial(self: *IngressRouter, src_ip: u32, shard_index: usize) ?usize {
        return quic_src.recordQuicSrcInitial(self, src_ip, shard_index);
    }

    pub fn recordQuicSrcHandoff(self: *IngressRouter, bucket: usize, ok: bool) void {
        quic_src.recordQuicSrcHandoff(self, bucket, ok);
    }

    pub fn quicSrcStats(self: *const IngressRouter) [QUIC_SRC_BUCKETS]QuicSrcStats {
        return quic_src.quicSrcStats(self);
    }

    /// 新建 QUIC 连接（Initial 长头且 miss）时的分片选择。委托分片选择模块。
    pub fn chooseShardForNewQuic(
        self: *IngressRouter,
        app_shard_count: u16,
        placement: config_mod.QuicNewConnPlacement,
    ) u16 {
        return shard_selection.chooseShardForNewQuic(self, app_shard_count, placement);
    }

    /// 入向 QUIC Initial（表 miss）的归属决策。委托分片选择模块。
    pub fn placeQuicInitial(
        self: *IngressRouter,
        target: AppRuntimeHandle,
        fallback_shard: u16,
        dcid: []const u8,
        scid: []const u8,
        app_shard_count: u16,
        placement: config_mod.QuicNewConnPlacement,
        now_ns: u64,
    ) u16 {
        return shard_selection.placeQuicInitial(self, target, fallback_shard, dcid, scid, app_shard_count, placement, now_ns);
    }

    pub fn bindListener(self: *IngressRouter, listener: ListenerKey, target: AppRuntimeHandle) !void {
        return listener_bind.bindListener(self, listener, target);
    }

    pub fn bindExclusiveUdpListener(self: *IngressRouter, port: u16, target: AppRuntimeHandle) !void {
        return listener_bind.bindExclusiveUdpListener(self, port, target);
    }

    pub fn reserveClosingUdpPort(self: *IngressRouter, port: u16, owner: AppRuntimeHandle) !UdpPortReservation {
        return listener_bind.reserveClosingUdpPort(self, port, owner);
    }

    pub fn finalizeClosingUdpPort(self: *IngressRouter, reservation: UdpPortReservation) !void {
        return listener_bind.finalizeClosingUdpPort(self, reservation);
    }

    pub fn unbindListener(self: *IngressRouter, listener: ListenerKey, target: AppRuntimeHandle) !void {
        return listener_bind.unbindListener(self, listener, target);
    }

    pub fn lookupListener(self: *const IngressRouter, listener: ListenerKey) ?AppRuntimeHandle {
        return listener_bind.lookupListener(self, listener);
    }

    pub fn lookupListenerCount(self: *const IngressRouter, listener: ListenerKey) usize {
        return listener_bind.lookupListenerCount(self, listener);
    }

    pub fn isListenerExclusive(self: *const IngressRouter, listener: ListenerKey) bool {
        return listener_bind.isListenerExclusive(self, listener);
    }

    pub fn lookupExisting(self: *const IngressRouter, key: FlowKey) ?AppRuntimeHandle {
        return flow_routing.lookupExisting(self, key);
    }

    pub fn decideNewWithPublication(self: *IngressRouter, key: FlowKey, listener: ListenerKey, now_ns: u64) RouteDecisionWithPublication {
        return flow_routing.decideNewWithPublication(self, key, listener, now_ns);
    }

    pub fn decideNewConnectionWithPublication(self: *IngressRouter, key: FlowKey, listener: ListenerKey, now_ns: u64) RouteDecisionWithPublication {
        return flow_routing.decideNewConnectionWithPublication(self, key, listener, now_ns);
    }

    pub fn decideNew(self: *IngressRouter, key: FlowKey, listener: ListenerKey) RouteDecision {
        return flow_routing.decideNew(self, key, listener);
    }

    pub fn chooseNew(self: *IngressRouter, key: FlowKey, listener: ListenerKey) !AppRuntimeHandle {
        return flow_routing.chooseNew(self, key, listener);
    }

    pub fn publishFlow(self: *IngressRouter, key: FlowKey, target: AppRuntimeHandle) !void {
        return flow_routing.publishFlow(self, key, target);
    }

    pub fn removeFlow(self: *IngressRouter, key: FlowKey, target: AppRuntimeHandle) !void {
        return flow_routing.removeFlow(self, key, target);
    }

    pub fn touchFlow(self: *IngressRouter, key: FlowKey, now_ns: u64) bool {
        return flow_routing.touchFlow(self, key, now_ns);
    }

    pub fn expireIdle(self: *IngressRouter, now_ns: u64, idle_ns: u64, budget: usize) usize {
        return flow_routing.expireIdle(self, now_ns, idle_ns, budget);
    }

    pub fn flowCount(self: *const IngressRouter) usize {
        return flow_routing.flowCount(self);
    }

    pub fn listenerCount(self: *const IngressRouter) usize {
        return flow_routing.listenerCount(self);
    }

    pub fn failureReason(self: *const IngressRouter) rx_batch_mod.Reason {
        return flow_routing.failureReason(self);
    }
};

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
pub const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

pub fn findCollision(capacity: usize) struct { first: FlowKey, second: FlowKey } {
    var first: ?FlowKey = null;
    var first_bucket: usize = 0;
    var i: u32 = 1;
    while (i < 10_000) : (i += 1) {
        const key = FlowKey.ipv4(0x0A000001, @intCast(10_000 + i), 0x0A000002, 80, 6);
        const bucket = flowHash(key) % capacity;
        if (first == null) {
            first = key;
            first_bucket = bucket;
        } else if (bucket == first_bucket and !key.eql(first.?)) {
            return .{ .first = first.?, .second = key };
        }
    }
    unreachable; // unreachable-proof: callers pass capacity <= 4, so 10k distinct keys must collide within a bucket
}

test {
    _ = @import("ingress_router_test.zig");
}
