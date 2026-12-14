//! 入站路由器的 CID/QUIC 源路由表与统计。
const std = @import("std");
const route_types = @import("ingress_route_types.zig");
const uds_app = @import("../../ipc/uds/app.zig");
const ingress_router_mod = @import("ingress_router.zig");

const Mutex = uds_app.Mutex;
const AppRuntimeHandle = route_types.AppRuntimeHandle;
const IngressRouter = ingress_router_mod.IngressRouter;
const SLOT_EMPTY = route_types.SLOT_EMPTY;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;

const config_mod = @import("../../config.zig");

pub const CID_KEY_LEN: usize = 20; // RFC 9000 最大 CID 长度；表项按定长存储
/// 运行时以 `Config.cid_route_idle_ms` / `Config.cid_route_expire_budget` 为准，
/// 此处保留默认值常量供测试与兼容引用。
pub const CID_ROUTE_IDLE_NS: u64 = @as(u64, (config_mod.Config{}).cid_route_idle_ms) * std.time.ns_per_ms;
pub const CID_ROUTE_EXPIRE_BUDGET: usize = (config_mod.Config{}).cid_route_expire_budget;

pub const CidEntry = struct {
    state: std.atomic.Value(u8) = std.atomic.Value(u8).init(SLOT_EMPTY),
    key: [CID_KEY_LEN]u8 = [_]u8{0} ** CID_KEY_LEN,
    key_len: u8 = 0,
    target: AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    shard_index: u16 = 0,
    /// seqlock：与 FlowEntry 同构，奇数为写中，读侧校验首尾相等才可信。
    seq: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    last_seen_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    route_health_epoch: u64 = 0,
};

pub const CidShard = struct {
    lock: Mutex = .{},
    entries: []CidEntry,
    count: usize = 0,
    expire_cursor: usize = 0,

    pub fn keyEql(entry: *const CidEntry, key: []const u8) bool {
        return entry.key_len == key.len and std.mem.eql(u8, entry.key[0..entry.key_len], key);
    }

    pub fn findLocked(self: *CidShard, key: []const u8) ?*CidEntry {
        if (self.entries.len == 0) return null;
        var index = cidHash(key) % self.entries.len;
        var probes: usize = 0;
        while (probes < self.entries.len) : (probes += 1) {
            const entry = &self.entries[index];
            switch (entry.state.load(.monotonic)) {
                SLOT_EMPTY => return null,
                SLOT_TOMBSTONE => {},
                SLOT_USED => if (keyEql(entry, key)) return entry,
                else => return null,
            }
            index = (index + 1) % self.entries.len;
        }
        return null;
    }

    pub fn installLocked(self: *CidShard, router: *const IngressRouter, entry: *CidEntry, key: []const u8, target: AppRuntimeHandle, shard_index: u16, now_ns: u64) void {
        std.debug.assert(entry.state.load(.monotonic) == SLOT_EMPTY or entry.state.load(.monotonic) == SLOT_TOMBSTONE);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        @memcpy(entry.key[0..key.len], key);
        entry.key_len = @intCast(key.len);
        entry.target = target;
        entry.shard_index = shard_index;
        entry.route_health_epoch = router.runtimeHealthEpochFast(target);
        entry.last_seen_ns.store(now_ns, .release);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.state.store(SLOT_USED, .release);
        self.count += 1;
        // 存活 gauge 与条目数同点维护（install 只在 EMPTY/TOMBSTONE 上发生，不重复计数）。
        router.cidLiveInc(shard_index);
    }

    pub fn overwriteLocked(self: *CidShard, router: *const IngressRouter, entry: *CidEntry, target: AppRuntimeHandle, shard_index: u16, now_ns: u64) void {
        // 同 CID 新 owner/新 shard：last-writer-wins（重连复用 CID 时正确行为）。
        _ = self; // 覆盖不改变条目数，count 不动
        std.debug.assert(entry.state.load(.monotonic) == SLOT_USED);
        const old_shard_index = entry.shard_index;
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.target = target;
        entry.shard_index = shard_index;
        entry.route_health_epoch = router.runtimeHealthEpochFast(target);
        entry.last_seen_ns.store(now_ns, .release);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        // 覆盖可能换片：旧片 -1、新片 +1（同片则净零）。
        if (old_shard_index != shard_index) {
            router.cidLiveDec(old_shard_index);
            router.cidLiveInc(shard_index);
        }
    }

    pub fn markTombstoneLocked(self: *CidShard, router: *const IngressRouter, entry: *CidEntry) void {
        _ = entry.seq.fetchAdd(1, .acq_rel);
        entry.state.store(SLOT_TOMBSTONE, .release);
        entry.key = [_]u8{0} ** CID_KEY_LEN;
        entry.key_len = 0;
        entry.target = .{ .slot = 0, .generation = 0 };
        // 存活 gauge -1：必须在 shard_index 清零前读取（tombstone 是 CID 唯一回收路径）。
        router.cidLiveDec(entry.shard_index);
        entry.shard_index = 0;
        entry.route_health_epoch = 0;
        entry.last_seen_ns.store(0, .release);
        _ = entry.seq.fetchAdd(1, .acq_rel);
        self.count -= 1;
    }

    pub fn findFirstTombstoneLocked(self: *CidShard) ?usize {
        if (self.entries.len == 0) return null;
        var scanned: usize = 0;
        const scan_limit = @min(self.entries.len, 256);
        while (scanned < scan_limit) : (scanned += 1) {
            const index = self.expire_cursor;
            self.expire_cursor = (index + 1) % self.entries.len;
            if (self.entries[index].state.load(.monotonic) == SLOT_TOMBSTONE) return index;
        }
        return null;
    }

    pub fn expireIdleLocked(self: *CidShard, router: *const IngressRouter, now_ns: u64, idle_ns: u64, budget: usize) usize {
        if (budget == 0 or self.entries.len == 0) return 0;
        var expired: usize = 0;
        var scanned: usize = 0;
        while (scanned < budget and scanned < self.entries.len) : (scanned += 1) {
            const index = self.expire_cursor;
            self.expire_cursor = (index + 1) % self.entries.len;
            const entry = &self.entries[index];
            if (entry.state.load(.monotonic) != SLOT_USED) continue;
            const ls = entry.last_seen_ns.load(.acquire);
            if (now_ns >= ls and now_ns - ls >= idle_ns) {
                self.markTombstoneLocked(router, entry);
                expired += 1;
            }
        }
        return expired;
    }
};

pub const CidRouteStats = struct {
    registered: u64 = 0,
    refreshed: u64 = 0,
    hits: u64 = 0,
    misses: u64 = 0,
    expired: u64 = 0,
    table_full: u64 = 0,
    overwritten: u64 = 0,
    count: usize = 0,
    capacity: usize = 0,
    /// per-shard 命中/登记直方图（下标 = shard_index）。方案 B 的验收口径：
    /// 只想知道「路由有没有真的摊到 app_shard_count 个分片上」。
    shard_hits: [CID_SHARD_BUCKETS]u64 = [_]u64{0} ** CID_SHARD_BUCKETS,
    shard_registered: [CID_SHARD_BUCKETS]u64 = [_]u64{0} ** CID_SHARD_BUCKETS,
    /// 立项 20261106 特性一（设计 §4.2）：折进既有 `CID_ROUTE|` 行的新观测量。
    long_hdr_parsed: u64 = 0,
    /// TX 侧解出长头且拿到 router 的次数（学习链入口环）。
    /// 与 `learn_egress` 的差就是“解出了但反查 miss”；它为 0 而 long_hdr>0
    /// 则是“出向定位失败”（偏移/帧布局问题）。没这一环只能靠猜。
    learn_tx_hdr: u64 = 0,
    learn_egress: u64 = 0,
    learn_miss_handshake: u64 = 0,
    /// placement 落片直方图与存活 gauge 快照（下标 = shard_index）。
    placement_by_shard: [CID_SHARD_BUCKETS]u64 = [_]u64{0} ** CID_SHARD_BUCKETS,
    live_by_shard: [CID_SHARD_BUCKETS]u64 = [_]u64{0} ** CID_SHARD_BUCKETS,
};

/// CID 路由 per-shard 计数分桶数：覆盖 app_shard_count 上限（16）。
pub const CID_SHARD_BUCKETS: usize = 16;

/// 按源 IP 的新连接首包分层诊断表（直接映射，仅观测）。
/// 桶数远大于压测夹具的源 IP 数量，正常不发生撞桶驱逐。
pub const QUIC_SRC_BUCKETS: usize = 16;
pub const QUIC_SRC_SHARD_BUCKETS: usize = 8;

pub const QuicSrcStats = struct {
    /// 包头源 IPv4（网络序数值）；0 = 空桶。
    src_ip: u32 = 0,
    /// 该源 IP 被看到的「QUIC Initial」包数（含重传；不要求 SCID 为空，因为本
    /// 仓库客户端的 Initial 带非空 SCID）。
    initial_new: u64 = 0,
    /// 首包成功交给 App 的数（handoff committed）。
    handoff_ok: u64 = 0,
    /// 首包在 shard 决策后被拒的数（背压/邮箱满/租约/detach 失败）。
    handoff_reject: u64 = 0,
    /// 首包落片直方图（下标 = shard_index，超出分桶数归入末桶）。
    placement_by_shard: [QUIC_SRC_SHARD_BUCKETS]u64 = [_]u64{0} ** QUIC_SRC_SHARD_BUCKETS,
};

// 分层定位口径（用于回答「某些源 IP 整轮零请求」发生在哪一层）：
//   该源 IP 不出现（initial_new=0）  → 首包根本没到 daemon（链路/RSS/队列侧）
//   initial_new>0 且 handoff_ok=0     → daemon 收到但一个也没投给 App（投递/背压侧）
//   handoff_ok>0 但客户端仍无响应     → 问题在 App/QUIC 协议面

/// 首包判据链（立项 20261107）：把探针自身的每一步判定变成观测量。
/// 背景：真机上首次上线时 tracked=0 但 H3 完全正常，只靠结果行无法区分「首包没到
/// 这里」与「判据链某一环静默失败」；逐环计数后一次日志即可定位（实测正是后者：
/// 本仓库 QUIC 客户端的 Initial 一律带非空 SCID，旧「SCID 为空」假设不成立）。
/// 不变式 A（入口=出口）：udp_probe_seen == long_hdr_parse_null + kind_not_initial +
///   initial_scid_empty + initial_scid_nonempty + v4_src_unavailable。
/// 不变式 B（记录子链）：recorded + bucket_unavailable == initial_scid_empty + initial_scid_nonempty。
pub const QuicSrcLadder = enum(u8) {
    /// 进入探针门控（UDP + 多分片 + 非短头）的包数。若此值为 0 而 H3 正常，
    /// 说明 Initial 根本没走到 submitTypedRxItem，而不是判据错。
    udp_probe_seen = 0,
    /// 长头解析失败（非 QUIC 长头，或 CID 长度/版本越界）。
    long_hdr_parse_null = 1,
    /// 解析成功但不是 Initial（Handshake/0-RTT/VN）。
    kind_not_initial = 2,
    /// Initial 且 SCID 为空（RFC 惯用的客户端首个 Initial 形态；本仓库客户端几乎不走这一支）。
    initial_scid_empty = 3,
    /// Initial 且 SCID 非空。zlbench/zlquic 客户端属于此类（TX 长头统一写 self.scid），
    /// 旧探针把它当成「协商重传」丢弃，造成首包全部漏记。
    initial_scid_nonempty = 4,
    /// 无法从包头取到 IPv4 源地址。
    v4_src_unavailable = 5,
    /// 诊断桶不可用（空哨兵或 16 桶全被占据）。
    bucket_unavailable = 6,
    /// 完整命中并已入表（= 各源 IP initial_new 之和）。
    recorded = 7,

    pub const count: usize = 8;
    /// 不变式 A 的出口区间上界（不含）：[1, exit_hi) 参与入口守恒求和；
    /// [exit_hi, count) 是记录子链的内部拆分，重复计入会错。
    pub const exit_hi: usize = 6;
};

pub fn cidHash(key: []const u8) usize {
    return @intCast(std.hash.Wyhash.hash(0, key));
}

pub fn quicSrcHash(src_ip: u32) usize {
    return @intCast(std.hash.Wyhash.hash(0, std.mem.asBytes(&src_ip)));
}

/// 直接 slot→index 查找表。AppRuntimeHandle.slot 值（P1-PERF）
/// 为 RUNTIME_ID_BASE + offset（0..MAX_RUNTIME_IDS-1）。该表将
/// offset 直接映射到 runtimes[] 数组下标，从而消除
/// 每个 RX 包在 findRuntimeFast 中的 O(n) 线性扫描。
/// 这些常量镜像 RUNTIME_ID_BASE / MAX_RUNTIME_IDS，
/// 以避免循环导入（ingress_router ← app_stack_manager ← app_context ← ingress_router）。
pub const RUNTIME_ID_BASE: u32 = 0x8000;
pub const MAX_RUNTIME_IDS: usize = 64;
pub const RUNTIME_SLOT_LOOKUP_SIZE = MAX_RUNTIME_IDS;
pub const RUNTIME_SLOT_INVALID: u16 = std.math.maxInt(u16);

/// 预留只阻止 UDP listener 重新绑定，不会排空 flow、
/// 数据包或投递队列，也不证明旧属主已静止。
pub const UdpPortReservation = struct {
    port: u16,
    owner: AppRuntimeHandle,
    generation: u64,
};

pub const UdpReservationEntry = struct {
    active: bool = false,
    owner: AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
    generation: u64 = 0,
};
