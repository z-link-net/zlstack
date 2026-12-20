//! QUIC CID 路由与统计：登记/查找/过期、存活 gauge 与诊断计数。
//!
//! 从 ingress_router.zig 拆出（CID 路由职责）。以 `anytype` 接收路由器，
//! 健康世代查询直接复用 ingress_runtime_table。

const std = @import("std");
const bootstrap = @import("../core/bootstrap.zig");
const ingress_cid = @import("ingress_cid.zig");
const CidShard = ingress_cid.CidShard;
pub const CidRouteStats = ingress_cid.CidRouteStats;
const cidHash = ingress_cid.cidHash;
const CID_KEY_LEN = ingress_cid.CID_KEY_LEN;
const CID_SHARD_BUCKETS = ingress_cid.CID_SHARD_BUCKETS;
const route_types = @import("ingress_route_types.zig");
const AppRuntimeHandle = route_types.AppRuntimeHandle;
const SLOT_EMPTY = route_types.SLOT_EMPTY;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;
const ingress_runtime_table = @import("ingress_runtime_table.zig");

fn cidShardFor(self: anytype, key: []const u8) *CidShard {
    if (self.cid_shards.len == 1) return &self.cid_shards[0];
    const hash = cidHash(key);
    return &self.cid_shards[(hash >> 32) % self.cid_shards.len];
}

/// 登记 cid → (target, shard_index)。两个生产调用方：`rx_ingress`（Initial
/// placement miss 登记 Dc）与 `tx_egress`（出向 SCID 学习登记 Ds，归属取自
/// lookupCidRoute(Dc) 命中的 hit.shard_index，绝不传 self.shard_idx）。
/// 已存在同键条目时：同 target+shard 仅刷新活性；否则 last-writer-wins
/// 覆盖（CID 被新连接复用的正确行为）。
pub fn registerCidRoute(self: anytype, target: AppRuntimeHandle, shard_index: u16, cid: []const u8, now_ns: u64) void {
    if (cid.len == 0 or cid.len > CID_KEY_LEN) return;
    const shard = cidShardFor(self, cid);
    shard.lock.lock();
    defer shard.lock.unlock();
    if (shard.findLocked(cid)) |entry| {
        if (entry.target.same(target) and entry.shard_index == shard_index) {
            entry.last_seen_ns.store(now_ns, .release);
            _ = self.cid_refreshed.fetchAdd(1, .monotonic);
            return;
        }
        shard.overwriteLocked(self, entry, target, shard_index, now_ns);
        _ = self.cid_registered.fetchAdd(1, .monotonic);
        _ = self.cid_overwritten.fetchAdd(1, .monotonic);
        recordCidShardRegister(self, shard_index);
        return;
    }
    if (shard.entries.len == 0) {
        _ = self.cid_table_full.fetchAdd(1, .monotonic);
        return;
    }
    // 开放寻址：沿探测链复用 tombstone；表满时先做一轮预算化过期。
    var index = cidHash(cid) % shard.entries.len;
    var first_tombstone: ?usize = null;
    var probes: usize = 0;
    while (probes < shard.entries.len) : (probes += 1) {
        const entry = &shard.entries[index];
        switch (entry.state.load(.monotonic)) {
            SLOT_TOMBSTONE => {
                if (first_tombstone == null) first_tombstone = index;
            },
            SLOT_EMPTY => {
                shard.installLocked(self, &shard.entries[first_tombstone orelse index], cid, target, shard_index, now_ns);
                _ = self.cid_registered.fetchAdd(1, .monotonic);
                recordCidShardRegister(self, shard_index);
                return;
            },
            SLOT_USED => {},
            else => return,
        }
        index = (index + 1) % shard.entries.len;
    }
    if (first_tombstone == null) {
        _ = shard.expireIdleLocked(
            self,
            now_ns,
            @as(u64, (self.cfg orelse bootstrap.config()).cid_route_idle_ms) * std.time.ns_per_ms,
            (self.cfg orelse bootstrap.config()).cid_route_expire_budget,
        );
        first_tombstone = shard.findFirstTombstoneLocked();
        _ = self.cid_table_full.fetchAdd(1, .monotonic);
    }
    if (first_tombstone) |destination| {
        shard.installLocked(self, &shard.entries[destination], cid, target, shard_index, now_ns);
        _ = self.cid_registered.fetchAdd(1, .monotonic);
        recordCidShardRegister(self, shard_index);
    }
}

pub const CidRouteHit = struct {
    target: AppRuntimeHandle,
    shard_index: u16,
};

/// RX 热路径：seqlock 无锁查找，与 lookupEstablishedFast 同构。
/// 命中后刷新活性（过期器只看 last_seen）；owner 不健康/世代不符
/// 一律视 miss（调用方回退五元组路由，错误方向最坏也只是负载不均不致错片）。
pub fn lookupCidRoute(self: anytype, cid: []const u8, now_ns: u64) ?CidRouteHit {
    if (cid.len == 0 or cid.len > CID_KEY_LEN) return null;
    const hash = cidHash(cid);
    const shard = if (self.cid_shards.len == 1)
        &self.cid_shards[0]
    else
        &self.cid_shards[(hash >> 32) % self.cid_shards.len];
    if (shard.entries.len == 0) return null;
    const first = hash % shard.entries.len;
    var probes: usize = 0;
    while (probes < shard.entries.len) : (probes += 1) {
        const entry = &shard.entries[(first + probes) % shard.entries.len];
        const s0 = entry.seq.load(.acquire);
        if (s0 & 1 != 0) break; // 写中：当 miss 处理，不重探（本表 miss 安全：回退五元组路由）
        switch (entry.state.load(.acquire)) {
            SLOT_EMPTY => break,
            SLOT_TOMBSTONE => {},
            SLOT_USED => {
                if (CidShard.keyEql(entry, cid)) {
                    const target = entry.target;
                    const shard_index = entry.shard_index;
                    const route_epoch = entry.route_health_epoch;
                    const s1 = entry.seq.load(.acquire);
                    if (s1 != s0 or s1 & 1 != 0) break;
                    const record = ingress_runtime_table.findRuntimeFast(self, target) orelse break;
                    if (!record.fast_healthy.load(.acquire) or
                        record.health_epoch.load(.acquire) != route_epoch) break;
                    entry.last_seen_ns.store(now_ns, .release);
                    _ = self.cid_hits.fetchAdd(1, .monotonic);
                    if (shard_index < CID_SHARD_BUCKETS) {
                        _ = self.cid_shard_hits[shard_index].fetchAdd(1, .monotonic);
                    }
                    return .{ .target = target, .shard_index = shard_index };
                }
            },
            else => break,
        }
    }
    _ = self.cid_misses.fetchAdd(1, .monotonic);
    return null;
}

/// IO worker 周期性清扫 idle CID 条目（随 expireIdle 同一节奏调用）。
pub fn expireIdleCidRoutes(self: anytype, now_ns: u64, idle_ns: u64, budget: usize) usize {
    var expired: usize = 0;
    const per_shard_budget = @max(1, budget / @max(1, self.cid_shards.len));
    for (self.cid_shards) |*shard| {
        shard.lock.lock();
        defer shard.lock.unlock();
        expired += shard.expireIdleLocked(self, now_ns, idle_ns, per_shard_budget);
    }
    if (expired > 0) _ = self.cid_expired.fetchAdd(expired, .monotonic);
    return expired;
}

pub fn cidRouteStats(self: anytype) CidRouteStats {
    var count: usize = 0;
    var capacity: usize = 0;
    for (self.cid_shards) |*shard| {
        // count 是普通 usize，与 flowCount 同口径加锁读，避免撕裂计数。
        const mutable_shard = @constCast(shard);
        mutable_shard.lock.lock();
        count += shard.count;
        mutable_shard.lock.unlock();
        capacity += shard.entries.len;
    }
    return .{
        .registered = self.cid_registered.load(.monotonic),
        .refreshed = self.cid_refreshed.load(.monotonic),
        .hits = self.cid_hits.load(.monotonic),
        .misses = self.cid_misses.load(.monotonic),
        .expired = self.cid_expired.load(.monotonic),
        .table_full = self.cid_table_full.load(.monotonic),
        .overwritten = self.cid_overwritten.load(.monotonic),
        .count = count,
        .capacity = capacity,
        .shard_hits = blk: {
            var hist: [CID_SHARD_BUCKETS]u64 = undefined;
            for (&hist, self.cid_shard_hits) |*dst, src| dst.* = src.load(.monotonic);
            break :blk hist;
        },
        .shard_registered = blk: {
            var hist: [CID_SHARD_BUCKETS]u64 = undefined;
            for (&hist, self.cid_shard_registered) |*dst, src| dst.* = src.load(.monotonic);
            break :blk hist;
        },
        .long_hdr_parsed = self.cid_long_hdr_parsed.load(.monotonic),
        .learn_tx_hdr = self.cid_tx_long_parsed.load(.monotonic),
        .learn_egress = self.cid_learn_egress.load(.monotonic),
        .learn_miss_handshake = self.cid_learn_miss_handshake.load(.monotonic),
        .placement_by_shard = blk: {
            var hist: [CID_SHARD_BUCKETS]u64 = undefined;
            for (&hist, self.cid_placement_by_shard) |*dst, src| dst.* = src.load(.monotonic);
            break :blk hist;
        },
        .live_by_shard = blk: {
            var hist: [CID_SHARD_BUCKETS]u64 = undefined;
            for (&hist, self.cid_shard_live) |*dst, src| dst.* = src.load(.monotonic);
            break :blk hist;
        },
    };
}

/// 登记侧 per-shard 直方图（仅诊断）：下标越界时计入最后一个桶，
/// 避免配置不一致时信息丢失。
fn recordCidShardRegister(self: anytype, shard_index: u16) void {
    const bucket = @min(@as(usize, shard_index), CID_SHARD_BUCKETS - 1);
    _ = self.cid_shard_registered[bucket].fetchAdd(1, .monotonic);
}

/// 存活 gauge +1（install / overwrite 新片）。与 `recordCidShardRegister` 不同：
/// 本量只反映当前存活条目，是 `least_loaded` 取 argmin 的依据。
pub fn cidLiveInc(self: anytype, shard_index: u16) void {
    const bucket = @min(@as(usize, shard_index), CID_SHARD_BUCKETS - 1);
    _ = @constCast(self).cid_shard_live[bucket].fetchAdd(1, .monotonic);
}

/// 存活 gauge -1（tombstone / expire / overwrite 旧片），带下限保护避免双减回绕。
pub fn cidLiveDec(self: anytype, shard_index: u16) void {
    const bucket = @min(@as(usize, shard_index), CID_SHARD_BUCKETS - 1);
    const v = @constCast(self);
    var cur = v.cid_shard_live[bucket].load(.monotonic);
    while (cur > 0) {
        cur = v.cid_shard_live[bucket].cmpxchgWeak(cur, cur - 1, .monotonic, .monotonic) orelse break;
    }
}

pub fn recordCidLongHdrParsed(self: anytype) void {
    _ = self.cid_long_hdr_parsed.fetchAdd(1, .monotonic);
}

pub fn recordCidLearnEgress(self: anytype) void {
    _ = self.cid_learn_egress.fetchAdd(1, .monotonic);
}

/// TX 侧学习链入口环：长头已解出且 router 可达（尚未反查）。
pub fn recordCidTxLongParsed(self: anytype) void {
    _ = self.cid_tx_long_parsed.fetchAdd(1, .monotonic);
}

pub fn recordCidHandshakeMiss(self: anytype) void {
    _ = self.cid_learn_miss_handshake.fetchAdd(1, .monotonic);
}

/// placement 落片直方图（主验收指标）。
pub fn recordCidPlacement(self: anytype, shard_index: u16) void {
    const bucket = @min(@as(usize, shard_index), CID_SHARD_BUCKETS - 1);
    _ = self.cid_placement_by_shard[bucket].fetchAdd(1, .monotonic);
}
