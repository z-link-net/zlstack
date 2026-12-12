//! QUIC 新连接分片选择与 Initial 归属决策。
//!
//! 从 ingress_router.zig 拆出（分片选择职责）。以 `anytype` 接收路由器，
//! 登记动作复用路由器的 CID 表薄委派，不直接持有表存储。

const std = @import("std");
const config_mod = @import("../../config.zig");
const ingress_cid = @import("ingress_cid.zig");
const CID_SHARD_BUCKETS = ingress_cid.CID_SHARD_BUCKETS;
const AppRuntimeHandle = @import("ingress_route_types.zig").AppRuntimeHandle;

/// 新建 QUIC 连接（Initial 长头且 miss）时的分片选择（设计 20261106 §4.1.3）。
/// `flow_hash` 不应调本函数（由调用方直接走 shardForFlowKey）；这里只处理
/// `round_robin` / `least_loaded`。app_shard_count==0 一律回 0。
/// 每次**实际选片**都记 `placement` 直方图（设计 §4.2 的主验收指标）：轮转支与
/// least_loaded 的冷启动回退支过去不记，使“新连接有没有被摊开”在最常用的
/// round_robin 模式下恒为 0，指标本身失去验收能力。
pub fn chooseShardForNewQuic(
    self: anytype,
    app_shard_count: u16,
    placement: config_mod.QuicNewConnPlacement,
) u16 {
    if (app_shard_count == 0) return 0;
    const count: usize = app_shard_count;
    switch (placement) {
        .flow_hash => return @intCast(self.cid_rr_counter.fetchAdd(1, .monotonic) % count),
        .round_robin => {
            const pick: u16 = @intCast(self.cid_rr_counter.fetchAdd(1, .monotonic) % count);
            self.recordCidPlacement(pick);
            return pick;
        },
        .least_loaded => {
            var best: usize = 0;
            var best_live: u64 = std.math.maxInt(u64);
            var all_zero = true;
            var i: usize = 0;
            while (i < count and i < CID_SHARD_BUCKETS) : (i += 1) {
                const live = self.cid_shard_live[i].load(.monotonic);
                if (live != 0) all_zero = false;
                if (live < best_live) {
                    best_live = live;
                    best = i;
                }
            }
            // 冷启动全零（或多于桶数时尾部未参与比较）：退回轮转，避免全压 shard 0。
            if (all_zero) {
                const pick: u16 = @intCast(self.cid_rr_counter.fetchAdd(1, .monotonic) % count);
                self.recordCidPlacement(pick);
                return pick;
            }
            self.recordCidPlacement(@intCast(best));
            return @intCast(best);
        },
    }
}

/// 入向 QUIC Initial（表 miss）的归属决策——特性一唯一可单测的判定体（设计
/// 20261106 §4.1.2；20261107 修正“非空 SCID 永不 placement”死门禁）。
/// 调用方已确认 CID 表 miss，本函数完成三件事，顺序即不变量：
///   1) 选片：`placement` 非 flow_hash 时主动选片（摊片），否则沿用五元组兜底片；
///   2) 登记 Dc→X：使同一连接的 Initial 重传（DCID 不变）必然命中同一个 X，
///      因此每条连接最多换片一次，不存在来回改片；
///   3) 登记 Cs→X（客户端自带非空 SCID、且与 Dc 不等时）：服务端回包的 DCID 是
///      **客户端 SCID**（zlquic `connection.zig:903` 收到非空 SCID 就把它当 DCID），
///      而出向学习点（`tx_egress` f1d）只能靠 `lookupCidRoute(出向 DCID)` 反查
///      shard。不登记 Cs ⇒ 出向学习恒 miss ⇒ 服务端 SCID 学不到 ⇒ 客户端 Handshake
///      （DCID=服务端 SCID）落回五元组片，而 Initial 已改判到 X ⇒ 跨片断连。
/// 本仓库客户端（zlbench→zlquic）的 Initial 100% 带非空 SCID（真机 ladder：
/// initial_scid_empty=0 / initial_scid_nonempty=614），所以第 3 步不是可选项：
/// 旧版把它归入“不换片”一支，使 `quic_new_conn_placement` 成为静默 no-op。
/// flow_hash 关闭态下调用方不会进入本函数（保持与今天逐字节一致的行为）；
/// 即使被误调，第 1 步不换片、第 2/3 步只是多登记条目，不会错投。
pub fn placeQuicInitial(
    self: anytype,
    target: AppRuntimeHandle,
    fallback_shard: u16,
    dcid: []const u8,
    scid: []const u8,
    app_shard_count: u16,
    placement: config_mod.QuicNewConnPlacement,
    now_ns: u64,
) u16 {
    var shard = fallback_shard;
    if (placement != .flow_hash) shard = chooseShardForNewQuic(self, app_shard_count, placement);
    self.registerCidRoute(target, shard, dcid, now_ns);
    if (scid.len > 0 and !std.mem.eql(u8, scid, dcid)) {
        self.registerCidRoute(target, shard, scid, now_ns);
    }
    return shard;
}
