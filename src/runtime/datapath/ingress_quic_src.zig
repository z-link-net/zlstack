//! QUIC 源 IP 诊断桶与判据链计数。
//!
//! 从 ingress_router.zig 拆出（观测/统计职责）。以 `anytype` 接收路由器，
//! 不持有路由判定逻辑。

const std = @import("std");
const ingress_cid = @import("ingress_cid.zig");
const QuicSrcStats = ingress_cid.QuicSrcStats;
const QuicSrcLadder = ingress_cid.QuicSrcLadder;
const QUIC_SRC_BUCKETS = ingress_cid.QUIC_SRC_BUCKETS;
const QUIC_SRC_SHARD_BUCKETS = ingress_cid.QUIC_SRC_SHARD_BUCKETS;
const quicSrcHash = ingress_cid.quicSrcHash;

/// 判据链计数：探针走没走到、在哪一环退出。仅观测，无锁无分配。
pub fn recordQuicSrcLadder(self: anytype, step: QuicSrcLadder) void {
    _ = self.quic_src_ladder[@intFromEnum(step)].fetchAdd(1, .monotonic);
}

pub fn quicSrcLadderStats(self: anytype) [QuicSrcLadder.count]u64 {
    var out: [QuicSrcLadder.count]u64 = undefined;
    for (0..QuicSrcLadder.count) |i| out[i] = self.quic_src_ladder[i].load(.monotonic);
    return out;
}

/// 探针自检：两条不变式都成立才认为行级结论可信。返回 false 意味着探针
/// 自身有口径漏洞（新增 return 路径没接上出口），宁可用 OTHER 也不能猜。
pub fn quicSrcLadderSelfCheck(self: anytype) bool {
    const l = quicSrcLadderStats(self);
    var exits: u64 = 0;
    for (1..QuicSrcLadder.exit_hi) |i| exits += l[i];
    if (exits != l[0]) return false;
    const initial_total = l[@intFromEnum(QuicSrcLadder.initial_scid_empty)] +
        l[@intFromEnum(QuicSrcLadder.initial_scid_nonempty)];
    return l[@intFromEnum(QuicSrcLadder.recorded)] +
        l[@intFromEnum(QuicSrcLadder.bucket_unavailable)] == initial_total;
}

/// 取（必要时占用）某源 IP 的诊断桶。src_ip==0 不记（空槽哨兵）。
/// 撞桶时只有一个线程能赢得占用并清零计数；被逐出的源 IP 丢失累计计数
/// ——诊断口径，不影响任何判定（16 桶 >> 压测源 IP 数）。
pub fn quicSrcBucket(self: anytype, src_ip: u32) ?usize {
    if (src_ip == 0) return null;
    const start = quicSrcHash(src_ip) % QUIC_SRC_BUCKETS;
    var probe: usize = 0;
    while (probe < QUIC_SRC_BUCKETS) : (probe += 1) {
        const bucket = (start + probe) % QUIC_SRC_BUCKETS;
        const key_cell = &self.quic_src_keys[bucket];
        const current = key_cell.load(.monotonic);
        if (current == src_ip) return bucket;
        if (key_cell.cmpxchgStrong(current, src_ip, .monotonic, .monotonic) == null) {
            resetQuicSrcBucket(self, bucket);
            return bucket;
        }
    }
    return null; // 全桶被并发占据（实际不可达）：宁可不记也不阻塞数据面
}

pub fn resetQuicSrcBucket(self: anytype, bucket: usize) void {
    _ = self.quic_src_initial_new[bucket].swap(0, .monotonic);
    _ = self.quic_src_handoff_ok[bucket].swap(0, .monotonic);
    _ = self.quic_src_handoff_reject[bucket].swap(0, .monotonic);
    for (0..QUIC_SRC_SHARD_BUCKETS) |i| _ = self.quic_src_placement[bucket][i].swap(0, .monotonic);
}

/// 记一次「某源 IP 的新 QUIC 连接首包」及其落片。返回诊断桶号（null = 未记录），
/// 调用方用它在 handoff 终局回写成功/拒绝。
pub fn recordQuicSrcInitial(self: anytype, src_ip: u32, shard_index: usize) ?usize {
    const bucket = quicSrcBucket(self, src_ip) orelse return null;
    _ = self.quic_src_initial_new[bucket].fetchAdd(1, .monotonic);
    const shard_bucket = @min(shard_index, QUIC_SRC_SHARD_BUCKETS - 1);
    _ = self.quic_src_placement[bucket][shard_bucket].fetchAdd(1, .monotonic);
    return bucket;
}

/// 首包 handoff 终局。initial_new - handoff_ok - handoff_reject > 0 意味着
/// 存在上面未覆盖的提前 return 路径（新增拒绝分支时漏接），可据此目视发现口径缺口。
pub fn recordQuicSrcHandoff(self: anytype, bucket: usize, ok: bool) void {
    if (bucket >= QUIC_SRC_BUCKETS) return;
    const cell = if (ok) &self.quic_src_handoff_ok[bucket] else &self.quic_src_handoff_reject[bucket];
    _ = cell.fetchAdd(1, .monotonic);
}

/// 快照。只有 key 非 0 的桶才是有效行（src_ip==0 为空格）。
pub fn quicSrcStats(self: anytype) [QUIC_SRC_BUCKETS]QuicSrcStats {
    var out: [QUIC_SRC_BUCKETS]QuicSrcStats = [_]QuicSrcStats{QuicSrcStats{}} ** QUIC_SRC_BUCKETS;
    for (0..QUIC_SRC_BUCKETS) |i| {
        const src_ip = self.quic_src_keys[i].load(.monotonic);
        if (src_ip == 0) continue;
        var row = QuicSrcStats{
            .src_ip = src_ip,
            .initial_new = self.quic_src_initial_new[i].load(.monotonic),
            .handoff_ok = self.quic_src_handoff_ok[i].load(.monotonic),
            .handoff_reject = self.quic_src_handoff_reject[i].load(.monotonic),
        };
        for (0..QUIC_SRC_SHARD_BUCKETS) |s| row.placement_by_shard[s] = self.quic_src_placement[i][s].load(.monotonic);
        out[i] = row;
    }
    return out;
}
