//! 入站路由器行为测试。
const std = @import("std");
const ingress_router_mod = @import("ingress_router.zig");

const IngressRouter = ingress_router_mod.IngressRouter;
const FlowKey = ingress_router_mod.FlowKey;
const ListenerKey = ingress_router_mod.ListenerKey;
const AppRuntimeHandle = ingress_router_mod.AppRuntimeHandle;
const QuicSrcLadder = ingress_router_mod.QuicSrcLadder;
const QuicSrcStats = ingress_router_mod.QuicSrcStats;
const UdpPortReservation = ingress_router_mod.UdpPortReservation;
const QUIC_SRC_BUCKETS = ingress_router_mod.QUIC_SRC_BUCKETS;
const CID_ROUTE_IDLE_NS = ingress_router_mod.CID_ROUTE_IDLE_NS;

test "ingress_router: IngressRouter adaptive active flush reclaims expired flows on table pressure" {
    const allocator = std.testing.allocator;
    const capacity: usize = 4;
    const router = try IngressRouter.init(allocator, capacity);
    defer router.deinit();

    const handle = try AppRuntimeHandle.init(1, 1);
    try router.registerRuntime(handle, 0);
    try router.setRuntimeHealth(handle, true, 0);
    try router.bindListener(ListenerKey.tcp(8080), handle);

    const base_time: u64 = 1_000_000_000;
    // 用旧时间戳填满 4 个槽位
    var i: u16 = 1;
    while (i <= 4) : (i += 1) {
        const key = FlowKey.ipv4(0x0A000001, 1000 + i, 0x0A000002, 8080, 6);
        const res = router.decideNewWithPublication(key, ListenerKey.tcp(8080), base_time);
        try std.testing.expect(res.published);
    }
    try std.testing.expectEqual(@as(usize, 4), router.flowCount());

    // 15 秒后插入第 5 条 flow（超过 10s 空闲阈值）。
    // 自适应活动刷新应回收过期槽位并成功。
    const new_time: u64 = base_time + 15 * std.time.ns_per_s;
    const key5 = FlowKey.ipv4(0x0A000001, 2005, 0x0A000002, 8080, 6);
    const res5 = router.decideNewWithPublication(key5, ListenerKey.tcp(8080), new_time);
    try std.testing.expect(res5.published);
    try std.testing.expect(router.flowCount() <= capacity);
}

test "CidRouteTable: register / lookup / last-writer-wins / idle expire / unregister sweep" {
    const allocator = std.testing.allocator;
    // flow_capacity=4 且 <1024 → 单分片；cid_capacity = 4*2 = 8 条目
    const router = try IngressRouter.init(allocator, 4);
    defer router.deinit();

    const handle = try AppRuntimeHandle.init(1, 1);
    try router.registerRuntime(handle, 0);
    try router.setRuntimeHealth(handle, true, 0);

    const t0: u64 = 1_000_000_000;
    const cid_a = [_]u8{ 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88 };
    const cid_b = [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01, 0x02 };

    // 未登记前必须 miss：RX 侧据此回退五元组路由（方案 B 的安全默认方向）。
    try std.testing.expect(router.lookupCidRoute(&cid_a, t0) == null);
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().misses);

    router.registerCidRoute(handle, 3, &cid_a, t0);
    const hit = router.lookupCidRoute(&cid_a, t0 + 1) orelse return error.TestUnexpectedResult;
    try std.testing.expect(hit.target.same(handle));
    try std.testing.expectEqual(@as(u16, 3), hit.shard_index);

    // 同 key 同归属：只刷新活性，不算覆盖。
    router.registerCidRoute(handle, 3, &cid_a, t0 + 2);
    try std.testing.expectEqual(@as(u64, 0), router.cidRouteStats().overwritten);

    // 同 key 新归属：last-writer-wins + overwritten 记账（前缀碰撞的可观测信号）。
    router.registerCidRoute(handle, 1, &cid_a, t0 + 3);
    const hit2 = router.lookupCidRoute(&cid_a, t0 + 4) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u16, 1), hit2.shard_index);
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().overwritten);

    // 不同 key 互不干扰；非法长度一律不参与登记/查找。
    router.registerCidRoute(handle, 2, &cid_b, t0 + 5);
    try std.testing.expectEqual(@as(usize, 2), router.cidRouteStats().count);
    router.registerCidRoute(handle, 0, "", t0 + 5);
    try std.testing.expect(router.lookupCidRoute("short", t0 + 5) == null);

    // idle 过期只清超阈值条目：刷新 b 后推进时钟，a 应被回收。
    const later = t0 + 30 * std.time.ns_per_s;
    _ = router.lookupCidRoute(&cid_b, later);
    const expired = router.expireIdleCidRoutes(later + CID_ROUTE_IDLE_NS / 2, CID_ROUTE_IDLE_NS, 64);
    try std.testing.expectEqual(@as(usize, 1), expired);
    try std.testing.expectEqual(@as(usize, 1), router.cidRouteStats().count);
    try std.testing.expect(router.lookupCidRoute(&cid_a, later) == null);
    try std.testing.expect(router.lookupCidRoute(&cid_b, later) != null);

    // expireIdle 与 flow 表共用驱动节奏。
    router.registerCidRoute(handle, 0, &cid_a, later);
    _ = router.expireIdle(later + 20 * std.time.ns_per_s, CID_ROUTE_IDLE_NS, 64);
    try std.testing.expectEqual(@as(usize, 0), router.cidRouteStats().count);

    // unregisterRuntime 按归属清扫：不依赖 idle 过期即可释放条目。
    router.registerCidRoute(handle, 1, &cid_b, later);
    router.registerCidRoute(handle, 2, &cid_a, later);
    try std.testing.expectEqual(@as(usize, 2), router.cidRouteStats().count);
    try router.unregisterRuntime(handle);
    try std.testing.expectEqual(@as(usize, 0), router.cidRouteStats().count);
}

test "CidRouteTable: 存活 gauge 四路径收支守恒 + chooseShardForNewQuic 三态（特性一 §4.1）" {
    const allocator = std.testing.allocator;
    const router = try IngressRouter.init(allocator, 4);
    defer router.deinit();

    const handle = try AppRuntimeHandle.init(1, 1);
    try router.registerRuntime(handle, 0);
    try router.setRuntimeHealth(handle, true, 0);

    // 守恒不变量：任意时刻 sum(cid_shard_live) == count（install +1 / tombstone -1 同点）。
    const SumLive = struct {
        fn of(r: *IngressRouter) usize {
            var total: usize = 0;
            for (r.cidRouteStats().live_by_shard) |v| total += v;
            return total;
        }
    };

    const t0: u64 = 1_000_000_000;
    var cid0 = [_]u8{0} ** 8;
    cid0[0] = 0x10;
    var cid1 = [_]u8{0} ** 8;
    cid1[0] = 0x11;
    var cid2 = [_]u8{0} ** 8;
    cid2[0] = 0x12;

    // 路径 1 install：shard0 挂 2 条、shard1 挂 1 条。
    router.registerCidRoute(handle, 0, &cid0, t0);
    router.registerCidRoute(handle, 0, &cid1, t0);
    router.registerCidRoute(handle, 1, &cid2, t0);
    try std.testing.expectEqual(@as(usize, 3), router.cidRouteStats().count);
    try std.testing.expectEqual(SumLive.of(router), router.cidRouteStats().count);
    try std.testing.expectEqual(@as(u64, 2), router.cidRouteStats().live_by_shard[0]);
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().live_by_shard[1]);

    // 路径 2 overwrite 换片：cid2 shard1->shard3，净零，sum 仍等于 count。
    router.registerCidRoute(handle, 3, &cid2, t0 + 1);
    try std.testing.expectEqual(SumLive.of(router), router.cidRouteStats().count);
    try std.testing.expectEqual(@as(u64, 0), router.cidRouteStats().live_by_shard[1]);
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().live_by_shard[3]);
    // 路径 2b overwrite 同片：不改收支。
    router.registerCidRoute(handle, 3, &cid2, t0 + 2);
    try std.testing.expectEqual(SumLive.of(router), router.cidRouteStats().count);

    // 路径 3 idle expire：只回收超阈值条目，sum 随之同步下降。
    const now_refresh = t0 + std.time.ns_per_s;
    _ = router.lookupCidRoute(&cid1, now_refresh);
    _ = router.lookupCidRoute(&cid2, now_refresh);
    const expire_at = t0 + CID_ROUTE_IDLE_NS + 2 * std.time.ns_per_s;
    _ = router.expireIdleCidRoutes(expire_at, CID_ROUTE_IDLE_NS, 64);
    try std.testing.expectEqual(SumLive.of(router), router.cidRouteStats().count);
    try std.testing.expect(router.cidRouteStats().count < 3);

    // 路径 4 unregister sweep：按归属清空 → sum==count==0。
    try router.unregisterRuntime(handle);
    try std.testing.expectEqual(@as(usize, 0), router.cidRouteStats().count);
    try std.testing.expectEqual(@as(usize, 0), SumLive.of(router));

    // ============================================================================
    // chooseShardForNewQuic 三态
    // ============================================================================
    // 主验收指标（placement 直方图）的口径辅助：只统计实际发生的选片。
    const PlacementSum = struct {
        fn of(r: *IngressRouter) u64 {
            var total: u64 = 0;
            for (r.cidRouteStats().placement_by_shard) |v| total += v;
            return total;
        }
    };
    // app_shard_count==0 一律回 0，且不算选片。
    try std.testing.expectEqual(@as(u16, 0), router.chooseShardForNewQuic(0, .round_robin));
    try std.testing.expectEqual(@as(u16, 0), router.chooseShardForNewQuic(0, .least_loaded));
    try std.testing.expectEqual(@as(u64, 0), PlacementSum.of(router));
    // round_robin：连续 8 次均匀摊到 4 片各 2 次，且每次都进 placement 直方图。
    var rr_seen = [_]u32{0} ** 4;
    var k: usize = 0;
    while (k < 8) : (k += 1) rr_seen[router.chooseShardForNewQuic(4, .round_robin)] += 1;
    for (rr_seen) |c| try std.testing.expectEqual(@as(u32, 2), c);
    try std.testing.expectEqual(@as(u64, 8), PlacementSum.of(router));
    // least_loaded 冷启动（gauge 全零）：退轮转，但仍是一次真实选片 ⇒ 必须计入。
    _ = router.chooseShardForNewQuic(4, .least_loaded);
    try std.testing.expectEqual(@as(u64, 9), PlacementSum.of(router));
    // least_loaded 有负载：shard0=2、shard1=1 → 必选空片 shard2，并记 placement。
    router.registerCidRoute(handle, 0, &cid0, t0);
    router.registerCidRoute(handle, 0, &cid1, t0);
    router.registerCidRoute(handle, 1, &cid2, t0);
    const placement_shard2_before = router.cidRouteStats().placement_by_shard[2];
    const chosen = router.chooseShardForNewQuic(4, .least_loaded);
    try std.testing.expectEqual(@as(u16, 2), chosen);
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().placement_by_shard[2] - placement_shard2_before);
}

test "ingress_router: T3 包序仿真：Initial(miss)→TX 学习→Handshake 命中→1-RTT 命中，四步 shard 恒定 + 降级路径（§4.4）" {
    const allocator = std.testing.allocator;
    const router = try IngressRouter.init(allocator, 8);
    defer router.deinit();

    const handle = try AppRuntimeHandle.init(2, 1);
    try router.registerRuntime(handle, 0);
    try router.setRuntimeHealth(handle, true, 0);

    const t0: u64 = 2_000_000_000;
    const shard_count: u16 = 4;

    // ============================================================================
    // 正常路径：四步 shard 恒定
    // ============================================================================
    // 连接关系：Client 首包 SCID=0（无客户端源 CID），DCID=C1（随机）；
    //          Server 响应出向 DCID=C1（回显 client DCID），SCID=C3（server 新分配）；
    //          Client Handshake 入向 DCID=C3；Client 1-RTT 入向 DCID=C3。
    const C1 = [_]u8{ 0xAA, 0xBB, 0xCC, 0x01, 0, 0, 0, 0 };
    const C3 = [_]u8{ 0xAA, 0xBB, 0xCC, 0x03, 0, 0, 0, 0 };

    // 步骤 1：Client Initial（RX）— DCID=C1，SCID.len==0 → placement
    const hit_step1 = router.lookupCidRoute(&C1, t0);
    try std.testing.expectEqual(@as(?IngressRouter.CidRouteHit, null), hit_step1); // miss
    const shard_x = router.chooseShardForNewQuic(shard_count, .least_loaded);
    router.registerCidRoute(handle, shard_x, &C1, t0);
    // 验证：C1→shard_x 可反查
    const verify1 = router.lookupCidRoute(&C1, t0 + 1);
    try std.testing.expect(verify1 != null);
    try std.testing.expectEqual(shard_x, verify1.?.shard_index);

    // 步骤 2：TX 出向 SCID 学习 — Server Initial 出向 DCID=C1, SCID=C3
    // 模拟 tx_egress 逻辑：lookup(outbound DCID=C1) → hit → register(SCID=C3 → same shard)
    const tx_hit = router.lookupCidRoute(&C1, t0 + 2);
    try std.testing.expect(tx_hit != null);
    try std.testing.expectEqual(shard_x, tx_hit.?.shard_index);
    router.registerCidRoute(handle, tx_hit.?.shard_index, &C3, t0 + 2);
    router.recordCidLearnEgress();
    // 验证：C3→shard_x 可反查
    const verify2 = router.lookupCidRoute(&C3, t0 + 3);
    try std.testing.expect(verify2 != null);
    try std.testing.expectEqual(shard_x, verify2.?.shard_index);

    // 步骤 3：Client Handshake (RX) — DCID=C3 → 命中 shard_x
    const hit_step3 = router.lookupCidRoute(&C3, t0 + 4);
    try std.testing.expect(hit_step3 != null);
    try std.testing.expectEqual(shard_x, hit_step3.?.shard_index); // 四步恒定断言

    // 步骤 4：Client 1-RTT (RX short header) — DCID=C3 → 命中 shard_x
    const hit_step4 = router.lookupCidRoute(&C3, t0 + 5);
    try std.testing.expect(hit_step4 != null);
    try std.testing.expectEqual(shard_x, hit_step4.?.shard_index); // 四步恒定断言

    // 冷启动（gauge 全零）chooseShardForNewQuic 退轮转，但仍是真实选片 ⇒ 计入 placement。
    {
        var psum: u64 = 0;
        for (router.cidRouteStats().placement_by_shard) |v| psum += v;
        try std.testing.expectEqual(@as(u64, 1), psum);
    }
    // learn_egress == 1
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().learn_egress);
    // learn_miss_handshake == 0（正常路径无 miss）
    try std.testing.expectEqual(@as(u64, 0), router.cidRouteStats().learn_miss_handshake);

    // ============================================================================
    // 降级路径：TX 学习未发生 → Handshake miss → learn_miss_handshake 计数
    // ============================================================================
    const C4 = [_]u8{ 0xDD, 0xEE, 0xFF, 0x04, 0, 0, 0, 0 }; // 新连接 Client Initial DCID
    const C5 = [_]u8{ 0xDD, 0xEE, 0xFF, 0x05, 0, 0, 0, 0 }; // 新连接的 server SCID（未学习）

    // 步骤 1：Client Initial（RX）— DCID=C4，SCID.len==0 → placement
    const d_hit1 = router.lookupCidRoute(&C4, t0 + 10);
    try std.testing.expectEqual(@as(?IngressRouter.CidRouteHit, null), d_hit1);
    const shard_y = router.chooseShardForNewQuic(shard_count, .least_loaded);
    router.registerCidRoute(handle, shard_y, &C4, t0 + 10);

    // 步骤 2：TX 学习 **未发生**（模拟：出向包不是长头 / SCID 为空 / 门控关闭等）
    // C5 从未被登记

    // 步骤 3：Client Handshake (RX) — DCID=C5 → miss → 降级（五元组兜底）
    const d_hit3 = router.lookupCidRoute(&C5, t0 + 11);
    try std.testing.expectEqual(@as(?IngressRouter.CidRouteHit, null), d_hit3); // miss！
    router.recordCidHandshakeMiss(); // 降级计数

    // 断言：learn_miss_handshake 从 0 升到 1
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().learn_miss_handshake);
    // 断言：Handshake 的 target_shard 不会从表拿到（已确认 miss），走 flow_hash → 可能 ≠ shard_y
    // （这里不做 shard 相等断言，因为降级路径本就是"不确定是否同片"）

    // 守恒不变量仍成立：live_by_shard 总和 == table count
    const stats = router.cidRouteStats();
    var sum_live: usize = 0;
    for (stats.live_by_shard) |v| sum_live += v;
    try std.testing.expectEqual(stats.count, sum_live);
}

test "ingress_router: T3b 真机形态（Initial 带非空 SCID）：placeQuicInitial 同登记 Dc+Cs，四步同片（20261107）" {
    const allocator = std.testing.allocator;
    const router = try IngressRouter.init(allocator, 8);
    defer router.deinit();

    const handle = try AppRuntimeHandle.init(2, 1);
    try router.registerRuntime(handle, 0);
    try router.setRuntimeHealth(handle, true, 0);

    const t0: u64 = 5_000_000_000;
    const shard_count: u16 = 4;
    // 本仓库客户端形态（真机 ladder：initial_scid_nonempty == 全部 Initial）：
    // Initial 的 DCID=Dc（随机）、SCID=Cs（非空，zlquic TX 长头统一写 self.scid）。
    const Dc = [_]u8{ 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88 };
    const Cs = [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01, 0x02 };
    const Ds = [_]u8{ 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22 }; // 服务端 SCID
    // 五元组兜底片：取 3，使“round_robin 首次 pick=0”能区分于“没换片”。
    const flow_shard: u16 = 3;

    // 步骤 1：Initial miss → 主动 placement + 同时登记 Dc→X 与 Cs→X
    try std.testing.expectEqual(@as(?IngressRouter.CidRouteHit, null), router.lookupCidRoute(&Dc, t0));
    const x = router.placeQuicInitial(handle, flow_shard, &Dc, &Cs, shard_count, .round_robin, t0);
    try std.testing.expectEqual(@as(u16, 0), x);
    const h_dc = router.lookupCidRoute(&Dc, t0 + 1) orelse return error.TestUnexpectedResult;
    const h_cs = router.lookupCidRoute(&Cs, t0 + 2) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(x, h_dc.shard_index);
    try std.testing.expectEqual(x, h_cs.shard_index); // 旧版缺失这一环⇒出向学习恒 miss

    // Initial 重传：DCID 不变→命中同一个 X（不再换片，所以不存在来回改片）
    const h_retrans = router.lookupCidRoute(&Dc, t0 + 3) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(x, h_retrans.shard_index);

    // 步骤 2：出向学习（tx_egress f1d 的语义）：出向 DCID=Cs → 反查 X → 登记 Ds→X
    const tx_hit = router.lookupCidRoute(&Cs, t0 + 4) orelse return error.TestUnexpectedResult;
    router.registerCidRoute(handle, tx_hit.shard_index, &Ds, t0 + 4);
    router.recordCidLearnEgress();

    // 步骤 3/4：客户端 Handshake 与 1-RTT（DCID=Ds）命中同一 X ⇒ 同源未被破坏
    const hs = router.lookupCidRoute(&Ds, t0 + 5) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(x, hs.shard_index);
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().learn_egress);
    try std.testing.expectEqual(@as(u64, 0), router.cidRouteStats().learn_miss_handshake);
    // placement 直方图必须计入这一次选片（旧版 round_robin 一支不记⇒主验收指标恒 0）
    try std.testing.expectEqual(@as(u64, 1), router.cidRouteStats().placement_by_shard[0]);

    // 边界：客户端 SCID 与 DCID 同值时不自登记两遍；flow_hash 关闭态沿用兜底片。
    const same = [_]u8{0x77} ** 8;
    const y = router.placeQuicInitial(handle, 2, &same, &same, shard_count, .round_robin, t0 + 6);
    try std.testing.expectEqual(@as(u16, 1), y); // rr 计数器第二次 pick=1
    const z = router.placeQuicInitial(handle, 3, &Cs, &Dc, shard_count, .flow_hash, t0 + 7);
    try std.testing.expectEqual(@as(u16, 3), z);

    // 守恒不变式仍成立：sum(live_by_shard) == count
    const stats = router.cidRouteStats();
    var sum_live: usize = 0;
    for (stats.live_by_shard) |v| sum_live += v;
    try std.testing.expectEqual(stats.count, sum_live);
}

test "QuicSrcDiag: 按源 IP 记 Initial/落片/handoff 终局，不变式 i == ok + rj" {
    const testing = std.testing;
    const router = try IngressRouter.init(testing.allocator, 4);
    defer router.deinit();

    // 初始无任何跟踪行
    var rows = router.quicSrcStats();
    for (rows) |r| try testing.expectEqual(@as(u32, 0), r.src_ip);

    const ip_a: u32 = 0xC0A8021F; // 192.168.2.31
    const ip_b: u32 = 0xC0A80222; // 192.168.2.34
    const ip_zero: u32 = 0;

    // 空哨兵不记
    try testing.expectEqual(@as(?usize, null), router.recordQuicSrcInitial(ip_zero, 0));

    // 同一源 IP 多个 Initial（含重传）应落同一桶，并累计到同一行
    const bucket_a = router.recordQuicSrcInitial(ip_a, 1).?;
    _ = router.recordQuicSrcInitial(ip_a, 2);
    _ = router.recordQuicSrcInitial(ip_a, 7);
    const bucket_b = router.recordQuicSrcInitial(ip_b, 0).?;
    try testing.expect(bucket_a != bucket_b);

    // handoff 终局回写：a 两次成功一次被拒，b 全部被拒
    _ = router.recordQuicSrcInitial(ip_a, 3);
    router.recordQuicSrcHandoff(bucket_a, true);
    router.recordQuicSrcHandoff(bucket_a, true);
    router.recordQuicSrcHandoff(bucket_a, false);
    router.recordQuicSrcHandoff(bucket_b, false);
    router.recordQuicSrcHandoff(QUIC_SRC_BUCKETS, true); // 越界桶号必须被安全丢弃

    rows = router.quicSrcStats();
    var row_a: ?QuicSrcStats = null;
    var row_b: ?QuicSrcStats = null;
    var total_initial: u64 = 0;
    var total_ok: u64 = 0;
    var total_reject: u64 = 0;
    for (rows) |r| {
        if (r.src_ip == ip_a) row_a = r;
        if (r.src_ip == ip_b) row_b = r;
        total_initial += r.initial_new;
        total_ok += r.handoff_ok;
        total_reject += r.handoff_reject;
    }

    // a：4 个 Initial（shard 1/2/7/3），手工只回写了 3 次终局 → 不变式在行级可审计
    try testing.expect(row_a != null);
    try testing.expectEqual(@as(u64, 4), row_a.?.initial_new);
    try testing.expectEqual(@as(u64, 2), row_a.?.handoff_ok);
    try testing.expectEqual(@as(u64, 1), row_a.?.handoff_reject);
    // 落片直方图按 shard 分桶，且总和 == initial_new
    var shard_sum: u64 = 0;
    for (row_a.?.placement_by_shard, 0..) |v, i| {
        shard_sum += v;
        if (i == 1 or i == 2 or i == 3 or i == 7) try testing.expectEqual(@as(u64, 1), v);
    }
    try testing.expectEqual(@as(u64, 4), shard_sum);

    try testing.expect(row_b != null);
    try testing.expectEqual(@as(u64, 1), row_b.?.initial_new);
    try testing.expectEqual(@as(u64, 0), row_b.?.handoff_ok);
    try testing.expectEqual(@as(u64, 1), row_b.?.handoff_reject);

    // 全局守恒：ok + reject 永远不超过 initial_new（缺口只可能来自未接上的 return 路径）
    try testing.expect(total_ok + total_reject <= total_initial);
    try testing.expectEqual(@as(u64, 5), total_initial);
}

test "QuicSrcLadder: 判据链逐环计数与守恒口径" {
    const testing = std.testing;
    const router = try IngressRouter.init(testing.allocator, 4);
    defer router.deinit();

    // 初始全零：两条不变式平凡成立
    var ladder = router.quicSrcLadderStats();
    for (ladder) |v| try testing.expectEqual(@as(u64, 0), v);
    try testing.expect(router.quicSrcLadderSelfCheck());

    // 枚举下标与 scripts/bench/h2h3/run_6ip_h3_bench.sh 的 LADDER_NAMES 逐项对应，改动必须同步
    try testing.expectEqual(@as(usize, 8), QuicSrcLadder.count);
    try testing.expectEqual(@as(u8, 3), @intFromEnum(QuicSrcLadder.initial_scid_empty));
    try testing.expectEqual(@as(u8, 4), @intFromEnum(QuicSrcLadder.initial_scid_nonempty));
    try testing.expectEqual(@as(u8, 7), @intFromEnum(QuicSrcLadder.recorded));

    // 3 个进入门控的包：1 个长头解析失败、1 个非 Initial、1 个 Initial（非空 SCID）且已入表
    router.recordQuicSrcLadder(.udp_probe_seen);
    router.recordQuicSrcLadder(.udp_probe_seen);
    router.recordQuicSrcLadder(.udp_probe_seen);
    router.recordQuicSrcLadder(.long_hdr_parse_null);
    router.recordQuicSrcLadder(.kind_not_initial);
    router.recordQuicSrcLadder(.initial_scid_nonempty);
    router.recordQuicSrcLadder(.recorded);

    ladder = router.quicSrcLadderStats();
    try testing.expectEqual(@as(u64, 3), ladder[@intFromEnum(QuicSrcLadder.udp_probe_seen)]);
    try testing.expectEqual(@as(u64, 1), ladder[@intFromEnum(QuicSrcLadder.initial_scid_nonempty)]);
    try testing.expectEqual(@as(u64, 1), ladder[@intFromEnum(QuicSrcLadder.recorded)]);
    // 不变式 A：进入门控的包必须恰好落到一个出口（否则探针自身有口径漏洞）
    var exits: u64 = 0;
    for (1..QuicSrcLadder.exit_hi) |i| exits += ladder[i];
    try testing.expectEqual(ladder[@intFromEnum(QuicSrcLadder.udp_probe_seen)], exits);
    // 不变式 B：Initial 子链要么入表要么桶不可用，两者之和 == Initial 总数
    try testing.expectEqual(
        ladder[@intFromEnum(QuicSrcLadder.initial_scid_nonempty)],
        ladder[@intFromEnum(QuicSrcLadder.recorded)] +
            ladder[@intFromEnum(QuicSrcLadder.bucket_unavailable)],
    );
    try testing.expect(router.quicSrcLadderSelfCheck());

    // 自检必须能报出「Initial 已识别但记录环节漏计数」——这正是真机旧探针
    // tracked=0 但 ladder_ok 仍显 yes 的形态（旧口径只查不变式 A）。
    router.recordQuicSrcLadder(.udp_probe_seen);
    router.recordQuicSrcLadder(.initial_scid_empty);
    ladder = router.quicSrcLadderStats();
    try testing.expectEqual(@as(u64, 4), ladder[@intFromEnum(QuicSrcLadder.udp_probe_seen)]);
    try testing.expect(!router.quicSrcLadderSelfCheck());
}

test "ingress_router: UDP closing reservation blocks bind and requires exact owner and generation" {
    const router = try IngressRouter.init(std.testing.allocator, 4);
    defer router.deinit();
    const owner = try AppRuntimeHandle.init(1, 1);
    const other = try AppRuntimeHandle.init(2, 1);
    try router.registerRuntime(owner, 0);
    try router.registerRuntime(other, 0);
    try router.setRuntimeHealth(owner, true, 0);
    try router.bindExclusiveUdpListener(1234, owner);
    try router.bindListener(ListenerKey.tcp(1234), other);
    try router.bindListener(ListenerKey.udp(1235), other);
    const flow = FlowKey.ipv4(1, 4000, 2, 1234, 17);
    try router.publishFlow(flow, owner);
    try std.testing.expectError(error.StaleGeneration, router.reserveClosingUdpPort(1234, other));
    const first = try router.reserveClosingUdpPort(1234, owner);
    try std.testing.expect(router.lookupListener(ListenerKey.udp(1234)) == null);
    try std.testing.expect(router.lookupExisting(flow).?.same(owner));
    try std.testing.expect(router.lookupListener(ListenerKey.tcp(1234)).?.same(other));
    try std.testing.expect(router.lookupListener(ListenerKey.udp(1235)).?.same(other));
    // 丢失的响应可恢复，无需再铸造 token。
    const retry = try router.reserveClosingUdpPort(1234, owner);
    try std.testing.expectEqual(first.generation, retry.generation);
    try std.testing.expectError(error.AddressInUse, router.reserveClosingUdpPort(1234, other));
    try std.testing.expectError(error.StaleGeneration, router.finalizeClosingUdpPort(.{ .port = 1235, .owner = owner, .generation = first.generation }));
    try std.testing.expectError(error.AddressInUse, router.bindListener(ListenerKey.udp(1234), other));
    try std.testing.expectError(error.AddressInUse, router.bindExclusiveUdpListener(1234, other));
    try std.testing.expectError(error.StaleGeneration, router.finalizeClosingUdpPort(.{ .port = 1234, .owner = other, .generation = first.generation }));
    try router.unregisterRuntime(owner);
    const successor = try AppRuntimeHandle.init(1, 2);
    try router.registerRuntime(successor, 0);
    try std.testing.expectError(error.StaleGeneration, router.finalizeClosingUdpPort(.{ .port = 1234, .owner = successor, .generation = first.generation }));
    try std.testing.expectError(error.AddressInUse, router.bindExclusiveUdpListener(1234, successor));
    try std.testing.expectError(error.AddressInUse, router.bindExclusiveUdpListener(1234, other));
    try router.finalizeClosingUdpPort(first);
    try router.finalizeClosingUdpPort(first);
    try router.bindExclusiveUdpListener(1234, other);
    try router.finalizeClosingUdpPort(first);
    try std.testing.expect(router.lookupListener(ListenerKey.udp(1234)).?.same(other));
    const second = try router.reserveClosingUdpPort(1234, other);
    try std.testing.expectError(error.StaleGeneration, router.finalizeClosingUdpPort(first));
    try std.testing.expectError(error.AddressInUse, router.bindListener(ListenerKey.udp(1234), other));
    try router.finalizeClosingUdpPort(second);
    try router.finalizeClosingUdpPort(second);
    try std.testing.expectError(error.StaleGeneration, router.finalizeClosingUdpPort(first));
    try router.bindListener(ListenerKey.udp(1234), other);
}

test "ingress_router: UDP closing reservation allocation failure keeps listener" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const router = try IngressRouter.init(failing.allocator(), 4);
    const owner = try AppRuntimeHandle.init(1, 1);
    try router.registerRuntime(owner, 0);
    try router.bindExclusiveUdpListener(1234, owner);
    failing.fail_index = failing.alloc_index;
    try std.testing.expectError(error.OutOfMemory, router.reserveClosingUdpPort(1234, owner));
    try std.testing.expect(router.lookupListener(ListenerKey.udp(1234)).?.same(owner));
    try std.testing.expectEqual(@as(u64, 0), router.udp_reservation_generation);
    try std.testing.expectEqual(@as(usize, 0), router.udp_reservations.count());
    failing.fail_index = std.math.maxInt(usize);
    const token = try router.reserveClosingUdpPort(1234, owner);
    try router.finalizeClosingUdpPort(token);
    router.deinit();
    try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
}

test "ingress_router: concurrent UDP reserve and bind preserve ownership" {
    const router = try IngressRouter.init(std.testing.allocator, 4);
    defer router.deinit();
    const owner = try AppRuntimeHandle.init(1, 1);
    const other = try AppRuntimeHandle.init(2, 1);
    try router.registerRuntime(owner, 0);
    try router.registerRuntime(other, 0);
    const Race = struct {
        router: *IngressRouter,
        owner: AppRuntimeHandle,
        other: AppRuntimeHandle,
        start: std.atomic.Value(bool) = .init(false),
        token: ?UdpPortReservation = null,
        reserve_error: ?anyerror = null,
        bind_error: ?anyerror = null,
        fn reserve(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.token = self.router.reserveClosingUdpPort(1234, self.owner) catch |err| {
                self.reserve_error = err;
                return;
            };
        }
        fn bind(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.router.bindListener(ListenerKey.udp(1234), self.other) catch |err| {
                self.bind_error = err;
            };
        }
    };
    for (0..32) |_| {
        try router.bindExclusiveUdpListener(1234, owner);
        var race = Race{ .router = router, .owner = owner, .other = other };
        const reserver = try std.Thread.spawn(.{}, Race.reserve, .{&race});
        const binder = std.Thread.spawn(.{}, Race.bind, .{&race}) catch |err| {
            race.start.store(true, .release);
            reserver.join();
            return err;
        };
        race.start.store(true, .release);
        reserver.join();
        binder.join();
        try std.testing.expect(race.reserve_error == null);
        const bind_error = race.bind_error orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(error.AddressInUse, bind_error);
        try router.finalizeClosingUdpPort(race.token.?);
    }
}
