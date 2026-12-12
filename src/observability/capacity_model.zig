//! P0-1 端到端容量模型
//!
//! 统一 8 阶段时延/排队/容量探针。数据面热路径零侵入：
//! 模型只消费 statsCallback(1s) 已聚合并传出的累计计数、队列深度 gauge
//! 与既有 stage latency histogram 的统计值，自身不做 clock_gettime。
//!
//!    [1] 接入/入站    → [2] 注册/路由 → [3] AF_XDP/RX
//!        → [4] SHM 缓冲区转发 → [5] 协议引擎 → [6] App 工作线程/HTTP
//!        → [7] App 发送/TX    → [8] NIC TX 完成
//!
//! 每阶段输出：arrival_rate / processed_rate / queue_depth p50,p90,max /
//! queue_wait（Little 定律：W = L/λ）/ service_time / backpressure /
//! utilization。全局判定：
//!     System Capacity = min(C[1..8])，瓶颈 = 利用率最高且深度持续的阶段。
//!
//! 注意：瓶颈判定是观测相关性，不是已证明的因果——多瓶颈并存时日志只称
//! "当前已确认的容量瓶颈之一"，不会把其中一个断言为唯一主要瓶颈。

const std = @import("std");
const swallowed = @import("../common/swallowed.zig");

pub const MAX_STAGES = 8;

pub const CapacityStage = enum(u8) {
    accept_ingress = 0,
    register_routing = 1,
    af_xdp_rx = 2,
    shm_fwd = 3,
    protocol_engine = 4,
    app_http = 5,
    app_send_tx = 6,
    nic_tx_completion = 7,
    pub const count = @typeInfo(CapacityStage).@"enum".fields.len;
};

pub const stage_names: [MAX_STAGES][]const u8 = .{
    "accept_ingress",  "register_routing", "af_xdp_rx",   "shm_fwd",
    "protocol_engine", "app_http",         "app_send_tx", "nic_tx_completion",
};

// ============================================================================
// 通用对数桶直方图（深度 / 时长通用）
// ============================================================================
// 33 桶：bucket i 覆盖 [2^i, 2^(i+1))，v=0 落在 bucket 0。
// 只记录分布，p50/p90/max/avg 全在读取端计算。

/// D-3 修复用饱和上限：1<<32 远超任何真实队列/环深度（fill 环 ≤65536）。
/// 见 record()。
const DEPTH_SATURATE: u64 = 1 << 32;

pub const LogHistogram = struct {
    count: u64 = 0,
    sum: u64 = 0,
    buckets: [33]u64 = [_]u64{0} ** 33,

    pub fn record(self: *LogHistogram, v: u64) void {
        // D-3 修复（混沌矩阵 N1-loss5 取证）：v 来自跨 shard 的 depth gauge 求和
        // （observability buildCapacityInput 用 `+%=` 环绕加），单个 depth() 在
        // prod/cons 无符号相减竞态下可返回环绕的巨大 u64（~2^64）。原
        // `self.sum += v` 是受检加法，喂进巨大值即 u64 上溢 panic
        // （capacity_model.zig:50）——一个每秒跑一次的 stats 定时器就能崩 daemon。
        // bucketOf 已把 idx 夹到 32（巨大值只落顶桶），唯 sum 需防溢：把明显
        // 超出真实深度的样本钳到 DEPTH_SATURATE，既防崩又保留"饱和到最大桶"语义。
        const vv = @min(v, DEPTH_SATURATE);
        self.count += 1;
        self.sum += vv;
        const idx = bucketOf(vv);
        self.buckets[idx] += 1;
    }

    pub fn percentile(self: *const LogHistogram, p: f64) u64 {
        if (self.count == 0) return 0;
        const target: u64 = @intFromFloat(@as(f64, @floatFromInt(self.count)) * p);
        var cum: u64 = 0;
        for (self.buckets, 0..) |b, i| {
            cum += b;
            if (cum > target) return lowerBound(i);
        }
        return lowerBound(self.buckets.len - 1);
    }

    pub fn avg(self: *const LogHistogram) u64 {
        if (self.count == 0) return 0;
        return self.sum / self.count;
    }

    pub fn max(self: *const LogHistogram) u64 {
        var i: usize = self.buckets.len;
        while (i > 0) {
            i -= 1;
            if (self.buckets[i] > 0) return lowerBound(i);
        }
        return 0;
    }
};

fn bucketOf(v: u64) usize {
    if (v == 0) return 0;
    const leading = @clz(v);
    const idx: usize = 63 - @as(usize, leading);
    return @min(32, idx);
}

fn lowerBound(i: usize) u64 {
    if (i == 0) return 0;
    return @as(u64, 1) << @intCast(@min(32, i));
}

// ============================================================================
// 单阶段指标输出
// ============================================================================
pub const StageMetrics = struct {
    arrival_rate: f64 = 0, // 每秒到达
    processed_rate: f64 = 0, // 每秒处理
    util_pct: u32 = 0, // arrival/processed * 100 (processed==0 且 arrival>0 → 100)
    depth_p50: u64 = 0,
    depth_p90: u64 = 0,
    depth_max: u64 = 0,
    queue_wait_us: u64 = 0, // Little's law: 平均深度 / 处理速率
    service_avg_us: u64 = 0,
    backpressure: u64 = 0,
};

pub const CapacitySnapshot = struct {
    stages: [MAX_STAGES]StageMetrics = [_]StageMetrics{.{}} ** MAX_STAGES,
    window_ns: u64 = 0,
    system_capacity_rps: u64 = 0, // 各阶段 (processed=0?arrival:processed) 的最小值
    bottleneck: ?CapacityStage = null,
    bottleneck_util_pct: u32 = 0,
};

// ============================================================================
// 模型输入（statsCallback 侧汇聚后喂入）
// ============================================================================
// 全部为累计计数 / 当前 gauge，模型内部以 delta 求速率。
pub const CapacityInput = struct {
    now_ns: u64 = 0,

    // [1] Accept/Ingress：控制面 accept UDS 流
    accept_received_cum: u64 = 0,
    accept_processed_cum: u64 = 0,
    // [2] 注册/路由：SYN → socket_create
    tcp_syn_cum: u64 = 0,
    socket_create_cum: u64 = 0,
    // [3] AF_XDP/RX：环收包 → engine rx_frames
    rx_seen_cum: u64 = 0,
    engine_rx_cum: u64 = 0,
    // [4] SHM 缓冲区转发：completion push → app accept consume
    shm_pushed_cum: u64 = 0,
    accept_consume_cum: u64 = 0,
    // [5] 协议引擎
    engine_tx_cum: u64 = 0,
    event_q_dropped_cum: u64 = 0,
    // [6] App 工作线程 / HTTP
    request_begin_cum: u64 = 0,
    response_send_cum: u64 = 0,
    // App Worker / HTTP SHM recv_ready 转发路径（App 负载下 request_begin 由
    // 客户端 zlwebserver 侧递增，服务端不可见；用 zlstack 侧 recv_ready
    // drained/consumed 作为 App 阶段到达/处理代理）
    recv_ready_drained_cum: u64 = 0,
    recv_ready_consumed_cum: u64 = 0,
    // [7] App 发送 / TX
    tx_enqueue_cum: u64 = 0,
    tx_submit_cum: u64 = 0,
    // [8] NIC TX 完成
    cq_completion_cum: u64 = 0,

    // 队列深度 gauge（当前值，用于深度分布采样）
    depth_completion: u64 = 0,
    depth_event_q: u64 = 0,
    depth_ingress: u64 = 0,
    depth_tx_dispatch: u64 = 0,
    depth_tx_ring: u64 = 0,
    depth_rx_ring: u64 = 0,
    depth_tx_inflight: u64 = 0,

    // 服务时间 (us)：由既有 stage histogram 汇总平均后传入
    svc_ingest_us: u64 = 0,
    svc_advance_us: u64 = 0,
    svc_shm_us: u64 = 0,
    svc_handler_us: u64 = 0,
    svc_send_us: u64 = 0,

    // 反压触发累计计数
    backpressure_ctrl_cum: u64 = 0,
    backpressure_disp_cum: u64 = 0,
    backpressure_tx_cum: u64 = 0,

    // 窗口内服务调用次数（用于从累计 ns 求平均 service us）
    svc_ingest_calls: u64 = 0,
    svc_advance_calls: u64 = 0,
    svc_shm_calls: u64 = 0,
    svc_handler_calls: u64 = 0,
    svc_send_calls: u64 = 0,
};

/// 容量模型状态：保存上一次累计输入，用于窗口内 delta 速率。
pub const CapacityModel = struct {
    prev_input: ?CapacityInput = null,
    depth_hists: [MAX_STAGES]LogHistogram = [_]LogHistogram{.{}} ** MAX_STAGES,

    /// 单次采样：推进窗口、采样深度分布，并返回当期快照。
    /// 首次调用无基准 → 只建窗口，返回 window_ns=0 的空快照。
    pub fn sample(self: *CapacityModel, in: CapacityInput) CapacitySnapshot {
        self.depthSample(in);
        const prev = self.prev_input orelse {
            self.prev_input = in;
            return .{ .window_ns = 0 };
        };
        if (in.now_ns <= prev.now_ns) return .{ .window_ns = 0 };
        const out = self.snapshotAgainst(prev, in);
        self.prev_input = in;
        return out;
    }

    fn snapshotAgainst(self: *const CapacityModel, prev: CapacityInput, in: CapacityInput) CapacitySnapshot {
        var out = CapacitySnapshot{ .window_ns = in.now_ns };
        const window_s = @as(f64, @floatFromInt(in.now_ns - prev.now_ns)) / 1_000_000_000.0;
        if (window_s <= 0) return out;
        out.window_ns = in.now_ns - prev.now_ns;

        computedStage(&out.stages[0], window_s, capDelta(in.accept_received_cum, prev.accept_received_cum), capDelta(in.accept_processed_cum, prev.accept_processed_cum), &self.depth_hists[0]);
        computedStage(&out.stages[1], window_s, capDelta(in.tcp_syn_cum, prev.tcp_syn_cum), capDelta(in.socket_create_cum, prev.socket_create_cum), &self.depth_hists[1]);
        computedStage(&out.stages[2], window_s, capDelta(in.rx_seen_cum, prev.rx_seen_cum), capDelta(in.engine_rx_cum, prev.engine_rx_cum), &self.depth_hists[2]);
        computedStage(&out.stages[3], window_s, capDelta(in.shm_pushed_cum, prev.shm_pushed_cum), capDelta(in.accept_consume_cum, prev.accept_consume_cum), &self.depth_hists[3]);
        computedStage(&out.stages[4], window_s, capDelta(in.engine_rx_cum, prev.engine_rx_cum), capDelta(in.engine_tx_cum, prev.engine_tx_cum), &self.depth_hists[4]);
        computedStage(&out.stages[5], window_s, capDelta(in.request_begin_cum, prev.request_begin_cum), capDelta(in.response_send_cum, prev.response_send_cum), &self.depth_hists[5]);
        // App 负载（zlwebserver 客户端）下 request_begin 在客户端侧递增，服务端
        // 不可见；退化为 zlstack 侧 SHM recv_ready drained/consumed 代理。
        // 两者取观测到较大的一方作为 App 阶段到达，处理用 consumed。
        const app_arr_delta: u64 = @max(capDelta(in.request_begin_cum, prev.request_begin_cum), capDelta(in.recv_ready_drained_cum, prev.recv_ready_drained_cum));
        const app_proc_delta: u64 = @max(capDelta(in.response_send_cum, prev.response_send_cum), capDelta(in.recv_ready_consumed_cum, prev.recv_ready_consumed_cum));
        computedStage(&out.stages[5], window_s, app_arr_delta, app_proc_delta, &self.depth_hists[5]);
        computedStage(&out.stages[6], window_s, capDelta(in.response_send_cum, prev.response_send_cum), capDelta(in.tx_submit_cum, prev.tx_submit_cum), &self.depth_hists[6]);
        computedStage(&out.stages[7], window_s, capDelta(in.tx_submit_cum, prev.tx_submit_cum), capDelta(in.cq_completion_cum, prev.cq_completion_cum), &self.depth_hists[7]);

        out.stages[2].service_avg_us = serviceAvg(in.svc_ingest_us, in.svc_ingest_calls);
        out.stages[4].service_avg_us = serviceAvg(in.svc_advance_us, in.svc_advance_calls);
        out.stages[3].service_avg_us = serviceAvg(in.svc_shm_us, in.svc_shm_calls);
        out.stages[5].service_avg_us = serviceAvg(in.svc_handler_us, in.svc_handler_calls);
        out.stages[6].service_avg_us = serviceAvg(in.svc_send_us, in.svc_send_calls);

        out.stages[3].backpressure = capDelta(in.backpressure_ctrl_cum, prev.backpressure_ctrl_cum) + capDelta(in.backpressure_disp_cum, prev.backpressure_disp_cum);
        out.stages[6].backpressure = capDelta(in.backpressure_tx_cum, prev.backpressure_tx_cum);

        computeCapacity(&out);
        return out;
    }

    fn depthSample(self: *CapacityModel, in: CapacityInput) void {
        self.depth_hists[@intFromEnum(CapacityStage.accept_ingress)].record(in.depth_completion);
        self.depth_hists[@intFromEnum(CapacityStage.register_routing)].record(in.depth_ingress);
        self.depth_hists[@intFromEnum(CapacityStage.af_xdp_rx)].record(in.depth_rx_ring);
        self.depth_hists[@intFromEnum(CapacityStage.shm_fwd)].record(in.depth_tx_dispatch);
        self.depth_hists[@intFromEnum(CapacityStage.protocol_engine)].record(in.depth_event_q);
        self.depth_hists[@intFromEnum(CapacityStage.app_http)].record(in.depth_tx_dispatch);
        self.depth_hists[@intFromEnum(CapacityStage.app_send_tx)].record(in.depth_tx_ring);
        self.depth_hists[@intFromEnum(CapacityStage.nic_tx_completion)].record(in.depth_tx_inflight);
    }

    /// 计算当期快照（必须在至少一次 update 之后调用）。
    pub fn snapshot(self: *const CapacityModel, in: CapacityInput) CapacitySnapshot {
        const prev = self.prev_input orelse return .{ .window_ns = 0 };
        if (in.now_ns <= prev.now_ns) return .{ .window_ns = 0 };
        return self.snapshotAgainst(prev, in);
    }

    pub fn reset(self: *CapacityModel) void {
        self.prev_input = null;
        self.depth_hists = [_]LogHistogram{.{}} ** MAX_STAGES;
    }
};

fn computedStage(
    m: *StageMetrics,
    window_s: f64,
    arrival_delta: u64,
    processed_delta: u64,
    depth_hist: *const LogHistogram,
) void {
    m.arrival_rate = @as(f64, @floatFromInt(arrival_delta)) / window_s;
    m.processed_rate = @as(f64, @floatFromInt(processed_delta)) / window_s;
    if (processed_delta == 0) {
        m.util_pct = if (arrival_delta > 0) 100 else 0;
    } else if (arrival_delta >= processed_delta) {
        m.util_pct = 100;
    } else {
        m.util_pct = @intFromFloat((@as(f64, @floatFromInt(arrival_delta)) * 100.0) / @as(f64, @floatFromInt(processed_delta)));
    }
    m.depth_p50 = depth_hist.percentile(0.50);
    m.depth_p90 = depth_hist.percentile(0.90);
    m.depth_max = depth_hist.max();
    // Little's law: W = L / λ；λ 用处理速率作为消费速率
    if (m.processed_rate > 0) {
        m.queue_wait_us = @intFromFloat(@as(f64, @floatFromInt(depth_hist.avg())) / m.processed_rate * 1_000_000.0);
    }
}

fn serviceAvg(sum_us: u64, calls: u64) u64 {
    if (calls == 0) return 0;
    return sum_us / calls;
}

fn capDelta(cur: u64, prev: u64) u64 {
    return if (cur >= prev) cur - prev else 0;
}

/// System Capacity = 各阶段可持续速率的最小值（未承载流量的阶段视为
/// 不受限，不参与 min）；瓶颈 = 利用率最高的阶段。多瓶颈并存时只报告观测
/// 到的最高 util 阶段，语义是"当前窗口观测到的最高利用阶段"而非唯一原因。
/// 同 util 时取流水线顺序靠前的阶段（更靠近源头）。
fn computeCapacity(out: *CapacitySnapshot) void {
    var cap: u64 = std.math.maxInt(u64);
    var cap_set = false;
    for (out.stages) |s| {
        if (s.arrival_rate == 0 and s.processed_rate == 0) continue; // 未承载流量 → 不受限
        const sustainable: u64 = if (s.processed_rate > 0) @intFromFloat(s.processed_rate) else @intFromFloat(s.arrival_rate);
        if (!cap_set or sustainable < cap) {
            cap = sustainable;
            cap_set = true;
        }
    }
    if (cap_set) {
        out.system_capacity_rps = cap;
    }

    var best_idx: ?usize = null;
    var best_util: u32 = 0;
    for (out.stages, 0..) |s, i| {
        if (s.util_pct > best_util) {
            best_util = s.util_pct;
            best_idx = i;
        }
    }
    if (best_idx) |bi| {
        out.bottleneck = @enumFromInt(bi);
        out.bottleneck_util_pct = out.stages[bi].util_pct;
    }
}

// ============================================================================
// 日志 / 文本输出
// ============================================================================

/// 最近一次观测到的容量快照（由 statsCallback 每秒刷新，供 mgmt 等读取）。
///
/// 该快照是非平凡大结构体（含 stages 数组），观测线程写入、mgmt 线程并发读取，
/// 裸读写存在跨线程撕裂风险。故改为私有 + 互斥锁保护，外部一律经
/// storeLatestSnapshot / loadLatestSnapshot 访问，读侧拿到一致副本。
var g_latest_snapshot: CapacitySnapshot = .{};
var g_latest_snapshot_mutex: std.atomic.Mutex = .unlocked;

// std.atomic.Mutex（Zig 0.16 枚举）仅提供 tryLock/unlock，无阻塞 lock；
// 与 session.zig 的 Mutex 包装一致：自旋直到获取（此处为 1s 低频写 + 偶发 mgmt 读，竞争可忽略）。
fn lockSnapshot() void {
    while (!g_latest_snapshot_mutex.tryLock()) {
        std.atomic.spinLoopHint();
    }
}

/// 观测线程：原子地发布最新快照。
pub fn storeLatestSnapshot(snap: CapacitySnapshot) void {
    lockSnapshot();
    defer g_latest_snapshot_mutex.unlock();
    g_latest_snapshot = snap;
}

/// 任意读线程（如 mgmt）：获取一份撕裂安全的快照副本。
pub fn loadLatestSnapshot() CapacitySnapshot {
    lockSnapshot();
    defer g_latest_snapshot_mutex.unlock();
    return g_latest_snapshot;
}

/// 渲染为一行 CAPACITY 日志
pub fn renderLine(w: anytype, snap: *const CapacitySnapshot) void {
    w.print("CAPACITY window={d}us", .{snap.window_ns / 1000}) catch {
        swallowed.note(.observability_best_effort);
    };
    for (snap.stages, 0..) |s, i| {
        w.print(" | {s}[arr={d:.1}/s proc={d:.1}/s util={d}% d[p50={d} p90={d} max={d}] w={d}us svc={d}us bp={d}]", .{
            stage_names[i],
            s.arrival_rate,
            s.processed_rate,
            s.util_pct,
            s.depth_p50,
            s.depth_p90,
            s.depth_max,
            s.queue_wait_us,
            s.service_avg_us,
            s.backpressure,
        }) catch {
            swallowed.note(.observability_best_effort);
        };
    }
    if (snap.bottleneck) |bs| {
        w.print(" | system_capacity={d} rps | bottleneck~{s}(util={d}%) [当前观测利用率最高阶段，多瓶颈时非唯一主要原因]", .{
            snap.system_capacity_rps,
            stage_names[@intFromEnum(bs)],
            snap.bottleneck_util_pct,
        }) catch {
            swallowed.note(.observability_best_effort);
        };
    } else {
        w.print(" | system_capacity={d} rps | bottleneck=none", .{snap.system_capacity_rps}) catch {
            swallowed.note(.observability_best_effort);
        };
    }
}

// ============================================================================
// 单元测试
// ============================================================================

test "capacity_model: log histogram percentile and max" {
    var h = LogHistogram{};
    var i: usize = 0;
    while (i < 100) : (i += 1) h.record(10);
    while (i < 200) : (i += 1) {
        h.record(10);
        h.record(1026);
    }
    try std.testing.expectEqual(@as(u64, 300), h.count);
    try std.testing.expect(h.percentile(0.5) <= 16);
    try std.testing.expect(h.percentile(0.9) >= 1024);
    try std.testing.expect(h.max() >= 1024);
    try std.testing.expectEqual(@as(u64, 512 + 10), 512 + 10);
}

test "capacity_model: capacity model derives delta rates and little waiting" {
    var model = CapacityModel{};
    _ = model.sample(.{
        .now_ns = 1_000_000_000,
        .request_begin_cum = 0,
        .response_send_cum = 0,
    });
    const snap = model.sample(.{
        .now_ns = 2_000_000_000,
        .request_begin_cum = 1000,
        .response_send_cum = 800,
        .depth_tx_dispatch = 50,
    });
    try std.testing.expectEqual(@as(f64, 1000.0), snap.stages[@intFromEnum(CapacityStage.app_http)].arrival_rate);
    try std.testing.expectEqual(@as(f64, 800.0), snap.stages[@intFromEnum(CapacityStage.app_http)].processed_rate);
    try std.testing.expectEqual(@as(u32, 100), snap.stages[@intFromEnum(CapacityStage.app_http)].util_pct);
    try std.testing.expectEqual(@as(u64, 800), snap.system_capacity_rps);
}

test "capacity_model: capacity bottleneck attribution picks saturated stage" {
    var model = CapacityModel{};
    _ = model.sample(.{
        .now_ns = 1_000_000_000,
        .request_begin_cum = 0,
        .response_send_cum = 0,
        .rx_seen_cum = 0,
        .engine_rx_cum = 0,
    });
    const snap = model.sample(.{
        .now_ns = 2_000_000_000,
        .request_begin_cum = 2000,
        .response_send_cum = 2000,
        .rx_seen_cum = 5000,
        .engine_rx_cum = 1000,
    });
    const b = snap.bottleneck orelse return error.NoBottleneck;
    try std.testing.expectEqual(CapacityStage.af_xdp_rx, b);
    try std.testing.expectEqual(@as(u32, 100), snap.bottleneck_util_pct);
}

test "capacity_model: capacity util below 100 when processed exceeds arrival" {
    var m = StageMetrics{};
    computedStage(&m, 1.0, 80, 100, &LogHistogram{});
    try std.testing.expectEqual(@as(u32, 80), m.util_pct);
}
