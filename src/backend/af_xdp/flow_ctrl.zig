//! AF_XDP 流量控制采样器
//! 定期采样各环的占用率，动态调整流量控制参数以应对拥塞
const std = @import("std");
const config_access = @import("../../config_access.zig");
const config_mod = @import("../../config.zig");
const af_xdp = @import("main.zig");
const zlink = @import("zlink");

// 反压触发累计（全局，供容量模型消费；10ms 采样路径上一次 fetchAdd）
pub var g_throttle_samples: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);

// 流量控制采样器结构体
// 定期采集各环的占用率，根据水位线进行限流
pub const FlowCtrlSampler = struct {
    inner: zlink.FlowCtrlState = .{},
    last_sample_ns: u64 = 0,
    shm_ratio: f32 = 0.0,
    /// §12.83: 限流激活标记（等价 inner.global_scale != 1.0），仅在
    /// samplerSample 实际写 scale 时更新；worker 热条件直接读 bool，
    /// 省去每轮 f32 load + vucomiss 比较序列（dprof82 2.88% local）。
    throttle_active: bool = false,

    pub fn setShmWatermarkRatio(sampler: *FlowCtrlSampler, ratio: f32) void {
        sampler.shm_ratio = ratio;
    }

    // 采集环占用率样本，更新流量控制缩放因子。
    // 开关、采样间隔与环容量统一取自配置，避免与实际 AF_XDP 环大小脱节。
    pub fn samplerSample(sampler: *FlowCtrlSampler, queue_id: u32, now_ns: u64) void {
        const cfg = config_access.get();
        if (!config_mod.rtFlowCtrlEnabled()) {
            sampler.inner.global_scale = 1.0;
            sampler.throttle_active = false;
            return;
        }
        const interval_ns = @as(u64, config_mod.rtFlowCtrlSampleIntervalMs()) * std.time.ns_per_ms;
        if (now_ns < sampler.last_sample_ns + interval_ns) return;
        sampler.last_sample_ns = now_ns;

        const telemetry = af_xdp.debugQueueTelemetry(queue_id);

        const rx_ratio = occRatio(telemetry.rx_ring_occupancy, cfg.af_xdp_rx_entries);
        // §12.85: Fill Ring occupancy 是用户态空闲接收缓冲数量，健康基线为
        // fill_entries - rx_entries（HW RX 环从 fill ring 预取 rx_entries 项，
        // 实测 16384-8192=8192+3）。旧代码直接以 fill_occ/fill_entries 当压力，
        // 稳态即 >=0.5 → 永久误限流 scale=0.7（TCP rcv_wnd 70%）且
        // throttle_active 恒 true 使 samplerSample 每轮调用。改为按消耗量
        // 计算压力：baseline(满) 压力 0，fill ring 耗尽时趋近 1。
        const fill_usable: f32 = @floatFromInt(if (cfg.af_xdp_fill_entries > cfg.af_xdp_rx_entries)
            cfg.af_xdp_fill_entries - cfg.af_xdp_rx_entries
        else
            1);
        const fill_healthy = @min(@as(f32, 1.0), @as(f32, @floatFromInt(telemetry.fill_ring_occupancy)) / fill_usable);
        const fill_pressure = 1.0 - fill_healthy;
        const cq_ratio = occRatio(telemetry.completion_ring_occupancy, cfg.af_xdp_comp_entries);

        const water_level = @max(sampler.shm_ratio, @max(rx_ratio, @max(fill_pressure, cq_ratio)));
        const scale = throttle(water_level);
        sampler.inner.global_scale = scale;
        sampler.throttle_active = scale != 1.0;
        if (scale < 1.0) {
            _ = g_throttle_samples.fetchAdd(1, .monotonic);
        }
    }
};

fn occRatio(occ: u64, cap: u32) f32 {
    if (cap == 0) return 0;
    return @as(f32, @floatFromInt(occ)) / @as(f32, @floatFromInt(cap));
}

fn throttle(water_level: f32) f32 {
    if (water_level < 0.5) return 1.0;
    if (water_level < 0.7) return 0.7;
    if (water_level < 0.85) return 0.4;
    if (water_level < 0.95) return 0.15;
    return 0.0;
}

test "flow_ctrl: throttle returns 1.0 below 50%" {
    try std.testing.expectEqual(@as(f32, 1.0), throttle(0.0));
    try std.testing.expectEqual(@as(f32, 1.0), throttle(0.49));
}

test "flow_ctrl: throttle returns 0.7 at 50-70%" {
    try std.testing.expectEqual(@as(f32, 0.7), throttle(0.5));
    try std.testing.expectEqual(@as(f32, 0.7), throttle(0.69));
}

test "flow_ctrl: throttle returns 0.4 at 70-85%" {
    try std.testing.expectEqual(@as(f32, 0.4), throttle(0.7));
    try std.testing.expectEqual(@as(f32, 0.4), throttle(0.84));
}

test "flow_ctrl: throttle returns 0.15 at 85-95%" {
    try std.testing.expectEqual(@as(f32, 0.15), throttle(0.85));
    try std.testing.expectEqual(@as(f32, 0.15), throttle(0.94));
}

test "flow_ctrl: throttle returns 0.0 above 95%" {
    try std.testing.expectEqual(@as(f32, 0.0), throttle(0.95));
    try std.testing.expectEqual(@as(f32, 0.0), throttle(1.0));
}

test "flow_ctrl: FlowCtrlSampler updates watermark on SHM backpressure" {
    var sampler: FlowCtrlSampler = .{};
    sampler.setShmWatermarkRatio(0.96);
    try std.testing.expectEqual(@as(f32, 0.96), sampler.shm_ratio);
}
