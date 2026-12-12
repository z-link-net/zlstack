//! AF_XDP 流量控制采样器
//! 定期采样各环的占用率，动态调整流量控制参数以应对拥塞
const std = @import("std");
const af_xdp = @import("main.zig");
const zlink = @import("zlink");

// 反压触发累计（全局，供容量模型消费；10ms 采样路径上一次 fetchAdd）
pub var g_throttle_samples: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);

// 流量控制采样器结构体
// 定期采集各环的占用率，根据水位线进行限流
pub const FlowCtrlSampler = struct {
    inner: zlink.FlowCtrlState = .{},
    last_sample_ns: u64 = 0,
    sample_interval_ns: u64 = 10_000_000,
    rx_ring_capacity: u32 = 32768,
    fill_ring_capacity: u32 = 65536,
    cq_ring_capacity: u32 = 32768,
    shm_ratio: f32 = 0.0,

    pub fn setShmWatermarkRatio(sampler: *FlowCtrlSampler, ratio: f32) void {
        sampler.shm_ratio = ratio;
    }

    // 采集环占用率样本，更新流量控制缩放因子
    pub fn samplerSample(sampler: *FlowCtrlSampler, queue_id: u32, now_ns: u64) void {
        if (now_ns < sampler.last_sample_ns + sampler.sample_interval_ns) return;
        sampler.last_sample_ns = now_ns;

        const telemetry = af_xdp.debugQueueTelemetry(queue_id);

        const rx_ratio = occRatio(telemetry.rx_ring_occupancy, sampler.rx_ring_capacity);
        const fill_ratio = occRatio(telemetry.fill_ring_occupancy, sampler.fill_ring_capacity);
        const cq_ratio = occRatio(telemetry.completion_ring_occupancy, sampler.cq_ring_capacity);

        const water_level = @max(sampler.shm_ratio, @max(rx_ratio, @max(fill_ratio, cq_ratio)));
        const scale = throttle(water_level);
        sampler.inner.global_scale = scale;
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
