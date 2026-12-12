//! 基于 QPS 估计的自适应分发启用监控器。
const std = @import("std");

// 自适应监控器
// 用于估算 QPS，根据负载动态决策是否启用分发层
pub const AdaptiveMonitor = struct {
    const Self = @This();
    const SAMPLE_COUNT = 10;

    // QPS 采样历史环形缓冲区
    qps_samples: [SAMPLE_COUNT]u32,
    sample_index: usize,

    // 上次采样时间和包数
    last_sample_time_ns: u64,
    last_packets_count: usize,

    // 当前是否启用分发
    dispatch_enabled: bool,

    // 滞后计数器，防止频繁切换
    hysteresis_count: u32,

    // 初始化自适应监控器
    pub fn init() Self {
        return .{
            .qps_samples = [_]u32{0} ** SAMPLE_COUNT,
            .sample_index = 0,
            .last_sample_time_ns = 0,
            .last_packets_count = 0,
            .dispatch_enabled = false,
            .hysteresis_count = 0,
        };
    }

    // 更新统计信息
    // packets: 当前总包数
    // now_ns: 当前时间（纳秒）
    pub fn update(self: *Self, packets: usize, now_ns: u64) void {
        if (self.last_sample_time_ns == 0) {
            self.last_sample_time_ns = now_ns;
            self.last_packets_count = packets;
            return;
        }

        const elapsed_ns = now_ns -| self.last_sample_time_ns;
        if (elapsed_ns < 10_000_000) return;

        // 计算 QPS
        const packet_delta = packets -| self.last_packets_count;
        const elapsed_s = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000_000.0;
        const qps = @as(u32, @intFromFloat(@as(f64, @floatFromInt(packet_delta)) / elapsed_s));

        // 记录采样
        self.qps_samples[self.sample_index % SAMPLE_COUNT] = qps;
        self.sample_index += 1;

        self.last_sample_time_ns = now_ns;
        self.last_packets_count = packets;
    }

    // 估算当前 QPS（使用移动平均）
    pub fn estimateQps(self: *Self) u32 {
        if (self.sample_index == 0) return 0;

        const count = @min(self.sample_index, SAMPLE_COUNT);
        var sum: u64 = 0;
        for (self.qps_samples[0..count]) |sample| {
            sum += sample;
        }
        return @intCast(sum / count);
    }

    // 判断是否应该启用分发层
    // low_threshold: 低负载阈值
    // high_threshold: 高负载阈值
    pub fn shouldEnableDispatch(self: *Self, low_threshold: u32, high_threshold: u32) bool {
        const qps = self.estimateQps();

        if (self.dispatch_enabled) {
            if (qps < low_threshold / 2) {
                self.hysteresis_count += 1;
                if (self.hysteresis_count >= 5) {
                    self.dispatch_enabled = false;
                    self.hysteresis_count = 0;
                }
            } else {
                self.hysteresis_count = 0;
            }
        } else {
            if (qps > high_threshold) {
                self.hysteresis_count += 1;
                if (self.hysteresis_count >= 3) {
                    self.dispatch_enabled = true;
                    self.hysteresis_count = 0;
                }
            } else {
                self.hysteresis_count = 0;
            }
        }

        return self.dispatch_enabled;
    }

    // 强制设置分发状态
    pub fn setDispatchEnabled(self: *Self, enabled: bool) void {
        self.dispatch_enabled = enabled;
        self.hysteresis_count = 0;
    }

    // 重置监控器到初始状态
    pub fn reset(self: *Self) void {
        self.qps_samples = [_]u32{0} ** SAMPLE_COUNT;
        self.sample_index = 0;
        self.last_sample_time_ns = 0;
        self.last_packets_count = 0;
        self.dispatch_enabled = false;
        self.hysteresis_count = 0;
    }
};

test {
    _ = AdaptiveMonitor.init();
}

test "adaptive_monitor: AdaptiveMonitor - initial state" {
    var monitor = AdaptiveMonitor.init();
    try std.testing.expectEqual(@as(u32, 0), monitor.estimateQps());
    try std.testing.expect(!monitor.dispatch_enabled);
}

test "adaptive_monitor: AdaptiveMonitor - qps estimation" {
    var monitor = AdaptiveMonitor.init();
    monitor.update(0, 1);

    // 模拟 100ms 内处理了 1000 个包
    monitor.update(1000, 100_000_000); // 100ms in ns

    // QPS 应该约为 10000
    const qps = monitor.estimateQps();
    try std.testing.expect(qps >= 9000 and qps <= 11000);
}

test "adaptive_monitor: AdaptiveMonitor - should enable dispatch based on threshold" {
    var monitor = AdaptiveMonitor.init();

    // 低负载
    monitor.update(100, 100_000_000); // QPS ~ 1000
    _ = monitor.shouldEnableDispatch(5000, 10000);
    try std.testing.expect(!monitor.dispatch_enabled);

    // 中负载
    monitor.update(2000, 200_000_000); // QPS ~ 10000
    // 需要连续 3 次才能启用
    _ = monitor.shouldEnableDispatch(5000, 10000);
    _ = monitor.shouldEnableDispatch(5000, 10000);
    _ = monitor.shouldEnableDispatch(5000, 10000);
    try std.testing.expect(monitor.dispatch_enabled);
}

test "adaptive_monitor: AdaptiveMonitor - hysteresis prevents oscillation" {
    var monitor = AdaptiveMonitor.init();
    monitor.update(0, 1);

    // 设置高负载
    monitor.update(2000, 100_000_000); // QPS ~ 20000
    // 启用分发
    _ = monitor.shouldEnableDispatch(5000, 10000);
    _ = monitor.shouldEnableDispatch(5000, 10000);
    _ = monitor.shouldEnableDispatch(5000, 10000);
    try std.testing.expect(monitor.dispatch_enabled);

    // 短暂下降不应立即切换
    monitor.update(800, 200_000_000); // QPS ~ 8000
    _ = monitor.shouldEnableDispatch(5000, 10000);
    // 仍然保持分发模式（滞后效应）
    try std.testing.expect(monitor.dispatch_enabled);
}

test "adaptive_monitor: AdaptiveMonitor - setDispatchEnabled forces state" {
    var monitor = AdaptiveMonitor.init();

    monitor.setDispatchEnabled(true);
    try std.testing.expect(monitor.dispatch_enabled);
    try std.testing.expectEqual(@as(u32, 0), monitor.hysteresis_count);

    monitor.setDispatchEnabled(false);
    try std.testing.expect(!monitor.dispatch_enabled);
}

test "adaptive_monitor: AdaptiveMonitor - reset clears all state" {
    var monitor = AdaptiveMonitor.init();

    monitor.update(1000, 100_000_000);
    monitor.dispatch_enabled = true;
    monitor.hysteresis_count = 5;

    monitor.reset();

    try std.testing.expectEqual(@as(u32, 0), monitor.estimateQps());
    try std.testing.expect(!monitor.dispatch_enabled);
    try std.testing.expectEqual(@as(u32, 0), monitor.hysteresis_count);
}
