//! EWMA 自适应批处理与派发预算调度。
const std = @import("std");

/// EWMA（指数加权移动平均）自适应批处理调度器
/// 针对高并发网络突发与空闲低延迟场景，动态调节处理批次与派发预算。
pub const AdaptiveBatchTuner = struct {
    smoothed_rate: f32 = 0.0,
    min_budget: usize = 64,
    max_budget: usize = 2048,
    alpha: f32 = 0.2,

    pub fn init(min_budget: usize, max_budget: usize, alpha: f32) AdaptiveBatchTuner {
        return .{
            .min_budget = min_budget,
            .max_budget = max_budget,
            .alpha = alpha,
            .smoothed_rate = @floatFromInt(min_budget),
        };
    }

    /// 根据本轮实际处理包数与当前队列/环深度计算下一轮自适应预算
    pub fn update(self: *AdaptiveBatchTuner, current_batch: usize, queue_depth: usize) usize {
        const arrival: f32 = @floatFromInt(current_batch);
        self.smoothed_rate = self.alpha * arrival + (1.0 - self.alpha) * self.smoothed_rate;

        // 环深度加速因子 + 平滑到达率加速因子
        const depth_boost: usize = queue_depth / 2;
        const rate_boost: usize = @intFromFloat(self.smoothed_rate * 1.5);
        const dynamic_budget = self.min_budget + depth_boost + rate_boost;

        return std.math.clamp(dynamic_budget, self.min_budget, self.max_budget);
    }

    /// 动态计算 TX Kick 阈值：轻载立即 kick 刷新，重载适当积攒以降低系统调用
    pub fn dynamicTxKick(self: *const AdaptiveBatchTuner) usize {
        if (self.smoothed_rate < 32.0) {
            return 4;
        } else if (self.smoothed_rate < 128.0) {
            return 16;
        } else {
            return 32;
        }
    }
};
