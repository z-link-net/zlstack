//! AF_XDP 调试模块
//! 跟踪初始化阶段状态，提供各阶段名称和调试信息的查询接口
const std = @import("std");
const sim = @import("sim.zig");

// 初始化阶段枚举，用于跟踪 AF_XDP 后端的启动过程
pub const InitStage = enum(u8) {
    idle, // 空闲
    env_checked, // 环境检查完成
    sim_ready, // 模拟模式就绪
    real_probe_iface_checked, // 真实模式接口检查完成
    real_probe_queue_checked, // 真实模式队列检查完成
    umem_placeholder_ready, // UMEM 占位符就绪
    xsk_placeholder_ready, // XSK 占位符就绪
    real_ready, // 真实模式就绪
    unavailable, // 不可用
};

// 当前初始化阶段
pub var init_stage: std.atomic.Value(InitStage) = std.atomic.Value(InitStage).init(.idle);

// 获取当前阶段名称的字符串表示
pub fn debugStageName() []const u8 {
    return @tagName(init_stage.load(.acquire));
}

// 获取模拟模式下的接收丢包数
pub fn debugRxDropped() usize {
    return sim.sim_rx_dropped.load(.acquire);
}

// 获取发送无效包数（模拟或真实模式）
pub fn debugTxInvalid() usize {
    if (init_stage.load(.acquire) == .sim_ready) {
        return sim.sim_tx_invalid.load(.acquire);
    }
    // 真实模式下，我们从pipeline_counters获取tx_invalid计数
    return @intCast(@import("../../observability/pipeline_counters.zig").g_pipeline.tx_invalid.load(.acquire));
}

// 检查模拟模式下是否需要唤醒
pub fn debugNeedWakeupSim() bool {
    return sim.sim_need_wakeup.load(.acquire);
}

// 获取模拟模式下的填充环层级
pub fn debugFillLevelSim() usize {
    return sim.sim_fill_level.load(.acquire);
}

// 获取模拟模式下的完成环层级
pub fn debugCompLevelSim() usize {
    return sim.sim_comp_level.load(.acquire);
}
