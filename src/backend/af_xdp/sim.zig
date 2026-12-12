//! AF_XDP 模拟模式状态定义
//! 在模拟模式下使用原子变量模拟内核环的行为
const std = @import("std");

pub var sim_need_wakeup: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
pub var sim_fill_level: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
pub var sim_comp_level: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
pub var sim_rx_dropped: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
pub var sim_tx_invalid: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);

// 重置所有模拟状态
pub fn resetSimState() void {
    sim_need_wakeup.store(false, .release);
    sim_fill_level.store(0, .release);
    sim_comp_level.store(0, .release);
    sim_rx_dropped.store(0, .release);
    sim_tx_invalid.store(0, .release);
}
