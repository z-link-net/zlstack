// ============================================================================
//! 事件标志寄存器模块
//! CONTRACT 架构：事件标志寄存器
//
//! 功能说明：
//! - 提供事件标志的原子操作，用于连接唤醒/睡眠提示
//! - 仅用于唤醒提示，不触发实际数据处理
//! - 支持每连接 (ConnEventFlags)、全局 (GlobalEventFlags) 和
//! 每 Shard (ShardEventFlags) 三种粒度的标志寄存器
// ============================================================================

const std = @import("std");
const atomic = std.atomic;

// 事件标志位
pub const EventFlags = packed struct(u32) {
    rx_ready: bool, // 接收就绪（唤醒提示）
    tx_ready: bool, // 发送就绪（唤醒提示）
    accept_ready: bool, // 接受就绪（唤醒提示）
    has_error: bool, // 错误标志
    reserved: u28,

    pub fn init() EventFlags {
        return .{
            .rx_ready = false,
            .tx_ready = false,
            .accept_ready = false,
            .has_error = false,
            .reserved = 0,
        };
    }

    pub fn empty(self: EventFlags) bool {
        return @as(u32, @bitCast(self)) == 0;
    }

    pub fn any(self: EventFlags) bool {
        return !self.empty();
    }
};

// 事件标志寄存器（每连接）
pub const ConnEventFlags = struct {
    flags: atomic.Value(u32) = atomic.Value(u32).init(0),

    // 设置标志（原子或操作）
    pub fn set(self: *ConnEventFlags, new_flags: EventFlags) void {
        const old = self.flags.fetchOr(@as(u32, @bitCast(new_flags)), .release);
        _ = old;
    }

    // 清除标志（原子与操作）
    pub fn clear(self: *ConnEventFlags, clear_flags: EventFlags) void {
        const mask = ~@as(u32, @bitCast(clear_flags));
        _ = self.flags.fetchAnd(mask, .release);
    }

    // 读取当前标志
    pub fn get(self: *ConnEventFlags) EventFlags {
        const bits = self.flags.load(.acquire);
        return @as(EventFlags, @bitCast(bits));
    }

    // 测试并清除（原子操作）
    pub fn testAndClear(self: *ConnEventFlags) EventFlags {
        const bits = self.flags.exchange(0, .acq_rel);
        return @as(EventFlags, @bitCast(bits));
    }
};

// 全局事件标志（用于快速轮询）
pub const GlobalEventFlags = struct {
    flags: atomic.Value(u32) = atomic.Value(u32).init(0),

    // 全局设置事件标志（原子或操作）
    pub fn set(self: *GlobalEventFlags, new_flags: EventFlags) void {
        _ = self.flags.fetchOr(@as(u32, @bitCast(new_flags)), .release);
    }

    // 读取当前全局事件标志
    pub fn get(self: *GlobalEventFlags) EventFlags {
        const bits = self.flags.load(.acquire);
        return @as(EventFlags, @bitCast(bits));
    }

    // 清除所有全局事件标志
    pub fn clear(self: *GlobalEventFlags) void {
        self.flags.store(0, .release);
    }

    // 检查是否有待处理的全局事件
    pub fn hasWork(self: *GlobalEventFlags) bool {
        return self.get().any();
    }
};

// 每 shard 事件标志
pub const ShardEventFlags = struct {
    rx_events: atomic.Value(u32) = atomic.Value(u32).init(0),
    tx_events: atomic.Value(u32) = atomic.Value(u32).init(0),

    // 设置接收就绪标志
    pub fn setRxReady(self: *ShardEventFlags) void {
        _ = self.rx_events.fetchOr(1, .release);
    }

    // 设置发送就绪标志
    pub fn setTxReady(self: *ShardEventFlags) void {
        _ = self.tx_events.fetchOr(1, .release);
    }

    // 检查是否有接收任务待处理
    pub fn hasRxWork(self: *ShardEventFlags) bool {
        return self.rx_events.load(.acquire) != 0;
    }

    // 检查是否有发送任务待处理
    pub fn hasTxWork(self: *ShardEventFlags) bool {
        return self.tx_events.load(.acquire) != 0;
    }

    // 清除接收就绪标志
    pub fn clearRx(self: *ShardEventFlags) void {
        self.rx_events.store(0, .release);
    }

    // 清除发送就绪标志
    pub fn clearTx(self: *ShardEventFlags) void {
        self.tx_events.store(0, .release);
    }
};
