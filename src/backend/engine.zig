//! zlstack: 编译期单态化网卡硬件队列引擎规范 (P2)
//!
//! 通过 Zig comptime 消除一切间接函数调用 (call [rax])，
//! 使驱动方法在编译期被彻底内联进 Worker 核心事件循环。

const std = @import("std");
const zabi = @import("zlstack_abi");
pub const PacketDesc = zabi.backend_desc.PacketDesc;
pub const PacketFlags = zabi.backend_desc.PacketFlags;

/// 泛型单态化驱动引擎容器
pub fn NicQueueEngine(comptime DriverImpl: type) type {
    return struct {
        const Self = @This();

        driver: DriverImpl,
        queue_id: u16,
        numa_node: u16,

        pub inline fn init(driver_instance: DriverImpl, queue_id: u16, numa_node: u16) Self {
            return .{
                .driver = driver_instance,
                .queue_id = queue_id,
                .numa_node = numa_node,
            };
        }

        /// 批量零拷贝接收数据包槽位
        pub inline fn rxBurst(self: *Self, out_descs: []PacketDesc) usize {
            return self.driver.rxBurst(out_descs);
        }

        /// 批量提交待发送数据包槽位
        pub inline fn txBurst(self: *Self, in_descs: []const PacketDesc) usize {
            return self.driver.txBurst(in_descs);
        }

        /// 向底层网卡硬件补充空闲槽位供网卡 DMA 填充
        pub inline fn refillSlots(self: *Self, slots: []const u32) usize {
            return self.driver.refillSlots(slots);
        }

        /// 回收已发送完成的槽位回空闲池
        pub inline fn reapTxCompletions(self: *Self, out_slots: []u32) usize {
            return self.driver.reapTxCompletions(out_slots);
        }

        /// 刷新发送并触发必要的硬件/系统调用通知（如 AF_XDP need_wakeup sendto）
        pub inline fn flushTx(self: *Self) void {
            self.driver.flushTx();
        }

        /// 获取指定物理槽位对应的大页内存绝对切片（读写）
        pub inline fn getSlice(self: *const Self, slot_id: u32, offset: u16, len: u16) []u8 {
            return self.driver.getSlice(slot_id, offset, len);
        }

        /// 获取指定物理槽位对应的大页内存绝对切片（只读）
        pub inline fn getSliceConst(self: *const Self, slot_id: u32, offset: u16, len: u16) []const u8 {
            return self.driver.getSlice(slot_id, offset, len);
        }
    };
}
