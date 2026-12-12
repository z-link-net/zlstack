//! zlstack: 统一物理大页内存池寻址管理规范 (P2)
//!
//! 将大页连续物理块（AF_XDP UMEM 或 DPDK mempool）划分为固定大小的 Chunk，
//! 通过 slot_id 实现 0 指针运算的快速寻址。

const std = @import("std");

pub const PacketMemPool = struct {
    base_ptr: [*]u8,
    total_slots: u32,
    chunk_size: u32,
    chunk_shift: u5, // 4096 字节为 12，2048 字节为 11

    pub fn init(base: [*]u8, total_slots: u32, chunk_size: u32) PacketMemPool {
        std.debug.assert(std.math.isPowerOfTwo(chunk_size));
        const shift: u5 = @intCast(std.math.log2(chunk_size));
        return .{
            .base_ptr = base,
            .total_slots = total_slots,
            .chunk_size = chunk_size,
            .chunk_shift = shift,
        };
    }

    /// 通过 slot_id 和偏移量获取内存切片（读写）
    pub inline fn slotToSlice(self: *const PacketMemPool, slot_id: u32, offset: u16, len: u16) []u8 {
        const addr = (@as(usize, slot_id) << self.chunk_shift) + offset;
        return self.base_ptr[addr .. addr + len];
    }

    /// 通过 slot_id 和偏移量获取内存切片（只读）
    pub inline fn slotToSliceConst(self: *const PacketMemPool, slot_id: u32, offset: u16, len: u16) []const u8 {
        const addr = (@as(usize, slot_id) << self.chunk_shift) + offset;
        return self.base_ptr[addr .. addr + len];
    }

    /// 反查任意内存指针对应的 slot_id
    pub inline fn sliceToSlot(self: *const PacketMemPool, ptr: [*]const u8) ?u32 {
        const base = @intFromPtr(self.base_ptr);
        const p = @intFromPtr(ptr);
        const total_bytes = @as(usize, self.total_slots) << self.chunk_shift;
        if (p < base or p >= base + total_bytes) return null;
        return @intCast((p - base) >> self.chunk_shift);
    }
};

test "PacketMemPool: slotToSlice and sliceToSlot roundtrip" {
    var buffer: [4096 * 4]u8 align(4096) = undefined;
    const pool = PacketMemPool.init(&buffer, 4, 4096);

    try std.testing.expectEqual(@as(u5, 12), pool.chunk_shift);

    const s0 = pool.slotToSlice(0, 0, 100);
    try std.testing.expectEqual(@as(usize, 100), s0.len);
    try std.testing.expectEqual(@as(?u32, 0), pool.sliceToSlot(s0.ptr));

    const s2 = pool.slotToSlice(2, 64, 512);
    try std.testing.expectEqual(@as(usize, 512), s2.len);
    try std.testing.expectEqual(@as(?u32, 2), pool.sliceToSlot(s2.ptr));

    var out_of_bounds: [16]u8 = undefined;
    try std.testing.expectEqual(@as(?u32, null), pool.sliceToSlot(&out_of_bounds));
}
