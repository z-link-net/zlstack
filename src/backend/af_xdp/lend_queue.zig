//! AF_XDP 借出队列模块
const std = @import("std");
const max_queues = @import("types.zig").MAX_QUEUES;

/// 共享内存队列索引从零开始；网卡队列范围则未必。
pub fn physical(base: u32, count: u32, index: u32) ?u32 {
    if (index >= count) return null;
    const queue = std.math.add(u32, base, index) catch return null;
    if (queue >= max_queues) return null;
    return queue;
}

pub fn logical(base: u32, count: u32, queue: u32) ?u32 {
    if (queue < base or queue >= max_queues) return null;
    const index = queue - base;
    return if (index < count) index else null;
}

test "lend queue: translate nonzero physical base without wrapping" {
    try std.testing.expectEqual(@as(?u32, 5), physical(5, 2, 0));
    try std.testing.expectEqual(@as(?u32, 6), physical(5, 2, 1));
    try std.testing.expectEqual(@as(?u32, 1), logical(5, 2, 6));
    try std.testing.expectEqual(@as(?u32, null), logical(5, 2, 4));
    try std.testing.expectEqual(@as(?u32, null), physical(63, 2, 1));
    try std.testing.expectEqual(@as(?u32, null), physical(std.math.maxInt(u32), 2, 1));
}
