//! zlstack 缓冲池
//! 提供基础的内存分配和释放功能，每个 Buffer 附带所有权跟踪

const std = @import("std");
const ownership = @import("ownership.zig");

// 缓冲区结构（包含数据切片和所有者状态）
pub const Buffer = struct {
    data: []u8,
    owner: ownership.OwnerState = .{},
};

// 缓冲池（基于分配器的简单内存池）
pub const BufferPool = struct {
    allocator: std.mem.Allocator,
    chunk_size: usize,

    // 初始化缓冲池
    pub fn init(allocator: std.mem.Allocator, chunk_size: usize) BufferPool {
        return .{ .allocator = allocator, .chunk_size = chunk_size };
    }

    // 从缓冲池分配一个新缓冲区
    pub fn alloc(self: *BufferPool) !Buffer {
        return .{ .data = try self.allocator.alloc(u8, self.chunk_size) };
    }

    // 释放缓冲区（同时释放所有权）
    pub fn free(self: *BufferPool, b: *Buffer) void {
        self.allocator.free(b.data);
        b.owner.release();
        b.data = &[_]u8{};
    }
};
