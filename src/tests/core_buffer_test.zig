//! 缓冲池单元测试模块
//! 验证 BufferPool 的创建、分配、释放和所有权转移功能。

const std = @import("std");
const buffer = @import("../core/buffer.zig");
const pool_mod = @import("../memory/buffer_pool.zig");
const ownership = @import("../memory/ownership.zig");

// 验证缓冲池初始化大小正确
test "core_buffer: BufferPool init creates pool with correct size" {
    const pool = pool_mod.BufferPool.init(std.testing.allocator, 512);
    try std.testing.expectEqual(@as(usize, 512), pool.chunk_size);
}

test "core_buffer: BufferPool alloc returns buffer with correct size" {
    var pool = pool_mod.BufferPool.init(std.testing.allocator, 512);
    var buf = try pool.alloc();

    try std.testing.expectEqual(@as(usize, 512), buf.data.len);
    try std.testing.expect(buf.owner.owner == .user);

    pool.free(&buf);
}

test "core_buffer: BufferPool free returns buffer to pool" {
    var pool = pool_mod.BufferPool.init(std.testing.allocator, 512);

    var buf1 = try pool.alloc();
    pool.free(&buf1);

    var buf2 = try pool.alloc();
    try std.testing.expectEqual(@as(usize, 512), buf2.data.len);

    pool.free(&buf2);
}

test "core_buffer: Buffer ownership transitions correctly" {
    var st = ownership.OwnerState{};
    try std.testing.expect(st.owner == .user);

    st.borrow(.engine);
    try std.testing.expect(st.owner == .engine);

    st.release();
    try std.testing.expect(st.owner == .released);
}

test "core_buffer: Buffer data can be written and read" {
    var pool = pool_mod.BufferPool.init(std.testing.allocator, 1024);
    var buf = try pool.alloc();
    defer pool.free(&buf);

    const data = "hello world";
    @memcpy(buf.data[0..data.len], data);

    try std.testing.expectEqualSlices(u8, data, buf.data[0..data.len]);
}
