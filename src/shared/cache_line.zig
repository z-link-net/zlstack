//! CPU 缓存行大小常量（x86_64 / ARM64 通用）
pub const CACHE_LINE_SIZE = 64;

/// 编译时验证：确保结构体大小是缓存行对齐的
pub fn assertCacheLineAligned(comptime T: type) void {
    if (@sizeOf(T) % CACHE_LINE_SIZE != 0) {
        @compileError("Type " ++ @typeName(T) ++ " is not cache-line aligned (size=" ++
            @as([]const u8, @tagName(@sizeOf(T))) ++ ", expected multiple of " ++
            @as([]const u8, @tagName(CACHE_LINE_SIZE)) ++ ")");
    }
}

/// 编译时计算需要多少 padding 达到缓存行对齐
pub fn padToCacheLine(comptime current_size: usize) usize {
    const remainder = current_size % CACHE_LINE_SIZE;
    return if (remainder == 0) 0 else CACHE_LINE_SIZE - remainder;
}
