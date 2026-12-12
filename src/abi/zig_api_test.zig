//! zig_api_test.zig — zlstack ABI 测试模式注入接口
//
//! Task 7.2: 从 zig_api.zig 拆出的测试帧注入/读取函数。
//! 仅在测试模式下使用，是 runtime 的薄包装。
//! 由 zig_api.zig re-export 以保持 ABI 表面不变。

const runtime = @import("../runtime/core/init.zig");

/// 注入单个测试帧（仅测试模式使用）
pub fn injectTestRx(frame: []const u8) !void {
    try runtime.getOrInit().injectTestRx(frame);
}

/// 批量注入测试帧（仅测试模式使用）
pub fn injectBatchTestRx(frames: [][]const u8) !void {
    try runtime.getOrInit().injectBatchTestRx(frames);
}

/// 读取测试模式下的发送数据
pub fn readTestTx(out: []u8) !usize {
    return runtime.getOrInit().readTestTx(out);
}
