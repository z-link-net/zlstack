//! 用于性能测试的极简 submit/reap 基准 API。
// 性能基准 API 层
// 提供极简的 submit/reap 接口，用于性能测试和基准场景，
// 底层委托给 zig_api 的 wait 实现。

const zig_api = @import("zig_api.zig");

// 提交请求（当前为占位实现，返回 0）
pub fn zl_submit() usize {
    _ = zig_api.runtimeHandle();
    return 0;
}

// 等待并收割已完成事件，返回事件数
pub fn zl_reap(timeout_ms: i32) !usize {
    return zig_api.wait(timeout_ms);
}
