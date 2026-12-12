//! 运行时生命周期状态枚举
//! 定义 StackRuntime 在各个阶段的状态
pub const RuntimeState = enum(u8) {
    // 未初始化
    uninitialized,
    // 正在初始化
    initializing,
    // 就绪，正常运行
    ready,
    // 初始化失败
    failed,
    // 正在关闭
    shutting_down,
};
