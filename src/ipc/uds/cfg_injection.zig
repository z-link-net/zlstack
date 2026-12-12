//! UDS 子系统的配置注入点。
//!
//! 数据面/控制面路径不再直接读取进程级 `config.global`：主进程在启动时
//! 通过 `install` 注入已加载的 `Config`，测试与嵌入场景可注入自有配置。
//! 未显式注入时回退到 `config.global`，保持既有单测行为不变。

const config = @import("../../config.zig");

var installed: ?*const config.Config = null;

/// 注入进程配置。指针生命周期必须覆盖所有 UDS 路径的使用期。
pub fn install(cfg: *const config.Config) void {
    installed = cfg;
}

/// 读取当前生效配置：优先注入值，否则回退到 `config.global`。
pub fn get() *const config.Config {
    return installed orelse &config.global;
}
