//! 进程级配置注入（数据面/控制面/ABI/可观测性共用）。
//!
//! 主进程在启动时通过 `install` 注入已加载的 `Config`；未显式注入时回退到
//! `config.global`，保持既有单测/嵌入行为。目标：除 init/main 边界外，
//! 各域不再直接 `@import("../runtime/core/bootstrap.zig")` 读取配置。
const config = @import("config.zig");

const State = struct {
    var installed: ?*const config.Config = null;
};

/// 注入进程配置；指针生命周期必须覆盖所有使用方。
pub fn install(cfg: *const config.Config) void {
    State.installed = cfg;
}

/// 读取当前生效配置。
pub fn get() *const config.Config {
    return State.installed orelse &config.global;
}

/// 读取可写配置（仅用于既有热更新/单测写入点）。
pub fn getMut() *config.Config {
    return @constCast(State.installed orelse &config.global);
}
