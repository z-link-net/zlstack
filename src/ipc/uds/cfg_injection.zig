//! UDS 子系统配置注入（统一委托到进程级 `config_access`）。
//!
//! 保留既有导入路径；主进程通过 `install` 注入已加载配置，未注入时回退
//! `config.global`，保持单测/嵌入行为不变。
const config_access = @import("../../config_access.zig");

pub const install = config_access.install;
pub const get = config_access.get;
pub const getMut = config_access.getMut;
