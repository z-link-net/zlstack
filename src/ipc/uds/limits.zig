//! UDS 状态层共享容量常量。
//!
//! 单独成文件供 state.zig 与拆分模块共同引用，避免 state 与子模块之间
//! 形成循环 import；state.zig 仍以 `pub const` 转发，外部调用点不变。

pub const MAX_SHARDS: usize = 16;
pub const UDS_WORKER_COUNT: usize = 4;
/// 支持的最大 App 数（与 config.max_apps_limit 同一真值）。
pub const MAX_APPS: usize = 16;
/// 每 shard 的连接槽容量（conn_apps / conn_*_eventfds / epoll 表）。
pub const MAX_CONNS_PER_SHARD: usize = 131072;
