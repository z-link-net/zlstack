//! 管理面 API 聚合导出：转发 mgmt_server 的快照与启动/停止入口。
const server = @import("mgmt_server.zig");

pub const SocketSnapshot = server.SocketSnapshot;
pub const start = server.start;
pub const stop = server.stop;
