//! UDS server 对外导出入口：转发启停与 SHM 流量转发接口。
const server = @import("uds/server.zig");
const shm_forward = @import("uds/shm_forward.zig");

pub const start = server.start;
pub const stop = server.stop;
pub const forwardShmTraffic = shm_forward.forwardShmTraffic;
pub const forwardShmTrafficBudgeted = shm_forward.forwardShmTrafficBudgeted;
