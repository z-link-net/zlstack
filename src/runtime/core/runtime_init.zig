//! 运行时初始化入口的委托导出。
const bootstrap = @import("bootstrap.zig");
const observability = @import("../observability/observability.zig");

pub const get = bootstrap.get;
pub const getOrNull = bootstrap.getOrNull;
pub const getOrInit = bootstrap.getOrInit;
pub const shutdown = bootstrap.shutdown;
pub const refreshDiag = bootstrap.refreshDiag;
