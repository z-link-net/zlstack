//! 运行时核心类型与子模块的统一导出入口。
const rt = @import("runtime.zig");
const rt_init = @import("runtime_init.zig");

pub const StackRuntime = rt.StackRuntime;
pub const DebugFrameSummary = rt.DebugFrameSummary;
pub const DebugConnInfo = rt.DebugConnInfo;
pub const DebugCompletionInfo = rt.DebugCompletionInfo;
pub const DebugListenerInfo = rt.DebugListenerInfo;
pub const DebugAfXdpInfo = rt.DebugAfXdpInfo;
pub const DebugRuntimeInfo = rt.DebugRuntimeInfo;
pub const DebugAppRuntimeInfo = rt.DebugAppRuntimeInfo;
pub const DebugAppRuntimeSnapshot = rt.DebugAppRuntimeSnapshot;
pub const DebugIoPlaneInfo = rt.DebugIoPlaneInfo;
pub const get = rt_init.get;
pub const getOrNull = rt_init.getOrNull;
pub const getOrInit = rt_init.getOrInit;
pub const shutdown = rt_init.shutdown;

pub const io_manager = @import("io_manager.zig");
pub const app_context = @import("../app/app_context.zig");
pub const app_runtime = @import("../app/app_runtime.zig");
