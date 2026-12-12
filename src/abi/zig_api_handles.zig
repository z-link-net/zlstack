//! zig_api_handles.zig — ABI 句柄分类与 AppRuntime 上下文解析
//
//! 从 zig_api.zig 拆出：只依赖 zabi / app_handle / app_context / uds_state，
//! 不依赖 zig_api.zig 内部状态，由 zig_api.zig re-export 以保持 ABI 表面不变。

const std = @import("std");
const zabi = @import("zlstack_abi");
const app_handle = @import("../runtime/app/app_handle.zig");
const uds_state = @import("../ipc/uds/state.zig");
const zig_api_socket = @import("zig_api_socket.zig");
const decodeShard = zig_api_socket.decodeShard;

pub const HandleClass = enum {
    active_app,
    legacy_app,
    stale_opaque,
    legacy_physical,
    invalid,
};

/// 在任何物理分片运算之前对公开句柄分类。不再
/// 能解析的不透明 token 即为过期，绝非遗留物理句柄。
pub fn classifyHandle(handle: u64) HandleClass {
    if (handle == zabi.Handle.INVALID) return .invalid;

    const manager = @import("../runtime/app/app_context.zig").getAppStackManager();
    if (app_handle.global().resolve(handle)) |binding| {
        if (binding.runtime.slot > std.math.maxInt(u16)) return .stale_opaque;
        return if (manager.getAppContextForRuntimeHandle(binding.runtime) != null)
            .active_app
        else
            .stale_opaque;
    }
    if (app_handle.global().wasIssued(handle)) return .stale_opaque;

    const shard = decodeShard(handle);
    if (shard >= @import("../runtime/app/app_context.zig").AppStackManager.RUNTIME_ID_BASE) {
        if (manager.getAppContextForRuntime(shard) != null) return .legacy_app;
        if ((handle & 0xFFFF_0000_0000_0000) == 0xFFFF_0000_0000_0000) return .legacy_app;
        return .invalid;
    }

    if (@import("../runtime/core/bootstrap.zig").getOrNull()) |rt| {
        if (shard < rt.shards.len) return .legacy_physical;
        return .invalid;
    }
    if (shard < uds_state.MAX_SHARDS) return .legacy_physical;
    return .invalid;
}

/// 通过带代次的注册表解析 AppRuntime 拥有的句柄。
/// `null` 表示调用方可使用已验证的遗留物理路径；过期或
/// 格式错误的不透明形态值以 BadFd fail-closed。非 null 结果
/// 持有一个 ingress 引用，调用方必须在返回前释放。
pub fn resolveAppContextForHandle(handle: u64) !?*@import("../runtime/app/app_context.zig").AppContext {
    const manager = @import("../runtime/app/app_context.zig").getAppStackManager();
    if (app_handle.global().resolve(handle)) |binding| {
        if (binding.runtime.slot > std.math.maxInt(u16)) return error.BadFd;
        return manager.getAppContextForRuntimeRetained(
            @intCast(binding.runtime.slot),
            binding.runtime.generation,
        ) orelse error.BadFd;
    }
    if (app_handle.global().wasIssued(handle)) return error.BadFd;

    const runtime_id = decodeShard(handle);
    if (runtime_id < @import("../runtime/app/app_context.zig").AppStackManager.RUNTIME_ID_BASE) return null;
    return manager.getAppContextForRuntimeIdRetained(runtime_id) orelse error.BadFd;
}

pub fn getAppContextForHandle(handle: u64) !?*@import("../runtime/app/app_context.zig").AppContext {
    return resolveAppContextForHandle(handle);
}
