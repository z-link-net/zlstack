//! libzlstack 拥有的 C ABI 实现。
//!
//! 本层仅限 ABI 适配：运行时行为仍在
//! zig_api，而本模块保留公开的 zstack_* C 签名。

const zabi = @import("zlstack_abi");
const zig_api = @import("zig_api.zig");

const ErrorCode = zabi.error_mod.code_t;

fn mapError(err: anyerror) ErrorCode {
    if (err == error.InvalidCpu) return @intFromEnum(zabi.Error.INVALID);
    return @intFromEnum(zabi.Error.fromZigError(err));
}

pub export fn zstack_engine_create(config: ?*const zabi.Config) callconv(.c) ErrorCode {
    zig_api.engineCreate(config) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_engine_destroy() callconv(.c) void {
    zig_api.engineDestroy();
}

pub export fn zstack_is_initialized() callconv(.c) u8 {
    return if (zig_api.isInitialized()) 1 else 0;
}

pub export fn zstack_is_running() callconv(.c) u8 {
    return if (zig_api.isRunning()) 1 else 0;
}

pub export fn zstack_get_state() callconv(.c) u32 {
    return @intFromEnum(zig_api.getEngineState());
}

pub export fn zstack_signal_shutdown() callconv(.c) void {
    zig_api.signalShutdown();
}

pub export fn zstack_wait_for_shutdown(timeout_ms: c_int) callconv(.c) i32 {
    const signaled = zig_api.waitShutdown(timeout_ms) catch |err| {
        return -@as(i32, @intCast(mapError(err)));
    };
    return if (signaled) 0 else 1;
}

pub export fn zstack_on_shutdown(
    cb: ?zig_api.ShutdownCb,
    user_data: ?*anyopaque,
) callconv(.c) ErrorCode {
    zig_api.onShutdown(cb, user_data) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_poll_one(timeout_ms: c_int) callconv(.c) usize {
    return zig_api.pollOne(timeout_ms) catch 0;
}

pub export fn zstack_poll(timeout_ms: c_int) callconv(.c) ErrorCode {
    _ = zig_api.poll(timeout_ms) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_poll_on(worker_id: u16) callconv(.c) usize {
    return zig_api.pollOn(worker_id);
}

pub export fn zstack_poll_batch(max_iters: u32) callconv(.c) usize {
    return zig_api.pollBatch(max_iters);
}

pub export fn zstack_drive_once() callconv(.c) usize {
    return zig_api.driveOnceNonBlocking();
}

pub export fn zstack_drive_until_event(timeout_ms: c_int) callconv(.c) usize {
    return zig_api.driveUntilEvent(timeout_ms);
}

pub export fn zstack_buf_release(handle: *anyopaque) callconv(.c) ErrorCode {
    zig_api.bufRelease(handle);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_buf_release_batch(
    handles: [*]*anyopaque,
    count: usize,
) callconv(.c) ErrorCode {
    if (count == 0) return @intFromEnum(zabi.Error.SUCCESS);

    var optional_handles: [256]?*anyopaque = undefined;
    if (count > optional_handles.len) return @intFromEnum(zabi.Error.INVALID);
    for (0..count) |index| {
        optional_handles[index] = handles[index];
    }
    zig_api.bufReleaseBatch(optional_handles[0..count]);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_buf_pool_size() callconv(.c) u64 {
    return zig_api.bufPoolSize();
}

pub export fn zstack_buf_pool_available() callconv(.c) u64 {
    return zig_api.bufPoolAvailable();
}

pub export fn zstack_buf_capacity() callconv(.c) u32 {
    return zig_api.bufCapacity();
}

pub export fn zstack_set_log_level(level: u32) callconv(.c) ErrorCode {
    zig_api.setLogLevel(level) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_set_logger(
    cb: ?zig_api.LogCb,
    user_data: ?*anyopaque,
) callconv(.c) ErrorCode {
    zig_api.setLogger(cb, user_data) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_set_cpu_affinity(cpu_id: u32) callconv(.c) ErrorCode {
    zig_api.setCpuAffinity(cpu_id) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_set_numa_node(node_id: u32) callconv(.c) ErrorCode {
    zig_api.setNumaNode(node_id) catch |err| return mapError(err);
    return @intFromEnum(zabi.Error.SUCCESS);
}

pub export fn zstack_set_max_connections(max_conns: u32) callconv(.c) u32 {
    return zig_api.setMaxConnections(max_conns);
}

pub export fn zstack_set_close_timeout(timeout_ms: u32) callconv(.c) u32 {
    return zig_api.setCloseTimeout(timeout_ms);
}

pub export fn zstack_set_poll_timeout(timeout_ms: c_int) callconv(.c) u32 {
    return @intCast(zig_api.setPollTimeout(timeout_ms));
}
