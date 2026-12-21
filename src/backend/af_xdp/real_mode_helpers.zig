//! AF_XDP 真实模式辅助函数
//! 提供 XSK 创建、绑定、BPF Map 注册和 Fill Ring 重发布等功能
const std = @import("std");
const config_access = @import("../../config_access.zig");
const util = @import("../../common/util.zig");
const bpf = @import("bpf.zig");
const cfg_helpers = @import("config_helpers.zig");
const types_mod = @import("types.zig");

const zero_wakeup_buf = [_]u8{0};

const SocketMode = enum(u8) { unbound, unknown, copy, zero_copy };
var socket_modes = [_]std.atomic.Value(SocketMode){.init(.unbound)} ** types_mod.MAX_QUEUES;

pub fn clearSocketMode(queue: u32) void {
    if (queue < socket_modes.len) socket_modes[queue].store(.unbound, .release);
}

pub fn socketModeForRange(first: u32, count: u32) []const u8 {
    if (count == 0 or first >= socket_modes.len or count > socket_modes.len - first) return "unavailable";
    var copy = false;
    var zero_copy = false;
    for (socket_modes[first .. first + count]) |*mode| {
        switch (mode.load(.acquire)) {
            .unbound => return "unavailable",
            .unknown => return "unknown",
            .copy => copy = true,
            .zero_copy => zero_copy = true,
        }
    }
    return if (copy and zero_copy) "mixed" else if (zero_copy) "zero_copy" else "copy";
}

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

pub fn retryCooldownNs() u64 {
    return @as(u64, config_access.get().af_xdp_init_retry_cooldown_ms) * std.time.ns_per_ms;
}

/// AF_XDP 失败原因落盘路径：配置 > 环境变量 > 内置默认。
threadlocal var fail_reason_path_buf: [256:0]u8 = undefined;

fn failReasonPath() [:0]const u8 {
    if (config_access.get().af_xdp_fail_reason_path) |configured| {
        if (configured.len > 0 and configured.len < fail_reason_path_buf.len) {
            @memcpy(fail_reason_path_buf[0..configured.len], configured);
            fail_reason_path_buf[configured.len] = 0;
            return fail_reason_path_buf[0..configured.len :0];
        }
    }
    if (std.c.getenv("ZLSTACK_XDP_FAIL_REASON_FILE")) |p| {
        const span = std.mem.span(p);
        if (span.len > 0) return span;
    }
    // allow-hardcoded: 失败原因默认落盘路径，可经配置/环境变量覆盖
    return "/tmp/af_xdp_fail_reason.txt";
}

pub fn writeReason(reason: []const u8) void {
    const fd = std.os.linux.open(failReasonPath(), .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, 0o666);
    if (std.os.linux.errno(fd) != .SUCCESS) return;
    const signed_fd: i32 = @intCast(fd);
    _ = std.os.linux.write(signed_fd, reason.ptr, reason.len);
    _ = std.os.linux.close(signed_fd);
}

pub fn openPlaceholderXsk(current_ctx: *?*types_mod.RealCtx, cached_pid: *std.atomic.Value(i32)) !bool {
    if (config_access.get().af_xdp_fake_xsk) {
        const rc = std.os.linux.socket(std.os.linux.AF.UNIX, std.os.linux.SOCK.DGRAM, 0);
        if (std.os.linux.errno(rc) != .SUCCESS) return error.BackendUnavailable;
        current_ctx.*.?.xsk_fd = @intCast(rc);
        if (cached_pid.load(.monotonic) == 0) cached_pid.store(std.os.linux.getpid(), .monotonic);
        current_ctx.*.?.init_pid = cached_pid.load(.monotonic);
        return false;
    }
    const rc = std.os.linux.socket(std.os.linux.AF.XDP, std.os.linux.SOCK.RAW, 0);
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.err("openPlaceholderXsk: AF_XDP socket creation failed errno={}", .{@intFromEnum(std.os.linux.errno(rc))});
        return error.BackendUnavailable;
    }
    current_ctx.*.?.xsk_fd = @intCast(rc);
    if (cached_pid.load(.monotonic) == 0) cached_pid.store(std.os.linux.getpid(), .monotonic);
    current_ctx.*.?.init_pid = cached_pid.load(.monotonic);
    return true;
}

// 在 bind 后重新发布 Fill Ring 的生产者索引并唤醒内核
pub fn republishFillRingAfterBind(current_ctx: *?*types_mod.RealCtx) void {
    const fill = current_ctx.*.?.fill_ring orelse return;
    const prod = fill.producer.*;
    @atomicStore(u32, fill.producer, prod, .release);
    _ = std.os.linux.sendto(current_ctx.*.?.xsk_fd.?, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
}

// 如果需要，将 XSK 注册到固定的 BPF XSKMAP 中
pub fn registerPinnedMapIfNeeded(current_ctx: *?*types_mod.RealCtx) !void {
    if (current_ctx.*.?.map_registered) return;
    const map_pin = config_access.get().af_xdp_xskmap_pin orelse return;
    if (!current_ctx.*.?.bind_ok) return;
    if (!util.pathExists(map_pin)) return;
    bpf.putXskIntoPinnedMap(current_ctx.*.?.xsk_fd.?, current_ctx.*.?.queue, map_pin, &current_ctx.*.?.map_registered) catch |err| switch (err) {
        error.BpfObjGetFailed => return,
        else => return err,
    };
}

// 尝试绑定 XSK 到指定接口和队列，支持 XDP 标志回退策略
pub fn tryBindXsk(current_ctx: *?*types_mod.RealCtx) !void {
    const fd = current_ctx.*.?.xsk_fd orelse return;
    current_ctx.*.?.bind_attempted = true;
    current_ctx.*.?.bind_calls +%= 1;
    const xdp_flags = cfg_helpers.parseXdpFlags();
    const target_queue = current_ctx.*.?.queue;

    var addr = std.os.linux.sockaddr.xdp{
        .family = std.os.linux.AF.XDP,
        .flags = xdp_flags,
        .ifindex = current_ctx.*.?.ifindex,
        .queue_id = target_queue,
        .shared_umem_fd = 0,
    };
    var rc = std.os.linux.bind(fd, @ptrCast(&addr), @sizeOf(std.os.linux.sockaddr.xdp));
    var final_flags = xdp_flags;

    if (rc != 0 and (std.os.linux.errno(rc) == .BUSY or std.os.linux.errno(rc) == .OPNOTSUPP) and (final_flags & types_mod.XDP_USE_NEED_WAKEUP) != 0) {
        addr.flags = xdp_flags & ~types_mod.XDP_USE_NEED_WAKEUP;
        rc = std.os.linux.bind(fd, @ptrCast(&addr), @sizeOf(std.os.linux.sockaddr.xdp));
        final_flags = addr.flags;
    }

    if (rc != 0 and (std.os.linux.errno(rc) == .BUSY or std.os.linux.errno(rc) == .OPNOTSUPP) and (final_flags & types_mod.XDP_COPY) == 0) {
        if (config_access.get().af_xdp_zc_policy == .require) {
            std.log.err("tryBindXsk: ZeroCopy bind failed (errno={}) on queue={}, but af_xdp_zc_policy=require. Refusing fallback to XDP_COPY (fail-closed).", .{
                @intFromEnum(std.os.linux.errno(rc)),
                target_queue,
            });
            writeReason("af_xdp_zc_policy=require but driver failed ZeroCopy bind");
            current_ctx.*.?.bind_ok = false;
            current_ctx.*.?.bind_last_fail_ns = monotonicNowNs();
            current_ctx.*.?.bind_failures +%= 1;
            return error.BackendUnavailable;
        }
        addr.flags = (final_flags & ~types_mod.XDP_ZEROCOPY) | types_mod.XDP_COPY;
        std.log.warn("tryBindXsk: retrying with XDP_COPY flag, queue={} (warning: non-zerocopy fallback)", .{target_queue});
        rc = std.os.linux.bind(fd, @ptrCast(&addr), @sizeOf(std.os.linux.sockaddr.xdp));
        final_flags = addr.flags;
    }

    current_ctx.*.?.bind_last_flags = final_flags;
    current_ctx.*.?.bind_last_errno = @intCast(@intFromEnum(std.os.linux.errno(rc)));

    if (rc == 0) {
        current_ctx.*.?.bind_ok = true;
        republishFillRingAfterBind(current_ctx);
        current_ctx.*.?.bind_ok = true;
        current_ctx.*.?.bind_attempted = false;
        current_ctx.*.?.map_registered = false;
        current_ctx.*.?.bind_last_fail_ns = 0;
        current_ctx.*.?.bind_failures = 0;
        current_ctx.*.?.bind_short_circuit = false;
        const linux = std.os.linux;
        var options: linux.xdp_options = .{ .flags = 0 };
        var options_len: linux.socklen_t = @sizeOf(linux.xdp_options);
        const options_rc = linux.getsockopt(fd, linux.SOL.XDP, linux.XDP.OPTIONS, @ptrCast(&options), &options_len);
        const mode: SocketMode = if (linux.errno(options_rc) != .SUCCESS or options_len != @sizeOf(linux.xdp_options))
            .unknown
        else if (options.flags & linux.XDP.OPTIONS_ZEROCOPY != 0)
            .zero_copy
        else
            .copy;
        if (target_queue < socket_modes.len) socket_modes[target_queue].store(mode, .release);
        std.log.warn("XDP_SOCKET_MODE|q={}|mode={s}", .{ target_queue, @tagName(mode) });
        if ((final_flags & types_mod.XDP_ZEROCOPY) != 0) {
            std.log.info("tryBindXsk: SUCCESS [XDP_ZEROCOPY: active] queue={} fd={} flags={}", .{ target_queue, fd, final_flags });
        } else if ((final_flags & types_mod.XDP_COPY) != 0) {
            std.log.warn("tryBindXsk: SUCCESS [XDP_COPY: active (warning: non-zerocopy fallback)] queue={} fd={} flags={}", .{ target_queue, fd, final_flags });
        } else {
            std.log.info("tryBindXsk: SUCCESS queue={} fd={} flags={}", .{ target_queue, fd, final_flags });
        }
        try registerPinnedMapIfNeeded(current_ctx);
        return;
    }

    current_ctx.*.?.bind_ok = false;
    current_ctx.*.?.bind_last_fail_ns = monotonicNowNs();
    current_ctx.*.?.bind_failures +%= 1;
    const errno_val = @intFromEnum(std.os.linux.errno(rc));
    std.log.err("tryBindXsk failed: ifindex={} queue={} flags={} errno={} (EBUSY=16 EOPNOTSUPP=95)", .{
        current_ctx.*.?.ifindex,
        target_queue,
        final_flags,
        errno_val,
    });
    return error.BackendUnavailable;
}

test "real_mode_helpers: socket mode aggregates verified queues and clears on close" {
    const first = types_mod.MAX_QUEUES - 2;
    defer {
        clearSocketMode(first);
        clearSocketMode(first + 1);
    }
    socket_modes[first].store(.zero_copy, .release);
    socket_modes[first + 1].store(.unknown, .release);
    try std.testing.expectEqualStrings("unknown", socketModeForRange(first, 2));
    socket_modes[first + 1].store(.copy, .release);
    try std.testing.expectEqualStrings("mixed", socketModeForRange(first, 2));
    socket_modes[first + 1].store(.zero_copy, .release);
    try std.testing.expectEqualStrings("zero_copy", socketModeForRange(first, 2));
    clearSocketMode(first);
    try std.testing.expectEqualStrings("unavailable", socketModeForRange(first, 2));
}
