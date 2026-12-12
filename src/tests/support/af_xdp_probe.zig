//! AF_XDP 运行时探测辅助模块
//! 提供 AF_XDP 仿真/真实模式的初始化、环境变量配置、
//! ARP 缓存种子和运行状态验证功能。

const std = @import("std");
const runtime = @import("../../runtime/core/init.zig");
const zig_api = @import("../../abi/zig_api.zig");
const config_mod = @import("../../config.zig");
const util = @import("../../common/util.zig");
extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;

extern "c" fn geteuid() c_uint;
extern "c" fn fcntl(fd: c_int, command: c_int, argument: c_int) c_int;
extern "c" fn dup2(oldfd: c_int, newfd: c_int) c_int;
extern "c" fn close(fd: c_int) c_int;
extern "c" fn open(path: [*:0]const u8, flags: c_int, mode: c_uint) c_int;

pub const RunnerOutputGuard = struct {
    saved_stdout: c_int,

    pub fn restore(self: *RunnerOutputGuard) void {
        if (self.saved_stdout >= 0) {
            _ = dup2(self.saved_stdout, 1);
            _ = close(self.saved_stdout);
            self.saved_stdout = -1;
        }
    }
};

/// Zig 构建运行器使用 stdout 实现其 --listen 协议。AF_XDP 的
/// 预期不可用路径诊断不得破坏该协议。
pub fn silenceRunnerOutput() !RunnerOutputGuard {
    // 将保存的协议 fd 保持在运行时
    // socket 和 epoll 描述符在测试 setup/teardown 期间使用的低 fd 范围之外。
    const saved = fcntl(1, 0, 10000);
    if (saved < 0) return error.OutputGuardFailed;
    const null_fd = open("/dev/null", 1, 0);
    if (null_fd < 0) {
        _ = close(saved);
        return error.OutputGuardFailed;
    }
    if (dup2(null_fd, 1) < 0) {
        _ = close(null_fd);
        _ = close(saved);
        return error.OutputGuardFailed;
    }
    _ = close(null_fd);
    return .{ .saved_stdout = saved };
}

/// 启用真实模式环境变量配置
pub fn enableRealMode(iface: [*:0]const u8, queue: [*:0]const u8) void {
    _ = setenv("ZLSTACK_BACKEND", "af_xdp", 1);
    _ = setenv("ZLSTACK_ENABLE_AF_XDP", "1", 1);
    _ = unsetenv("ZLSTACK_AF_XDP_SIM");
    // 真实测试拥有其直接的 AF_XDP 初始化。在没有
    // 显式角色的情况下，后端会有意保持 IPC/客户端模式并
    // 报告不可用，这过去会把真实测试变成跳过。
    _ = setenv("ZLSTACK_DIRECT_MODE", "1", 1);
    _ = setenv("ZLSTACK_AF_XDP_IFACE", iface, 1);
    _ = setenv("ZLSTACK_AF_XDP_QUEUE", queue, 1);
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = false;
    config_mod.global.af_xdp_iface = std.mem.span(iface);
    config_mod.global.af_xdp_queue = std.fmt.parseUnsigned(u32, std.mem.span(queue), 10) catch 0;
    config_mod.global.af_xdp_xskmap_pin = "/sys/fs/bpf/zlstack/xsks_map";
    config_mod.global.af_xdp_portsmap_pin = "/sys/fs/bpf/zlstack/xdp_ports";
}

//禁用真实模式环境变量
pub fn disableRealMode() void {
    // 让外部提供的接口/队列值可供本进程中的下一个
    // 真实测试使用。每个测试仍会重置下方运行时；
    // 在此清除这些值会使只有第一个真实测试符合条件。
    _ = unsetenv("ZLSTACK_DIRECT_MODE");
    config_mod.global.enable_af_xdp = false;
}

/// 检查是否支持真实模式（需要 root 权限且指定了接口）
pub fn realModeSupported() bool {
    return geteuid() == 0 and std.c.getenv("ZLSTACK_AF_XDP_IFACE") != null;
}

/// 配置真实测试子进程，而不强制整个 TAP 套件使用
/// AF_XDP。专用变量只由真实模式测试消费；
/// 当未配置真实模式接口时，返回 false 以优雅跳过。
pub fn prepareRealMode() bool {
    const iface = std.c.getenv("ZLSTACK_AF_XDP_REAL_IFACE") orelse return false;
    const queue = std.c.getenv("ZLSTACK_AF_XDP_REAL_QUEUE") orelse "0";
    enableRealMode(iface, queue);
    return true;
}

pub fn requireRealMode() !void {
    if (!realModeSupported()) {
        std.log.err("AF_XDP real test requires root and ZLSTACK_AF_XDP_IFACE", .{});
        return error.RealModeUnavailable;
    }
}

/// 真实探测只需要一个接口；惰性 bind/poll 还需要已固定的 XSKMAP。
/// 避免测试把仅接口探测当作可用的数据平面。
pub fn realDataPlaneSupported() bool {
    if (!realModeSupported()) return false;
    const map_pin = config_mod.global.af_xdp_xskmap_pin orelse "/sys/fs/bpf/zlstack/xsks_map";
    return util.pathExists(map_pin);
}

pub fn requireRealDataPlane() !void {
    if (!realDataPlaneSupported()) {
        std.log.err("AF_XDP real data-plane test requires a live XSKMAP pin", .{});
        return error.RealDataPlaneUnavailable;
    }
}

pub fn requireRealProbe(info: zig_api.DebugAfXdpInfo) !void {
    if (!std.mem.eql(u8, info.stage_name, "real_ready")) {
        std.log.err("AF_XDP real probe did not reach real_ready: stage={s}", .{info.stage_name});
        return error.RealProbeUnavailable;
    }
}

/// 初始化真实模式运行时
pub fn initRealRuntime(iface: [*:0]const u8, queue: [*:0]const u8) !*zig_api.Runtime {
    enableRealMode(iface, queue);
    @import("app_probe.zig").enforceSingleWorkerSingleQueue();
    return zig_api.runtimeHandle();
}

//// 启用仿真模式环境变量
pub fn enableSimMode() void {
    _ = setenv("ZLSTACK_BACKEND", "af_xdp", 1);
    _ = setenv("ZLSTACK_ENABLE_AF_XDP", "1", 1);
    _ = setenv("ZLSTACK_AF_XDP_SIM", "1", 1);
    _ = unsetenv("ZLSTACK_DIRECT_MODE");
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;
}

// 禁用仿真模式环境变量
pub fn disableSimMode() void {
    _ = unsetenv("ZLSTACK_BACKEND");
    _ = unsetenv("ZLSTACK_ENABLE_AF_XDP");
    _ = unsetenv("ZLSTACK_AF_XDP_SIM");
    disableRealMode();
    config_mod.global.enable_af_xdp = false;
    config_mod.global.af_xdp_sim = false;
}

// 重置 AF_XDP 运行时（关闭所有资源）
pub fn resetAfXdpRuntime() void {
    runtime.shutdown();
}

/// 初始化仿真模式运行时并返回句柄
pub fn initSimRuntime() !*zig_api.Runtime {
    enableSimMode();
    @import("app_probe.zig").enforceSingleWorkerSingleQueue();
    return zig_api.runtimeHandle();
}

/// 为 AF_XDP 环回模式填充 ARP 缓存
pub fn seedLoopbackArp() !void {
    const rt = runtime.getOrInit();
    const engine = rt.primaryShard().engine orelse return error.NotSupported;
    engine.getArpCache().insert(0x0A000001, [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 }, 0);
    engine.getArpCache().insert(0x0A000002, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 }, 0);
}

// 验证 AF_XDP 后端在仿真模式下处于活跃状态
pub fn expectAfXdpActive(rt: *zig_api.Runtime) !zig_api.DebugAfXdpInfo {
    _ = rt;
    const info = zig_api.debugAfXdp() orelse return error.Unexpected;
    try std.testing.expectEqualStrings("sim_ready", info.stage_name);
    try std.testing.expect(!info.has_open_xsk);
    try std.testing.expectEqual(@as(bool, false), info.need_wakeup);
    try std.testing.expectEqual(@as(usize, 0), info.fill_level);
    try std.testing.expectEqual(@as(usize, 0), info.comp_level);
    return info;
}
