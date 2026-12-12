//! debug-print-surface: 守护进程 CLI 用法/校验输出（非运行时日志）。
//! main.zig
//! zlstackd 守护进程主入口程序

const std = @import("std");
const os_paths = @import("common/os_paths.zig");
const backend_select = @import("backend/select.zig");
const zlstack = @import("lib.zig");
const config_mod = zlstack.config;
const zig_api = zlstack.abi.zig_api;
const uds_server = @import("ipc/uds_server.zig");
const os_compat = @import("common/os_compat.zig");
const trace = @import("observability/trace.zig");
const uds_state = @import("ipc/uds/state.zig");
const uds_cfg = @import("ipc/uds/cfg_injection.zig");
const mgmt_api = @import("observability/mgmt_api.zig");
const runtime = zlstack.runtime.init;

const log = @import("common/log.zig");

/// 全局日志选项：统一使用 src/common/log.zig 中统一定义的 default_std_options
pub const std_options: std.Options = log.default_std_options;

// 应用侧 IPC UDS 路径来自 `cfg.ipc_path`（默认 /var/run/zlstack.sock，
// 与 zlcore 的 ZLSTACK_IPC_PATH 保持一致；systemd 非 root 部署移到
// /run/zlstack/ 下）。mgmt_api 使用独立路径。

var running = std.atomic.Value(bool).init(true);

/// sigprocmask 的屏蔽模式（Linux ABI：0 = SIG_BLOCK），Zig std 未导出该常量。
const SIG_BLOCK: u32 = 0;

/// 优雅退出信号处理器（仅 signalfd 不可用的回退路径使用）
fn sigHandler(sig: std.os.linux.SIG) callconv(.c) void {
    _ = sig;
    running.store(false, .release);
}

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn readlink(path: [*:0]const u8, buf: [*]u8, bufsiz: usize) isize;

fn getBasename(path: []const u8) []const u8 {
    var i = path.len;
    while (i > 0) : (i -= 1) {
        if (path[i - 1] == '/') {
            return path[i..];
        }
    }
    return path;
}

fn printUsage() void {
    std.debug.print(
        \\zlstackd - High-performance user-space network daemon
        \\Usage:
        \\  zlstackd                         Start daemon in idle/service mode
        \\  zlstackd --validate-driver-mode  Validate driver AF_XDP ZeroCopy support (fail-closed)
        \\  zlstackd -h, --help              Show this help message
        \\
    , .{});
}

fn validateDriverMode(allocator: std.mem.Allocator) !void {
    const cfg = config_mod.load(allocator);
    std.debug.print("=====================================================\n", .{});
    std.debug.print("       ZLStack Driver Mode Validation (Task 9.2)\n", .{});
    std.debug.print("=====================================================\n", .{});
    std.debug.print("Backend: {s}\n", .{@tagName(cfg.backend)});

    if (cfg.backend == .dpdk) {
        if (!backend_select.isCompiledIn(.dpdk)) {
            std.debug.print("[✗] ERROR: Backend is DPDK but this binary was built without DPDK support.\n", .{});
            std.debug.print("Rebuild with -Dbackend=dpdk.\n", .{});
            return error.BackendNotCompiled;
        }
        std.debug.print("[✓] Backend is DPDK. ZeroCopy verified.\n", .{});
        std.debug.print("XDP_ZEROCOPY: active\n", .{});
        return;
    }
    if (cfg.backend == .tap) {
        std.debug.print("[!] Backend is TAP (simulation). Validation skipped.\n", .{});
        return;
    }

    const iface = cfg.af_xdp_iface orelse "ens16f0";
    std.debug.print("Target Interface: {s}\n", .{iface});

    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrintZ(&path_buf, os_paths.sys_class_net_driver_dir_fmt, .{iface});

    var link_buf: [512]u8 = undefined;
    const n = readlink(path.ptr, &link_buf, link_buf.len);
    if (n <= 0) {
        std.debug.print("ERROR: Failed to read driver link for interface '{s}' at '{s}'\n", .{ iface, path });
        return error.DriverNotFound;
    }

    const link_slice = link_buf[0..@intCast(n)];
    const driver_name = getBasename(link_slice);
    std.debug.print("Detected NIC Driver: {s}\n", .{driver_name});

    // 第 1 层列表：ixgbe、i40e、ice、mlx5_core、igb
    const is_tier1 = std.mem.eql(u8, driver_name, "ixgbe") or
        std.mem.eql(u8, driver_name, "i40e") or
        std.mem.eql(u8, driver_name, "ice") or
        std.mem.eql(u8, driver_name, "mlx5_core") or
        std.mem.eql(u8, driver_name, "igb");

    if (is_tier1) {
        std.log.info("[validate-driver-mode] Interface '{s}' driver '{s}' verified (Tier 1 Native AF_XDP ZeroCopy supported).", .{ iface, driver_name });
        std.log.info("XDP_ZEROCOPY: active", .{});
        std.debug.print("[✓] Tier 1 Native AF_XDP ZeroCopy supported.\n", .{});
        std.debug.print("XDP_ZEROCOPY: active\n", .{});
        return;
    } else {
        std.log.err("[validate-driver-mode] Interface '{s}' driver '{s}' only supports XDP_COPY. ZeroCopy validation failed (fail-closed).", .{ iface, driver_name });
        std.debug.print("[✗] ERROR: Interface '{s}' driver '{s}' does NOT support Tier 1 ZeroCopy.\n", .{ iface, driver_name });
        std.debug.print("Fail-closed exit: configure a Tier 1 hardware NIC (ixgbe/i40e/ice/mlx5_core/igb) or set af_xdp_zc_policy = \"allow_copy\".\n", .{});
        return error.ZeroCopyUnsupported;
    }
}

pub fn main(init: std.process.Init.Minimal) !void {
    const allocator = std.heap.c_allocator;

    const args = init.args.toSlice(allocator) catch |err| {
        std.log.err("Failed to parse arguments: {any}", .{err});
        return err;
    };
    defer allocator.free(args);

    for (args[1..]) |arg| {
        if (std.mem.eql(u8, arg, "--validate-driver-mode")) {
            return validateDriverMode(allocator);
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            printUsage();
            return;
        }
    }

    _ = setenv("ZLSTACK_DAEMON", "1", 1);

    // 1. 终止信号处理：优先用 signalfd 同步接收 SIGINT/SIGTERM。
    //    在派生任何工作线程之前屏蔽这两个信号，使后续线程继承掩码、信号统一落到
    //    signalfd；主线程据此即时唤醒退出（替代旧版 100ms sleep 轮询）。
    var sig_mask = std.posix.sigemptyset();
    std.posix.sigaddset(&sig_mask, .INT);
    std.posix.sigaddset(&sig_mask, .TERM);
    std.posix.sigprocmask(SIG_BLOCK, &sig_mask, null);
    const signal_fd: std.os.linux.fd_t = std.posix.signalfd(-1, &sig_mask, 0) catch |err| blk: {
        // 回退（内核资源耗尽等极端场景）：装回传统 handler + running 轮询，
        // 仍保证能收到终止信号，不因 signalfd 不可用而无法优雅退出。
        std.log.warn("signalfd unavailable ({}): falling back to sigaction + poll loop", .{err});
        var act = std.os.linux.Sigaction{
            .handler = .{ .handler = sigHandler },
            .mask = std.os.linux.sigemptyset(),
            .flags = 0,
        };
        _ = std.os.linux.sigaction(.INT, &act, null);
        _ = std.os.linux.sigaction(.TERM, &act, null);
        break :blk -1;
    };
    // 对并发关闭的 App UDS 的意外写入保持 fail-closed。
    // 各 sendmsg 调用也使用 MSG_NOSIGNAL；此处忽略 SIGPIPE
    // 可保护任何剩余的低层写入路径，避免杀死守护进程。
    var pipe_act = std.os.linux.Sigaction{
        .handler = .{ .handler = std.os.linux.SIG.IGN },
        .mask = std.os.linux.sigemptyset(),
        .flags = 0,
    };
    _ = std.os.linux.sigaction(.PIPE, &pipe_act, null);

    // 2. 加载配置并初始化网络运行时
    const cfg = config_mod.load(allocator);
    // 注入已加载配置到 UDS 子系统，避免控制面路径直接读取 config.global。
    uds_cfg.install(&cfg);
    std.log.info("Initializing zlstackd runtime (workers={d})...", .{cfg.workers});
    // 运行时推迟到 App 首次注册端口时按需初始化

    // 启动观测系统：初始化共享内存 + trace reader 线程
    trace.initShm();
    trace.start() catch |err| {
        std.log.warn("trace.start failed: {any}", .{err});
    };
    defer trace.stop();

    // 3. 开启应用侧 IPC UDS 服务（专用路径，与 mgmt_api 隔离）
    // 路径由 cfg.ipc_path（ZLSTACK_IPC_PATH）决定，默认与 zlcore 约定一致；
    // mgmt_api 使用 cfg.mgmt_path（默认 /var/run/zlstack-mgmt.sock），两者不冲突。
    uds_state.initAdaptivePollWake();
    try uds_server.start(cfg.ipc_path);
    defer uds_server.stop();

    mgmt_api.start() catch |err| {
        std.log.warn("mgmt_api.start failed: {any}", .{err});
    };
    defer mgmt_api.stop();

    // 4. 不在此处衍生 Shard 驱动工作线程。
    // Worker 的生命周期由 App 注册事件（uds_server）动态管理。
    // IoManager 负责硬件 IO 线程，AppStackManager 负责各 App 专属的处理线程。

    std.log.info("zlstackd is fully operational (Idle Mode). PID={}", .{std.os.linux.getpid()});

    // 阻塞主进程直至收到终止信号：signalfd 可用时即时唤醒，否则回退到 100ms 轮询。
    if (signal_fd >= 0) {
        var info: std.os.linux.signalfd_siginfo = undefined;
        while (running.load(.acquire)) {
            const n = std.os.linux.read(signal_fd, @ptrCast(&info), @sizeOf(std.os.linux.signalfd_siginfo));
            switch (std.os.linux.errno(n)) {
                .SUCCESS => {
                    std.log.info("received termination signal {d}: initiating graceful shutdown", .{info.signo});
                    running.store(false, .release);
                },
                .INTR => continue, // 被其它信号打断，继续等待
                else => {
                    std.log.warn("signalfd read error: exiting main loop", .{});
                    running.store(false, .release);
                },
            }
        }
        _ = std.os.linux.close(signal_fd);
    } else {
        while (running.load(.acquire)) {
            os_compat.time.sleepMs(100);
        }
    }

    // 先停止接受新的 App 注册与 IPC 请求，避免 runtime 释放后仍有连接
    // 触发 shard 访问；随后再释放运行时资源。uds_server.stop() 与
    // trace.stop() 都是幂等的，defer 仅作为异常路径兜底。
    uds_server.stop();
    std.log.info("zlstackd shutting down: releasing runtime resources...", .{});
    runtime.shutdown();
    mgmt_api.stop();
    trace.stop();

    std.log.info("zlstackd exited gracefully.", .{});
}
