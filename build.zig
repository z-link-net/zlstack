//! ZLStack 构建脚本
//! 定义 zlstack 库、测试套件、基准测试和工具链的构建配置。
//! 支持 tap/af_xdp/dpdk 三种后端选择。

const std = @import("std");

// 将 DPDK 库链接到指定的 Module
fn linkDpdkToModule(mod: *std.Build.Module, b: *std.Build) void {
    mod.link_libc = true;
    mod.linkSystemLibrary("dpdk", .{});
    mod.addIncludePath(b.path("src/backend/dpdk"));
    mod.addCSourceFile(.{
        .file = b.path("src/backend/dpdk/dummy.c"),
        .flags = &.{"-msse4.2"},
    });
}

// 将 DPDK 库链接到可执行文件
fn linkDpdk(exe: *std.Build.Step.Compile, b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode) void {
    _ = target;
    _ = optimize;
    linkDpdkToModule(&exe.root_module, b);
}

/// 主构建入口
pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const backend = b.option([]const u8, "backend", "backend type (tap|af_xdp|dpdk)") orelse
        (b.option([]const u8, "driver", "unified driver engine (tap|af_xdp|dpdk)") orelse "tap");

    const batch_size: u32 = 512;
    const enable_stage_profiling = b.option(bool, "enable_stage_profiling", "enable stage-by-stage profiling inside driveEngine") orelse false;
    const ipc_tx_poll_fallback = b.option(bool, "ipc_tx_poll_fallback", "enable legacy IPC TX ring polling fallback") orelse false;
    const include_optional_benchmarks = b.option(bool, "include_optional_benchmarks", "build optional benchmark binaries") orelse
        (b.option(bool, "benchmarks", "alias for include_optional_benchmarks") orelse false);
    const free_batch_size = b.option(u32, "free_batch_size", "AF_XDP free ring batch size") orelse 128;
    const cq_burst_size = b.option(u32, "cq_burst_size", "AF_XDP completion ring burst size") orelse 64;
    const cq_batch_max = b.option(u32, "cq_batch_max", "AF_XDP completion ring max batch per poll") orelse 1024;
    const trace = b.option(bool, "trace", "enable event tracing infrastructure") orelse (optimize == .Debug);
    // 发布产物默认 strip：非 Debug 构建不再携带数百 MB DWARF。
    // Debug 保留符号；需要带符号的发布包可显式 -Dstrip=false。
    const strip = b.option(bool, "strip", "strip debug symbols from installed artifacts (default: non-Debug)") orelse (optimize != .Debug);
    const omit_frame_pointer = b.option(bool, "omit_frame_pointer", "omit frame pointer in release build") orelse (optimize != .Debug);
    const enable_rx_diag = b.option(bool, "enable_rx_diag", "enable detailed per-packet RX SPSC diagnostic atomic counters") orelse false;
    const options = b.addOptions();
    options.addOption([]const u8, "backend", backend);
    options.addOption([]const u8, "driver", backend);
    options.addOption(u32, "batch_size", batch_size);
    options.addOption(bool, "enable_stage_profiling", enable_stage_profiling);
    options.addOption(bool, "ipc_tx_poll_fallback", ipc_tx_poll_fallback);
    options.addOption(u32, "free_batch_size", free_batch_size);
    options.addOption(u32, "cq_burst_size", cq_burst_size);
    options.addOption(u32, "cq_batch_max", cq_batch_max);
    options.addOption(bool, "enable_trace", trace);
    options.addOption(bool, "enable_rx_diag", enable_rx_diag);

    const options_witness = b.addModule("build_options_witness", .{
        .root_source_file = b.path("src/build_options_witness.zig"),
        .target = target,
        .optimize = optimize,
    });
    options_witness.addOptions("build_options", options);

    const zlink_dep = b.dependency("zlink", .{
        .target = target,
        .optimize = optimize,
        .batch_size = batch_size,
    });

    // v1 ABI 共享类型层（统一 handle 编码/解码、错误码、事件、配置）
    const zabi_dep = b.dependency("zlstack_abi", .{
        .target = target,
        .optimize = optimize,
    });

    const toml_dep = b.dependency("toml", .{
        .target = target,
        .optimize = optimize,
    });
    const toml_mod = toml_dep.module("toml");

    const lib_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .omit_frame_pointer = omit_frame_pointer,
    });
    lib_mod.addOptions("build_options", options);
    lib_mod.addImport("zlink", zlink_dep.module("zlink"));
    lib_mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
    lib_mod.addImport("toml", toml_mod);

    const zlstack_mod = b.addModule("zlstack", .{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
        .omit_frame_pointer = omit_frame_pointer,
    });
    // zlink 作为 zlstack 的内部实现依赖保留在此。
    // Zig 单模块编译时所有子文件共享 import 命名空间，
    // 因此不能在构建层对 af_xdp.zig / worker.zig 隐藏 zlink。
    // 边界由 ABI 设计（ZcBuffer / anyopaque）和代码规范共同保证：
    // 应用层（zlwebserver/server.zig）不得出现 @import("zlink")。
    zlstack_mod.addImport("zlink", zlink_dep.module("zlink"));
    zlstack_mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
    zlstack_mod.addImport("toml", toml_mod);
    zlstack_mod.addOptions("build_options", options);

    const test_options = b.addOptions();
    test_options.addOption([]const u8, "backend", backend);
    test_options.addOption([]const u8, "driver", backend);
    test_options.addOption(u32, "batch_size", batch_size);
    test_options.addOption(bool, "enable_stage_profiling", enable_stage_profiling);
    test_options.addOption(bool, "ipc_tx_poll_fallback", ipc_tx_poll_fallback);
    test_options.addOption(u32, "free_batch_size", free_batch_size);
    test_options.addOption(u32, "cq_burst_size", cq_burst_size);
    test_options.addOption(u32, "cq_batch_max", cq_batch_max);
    test_options.addOption(bool, "enable_trace", trace);
    test_options.addOption(bool, "enable_rx_diag", true);

    const tests_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    tests_mod.addOptions("build_options", test_options);
    tests_mod.addImport("zlink", zlink_dep.module("zlink"));
    tests_mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
    tests_mod.addImport("toml", toml_mod);

    const is_dpdk = std.mem.eql(u8, backend, "dpdk");
    if (is_dpdk) {
        linkDpdkToModule(lib_mod, b);
        linkDpdkToModule(zlstack_mod, b);
        linkDpdkToModule(tests_mod, b);
    }

    const lib = b.addLibrary(.{
        .name = "zlstack",
        .linkage = .dynamic,
        .root_module = lib_mod,
    });
    lib.root_module.strip = strip;
    b.installArtifact(lib);

    const daemon_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    daemon_mod.addOptions("build_options", options);
    daemon_mod.addImport("zlink", zlink_dep.module("zlink"));
    daemon_mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
    daemon_mod.addImport("toml", toml_mod);
    if (is_dpdk) {
        linkDpdkToModule(daemon_mod, b);
    }

    // 守护进程 zlstackd 独立可执行程序编译配置
    const daemon_exe = b.addExecutable(.{
        .name = "zlstackd",
        .root_module = daemon_mod,
    });
    daemon_exe.root_module.strip = strip;
    b.installArtifact(daemon_exe);

    // DPDK 模式连通性验证可执行程序
    const check_mod = b.createModule(.{
        .root_source_file = b.path("src/dpdk_connectivity_check.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    check_mod.addOptions("build_options", options);
    check_mod.addImport("zlink", zlink_dep.module("zlink"));
    check_mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
    check_mod.addImport("toml", toml_mod);
    if (is_dpdk) {
        linkDpdkToModule(check_mod, b);
    }
    const check_exe = b.addExecutable(.{
        .name = "dpdk_connectivity_check",
        .root_module = check_mod,
    });
    check_exe.root_module.strip = strip;
    b.installArtifact(check_exe);

    var test_filters: []const []const u8 = &.{};
    var test_filter_storage: [1][]const u8 = undefined;
    if (b.args) |args| {
        var index: usize = 0;
        while (index < args.len) {
            if (std.mem.startsWith(u8, args[index], "--test-filter=")) {
                if (test_filters.len != 0)
                    @panic("only one --test-filter is allowed");
                const value = args[index]["--test-filter=".len..];
                if (value.len == 0)
                    @panic("--test-filter requires a non-empty value");
                test_filter_storage[0] = value;
                test_filters = &test_filter_storage;
                index += 1;
                continue;
            }
            if (!std.mem.eql(u8, args[index], "--test-filter"))
                @panic("unsupported test argument; expected --test-filter <value>");
            if (index + 1 >= args.len or args[index + 1].len == 0)
                @panic("--test-filter requires a non-empty value");
            if (test_filters.len != 0)
                @panic("only one --test-filter is allowed");
            test_filter_storage[0] = args[index + 1];
            test_filters = &test_filter_storage;
            index += 2;
        }
    }

    const all_tests = b.addTest(.{
        .root_module = tests_mod,
        .filters = test_filters,
        .test_runner = .{
            .path = b.path("src/tests/test_gate_runner.zig"),
            .mode = .simple,
        },
    });

    const run_all = b.addRunArtifact(all_tests);
    // 门禁必须是全新子进程产出的证据，绝不能使用缓存的运行结果。
    run_all.has_side_effects = true;
    run_all.setEnvironmentVariable("ZLSTACK_STRICT_TEST_GATE", "1");
    if (test_filters.len == 1)
        run_all.addArg(b.fmt("--gate-filter={s}", .{test_filters[0]}));

    const test_step = b.step("test", "Run tests");

    const style_check = b.addSystemCommand(&.{ "python3", "zlstack-abi/tools/workspace/check_style.py", "--workspace-root", ".", "--project", "zlstack" });
    style_check.setCwd(b.path(".."));
    test_step.dependOn(&style_check.step);
    test_step.dependOn(&run_all.step);

    const abi_exports_tests = b.addTest(.{
        .root_module = tests_mod,
        .filters = &.{"zlstack exports public zstack ABI symbols"},
        .test_runner = .{
            .path = b.path("src/tests/test_gate_runner.zig"),
            .mode = .simple,
        },
    });
    const run_abi_exports_tests = b.addRunArtifact(abi_exports_tests);
    run_abi_exports_tests.setEnvironmentVariable("ZLSTACK_BACKEND", "tap");
    run_abi_exports_tests.setEnvironmentVariable("ZLSTACK_ENABLE_AF_XDP", "0");
    const abi_exports_test_step = b.step("test-abi-exports", "Run C ABI symbol-provider test");
    abi_exports_test_step.dependOn(&run_abi_exports_tests.step);

    // 基准/探针二进制统一按声明式表构建，避免每个目标重复一段 module/exe/step 样板。
    // 差异（源路径、依赖导入、build_options、DPDK 链接、运行期环境变量）收敛到 spec 字段。
    if (include_optional_benchmarks) {
        const BenchSpec = struct {
            name: []const u8, // 产物二进制名
            step: []const u8, // build step 名
            desc: []const u8, // step 描述
            root: []const u8, // 源文件路径
            link_zlstack: bool = true,
            link_zlink: bool = true,
            link_toml: bool = false,
            link_abi: bool = false,
            needs_build_options: bool = false,
            link_dpdk: bool = false,
            env: []const []const u8 = &.{}, // 成对的 key,value
        };

        const tap_env = [_][]const u8{ "ZLSTACK_BACKEND", "tap", "ZLSTACK_ENABLE_AF_XDP", "0" };

        const bench_specs = [_]BenchSpec{
            .{
                .name = "native_flood",
                .step = "run-native-flood",
                .desc = "Run AF_XDP-only native flood benchmark",
                .root = "test/native_flood.zig",
            },
            .{
                .name = "af_xdp_owner_probe",
                .step = "run-af-xdp-owner-probe",
                .desc = "Run pure AF_XDP owner datapath probe",
                .root = "test/af_xdp_owner_probe.zig",
            },
            .{
                .name = "af_xdp_ingress_probe",
                .step = "run-af-xdp-ingress-probe",
                .desc = "Run AF_XDP real ingress probe",
                .root = "test/af_xdp_ingress_probe.zig",
            },
            .{
                .name = "joint_perf",
                .step = "run-joint-perf",
                .desc = "Run the joint performance benchmark",
                .root = "test/joint_perf.zig",
                .env = &.{ "ZLSTACK_ENABLE_AF_XDP", "0", "ZLSTACK_BACKEND", "tap", "ZLSTACK_OOO_MODE", "bitmap_segmented" },
            },
            .{
                .name = "pure_zlink_perf",
                .step = "run-pure-zlink-perf",
                .desc = "Run the pure zlink performance benchmark",
                .root = "test/pure_zlink_perf.zig",
                .link_zlstack = false,
            },
            .{
                .name = "udp_integration_only",
                .step = "run-udp-integration",
                .desc = "Run isolated UDP integration validation",
                .root = "src/udp_integration_only_main.zig",
                .link_zlstack = false,
                .link_toml = true,
                .link_abi = true,
                .needs_build_options = true,
                .link_dpdk = true,
                .env = &tap_env,
            },
            .{
                .name = "udp_joint_perf",
                .step = "run-udp-joint-perf",
                .desc = "Run UDP joint performance benchmark",
                .root = "src/udp_joint_perf_main.zig",
                .needs_build_options = true,
                .env = &tap_env,
            },
        };

        for (bench_specs) |spec| {
            const mod = b.createModule(.{
                .root_source_file = b.path(spec.root),
                .target = target,
                .optimize = optimize,
                .link_libc = true,
            });
            if (spec.link_dpdk and is_dpdk) linkDpdkToModule(mod, b);
            if (spec.link_zlstack) mod.addImport("zlstack", zlstack_mod);
            if (spec.link_zlink) mod.addImport("zlink", zlink_dep.module("zlink"));
            if (spec.link_toml) mod.addImport("toml", toml_mod);
            if (spec.link_abi) mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
            if (spec.needs_build_options) mod.addOptions("build_options", options);
            const exe = b.addExecutable(.{
                .name = spec.name,
                .root_module = mod,
            });
            b.installArtifact(exe);
            const run = b.addRunArtifact(exe);
            var i: usize = 0;
            while (i + 1 < spec.env.len) : (i += 2) {
                run.setEnvironmentVariable(spec.env[i], spec.env[i + 1]);
            }
            const bench_step = b.step(spec.step, spec.desc);
            bench_step.dependOn(&run.step);
        }
    }

    // 统计读取器（二进制可观测性）
    const stats_reader_mod = b.createModule(.{
        .root_source_file = b.path("src/observability/stats_reader.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    stats_reader_mod.addImport("zlstack_abi", zabi_dep.module("zlstack_abi"));
    // zlstat-bin 的模块根是 observability 目录，`../common` 会越出模块边界；
    // 以模块方式暴露 os_paths，保持单一真源且不扩大 root。
    const os_paths_mod = b.createModule(.{
        .root_source_file = b.path("src/common/os_paths.zig"),
        .target = target,
        .optimize = optimize,
    });
    stats_reader_mod.addImport("os_paths", os_paths_mod);
    const stats_reader_exe = b.addExecutable(.{
        .name = "zlstat-bin",
        .root_module = stats_reader_mod,
    });
    stats_reader_exe.root_module.strip = strip;
    b.installArtifact(stats_reader_exe);
}
