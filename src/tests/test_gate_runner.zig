//! 测试门禁运行器模块
const std = @import("std");
const builtin = @import("builtin");
const testing = std.testing;

var log_err_count: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);

/// 门禁记录写入此描述符。测试可能用 `--gate-filter` 重新执行 `/proc/self/exe`
///（R04 accept 失败夹具就会这样做），因此嵌套
/// 运行器会继承父进程的 stdout。若没有标记，其 SET/RUN/RESULT
/// 行会被拼进父进程的契约流，验证器
/// 就会看到两条发现记录。因此嵌套运行器将其
/// 记录保留在 stderr，这类夹具已把 stderr 重定向到日志文件。
var gate_stream_fd: i32 = 1;

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;

pub const std_options: std.Options = .{
    .logFn = log,
};

/// 全量测试套件在长跑期间，后台线程（sampler / 控制面 Io.Group 等）的
/// std.log.err 会在测试运行器 exit(1) 时随 stderr 管道关闭而丢失，
/// 导致 log_err_count 计入但 `[LOG_ERR:...]` 行不可见、根因无法定位。
/// 此函数将每条 err 日志同时落盘到 /tmp/zlstack_test_gate_err.log
///（O_APPEND，进程退出后仍留存），把不可见的 err 计数变为可定位。
fn captureErrLine(comptime scope: @EnumLiteral(), comptime format: []const u8, args: anytype) void {
    var buf: [1024]u8 = undefined;
    const written = std.fmt.bufPrint(&buf, "[LOG_ERR:" ++ @tagName(scope) ++ "] (err): " ++ format ++ "\n", args) catch return;
    const linux = std.os.linux;
    const path = "/tmp/zlstack_test_gate_err.log\x00";
    const fd = linux.open(path, .{ .ACCMODE = .WRONLY, .APPEND = true, .CREAT = true }, 0o644);
    if (linux.errno(fd) != .SUCCESS) return;
    _ = linux.write(@intCast(fd), written.ptr, written.len);
    _ = linux.close(@intCast(fd));
}

fn log(
    comptime message_level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    if (message_level == .err) {
        _ = log_err_count.fetchAdd(1, .monotonic);
        captureErrLine(scope, format, args);
        std.debug.print("[LOG_ERR:" ++ @tagName(scope) ++ "] (" ++ @tagName(message_level) ++ "): " ++ format ++ "\n", args);
    } else if (@intFromEnum(message_level) <= @intFromEnum(testing.log_level)) {
        std.debug.print("[" ++ @tagName(scope) ++ "] (" ++ @tagName(message_level) ++ "): " ++ format ++ "\n", args);
    }
}

/// 结构化门禁记录是由
/// scripts/gate/validate_ci_test_summary.py 消费的契约。它们不得与测试
/// 日志共用 stderr：在 `> log 2>&1` 下两个流指向同一文件描述，
/// 并发的 `std.log` 刷新可能给记录加前缀（观察到
/// `tx_frames=TEST_GATE_RUN 409/666 ...`，runs=665 而 executed=666）。每条记录
/// 在 stdout 上做一次原始写入，使 CI 捕获的流只由本运行器
/// 写入，且记录行绝不会被其他写入者拆分。
fn gatePrint(comptime format: []const u8, args: anytype) void {
    var buf: [2048]u8 = undefined;
    const line = std.fmt.bufPrint(&buf, format ++ "\n", args) catch return;
    var written: usize = 0;
    while (written < line.len) {
        const rc = std.os.linux.write(gate_stream_fd, line.ptr + written, line.len - written);
        if (std.os.linux.errno(rc) == .INTR) continue;
        if (std.os.linux.errno(rc) != .SUCCESS) return;
        const n: usize = rc;
        if (n == 0) return;
        written += n;
    }
}

fn gateError(comptime format: []const u8, args: anytype) noreturn {
    gatePrint("TEST_GATE_ERROR " ++ format, args);
    std.process.exit(2);
}

const TestResult = struct {
    err: ?anyerror = null,
};

fn runTestOnLargeStack(func: *const fn () anyerror!void, result: *TestResult) void {
    func() catch |err| {
        result.err = err;
        return;
    };
}

pub fn main(init: std.process.Init.Minimal) void {
    @disableInstrumentation();

    if (std.c.getenv("ZLSTACK_TEST_GATE_NESTED") != null) {
        gate_stream_fd = 2;
    } else {
        // 测试 fork/exec 的每个子进程都会继承此标记，因此嵌套
        // 运行器无需每个夹具主动选择即可保持在 stdout 之外。
        _ = setenv("ZLSTACK_TEST_GATE_NESTED", "1", 1);
    }

    const args = init.args.toSlice(std.heap.page_allocator) catch |err| {
        gatePrint("TEST_GATE_ERROR unable to parse runner arguments: {t}", .{err});
        std.process.exit(2);
    };

    var filter: ?[]const u8 = null;
    for (args[1..]) |arg| {
        const prefix = "--gate-filter=";
        if (!std.mem.startsWith(u8, arg, prefix))
            gateError("unexpected runner argument: {s}", .{arg});
        if (filter != null)
            gateError("duplicate --gate-filter", .{});
        const value = arg[prefix.len..];
        if (value.len == 0)
            gateError("--gate-filter requires a non-empty value", .{});
        filter = value;
    }

    const test_functions = builtin.test_functions;
    var filter_hits: usize = 0;
    for (test_functions) |test_fn| {
        gatePrint("TEST_GATE_TEST {s}", .{test_fn.name});
        if (filter) |needle| {
            if (std.mem.indexOf(u8, test_fn.name, needle) != null)
                filter_hits += 1;
        }
    }
    gatePrint("TEST_GATE_SET total={d} filter={s} hits={d}", .{
        test_functions.len,
        filter orelse "<none>",
        filter_hits,
    });
    if (test_functions.len == 0) {
        gatePrint("TEST_GATE_ERROR no compiled tests", .{});
        std.process.exit(1);
    }
    if (filter != null and filter_hits == 0) {
        gatePrint("TEST_GATE_ERROR filter matched no compiled tests", .{});
        std.process.exit(1);
    }

    const strict_skips = if (std.c.getenv("ZLSTACK_STRICT_TEST_GATE")) |value| blk: {
        const text = std.mem.span(value);
        break :blk !(std.mem.eql(u8, text, "0") or std.ascii.eqlIgnoreCase(text, "false") or std.ascii.eqlIgnoreCase(text, "no"));
    } else true;

    var passed: usize = 0;
    var skipped: usize = 0;
    var failed: usize = 0;
    var leaks: usize = 0;
    var executed: usize = 0;

    // AppIoLane 保留有界的内联账本，但在容量拆分后
    //（LANE_CAPACITY/LEASE_TABLE_CAPACITY ...）栈驻留 lane 约 16 MiB，
    // 因此 64 MiB 足以为 lane + 每测试引擎状态提供余量。
    // 受限运行器可通过 ZLSTACK_TEST_STACK_MB 降低（或提高）它。
    var test_stack_size: usize = 64 * 1024 * 1024;
    if (std.c.getenv("ZLSTACK_TEST_STACK_MB")) |raw| {
        const mb = std.fmt.parseInt(usize, std.mem.span(raw), 10) catch 0;
        if (mb >= 8 and mb <= 1024) test_stack_size = mb * 1024 * 1024;
    }

    for (test_functions) |test_fn| {
        if (filter) |needle| {
            if (std.mem.indexOf(u8, test_fn.name, needle) == null) continue;
        }
        executed += 1;
        // 将分配器和 IO teardown 保持在显式块内。直接放在
        // 此循环中的 defer 只会在 main 返回时运行，使
        // 每个测试都保留其分配器支撑的状态直到门禁
        // 结束，并污染后续生命周期/所有权测试。
        {
            testing.allocator_instance = .{};
            testing.io_instance = .init(testing.allocator, .{
                .argv0 = .init(init.args),
                .environ = init.environ,
            });
            defer {
                testing.io_instance.deinit();
                if (testing.allocator_instance.deinit() == .leak)
                    leaks += 1;
            }
            testing.log_level = .warn;
            testing.environ = init.environ;

            gatePrint("TEST_GATE_RUN {d}/{d} {s}", .{ executed, if (filter) |_| filter_hits else test_functions.len, test_fn.name });
            // AppIoLane 有意在生产对象中保留大型内联有界账本。
            // 在专用的大栈上运行每个测试，
            // 使栈驻留 lane 演练其真实容量，而不是
            // 把门禁变成栈溢出崩溃。
            var result = TestResult{};
            var thread = std.Thread.spawn(.{ .stack_size = test_stack_size }, runTestOnLargeStack, .{ test_fn.func, &result }) catch |err| {
                gatePrint("TEST_GATE_FAIL {s}: unable to spawn test thread: {t}", .{ test_fn.name, err });
                failed += 1;
                continue;
            };
            thread.join();
            if (result.err == null) {
                passed += 1;
            } else switch (result.err.?) {
                error.SkipZigTest => skipped += 1,
                else => {
                    failed += 1;
                    gatePrint("TEST_GATE_FAIL {s}: {t}", .{ test_fn.name, result.err.? });
                },
            }
        }
    }

    const log_errors = log_err_count.load(.acquire);
    gatePrint("TEST_GATE_RESULT passed={d} skipped={d} failed={d} leaks={d} log_errors={d} strict_skips={s} executed={d}", .{
        passed,
        skipped,
        failed,
        leaks,
        log_errors,
        if (strict_skips) "true" else "false",
        executed,
    });
    if (failed != 0 or leaks != 0 or log_errors != 0 or (strict_skips and skipped != 0) or (filter != null and executed != filter_hits))
        std.process.exit(1);
}
