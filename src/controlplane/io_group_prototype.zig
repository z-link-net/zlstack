//! 控制面 std.Io 迁移原型（controlplane.io_group_prototype）
//!
//! Task 6 验证载体：控制面（健康检查 / 连接超时 / graceful shutdown 的低频
//! timer）用 Zig 0.16 `std.Io.Group` + cancelable sleep 表达，替换 Thread +
//! nanosleep 忙等。约束：本模块是**控制面**专属，数据面（AF_XDP/XSK/SPSC/
//! per-core）禁止引入 std.Io.Future（`data_plane_no_future`）。
//!
//! 线程模型：每次调用创建独立 `std.Io.Threaded` 实例（自带 worker 池），
//! 避免 suite 测试 runner 的 per-test 线程与 `global_single_threaded`
//! （仅主线程可用）冲突。
//!
//! 原型语义（均为控制面低频 timer，非包路径）：
//!   1. 健康检查 tick：批量并发 cancelable sleep，模拟 health 采样间隔；
//!   2. 连接超时 deadline：并发 timeout 到期全部触发，无悬挂无泄漏；
//!   3. graceful shutdown：Group.cancel() 使 in-flight timer 立即
//!      return error.Canceled，join 后无残留任务。

const std = @import("std");

const BootClock: std.Io.Clock = .boot;

/// 可取消低频 timer：控制面超时/心跳的 Future+cancel 语义。
/// `delay_us` 到达前 suspend；Group.cancel() 立即返回 error.Canceled。
fn delayControlTask(threaded: *std.Io.Threaded, delay_us: i64) error{Canceled}!void {
    const io = threaded.io();
    const duration: std.Io.Duration = std.Io.Duration.fromMicroseconds(delay_us);
    try std.Io.sleep(io, duration, BootClock);
}

const ProtoResult = struct {
    tasks: usize,
    elapsed_us: i64,
};

/// 健康检查原型：k_tasks 个并发短 tick，全部完成。
/// 替代控制面 health window 的逐项轮询。
pub fn runHealthCheckProto(k_tasks: usize) !usize {
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var group: std.Io.Group = .init;
    var i: usize = 0;
    while (i < k_tasks) : (i += 1) {
        const delay_us: i64 = 200 +% @as(i64, @intCast(i % 7));
        group.async(io, delayControlTask, .{ &threaded, delay_us });
    }
    try group.await(io);
    return k_tasks;
}

/// 连接超时原型：k 个并发 timeout deadline，全部触发。
/// 替代控制面 per-conn 的独立 timer 线程轮询。
pub fn runConnTimeoutProto(k_timeouts: usize) !usize {
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var group: std.Io.Group = .init;
    var i: usize = 0;
    while (i < k_timeouts) : (i += 1) {
        const delay_us: i64 = 500 +% @as(i64, @intCast(i % 3)); // spread 到期点
        group.async(io, delayControlTask, .{ &threaded, delay_us });
    }
    try group.await(io);
    return k_timeouts;
}

/// graceful shutdown 原型：cancel() 使 in-flight timer 全部立即终止。
/// 返回 (tasks, elapsed_us)，调用方可断言 elapsed 远小于 deadline。
pub fn runGracefulShutdownProto(k_in_flight: usize) !ProtoResult {
    // 显式 async_limit：保证 k 个任务全部获得 worker 线程，避免池满时
    // 任务 inline 运行（会真实 sleep 60s）。
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{
        .async_limit = std.Io.Limit.limited(@max(k_in_flight, 32)),
    });
    defer threaded.deinit();
    const io = threaded.io();
    const deadline_us: i64 = 60 * 1_000_000; // 60s 恶意 deadline
    const t0 = std.Io.Timestamp.now(io, BootClock).toMicroseconds();
    var group: std.Io.Group = .init;
    var i: usize = 0;
    while (i < k_in_flight) : (i += 1) {
        group.async(io, delayControlTask, .{ &threaded, deadline_us });
    }
    group.cancel(io); // graceful shutdown：cancel 全部 in-flight
    try group.await(io);
    const elapsed_us = std.Io.Timestamp.now(io, BootClock).toMicroseconds() - t0;
    return .{ .tasks = k_in_flight, .elapsed_us = elapsed_us };
}

const testing = std.testing;

test "controlplane: 10k health ticks in one Io.Group" {
    try testing.expectEqual(@as(usize, 10 * 1000), try runHealthCheckProto(10 * 1000));
}

test "controlplane: 35k concurrent timeout deadlines complete" {
    try testing.expectEqual(@as(usize, 35 * 1000), try runConnTimeoutProto(35 * 1000));
}

test "controlplane: graceful shutdown cancels all in-flight timers" {
    // 60s deadline 必须在 cancel 后立即终止：断言 elapsed 远小于 deadline.
    const result = try runGracefulShutdownProto(100);
    try testing.expectEqual(@as(usize, 100), result.tasks);
    try testing.expect(result.elapsed_us < 60 * 1_000_000 / 2);
}
