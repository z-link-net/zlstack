//! 控制面 std.Io.Group 生产化管理器（controlplane.control_plane_io_group）
//!
//! 2026-09-09: 将 [io_group_prototype.zig] 验证过的
//! `std.Io.Threaded + std.Io.Group + cancelable Future` 模式生产化，
//! 供控制面后台的定期任务（健康检查 tick、连接超时 deadline、Stale 会话
//! 检测、graceful shutdown 的低频 timer）使用，取代 nanosleep 忙等线程。
//!
//! 约束（`data_plane_no_future`）：本模块只承载控制面低频任务；
//! 数据面（AF_XDP/XSK/SPSC/per-core）禁止引入 std.Io.Future。
//!
//! 生命周期设计（关键）：与原型一致，每次 `init` 创建独立 `std.Io.Threaded`
//! （自带 worker 池），`deinit` 时 cancel 全部任务并回收资源。绝不能在
//! test 套件进程内复用进程级单例——同一进程反复 start/stop 会累积 worker。
//! 调用方（控制面后台线程）负责持有实例并在 shutdown 路径调用 deinit。

const std = @import("std");
const swallowed = @import("../common/swallowed.zig");

const BootClock: std.Io.Clock = .boot;

/// 定期任务实例（由 init+spawnPeriodic 分配，deinit 回收）。
const PeriodicTask = struct {
    threaded: *std.Io.Threaded,
    interval_us: i64,
    ctx: *anyopaque,
    callback: *const fn (*anyopaque) void,

    /// 控制面低频 timer Future：每次 sleep(interval) 后执行 callback，
    /// cancel() 使 in-flight sleep 返回 error.Canceled → 任务终止。
    /// 采用原型（io_group_prototype）验证过的写法：在任务内部调用
    /// threaded.io()（而非捕获 io 副本），避免副本状态与 worker 池失配。
    fn driver(self: *PeriodicTask) error{Canceled}!void {
        const io = self.threaded.io();
        while (true) {
            try std.Io.sleep(io, std.Io.Duration.fromMicroseconds(self.interval_us), BootClock);
            self.callback(self.ctx);
        }
    }
};

/// D1: 一次性可取消任务（spawnJob）。
/// 错误经 std.log.err 直接上报——控制面低频路径，Io 池线程上做日志可接受，
/// 无需"谁 await 错误"的消费者。任务结构随 daemon 生命周期常驻（与
/// PeriodicTask 一致），适合低频调用；高频一次性任务请改用自有回收机制。
/// 取消语义：若 `run` 内部不含取消点，group.cancel 无法中断运行中的任务，
/// deinit 的 await 会等其自然结束（teardown 类任务应有界）。
const OneShotJob = struct {
    group: *ControlPlaneIoGroup,
    ctx: *anyopaque,
    run: *const fn (*anyopaque) anyerror!void,

    fn driver(self: *OneShotJob) error{Canceled}!void {
        _ = self.group;
        self.run(self.ctx) catch |err| {
            std.log.err("controlplane one-shot job failed: {s}", .{@errorName(err)});
        };
    }
};

/// D2: 事件驱动的条件性任务（spawnConditionalTick）。
/// 生产者（任意线程，含 UDS worker）调 `tick.signal()` 经 Io.Semaphore.post
/// 唤醒消费者；post 走 Io.Mutex(futex)，跨线程安全。消费者 sem.wait 可被
/// group.cancel 取消（返回 error.Canceled）。1 次 signal = 1 次 callback，
/// 不合并突发——调用方应保证 callback 幂等。
/// 无宽限兜底：Semaphore.post 可靠不丢，若担心生产者"置标志忘 post"的 bug，
/// 调用方可额外 spawnPeriodic 一个低频 sweep 检查标志位作为安全网。
const ConditionalTick = struct {
    group: *ControlPlaneIoGroup,
    sem: std.Io.Semaphore = .{},
    ctx: *anyopaque,
    cb: *const fn (*anyopaque) void,

    /// 生产者：任意线程可调（含非 Io 的 std.Thread，如 UDS worker）。
    pub fn signal(self: *ConditionalTick) void {
        self.sem.post(self.group.threaded.io());
    }

    fn driver(self: *ConditionalTick) error{Canceled}!void {
        const io = self.group.threaded.io();
        while (true) {
            try self.sem.wait(io);
            self.cb(self.ctx);
        }
    }
};

/// D3: 一次性延迟任务（spawnAfter）。
/// sleep(delay) 后执行一次 callback，可被 group.cancel 在 sleep 期间取消。
/// 与 OneShotJob 同样随 daemon 生命周期常驻，适合低频延迟触发。
const DelayedCall = struct {
    group: *ControlPlaneIoGroup,
    delay_us: i64,
    ctx: *anyopaque,
    cb: *const fn (*anyopaque) void,

    fn driver(self: *DelayedCall) error{Canceled}!void {
        const io = self.group.threaded.io();
        try std.Io.sleep(io, std.Io.Duration.fromMicroseconds(self.delay_us), BootClock);
        self.cb(self.ctx);
    }
};

/// 控制面 Io 组：控制面后台定期任务的协程调度容器。
pub const ControlPlaneIoGroup = struct {
    threaded: std.Io.Threaded,
    group: std.Io.Group = .init,

    /// 创建控制面 Io 组。async_limit 必须覆盖全部并发定期任务：std.Io.Threaded
    /// 在池满时会把新 async **inline 运行在调用线程**（无限循环会阻塞调用方）。
    /// Threaded 的工作线程是惰性创建的（按需 spawn/detach），因此较高的
    /// async_limit 不会预占线程；daemon 只注册 2 个低频任务 → 仅 2 个线程。
    pub fn init(allocator: std.mem.Allocator) ControlPlaneIoGroup {
        const threaded = std.Io.Threaded.init(allocator, .{
            .async_limit = std.Io.Limit.limited(CONTROL_PLANE_WORKERS),
        });
        return .{ .threaded = threaded };
    }

    /// 注册控制面定期任务：每 `interval_us` 微秒执行一次 `ctx/callback`。
    pub fn spawnPeriodic(
        self: *ControlPlaneIoGroup,
        interval_us: i64,
        ctx: *anyopaque,
        callback: *const fn (*anyopaque) void,
    ) !void {
        const task = std.heap.page_allocator.create(PeriodicTask) catch return error.OutOfMemory;
        task.* = .{
            .threaded = &self.threaded,
            .interval_us = interval_us,
            .ctx = ctx,
            .callback = callback,
        };
        // async_limit 为 2：定期任务 ≤ pool 容量。任务无限循环，靠
        // group.cancel() 终止（Canceled 传播使 while(true) 退出）。
        self.group.async(self.threaded.io(), PeriodicTask.driver, .{task});
    }

    /// D1: 注册一次性可取消任务。错误经 std.log.err 上报。
    pub fn spawnJob(
        self: *ControlPlaneIoGroup,
        ctx: *anyopaque,
        run: *const fn (*anyopaque) anyerror!void,
    ) !void {
        const job = std.heap.page_allocator.create(OneShotJob) catch return error.OutOfMemory;
        job.* = .{ .group = self, .ctx = ctx, .run = run };
        self.group.async(self.threaded.io(), OneShotJob.driver, .{job});
    }

    /// D2: 注册事件驱动的条件性任务，返回 handle 供生产者调 signal()。
    /// 1 次 signal = 1 次 callback（不合并）；callback 应幂等。
    pub fn spawnConditionalTick(
        self: *ControlPlaneIoGroup,
        ctx: *anyopaque,
        cb: *const fn (*anyopaque) void,
    ) !*ConditionalTick {
        const tick = std.heap.page_allocator.create(ConditionalTick) catch return error.OutOfMemory;
        tick.* = .{ .group = self, .ctx = ctx, .cb = cb };
        self.group.async(self.threaded.io(), ConditionalTick.driver, .{tick});
        return tick;
    }

    /// D3: 注册一次性延迟任务，delay_us 微秒后执行一次 callback。
    pub fn spawnAfter(
        self: *ControlPlaneIoGroup,
        delay_us: i64,
        ctx: *anyopaque,
        cb: *const fn (*anyopaque) void,
    ) !void {
        if (delay_us < 0) return error.InvalidDelay;
        const call = std.heap.page_allocator.create(DelayedCall) catch return error.OutOfMemory;
        call.* = .{ .group = self, .delay_us = delay_us, .ctx = ctx, .cb = cb };
        self.group.async(self.threaded.io(), DelayedCall.driver, .{call});
    }

    /// graceful shutdown：取消全部 in-flight 定期任务并回收 worker 池。
    pub fn deinit(self: *ControlPlaneIoGroup) void {
        self.group.cancel(self.threaded.io());
        self.group.await(self.threaded.io()) catch {
            swallowed.note(.best_effort);
        };
        self.threaded.deinit();
    }

    const CONTROL_PLANE_WORKERS: usize = 32;
};

const testing = std.testing;

fn tickCounter(ctx: *anyopaque) void {
    const counter: *std.atomic.Value(usize) = @ptrCast(@alignCast(ctx));
    _ = counter.fetchAdd(1, .monotonic);
}

test "controlplane: periodic task fires at least once then deinit cancels" {
    var group = ControlPlaneIoGroup.init(std.heap.page_allocator);
    var counter: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
    try group.spawnPeriodic(1000, @ptrCast(&counter), tickCounter);
    var spins: usize = 0;
    while (counter.load(.acquire) == 0 and spins < 200_000) {
        std.atomic.spinLoopHint();
        spins += 1;
    }
    const fired = counter.load(.acquire);
    group.deinit();
    try testing.expect(fired >= 1);
}

test "controlplane: many short periodic tasks complete and cancel cleanly" {
    var group = ControlPlaneIoGroup.init(std.heap.page_allocator);
    var counters: [16]std.atomic.Value(usize) = undefined;
    for (&counters) |*c| c.* = std.atomic.Value(usize).init(0);
    for (0..counters.len) |i| {
        try group.spawnPeriodic(500 + @as(i64, @intCast(i % 5)) * 100, @ptrCast(&counters[i]), tickCounter);
    }
    var spins: usize = 0;
    var any_fired: usize = 0;
    while (spins < 500_000) : (spins += 1) {
        var fired: usize = 0;
        for (&counters) |*c| fired += @intFromBool(c.load(.acquire) > 0);
        if (fired == counters.len) {
            any_fired = fired;
            break;
        }
        std.atomic.spinLoopHint();
    }
    group.deinit();
    try testing.expect(any_fired > 0);
}

fn jobOk(ctx: *anyopaque) anyerror!void {
    const counter: *std.atomic.Value(usize) = @ptrCast(@alignCast(ctx));
    _ = counter.fetchAdd(1, .monotonic);
}

test "controlplane: spawnJob runs once and deinit does not hang" {
    var group = ControlPlaneIoGroup.init(std.heap.page_allocator);
    var ok_counter: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);

    try group.spawnJob(@ptrCast(&ok_counter), jobOk);

    var spins: usize = 0;
    while (ok_counter.load(.acquire) == 0 and spins < 200_000) {
        std.atomic.spinLoopHint();
        spins += 1;
    }
    // deinit 不得因等待已完成的一次性任务而挂起。
    group.deinit();
    try testing.expect(ok_counter.load(.acquire) >= 1);
}

fn tickCb(ctx: *anyopaque) void {
    const counter: *std.atomic.Value(usize) = @ptrCast(@alignCast(ctx));
    _ = counter.fetchAdd(1, .monotonic);
}

const TickSignalCtx = struct {
    tick: *ConditionalTick,
    n: usize,
};

fn signaler(ctx: *anyopaque) void {
    const c: *TickSignalCtx = @ptrCast(@alignCast(ctx));
    var i: usize = 0;
    while (i < c.n) : (i += 1) c.tick.signal();
}

test "controlplane: spawnConditionalTick fires on cross-thread signal" {
    var group = ControlPlaneIoGroup.init(std.heap.page_allocator);
    var counter: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
    const tick = try group.spawnConditionalTick(@ptrCast(&counter), tickCb);

    // 来自普通 std.Thread 的生产者（模拟 UDS 工作线程调用 signal()）。
    var sctx = TickSignalCtx{ .tick = tick, .n = 3 };
    const thread = try std.Thread.spawn(.{}, signaler, .{&sctx});
    thread.join();

    var spins: usize = 0;
    while (counter.load(.acquire) < 3 and spins < 400_000) {
        std.atomic.spinLoopHint();
        spins += 1;
    }
    group.deinit();
    try testing.expect(counter.load(.acquire) >= 3);
}

fn afterCb(ctx: *anyopaque) void {
    const counter: *std.atomic.Value(usize) = @ptrCast(@alignCast(ctx));
    _ = counter.fetchAdd(1, .monotonic);
}

test "controlplane: spawnAfter fires once after delay" {
    var group = ControlPlaneIoGroup.init(std.heap.page_allocator);
    var counter: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);

    try group.spawnAfter(2_000, @ptrCast(&counter), afterCb);

    var spins: usize = 0;
    while (counter.load(.acquire) == 0 and spins < 400_000) {
        std.atomic.spinLoopHint();
        spins += 1;
    }
    group.deinit();
    try testing.expect(counter.load(.acquire) >= 1);
}
