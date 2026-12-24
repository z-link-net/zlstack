//! UDS 重试 / 交付唤醒状态与定时器。
//!
//! 从 state.zig 拆出（重试/唤醒全局组）：eventfd、timerfd、pending 标志与
//! 信号函数自包含，App 归属只读 `uds_worker_id` / `client_worker_id`。
//! state.zig 通过 `pub const = retry_wake.fn` 转发，外部调用点保持不变。

const std = @import("std");
const PaddedAtomic = @import("../../common/cache_line_atomic.zig").PaddedAtomic;
const app_mod = @import("app.zig");
const App = app_mod.App;
const limits = @import("limits.zig");
const MAX_SHARDS = limits.MAX_SHARDS;
const UDS_WORKER_COUNT = limits.UDS_WORKER_COUNT;

pub const RetryTimerState = struct {
    fd: i32 = -1,
    armed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// 当 alloc_fail 持续发生时，cooldown_ms 从 2ms 退避至 100ms，
    /// 给 SHM pool 时间 drain，避免 2ms 空转重试风暴。
    cooldown_ms: std.atomic.Value(u32) = std.atomic.Value(u32).init(2),
};

/// UDS 重试/唤醒状态结构体（2026-12-20 收敛：原 10 个模块级变量 → 单一结构体）。
pub const RetryWakeState = struct {
    retry_timers: [MAX_SHARDS]RetryTimerState = [_]RetryTimerState{.{}} ** MAX_SHARDS,
    retry_work_pending: [MAX_SHARDS]PaddedAtomic(bool, false) = [_]PaddedAtomic(bool, false){.{}} ** MAX_SHARDS,
    retry_wake_fd: i32 = -1,
    listener_retry_timer_fd: i32 = -1,
    delivery_wake_fds: [UDS_WORKER_COUNT]i32 = [_]i32{-1} ** UDS_WORKER_COUNT,
    delivery_wake_pending: [UDS_WORKER_COUNT]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** UDS_WORKER_COUNT,
    retry_wake_pending: [UDS_WORKER_COUNT]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** UDS_WORKER_COUNT,
    global_retry_wake_pending: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    per_worker_retry_wake_fds: [UDS_WORKER_COUNT]i32 = [_]i32{-1} ** UDS_WORKER_COUNT,
    per_worker_retry_timer_fds: [UDS_WORKER_COUNT]i32 = [_]i32{-1} ** UDS_WORKER_COUNT,
};

/// UDS 重试/唤醒状态唯一实例（原 10 个模块级变量收敛为单一结构体）。
pub var shared: RetryWakeState = .{};

pub fn initRetryTimers() !void {
    for (&shared.retry_timers) |*timer| {
        if (timer.fd != -1) continue;
        const raw = std.os.linux.timerfd_create(.MONOTONIC, .{ .NONBLOCK = true, .CLOEXEC = true });
        if (std.os.linux.errno(raw) != .SUCCESS) return error.TimerFdCreateFailed;
        timer.fd = @intCast(raw);
    }
}

pub fn deinitRetryTimers() void {
    for (&shared.retry_timers) |*timer| {
        if (timer.fd != -1) _ = std.os.linux.close(timer.fd);
        timer.fd = -1;
        timer.armed.store(false, .release);
    }
    for (&shared.retry_work_pending) |*pending| pending.store(false, .release);
}

pub fn markRetryWork(shard_idx: u16) void {
    if (shard_idx < MAX_SHARDS) shared.retry_work_pending[shard_idx].store(true, .release);
}

pub fn takeRetryWork(shard_idx: u16) bool {
    if (shard_idx >= MAX_SHARDS) return false;
    // 先 acquire load 快速判空，避免每轮 forwardShmTraffic 都执行 xchg
    // （即使无工作；profile 中该 xchg 占 forwardShmTraffic 自采样 30%）。
    // 真为 true 时再 swap 消费；load(false) 后新置的 true 保留给下一轮。
    const pending = &shared.retry_work_pending[shard_idx];
    if (!pending.load(.acquire)) return false;
    return pending.swap(false, .acq_rel);
}

pub fn armRetryTimer(shard_idx: u16) void {
    if (shard_idx >= MAX_SHARDS) return;
    const timer = &shared.retry_timers[shard_idx];
    if (timer.fd == -1 or timer.armed.swap(true, .acq_rel)) return;
    const cooldown_ns = timer.cooldown_ms.load(.acquire) * 1_000_000;
    const spec = std.os.linux.itimerspec{
        .it_interval = .{ .sec = 0, .nsec = cooldown_ns },
        .it_value = .{ .sec = 0, .nsec = cooldown_ns },
    };
    if (std.os.linux.errno(std.os.linux.timerfd_settime(timer.fd, .{}, &spec, null)) != .SUCCESS) {
        timer.armed.store(false, .release);
        std.log.warn("failed to arm retry timer for shard {}", .{shard_idx});
    }
}

pub fn disarmRetryTimer(shard_idx: u16) void {
    if (shard_idx >= MAX_SHARDS) return;
    const timer = &shared.retry_timers[shard_idx];
    if (timer.fd == -1 or !timer.armed.swap(false, .acq_rel)) return;
    const spec = std.os.linux.itimerspec{
        .it_interval = .{ .sec = 0, .nsec = 0 },
        .it_value = .{ .sec = 0, .nsec = 0 },
    };
    _ = std.os.linux.timerfd_settime(timer.fd, .{}, &spec, null);
}

pub fn signalEventFd(fd: i32, label: []const u8) void {
    if (fd == -1) return;
    const value: u64 = 1;
    const rc = std.os.linux.write(fd, @ptrCast(&value), @sizeOf(u64));
    const err = std.os.linux.errno(rc);
    if (err != .SUCCESS and err != .AGAIN and err != .INTR) {
        std.log.warn("UDS {s} write failed: {any}", .{ label, err });
    }
}

/// 当 app 有待交付工作时唤醒 UDS 循环。与
/// retry_wake_fd 分开，以避免仅因交付工作
/// 而触发 retryPendingAccepts。
///
/// 按 app 分发交付唤醒信号到对应的 UDS worker 线程。
/// 多 app 时各 UDS worker 独立处理所属 app 的交付队列，消除单 UDS 线程瓶颈。
pub fn signalDeliveryWorkForApp(app: *App) void {
    const worker_id = app.uds_worker_id;
    if (worker_id >= UDS_WORKER_COUNT) return;
    signalDeliveryWorkForWorker(worker_id);
}

pub fn signalDeliveryWorkForWorker(worker_id: u16) void {
    if (worker_id >= UDS_WORKER_COUNT) return;
    if (shared.delivery_wake_pending[worker_id].cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return;
    signalEventFd(shared.delivery_wake_fds[worker_id], "delivery wake");
}

/// 清除特定 UDS worker 的合并唤醒标志。由 UDS
/// 循环在排空交付 eventfd 之后、flushAppDeliveries 之前调用，
/// 使处理期间到达的新交付触发一次新的唤醒。
pub fn clearDeliveryWakePending(worker_id: u16) void {
    if (worker_id >= UDS_WORKER_COUNT) return;
    shared.delivery_wake_pending[worker_id].store(false, .release);
}

/// 当 worker 保留 listener 交付工作时唤醒 UDS 循环。
/// 广播到所有 worker，每个 worker 只处理自己负责的 app（P1-OPT）。
pub fn signalRetryWork() void {
    if (shared.global_retry_wake_pending.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
        signalEventFd(shared.retry_wake_fd, "retry wake");
    }
    for (0..UDS_WORKER_COUNT) |i| {
        if (shared.retry_wake_pending[i].cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
            signalEventFd(shared.per_worker_retry_wake_fds[i], "per-worker retry wake");
        }
    }
}

pub fn clearGlobalRetryWakePending() void {
    shared.global_retry_wake_pending.store(false, .release);
}

/// 仅唤醒拥有该 App 客户端 socket 的 UDS worker。AppRuntime
/// completion 生产者不得依赖 worker 0 的广播路径。
/// 合并写入以避免 eventfd 洪峰与内核自旋锁争用。
pub fn signalRetryWorkForApp(app: *const App) void {
    const worker_id = app.client_worker_id;
    if (worker_id >= UDS_WORKER_COUNT) return;
    if (shared.retry_wake_pending[worker_id].cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return;
    signalEventFd(shared.per_worker_retry_wake_fds[worker_id], "per-app retry wake");
}

pub fn clearRetryWakePending(worker_id: u16) void {
    if (worker_id >= UDS_WORKER_COUNT) return;
    shared.retry_wake_pending[worker_id].store(false, .release);
}
