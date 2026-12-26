//! UDS TX 派发/调度的入队、出队与唤醒逻辑。
//!
//! 从 state.zig 下沉以便 TX 调度内聚。存储表在 tx_dispatch.zig；本模块负责
//! 每 app 调度槽、目标 shard 派发队列与 eventfd 唤醒。`initTxDispatches` /
//! `deinitTxDispatches` / `pruneStoppedTxSchedules` 仍留在 state.zig（与
//! 交付 ack、state_observability、app 注册表交织）。

const std = @import("std");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");
const txd = @import("tx_dispatch.zig");
const sched = @import("state_schedule.zig");
const state_obs = @import("state_observability.zig");

const App = app_mod.App;
const TxDispatchEntry = txd.TxDispatchEntry;
const TxSchedule = txd.TxSchedule;
const MAX_SHARDS = limits.MAX_SHARDS;
const MAX_APPS = limits.MAX_APPS;

fn writeEventFd(fd: i32) void {
    if (fd == -1) return;
    _ = state_obs.counters.eventfd_write_count.fetchAdd(1, .monotonic);
    const one: u64 = 1;
    const rc = std.os.linux.write(fd, @ptrCast(&one), @sizeOf(u64));
    const err = std.os.linux.errno(rc);
    if (err != .SUCCESS and err != .AGAIN and err != .INTR) {
        std.log.warn("IPC TX eventfd write failed: {any}", .{err});
    }
}

fn drainEventFd(fd: i32) void {
    var count: u64 = undefined;
    while (true) {
        const rc = std.os.linux.read(fd, @ptrCast(&count), @sizeOf(u64));
        const err = std.os.linux.errno(rc);
        if (err == .SUCCESS or err == .AGAIN) return;
        if (err != .INTR) return;
    }
}

pub fn txScheduleLockFor(app: *const App) *app_mod.Mutex {
    return &txd.tables.tx_schedule_locks[app.app_id & (MAX_APPS - 1)];
}

/// 目标 shard 有工作时写入其 ready_efd 唤醒阻塞 poll，杜绝漏唤醒延迟。
/// 当目标 shard 正处于忙轮询状态（未睡眠）时直接返回，消除无谓的 eventfd_write 系统调用。
fn wakeSleepingShard(target_shard: u16, dispatch: *const txd.TxDispatch) void {
    if (target_shard >= MAX_SHARDS) return;
    if (dispatch.ready_efd == -1) return;
    if (!sched.flags.shard_sleeping[target_shard].load(.seq_cst)) return;
    writeEventFd(dispatch.ready_efd);
}

/// 在 App 生产者屏障前唤醒每个物理 QueueOwner。生产者
/// 引用可能属于已发布到目标派发队列的 TX 描述符；
/// 撤销 App 不得让该队列继续睡眠，而拆除线程
/// 等待拥有者侧释放。
pub fn wakeAllTxDispatch() void {
    for (&sched.flags.hot, 0..) |*h, shard_idx| {
        h.tx_dispatch_has_work.store(true, .release);
        const dispatch = &txd.tables.tx_dispatches[shard_idx];
        if (dispatch.ready_efd != -1) {
            writeEventFd(dispatch.ready_efd);
        }
    }
}

/// 唤醒指定 target_shard 的 IO worker
pub fn wakeShard(target_shard: u16) void {
    if (target_shard >= MAX_SHARDS) return;
    sched.flags.hot[target_shard].tx_dispatch_has_work.store(true, .release);
    wakeSleepingShard(target_shard, &txd.tables.tx_dispatches[target_shard]);
}

/// 批量唤醒：对位图中的每个目标 shard 发布 tx_dispatch_has_work 后
/// 最多触发一次 eventfd wake，替代逐包 wakeShard。
pub fn wakeShards(wake_mask: u64) void {
    var mask = wake_mask;
    while (mask != 0) {
        const bit: usize = @intCast(@ctz(mask));
        if (bit < MAX_SHARDS) {
            sched.flags.hot[bit].tx_dispatch_has_work.store(true, .release);
            wakeSleepingShard(@intCast(bit), &txd.tables.tx_dispatches[bit]);
        }
        mask &= mask - 1;
    }
}

pub fn scheduleForLocked(app: *App, create: bool) ?*TxSchedule {
    const schedule = &txd.tables.tx_schedules[app.app_id & (MAX_APPS - 1)];
    if (schedule.app == app) return schedule;
    if (!create or schedule.app != null) return null;
    schedule.* = .{ .app = app, .app_id = app.app_id };
    return schedule;
}

/// 在释放 app ID 之前、生产者静止之后调用。
pub fn clearAppTxSchedule(app: *App) void {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = &txd.tables.tx_schedules[app.app_id & (MAX_APPS - 1)];
    if (schedule.app == app) schedule.* = .{};
}

/// 把属于一个 app 的所有逐连接 TX eventfd 合并为每 shard
/// 调度位。SHM TX ring 由 app 共享，而非由 conn 共享。
/// 每个 app 的 SHM TX ring 由固定 drain shard 独占消费（app.drain_shard，
/// register_app 时按 app_id 静态分配）。只设置该 shard 的 tx_work_pending，
/// 最小化跨 shard cache line 失效；多 app 时 TX drain 负载均匀分布。
pub fn noteAppTxReady(app: *App) void {
    if (app.stopping.load(.acquire)) return;
    const drain_shard = app.drain_shard;
    if (drain_shard >= MAX_SHARDS) return;
    {
        const lock = txScheduleLockFor(app);
        lock.lock();
        defer lock.unlock();
        const schedule = scheduleForLocked(app, true) orelse return;
        schedule.scheduled = true;
    }
    // 先发布调度再发布工作位：取走该位的消费者
    // 必须能在其随后扫描中观察到调度。
    sched.flags.hot[drain_shard].tx_work_pending.store(true, .release);
    wakeSleepingShard(drain_shard, &txd.tables.tx_dispatches[drain_shard]);
}

pub fn appTxScheduled(app: *App) bool {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = scheduleForLocked(app, false) orelse return false;
    return schedule.scheduled or schedule.pending_head != null;
}

/// 合并取用 —— 在一次锁内完成检查 + 清除 scheduled + 提取 pending_head。（P1-opt）
pub const TxScheduleTake = struct {
    pending_head: ?TxDispatchEntry,
};

pub fn takeTxSchedule(app: *App, force: bool) ?TxScheduleTake {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    // P1-FIX 2026-08-03: force=true 时若 app 尚无 schedule 条目（noteAppTxReady
    // 从未触发，例如 TX eventfd wake 丢失），应创建条目而非返回 null。
    const schedule = scheduleForLocked(app, force) orelse return null;
    const has_work = schedule.scheduled or schedule.pending_head != null;
    if (!has_work and !force) return null;
    schedule.scheduled = false;
    const head = schedule.pending_head;
    schedule.pending_head = null;
    return .{ .pending_head = head };
}

/// 合并恢复 —— 在一次锁内设置 scheduled=true + pending_head。（P1-opt）
pub fn restoreTxSchedule(app: *App, pending_head: ?TxDispatchEntry) void {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = scheduleForLocked(app, true) orelse return;
    schedule.scheduled = true;
    schedule.pending_head = pending_head;
    // ROOT-CAUSE-FIX: 不在这里设置 tx_work_pending（app 的 drain shard）。
    // force_scan（每 64 轮，按 app.drain_shard 分布）或新包会唤醒它。
}

pub fn appPendingTxHead(app: *App) ?TxDispatchEntry {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = scheduleForLocked(app, false) orelse return null;
    return schedule.pending_head;
}

pub fn setAppPendingTxHead(app: *App, entry: TxDispatchEntry) void {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = scheduleForLocked(app, true) orelse return;
    schedule.pending_head = entry;
    schedule.scheduled = true;
    if (app.drain_shard < MAX_SHARDS) {
        sched.flags.hot[app.drain_shard].tx_work_pending.store(true, .release);
    }
}

pub fn clearAppPendingTxHead(app: *App) void {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = scheduleForLocked(app, false) orelse return;
    schedule.pending_head = null;
}

pub fn setAppTxScheduled(app: *App, scheduled: bool) void {
    const lock = txScheduleLockFor(app);
    lock.lock();
    defer lock.unlock();
    const schedule = scheduleForLocked(app, false) orelse return;
    schedule.scheduled = scheduled;
    if (scheduled and app.drain_shard < MAX_SHARDS) {
        sched.flags.hot[app.drain_shard].tx_work_pending.store(true, .release);
    }
}

pub fn tryEnqueueTx(target_shard: u16, entry: TxDispatchEntry) bool {
    if (target_shard >= MAX_SHARDS) return false;
    const dispatch = &txd.tables.tx_dispatches[target_shard];
    if (dispatch.ready_efd == -1) return false;
    const app = entry.app orelse return false;
    if (!app.retainProducer()) return false;
    if (!dispatch.queue.tryPush(entry)) {
        app.releaseProducer();
        _ = state_obs.counters.queue_full_count.fetchAdd(1, .monotonic);
        return false;
    }
    _ = state_obs.counters.tx_dispatch_descriptors.fetchAdd(1, .monotonic);
    _ = state_obs.counters.tx_dispatch_per_shard[target_shard].fetchAdd(1, .monotonic);
    sched.flags.hot[target_shard].tx_dispatch_has_work.store(true, .release);
    writeEventFd(dispatch.ready_efd);
    return true;
}

/// 批量唤醒变体：把描述符入队并更新计数器，但
/// 不调用 writeEventFd。调用方必须设置 wake_mask 中
/// 对应的位，并在稍后调用 flushTxWakes()。
pub fn tryEnqueueTxNoWake(target_shard: u16, entry: TxDispatchEntry) bool {
    if (target_shard >= MAX_SHARDS) return false;
    const dispatch = &txd.tables.tx_dispatches[target_shard];
    if (dispatch.ready_efd == -1) return false;
    const app = entry.app orelse return false;
    if (!app.retainProducer()) return false;
    if (!dispatch.queue.tryPush(entry)) {
        app.releaseProducer();
        _ = state_obs.counters.queue_full_count.fetchAdd(1, .monotonic);
        return false;
    }
    _ = state_obs.counters.tx_dispatch_descriptors.fetchAdd(1, .monotonic);
    _ = state_obs.counters.tx_dispatch_per_shard[target_shard].fetchAdd(1, .monotonic);
    sched.flags.hot[target_shard].tx_dispatch_has_work.store(true, .release);
    return true;
}

/// 唤醒 wake_mask 中置位的每个目标 shard。每次冲刷
/// 每个 shard 最多收到一次 eventfd_write。
pub fn flushTxWakes(wake_mask: u64) void {
    if (wake_mask == 0) return;
    var mask = wake_mask;
    while (mask != 0) {
        const bit = @ctz(mask);
        const shard_idx: usize = @intCast(bit);
        if (shard_idx < MAX_SHARDS) {
            const dispatch = &txd.tables.tx_dispatches[shard_idx];
            if (dispatch.ready_efd != -1) {
                wakeSleepingShard(@intCast(shard_idx), dispatch);
                _ = state_obs.counters.wake_per_shard[shard_idx].fetchAdd(1, .monotonic);
            }
        }
        mask &= mask - 1;
    }
}

pub fn dequeueTx(target_shard: u16) ?TxDispatchEntry {
    if (target_shard >= MAX_SHARDS) return null;
    const dispatch = &txd.tables.tx_dispatches[target_shard];
    // shard zero 在每次转发遍历中重试应用的待处理头，
    // 因此每次出队的空间事件只会多一次 eventfd 系统调用。
    return dispatch.queue.pop();
}

/// 通过目标专用的 epoll 实例检查其 eventfd。重试头
/// 有意不要求新的 eventfd 转换才能取得进展。
pub fn targetTxReady(target_shard: u16) bool {
    if (target_shard >= MAX_SHARDS) return false;
    const dispatch = &txd.tables.tx_dispatches[target_shard];
    if (dispatch.ready_epoll_fd == -1) return false;
    var event: std.os.linux.epoll_event = undefined;
    const rc = std.os.linux.syscall4(std.os.linux.SYS.epoll_wait, @intCast(dispatch.ready_epoll_fd), @intFromPtr(&event), 1, 0);
    if (@as(isize, @bitCast(rc)) <= 0) return false;
    drainEventFd(dispatch.ready_efd);
    return true;
}

pub fn txQueueDepth(target_shard: u16) usize {
    if (target_shard >= MAX_SHARDS) return 0;
    return txd.tables.tx_dispatches[target_shard].queue.depth();
}
