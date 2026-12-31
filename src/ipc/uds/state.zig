//! UDS 全局状态：存储、发布表、唤醒标志与跨模块转发入口。
const std = @import("std");
const build_options = @import("build_options");
const zabi = @import("zlstack_abi");
const app_mod = @import("app.zig");
const delivery_ack = @import("delivery_ack.zig");
const limits = @import("limits.zig");
const state_obs = @import("state_observability.zig");
const sched = @import("state_schedule.zig");
const retry_wake = @import("retry_wake.zig");
const app_registry = @import("app_registry.zig");
const txd = @import("tx_dispatch.zig");
const ts = @import("tx_schedule.zig");
const conn = @import("state_conn.zig");
const App = app_mod.App;

pub const MAX_APPS = limits.MAX_APPS;
pub const MAX_DRAIN_APPS = 16;
pub const MAX_UDS_WORKER_APPS = MAX_APPS;
pub const MAX_CONNS_PER_SHARD = limits.MAX_CONNS_PER_SHARD;
pub const MAX_SHARDS = limits.MAX_SHARDS;
pub const MAX_EPOLL_EVENTS = 32;
pub const MAX_PENDING_ASYNC = 256;
pub const TX_DISPATCH_CAPACITY = txd.TX_DISPATCH_CAPACITY;
pub const DELIVERY_ACK_CAPACITY = 8192;

pub const DeliveryAck = delivery_ack.DeliveryAck;
const DeliveryAckQueue = delivery_ack.Queue(DELIVERY_ACK_CAPACITY);

/// UDS 全局状态结构体（2026-12-20 收敛：原 11 个模块级变量 → 单一结构体实例）。
/// 字段保持原名称与类型；状态所有者经 `shared` 访问，外部模块经 `state.shared.<field>`。
pub const UdsState = struct {
    /// 固定容量的每 drain-shard App 发布表。TX drain 只需要
    /// 分配给当前物理 shard 的 App；它不得扫描控制面
    /// 注册表或在每次 poll 迭代中争用 app_registry.registry.global_apps_lock。
    /// 条目在 shard 本地锁下发布/移除；消费者在取快照时保留生产者引用，然后在锁外排空。
    drain_apps: [MAX_SHARDS][MAX_DRAIN_APPS]?*App = [_][MAX_DRAIN_APPS]?*App{[_]?*App{null} ** MAX_DRAIN_APPS} ** MAX_SHARDS,
    drain_apps_locks: [MAX_SHARDS]app_mod.Mutex = [_]app_mod.Mutex{.{}} ** MAX_SHARDS,
    drain_app_scan_slots: [MAX_SHARDS][MAX_DRAIN_APPS]std.atomic.Value(?*App) = [_][MAX_DRAIN_APPS]std.atomic.Value(?*App){[_]std.atomic.Value(?*App){std.atomic.Value(?*App).init(null)} ** MAX_DRAIN_APPS} ** MAX_SHARDS,
    drain_app_scan_count: [MAX_SHARDS]std.atomic.Value(u32) = [_]std.atomic.Value(u32){std.atomic.Value(u32).init(0)} ** MAX_SHARDS,
    drain_app_readers: [MAX_SHARDS]std.atomic.Value(u32) = [_]std.atomic.Value(u32){std.atomic.Value(u32).init(0)} ** MAX_SHARDS,
    drain_app_retiring: [MAX_SHARDS]std.atomic.Value(bool) = [_]std.atomic.Value(bool){std.atomic.Value(bool).init(false)} ** MAX_SHARDS,
    delivery_acks: [MAX_SHARDS]DeliveryAckQueue = [_]DeliveryAckQueue{.{}} ** MAX_SHARDS,
    /// 无 TX eventfd 通知部署的兼容模式。它默认有意关闭；正常 IPC 操作由 eventfd 驱动。
    ipc_tx_poll_fallback: bool = build_options.ipc_tx_poll_fallback,
    server_fd: i32 = -1,
    uds_threads: [UDS_WORKER_COUNT]?std.Thread = [_]?std.Thread{null} ** UDS_WORKER_COUNT,
    uds_running: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// 每个 worker 一个 fd→app 映射。register_app 时添加，cleanupAppByFd 时移除。
    /// IPC handler 通过此映射直接查找 app，无需获取 app_registry.registry.global_apps_lock。
    worker_apps: [UDS_WORKER_COUNT]std.AutoHashMap(i32, *App) = undefined,
    /// worker 本地的 App 发布表，用于交付/重试扫描。上面的规范 fd
    /// 映射针对点查优化；这些固定槽避免在每次 UDS worker 唤醒时
    /// 获取 app_registry.registry.global_apps_lock，同时在发布锁外处理前保留生产者引用。
    worker_app_slots: [UDS_WORKER_COUNT][MAX_UDS_WORKER_APPS]?*App = [_][MAX_UDS_WORKER_APPS]?*App{[_]?*App{null} ** MAX_UDS_WORKER_APPS} ** UDS_WORKER_COUNT,
    worker_app_slot_locks: [UDS_WORKER_COUNT]app_mod.Mutex = [_]app_mod.Mutex{.{}} ** UDS_WORKER_COUNT,
    g_adaptive_poll_wake: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// SHM 单轮转发预算缓存（ZLSTACK_SHM_FWD_BUDGET 首次解析后固化，0=未解析）。
    shm_fwd_budget: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
};

/// UDS 全局状态唯一实例（原 11 个模块级变量收敛为单一结构体）。
pub var shared: UdsState = .{};

// ── 重试/唤醒状态组（实现见 retry_wake.zig）──
pub const RetryTimerState = retry_wake.RetryTimerState;
pub const initRetryTimers = retry_wake.initRetryTimers;
pub const deinitRetryTimers = retry_wake.deinitRetryTimers;
pub const markRetryWork = retry_wake.markRetryWork;
pub const takeRetryWork = retry_wake.takeRetryWork;
pub const armRetryTimer = retry_wake.armRetryTimer;
pub const disarmRetryTimer = retry_wake.disarmRetryTimer;
pub const signalDeliveryWorkForApp = retry_wake.signalDeliveryWorkForApp;
pub const signalDeliveryWorkForWorker = retry_wake.signalDeliveryWorkForWorker;
pub const clearDeliveryWakePending = retry_wake.clearDeliveryWakePending;
pub const signalRetryWork = retry_wake.signalRetryWork;
pub const clearGlobalRetryWakePending = retry_wake.clearGlobalRetryWakePending;
pub const signalRetryWorkForApp = retry_wake.signalRetryWorkForApp;
pub const clearRetryWakePending = retry_wake.clearRetryWakePending;

/// TX 派发/调度类型见 tx_dispatch.zig，此处转发以保持既有类型名调用点。
pub const TxDispatchEntry = txd.TxDispatchEntry;
pub const TxDispatch = txd.TxDispatch;
pub const TxSchedule = txd.TxSchedule;

// ── app/listener 注册表见 app_registry.zig（含存储与 id 位图）──
/// 转发 app_id 分配/释放，保持既有 `state.allocateAppId` 调用点不变。
pub const allocateAppId = app_registry.allocateAppId;
pub const releaseAppId = app_registry.releaseAppId;

// ── 连接槽与 TX eventfd/epoll 表见 state_conn.zig（ConnSlot 随表迁移）──

// ── TX 派发/调度逻辑见 tx_schedule.zig（入队/出队/唤醒）──
pub const txScheduleLockFor = ts.txScheduleLockFor;
/// 惰性 prune 标记见 tx_dispatch.zig 的 tx_schedule_dirty。

// ============================================================================
// 交付路径 flush 统计（阶段二）
// ============================================================================
// B0（P0）生产者测量：将 push_lock 争用从混计的 delivery_flush_shm_full 中分离，
// 并补部分成功批次与 retry backlog 最大排队年龄，供固定配置 A/B 基线。
// B1（P1）批量发布容量测量：连续同 Sub-Ring（projectedShard % header.shard_count）可批量占比。
// 顺序危害（notify/ACK 早退会重复回退已发布项）致 flushAppDelivery 保留逐项路径，
// 此计数仅供容量侧 A/B 判定（累积型不 reset，与 B0 同口径）。

// ── 直接交付路径统计（data plane vs control plane 分流） ──
// 目的：监控 direct delivery 占比，验证 direct path 是否占绝大多数。
// 如果大量 fallback（ring_full / dead_efd），说明 app 消费速度或 SHM 配置有问题。

// ── SHM delivery queue 深度统计 ──
// 目的：监控 App delivery_queue 积压情况——如果深度持续增长，说明 App 消费速度跟不上。
// avg_depth = delivery_queue_depth_sum / delivery_queue_depth_samples

pub fn publishUdpArpDeadline(shard: u16, deadline: u64) void {
    if (shard >= MAX_SHARDS) return;
    const value = &sched.flags.hot[shard].udp_arp_retry_deadline;
    var previous = value.load(.acquire);
    while (deadline < previous) {
        if (value.cmpxchgWeak(previous, deadline, .acq_rel, .acquire)) |actual| {
            previous = actual;
        } else return;
    }
}

pub fn capUdpArpPollTimeout(shard: u16, timeout_ms: i32, now_ns: u64) i32 {
    if (timeout_ms <= 0 or shard >= MAX_SHARDS) return timeout_ms;
    const deadline = sched.flags.hot[shard].udp_arp_retry_deadline.load(.acquire);
    if (deadline == std.math.maxInt(u64)) return timeout_ms;
    if (deadline <= now_ns) return 0;
    const remaining = deadline - now_ns;
    const millis = (remaining +| (std.time.ns_per_ms - 1)) / std.time.ns_per_ms;
    return @intCast(@min(@as(u64, @intCast(timeout_ms)), millis));
}

pub fn setShardSleeping(shard_idx: usize, sleeping: bool) void {
    if (shard_idx >= MAX_SHARDS) return;
    sched.flags.shard_sleeping[shard_idx].store(sleeping, .seq_cst);
    if (!sleeping) sched.flags.shard_wake_pending[shard_idx].store(false, .release);
}

pub const wakeAllTxDispatch = ts.wakeAllTxDispatch;

/// 唤醒指定 target_shard 的 IO worker
pub const wakeShard = ts.wakeShard;

// ── 锁竞争诊断统计 ──
// 目的：区分"lock 很多"和"lock 竞争"——无竞争的 lock 开销极小（p50=0us 已证明）
// app_registry.registry.global_apps_lock 统计：在 drainTxTraffic 中采样测量
// per-drain-shard publication lock 统计：同样只在采样轮测量
// drainTxTraffic empty/nonempty 统计：区分"空调用"和"有效调用"

// ── retry 原因分类计数器 ──
// 目的：回答"retry 为什么发生"——是 delivery_queue 满、无待投递项、连接已消亡，还是 TX ring 满。
// retryConnDelivery（retryPendingForShard 内部）原因分类
// stale 原因细分（定位 stale_conn 风暴来源）
// drainTargetTxDispatch（TX dispatch 处理）原因分类

pub const UDS_WORKER_COUNT = limits.UDS_WORKER_COUNT;

/// 稳定的 client-fd -> UDS worker 投影。
/// Linux 常以固定步长分配两个 App 进程的四个 UDS socket，
/// 因此单纯的 `fd % worker_count` 可能把它们坍缩到一个
/// worker 上。保持该投影为纯值，并用于每次 fd 查找与
/// epoll 交接。
pub fn workerForClientFd(fd: i32) u16 {
    if (fd < 0) return 0;
    const value: u64 = @intCast(fd);
    const mixed = value ^ (value >> 1) ^ (value >> 2);
    if (UDS_WORKER_COUNT > 1) {
        return @intCast(1 + (mixed % (UDS_WORKER_COUNT - 1)));
    }
    return 0;
}

// ── P1: UDS Worker 并行化（跨 worker 分片 IPC 消息处理）──
// worker epoll / accept 唤醒 eventfd / 待处理客户端 fd 队列见 worker_tables.zig。

/// 每个 worker 一个 retry wake eventfd，代替全局 retry_wake_fd。
/// Worker 0 的信号同时唤醒所有 worker，每个 worker 只处理自己负责的 app。
/// 实现见 retry_wake.zig。

// ── P2: eventfd 池化见 eventfd_pool.zig（含 eventfd_pools 存储与单测）──

// ── P2: fd→app 直接映射（替代 findAppByFd 的 O(n) 扫描 + app_registry.registry.global_apps_lock）──

/// 快速查找 fd 所属的 app（无锁，仅访问当前 worker 的映射）。
pub fn findAppByFdOnWorker(worker_id: u16, fd: i32) ?*App {
    if (worker_id >= UDS_WORKER_COUNT) return null;
    const entry = shared.worker_apps[worker_id].get(fd) orelse return null;
    return entry;
}

/// 保护“查找→保留”窗口，防止异步 App 移除。
pub fn retainAppByFdOnWorker(worker_id: u16, fd: i32) ?*App {
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    for (app_registry.registry.global_apps.items) |app| {
        if (app.socket_fd != fd or app.uds_worker_id != worker_id) continue;
        if (!app.retainProducer()) return null;
        return app;
    }
    return null;
}

/// 注册 app 到对应 worker 的 fd→app 映射。调用方需持有 app_registry.registry.global_apps_lock。
pub fn addAppToWorker(fd: i32, app: *App) !void {
    const worker_id = workerForClientFd(fd);
    if (worker_id >= UDS_WORKER_COUNT) return error.InvalidWorker;
    if (shared.worker_apps[worker_id].get(fd)) |existing| {
        if (existing != app) return error.FdAlreadyRegistered;
        return;
    }
    try shared.worker_apps[worker_id].put(fd, app);
    shared.worker_app_slot_locks[worker_id].lock();
    var published = false;
    for (shared.worker_app_slots[worker_id]) |entry| {
        if (entry == app) {
            published = true;
            break;
        }
    }
    if (!published) {
        for (&shared.worker_app_slots[worker_id]) |*entry| {
            if (entry.* == null) {
                entry.* = app;
                published = true;
                break;
            }
        }
    }
    shared.worker_app_slot_locks[worker_id].unlock();
    if (!published) {
        _ = shared.worker_apps[worker_id].remove(fd);
        return error.WorkerAppCapacityExceeded;
    }
}

/// 从对应 worker 的 fd→app 映射中移除。调用方需持有 app_registry.registry.global_apps_lock。
pub fn removeAppFromWorker(fd: i32) void {
    const worker_id = workerForClientFd(fd);
    if (worker_id >= UDS_WORKER_COUNT) return;
    const app = shared.worker_apps[worker_id].get(fd);
    _ = shared.worker_apps[worker_id].remove(fd);
    if (app) |target| {
        shared.worker_app_slot_locks[worker_id].lock();
        for (&shared.worker_app_slots[worker_id]) |*entry| {
            if (entry.* == target) {
                entry.* = null;
                break;
            }
        }
        shared.worker_app_slot_locks[worker_id].unlock();
    }
}

/// 保留属于某个 UDS worker 的 Apps，用于交付/重试处理。
/// 返回的生产者引用必须由调用方释放。
pub fn retainWorkerApps(worker_id: u16, out: []*App) usize {
    if (worker_id >= UDS_WORKER_COUNT) return 0;
    shared.worker_app_slot_locks[worker_id].lock();
    defer shared.worker_app_slot_locks[worker_id].unlock();
    var count: usize = 0;
    for (shared.worker_app_slots[worker_id]) |entry| {
        if (count >= out.len) break;
        const app = entry orelse continue;
        if (app.retainProducer()) {
            out[count] = app;
            count += 1;
        }
    }
    return count;
}

test "state: client fd projection avoids fixed stride collapse" {
    const first = workerForClientFd(65818);
    const second = workerForClientFd(65822);
    try std.testing.expect(first < UDS_WORKER_COUNT);
    try std.testing.expect(second < UDS_WORKER_COUNT);
    try std.testing.expect(first != second);
}

fn createEventFd() !i32 {
    const raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
    if (std.os.linux.errno(raw) != .SUCCESS) return error.EventFdCreateFailed;
    return @intCast(raw);
}

fn addReadyFdToEpoll(epoll_fd: i32, fd: i32) !void {
    var event = std.os.linux.epoll_event{ .events = std.os.linux.EPOLL.IN, .data = .{ .fd = fd } };
    const rc = std.os.linux.syscall4(std.os.linux.SYS.epoll_ctl, @intCast(epoll_fd), std.os.linux.EPOLL.CTL_ADD, @intCast(fd), @intFromPtr(&event));
    if (std.os.linux.errno(rc) != .SUCCESS) return error.EpollCtlFailed;
}

pub fn initTxDispatches() !void {
    errdefer deinitTxDispatches();
    for (&txd.tables.tx_dispatches) |*dispatch| {
        if (dispatch.ready_efd != -1) continue;
        dispatch.* = .{};
        dispatch.ready_efd = try createEventFd();
        dispatch.space_efd = try createEventFd();
        const epoll_raw = std.os.linux.syscall1(std.os.linux.SYS.epoll_create1, std.os.linux.EPOLL.CLOEXEC);
        if (std.os.linux.errno(epoll_raw) != .SUCCESS) return error.EpollCreateFailed;
        dispatch.ready_epoll_fd = @intCast(epoll_raw);
        try addReadyFdToEpoll(dispatch.ready_epoll_fd, dispatch.ready_efd);
    }
}

pub fn deinitTxDispatches() void {
    for (&txd.tables.tx_dispatches) |*dispatch| {
        if (dispatch.ready_epoll_fd != -1) _ = std.os.linux.close(dispatch.ready_epoll_fd);
        if (dispatch.ready_efd != -1) _ = std.os.linux.close(dispatch.ready_efd);
        if (dispatch.space_efd != -1) _ = std.os.linux.close(dispatch.space_efd);
        dispatch.* = .{};
    }
    for (0..MAX_APPS) |i| {
        txd.tables.tx_schedule_locks[i].lock();
        txd.tables.tx_schedule_locks[i].unlock();
    }
    txd.tables.tx_schedules = [_]TxSchedule{.{}} ** MAX_APPS;
    state_obs.counters.tx_fallback_poll_drains.store(0, .release);
    state_obs.counters.terminal_tx_drop.store(0, .release);
    state_obs.counters.tx_dispatch_descriptors.store(0, .release);
    state_obs.counters.eventfd_write_count.store(0, .release);
    state_obs.counters.queue_full_count.store(0, .release);
    for (&state_obs.counters.tx_dispatch_per_shard) |*c| c.store(0, .release);
    for (&state_obs.counters.wake_per_shard) |*c| c.store(0, .release);
    state_obs.counters.tx_flush_calls.store(0, .release);
    state_obs.counters.tx_flush_dispatched.store(0, .release);
    state_obs.counters.drain_apps_lock_calls.store(0, .release);
    state_obs.counters.drain_apps_lock_wait_ns.store(0, .release);
    for (&state_obs.counters.drain_tx_per_shard) |*c| c.store(0, .release);
    for (&sched.flags.hot) |*h| {
        h.tx_work_pending.store(false, .release);
        h.udp_arp_retry_deadline.store(std.math.maxInt(u64), .release);
        h.tx_dispatch_has_work.store(false, .release);
        h.delivery_ack_pending.store(false, .release);
    }
    for (&sched.flags.shard_sleeping) |*f| f.store(false, .release);
    for (&sched.flags.shard_wake_pending) |*f| f.store(false, .release);
    for (0..UDS_WORKER_COUNT) |i| {
        if (retry_wake.shared.delivery_wake_fds[i] != -1) {
            _ = std.os.linux.close(retry_wake.shared.delivery_wake_fds[i]);
            retry_wake.shared.delivery_wake_fds[i] = -1;
        }
        retry_wake.shared.delivery_wake_pending[i].store(false, .release);
    }
    retry_wake.shared.global_retry_wake_pending.store(false, .release);
    state_obs.counters.retry_delivery_queue_full.store(0, .release);
    state_obs.counters.retry_delivery_alloc_fail.store(0, .release);
    state_obs.counters.retry_delivery_no_pending.store(0, .release);
    state_obs.counters.retry_delivery_stale_conn.store(0, .release);
    state_obs.counters.retry_delivery_ok.store(0, .release);
    state_obs.counters.retry_delivery_stale_no_app.store(0, .release);
    state_obs.counters.retry_delivery_stale_stopping.store(0, .release);
    state_obs.counters.retry_delivery_stale_retain.store(0, .release);
    state_obs.counters.retry_delivery_stale_efd.store(0, .release);
    state_obs.counters.retry_delivery_stale_removed.store(0, .release);
    state_obs.counters.route_fallback_count.store(0, .release);
    state_obs.counters.tx_dispatch_wouldblock.store(0, .release);
    state_obs.counters.tx_dispatch_sent_zero.store(0, .release);
    state_obs.counters.tx_dispatch_partial_send.store(0, .release);
    state_obs.counters.direct_delivery_attempt.store(0, .release);
    state_obs.counters.direct_delivery_success.store(0, .release);
    state_obs.counters.direct_delivery_fallback_ring_full.store(0, .release);
    state_obs.counters.direct_delivery_fallback_dead_efd.store(0, .release);
    state_obs.counters.control_delivery_connected.store(0, .release);
    state_obs.counters.control_delivery_send_ready.store(0, .release);
    state_obs.counters.control_delivery_terminal.store(0, .release);
    state_obs.counters.tx_dispatch_requeue_full.store(0, .release);
    shared.ipc_tx_poll_fallback = build_options.ipc_tx_poll_fallback;
    shared.delivery_acks = [_]DeliveryAckQueue{.{}} ** MAX_SHARDS;
}

/// B0：push 失败分类计数——lock_contended 与 ring_full 分离。
/// 此前 delivery_flush.zig / shm_forward.zig 把所有非 .ok 一律混计 delivery_flush_shm_full，
/// 无法区分 push_lock 争用（CPU 自旋烧）与环满（背压）。UDS 冲刷与 IO worker 直写共用此分类。
pub fn recordDeliveryPushFailure(is_lock_contended: bool) void {
    if (is_lock_contended) {
        _ = state_obs.counters.delivery_flush_lock_contended.fetchAdd(1, .monotonic);
    } else {
        _ = state_obs.counters.delivery_flush_shm_full.fetchAdd(1, .monotonic);
    }
}

test "state: recordDeliveryPushFailure separates lock_contended from ring_full (B0)" {
    state_obs.counters.delivery_flush_lock_contended.store(0, .release);
    state_obs.counters.delivery_flush_shm_full.store(0, .release);
    recordDeliveryPushFailure(true);
    try std.testing.expectEqual(@as(u64, 1), state_obs.counters.delivery_flush_lock_contended.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), state_obs.counters.delivery_flush_shm_full.load(.monotonic));
    recordDeliveryPushFailure(false);
    try std.testing.expectEqual(@as(u64, 1), state_obs.counters.delivery_flush_lock_contended.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), state_obs.counters.delivery_flush_shm_full.load(.monotonic));
    recordDeliveryPushFailure(false);
    try std.testing.expectEqual(@as(u64, 1), state_obs.counters.delivery_flush_lock_contended.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 2), state_obs.counters.delivery_flush_shm_full.load(.monotonic));
}

pub fn addDrainApp(app: *App) !void {
    const shard = app.drain_shard;
    if (shard >= MAX_SHARDS) return error.InvalidDrainShard;
    const lock = &shared.drain_apps_locks[shard];
    lock.lock();
    defer lock.unlock();
    for (shared.drain_apps[shard]) |entry| {
        if (entry == app) return;
    }
    for (&shared.drain_apps[shard]) |*entry| {
        if (entry.* == null) {
            entry.* = app;
            const scan_count = shared.drain_app_scan_count[shard].load(.monotonic);
            if (scan_count < MAX_DRAIN_APPS) {
                shared.drain_app_scan_slots[shard][scan_count].store(app, .release);
                shared.drain_app_scan_count[shard].store(scan_count + 1, .release);
            }
            return;
        }
    }
    return error.DrainAppCapacityExceeded;
}

pub fn removeDrainApp(app: *App) void {
    const shard = app.drain_shard;
    if (shard >= MAX_SHARDS) return;
    const lock = &shared.drain_apps_locks[shard];
    lock.lock();
    defer lock.unlock();
    const retiring = &shared.drain_app_retiring[shard];
    const readers = &shared.drain_app_readers[shard];
    retiring.store(true, .seq_cst);
    while (readers.load(.acquire) != 0) std.atomic.spinLoopHint();
    for (&shared.drain_apps[shard]) |*entry| {
        if (entry.* == app) {
            entry.* = null;
        }
    }
    const scan_count = shared.drain_app_scan_count[shard].load(.monotonic);
    var i: u32 = 0;
    while (i < scan_count) : (i += 1) {
        if (shared.drain_app_scan_slots[shard][i].load(.acquire) == app) break;
    }
    if (i < scan_count) {
        const last = scan_count - 1;
        if (i != last) {
            shared.drain_app_scan_slots[shard][i].store(shared.drain_app_scan_slots[shard][last].load(.acquire), .release);
        }
        shared.drain_app_scan_slots[shard][last].store(null, .release);
        shared.drain_app_scan_count[shard].store(last, .release);
    }
    retiring.store(false, .release);
}

pub fn drainShardHasPendingTx(shard_idx: u16) bool {
    if (shard_idx >= MAX_SHARDS) return false;
    const scan_count = shared.drain_app_scan_count[shard_idx].load(.acquire);
    if (scan_count == 0) return false;
    const retiring = &shared.drain_app_retiring[shard_idx];
    const readers = &shared.drain_app_readers[shard_idx];
    while (true) {
        if (retiring.load(.acquire)) {
            std.atomic.spinLoopHint();
            continue;
        }
        _ = readers.fetchAdd(1, .seq_cst);
        if (retiring.load(.seq_cst)) {
            _ = readers.fetchSub(1, .release);
            std.atomic.spinLoopHint();
            continue;
        }
        break;
    }
    defer _ = readers.fetchSub(1, .release);
    var i: u32 = 0;
    while (i < scan_count) : (i += 1) {
        const app = shared.drain_app_scan_slots[shard_idx][i].load(.acquire) orelse continue;
        if (!app.has_shm_pool or app.pool_closed) continue;
        const flags = app.shm_pool.header.flags.load(.seq_cst);
        if ((flags & zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING) != 0) return true;
    }
    return false;
}

pub fn appHasTxPending(app: *const App) bool {
    if (!app.has_shm_pool or app.pool_closed) return false;
    const flags = app.shm_pool.header.flags.load(.seq_cst);
    return (flags & zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING) != 0;
}

pub fn prepareDrainShardSleep(shard_idx: u16) bool {
    if (shard_idx >= MAX_SHARDS) return false;
    const lock = &shared.drain_apps_locks[shard_idx];
    lock.lock();
    defer lock.unlock();
    var pending = false;
    for (shared.drain_apps[shard_idx]) |entry| {
        const app = entry orelse continue;
        if (!app.has_shm_pool or app.pool_closed) continue;
        _ = app.shm_pool.header.flags.fetchOr(zabi.shm_pool.ShmWakeFlags.DAEMON_SLEEPING, .seq_cst);
        if ((app.shm_pool.header.flags.load(.seq_cst) & zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING) != 0) pending = true;
    }
    return pending;
}

pub fn clearDrainShardSleep(shard_idx: u16) void {
    if (shard_idx >= MAX_SHARDS) return;
    const lock = &shared.drain_apps_locks[shard_idx];
    lock.lock();
    defer lock.unlock();
    for (shared.drain_apps[shard_idx]) |entry| {
        const app = entry orelse continue;
        if (!app.has_shm_pool or app.pool_closed) continue;
        _ = app.shm_pool.header.flags.fetchAnd(~zabi.shm_pool.ShmWakeFlags.DAEMON_SLEEPING, .seq_cst);
    }
}

/// P0-WAKE-DIRECT: 返回指定 drain_shard 对应的 app tx_efd，供 IO worker
/// 阻塞 poll 直接监听，消灭 app→UDS worker→noteAppTxReady→ready_efd 多跳
/// 唤醒链。当前部署每 shard 至多 1 个活跃 app；多 app 时返回第一个。
/// 返回 -1 表示无可用 app（未注册或已停止）。
pub fn getShardAppTxEfd(shard_idx: u16) i32 {
    if (shard_idx >= MAX_SHARDS) return -1;
    const lock = &shared.drain_apps_locks[shard_idx];
    lock.lock();
    defer lock.unlock();
    for (shared.drain_apps[shard_idx]) |entry| {
        const app = entry orelse continue;
        if (app.stopping.load(.acquire)) continue;
        if (app.tx_efd != -1) return app.tx_efd;
    }
    return -1;
}

pub fn syncDrainAppSleeping(app: *App) void {
    const shard = app.drain_shard;
    if (shard >= MAX_SHARDS) return;
    if (!app.has_shm_pool or app.pool_closed) return;
    if (sched.flags.shard_sleeping[shard].load(.seq_cst)) {
        _ = app.shm_pool.header.flags.fetchOr(zabi.shm_pool.ShmWakeFlags.DAEMON_SLEEPING, .seq_cst);
    }
}

/// 为一个 TX drain shard 保留活跃 App，且不触碰 app_registry.registry.global_apps_lock。
/// 调用方为每个返回条目持有一个生产者引用。
pub fn retainDrainApps(shard: u16, out: []*App) usize {
    if (shard >= MAX_SHARDS) return 0;
    const lock = &shared.drain_apps_locks[shard];
    lock.lock();
    defer lock.unlock();
    var count: usize = 0;
    for (shared.drain_apps[shard]) |entry| {
        if (count >= out.len) break;
        const app = entry orelse continue;
        if (app.retainProducer()) {
            out[count] = app;
            count += 1;
        }
    }
    return count;
}

pub fn clearDrainApps() void {
    for (0..MAX_SHARDS) |shard| {
        shared.drain_apps_locks[shard].lock();
        const retiring = &shared.drain_app_retiring[shard];
        const readers = &shared.drain_app_readers[shard];
        retiring.store(true, .seq_cst);
        while (readers.load(.acquire) != 0) std.atomic.spinLoopHint();
        shared.drain_apps[shard] = [_]?*App{null} ** MAX_DRAIN_APPS;
        for (&shared.drain_app_scan_slots[shard]) |*slot| slot.store(null, .release);
        shared.drain_app_scan_count[shard].store(0, .release);
        retiring.store(false, .release);
        shared.drain_apps_locks[shard].unlock();
    }
}

test "state: per-shard drain App registry snapshots and removes without global registry" {
    const MpscQueue = @import("../../runtime/core/mpsc_queue.zig").MpscQueue;
    var app = App{
        .app_id = 501,
        .drain_shard = 7,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
    }

    try addDrainApp(&app);
    defer removeDrainApp(&app);
    try addDrainApp(&app);

    var snapshot: [MAX_DRAIN_APPS]*App = undefined;
    const count = retainDrainApps(7, &snapshot);
    try std.testing.expectEqual(@as(usize, 1), count);
    try std.testing.expectEqual(&app, snapshot[0]);
    snapshot[0].releaseProducer();

    removeDrainApp(&app);
    try std.testing.expectEqual(@as(usize, 0), retainDrainApps(7, &snapshot));
}

/// UDS 线程是唯一的 App 交付消费者。它通过该队列把成功的
/// 发布/唤醒结果返回给连接所属 shard。
pub fn tryEnqueueDeliveryAck(shard_idx: u16, ack: DeliveryAck) bool {
    if (shard_idx >= MAX_SHARDS) return false;
    if (!shared.delivery_acks[shard_idx].tryPush(ack)) return false;
    sched.flags.hot[shard_idx].delivery_ack_pending.store(true, .release);
    return true;
}

pub fn dequeueDeliveryAck(shard_idx: u16) ?DeliveryAck {
    if (shard_idx >= MAX_SHARDS) return null;
    return shared.delivery_acks[shard_idx].pop();
}

pub fn hasDeliveryAcks(shard_idx: u16) bool {
    if (shard_idx >= MAX_SHARDS) return false;
    // 每 shard 热行标志（与 retry/tx 标志同 cache line），避免每轮读
    // 590KB 步长的大队列 count 字段。
    return sched.flags.hot[shard_idx].delivery_ack_pending.load(.acquire);
}

/// 消费型门控：swap 取走待处理标志后由调用方排空队列；
/// 若 budget 耗尽仍有积压，调用方须重新 markDeliveryAckWork。
pub fn takeDeliveryAckWork(shard_idx: u16) bool {
    if (shard_idx >= MAX_SHARDS) return false;
    const pending = &sched.flags.hot[shard_idx].delivery_ack_pending;
    // load-first：无 ack 的轮次只读 bool，避免每轮 lock RMW（swap）。
    if (!pending.load(.acquire)) return false;
    return pending.swap(false, .acq_rel);
}

pub fn markDeliveryAckWork(shard_idx: u16) void {
    if (shard_idx < MAX_SHARDS) sched.flags.hot[shard_idx].delivery_ack_pending.store(true, .release);
}

/// 拆除在生产停止后排他地拥有已停止的 App。已入队的数据描述符
/// 尚未到达 App，因此其 buffer 必须在取消映射 pool 前
/// 归还。
pub fn releaseUndeliveredAppEvents(app: *App) void {
    if (app.delivery_pending) |item| {
        if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
        app.delivery_pending = null;
    }
    for (app.delivery_retry[0..app.delivery_retry_count]) |item| {
        if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
    }
    app.delivery_retry_count = 0;
    // 唤醒/ack 待处理描述符已在 RX ring 中可见，并在拆除期间
    // 由 App.drainCommittedRxBuffers 释放。
    app.delivery_wake_pending = null;
    app.delivery_ack_pending = null;
    while (app.delivery_queue.pop()) |item| {
        if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
    }
}

pub fn closeTxEpollDuplicates() void {
    for (&conn.tables.conn_tx_epoll_fds, 0..) |*fds, shard_idx| {
        for (fds, 0..) |*fd, local_id| {
            if (fd.* != -1) _ = std.os.linux.close(fd.*);
            fd.* = -1;
            conn.tables.conn_tx_epoll_registered[shard_idx][local_id] = false;
        }
    }
    var app_it = conn.tables.app_tx_epoll_fd_slots.iterator();
    while (app_it.next()) |entry| {
        _ = std.os.linux.close(entry.key_ptr.*);
    }
    // 释放哈希底层堆缓冲并重置为空可用 map（而非 clearRetainingCapacity）。
    // 守护进程单次 start/stop 时二者等价；库嵌入/进程内反复重启场景下，
    // 保留容量会在每次 stop 后残留 peak-capacity 的分配。deinit 后紧跟 init
    // 使 map 保持“空但有效”，后续 start() 无需重新初始化即可安全使用。
    conn.tables.app_tx_epoll_fd_slots.deinit();
    conn.tables.app_tx_epoll_fd_slots = @TypeOf(conn.tables.app_tx_epoll_fd_slots).init(std.heap.c_allocator);
    conn.tables.app_tx_epoll_source_slots.deinit();
    conn.tables.app_tx_epoll_source_slots = @TypeOf(conn.tables.app_tx_epoll_source_slots).init(std.heap.c_allocator);
    conn.tables.tx_epoll_fd_slots.deinit();
    conn.tables.tx_epoll_fd_slots = @TypeOf(conn.tables.tx_epoll_fd_slots).init(std.heap.c_allocator);
    conn.tables.tx_epoll_registry_dirty.store(false, .release);
}

pub fn markTxEpollRegistryDirty() void {
    conn.tables.tx_epoll_registry_dirty.store(true, .release);
    retry_wake.signalEventFd(retry_wake.shared.retry_wake_fd, "tx_epoll dirty wake");
}

pub fn takeTxEpollRegistryDirty() bool {
    if (!conn.tables.tx_epoll_registry_dirty.load(.acquire)) return false;
    return conn.tables.tx_epoll_registry_dirty.swap(false, .acq_rel);
}

// writeEventFd / drainEventFd 见 tx_schedule.zig。

/// rx_efd 写入结果：ok=成功，retry=计数器满需重试，dropped=efd 已失效应丢弃。
pub const RxEfdWriteResult = enum { ok, retry, dropped };

/// 写 rx_efd 唤醒 app。关键区别对待错误：（P0-STALL-FIX 2026-08-01）
/// - EAGAIN: eventfd 计数器满（app 未及时 drain），保留条目下轮重试
/// - 其他（EBADF/EPIPE/EINVAL）: 连接关闭时栈侧已 close 该 fd，条目里的
/// rx_efd 是残留旧值，应丢弃。
pub fn writeRxEfd(item: app_mod.DeliveryItem) RxEfdWriteResult {
    const one: u64 = 1;
    const rc = std.os.linux.write(item.rx_efd, @ptrCast(&one), @sizeOf(u64));
    switch (std.os.linux.errno(rc)) {
        .SUCCESS => return .ok,
        .AGAIN => return .retry,
        else => return .dropped,
    }
}

pub fn initAdaptivePollWake() void {
    if (std.c.getenv("ZLSTACK_ADAPTIVE_POLL_WAKE")) |val| {
        const span = std.mem.span(val);
        if (std.mem.eql(u8, span, "1") or std.mem.eql(u8, span, "true")) {
            shared.g_adaptive_poll_wake.store(true, .release);
            std.log.info("[IPC] Adaptive poll wake enabled (0-syscall eventfd skip active)", .{});
        }
    }
}

/// need_wakeup 判定（P1-PERF 2026-09-08 (Task4)，v7 改为独立睡眠槽）。
/// 每个 app worker 在睡眠/唤醒边沿只 store 自身独占 cacheline 槽位；
/// daemon 在此按 worker 读对应槽位。全部槽位为 0 表示全部 worker 都在
/// 忙轮询（未睡眠），其 epoll/drainRxRing 会自行消费已 commit 的 desc，
/// 投递路径可跳过 write(eventfd) 内核调用。
/// 多 worker 共享 pool 时 per-worker 槽位语义保证：只要目标 worker（或全局
/// 兼容槽）睡眠，就严格写对应 eventfd 唤醒，绝不遗漏。
pub fn appIsAwake(app: *App) bool {
    if (!shared.g_adaptive_poll_wake.load(.acquire)) return false;
    return !zabi.shm_pool.appSleepingAny(app.shm_pool.header, app.worker_count);
}

pub fn appIsAwakeForShard(app: *App, shard_idx: usize) bool {
    if (!shared.g_adaptive_poll_wake.load(.acquire)) return false;
    const header = app.shm_pool.header;
    const shard_count: usize = header.shard_count;
    const worker_count: usize = app.worker_count;
    if (worker_count == 0 or shard_count == 0 or worker_count > shard_count or
        worker_count > zabi.shm_pool.ShmWakeFlags.MAX_SLEEP_WORKERS)
    {
        return appIsAwake(app);
    }
    // Stage3-①: 与 App.rxEfdForShard 共用同一映射，禁止漂移。
    const target_worker = App.workerRxTargetIndex(shard_count, worker_count, shard_idx);
    if (target_worker >= zabi.shm_pool.MAX_SLEEP_WORK_SLOTS) return appIsAwake(app);
    return !zabi.shm_pool.appSleepingFor(header, target_worker);
}

pub fn appDeliveryAwake(app: *App, shard_idx: usize, rx_efd: i32) bool {
    // Stage3-①: 共享 rx_efd 或本 shard 归属 worker 的 per-worker efd 均按
    // per-worker 睡眠槽判定（映射公式一致），per-conn legacy fd 沿用全局判定。
    if (app.rx_efd >= 0 and (rx_efd == app.rx_efd or rx_efd == app.rxEfdForShard(shard_idx))) return appIsAwakeForShard(app, shard_idx);
    return appIsAwake(app);
}

// drainEventFd 见 tx_schedule.zig。

// ── per-app TX 调度槽操作见 tx_schedule.zig ──
pub const scheduleForLocked = ts.scheduleForLocked;
pub const clearAppTxSchedule = ts.clearAppTxSchedule;
pub const noteAppTxReady = ts.noteAppTxReady;
pub const appTxScheduled = ts.appTxScheduled;
pub const TxScheduleTake = ts.TxScheduleTake;
pub const takeTxSchedule = ts.takeTxSchedule;
pub const restoreTxSchedule = ts.restoreTxSchedule;
pub const appPendingTxHead = ts.appPendingTxHead;
pub const setAppPendingTxHead = ts.setAppPendingTxHead;
pub const clearAppPendingTxHead = ts.clearAppPendingTxHead;
pub const setAppTxScheduled = ts.setAppTxScheduled;

/// 在控制面清理后调用。对活跃 app 列表做指针比较即使
/// App 已释放也安全；不会解引用过期指针。
pub fn pruneStoppedTxSchedules() void {
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    for (0..MAX_APPS) |i| txd.tables.tx_schedule_locks[i].lock();
    defer for (0..MAX_APPS) |i| txd.tables.tx_schedule_locks[i].unlock();
    for (&txd.tables.tx_schedules) |*schedule| {
        const app = schedule.app orelse continue;
        var is_live = false;
        for (app_registry.registry.global_apps.items) |live_app| {
            if (live_app == app) {
                is_live = true;
                break;
            }
        }
        if (!is_live) schedule.* = .{};
    }
}

// ── 目标 shard 派发队列入队/出队/唤醒见 tx_schedule.zig ──
pub const tryEnqueueTx = ts.tryEnqueueTx;
pub const tryEnqueueTxNoWake = ts.tryEnqueueTxNoWake;
pub const flushTxWakes = ts.flushTxWakes;
pub const dequeueTx = ts.dequeueTx;
pub const targetTxReady = ts.targetTxReady;
pub const txQueueDepth = ts.txQueueDepth;

test "state: TX schedule slots are isolated across concurrent app IDs and reusable" {
    defer deinitTxDispatches();
    const Runner = struct {
        fn run(app: *App) void {
            for (0..1000) |_| {
                const lock = txScheduleLockFor(app);
                lock.lock();
                const schedule = scheduleForLocked(app, true) orelse unreachable; // unreachable-proof: app_id 1..MAX_APPS are consecutive, so each test thread maps to a distinct txd.tables.tx_schedules slot
                schedule.scheduled = true;
                lock.unlock();
            }
        }
    };
    const storage = try std.testing.allocator.alloc(App, MAX_APPS + 1);
    defer std.testing.allocator.free(storage);
    const apps = storage[0..MAX_APPS];
    var threads: [MAX_APPS]std.Thread = undefined;
    for (apps, 0..) |*app, i| {
        app.app_id = @intCast(i + 1);
        threads[i] = try std.Thread.spawn(.{}, Runner.run, .{app});
    }
    for (&threads) |*thread| thread.join();
    for (apps) |*app| try std.testing.expect(appTxScheduled(app));
    const replacement = &storage[MAX_APPS];
    replacement.app_id = apps[0].app_id;
    {
        const lock = txScheduleLockFor(replacement);
        lock.lock();
        defer lock.unlock();
        try std.testing.expect(scheduleForLocked(replacement, true) == null);
    }
    clearAppTxSchedule(&apps[0]);
    Runner.run(replacement);
    try std.testing.expect(appTxScheduled(replacement));
    for (apps[1..]) |*app| try std.testing.expect(appTxScheduled(app));
}

test "state: noteAppTxReady wakes only the app drain shard" {
    const MpscQueue = @import("../../runtime/core/mpsc_queue.zig").MpscQueue;
    var app = App{
        .app_id = 4,
        .drain_shard = 2,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 64),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
    }
    defer deinitTxDispatches(); // 复位 txd.tables.tx_schedules / sched.flags.tx_work_pending / counters

    for (&sched.flags.hot) |*h| h.tx_work_pending.store(false, .release);
    noteAppTxReady(&app);
    // 只设置 app.drain_shard 的唤醒标志，其他 shard 不被污染
    try std.testing.expect(sched.flags.hot[2].tx_work_pending.load(.acquire));
    try std.testing.expect(!sched.flags.hot[0].tx_work_pending.load(.acquire));
    try std.testing.expect(!sched.flags.hot[1].tx_work_pending.load(.acquire));
    try std.testing.expect(appTxScheduled(&app));
    // 合并语义：重复通知保持 flag 与 scheduled 状态
    noteAppTxReady(&app);
    try std.testing.expect(sched.flags.hot[2].tx_work_pending.load(.acquire));
    try std.testing.expect(appTxScheduled(&app));

    // 消费者在扫描前取走旧通知。扫描期间的新生产者
    // 通知必须同时保留调度与位就绪。
    try std.testing.expect(sched.flags.hot[2].tx_work_pending.swap(false, .acq_rel));
    try std.testing.expect(takeTxSchedule(&app, false) != null);
    noteAppTxReady(&app);
    try std.testing.expect(sched.flags.hot[2].tx_work_pending.load(.acquire));
    try std.testing.expect(appTxScheduled(&app));
}

test "state: setAppTxScheduled routes wake to the app drain shard" {
    const MpscQueue = @import("../../runtime/core/mpsc_queue.zig").MpscQueue;
    var app = App{
        .app_id = 6,
        .drain_shard = 3,
        .pid = 0,
        .socket_fd = -1,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 64),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
    }
    defer deinitTxDispatches();

    for (&sched.flags.hot) |*h| h.tx_work_pending.store(false, .release);
    // 生产路径先经 noteAppTxReady 创建 schedule 条目
    noteAppTxReady(&app);
    for (&sched.flags.hot) |*h| h.tx_work_pending.store(false, .release);
    setAppTxScheduled(&app, true);
    try std.testing.expect(sched.flags.hot[3].tx_work_pending.load(.acquire));
    try std.testing.expect(!sched.flags.hot[0].tx_work_pending.load(.acquire));
    // pending_head 恢复路径同样路由到 drain shard
    setAppPendingTxHead(&app, .{ .app = &app, .desc = .{ .conn_id = 0, .buf_index = 1, .offset = 0, .len = 0, .flags = 0 } });
    try std.testing.expect(sched.flags.hot[3].tx_work_pending.load(.acquire));
    try std.testing.expect(appPendingTxHead(&app) != null);
}

test "state: retained app lookup respects owner and stopping barrier" {
    var app: App = undefined;
    app.socket_fd = std.math.maxInt(i32);
    app.uds_worker_id = 2;
    app.producer_refs = std.atomic.Value(u32).init(0);
    app.stopping = std.atomic.Value(bool).init(false);
    app_registry.registry.global_apps_lock.lock();
    app_registry.registry.global_apps.append(std.heap.c_allocator, &app) catch |err| {
        app_registry.registry.global_apps_lock.unlock();
        return err;
    };
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        for (app_registry.registry.global_apps.items, 0..) |entry, index| {
            if (entry == &app) {
                _ = app_registry.registry.global_apps.swapRemove(index);
                break;
            }
        }
        app_registry.registry.global_apps_lock.unlock();
    }
    try std.testing.expect(retainAppByFdOnWorker(1, app.socket_fd) == null);
    const retained = retainAppByFdOnWorker(2, app.socket_fd) orelse return error.TestUnexpectedResult;
    try std.testing.expect(retained == &app);
    try std.testing.expect(app.beginStopping());
    try std.testing.expect(retainAppByFdOnWorker(2, app.socket_fd) == null);
    retained.releaseProducer();
    app.waitForProducers();
}
