//! Physical RX 缓冲回收状态机（physical_rx_reclaim）。
//
// 从 app_runtime_worker.zig 提取的 PhysicalRxReclaim 状态机及相关回调：
// - PhysicalRxReclaim 结构体（QueueOwner 侧边车）
// - 溢出/退役/隔离/终结回收状态机
// - physicalRxCallback* / publishPhysicalRxCallbackLocked 回调发布
//
// 这些函数接收 *AppRuntimeWorker 参数，通过懒加载 @import 避免循环依赖
//（与 runtime_tx.zig 相同模式）。app_runtime_worker.zig 的同名方法变为薄委托。
const std = @import("std");
const zlink = @import("zlink");
const worker_mod = @import("../app/app_runtime_worker.zig");
const queue_runtime_mod = @import("../app/app_io_lane.zig");

pub const PhysicalRxReclaimState = enum(u8) { armed, queued, reclaiming, reclaimed, quarantined };

pub const PhysicalRxReclaim = struct {
    /// AppIoLane 兼容包装使用的私有桥接。它是
    /// 首字段，使包装仅在 worker 发布已认领标记后
    /// 才可调用；PacketBuf 的 ABI 保持不变。
    callback_bridge: queue_runtime_mod.PhysicalRxCallbackBridge = undefined,
    owner: *worker_mod.AppRuntimeWorker,
    engine: *zlink.Engine,
    packet: *zlink.buffer.PacketBuf,
    owner_core: u16 = 0,
    /// 当前逻辑租约队列见证。它与
    /// physical_queue 不同：移交可能改变逻辑队列元数据，而
    /// 同一 QueueOwner 仍负责池回收。
    lease_queue: u32 = 0,
    lease_generation: u32 = 0,
    lease_id: u64 = 0,
    physical_queue: u32 = 0,
    /// 直连 AF_XDP RX 包由 UMEM 支持，而非 zlink
    /// Engine 池。保留 backend 回调契约，使终端
    /// 回收能经由 QueueOwner 返回 UMEM 地址。
    backend_free_cb: ?*const fn (*zlink.buffer.PacketBuf) void = null,
    backend_free_ctx: ?*anyopaque = null,
    backend_completion_cb: ?*const fn (*zlink.buffer.PacketBuf) void = null,
    next: ?*PhysicalRxReclaim = null,
    state: std.atomic.Value(u8) = .init(@intFromEnum(PhysicalRxReclaimState.armed)),
    /// PacketBuf 回调入口读者。全局回调入口锁
    /// 保护初始 free_ctx 加载；此计数保护 sidecar
    /// 在加载后至回调返回期间。
    callback_readers: std.atomic.Value(u32) = .init(0),
    /// 保护回调到属主的移交过程。回调在释放此
    /// pin 之前先清除 PacketBuf 上下文，因此属主
    /// 不会在兼容调用方从回调返回期间
    /// 释放或复用该包。
    callback_in_progress: std.atomic.Value(u32) = .init(0),
    /// 当前位于 AppIoLane 兼容包装内部的
    /// 回调调用数。这些 pin 仅由桥接在包装从 ABI 回调
    /// 返回后才释放。
    callback_wrapper_pending: std.atomic.Value(u32) = .init(0),
};

/// 在持有全局入口锁时发布一次普通 RX 回调。
/// 辅助函数在释放锁前获取读者/进行中 pin，
/// 因此 QueueOwner 无法在上下文校验与
/// 回调发布之间销毁 sidecar。
pub fn publishPhysicalRxCallbackLocked(buf: *zlink.buffer.Buffer, work: *PhysicalRxReclaim, lock_idx: usize) void {
    const owner = work.owner;
    _ = owner.physical_rx_callback_refs.fetchAdd(1, .acq_rel);
    _ = work.callback_readers.fetchAdd(1, .acq_rel);
    _ = work.callback_in_progress.fetchAdd(1, .acq_rel);
    const claimed = work.state.cmpxchgStrong(
        @intFromEnum(PhysicalRxReclaimState.armed),
        @intFromEnum(PhysicalRxReclaimState.queued),
        .acq_rel,
        .acquire,
    ) == null;
    const packet_matches = work.packet == @as(*zlink.buffer.PacketBuf, @ptrCast(buf));
    const sidecar_entry_matches = buf.free_ctx == @as(?*anyopaque, @ptrCast(work));
    if (claimed and (!packet_matches or !sidecar_entry_matches)) {
        // 不要让成功认领但未认证的 sidecar
        // 停留在排队状态。保留该义务，且绝不在见证
        // 不匹配时修改当前 PacketBuf 字段。
        quarantinePhysicalRxReclaimLocked(owner, work);
    } else if (claimed) {
        // QueueOwner 必须在任何池路径再次调用此回调前
        // 观察到已发布的工作。保持 free_ctx 作为活动
        // sidecar 见证，但仅在锁下清除回调入口。
        buf.free_cb = null;
    }
    queue_runtime_mod.unlockPhysicalRxIndex(lock_idx);

    defer {
        // 使 worker 生命周期 pin 贯穿整个直接
        // 回调返回过程。兼容包装的独立 pin 由
        // physicalRxCallbackWrapperDone 在此块之后释放。
        _ = work.callback_in_progress.fetchSub(1, .acq_rel);
        _ = work.callback_readers.fetchSub(1, .acq_rel);
        // P0-PERF：仅当确有已退役 sidecar 待回收时才获取锁。
        // 稳定流量期间 physical_rx_retired 为 null，消除 100% 的退出锁！
        if (@atomicLoad(?*PhysicalRxReclaim, &owner.physical_rx_retired, .acquire) != null) {
            const exit_idx = queue_runtime_mod.lockPhysicalRxForBuffer(@intFromPtr(buf));
            reapRetiredPhysicalRxLocked(owner);
            queue_runtime_mod.unlockPhysicalRxIndex(exit_idx);
        }
        _ = owner.physical_rx_callback_refs.fetchSub(1, .acq_rel);
    }

    if (!claimed) return;
    if (!packet_matches or !sidecar_entry_matches) {
        std.log.err("physicalRxFreeCallback: reclaim sidecar packet witness mismatch; sidecar quarantined", .{});
        return;
    }

    if (!owner.pending_physical_rx.push(work)) {
        // 回调契约不提供失败返回。将
        // sidecar 权威保留在属主本地溢出表中；只有
        // 在 QueueOwner 执行保护下运行的
        // processPendingPhysicalRx 才可变更底层池。
        enqueuePhysicalRxOverflow(owner, work);
    }
}

/// 在回调入口本身已清除后，从兼容释放重入
/// 普通 RX 回调。直到 QueueOwner 回收前，free_ctx 仍是活动
/// sidecar 见证，因此重复释放仍保持
/// 一次性，绝不落入直接池变更。
pub fn releasePhysicalRxPacket(self: *worker_mod.AppRuntimeWorker, buf: *zlink.buffer.Buffer) bool {
    const lock_idx = queue_runtime_mod.lockPhysicalRxForBuffer(@intFromPtr(buf));
    const work = if (buf.free_ctx) |ctx|
        @as(*PhysicalRxReclaim, @ptrCast(@alignCast(ctx)))
    else {
        queue_runtime_mod.unlockPhysicalRxIndex(lock_idx);
        return false;
    };
    if (work.owner != self or
        work.packet != @as(*zlink.buffer.PacketBuf, @ptrCast(buf)) or
        work.state.load(.acquire) == @intFromEnum(PhysicalRxReclaimState.reclaimed))
    {
        queue_runtime_mod.unlockPhysicalRxIndex(lock_idx);
        return false;
    }
    publishPhysicalRxCallbackLocked(buf, work, lock_idx);
    return true;
}

/// 回收本地 backend RX scratch 路径分配的包。此
/// 回调有意与 crossCoreFreeCallback 分离：scratch
/// 包是普通队列本地 RX 缓冲，没有 detached 账本
/// sidecar 需解析。它只发布回收请求；物理
/// QueueOwner 在 processPendingPhysicalRx 中执行池变更。
pub fn physicalRxFreeCallback(buf: *zlink.buffer.Buffer) void {
    // P0-PERF：64 路条带自旋锁防止跨 worker 伪共享，
    // 并消除 95%+ 的包回收竞争。
    const lock_idx = queue_runtime_mod.lockPhysicalRxForBuffer(@intFromPtr(buf));
    const work = if (buf.free_ctx) |ctx|
        @as(*PhysicalRxReclaim, @ptrCast(@alignCast(ctx)))
    else {
        queue_runtime_mod.unlockPhysicalRxIndex(lock_idx);
        std.log.err("physicalRxFreeCallback: ordinary RX packet has no reclaim sidecar", .{});
        return;
    };
    publishPhysicalRxCallbackLocked(buf, work, lock_idx);
}

/// 为一次 AppIoLane 兼容包装获取属主/sidecar pin。
/// 此 pin 与回调读者 pin 分离：直接回调可能
/// 并发运行，而包装在 ABI 回调返回后仍需 free_ctx
/// 进行最终桥接调用。
pub fn physicalRxCallbackWrapperBegin(buf: *zlink.buffer.Buffer, ctx: *anyopaque) bool {
    // AppIoLane 在持有共享回调入口锁时调用此桥接。
    // 将解引用保留在该临界区内，可防止
    // sidecar 在桥接查找与 pin 之间被销毁。
    const work = @as(*PhysicalRxReclaim, @ptrCast(@alignCast(ctx)));
    if (work.packet != @as(*zlink.buffer.PacketBuf, @ptrCast(buf)) or
        buf.free_ctx != ctx or
        work.state.load(.acquire) == @intFromEnum(PhysicalRxReclaimState.reclaimed))
        return false;
    const owner = work.owner;
    _ = owner.physical_rx_callback_refs.fetchAdd(1, .acq_rel);
    _ = work.callback_wrapper_pending.fetchAdd(1, .acq_rel);
    return true;
}

/// 在包装完成 PacketBuf 字段访问后释放一次
/// AppIoLane 兼容包装 pin。只要 callback_wrapper_pending
/// 非零，sidecar 就不会被回收。
pub fn physicalRxCallbackWrapperDone(buf: *zlink.buffer.Buffer, ctx: *anyopaque) void {
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    const work = @as(*PhysicalRxReclaim, @ptrCast(@alignCast(ctx)));
    if (work.packet != @as(*zlink.buffer.PacketBuf, @ptrCast(buf)) or
        work.callback_wrapper_pending.load(.acquire) == 0)
    {
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        return;
    }
    const owner = work.owner;
    _ = work.callback_wrapper_pending.fetchSub(1, .acq_rel);
    // 保持与终端回收及退役回收相同的加锁顺序。
    // 在此包装 pin 移除且回收观察到更新计数之前，
    // 任何回调都不能开始新的 free_ctx 加载。
    reapRetiredPhysicalRxLocked(owner);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
    _ = owner.physical_rx_callback_refs.fetchSub(1, .acq_rel);
}

/// owner 本地 physical RX 溢出队列:lock/head 由 enqueue/pop 持锁维护,
/// hint 为无锁空判定提示(热路径免锁读取,避免每轮 drive 加锁)。
pub const PhysicalRxOverflowQueue = struct {
    lock: @import("../../ipc/uds/app.zig").Mutex = .{},
    head: ?*PhysicalRxReclaim = null,
    hint: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
};

pub fn enqueuePhysicalRxOverflow(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    self.physical_rx_overflow.lock.lock();
    work.next = self.physical_rx_overflow.head;
    self.physical_rx_overflow.head = work;
    self.physical_rx_overflow.hint.store(true, .release);
    self.physical_rx_overflow.lock.unlock();
}

pub fn popPhysicalRxOverflow(self: *worker_mod.AppRuntimeWorker) ?*PhysicalRxReclaim {
    self.physical_rx_overflow.lock.lock();
    defer self.physical_rx_overflow.lock.unlock();
    const work = self.physical_rx_overflow.head orelse return null;
    self.physical_rx_overflow.head = work.next;
    self.physical_rx_overflow.hint.store(self.physical_rx_overflow.head != null, .release);
    work.next = null;
    return work;
}

pub fn physicalRxOverflowEmpty(self: *worker_mod.AppRuntimeWorker) bool {
    if (!self.physical_rx_overflow.hint.load(.acquire)) return true;
    self.physical_rx_overflow.lock.lock();
    defer self.physical_rx_overflow.lock.unlock();
    const empty = self.physical_rx_overflow.head == null;
    if (empty) self.physical_rx_overflow.hint.store(false, .release);
    return empty;
}

pub fn appendRetiredPhysicalRxLocked(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    // 调用方必须持有 physical_rx_callback_entry_lock。将
    // 终端 sidecar 保留在此列表，可防止迟到回调加载
    // 已释放的 free_ctx 存储。见证不匹配的 sidecar 使用同一
    // 列表，但保持隔离，直到 QueueOwner 认证后续
    // 回收尝试。
    self.physical_rx_retired_lock.lock();
    work.next = self.physical_rx_retired;
    self.physical_rx_retired = work;
    self.physical_rx_retired_lock.unlock();
}

pub fn reapRetiredPhysicalRxLocked(self: *worker_mod.AppRuntimeWorker) void {
    // 调用方必须持有 physical_rx_callback_entry_lock。
    self.physical_rx_retired_lock.lock();
    var cursor: *?*PhysicalRxReclaim = &self.physical_rx_retired;
    while (cursor.*) |item| {
        const state = item.state.load(.acquire);
        if (state == @intFromEnum(PhysicalRxReclaimState.reclaimed) and
            item.callback_readers.load(.acquire) == 0 and
            item.callback_in_progress.load(.acquire) == 0 and
            item.callback_wrapper_pending.load(.acquire) == 0)
        {
            cursor.* = item.next;
            self.allocator.destroy(item);
        } else {
            cursor = &item.next;
        }
    }
    self.physical_rx_retired_lock.unlock();
}

pub fn reapRetiredPhysicalRx(self: *worker_mod.AppRuntimeWorker) void {
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    reapRetiredPhysicalRxLocked(self);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
}

pub fn finishPhysicalRxReclaimLocked(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) bool {
    // 调用方必须持有 physical_rx_callback_entry_lock。
    // 已加载 free_ctx 的回调要么已拥有读者 pin，要么
    // 在加载前被阻塞；两种情况都不允许销毁 sidecar。
    work.state.store(@intFromEnum(PhysicalRxReclaimState.reclaimed), .release);
    const callback_idle = work.callback_readers.load(.acquire) == 0 and
        work.callback_in_progress.load(.acquire) == 0 and
        work.callback_wrapper_pending.load(.acquire) == 0;
    if (!callback_idle) {
        appendRetiredPhysicalRxLocked(self, work);
        return false;
    }
    return true;
}

pub fn finishPhysicalRxReclaim(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    // 在同一回调入口临界区内发布终端状态、退役列表
    // 与读者测试。在清除字段前认证精确
    // sidecar，使复用的 PacketBuf 占用者绝不会被
    // 此陈旧回收记录修改。
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    if (work.packet.free_ctx != @as(?*anyopaque, @ptrCast(work))) {
        quarantinePhysicalRxReclaimLocked(self, work);
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        return;
    }
    work.packet.free_cb = null;
    work.packet.completion_cb = null;
    work.packet.free_ctx = null;
    const destroy_now = finishPhysicalRxReclaimLocked(self, work);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
    if (destroy_now) self.allocator.destroy(work);
    _ = self.physical_rx_refs.fetchSub(1, .acq_rel);
}

pub fn quarantinePhysicalRxReclaimLocked(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    // 调用方必须持有 physical_rx_callback_entry_lock。这是
    // 可保留、可重试的终端错误，而非成功回收。
    work.state.store(@intFromEnum(PhysicalRxReclaimState.quarantined), .release);
    appendRetiredPhysicalRxLocked(self, work);
}

pub fn quarantinePhysicalRxReclaim(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    quarantinePhysicalRxReclaimLocked(self, work);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
    std.log.err(
        "physical RX reclaim quarantined after owner witness mismatch queue={} recorded_core={} recorded_physical_queue={} physical reclaim obligation retained for retry",
        .{ self.queue_id, work.owner_core, work.physical_queue },
    );
}

/// 仅在记录的 QueueOwner 上重试被隔离的工作。当记录的
/// engine/属主见证恢复且 PacketBuf 仍指向该精确
/// sidecar 时，重试才有效。零引用包已完成
/// 物理回收；它被退役而不触碰当前
/// 占用者，而正引用包返回正常的
/// QueueOwner 回收状态机。
pub fn retryQuarantinedPhysicalRx(self: *worker_mod.AppRuntimeWorker) void {
    var retry_head: ?*PhysicalRxReclaim = null;
    var zero_ref_count: usize = 0;

    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    self.physical_rx_retired_lock.lock();
    var cursor: *?*PhysicalRxReclaim = &self.physical_rx_retired;
    while (cursor.*) |item| {
        if (item.state.load(.acquire) != @intFromEnum(PhysicalRxReclaimState.quarantined) or
            item.callback_readers.load(.acquire) != 0 or
            item.callback_in_progress.load(.acquire) != 0 or
            item.callback_wrapper_pending.load(.acquire) != 0)
        {
            cursor = &item.next;
            continue;
        }

        const packet = item.packet;
        if (@atomicLoad(u16, &packet.refcnt, .acquire) == 0) {
            // slab 义务已关闭。仅清除精确匹配的
            // sidecar 条目；不同/null 条目属于当前
            // 占用者，不得触碰。
            if (packet.free_ctx == @as(?*anyopaque, @ptrCast(item))) {
                packet.free_cb = null;
                packet.free_ctx = null;
                packet.completion_cb = null;
            }
            item.state.store(@intFromEnum(PhysicalRxReclaimState.reclaimed), .release);
            zero_ref_count += 1;
            cursor = &item.next;
            continue;
        }

        if (self.protocolEngine() != item.engine or
            item.physical_queue != self.queue_id or
            packet.owner_core != item.owner_core or
            packet.free_ctx != @as(?*anyopaque, @ptrCast(item)))
        {
            cursor = &item.next;
            continue;
        }

        // 在返回正常队列前移除。finishPhysicalRx-
        // Reclaim 可能再次追加此工作，因此若留在退役
        // 列表中会造成重复的 sidecar 链接。
        cursor.* = item.next;
        item.next = retry_head;
        retry_head = item;
        item.state.store(@intFromEnum(PhysicalRxReclaimState.queued), .release);
    }
    self.physical_rx_retired_lock.unlock();
    reapRetiredPhysicalRxLocked(self);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();

    var remaining = retry_head;
    while (remaining) |item| {
        remaining = item.next;
        item.next = null;
        if (!processPhysicalRxWork(self, item)) enqueuePhysicalRxOverflow(self, item);
    }
    for (0..zero_ref_count) |_| _ = self.physical_rx_refs.fetchSub(1, .acq_rel);
}

pub fn destroyRetiredPhysicalRx(self: *worker_mod.AppRuntimeWorker) void {
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    self.physical_rx_retired_lock.lock();
    var work = self.physical_rx_retired;
    self.physical_rx_retired = null;
    self.physical_rx_retired_lock.unlock();
    while (work) |item| {
        work = item.next;
        if (item.state.load(.acquire) == @intFromEnum(PhysicalRxReclaimState.reclaimed) and
            item.callback_readers.load(.acquire) == 0 and
            item.callback_in_progress.load(.acquire) == 0 and
            item.callback_wrapper_pending.load(.acquire) == 0)
        {
            self.allocator.destroy(item);
        } else {
            // teardownReady 必须拒绝被隔离或回调活动的
            // sidecar。若未来调用方乱序调用 deinit，
            // 保持失败关闭。
            std.log.err("cannot destroy non-terminal physical RX sidecar during teardown queue={}", .{self.queue_id});
            self.physical_rx_retired_lock.lock();
            item.next = self.physical_rx_retired;
            self.physical_rx_retired = item;
            self.physical_rx_retired_lock.unlock();
        }
    }
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
}

pub fn processPhysicalRxWork(self: *worker_mod.AppRuntimeWorker, work: *PhysicalRxReclaim) bool {
    if (work.owner != self) return false;
    if (work.state.cmpxchgStrong(
        @intFromEnum(PhysicalRxReclaimState.queued),
        @intFromEnum(PhysicalRxReclaimState.reclaiming),
        .acq_rel,
        .acquire,
    ) != null) return true;

    const packet = work.packet;
    const engine = work.engine;
    if (self.protocolEngine() != engine) {
        // 物理 RX sidecar 存活期间禁止替换 Engine。
        // 在解引用 sidecar 的池前比较上下文指针，
        // 使恢复不会经由新世代释放。
        work.state.store(@intFromEnum(PhysicalRxReclaimState.queued), .release);
        return false;
    }

    if (work.physical_queue != self.queue_id or
        packet.owner_core != work.owner_core)
    {
        // PacketBuf 地址可能已被复用或重绑。记录的
        // 物理属主无法认证当前
        // 占用者，因此这是隔离——而非成功回收。
        // 保持 sidecar 及其 physical_rx_refs pin 存活；绝不
        // 销毁 free_ctx 存储或悄悄丢弃池义务。
        std.log.err(
            "physical RX reclaim owner witness mismatch queue={} packet_core={} sidecar_core={} sidecar_physical_queue={}",
            .{ self.queue_id, packet.owner_core, work.owner_core, work.physical_queue },
        );
        quarantinePhysicalRxReclaim(self, work);
        return true;
    }

    // AppIoLane 兼容清理在回调返回后立即写入
    // free_ctx = null。回调本身在释放
    // callback_in_progress 前清除上下文，因此属主可同时为
    // AppIoLane 路径与直接兼容回调路径回收。
    if (work.callback_in_progress.load(.acquire) != 0 or
        work.callback_wrapper_pending.load(.acquire) != 0)
    {
        work.state.store(@intFromEnum(PhysicalRxReclaimState.queued), .release);
        return false;
    }

    const cur_ref = @atomicLoad(u16, &packet.refcnt, .acquire);
    if (cur_ref == 0) {
        // 重复的终端观察已由属主本地路径
        // 回收。仅当回调入口仍指向此精确
        // sidecar 时才清除；否则保留隔离记录，
        // 绝不触碰可能的当前占用者。
        queue_runtime_mod.lockPhysicalRxCallbackEntry();
        if (work.callback_readers.load(.acquire) != 0 or
            work.callback_in_progress.load(.acquire) != 0 or
            work.callback_wrapper_pending.load(.acquire) != 0)
        {
            work.state.store(@intFromEnum(PhysicalRxReclaimState.queued), .release);
            queue_runtime_mod.unlockPhysicalRxCallbackEntry();
            return false;
        }
        if (packet.free_ctx != @as(?*anyopaque, @ptrCast(work))) {
            quarantinePhysicalRxReclaimLocked(self, work);
            queue_runtime_mod.unlockPhysicalRxCallbackEntry();
            std.log.err("physical RX zero-ref reclaim lost exact sidecar witness; quarantined queue={}", .{self.queue_id});
            return true;
        }
        packet.free_cb = null;
        packet.free_ctx = null;
        packet.completion_cb = null;
        const destroy_now = finishPhysicalRxReclaimLocked(self, work);
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        if (destroy_now) self.allocator.destroy(work);
        _ = self.physical_rx_refs.fetchSub(1, .acq_rel);
        return true;
    }

    if (cur_ref > 1) {
        // 所有回调/上下文与引用计数变更均与回调
        // 入口串行化。Pool.free 会递归调用回调；
        // 先消费一个共享引用，且仅在见证仍通过
        // 认证后才重新武装该精确 sidecar。
        queue_runtime_mod.lockPhysicalRxCallbackEntry();
        if (work.callback_readers.load(.acquire) != 0 or
            work.callback_in_progress.load(.acquire) != 0 or
            work.callback_wrapper_pending.load(.acquire) != 0)
        {
            work.state.store(@intFromEnum(PhysicalRxReclaimState.queued), .release);
            queue_runtime_mod.unlockPhysicalRxCallbackEntry();
            return false;
        }
        if (packet.free_ctx != @as(?*anyopaque, @ptrCast(work))) {
            quarantinePhysicalRxReclaimLocked(self, work);
            queue_runtime_mod.unlockPhysicalRxCallbackEntry();
            std.log.err("physical RX shared-ref reclaim lost exact sidecar witness; quarantined queue={}", .{self.queue_id});
            return true;
        }
        _ = @atomicRmw(u16, &packet.refcnt, .Sub, 1, .acq_rel);
        packet.free_cb = physicalRxFreeCallback;
        packet.free_ctx = @ptrCast(work);
        work.state.store(@intFromEnum(PhysicalRxReclaimState.armed), .release);
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        return true;
    }

    // 终端物理回收停留在 QueueOwner 上。清除
    // 回调读者，然后在未安装回调的情况下调用 pool.free。
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    if (work.callback_readers.load(.acquire) != 0 or
        work.callback_in_progress.load(.acquire) != 0 or
        work.callback_wrapper_pending.load(.acquire) != 0)
    {
        work.state.store(@intFromEnum(PhysicalRxReclaimState.queued), .release);
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        return false;
    }
    if (packet.free_ctx != @as(?*anyopaque, @ptrCast(work))) {
        quarantinePhysicalRxReclaimLocked(self, work);
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        std.log.err("physical RX terminal reclaim lost exact sidecar witness; quarantined queue={}", .{self.queue_id});
        return true;
    }
    packet.free_cb = null;
    packet.completion_cb = null;
    packet.free_ctx = null;
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();

    if (work.backend_free_cb) |backend_free_cb| {
        // 直连 AF_XDP RX 包不是 Engine 池分配。恢复
        // 原始 backend 回调/上下文，由其在 sidecar 锁之外
        // 执行唯一的 UMEM/FreeRing 归还。
        queue_runtime_mod.lockPhysicalRxCallbackEntry();
        packet.free_cb = backend_free_cb;
        packet.free_ctx = work.backend_free_ctx;
        packet.completion_cb = work.backend_completion_cb;
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        backend_free_cb(packet);
    } else {
        // Scratch RX 包是 Engine 池分配。其回调
        // 字段在 pool.free 前禁用，使任何回调都无法在此 sidecar
        // 终端引用转换期间重入。
        engine.pool.free(packet);
    }

    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    const destroy_now = finishPhysicalRxReclaimLocked(self, work);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
    if (destroy_now) self.allocator.destroy(work);
    _ = self.physical_rx_refs.fetchSub(1, .acq_rel);
    return true;
}

pub fn processPendingPhysicalRx(self: *worker_mod.AppRuntimeWorker) void {
    // 被隔离的见证不匹配有显式的属主侧恢复
    // 端点。在排空新发布的工作前重新校验它们，使
    // 瞬时元数据竞争不会变成永久拆除阻塞。
    retryQuarantinedPhysicalRx(self);
    while (popPhysicalRxOverflow(self)) |work| {
        if (!processPhysicalRxWork(self, work)) {
            enqueuePhysicalRxOverflow(self, work);
            return;
        }
    }

    var buf: [256]?*PhysicalRxReclaim = undefined;
    while (true) {
        const count = self.pending_physical_rx.popBatch(&buf);
        if (count == 0) break;
        for (buf[0..count], 0..) |maybe_work, index| {
            const work = maybe_work orelse continue;
            if (!processPhysicalRxWork(self, work)) {
                enqueuePhysicalRxOverflow(self, work);
                // 返回前恢复每个尚未访问的条目。
                // 池世代不匹配可重试；它不得
                // 搁置批次其余部分或对同一项空转。
                for (buf[index + 1 .. count]) |remaining| {
                    if (remaining) |item| {
                        if (!self.pending_physical_rx.push(item))
                            enqueuePhysicalRxOverflow(self, item);
                    }
                }
                return;
            }
        }
    }
}

/// 保持属主本地物理回收见证与
/// PacketBuf 当前逻辑租约化身同步。RX 移交推进
/// 逻辑租约 ID，但不改变物理 QueueOwner 或 sidecar。
pub fn syncPhysicalRxWitness(self: *worker_mod.AppRuntimeWorker, pkt: *zlink.buffer.PacketBuf) void {
    // 兼容释放可能在属主推进逻辑租约时
    // 发布回调。将此检查与回调入口及终端 sidecar
    // 销毁串行化；否则陈旧
    // free_ctx 可能在其 sidecar 退役后被强转。
    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    defer queue_runtime_mod.unlockPhysicalRxCallbackEntry();
    if (pkt.free_cb != physicalRxFreeCallback or
        pkt.completion_cb != queue_runtime_mod.physicalRxCallbackRegistrationMarker)
        return;
    const ctx = pkt.free_ctx orelse return;
    const reclaim = @as(*PhysicalRxReclaim, @ptrCast(@alignCast(ctx)));
    if (reclaim.owner != self or reclaim.packet != pkt) return;
    reclaim.owner_core = pkt.owner_core;
    reclaim.lease_queue = pkt.lease_queue;
    reclaim.lease_generation = pkt.lease_generation;
    reclaim.lease_id = pkt.lease_id;
    reclaim.physical_queue = self.queue_id;
}

/// 在 backend 拥有的 UMEM
/// PacketBuf 上安装 AppRuntime 物理 RX sidecar。原始 backend 回调仍是唯一
/// 可将帧归还 AF_XDP FreeRing 的权威；sidecar 仅
/// 在协议归属结束后将该回调延迟给 QueueOwner。
pub fn installPhysicalRxReclaim(self: *worker_mod.AppRuntimeWorker, engine: *zlink.Engine, pkt: *zlink.buffer.PacketBuf) bool {
    if (self.queue_runtime == null) return false;
    // recvBatchPkt 测试接缝可能返回带自定义回调的普通
    // Engine 池缓冲。只有非池缓冲才符合此处处理的
    // backend 拥有 UMEM 契约。
    if (engine.pool.ownsPacketData(pkt)) return false;
    const backend_free_cb = pkt.free_cb orelse return false;
    const reclaim = self.allocator.create(PhysicalRxReclaim) catch return false;
    reclaim.* = .{
        .callback_bridge = .{
            .wrapper_begin = physicalRxCallbackWrapperBegin,
            .wrapper_done = physicalRxCallbackWrapperDone,
        },
        .owner = self,
        .engine = engine,
        .packet = pkt,
        .owner_core = pkt.owner_core,
        .lease_queue = pkt.lease_queue,
        .lease_generation = pkt.lease_generation,
        .lease_id = pkt.lease_id,
        .physical_queue = self.queue_id,
        .backend_free_cb = backend_free_cb,
        .backend_free_ctx = pkt.free_ctx,
        .backend_completion_cb = pkt.completion_cb,
        .state = .init(@intFromEnum(PhysicalRxReclaimState.armed)),
    };

    queue_runtime_mod.lockPhysicalRxCallbackEntry();
    if (@atomicLoad(u16, &pkt.refcnt, .acquire) != 1 or pkt.free_cb != backend_free_cb or
        pkt.completion_cb == queue_runtime_mod.physicalRxCallbackRegistrationMarker)
    {
        queue_runtime_mod.unlockPhysicalRxCallbackEntry();
        self.allocator.destroy(reclaim);
        return false;
    }
    pkt.free_cb = physicalRxFreeCallback;
    pkt.free_ctx = @ptrCast(reclaim);
    pkt.completion_cb = queue_runtime_mod.physicalRxCallbackRegistrationMarker;
    _ = self.physical_rx_refs.fetchAdd(1, .acq_rel);
    queue_runtime_mod.unlockPhysicalRxCallbackEntry();
    return true;
}

pub fn reclaimPhysicalBuffer(buf: *zlink.buffer.Buffer, engine: ?*zlink.Engine, physical_owner_idx: usize) bool {
    if (engine) |owner_engine| {
        // Pool.free 在 free_cb 仍安装时会重入它。
        // 回调拥有此终端转换，因此在物理属主
        // 执行实际回收前清除它。
        buf.free_cb = null;
        owner_engine.pool.free(buf);
        return true;
    }
    std.log.err("crossCoreFreeCallback: cannot find physical owner engine for shard {d}", .{physical_owner_idx});
    return false;
}

pub fn freePhysicalBuffer(buf: *zlink.buffer.Buffer, engine: ?*zlink.Engine, physical_owner_idx: usize) void {
    _ = reclaimPhysicalBuffer(buf, engine, physical_owner_idx);
}
