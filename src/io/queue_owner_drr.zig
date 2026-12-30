//! 纯模型：共享 QueueOwner 的 per-App TX 队列 + 字节 DRR 调度 + active 提示。
//!
//! 本模块不依赖 AF_XDP、线程或生产运行时，用于冻结 D6.1 的队列/记账/代际/预算语义；
//! 生产接入前不得把该模型当作已启用的数据面路径。

const std = @import("std");
const object_identity = @import("../runtime/core/object_identity.zig");
const typed_tx_descriptor = @import("typed_tx_descriptor.zig");
const app_drr_scheduler = @import("app_drr_scheduler.zig");
const shard_direct_primitives = @import("shard_direct_primitives.zig");

/// 模型支持的最大 App 数，与字节 DRR 槽位数一致。
pub const MAX_APPS: usize = app_drr_scheduler.MAX_APPS;
/// 每 App 固定环容量（描述符数）。
pub const PER_APP_CAPACITY: usize = 16;
/// 默认每 App 排队字节上限（按最大载荷 × 队列容量估算）。
pub const DEFAULT_PER_APP_BYTE_LIMIT: u64 =
    @as(u64, PER_APP_CAPACITY) * @as(u64, typed_tx_descriptor.MAX_PAYLOAD_BYTES);
/// 默认单 QueueOwner 总排队字节上限。
pub const DEFAULT_GLOBAL_BYTE_LIMIT: u64 =
    @as(u64, MAX_APPS) * DEFAULT_PER_APP_BYTE_LIMIT;

/// QueueOwner 模型的队列/预算配置；调度参数沿用字节 DRR 的 Config。
pub const Config = struct {
    /// 底层字节 DRR 参数。
    scheduler: app_drr_scheduler.Config = .{},
    /// 每 App 描述符上限；初始化时不超过固定环容量 PER_APP_CAPACITY。
    per_app_descriptor_limit: u32 = @intCast(PER_APP_CAPACITY),
    /// 每 App 排队字节上限。
    per_app_byte_limit: u64 = DEFAULT_PER_APP_BYTE_LIMIT,
    /// 单 QueueOwner 排队字节总上限。
    global_byte_limit: u64 = DEFAULT_GLOBAL_BYTE_LIMIT,
    /// 单轮数据预算包数、字节数与时间窗。
    round_packets: u32 = 64,
    round_bytes: u32 = 256 * 1024,
    round_time_ns: u64 = 200_000,
    /// 保留给控制/reclaim 路径的包数与字节数。
    reserved_packets: u32 = 8,
    reserved_bytes: u32 = 16 * 1024,
};

/// QueueOwner 模型滚动计数，用于测试守恒与背压诊断。
pub const Stats = struct {
    enqueued_descriptors: u64 = 0,
    enqueued_bytes: u64 = 0,
    serviced_descriptors: u64 = 0,
    serviced_bytes: u64 = 0,
    wake_edges: u64 = 0,
    hint_syncs: u64 = 0,
    rejected_invalid: u64 = 0,
    rejected_stale: u64 = 0,
    rejected_not_registered: u64 = 0,
    rejected_full: u64 = 0,
    rejected_app_bytes: u64 = 0,
    rejected_global_bytes: u64 = 0,
    drained_descriptors: u64 = 0,
    freed_descriptors: u64 = 0,
    removed_apps: u64 = 0,
    rounds: u64 = 0,
    control_denied: u64 = 0,
    empty_services: u64 = 0,
};

/// teardown 时释放已排队描述符的回调；生产接入用于归还 PacketBuf/租约。
pub const DropFn = *const fn (
    descriptor: typed_tx_descriptor.TypedTxDescriptor,
    ctx: ?*anyopaque,
) void;

/// 单 App 有界 FIFO 队列，计账字段仅由 QueueOwner 单消费者与其生产者写入。
pub const PerAppTxQueue = struct {
    entries: [PER_APP_CAPACITY]typed_tx_descriptor.TypedTxDescriptor = undefined,
    head: usize = 0,
    len: usize = 0,
    queued_bytes: u64 = 0,
    queued_descriptors: u32 = 0,
    descriptor_limit: u32 = @intCast(PER_APP_CAPACITY),
    byte_limit: u64 = DEFAULT_PER_APP_BYTE_LIMIT,

    /// 创建空队列并记录上限；固定环容量由 PER_APP_CAPACITY 决定。
    pub fn init(descriptor_limit: u32, byte_limit: u64) PerAppTxQueue {
        return .{
            .descriptor_limit = descriptor_limit,
            .byte_limit = byte_limit,
        };
    }

    /// 返回队列是否为空。
    pub fn isEmpty(self: *const PerAppTxQueue) bool {
        return self.len == 0;
    }

    /// 追加描述符；仅在固定环满时返回 false，字节/App 上限由调用方先校验。
    pub fn push(self: *PerAppTxQueue, descriptor: typed_tx_descriptor.TypedTxDescriptor) bool {
        if (self.len >= PER_APP_CAPACITY) return false;
        self.entries[(self.head + self.len) % PER_APP_CAPACITY] = descriptor;
        self.len += 1;
        self.queued_descriptors += 1;
        self.queued_bytes += @as(u64, descriptor.len);
        return true;
    }

    /// 弹出队头描述符并同步扣减字节/描述符计数；空队列返回 null。
    pub fn pop(self: *PerAppTxQueue) ?typed_tx_descriptor.TypedTxDescriptor {
        if (self.len == 0) return null;
        const descriptor = self.entries[self.head];
        self.head = (self.head + 1) % PER_APP_CAPACITY;
        self.len -= 1;
        self.queued_descriptors -= 1;
        self.queued_bytes -= @as(u64, descriptor.len);
        return descriptor;
    }

    /// 读取队头描述符但不移除；空队列返回 null。
    pub fn peek(self: *const PerAppTxQueue) ?typed_tx_descriptor.TypedTxDescriptor {
        if (self.len == 0) return null;
        return self.entries[self.head];
    }
};

/// AppRuntimeHandle 到本地调度槽位的映射表，带代际校验与 64 位占用位图。
pub const QueueOwnerAppTable = struct {
    /// registerApp 错误集：非法 handle/权重、slot 冲突或槽位耗尽。
    pub const RegisterError = error{
        InvalidHandle,
        InvalidWeight,
        AlreadyRegistered,
        NoFreeSlot,
    };
    /// lookup/unregister 错误集：非法 handle、未注册或代际不匹配。
    pub const LookupError = error{
        InvalidHandle,
        NotRegistered,
        StaleGeneration,
    };

    const TableEntry = struct {
        occupied: bool = false,
        handle: object_identity.AppRuntimeHandle = .{ .slot = 0, .generation = 0 },
        weight: u16 = 1,
    };

    entries: [MAX_APPS]TableEntry = [_]TableEntry{.{}} ** MAX_APPS,
    used_mask: u64 = 0,

    comptime {
        if (MAX_APPS > 64) @compileError("QueueOwnerAppTable used_mask supports at most 64 apps");
    }

    /// 注册新 App 并分配本地槽位；同 slot 已注册返回 AlreadyRegistered，权重 0 拒绝。
    pub fn registerApp(
        self: *QueueOwnerAppTable,
        handle: object_identity.AppRuntimeHandle,
        weight: u16,
    ) RegisterError!u16 {
        if (handle.generation == 0) return error.InvalidHandle;
        if (weight == 0) return error.InvalidWeight;
        for (self.entries) |entry| {
            if (entry.occupied and entry.handle.slot == handle.slot) {
                return error.AlreadyRegistered;
            }
        }
        if (self.used_mask == std.math.maxInt(u64)) return error.NoFreeSlot;
        const slot: u16 = @intCast(@ctz(~self.used_mask));
        self.used_mask |= @as(u64, 1) << @intCast(slot);
        self.entries[slot] = .{
            .occupied = true,
            .handle = handle,
            .weight = @min(weight, 64),
        };
        return slot;
    }

    /// 按完整 handle 查找本地槽位；同 slot 旧 generation 返回 StaleGeneration。
    pub fn lookup(
        self: *const QueueOwnerAppTable,
        handle: object_identity.AppRuntimeHandle,
    ) LookupError!u16 {
        if (handle.generation == 0) return error.InvalidHandle;
        for (self.entries, 0..) |entry, idx| {
            if (!entry.occupied or entry.handle.slot != handle.slot) continue;
            if (entry.handle.generation != handle.generation) return error.StaleGeneration;
            return @intCast(idx);
        }
        return error.NotRegistered;
    }

    /// 注销精确 handle 并释放槽位；代际不匹配返回 StaleGeneration，不误删当前 App。
    pub fn unregisterApp(
        self: *QueueOwnerAppTable,
        handle: object_identity.AppRuntimeHandle,
    ) LookupError!u16 {
        const slot = try self.lookup(handle);
        self.entries[slot] = .{};
        self.used_mask &= ~(@as(u64, 1) << @intCast(slot));
        return slot;
    }

    /// 返回槽位当前登记的 handle；槽位未占用或越界返回 null。
    pub fn handleAt(
        self: *const QueueOwnerAppTable,
        slot: u16,
    ) ?object_identity.AppRuntimeHandle {
        if (slot >= MAX_APPS) return null;
        const entry = self.entries[slot];
        if (!entry.occupied) return null;
        return entry.handle;
    }

    /// 返回槽位登记的权重；槽位未占用或越界返回 null。
    pub fn weightAt(self: *const QueueOwnerAppTable, slot: u16) ?u16 {
        if (slot >= MAX_APPS) return null;
        const entry = self.entries[slot];
        if (!entry.occupied) return null;
        return entry.weight;
    }
};

/// 单次服务结果：记录本次授权、实际结算字节与弹出的描述符数。
pub const ServiceResult = struct {
    app_slot: u16,
    granted: u32,
    bytes: u32,
    descriptors: u32,
};

/// enqueue 参数/限流错误；拒绝不会改变队列字节或 scheduler pending。
pub const EnqueueError = error{
    InvalidHandle,
    InvalidLength,
    NotRegistered,
    StaleGeneration,
    AppQueueFull,
    AppByteLimitExceeded,
    GlobalByteLimitExceeded,
};

/// serviceOne 错误集；包含未开始 round 与 settleService 校验错误。
pub const ServiceError = error{
    RoundNotStarted,
    InvalidAppSlot,
    NoGrant,
    GrantMismatch,
    GrantedExceedsPending,
    ActualExceedsGranted,
};

/// 共享 QueueOwner per-App DRR 模型：表 + 队列 + 调度器 + 预算 + active 提示。
pub const QueueOwnerDrr = struct {
    cfg: Config,
    scheduler: app_drr_scheduler.Scheduler,
    data_budget: shard_direct_primitives.BudgetWindow,
    control_budget: shard_direct_primitives.BudgetWindow,
    table: QueueOwnerAppTable = .{},
    queues: [MAX_APPS]PerAppTxQueue = [_]PerAppTxQueue{.{}} ** MAX_APPS,
    /// 生产者发布的待同步位图；每次 enqueue 置位，避免非空期间新增字节丢失。
    active_hint: std.atomic.Value(u64) align(64) = .init(0),
    /// 空→非空边沿唤醒计数，用于验证只在需要时唤醒 owner。
    wake_events: std.atomic.Value(u64) align(64) = .init(0),
    total_queued_bytes: u64 = 0,
    drop_fn: ?DropFn = null,
    drop_ctx: ?*anyopaque = null,
    round_active: bool = false,
    stats: Stats = .{},

    /// 初始化模型并归一化描述符/预算配置；scheduler 使用其自身 Config 归一化。
    pub fn init(cfg: Config) QueueOwnerDrr {
        var normalized = cfg;
        const capacity_limit: u32 = @intCast(PER_APP_CAPACITY);
        normalized.per_app_descriptor_limit =
            @min(cfg.per_app_descriptor_limit, capacity_limit);
        normalized.round_packets = @max(cfg.round_packets, 1);
        normalized.round_bytes = @max(cfg.round_bytes, 1);
        normalized.round_time_ns = @max(cfg.round_time_ns, 1);
        normalized.reserved_packets = @min(cfg.reserved_packets, normalized.round_packets);
        normalized.reserved_bytes = @min(cfg.reserved_bytes, normalized.round_bytes);
        return .{
            .cfg = normalized,
            .scheduler = app_drr_scheduler.Scheduler.init(normalized.scheduler),
            .data_budget = shard_direct_primitives.BudgetWindow.init(0, 0, 0, 0),
            .control_budget = shard_direct_primitives.BudgetWindow.init(0, 0, 0, 0),
        };
    }

    /// 注册 App 并初始化其独立队列与调度槽位；slot 用于下游定位该 App 队列。
    pub fn registerApp(
        self: *QueueOwnerDrr,
        handle: object_identity.AppRuntimeHandle,
        weight: u16,
    ) QueueOwnerAppTable.RegisterError!u16 {
        const slot = try self.table.registerApp(handle, weight);
        self.queues[slot] = PerAppTxQueue.init(
            self.cfg.per_app_descriptor_limit,
            self.cfg.per_app_byte_limit,
        );
        _ = self.scheduler.resetApp(slot);
        if (self.table.weightAt(slot)) |stored_weight| {
            _ = self.scheduler.setWeight(slot, stored_weight);
        }
        _ = self.active_hint.fetchAnd(~(@as(u64, 1) << @intCast(slot)), .acq_rel);
        return slot;
    }

    /// 注销 App：排空其队列并逐个调用 drop 回调，同时清除 scheduler 与提示位。
    pub fn unregisterApp(
        self: *QueueOwnerDrr,
        handle: object_identity.AppRuntimeHandle,
    ) QueueOwnerAppTable.LookupError!u32 {
        const slot = try self.table.unregisterApp(handle);
        const queue = &self.queues[slot];
        self.total_queued_bytes -|= queue.queued_bytes;
        var drained: u32 = 0;
        while (queue.pop()) |descriptor| {
            if (self.drop_fn) |drop| drop(descriptor, self.drop_ctx);
            drained += 1;
        }
        self.queues[slot] = PerAppTxQueue.init(
            self.cfg.per_app_descriptor_limit,
            self.cfg.per_app_byte_limit,
        );
        _ = self.scheduler.removeApp(slot);
        _ = self.active_hint.fetchAnd(~(@as(u64, 1) << @intCast(slot)), .acq_rel);
        self.stats.drained_descriptors += drained;
        self.stats.freed_descriptors += drained;
        self.stats.removed_apps += 1;
        return drained;
    }

    /// 设置 teardown/清理时释放描述符的回调及其上下文。
    pub fn setDropCallback(self: *QueueOwnerDrr, drop_fn: ?DropFn, ctx: ?*anyopaque) void {
        self.drop_fn = drop_fn;
        self.drop_ctx = ctx;
    }

    /// 生产者入口：校验 handle 代际与每 App/全局上限后入队，返回是否触发空→非空唤醒。
    /// 拒绝时描述符仍归调用方，队列字节与 scheduler pending 均不增加。
    pub fn enqueue(
        self: *QueueOwnerDrr,
        descriptor: typed_tx_descriptor.TypedTxDescriptor,
    ) EnqueueError!bool {
        const slot = self.table.lookup(descriptor.app) catch |err| switch (err) {
            error.InvalidHandle => {
                self.stats.rejected_invalid += 1;
                return error.InvalidHandle;
            },
            error.NotRegistered => {
                self.stats.rejected_not_registered += 1;
                return error.NotRegistered;
            },
            error.StaleGeneration => {
                self.stats.rejected_stale += 1;
                return error.StaleGeneration;
            },
        };
        if (descriptor.len == 0 or
            @as(usize, descriptor.len) > typed_tx_descriptor.MAX_PAYLOAD_BYTES)
        {
            self.stats.rejected_invalid += 1;
            return error.InvalidLength;
        }
        const queue = &self.queues[slot];
        const bytes: u64 = @as(u64, descriptor.len);
        if (queue.queued_descriptors >= self.cfg.per_app_descriptor_limit or
            queue.len >= PER_APP_CAPACITY)
        {
            self.stats.rejected_full += 1;
            return error.AppQueueFull;
        }
        if (queue.queued_bytes + bytes > self.cfg.per_app_byte_limit) {
            self.stats.rejected_app_bytes += 1;
            return error.AppByteLimitExceeded;
        }
        if (self.total_queued_bytes + bytes > self.cfg.global_byte_limit) {
            self.stats.rejected_global_bytes += 1;
            return error.GlobalByteLimitExceeded;
        }
        const was_empty = queue.isEmpty();
        if (!queue.push(descriptor)) {
            self.stats.rejected_full += 1;
            return error.AppQueueFull;
        }
        self.total_queued_bytes += bytes;
        _ = self.active_hint.fetchOr(@as(u64, 1) << @intCast(slot), .release);
        self.stats.enqueued_descriptors += 1;
        self.stats.enqueued_bytes += bytes;
        if (was_empty) {
            self.stats.wake_edges += 1;
            _ = self.wake_events.fetchAdd(1, .release);
            return true;
        }
        return false;
    }

    /// 查询已注册 App 当前排队字节数；未注册/代际不匹配返回 LookupError。
    pub fn queuedBytes(
        self: *const QueueOwnerDrr,
        handle: object_identity.AppRuntimeHandle,
    ) QueueOwnerAppTable.LookupError!u64 {
        const slot = try self.table.lookup(handle);
        return self.queues[slot].queued_bytes;
    }

    /// 查询已注册 App 当前排队描述符数；未注册/代际不匹配返回 LookupError。
    pub fn queuedDescriptors(
        self: *const QueueOwnerDrr,
        handle: object_identity.AppRuntimeHandle,
    ) QueueOwnerAppTable.LookupError!u32 {
        const slot = try self.table.lookup(handle);
        return self.queues[slot].queued_descriptors;
    }

    /// 返回当前 QueueOwner 总排队字节数。
    pub fn totalQueuedBytes(self: *const QueueOwnerDrr) u64 {
        return self.total_queued_bytes;
    }

    /// 消费者侧同步 active 提示：先清除已观察位，再按队列字节与 pending 差值补记。
    /// 每次 enqueue 都会置位，因此清除后新增的字节会在下一轮重新被观察到。
    pub fn syncHints(self: *QueueOwnerDrr) u32 {
        const observed = self.active_hint.load(.acquire);
        if (observed == 0) return 0;
        _ = self.active_hint.fetchAnd(~observed, .acq_rel);
        var synced: u32 = 0;
        var mask = observed;
        while (mask != 0) {
            const slot: u16 = @intCast(@ctz(mask));
            mask &= mask - 1;
            if (self.table.handleAt(slot) == null) continue;
            const queued = self.queues[slot].queued_bytes;
            const noted = self.scheduler.pendingOf(slot);
            if (queued > noted) {
                if (self.scheduler.notePending(slot, queued - noted)) synced += 1;
            }
        }
        self.stats.hint_syncs += 1;
        return synced;
    }

    /// 开始一轮预算：把 round 配置拆成数据预算与独立保留控制预算。
    pub fn beginRound(self: *QueueOwnerDrr, now_ns: u64) void {
        const packets = @max(self.cfg.round_packets, 1);
        const bytes = @max(self.cfg.round_bytes, 1);
        const reserved_packets = @min(self.cfg.reserved_packets, packets);
        const reserved_bytes = @min(self.cfg.reserved_bytes, bytes);
        self.data_budget = shard_direct_primitives.BudgetWindow.init(
            packets - reserved_packets,
            bytes - reserved_bytes,
            self.cfg.round_time_ns,
            now_ns,
        );
        self.control_budget = shard_direct_primitives.BudgetWindow.init(
            reserved_packets,
            reserved_bytes,
            self.cfg.round_time_ns,
            now_ns,
        );
        self.round_active = true;
        self.stats.rounds += 1;
    }

    /// 从保留控制预算扣费，验证数据预算耗尽时控制/reclaim 仍可推进。
    pub fn tryChargeControl(
        self: *QueueOwnerDrr,
        packets: u32,
        bytes: u32,
        now_ns: u64,
    ) bool {
        if (!self.round_active) return false;
        if (self.control_budget.tryCharge(packets, bytes, now_ns)) return true;
        self.stats.control_denied += 1;
        return false;
    }

    /// 单步服务：同步提示 → DRR 授权 → 按授权弹出描述符 → 按实际字节结算。
    /// 返回 null 表示当前无 active App 或数据预算已耗尽；out 中描述符归调用方所有。
    pub fn serviceOne(
        self: *QueueOwnerDrr,
        out: []typed_tx_descriptor.TypedTxDescriptor,
        now_ns: u64,
    ) ServiceError!?ServiceResult {
        if (!self.round_active) return error.RoundNotStarted;
        if (out.len == 0) return null;
        if (self.data_budget.exhausted(now_ns)) return null;
        _ = self.syncHints();
        var app_slot: u16 = 0;
        var grant: u32 = 0;
        if (!self.scheduler.nextGrant(&app_slot, &grant)) return null;
        const queue = &self.queues[app_slot];
        if (queue.peek()) |head| {
            const head_len: u32 = @as(u32, head.len);
            if (head_len > grant) {
                _ = self.scheduler.topUpGrantForSingleFrame(app_slot, &grant, head_len);
            }
        }
        var out_count: usize = 0;
        var actual_bytes: u32 = 0;
        while (out_count < out.len) {
            const head = queue.peek() orelse break;
            const len: u32 = @as(u32, head.len);
            if (len == 0) break;
            if (@as(u64, actual_bytes) + len > grant) break;
            if (!self.data_budget.tryCharge(1, len, now_ns)) break;
            const descriptor = queue.pop() orelse break;
            out[out_count] = descriptor;
            out_count += 1;
            actual_bytes += len;
        }
        self.scheduler.settleService(app_slot, grant, actual_bytes) catch |err| switch (err) {
            error.InvalidAppSlot => return error.InvalidAppSlot,
            error.NoGrant => return error.NoGrant,
            error.GrantMismatch => return error.GrantMismatch,
            error.GrantedExceedsPending => return error.GrantedExceedsPending,
            error.ActualExceedsGranted => return error.ActualExceedsGranted,
        };
        self.total_queued_bytes -|= @as(u64, actual_bytes);
        self.stats.serviced_bytes += @as(u64, actual_bytes);
        self.stats.serviced_descriptors += @as(u64, out_count);
        if (out_count == 0) self.stats.empty_services += 1;
        return ServiceResult{
            .app_slot = app_slot,
            .granted = grant,
            .bytes = actual_bytes,
            .descriptors = @intCast(out_count),
        };
    }
};

const DropCounter = struct {
    count: u32 = 0,
    bytes: u64 = 0,

    fn drop(
        descriptor: typed_tx_descriptor.TypedTxDescriptor,
        ctx: ?*anyopaque,
    ) void {
        const counter: *DropCounter = @ptrCast(@alignCast(ctx orelse return));
        counter.count += 1;
        counter.bytes += @as(u64, descriptor.len);
    }
};

test "queue_owner_drr: app table validates generation and slot bounds" {
    var table = QueueOwnerAppTable{};
    for (0..MAX_APPS) |i| {
        const handle = try object_identity.AppRuntimeHandle.init(
            0x8000 + @as(u32, @intCast(i)),
            1,
        );
        try std.testing.expectEqual(
            @as(u16, @intCast(i)),
            try table.registerApp(handle, 100),
        );
        try std.testing.expectEqual(@as(u16, 64), table.weightAt(@intCast(i)).?);
    }
    const extra = try object_identity.AppRuntimeHandle.init(0x9000, 1);
    try std.testing.expectError(error.NoFreeSlot, table.registerApp(extra, 1));
    try std.testing.expectError(error.InvalidWeight, table.registerApp(extra, 0));
    try std.testing.expectError(
        error.InvalidHandle,
        table.registerApp(.{ .slot = 7, .generation = 0 }, 1),
    );
    const duplicate = try object_identity.AppRuntimeHandle.init(0x8000, 2);
    try std.testing.expectError(error.AlreadyRegistered, table.registerApp(duplicate, 1));
    const stale = try object_identity.AppRuntimeHandle.init(0x8000, 3);
    try std.testing.expectError(error.StaleGeneration, table.lookup(stale));
    const original = try object_identity.AppRuntimeHandle.init(0x8000, 1);
    try std.testing.expectEqual(@as(u16, 0), try table.unregisterApp(original));
    try std.testing.expect(table.handleAt(0) == null);
}

test "queue_owner_drr: enqueue and service conserve bytes and edge wake" {
    const handle = try object_identity.AppRuntimeHandle.init(0x8000, 1);
    var owner = QueueOwnerDrr.init(.{
        .scheduler = .{ .quantum_bytes = 64, .deficit_cap_bytes = 256, .max_burst_bytes = 64 },
    });
    const slot = try owner.registerApp(handle, 1);
    try std.testing.expectEqual(@as(u16, 0), slot);
    const first = typed_tx_descriptor.TypedTxDescriptor{ .app = handle, .len = 30, .seq = 1 };
    const second = typed_tx_descriptor.TypedTxDescriptor{ .app = handle, .len = 30, .seq = 2 };
    try std.testing.expect(try owner.enqueue(first));
    const second_woke = try owner.enqueue(second);
    try std.testing.expect(!second_woke);
    try std.testing.expectEqual(@as(u64, 60), try owner.queuedBytes(handle));
    try std.testing.expectEqual(@as(u32, 2), try owner.queuedDescriptors(handle));
    try std.testing.expectEqual(@as(u64, 60), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(u64, 1), owner.stats.wake_edges);

    var out: [4]typed_tx_descriptor.TypedTxDescriptor = undefined;
    owner.beginRound(1_000);
    const result = (try owner.serviceOne(out[0..], 1_000)).?;
    try std.testing.expectEqual(@as(u16, 0), result.app_slot);
    try std.testing.expectEqual(@as(u32, 60), result.granted);
    try std.testing.expectEqual(@as(u32, 60), result.bytes);
    try std.testing.expectEqual(@as(u32, 2), result.descriptors);
    try std.testing.expectEqual(@as(u32, 1), out[0].seq);
    try std.testing.expectEqual(@as(u32, 2), out[1].seq);
    try std.testing.expectEqual(@as(u64, 0), try owner.queuedBytes(handle));
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(u64, 0), owner.scheduler.pendingOf(slot));
    try std.testing.expectEqual(@as(usize, 0), owner.scheduler.active_count);

    const third = typed_tx_descriptor.TypedTxDescriptor{ .app = handle, .len = 10, .seq = 3 };
    try std.testing.expect(try owner.enqueue(third));
    try std.testing.expectEqual(@as(u64, 2), owner.stats.wake_edges);
    owner.beginRound(2_000);
    const result2 = (try owner.serviceOne(out[0..], 2_000)).?;
    try std.testing.expectEqual(@as(u32, 10), result2.bytes);
    try std.testing.expectEqual(@as(u32, 3), out[0].seq);
    try std.testing.expectEqual(@as(u64, 70), owner.stats.enqueued_bytes);
    try std.testing.expectEqual(@as(u64, 70), owner.stats.serviced_bytes);
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
}

test "queue_owner_drr: four-app mixed descriptors drain byte-exact under DRR" {
    var owner = QueueOwnerDrr.init(.{
        .scheduler = .{ .quantum_bytes = 512, .deficit_cap_bytes = 2048, .max_burst_bytes = 512 },
    });
    var handles: [4]object_identity.AppRuntimeHandle = undefined;
    for (0..4) |i| {
        handles[i] = try object_identity.AppRuntimeHandle.init(
            0x8000 + @as(u32, @intCast(i)),
            1,
        );
        _ = try owner.registerApp(handles[i], 1);
    }
    const app_lens = [_][4]u16{
        .{ 512, 256, 128, 64 },
        .{ 400, 300, 200, 100 },
        .{ 64, 64, 64, 64 },
        .{ 150, 150, 150, 0 },
    };
    var expected_app_bytes = [_]u64{ 0, 0, 0, 0 };
    var seq: u32 = 1;
    for (app_lens, 0..) |lens, app| {
        for (lens) |len| {
            if (len == 0) continue;
            const descriptor = typed_tx_descriptor.TypedTxDescriptor{
                .app = handles[app],
                .len = len,
                .seq = seq,
            };
            seq += 1;
            _ = try owner.enqueue(descriptor);
            expected_app_bytes[app] += @as(u64, len);
        }
        try std.testing.expectEqual(expected_app_bytes[app], try owner.queuedBytes(handles[app]));
    }

    owner.beginRound(1_000);
    var out: [16]typed_tx_descriptor.TypedTxDescriptor = undefined;
    var total_served: u64 = 0;
    var total_descriptors: u32 = 0;
    var guard: usize = 0;
    while (guard < 1_000) : (guard += 1) {
        const result = (try owner.serviceOne(out[0..], 1_000)) orelse break;
        try std.testing.expect(result.bytes <= 512);
        try std.testing.expect(result.descriptors > 0);
        total_served += @as(u64, result.bytes);
        total_descriptors += result.descriptors;
    }
    try std.testing.expectEqual(@as(u64, 2666), total_served);
    try std.testing.expectEqual(@as(u32, 15), total_descriptors);
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(usize, 0), owner.scheduler.active_count);
    for (handles) |handle| {
        try std.testing.expectEqual(@as(u64, 0), try owner.queuedBytes(handle));
    }
    try std.testing.expectEqual(@as(u64, 2666), owner.stats.enqueued_bytes);
    try std.testing.expectEqual(@as(u64, 2666), owner.stats.serviced_bytes);
}

test "queue_owner_drr: weighted service and cold app insert stay fair" {
    var owner = QueueOwnerDrr.init(.{
        .scheduler = .{ .quantum_bytes = 256, .deficit_cap_bytes = 4096, .max_burst_bytes = 4096 },
    });
    const handle0 = try object_identity.AppRuntimeHandle.init(0x8000, 1);
    const handle1 = try object_identity.AppRuntimeHandle.init(0x8001, 1);
    const handle2 = try object_identity.AppRuntimeHandle.init(0x8002, 1);
    _ = try owner.registerApp(handle0, 2);
    _ = try owner.registerApp(handle1, 1);
    var seq: u32 = 1;
    for (0..16) |_| {
        const descriptor = typed_tx_descriptor.TypedTxDescriptor{
            .app = handle0,
            .len = 64,
            .seq = seq,
        };
        seq += 1;
        _ = try owner.enqueue(descriptor);
    }
    for (0..16) |_| {
        const descriptor = typed_tx_descriptor.TypedTxDescriptor{
            .app = handle1,
            .len = 64,
            .seq = seq,
        };
        seq += 1;
        _ = try owner.enqueue(descriptor);
    }
    owner.beginRound(1_000);
    var out: [16]typed_tx_descriptor.TypedTxDescriptor = undefined;
    const first = (try owner.serviceOne(out[0..], 1_000)).?;
    try std.testing.expectEqual(@as(u16, 0), first.app_slot);
    try std.testing.expectEqual(@as(u32, 512), first.granted);
    try std.testing.expectEqual(@as(u32, 512), first.bytes);
    try std.testing.expectEqual(@as(u32, 8), first.descriptors);
    const second = (try owner.serviceOne(out[0..], 1_000)).?;
    try std.testing.expectEqual(@as(u16, 1), second.app_slot);
    try std.testing.expectEqual(@as(u32, 256), second.granted);
    try std.testing.expectEqual(@as(u32, 256), second.bytes);
    try std.testing.expectEqual(@as(u32, 4), second.descriptors);

    // 热 App 持续积压期间注册/加入冷 App，应在 active_count 次访问内获服务。
    _ = try owner.registerApp(handle2, 1);
    const cold_descriptor = typed_tx_descriptor.TypedTxDescriptor{
        .app = handle2,
        .len = 64,
        .seq = seq,
    };
    seq += 1;
    try std.testing.expect(try owner.enqueue(cold_descriptor));
    var cold_services: usize = 0;
    var cold_served: u32 = 0;
    var app1_bytes: u32 = second.bytes;
    var guard: usize = 0;
    while (cold_served == 0 and guard < 8) : (guard += 1) {
        const result = (try owner.serviceOne(out[0..], 1_000)).?;
        cold_services += 1;
        if (result.app_slot == 2) {
            cold_served += result.bytes;
        } else if (result.app_slot == 1) {
            app1_bytes += result.bytes;
        }
    }
    try std.testing.expectEqual(@as(u32, 64), cold_served);
    try std.testing.expect(cold_services <= 3);
    try std.testing.expectEqual(@as(u64, 0), try owner.queuedBytes(handle2));

    guard = 0;
    while (guard < 64) : (guard += 1) {
        const result = (try owner.serviceOne(out[0..], 1_000)) orelse break;
        if (result.app_slot == 1) app1_bytes += result.bytes;
    }
    try std.testing.expectEqual(@as(u32, 1024), app1_bytes);
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
}

test "queue_owner_drr: per-app and global caps isolate apps and reject without charging" {
    var owner = QueueOwnerDrr.init(.{
        .scheduler = .{ .quantum_bytes = 4096, .deficit_cap_bytes = 16384, .max_burst_bytes = 8192 },
        .per_app_descriptor_limit = 2,
        .per_app_byte_limit = 100,
        .global_byte_limit = 150,
    });
    const handle_a = try object_identity.AppRuntimeHandle.init(0x8000, 1);
    const handle_b = try object_identity.AppRuntimeHandle.init(0x8001, 1);
    _ = try owner.registerApp(handle_a, 1);
    _ = try owner.registerApp(handle_b, 1);
    try std.testing.expect(try owner.enqueue(.{ .app = handle_a, .len = 60, .seq = 1 }));
    try std.testing.expectError(
        error.AppByteLimitExceeded,
        owner.enqueue(.{ .app = handle_a, .len = 50, .seq = 2 }),
    );
    try std.testing.expectEqual(@as(u64, 60), try owner.queuedBytes(handle_a));
    try std.testing.expectError(
        error.InvalidLength,
        owner.enqueue(.{ .app = handle_a, .len = 0, .seq = 3 }),
    );
    const second_a_woke = try owner.enqueue(.{ .app = handle_a, .len = 30, .seq = 4 });
    try std.testing.expect(!second_a_woke);
    try std.testing.expectError(
        error.AppQueueFull,
        owner.enqueue(.{ .app = handle_a, .len = 10, .seq = 5 }),
    );
    try std.testing.expectEqual(@as(u64, 90), try owner.queuedBytes(handle_a));
    try std.testing.expectError(
        error.GlobalByteLimitExceeded,
        owner.enqueue(.{ .app = handle_b, .len = 100, .seq = 6 }),
    );
    try std.testing.expect(try owner.enqueue(.{ .app = handle_b, .len = 60, .seq = 7 }));
    try std.testing.expectError(
        error.GlobalByteLimitExceeded,
        owner.enqueue(.{ .app = handle_b, .len = 1, .seq = 8 }),
    );
    try std.testing.expectEqual(@as(u64, 60), try owner.queuedBytes(handle_b));
    try std.testing.expectEqual(@as(u64, 150), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(u64, 1), owner.stats.rejected_full);
    try std.testing.expectEqual(@as(u64, 1), owner.stats.rejected_app_bytes);
    try std.testing.expectEqual(@as(u64, 2), owner.stats.rejected_global_bytes);
    try std.testing.expectEqual(@as(u64, 1), owner.stats.rejected_invalid);

    owner.beginRound(1_000);
    var out: [4]typed_tx_descriptor.TypedTxDescriptor = undefined;
    var served_a: u32 = 0;
    var served_b: u32 = 0;
    var guard: usize = 0;
    while (guard < 8) : (guard += 1) {
        const result = (try owner.serviceOne(out[0..], 1_000)) orelse break;
        if (result.app_slot == 0) {
            served_a += result.bytes;
        } else if (result.app_slot == 1) {
            served_b += result.bytes;
        }
    }
    try std.testing.expectEqual(@as(u32, 90), served_a);
    try std.testing.expectEqual(@as(u32, 60), served_b);
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(usize, 0), owner.scheduler.active_count);
}

test "queue_owner_drr: stale generation fails closed and teardown drains through callback" {
    var owner = QueueOwnerDrr.init(.{
        .scheduler = .{ .quantum_bytes = 512, .deficit_cap_bytes = 2048, .max_burst_bytes = 512 },
    });
    var counter = DropCounter{};
    owner.setDropCallback(DropCounter.drop, @ptrCast(&counter));
    const old_handle = try object_identity.AppRuntimeHandle.init(0x8000, 7);
    const slot = try owner.registerApp(old_handle, 1);
    try std.testing.expectEqual(@as(u16, 0), slot);
    try std.testing.expect(try owner.enqueue(.{ .app = old_handle, .len = 100, .seq = 1 }));
    const second_woke = try owner.enqueue(.{ .app = old_handle, .len = 200, .seq = 2 });
    try std.testing.expect(!second_woke);
    try std.testing.expectEqual(@as(u32, 2), try owner.unregisterApp(old_handle));
    try std.testing.expectEqual(@as(u32, 2), counter.count);
    try std.testing.expectEqual(@as(u64, 300), counter.bytes);
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(u64, 0), owner.scheduler.pendingOf(slot));
    try std.testing.expectEqual(@as(usize, 0), owner.scheduler.active_count);

    const new_handle = try object_identity.AppRuntimeHandle.init(0x8000, 8);
    try std.testing.expectEqual(@as(u16, 0), try owner.registerApp(new_handle, 1));
    const stale = typed_tx_descriptor.TypedTxDescriptor{ .app = old_handle, .len = 64, .seq = 3 };
    try std.testing.expectError(error.StaleGeneration, owner.enqueue(stale));
    try std.testing.expectEqual(@as(u64, 1), owner.stats.rejected_stale);
    try std.testing.expectEqual(@as(u64, 0), try owner.queuedBytes(new_handle));
    try std.testing.expectError(error.StaleGeneration, owner.unregisterApp(old_handle));
    try std.testing.expect(try owner.enqueue(.{ .app = new_handle, .len = 64, .seq = 4 }));
    try std.testing.expectEqual(@as(u64, 64), try owner.queuedBytes(new_handle));
    try std.testing.expectEqual(@as(u32, 1), try owner.unregisterApp(new_handle));
    try std.testing.expectEqual(@as(u32, 3), counter.count);
    try std.testing.expectEqual(@as(u64, 364), counter.bytes);
    try std.testing.expectError(error.NotRegistered, owner.unregisterApp(new_handle));
    try std.testing.expectError(
        error.NotRegistered,
        owner.enqueue(.{ .app = new_handle, .len = 1, .seq = 5 }),
    );
}

test "queue_owner_drr: reserved control budget advances while data budget saturated" {
    var owner = QueueOwnerDrr.init(.{
        .scheduler = .{ .quantum_bytes = 4096, .deficit_cap_bytes = 16384, .max_burst_bytes = 8192 },
        .round_packets = 3,
        .round_bytes = 600,
        .round_time_ns = 200_000,
        .reserved_packets = 1,
        .reserved_bytes = 100,
    });
    const handle = try object_identity.AppRuntimeHandle.init(0x8000, 1);
    _ = try owner.registerApp(handle, 1);
    for (0..3) |i| {
        const descriptor = typed_tx_descriptor.TypedTxDescriptor{
            .app = handle,
            .len = 200,
            .seq = @intCast(i + 1),
        };
        const woke = try owner.enqueue(descriptor);
        try std.testing.expectEqual(i == 0, woke);
    }
    owner.beginRound(1_000);
    var out: [4]typed_tx_descriptor.TypedTxDescriptor = undefined;
    const first = (try owner.serviceOne(out[0..], 1_000)).?;
    try std.testing.expectEqual(@as(u32, 2), first.descriptors);
    try std.testing.expectEqual(@as(u32, 400), first.bytes);
    try std.testing.expectEqual(@as(u64, 200), try owner.queuedBytes(handle));
    try std.testing.expect((try owner.serviceOne(out[0..], 1_000)) == null);
    try std.testing.expect(owner.tryChargeControl(1, 64, 1_000));
    try std.testing.expect(!owner.tryChargeControl(1, 64, 1_000));
    try std.testing.expectEqual(@as(u64, 1), owner.stats.control_denied);
}

test "queue_owner_drr: a serviced descriptor keeps its old identity across slot reuse" {
    var owner = QueueOwnerDrr.init(.{ .round_packets = 2, .round_bytes = 256, .reserved_packets = 1, .reserved_bytes = 64 });
    const old = try object_identity.AppRuntimeHandle.init(0x9000, 4);
    const slot = try owner.registerApp(old, 1);
    try std.testing.expect(try owner.enqueue(.{ .app = old, .len = 64, .seq = 11 }));
    owner.beginRound(100);
    var out: [2]typed_tx_descriptor.TypedTxDescriptor = undefined;
    const serviced = try owner.serviceOne(out[0..], 101) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 64), serviced.bytes);
    try std.testing.expectEqual(@as(u32, 1), serviced.descriptors);
    try std.testing.expectEqual(old, out[0].app);
    try std.testing.expectEqual(@as(u32, 11), out[0].seq);
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
    const newer = try object_identity.AppRuntimeHandle.init(0x9000, 5);
    try std.testing.expectError(error.AlreadyRegistered, owner.registerApp(newer, 1));
    try std.testing.expectEqual(@as(u32, 0), try owner.unregisterApp(old));
    try std.testing.expectEqual(slot, try owner.registerApp(newer, 1));
    try std.testing.expectError(error.StaleGeneration, owner.table.lookup(out[0].app));
    try std.testing.expectError(error.StaleGeneration, owner.enqueue(.{ .app = old, .len = 32, .seq = 12 }));
    try std.testing.expectEqual(@as(u64, 0), owner.totalQueuedBytes());
    try std.testing.expectEqual(@as(u64, 1), owner.stats.rejected_stale);
}
