//! Lane 绑定（lane_binding）。
//! 从 app_io_lane.zig 拆分：backend queue 绑定、affinity 决策、initInPlace 构造、
//! binding snapshot/epoch/capability 读取。
const std = @import("std");
const binding = @import("../core/binding_snapshot.zig");
const typed_identity = @import("../core/object_identity.zig");
const owner_mailbox = @import("../../io/owner_mailbox.zig");
const rx_owner_command = @import("rx_owner_command.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const AppIoLane = @import("../app/app_io_lane.zig").AppIoLane;

pub fn bindBackendQueue(self: *AppIoLane, backend_queue_id: u32, worker_id: u64) anyerror!void {
    return self.bindBackendQueueWithAffinity(backend_queue_id, worker_id, .{
        .owner_cpu = std.math.maxInt(u32),
        .runtime_cpu = std.math.maxInt(u32),
        .co_located = false,
    });
}

pub fn bindBackendQueueWithAffinity(
    self: *AppIoLane,
    backend_queue_id: u32,
    worker_id: u64,
    affinity: binding.CoLocationDecision,
) anyerror!void {
    if (self.state == .closed) return error.Closed;
    if (backend_queue_id == std.math.maxInt(u32)) return error.InvalidQueue;
    const old_snapshot = self.binding_snapshot;
    const old_historical_snapshot = self.historical_binding_snapshot;
    const old_state = self.state;
    const old_backend_queue_id = self.backend_queue_id;
    const old_worker_id = self.worker_id;
    const old_binding_epoch = self.binding_epoch;
    if (old_snapshot != null and old_worker_id != worker_id) return error.NotOwner;

    // 在检查旧的 detached 记录前关闭准入窗口。
    // 历史快照仍可供屏障使用，而活动
    // 能力已被撤销。
    if (old_snapshot != null) {
        self.state = .draining;
        self.binding_snapshot = null;
        self.refreshBindingCapabilityStamp();
        self.rx_owner_commands.revokeBindingCapability();
        if (self.hasInflightState()) {
            self.state = old_state;
            self.binding_snapshot = old_snapshot;
            self.historical_binding_snapshot = old_historical_snapshot;
            self.backend_queue_id = old_backend_queue_id;
            self.worker_id = old_worker_id;
            self.binding_epoch = old_binding_epoch;
            self.refreshBindingCapabilityStamp();
            self.rx_owner_commands = owner_mailbox.OwnerMailbox(rx_owner_command.RxOwnerCommand).initStatic(
                &self.rx_owner_command_storage,
                old_backend_queue_id,
                old_worker_id,
            );
            if (old_snapshot) |snapshot| self.rx_owner_commands.setBindingCapability(snapshot.capability);
            return error.RebindBusy;
        }
    }
    errdefer {
        self.state = old_state;
        self.binding_snapshot = old_snapshot;
        self.historical_binding_snapshot = old_historical_snapshot;
        self.backend_queue_id = old_backend_queue_id;
        self.worker_id = old_worker_id;
        self.binding_epoch = old_binding_epoch;
        self.refreshBindingCapabilityStamp();
        self.rx_owner_commands = owner_mailbox.OwnerMailbox(rx_owner_command.RxOwnerCommand).initStatic(
            &self.rx_owner_command_storage,
            old_backend_queue_id,
            old_worker_id,
        );
        if (old_snapshot) |snapshot| self.rx_owner_commands.setBindingCapability(snapshot.capability);
    }

    var next_epoch = self.binding_epoch +% 1;
    if (next_epoch == 0) next_epoch = 1;
    const queue = try typed_identity.ObjectIdentity.init(.physical_queue, backend_queue_id, self.generation);
    const snapshot = try binding.BindingSnapshot.init(self.runtime, queue, next_epoch, affinity);

    self.binding_snapshot = null;
    self.backend_queue_id = backend_queue_id;
    self.worker_id = worker_id;
    self.binding_epoch = next_epoch;
    self.binding_snapshot = snapshot;
    self.historical_binding_snapshot = snapshot;
    self.state = .running;
    self.refreshBindingCapabilityStamp();
    self.rx_owner_commands = owner_mailbox.OwnerMailbox(rx_owner_command.RxOwnerCommand).initStatic(
        &self.rx_owner_command_storage,
        backend_queue_id,
        worker_id,
    );
    self.rx_owner_commands.setBindingCapability(snapshot.capability);
}

/// 就地初始化调用方拥有的存储。数值构造仅保留给
/// backend 适配器测试；生产 AppRuntime 代码使用上文
/// 显式的 AppRuntimeHandle 构造函数。
pub fn initInPlace(self: *AppIoLane, runtime_or_backend: anytype, worker_id: u64) anyerror!void {
    const runtime_handle: typed_identity.AppRuntimeHandle = if (@TypeOf(runtime_or_backend) == typed_identity.AppRuntimeHandle)
        runtime_or_backend
    else
        try typed_identity.AppRuntimeHandle.init(@as(u32, @intCast(runtime_or_backend)), 1);
    const backend_queue_id: u32 = if (@TypeOf(runtime_or_backend) == typed_identity.AppRuntimeHandle)
        std.math.maxInt(u32)
    else
        @as(u32, @intCast(runtime_or_backend));
    try self.initWithRuntime(runtime_handle, backend_queue_id, worker_id);
}

/// 面向生命周期测试与
/// 由父级持有 detached 注册表的嵌入适配器的显式调用方初始化接缝。将其
/// 与 initInPlace 分离，可防止普通数值构造
/// 悄悄创建第二个注册表生命周期。
pub fn initInPlaceWithDetachedRegistry(
    self: *AppIoLane,
    runtime_or_backend: anytype,
    worker_id: u64,
    registry: *detached_tx_ledger.DetachedTxLedger,
) anyerror!void {
    const runtime_handle: typed_identity.AppRuntimeHandle = if (@TypeOf(runtime_or_backend) == typed_identity.AppRuntimeHandle)
        runtime_or_backend
    else
        try typed_identity.AppRuntimeHandle.init(@as(u32, @intCast(runtime_or_backend)), 1);
    const backend_queue_id: u32 = if (@TypeOf(runtime_or_backend) == typed_identity.AppRuntimeHandle)
        std.math.maxInt(u32)
    else
        @as(u32, @intCast(runtime_or_backend));
    try self.initWithRuntimeAndDetachedRegistry(runtime_handle, backend_queue_id, worker_id, registry);
}

pub fn bindingSnapshot(self: *const AppIoLane) ?binding.BindingSnapshot {
    return self.binding_snapshot;
}

pub fn bindingEpoch(self: *const AppIoLane) u64 {
    return self.binding_epoch;
}

/// 廉价绑定版本戳:state 非 running 或快照为空时为 0,否则为 binding_epoch。
/// 调用方据此跳过每轮 BindingCapability(48B) 复制与模式重算。
/// 读取单字段缓存（AppIoLane.refreshBindingCapabilityStamp 维护），避免每轮
/// 跨 3 条 cache line 读 state/binding_snapshot/binding_epoch。
pub fn bindingCapabilityStamp(self: *const AppIoLane) u64 {
    return self.binding_stamp_cache;
}

pub fn bindingCapability(self: *const AppIoLane) ?binding.BindingCapability {
    if (self.state != .running) return null;
    return if (self.binding_snapshot) |snapshot| snapshot.capability else null;
}
