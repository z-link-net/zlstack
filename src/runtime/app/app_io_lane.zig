//! AppRuntime 拥有的 IO 组合。
//!
//! AppIoLane 为某个 AppRuntime 拥有描述符准入、
//! typed 租约账本、RX/TX 邮箱与完成权威。
//! 后端队列 ID 仍可作为适配器资源保存，
//! 但它绝不是逻辑应用属主身份。
const std = @import("std");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const flow = @import("../../dispatch/flow_scheduler.zig");
const lease_mod = @import("../../io/buffer_lease.zig");
const typed_lease = @import("../../io/lease_state.zig");
const typed_identity = @import("../core/object_identity.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const tx_mailbox = @import("../../io/tx_mailbox.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");
const rx_owner_command = @import("../datapath/rx_owner_command.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const detached_reclaim = @import("../datapath/detached_reclaim_directory.zig");
const owner_mailbox = @import("../../io/owner_mailbox.zig");
const spmc = @import("../../utils/spmc_distributor.zig");
const binding = @import("../core/binding_snapshot.zig");
const zlink = @import("zlink");
const config = @import("../../config.zig");
const Mutex = @import("../../ipc/uds/app.zig").Mutex;
const lane_lease_manager = @import("../datapath/lane_lease_manager.zig");
const lane_rx_handoff = @import("../datapath/lane_rx_handoff.zig");
const __lane_binding = @import("../datapath/lane_binding.zig");
const __lane_dispatch = @import("../datapath/lane_dispatch.zig");
const __lane_lease_table = @import("../datapath/lane_lease_table.zig");
const lane_detached_tx = @import("../datapath/lane_detached_tx.zig");

/// 回调 ABI 只暴露 PacketBuf，因此初始 free_ctx 加载与
/// 终态 sidecar 销毁共享这把短小的入口锁。
/// QueueOwner 池的变更仍在该锁之外。
///
/// 2026-09-09: 拆分为 lane_callback_bridge.zig，此处仅 re-export。
const lane_callback_bridge = @import("../datapath/lane_callback_bridge.zig");
const swallowed = @import("../../common/swallowed.zig");
pub const lockPhysicalRxCallbackEntry = lane_callback_bridge.lockPhysicalRxCallbackEntry;
pub const unlockPhysicalRxCallbackEntry = lane_callback_bridge.unlockPhysicalRxCallbackEntry;
pub const lockPhysicalRxForBuffer = lane_callback_bridge.lockPhysicalRxForBuffer;
pub const unlockPhysicalRxIndex = lane_callback_bridge.unlockPhysicalRxIndex;
pub const physicalRxCallbackRegistrationMarker = lane_callback_bridge.physicalRxCallbackRegistrationMarker;
pub const PhysicalRxCallbackBridge = lane_callback_bridge.PhysicalRxCallbackBridge;

pub const LaneError = error{
    AlreadyOwned,
    NotOwner,
    InvalidQueue,
    Closed,
    OwnerMismatch,
    InvalidLeaseToken,
    RebindBusy,
    DetachRollbackFailed,
    DetachedAbortFailed,
    DetachedHandleMissing,
};

pub const AppIoLane = struct {
    pub const LaneCapacity = config.LANE_CAPACITY;
    pub const Lane = descriptor.DescriptorDispatch(LaneCapacity);
    pub const TxLane = tx_mailbox.TxMailbox(LaneCapacity);
    pub const RxHandoffLedger = config.RX_HANDOFF_LEDGER_CAPACITY;
    pub const DetachedTxCapacity = config.DETACHED_TX_CAPACITY;
    pub const RxOwnerCommandCapacity = config.RX_OWNER_COMMAND_CAPACITY;
    /// 必须是 2 的幂。按在途 RX 缓冲（每槽约 288B）而非连接数定尺寸；
    /// 见 config.LEASE_TABLE_CAPACITY。
    pub const LeaseTableSize = config.LEASE_TABLE_CAPACITY;

    /// 逻辑属主身份。这是唯一用于授权 AppRuntime 协议工作的身份。
    runtime: typed_identity.AppRuntimeHandle,
    /// 为描述符校验与适配器诊断保留的后端资源细节。它不是应用归属键。
    backend_queue_id: u32,
    worker_id: u64 = 0,
    binding_epoch: u64 = 0,
    binding_snapshot: ?binding.BindingSnapshot = null,
    /// 最近一次发布的 binding，保留用于逻辑关闭之后或排空旧属主动作期间
    /// 的 detached 记录记账。它绝不会作为实时准入能力被返回。
    historical_binding_snapshot: ?binding.BindingSnapshot = null,
    /// bindingCapabilityStamp() 的单字段缓存：绑定/关闭变更时刷新，
    /// 避免 IO worker 每轮跨 3 条 cache line 读取 state/snapshot/epoch。
    binding_stamp_cache: u64 = 0,
    state: State = .unclaimed,
    generation: u64 = 1,
    authority_cookie: u8 = 0,
    rx_batches: u64 = 0,
    tx_batches: u64 = 0,
    completions: u64 = 0,
    flows: flow.FlowScheduler = .{},
    ingress: Lane = .{},
    tx: TxLane = .{},
    leases: [LeaseTableSize]LeaseSlot = undefined,
    /// leases[] 的紧凑热镜像，便于缓存友好的探测。
    lease_hot: [LeaseTableSize]LeaseHot = undefined,
    /// 已知空闲租约槽的位图（1 = 空闲，可能已过期）。加速 leaseSlot 中的
    /// 空闲槽发现，但不精确镜像 slot.used。权威仍是 slot.used；
    /// 过期的 1 位只会多一次探测的风险。
    lease_free_bitmap: [LeaseTableSize / 64]u64 = undefined,
    /// 本 lane 当前跟踪的活跃租约数。
    active_leases: u32 = 0,
    /// 在活跃租约中观测到的、距其所属哈希桶的最大探测偏移。
    max_probe_depth: u32 = 0,
    pending_rx: [RxHandoffLedger]PendingRxHandoff = undefined,
    pending_reclaims: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    /// 预算为 1 时，由 owner 在普通命令与终态回收之间轮转。
    rx_reclaim_next: bool = false,
    rx_owner_command_storage: [RxOwnerCommandCapacity]rx_owner_command.RxOwnerCommand = undefined,
    rx_owner_commands: owner_mailbox.OwnerMailbox(rx_owner_command.RxOwnerCommand) = undefined,
    distributor: ?spmc.SpmcDistributor(descriptor.PacketDescriptor) = null,
    detached_tx_slots: [DetachedTxCapacity]DetachedTxSlot = undefined,
    detached_tx_lock: Mutex = .{},
    detached_tx_sequence: u64 = 1,
    /// 属主 RuntimeContext 的 ExecHot.rx_owner_pending 槽位指针
    /// （worker 绑定 queue_runtime 时设置）。生产者 enqueueRxOwnerCommand(s)
    /// 成功后置位，使属主无需每轮读取 rx_owner_commands 邮箱头尾。
    owner_rx_owner_hot: ?*std.atomic.Value(bool) = null,
    /// 属主 RuntimeContext 的 ExecHot.binding_stamp_mirror 槽位指针；
    /// refreshBindingCapabilityStamp 时同步写入，供 enterExecutionLoop 热行读取。
    owner_binding_stamp_hot: ?*std.atomic.Value(u64) = null,
    /// 由 runtime 父级持有的 detached 注册表。lane 借用这个稳定指针；
    /// 它从不拥有或销毁该注册表。
    detached_tx_registry: ?*detached_tx_ledger.DetachedTxLedger = null,
    /// Runtime 拥有的指针 sidecar。lane 只保留并绑定条目；
    /// 实际回收后由物理 QueueOwner 解析并移除它们。
    detached_reclaim_directory: ?*detached_reclaim.DetachedReclaimDirectory = null,

    const State = enum(u8) { unclaimed, running, draining, closed };

    pub const LeaseToken = __lane_lease_table.LeaseToken;
    pub const LeaseSlot = __lane_lease_table.LeaseSlot;
    /// LeaseSlot 的紧凑热投影，便于缓存友好的探测。完整的 288B 租约结构在
    /// 每次开放寻址探测时都会 miss L1；这份 24B 副本让探测停留在
    /// 一到两条缓存行内，而冷的 completion/binding 元数据在命中前保持不动。
    pub const LeaseHot = __lane_lease_table.LeaseHot;
    pub const PendingRxHandoff = struct {
        /// 保护回收标记，防止与该槽的发布和复用竞争。
        reclaim_lock: Mutex = .{},
        used: bool = false,
        /// 在 pending handoff 完成或回收后保留开放寻址探测链。
        /// 过期 envelope 不得仅因较早条目被删除而扫描整个账本。
        tombstone: bool = false,
        // 账本按值存储权威 envelope（槽生命周期由 owner drain 管理），
        // 绝不能改为指针（生产者栈上临时量会悬垂）。
        envelope: rx_envelope.RxEnvelope = undefined,
        /// App 拆除可请求终态回收，而不与有界属主命令邮箱竞争。
        /// 属主会消费该标记。
        reclaim_requested: std.atomic.Value(bool) = .init(false),
        /// 这些是源账本事实，而非 envelope 提供的能力凭据。
        source_owner_cookie: *const anyopaque = undefined,
        completion_token: *typed_lease.CompletionToken = undefined,
    };

    const DetachedTxSlot = struct {
        used: bool = false,
        id: u64 = 0,
        buffer_id: u32 = 0,
        lease_id: u64 = 0,
        handle: ?detached_tx_ledger.DetachedTxHandle = null,
    };

    pub fn initWithRuntime(
        self: *AppIoLane,
        runtime_handle: typed_identity.AppRuntimeHandle,
        backend_queue_id: u32,
        worker_id: u64,
    ) anyerror!void {
        return self.initWithRuntimeAndDetachedRegistry(
            runtime_handle,
            backend_queue_id,
            worker_id,
            null,
        );
    }

    /// 以 runtime 父级持有的 detached 注册表初始化该 lane。
    /// 注册表指针是一条借用的生命周期接缝；AppIoLane 从不销毁它，
    /// detached 记录也从不回指本 lane。
    pub fn initWithRuntimeAndDetachedRegistry(
        self: *AppIoLane,
        runtime_handle: typed_identity.AppRuntimeHandle,
        backend_queue_id: u32,
        worker_id: u64,
        detached_registry: ?*detached_tx_ledger.DetachedTxLedger,
    ) anyerror!void {
        return self.initWithRuntimeDetachedRegistryAndReclaimDirectory(
            runtime_handle,
            backend_queue_id,
            worker_id,
            detached_registry,
            null,
        );
    }

    pub fn initWithRuntimeDetachedRegistryAndReclaimDirectory(
        self: *AppIoLane,
        runtime_handle: typed_identity.AppRuntimeHandle,
        backend_queue_id: u32,
        worker_id: u64,
        detached_registry: ?*detached_tx_ledger.DetachedTxLedger,
        reclaim_directory: ?*detached_reclaim.DetachedReclaimDirectory,
    ) anyerror!void {
        const unbound = backend_queue_id == std.math.maxInt(u32);
        if (unbound and worker_id != 0) return error.InvalidQueue;

        var snapshot: ?binding.BindingSnapshot = null;
        if (!unbound) {
            const queue = try typed_identity.ObjectIdentity.init(.physical_queue, backend_queue_id, 1);
            snapshot = try binding.BindingSnapshot.init(runtime_handle, queue, 1, .{
                .owner_cpu = std.math.maxInt(u32),
                .runtime_cpu = std.math.maxInt(u32),
                .co_located = false,
            });
        }
        self.* = .{
            .runtime = runtime_handle,
            .backend_queue_id = backend_queue_id,
            .worker_id = worker_id,
            .binding_epoch = if (unbound) 0 else 1,
            .binding_snapshot = snapshot,
            .historical_binding_snapshot = snapshot,
            .binding_stamp_cache = if (unbound) 0 else 1,
            .state = if (unbound) .unclaimed else .running,
            .detached_tx_registry = detached_registry,
            .detached_reclaim_directory = reclaim_directory,
            .leases = undefined,
            .pending_rx = undefined,
            .detached_tx_slots = undefined,
        };
        @memset(std.mem.asBytes(&self.leases), 0);
        @memset(std.mem.asBytes(&self.lease_hot), 0);
        // 所有租约槽在位图提示中初始均为空闲。
        @memset(std.mem.asBytes(&self.lease_free_bitmap), 0xFF);
        @memset(std.mem.asBytes(&self.pending_rx), 0);
        @memset(std.mem.asBytes(&self.detached_tx_slots), 0);
        self.rx_owner_commands = owner_mailbox.OwnerMailbox(rx_owner_command.RxOwnerCommand).initStatic(
            &self.rx_owner_command_storage,
            backend_queue_id,
            worker_id,
        );
        self.rx_owner_commands.setBindingCapability(if (snapshot) |value| value.capability else null);
    }

    pub fn reserveDetachedTx(self: *AppIoLane) !u64 {
        self.detached_tx_lock.lock();
        defer self.detached_tx_lock.unlock();
        var id = self.detached_tx_sequence;
        self.detached_tx_sequence +%= 1;
        if (self.detached_tx_sequence == 0) self.detached_tx_sequence = 1;
        if (id == 0) {
            id = self.detached_tx_sequence;
            self.detached_tx_sequence +%= 1;
            if (self.detached_tx_sequence == 0) self.detached_tx_sequence = 1;
        }
        for (&self.detached_tx_slots) |*slot| {
            if (!slot.used) {
                slot.used = true;
                slot.id = id;
                return id;
            }
        }
        return error.LeaseTableFull;
    }

    pub fn releaseDetachedTx(self: *AppIoLane, id: u64) void {
        if (id == 0) return;
        self.detached_tx_lock.lock();
        defer self.detached_tx_lock.unlock();
        for (&self.detached_tx_slots) |*slot| {
            if (slot.used and slot.id == id) {
                slot.* = .{};
                return;
            }
        }
    }

    pub fn rememberDetachedHandle(
        self: *AppIoLane,
        local_id: u64,
        buffer_id: u32,
        lease_id: u64,
        handle: detached_tx_ledger.DetachedTxHandle,
    ) !void {
        self.detached_tx_lock.lock();
        defer self.detached_tx_lock.unlock();
        for (&self.detached_tx_slots) |*slot| {
            if (slot.used and slot.id == local_id) {
                slot.buffer_id = buffer_id;
                slot.lease_id = lease_id;
                slot.handle = handle;
                return;
            }
        }
        return error.StaleLease;
    }

    pub fn takeDetachedHandle(
        self: *AppIoLane,
        buffer_id: u32,
        lease_id: u64,
    ) ?detached_tx_ledger.DetachedTxHandle {
        self.detached_tx_lock.lock();
        defer self.detached_tx_lock.unlock();
        for (&self.detached_tx_slots) |*slot| {
            if (slot.used and slot.buffer_id == buffer_id and slot.lease_id == lease_id) {
                const handle = slot.handle;
                slot.* = .{};
                return handle;
            }
        }
        return null;
    }

    pub fn detachedHandleForBuffer(self: *const AppIoLane, buffer_id: u32) ?detached_tx_ledger.DetachedTxHandle {
        const mutable = @constCast(self);
        mutable.detached_tx_lock.lock();
        defer mutable.detached_tx_lock.unlock();
        // 指针迭代避免复制整个 detached_tx_slots 大数组到栈上。
        for (&@constCast(self).detached_tx_slots) |*slot| {
            if (slot.used and slot.buffer_id == buffer_id) return slot.handle;
        }
        return null;
    }

    pub fn takeDetachedHandleForBuffer(self: *AppIoLane, buffer_id: u32) ?detached_tx_ledger.DetachedTxHandle {
        self.detached_tx_lock.lock();
        defer self.detached_tx_lock.unlock();
        for (&self.detached_tx_slots) |*slot| {
            if (slot.used and slot.buffer_id == buffer_id) {
                const handle = slot.handle;
                slot.* = .{};
                return handle;
            }
        }
        return null;
    }

    pub fn dropDetachedHandle(self: *AppIoLane, buffer_id: u32) void {
        _ = self.takeDetachedHandleForBuffer(buffer_id);
    }

    /// 仅当 buffer_id 与 lease_id 同时匹配时才移除 detached 槽。
    /// buffer_id 是截断的 32 位指针，可能在不同缓冲间碰撞，
    /// 因此仅按 buffer_id 匹配可能孤立另一缓冲的活跃 detachment。
    /// 要求账本 lease_id 可使移除具备碰撞安全性。
    pub fn dropDetachedHandleByIdentity(self: *AppIoLane, buffer_id: u32, lease_id: u64) void {
        self.detached_tx_lock.lock();
        defer self.detached_tx_lock.unlock();
        for (&self.detached_tx_slots) |*slot| {
            if (slot.used and slot.buffer_id == buffer_id and slot.lease_id == lease_id) {
                slot.* = .{};
                return;
            }
        }
    }

    fn detachedTxCount(self: *const AppIoLane) usize {
        const mutable = @constCast(self);
        mutable.detached_tx_lock.lock();
        defer mutable.detached_tx_lock.unlock();
        var count: usize = 0;
        for (&@constCast(self).detached_tx_slots) |*slot| count += @intFromBool(slot.used);
        return count;
    }

    pub fn detachedSourceBinding(self: *const AppIoLane) ?detached_tx_ledger.SourceBindingKey {
        const snapshot = self.historical_binding_snapshot orelse self.binding_snapshot orelse return null;
        const capability = snapshot.capability;
        const runtime: detached_tx_ledger.AppRuntimeHandle = .{
            .slot = self.runtime.slot,
            .generation = self.runtime.generation,
        };
        const queue: detached_tx_ledger.ObjectIdentity = .{
            .domain = .physical_queue,
            .slot = capability.queue.slot,
            .generation = capability.queue.generation,
        };
        const detached_capability: detached_tx_ledger.BindingCapability = .{
            .runtime = runtime,
            .queue = queue,
            .binding_epoch = capability.binding_epoch,
            .token = capability.token,
        };
        return .{
            .app_runtime = runtime,
            .binding_capability = detached_capability,
            .physical_queue = queue,
        };
    }
    pub fn hasInflightState(self: *const AppIoLane) bool {
        if (self.detached_tx_registry) |registry| {
            if (self.detachedSourceBinding()) |source_binding| {
                if (registry.activeForBinding(source_binding) != 0) {
                    registry.noteRebindBlocked();
                    return true;
                }
            }
        }
        if (@constCast(&self.rx_owner_commands).depth() != 0 or @constCast(&self.tx).depth() != 0 or
            @constCast(&self.ingress).depth() != 0 or self.detachedTxCount() != 0)
            return true;
        for (&@constCast(self).pending_rx) |*pending| {
            pending.reclaim_lock.lock();
            const used = pending.used;
            pending.reclaim_lock.unlock();
            if (used) return true;
        }
        for (&self.leases) |*slot| {
            if (slot.used) return true;
        }
        return false;
    }

    /// 仅当属于本 lane 的所有逻辑租约、handoff 命令与 detached 记录都静止后，
    /// QueueOwner 拆除才合法。该检查是纯值的；调用方仍负责物理后端排空。
    pub fn teardownReady(self: *const AppIoLane) bool {
        return !self.hasInflightState();
    }

    pub const bindBackendQueue = __lane_binding.bindBackendQueue;

    pub const bindBackendQueueWithAffinity = __lane_binding.bindBackendQueueWithAffinity;

    pub const initInPlace = __lane_binding.initInPlace;

    pub const initInPlaceWithDetachedRegistry = __lane_binding.initInPlaceWithDetachedRegistry;

    pub fn assertOwner(self: *const AppIoLane, worker_id: u64) LaneError!void {
        if (self.state == .closed) return error.Closed;
        if (!self.isLive() or self.worker_id != worker_id) return error.NotOwner;
    }

    pub fn isLive(self: *const AppIoLane) bool {
        return self.state == .running and self.binding_snapshot != null;
    }

    pub fn isBound(self: *const AppIoLane) bool {
        return self.isLive();
    }

    pub const bindingSnapshot = __lane_binding.bindingSnapshot;

    pub const bindingEpoch = __lane_binding.bindingEpoch;
    pub const bindingCapabilityStamp = __lane_binding.bindingCapabilityStamp;

    pub const bindingCapability = __lane_binding.bindingCapability;

    fn authority(self: *const AppIoLane) *const typed_lease.OwnerAuthority {
        return lane_lease_manager.authority(self);
    }

    pub const bindCompletionToken = __lane_lease_table.bindCompletionToken;

    pub const validateCompletionToken = __lane_lease_table.validateCompletionToken;

    fn issueLeaseToken(self: *const AppIoLane, buffer_id: u32, generation: u32, token: *typed_lease.CompletionToken) LaneError!LeaseToken {
        return lane_lease_manager.issueLeaseToken(self, buffer_id, generation, token);
    }

    fn makeRxEnvelopeInto(
        self: *const AppIoLane,
        out: *rx_envelope.RxEnvelope,
        token: LeaseToken,
        target: typed_identity.AppRuntimeHandle,
        packet: *zlink.buffer.PacketBuf,
        metadata: rx_envelope.RxMetadata,
        source_lease: *const typed_lease.BufferLease,
    ) rx_envelope.RxEnvelopeError!void {
        const data = token.data;
        if (data.owner_cookie != @as(*const anyopaque, @ptrCast(self)) or
            data.queue_id != self.backend_queue_id or
            data.buffer_id != @as(u32, @truncate(@intFromPtr(packet))) or
            data.completion_token != source_lease.completion_token) return error.InvalidLease;
        _ = source_lease.completion_token orelse return error.InvalidLease;
        self.validateCompletionToken(data.completion_token, data.buffer_id, data.generation) catch return error.InvalidLease;
        try rx_envelope.RxEnvelope.fromAppRuntimeInto(
            out,
            self.authority(),
            data.owner_cookie,
            data.queue_id,
            data.completion_token,
            target,
            packet,
            metadata,
            source_lease,
        );
        if (self.binding_snapshot) |snapshot| {
            out.attachBinding(snapshot) catch return error.InvalidLease;
        } else {
            return error.InvalidLease;
        }
    }

    pub fn ownerId(self: *const AppIoLane) u64 {
        return self.worker_id;
    }

    pub fn backendQueueId(self: *const AppIoLane) u32 {
        return self.backend_queue_id;
    }

    pub fn detachedWitnessMetadata(
        self: *const AppIoLane,
        item: descriptor.PacketDescriptor,
        lease: *const lease_mod.BufferLease,
        reclaim_token: u64,
        physical_queue_override: ?typed_identity.ObjectIdentity,
    ) !detached_tx_ledger.DetachedTxWitnessMetadata {
        const capability = self.bindingCapability() orelse return error.InvalidLeaseToken;
        const runtime: detached_tx_ledger.AppRuntimeHandle = .{
            .slot = self.runtime.slot,
            .generation = self.runtime.generation,
        };
        const source_queue: detached_tx_ledger.ObjectIdentity = .{
            .domain = .physical_queue,
            .slot = capability.queue.slot,
            .generation = capability.queue.generation,
        };
        const physical_queue: detached_tx_ledger.ObjectIdentity = if (physical_queue_override) |queue| .{
            .domain = .physical_queue,
            .slot = queue.slot,
            .generation = queue.generation,
        } else source_queue;
        const buffer: detached_tx_ledger.ObjectIdentity = .{
            .domain = .buffer,
            .slot = item.buffer_id,
            .generation = lease.generation,
        };
        const detached_capability: detached_tx_ledger.BindingCapability = .{
            .runtime = runtime,
            .queue = source_queue,
            .binding_epoch = capability.binding_epoch,
            .token = capability.token,
        };
        return .{
            .source_binding = .{
                .app_runtime = runtime,
                .binding_capability = detached_capability,
                .physical_queue = source_queue,
            },
            .app_runtime = runtime,
            .binding_capability = detached_capability,
            .physical_queue = physical_queue,
            .buffer_identity = buffer,
            .buffer_generation = lease.generation,
            .lease_id = lease.lease_id,
            .offset = item.offset,
            .length = item.length,
            .packet_buf_reclaim_ticket = reclaim_token,
            .physical_owner_core = lease.physical_owner_core,
            .completion_incarnation = lease.completion_incarnation,
        };
    }
    pub fn detachedPacketMatches(
        self: *const AppIoLane,
        handle: detached_tx_ledger.DetachedTxHandle,
        packet: *zlink.buffer.PacketBuf,
        snapshot: detached_tx_ledger.Snapshot,
    ) bool {
        if (self.detached_reclaim_directory) |directory| {
            const resolved = directory.resolve(handle) catch return false;
            return resolved.packet == packet;
        }
        // 仅为兼容而创建、且没有 runtime 目录的 lane 不保留指针 sidecar。
        // 改为校验 PacketBuf 的稳定租约见证；
        // buffer_identity.slot 是逻辑描述符 ID，而非地址。
        return @as(u64, packet.lease_generation) == snapshot.metadata.buffer_generation and
            packet.lease_id == snapshot.metadata.lease_id and
            (snapshot.metadata.physical_owner_core == std.math.maxInt(u16) or
                packet.owner_core == snapshot.metadata.physical_owner_core);
    }

    pub fn bumpGenerationForTest(self: *AppIoLane) void {
        self.generation +%= 1;
        if (self.generation == 0) self.generation = 1;
    }

    pub fn close(self: *AppIoLane, worker_id: u64) anyerror!void {
        try self.assertOwner(worker_id);
        if (self.binding_snapshot) |snapshot| {
            self.binding_snapshot = snapshot.inactive();
        }
        self.rx_owner_commands.revokeBindingCapability();
        self.state = .closed;
        self.refreshBindingCapabilityStamp();
    }

    /// 重新计算 binding_stamp_cache；任何修改 state/binding_snapshot/binding_epoch
    /// 的路径都必须调用（目前仅 init/bind/close）。
    pub inline fn refreshBindingCapabilityStamp(self: *AppIoLane) void {
        self.binding_stamp_cache = if (self.state == .running and self.binding_snapshot != null)
            self.binding_epoch
        else
            0;
        if (self.owner_binding_stamp_hot) |slot| slot.store(self.binding_stamp_cache, .release);
    }

    /// 仅为适配器级描述符检查保留的后端身份。
    pub fn queueIdentity(self: *const AppIoLane) typed_identity.ObjectIdentity {
        return .{ .domain = .physical_queue, .slot = self.backend_queue_id, .generation = self.generation };
    }

    pub fn runtimeIdentity(self: *const AppIoLane) typed_identity.ObjectIdentity {
        return self.runtime.identity();
    }

    fn prepareLease(self: *AppIoLane, slot: *LeaseSlot, buffer_id: u32, physical_owner_core: u16) !void {
        return lane_lease_manager.prepareLease(self, slot, buffer_id, physical_owner_core);
    }

    pub fn typedProjection(
        self: *const AppIoLane,
        lease: *const lease_mod.BufferLease,
        state: typed_lease.LeaseState,
        offset: u32,
        length: u32,
        physical_queue_override: ?typed_identity.ObjectIdentity,
    ) !typed_lease.BufferLease {
        const token = lease.completion_token orelse return error.InvalidLease;
        const buffer = try typed_identity.ObjectIdentity.init(.buffer, lease.buffer_id, lease.generation);
        const physical = physical_queue_override orelse self.queueIdentity();
        if (physical.domain != .physical_queue or physical.generation == 0)
            return error.OwnerMismatch;
        // AppIoLane 的身份是逻辑租约队列。PacketBuf 可能被另一物理核心回收，
        // 因此物理属主检查仅在调用方提供显式物理队列身份时才有意义
        // （生产环境的跨队列 TX 回调正是如此）。RX handoff 与普通本地投影
        // 必须独立于 PacketBuf.owner_core 保留逻辑队列身份。
        if (physical_queue_override != null and
            lease.physical_owner_core != std.math.maxInt(u16) and
            physical.slot != lease.physical_owner_core)
            return error.OwnerMismatch;
        const logical = try typed_identity.ObjectIdentity.init(.physical_queue, lease.owner_queue, physical.generation);
        self.validateCompletionToken(token, lease.buffer_id, lease.generation) catch return error.StaleLease;
        return .{
            .identity = buffer,
            .physical_queue = physical,
            .logical_owner = logical,
            .lease_id = lease.lease_id,
            .state = state,
            .offset = offset,
            .length = length,
            .completion_token = token,
            .completion_incarnation = lease.completion_incarnation,
        };
    }

    pub const submit = __lane_dispatch.submit;

    pub const initDistributor = __lane_dispatch.initDistributor;

    pub const deinitDistributor = __lane_dispatch.deinitDistributor;

    pub const fanOut = __lane_dispatch.fanOut;

    pub const submitWithPressure = __lane_dispatch.submitWithPressure;

    pub fn pop(self: *AppIoLane, owner_id: u64) anyerror!?descriptor.PacketDescriptor {
        try self.assertOwner(owner_id);
        return self.ingress.pop();
    }

    /// 仅当当前 ingress 描述符正是预期项时才消费它。不匹配时保持 lane 不变，
    /// 使调用方可借助既有的有界扫描/重入队回退维持 FIFO。
    pub fn popExpected(self: *AppIoLane, owner_id: u64, expected: descriptor.PacketDescriptor) anyerror!bool {
        try self.assertOwner(owner_id);
        const head = self.ingress.peek() orelse return false;
        if (head.buffer_id != expected.buffer_id or head.queue_id != expected.queue_id) return false;
        _ = self.ingress.pop();
        return true;
    }

    /// RX handoff 失败后恢复已准入的描述符。
    pub fn requeue(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
        try self.assertOwner(owner_id);
        if (!item.valid(self.backend_queue_id, std.math.maxInt(u32))) return error.InvalidDescriptor;
        if (!self.ingress.push(item)) return error.QueueFull;
    }

    /// 将来自真实后端适配器的元数据准入到有界的队列本地 lane，
    /// 并把其进程内租约从 RX 转移到协议所有权。
    /// 载荷仍由 PacketBuf 拥有；这不是跨进程 UMEM 交接。
    pub fn admit(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor, worker_count: u16) !u16 {
        try self.assertOwner(owner_id);
        const slot = self.leaseSlot(item.buffer_id) orelse return error.LeaseTableFull;
        if (!slot.used) {
            slot.lease = lease_mod.BufferLease.init(item.buffer_id);
            try self.prepareLease(slot, item.buffer_id, std.math.maxInt(u16));
            try slot.lease.acquireRx();
            self.markLeaseBusy(slot);
        }
        try slot.lease.acquireProtocol();
        var admitted = item;
        admitted.generation = slot.lease.generation;
        admitted.lease_id = slot.lease.lease_id;
        const worker = self.submit(owner_id, admitted, worker_count) catch |err| {
            // 准入是事务性的：lane 已满时不得把协议拥有的租约滞留在
            // 固定的本地表中。
            try slot.lease.release(slot.lease.lease_id);
            self.markLeaseFreeSlot(slot);
            return err;
        };
        _ = self.fanOut(admitted, worker);
        return worker;
    }

    /// 连同拥有其载荷的 PacketBuf 一并准入一个描述符。
    pub fn admitPacket(
        self: *AppIoLane,
        owner_id: u64,
        item: descriptor.PacketDescriptor,
        packet: *zlink.buffer.PacketBuf,
        worker_count: u16,
    ) !u16 {
        try self.assertOwner(owner_id);
        const packet_id = @as(u32, @truncate(@intFromPtr(packet)));
        if (item.buffer_id != packet_id or item.queue_id != self.backend_queue_id or
            item.offset != packet.data_off or item.length != packet.data_len or
            self.backend_queue_id > std.math.maxInt(u16) or
            !item.valid(self.backend_queue_id, std.math.maxInt(u32))) return error.InvalidDescriptor;

        const old_queue = packet.lease_queue;
        const old_generation = packet.lease_generation;
        const old_lease_id = packet.lease_id;
        var existing_slot = false;
        const slot = blk: {
            // 新的物理 RX 缓冲在本 lane 中没有活跃逻辑租约；
            // 直接走位图后备的空闲槽路径。只有携带本 lane 当前队列身份的包
            // 才可能是重复准入，此时完整身份查找可保留替换语义，
            // 又不必让每次全新准入都扫描整张表。
            // 队列 0 同时也是 PacketBuf lease_queue 的零值。探测严格表之前
            // 要求完整的非零租约见证；否则每个全新的 queue-0 RX 缓冲都要扫描
            // 全部 65536 个槽。真正的重复准入同时携带 generation 与 lease id。
            if (packet.lease_queue == self.backend_queue_id and
                packet.lease_generation != 0 and packet.lease_id != 0)
            {
                if (self.leaseSlotById(packet_id)) |existing| {
                    existing_slot = true;
                    break :blk existing;
                }
            }
            const free = self.findFreeLeaseSlot(leaseHash(packet_id)) orelse return error.LeaseTableFull;
            break :blk &self.leases[free];
        };
        // leaseSlotById 仅返回 used 槽；findFreeLeaseSlot 仅返回 lease_hot.used==0
        // 的槽（镜像由 markLeaseBusy/markLeaseFreeSlot 严格同步）。用路径标志
        // 代替读取 288B LeaseSlot 上独立的 slot.used 缓存行，避免新准入随机
        // 触碰该行造成额外 cache miss。
        if (existing_slot) {
            slot.lease.release(slot.lease.lease_id) catch {
                swallowed.note(.runtime_best_effort);
            };
            self.markLeaseFreeSlot(slot);
        }

        slot.lease = lease_mod.BufferLease.init(packet_id);
        slot.lease.owner_queue = self.backend_queue_id;
        try self.prepareLease(slot, packet_id, packet.owner_core);
        slot.lease.physical_owner_core = packet.owner_core;
        self.markLeaseBusy(slot);
        errdefer {
            slot.lease.release(slot.lease.lease_id) catch {
                swallowed.note(.runtime_best_effort);
            };
            self.markLeaseFreeSlot(slot);
            packet.lease_queue = old_queue;
            packet.lease_generation = old_generation;
            packet.lease_id = old_lease_id;
        }
        try slot.lease.acquireRx();
        try slot.lease.acquireProtocol();

        var admitted = item;
        admitted.generation = slot.lease.generation;
        admitted.lease_id = slot.lease.lease_id;
        const worker = try self.submit(owner_id, admitted, worker_count);
        packet.lease_queue = @intCast(self.backend_queue_id);
        packet.lease_generation = slot.lease.generation;
        packet.lease_id = slot.lease.lease_id;
        return worker;
    }

    /// 基于哈希的租约槽查找。返回匹配 buffer_id 的槽或用于新准入的
    /// 第一个空闲槽。最坏探测次数 = 表大小，但哈希起始索引使
    /// 即使负载 75% 时平均探测也接近 1–2 次。
    /// 标记租约槽已占用：清除空闲位图位。
    fn markLeaseAllocated(self: *AppIoLane, idx: usize) void {
        lane_lease_manager.markLeaseAllocated(self, idx);
    }

    /// 标记租约槽空闲：设置空闲位图位。
    fn markLeaseFree(self: *AppIoLane, idx: usize) void {
        lane_lease_manager.markLeaseFree(self, idx);
    }

    /// 所属本 self.leases 的指针的槽索引。调用方必须传入 leases 数组内的指针；
    /// 否则该值无意义（越界偏移会被位图路径拒绝）。
    inline fn leaseSlotOffset(self: *AppIoLane, slot: *LeaseSlot) usize {
        return lane_lease_manager.leaseSlotOffset(self, slot);
    }

    /// 统一的租约状态写入：slot.used=true 并清除位图。依赖 self.leases 拥有
    /// *slot —— 所有调用方都通过 leaseSlot / leaseSlotById / 直接 leases 数组
    /// 取得指针，因此该前提普遍成立。
    pub fn markLeaseBusy(self: *AppIoLane, slot: *LeaseSlot) void {
        lane_lease_manager.markLeaseBusy(self, slot);
    }

    /// 统一的租约状态写入：slot.used=false 并设置位图。
    pub fn markLeaseFreeSlot(self: *AppIoLane, slot: *LeaseSlot) void {
        lane_lease_manager.markLeaseFreeSlot(self, slot);
    }

    /// 先用空闲位图查找空闲租约槽，再回退到权威的线性扫描。
    /// slot.used 仍是唯一事实来源。返回槽索引，便于调用方索引 self.leases。
    fn findFreeLeaseSlot(self: *AppIoLane, start: usize) ?usize {
        return lane_lease_manager.findFreeLeaseSlot(self, start);
    }

    /// 将指针派生的 buffer_id 分散到整张租约表。同一 slab 的裸指针共享低位
    /// （所有槽按 128B 对齐），因此表哈希在并发 RX 下会坍缩到约 128 个桶。
    /// 乘法雪崩可打散输入，使每个 buffer_id 落到不同区域。
    inline fn leaseHash(buffer_id: u32) usize {
        return lane_lease_manager.leaseHash(buffer_id);
    }

    pub fn leaseSlot(self: *AppIoLane, buffer_id: u32) ?*LeaseSlot {
        return lane_lease_manager.leaseSlot(self, buffer_id);
    }

    /// 严格的基于哈希的租约查找：从哈希索引开始扫描，直到找到匹配槽或
    /// 遍历完整张表。不会在第一个空闲槽处停止，因为准入期间的碰撞可能
    /// 把条目放到某个中间空闲槽之后（例如前一个占用者被释放造成的
    /// 回填空位）。仅当表中没有任何已用槽携带该 buffer_id 时才返回 null。
    pub fn leaseSlotById(self: *AppIoLane, buffer_id: u32) ?*LeaseSlot {
        return lane_lease_manager.leaseSlotById(self, buffer_id);
    }

    fn freePendingRxSlotForBuffer(self: *AppIoLane, buffer_id: u32) ?*PendingRxHandoff {
        return lane_rx_handoff.freePendingRxSlotForBuffer(self, buffer_id);
    }

    fn freePendingRxSlot(self: *AppIoLane) ?*PendingRxHandoff {
        return lane_rx_handoff.freePendingRxSlot(self);
    }

    fn pendingRxSlot(self: *AppIoLane, envelope: *const rx_envelope.RxEnvelope) ?*PendingRxHandoff {
        return lane_rx_handoff.pendingRxSlot(self, envelope);
    }

    fn clearPendingRxSlot(self: *AppIoLane, pending: *PendingRxHandoff) void {
        lane_rx_handoff.clearPendingRxSlot(self, pending);
    }

    /// 针对源 AppRuntimeIo 的实时 pending 账本校验已入队的 RX envelope。
    /// envelope cookie/token 仅被当作数据处理；用于校验的属主 cookie 与
    /// completion token 来自 detach 时捕获的源账本槽。
    pub fn validateRxHandoff(
        self: *const AppIoLane,
        envelope: *const rx_envelope.RxEnvelope,
        expected_target: typed_identity.AppRuntimeHandle,
    ) !void {
        return lane_rx_handoff.validateRxHandoff(self, envelope, expected_target);
    }

    pub fn pending_rx_count(self: *const AppIoLane) usize {
        return lane_rx_handoff.pending_rx_count(self);
    }

    /// 将 detached RX envelope 标记为待属主侧终态回收。这是 App 拆除期间
    /// 有界邮箱已满时的回退路径；属主在串行化上下文中排空该标记，
    /// 在此之前源账本仍是权威。
    pub fn requestRxReclaim(self: *AppIoLane, envelope: *const rx_envelope.RxEnvelope) !void {
        return lane_rx_handoff.requestRxReclaim(self, envelope);
    }

    /// 在后端适配器上终态回收一个 pending typed RX envelope。
    /// 与 abort-and-requeue 不同，此路径绝不把描述符发布到正在拆除的
    /// ingress lane 中。
    pub fn reclaimRxHandoff(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !void {
        return lane_rx_handoff.reclaimRxHandoff(self, owner_id, envelope);
    }

    /// 排空属主侧终态回收请求。仅当源租约与 PacketBuf 二者都
    /// 已终态回收后才消费请求，因此瞬时属主错误仍可重试。
    fn drainRxReclaimRequests(self: *AppIoLane, owner_id: u64, budget: *usize) !usize {
        return lane_rx_handoff.drainRxReclaimRequests(self, owner_id, budget);
    }

    /// 入队一个源属主 RX 终态动作。该操作只触碰有界邮箱；
    /// 绝不从生产者线程改动源账本。
    pub fn enqueueRxOwnerCommand(self: *AppIoLane, command: rx_owner_command.RxOwnerCommand) !void {
        return lane_rx_handoff.enqueueRxOwnerCommand(self, command);
    }

    pub fn enqueueRxOwnerCommands(self: *AppIoLane, commands: []const rx_owner_command.RxOwnerCommand) usize {
        return lane_rx_handoff.enqueueRxOwnerCommands(self, commands);
    }

    pub fn bindOwnerRxOwnerHot(self: *AppIoLane, slot: *std.atomic.Value(bool)) void {
        self.owner_rx_owner_hot = slot;
    }

    pub fn bindOwnerBindingStampHot(self: *AppIoLane, slot: *std.atomic.Value(u64)) void {
        self.owner_binding_stamp_hot = slot;
    }

    pub fn rxOwnerCommandDepth(self: *const AppIoLane) usize {
        return lane_rx_handoff.rxOwnerCommandDepth(self);
    }

    fn expectedRxTarget(envelope: *const rx_envelope.RxEnvelope) !typed_identity.AppRuntimeHandle {
        return lane_rx_handoff.expectedRxTarget(envelope);
    }

    fn descriptorIdentityMatches(
        command_descriptor: descriptor.PacketDescriptor,
        envelope_descriptor: descriptor.PacketDescriptor,
    ) bool {
        return lane_rx_handoff.descriptorIdentityMatches(command_descriptor, envelope_descriptor);
    }

    fn validateRxOwnerEnvelope(
        self: *const AppIoLane,
        envelope: *const rx_envelope.RxEnvelope,
        command_descriptor: ?descriptor.PacketDescriptor,
    ) !void {
        return lane_rx_handoff.validateRxOwnerEnvelope(self, envelope, command_descriptor);
    }

    pub fn reclaimPhysicalPacket(packet: *zlink.buffer.PacketBuf) void {
        lane_rx_handoff.reclaimPhysicalPacket(packet);
    }

    fn executeAbortAndRequeue(
        self: *AppIoLane,
        owner_id: u64,
        envelope: *const rx_envelope.RxEnvelope,
        command_descriptor: descriptor.PacketDescriptor,
    ) rx_owner_command.Result {
        return lane_rx_handoff.executeAbortAndRequeue(self, owner_id, envelope, command_descriptor);
    }

    fn executeCommit(
        self: *AppIoLane,
        owner_id: u64,
        envelope: *const rx_envelope.RxEnvelope,
        adopted: bool,
    ) rx_owner_command.Result {
        return lane_rx_handoff.executeCommit(self, owner_id, envelope, adopted);
    }

    /// 在后端适配器的串行化上下文上执行一条命令。校验使用 pending 账本
    /// 与完整 typed 身份，绝不用生产者 ID。
    pub fn executeRxOwnerCommand(
        self: *AppIoLane,
        owner_id: u64,
        command: rx_owner_command.RxOwnerCommand,
    ) !rx_owner_command.Result {
        return lane_rx_handoff.executeRxOwnerCommand(self, owner_id, command);
    }

    /// 排空有界的源属主命令。过期/重放命令会作为 `stale_rejected` 被消费；
    /// 它们绝不改动更新的租约代次。
    pub fn drainRxOwnerCommands(self: *AppIoLane, owner_id: u64, budget: usize) !usize {
        return lane_rx_handoff.drainRxOwnerCommands(self, owner_id, budget);
    }

    pub fn releaseBuffer(self: *AppIoLane, owner_id: u64, buffer_id: u32) !void {
        try self.assertOwner(owner_id);
        const slot = self.leaseSlotById(buffer_id) orelse return error.UnknownBuffer;
        try slot.lease.release(slot.lease.lease_id);
        self.markLeaseFreeSlot(slot);
        const idx = @as(usize, @intCast(buffer_id & (LeaseTableSize - 1)));
        self.markLeaseFree(idx);
    }

    /// 注册由协议引擎直接分配的缓冲。RX 缓冲经 admit() 到达，
    /// 而引擎生成的回复在进入 TX 邮箱前需要同样的
    /// protocol -> TX 租约。
    pub fn ensureProtocolLease(self: *AppIoLane, owner_id: u64, buffer_id: u32) !void {
        try self.assertOwner(owner_id);
        if (self.leaseSlot(buffer_id)) |slot| {
            if (slot.used) return;
            slot.lease = lease_mod.BufferLease.init(buffer_id);
            try self.prepareLease(slot, buffer_id, std.math.maxInt(u16));
            self.markLeaseBusy(slot);
            const slot_idx = @as(usize, @intCast(buffer_id & (LeaseTableSize - 1)));
            self.markLeaseAllocated(slot_idx);
            try slot.lease.acquireRx();
            try slot.lease.acquireProtocol();
            return;
        }
        return error.LeaseTableFull;
    }

    pub const detachTxLease = lane_detached_tx.detachTxLease;
    pub const detachTxLeaseWithPacket = lane_detached_tx.detachTxLeaseWithPacket;
    pub const detachTxLeaseWithPacketForPhysicalQueue = lane_detached_tx.detachTxLeaseWithPacketForPhysicalQueue;
    pub const detachTxLeaseInternal = lane_detached_tx.detachTxLeaseInternal;
    pub const txEnvelopeFromLease = lane_detached_tx.txEnvelopeFromLease;
    pub const txEnvelopeFromLeaseForPhysicalQueue = lane_detached_tx.txEnvelopeFromLeaseForPhysicalQueue;
    pub const detachTxEnvelope = lane_detached_tx.detachTxEnvelope;
    pub const detachTxEnvelopeForPhysicalQueue = lane_detached_tx.detachTxEnvelopeForPhysicalQueue;
    pub const restoreDetachedTxLease = lane_detached_tx.restoreDetachedTxLease;
    pub const adoptTxLease = lane_detached_tx.adoptTxLease;
    pub const adoptTxLeasePacket = lane_detached_tx.adoptTxLeasePacket;
    pub const adoptTxEnvelope = lane_detached_tx.adoptTxEnvelope;

    /// 将一个协议拥有的 RX PacketBuf detach 为自包含 envelope。
    pub fn detachRxLease(
        self: *AppIoLane,
        owner_id: u64,
        packet: *zlink.buffer.PacketBuf,
        target_runtime_id: u16,
        target_generation: u32,
    ) !rx_envelope.RxEnvelope {
        return self.detachRxLeaseWithMetadata(owner_id, packet, target_runtime_id, target_generation, 0, 0);
    }

    pub fn detachRxLeaseWithMetadata(
        self: *AppIoLane,
        owner_id: u64,
        packet: *zlink.buffer.PacketBuf,
        target_runtime_id: u16,
        target_generation: u32,
        flow_hash: u64,
        timestamp_ns: u64,
    ) !rx_envelope.RxEnvelope {
        const target = typed_identity.AppRuntimeHandle.init(target_runtime_id, target_generation) catch return error.InvalidDescriptor;
        if (self.backend_queue_id > std.math.maxInt(u16)) return error.InvalidDescriptor;
        return self.detachRxLeaseWithHandleAndMetadata(owner_id, packet, target, flow_hash, timestamp_ns);
    }

    /// 感知代次的 RX detach 入口。完整 AppRuntimeHandle 仍是权威；
    /// 旧版 u16/u32 投影仅作为兼容元数据由 RxEnvelope.fromAppRuntime 填充。
    /// 原地构造版 detach：把权威 envelope 直接写入源账本槽
    /// `pending.envelope` 并返回该槽内指针，消除 424B 按值返回与再写入账本的拷贝。
    /// 调用方只可在同一属主线程、该 pending 槽被终结/复用之前使用返回指针
    /// （`submitTypedRxItemImpl` 的同步提交路径满足该条件）。
    pub fn detachRxLeaseWithHandleAndMetadataInto(
        self: *AppIoLane,
        owner_id: u64,
        packet: *zlink.buffer.PacketBuf,
        target: typed_identity.AppRuntimeHandle,
        flow_hash: u64,
        timestamp_ns: u64,
    ) !*rx_envelope.RxEnvelope {
        try self.assertOwner(owner_id);
        const buffer_id = @as(u32, @truncate(@intFromPtr(packet)));
        const pending = self.freePendingRxSlotForBuffer(buffer_id) orelse return error.RxHandoffLedgerFull;
        if (target.generation == 0) return error.InvalidDescriptor;
        const slot = self.leaseSlotById(buffer_id) orelse return error.UnknownBuffer;
        if (slot.lease.owner != .protocol or slot.lease.owner_queue != self.backend_queue_id)
            return error.InvalidTransition;
        if (packet.lease_queue != self.backend_queue_id or
            packet.lease_generation != slot.lease.generation or
            packet.lease_id != slot.lease.lease_id)
            return error.StaleLease;
        try slot.lease.detachRx(slot.lease.lease_id);
        packet.lease_id = slot.lease.lease_id;
        const source_typed = try self.typedProjection(&slot.lease, .rx_handoff, packet.data_off, packet.data_len, null);
        const token = try self.issueLeaseToken(
            buffer_id,
            slot.lease.generation,
            &slot.completion_token,
        );
        const out = &pending.envelope;
        try self.makeRxEnvelopeInto(
            out,
            token,
            target,
            packet,
            .{ .flow_hash = flow_hash, .timestamp_ns = timestamp_ns },
            &source_typed,
        );
        // detachRx 会推进逻辑租约 ID。envelope 描述符必须携带
        // detach 之后的身份，而非 detach 之前的 ingress 副本。
        out.descriptor.generation = slot.lease.generation;
        out.descriptor.lease_id = slot.lease.lease_id;
        // 为兼容消费者保持旧版投影同步；
        // AppRuntimeIo token 与 typed 租约才是权威。
        out.lease.completion_token = &slot.completion_token;
        self.validateCompletionToken(
            source_typed.completion_token orelse return error.InvalidDescriptor,
            buffer_id,
            slot.lease.generation,
        ) catch return error.InvalidDescriptor;
        out.validateTypedBoundary(self.backend_queue_id, target, null) catch return error.InvalidDescriptor;
        pending.reclaim_lock.lock();
        pending.tombstone = false;
        pending.reclaim_requested.store(false, .release);
        pending.source_owner_cookie = @as(*const anyopaque, @ptrCast(self));
        pending.completion_token = &slot.completion_token;
        pending.used = true;
        pending.reclaim_lock.unlock();
        return out;
    }

    pub fn detachRxLeaseWithHandleAndMetadata(
        self: *AppIoLane,
        owner_id: u64,
        packet: *zlink.buffer.PacketBuf,
        target: typed_identity.AppRuntimeHandle,
        flow_hash: u64,
        timestamp_ns: u64,
    ) !rx_envelope.RxEnvelope {
        const out = try self.detachRxLeaseWithHandleAndMetadataInto(owner_id, packet, target, flow_hash, timestamp_ns);
        return out.*;
    }

    /// 面向 pre-ledger envelope 的兼容适配器。typed RX envelope
    /// 必须显式使用带源 runtime 的 `adoptRxLeaseOnQueue`。
    pub fn adoptRxLease(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !descriptor.PacketDescriptor {
        if (envelope.typed_lease != null) return error.InvalidDescriptor;
        return self.adoptLegacyRxLease(owner_id, envelope, @as(u32, envelope.target_runtime_id));
    }

    fn adoptLegacyRxLease(
        self: *AppIoLane,
        owner_id: u64,
        envelope: *const rx_envelope.RxEnvelope,
        target_queue_id: u32,
    ) !descriptor.PacketDescriptor {
        try self.assertOwner(owner_id);
        const packet = envelope.packet orelse return error.InvalidDescriptor;
        if (target_queue_id != self.backend_queue_id or self.backend_queue_id > std.math.maxInt(u16))
            return error.InvalidDescriptor;
        const slot = self.leaseSlot(envelope.lease.buffer_id) orelse return error.LeaseTableFull;
        if (slot.used) return error.InvalidTransition;
        envelope.validate(envelope.source_queue_id, envelope.target_runtime_id, envelope.target_generation, null) catch
            return error.InvalidDescriptor;
        var adopted = envelope.lease;
        try adopted.adoptRx(adopted.lease_id, self.backend_queue_id);
        slot.lease = adopted;
        packet.lease_queue = @intCast(self.backend_queue_id);
        packet.lease_id = adopted.lease_id;
        var result = envelope.descriptor;
        result.queue_id = self.backend_queue_id;
        result.lease_id = adopted.lease_id;
        return result;
    }

    /// 仅在源 AppIoLane 独立认证其活跃 pending 账本槽之后才接纳
    /// typed RX envelope。目标队列仍是逻辑属主；
    /// typed 物理队列身份在此 handoff 期间绝不重写。
    pub fn adoptRxLeaseOnQueue(
        self: *AppIoLane,
        source: *const AppIoLane,
        owner_id: u64,
        envelope: *const rx_envelope.RxEnvelope,
        target_queue_id: u32,
        expected_target: typed_identity.AppRuntimeHandle,
    ) !descriptor.PacketDescriptor {
        try self.assertOwner(owner_id);
        source.validateRxHandoff(envelope, expected_target) catch return error.InvalidDescriptor;
        const packet = envelope.packet orelse return error.InvalidDescriptor;
        if (target_queue_id != self.backend_queue_id or self.backend_queue_id > std.math.maxInt(u16))
            return error.InvalidDescriptor;
        const slot = self.leaseSlot(envelope.lease.buffer_id) orelse return error.LeaseTableFull;
        if (slot.used) return error.InvalidTransition;
        var adopted = envelope.lease;
        try adopted.adoptRx(adopted.lease_id, self.backend_queue_id);
        slot.lease = adopted;
        self.markLeaseBusy(slot);
        packet.lease_queue = @intCast(self.backend_queue_id);
        packet.lease_id = adopted.lease_id;
        var result = envelope.descriptor;
        result.queue_id = self.backend_queue_id;
        result.lease_id = adopted.lease_id;
        return result;
    }

    /// 在包进入 Engine 前回滚目标侧 RX 接纳。
    /// 提交之前，源 handoff 账本仍是权威。
    pub fn abortAdoptedRx(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !void {
        try self.assertOwner(owner_id);
        const slot = self.leaseSlotById(envelope.lease.buffer_id) orelse return error.UnknownBuffer;
        if (slot.lease.owner != .protocol or slot.lease.owner_queue != self.backend_queue_id)
            return error.InvalidTransition;
        try slot.lease.release(slot.lease.lease_id);
        self.markLeaseFreeSlot(slot);
    }

    /// 完成一次已拷贝进 App 自有缓冲的 RX handoff。
    /// 与 commitRxHandoff 不同，此路径不把 detached 租约转移到另一 AppIoLane，
    /// 因此必须在物理 PacketBuf 被回收之前终止源逻辑租约。
    pub fn completeRxCopy(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !void {
        try self.assertOwner(owner_id);
        const pending = self.pendingRxSlot(envelope) orelse return error.StaleLease;
        const slot = self.leaseSlotById(envelope.lease.buffer_id) orelse return error.StaleLease;
        if (slot.lease.owner != .rx_handoff or slot.lease.lease_id != pending.envelope.lease.lease_id)
            return error.StaleLease;
        try slot.lease.release(slot.lease.lease_id);
        self.markLeaseFreeSlot(slot);
        self.clearPendingRxSlot(pending);
    }
    pub fn commitRxHandoff(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !void {
        try self.assertOwner(owner_id);
        const pending = self.pendingRxSlot(envelope) orelse return error.StaleLease;
        const slot = self.leaseSlotById(envelope.lease.buffer_id) orelse return error.StaleLease;
        if (slot.lease.owner != .rx_handoff or slot.lease.lease_id != envelope.lease.lease_id)
            return error.StaleLease;
        try slot.lease.release(slot.lease.lease_id);
        self.markLeaseFreeSlot(slot);
        self.clearPendingRxSlot(pending);
    }

    pub fn abortRxHandoff(self: *AppIoLane, owner_id: u64, envelope: *const rx_envelope.RxEnvelope) !void {
        try self.assertOwner(owner_id);
        const pending = self.pendingRxSlot(envelope) orelse return error.StaleLease;
        pending.reclaim_lock.lock();
        defer pending.reclaim_lock.unlock();
        const source = pending.envelope;
        const packet = source.packet orelse return error.InvalidDescriptor;
        if (source.lease.owner != .rx_handoff or source.lease.owner_queue != self.backend_queue_id)
            return error.InvalidTransition;
        var restored = source.lease;
        try restored.abortRx(restored.lease_id);
        const slot = self.leaseSlotById(restored.buffer_id) orelse return error.LeaseTableFull;
        slot.lease = restored;
        packet.lease_queue = @intCast(self.backend_queue_id);
        packet.lease_id = restored.lease_id;
        lane_rx_handoff.clearPendingRxSlotLocked(self, pending);
        self.markLeaseBusy(slot);
    }

    pub fn releaseRxLease(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor, packet: *zlink.buffer.PacketBuf) !void {
        try self.assertOwner(owner_id);
        const slot = self.leaseSlotById(item.buffer_id) orelse return error.UnknownBuffer;
        if (slot.lease.owner != .protocol or slot.lease.owner_queue != self.backend_queue_id or
            packet.lease_id != slot.lease.lease_id or item.lease_id != slot.lease.lease_id or
            item.generation != slot.lease.generation) return error.StaleLease;
        try slot.lease.release(slot.lease.lease_id);
        self.markLeaseFreeSlot(slot);
    }

    pub const markTxCompletion = lane_detached_tx.markTxCompletion;
    pub const beginTxSubmit = lane_detached_tx.beginTxSubmit;
    pub const requeueUnsentTx = lane_detached_tx.requeueUnsentTx;
    pub const completeTxPacket = lane_detached_tx.completeTxPacket;
    pub const abortTx = lane_detached_tx.abortTx;
    pub const completeTx = lane_detached_tx.completeTx;
    pub const completeDetachedTerminal = lane_detached_tx.completeDetachedTerminal;
    pub const abortDetachedTerminal = lane_detached_tx.abortDetachedTerminal;
    pub const rollbackDetachedTerminal = lane_detached_tx.rollbackDetachedTerminal;
    pub const abortDetachedTx = lane_detached_tx.abortDetachedTx;
    pub const abortDetachedRecord = lane_detached_tx.abortDetachedRecord;

    /// Runtime 崩溃后回收仍归其所有的每个租约。这是后端适配器操作：
    /// 它使 protocol/TX/completion 所有权失效，
    /// 但不允许失败的 Runtime 回收物理缓冲。
    pub fn recoverAfterRuntimeCrash(self: *AppIoLane, owner_id: u64) !usize {
        return lane_rx_handoff.recoverAfterRuntimeCrash(self, owner_id);
    }

    pub fn noteRx(self: *AppIoLane, owner_id: u64) anyerror!void {
        try self.assertOwner(owner_id);
        self.rx_batches += 1;
    }

    pub fn noteTx(self: *AppIoLane, owner_id: u64) anyerror!void {
        try self.assertOwner(owner_id);
        self.tx_batches += 1;
    }

    pub fn rxBatchCount(self: *const AppIoLane) u64 {
        return self.rx_batches;
    }

    pub fn txBatchCount(self: *const AppIoLane) u64 {
        return self.tx_batches;
    }

    pub fn enqueueTx(self: *AppIoLane, owner_id: u64, item: descriptor.PacketDescriptor) !void {
        try self.assertOwner(owner_id);
        if (!item.valid(self.backend_queue_id, std.math.maxInt(u32))) return error.InvalidDescriptor;
        if (!self.tx.enqueue(item)) return error.QueueFull;
    }

    pub fn dequeueTx(self: *AppIoLane, owner_id: u64) anyerror!?descriptor.PacketDescriptor {
        try self.assertOwner(owner_id);
        return self.tx.dequeue();
    }
};
