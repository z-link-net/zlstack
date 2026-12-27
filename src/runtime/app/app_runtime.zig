//! 基于 AppProtocolRuntime 的 AppRuntime 对外门面。
//!
//! AppRuntime 持有逻辑协议运行时与 AppIoLane；物理队列、XSK、UMEM 与环
//! 均为挂载到该逻辑 lane 的后端资源。
const std = @import("std");
const config_mod = @import("../../config.zig");
const app_protocol = @import("app_protocol_runtime.zig");
const app_handle = @import("app_handle.zig");
const completion = @import("../../core/completion.zig");
const runtime_api = @import("../core/init.zig");
const runtime_lanes = @import("app_runtime_lanes.zig");
const queue_runtime = @import("app_io_lane.zig");
const runtime_context = @import("../core/runtime_context.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");
const rx_owner_command = @import("../datapath/rx_owner_command.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const zlink = @import("zlink");
const execution_paths = @import("../../observability/execution_path_counters.zig");
const uds_obs = @import("../../ipc/uds/state_observability.zig");
const app_shard_mod = @import("app_shard.zig");
const __app_runtime_shard = @import("app_runtime_shard.zig");
const __app_runtime_spsc = @import("app_runtime_spsc.zig");
const __app_runtime_accept = @import("app_runtime_accept.zig");
const __app_runtime_query = @import("app_runtime_query.zig");
const __app_runtime_rx_drain = @import("app_runtime_rx_drain.zig");
const __app_runtime_send = @import("app_runtime_send.zig");
const __app_runtime_lifecycle = @import("app_runtime_lifecycle.zig");
const swallowed = @import("../../common/swallowed.zig");

pub const AppRuntime = struct {
    pub const CompletionFn = app_protocol.CompletionFn;
    pub const RX_RESIDUAL_CAPACITY: usize = 1024;

    fn shouldReportPressure(count: usize) bool {
        return count == 1 or (count & (count - 1)) == 0;
    }

    app_id: u32,
    runtime_id: u16,
    generation: u64,
    allocator: std.mem.Allocator,
    protocol: *app_protocol.AppProtocolRuntime,
    /// 面向多 worker 扩展的 per-shard 协议运行时。每个 shard 拥有独立
    /// Engine、SessionTable 与 protocol_lock。shard 0 始终存在，
    /// 并由 `protocol` 别名指向以保持向后兼容。
    app_shards: []app_shard_mod.AppShardRuntime,
    /// AppRuntime 持有该 IO lane。后端队列/环资源在 bind 时惰性挂载；
    /// 注册时立即创建逻辑 lane。
    io_lane: *queue_runtime.AppIoLane,
    /// 物理后端绑定仅在迁移期作为适配器保留，
    /// 并不构成 AppRuntime 的所有权身份。
    lanes: runtime_lanes.AppRuntimeBackendBindings,
    /// Factory 元数据仅保存值。AppRuntime 仍是协议对象的所有者；
    /// shard engine 只能经由未来的
    /// 显式多 worker 执行门控添加。
    shards: app_shard_mod.Factory,
    /// port -> per-shard 协议 listener 句柄（下标即 shard 索引）。
    /// 仅在 app_shard_count > 1 时填充，使 accept/close 能分发到所有
    /// 必须为同一 port 持有 listener 的 shard engine。
    listener_shard_handles: std.AutoHashMap(u16, []u64),
    udp_shard_handles: std.AutoHashMap(u16, []u64),
    udp_handles_lock: @import("../../ipc/uds/app.zig").Mutex = .{},
    completion_fn: ?CompletionFn = null,
    completion_user_data: ?*anyopaque = null,
    tx_inflight: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    protocol_command_lane_enabled: std.atomic.Value(bool) = .init(false),
    accept_shard_cursor: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    next_runtime_lease_id: std.atomic.Value(u64) = std.atomic.Value(u64).init(1),
    /// AppRuntime 持有的 stable clone 仅在包身份与其值 lease 都匹配
    /// 该注册表条目时才释放。这堵住了陈旧 owner 归还
    /// 已复用 pool 槽位的缺口。
    stable_packet_leases: std.AutoHashMap(usize, u64),
    stable_packet_lease_lock: @import("../../ipc/uds/app.zig").Mutex = .{},
    stable_packet_guard_rejects: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    stable_packet_guard_sampled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// App worker 持有、并在其 join 后由 teardown 复用的 claim 能力。
    /// 仅凭逻辑 runtime id 并不够，因为它会跨 runtime 代际
    /// 被有意复用。
    rx_consumer_token: u64 = runtime_context.RuntimeContext.RX_NO_CONSUMER,
    /// 源 owner 的 rollback 命令尚无法入队的 envelope。
    /// 在 owner 返回终态结果之前，它们可在此 App Runtime 上恢复；
    /// 从 mailbox 出队后绝不丢弃。
    rx_residuals: [RX_RESIDUAL_CAPACITY]rx_envelope.RxEnvelope = undefined,
    rx_residual_head: usize = 0,
    rx_residual_tail: usize = 0,
    rx_residual_count: usize = 0,
    rx_residual_overflow: usize = 0,
    rx_spsc_cursors: []usize = &.{},
    rx_clone_fail_count: u32 = 0,
    rx_ingest_diag_count: u32 = 0,
    /// P0 观测：以 envelope 既有 timestamp 采样 RX 交接驻留最大年龄，只在
    /// 每次非空 drain 首个有效包计算，不增加逐包时钟读取。
    rx_ring_age_max_ns: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    rx_ring_age_samples: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 创建该运行时的配置快照；热路径从此处读取 per-runtime 开关
    /// （如 typed_rx_zero_copy），而非进程全局配置，
    /// 以便测试夹具和不同 App 各自不同。
    cfg: config_mod.Config = undefined,
    /// Typed-RX 零拷贝收养计数（按批次；按包粒度选项见下）。
    rx_adoption_batches: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 按包粒度的零拷贝收养计数，用于可观测性。
    rx_adoptions: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    /// Typed-RX 零拷贝收养计数，用于可观测性：未经 engine-pool 克隆
    /// 直接交给 App Engine 的物理缓冲区数量。
    pub fn rxAdoptions(self: *const AppRuntime) u64 {
        return self.rx_adoptions.load(.monotonic);
    }

    pub fn noteRxRingAge(self: *AppRuntime, rx_timestamp_ns: u64, now_ns: u64) void {
        if (rx_timestamp_ns == 0 or now_ns <= rx_timestamp_ns) return;
        const age_ns = now_ns - rx_timestamp_ns;
        _ = self.rx_ring_age_samples.fetchAdd(1, .monotonic);
        var current = self.rx_ring_age_max_ns.load(.monotonic);
        while (age_ns > current) {
            current = self.rx_ring_age_max_ns.cmpxchgStrong(current, age_ns, .monotonic, .monotonic) orelse break;
        }
    }

    /// 为一次 typed handoff 物化 RX cargo。启用 mem 零拷贝且源缓冲区上存在
    /// 有效 reclaim 回调时，直接收养物理缓冲区，而不是把载荷克隆进
    /// App Engine pool：此时源 commit 只需关闭其 pending 账本，
    /// 缓冲区自身的回调会把最终的 App-engine pool.free 路由回
    /// 物理 QueueOwner。不满足这些前置条件时，退回到携带载荷的
    /// engine-pool 克隆。
    /// 调用方经由既有 rollback 处理来传送
    /// error.OutOfMemory / error.InvalidLease。
    pub fn rxCargo(self: *AppRuntime, engine: *zlink.Engine, packet: *zlink.buffer.PacketBuf) !struct { cargo: *zlink.buffer.PacketBuf, adopted: bool } {
        // 只收养真正的物理 RX 缓冲区：AF_XDP claim 路径会用物理 reclaim
        // 回调注册标记为其打标。没有该标记的缓冲区（模拟/tap/预置测试包）
        // 保持走拷贝路径。
        // 收养通过 typed_rx_zero_copy 开关选择启用，直到硬件门控
        // 验证了 deferred-reclaim 记账后才放开。
        if (self.cfg.typed_rx_zero_copy and
            packet.free_cb != null and
            packet.completion_cb == queue_runtime.physicalRxCallbackRegistrationMarker)
        {
            _ = self.rx_adoptions.fetchAdd(1, .monotonic);
            _ = uds_obs.counters.rx_adopted_total.fetchAdd(1, .monotonic);
            return .{ .cargo = packet, .adopted = true };
        }
        _ = uds_obs.counters.rx_clone_total.fetchAdd(1, .monotonic);
        const copy_len = packet.data_len;
        if (packet.data_off > packet.buf_len or copy_len > packet.buf_len - packet.data_off)
            return error.InvalidLease;
        const clone = try engine.pool.alloc(@intCast(self.runtime_id), copy_len);
        clone.data_off = engine.pool.packet_headroom;
        clone.data_len = copy_len;
        clone.l2_len = packet.l2_len;
        clone.l3_len = packet.l3_len;
        clone.l4_len = packet.l4_len;
        clone.ol_flags = packet.ol_flags;
        if (clone.data_off > clone.buf_len or copy_len > clone.buf_len - clone.data_off) {
            engine.pool.free(clone);
            return error.InvalidLease;
        }
        @memcpy(clone.buf_addr[clone.data_off .. clone.data_off + copy_len], packet.buf_addr[packet.data_off .. packet.data_off + copy_len]);
        return .{ .cargo = clone, .adopted = false };
    }

    // Task 拆分：生命周期移至 app_runtime_lifecycle.zig（纯搬移）。
    pub const create = __app_runtime_lifecycle.create;
    pub const createWithHandle = __app_runtime_lifecycle.createWithHandle;
    pub const deinit = __app_runtime_lifecycle.deinit;

    pub fn isRunning(self: *const AppRuntime) bool {
        return self.protocol.isActive();
    }

    pub fn shardCount(self: *const AppRuntime) usize {
        return self.app_shards.len;
    }

    pub const shardRuntime = __app_runtime_shard.shardRuntime;

    pub const shardProtocolContext = __app_runtime_shard.shardProtocolContext;

    pub const shardSessionTable = __app_runtime_shard.shardSessionTable;

    pub const shardEngine = __app_runtime_shard.shardEngine;

    pub const ownsListenerPort = __app_runtime_shard.ownsListenerPort;

    pub fn sessionTable(self: *AppRuntime) *@import("../../core/session.zig").SessionTable {
        return &self.protocol.context.sessions;
    }

    pub fn protocolEngine(self: *AppRuntime) ?*zlink.Engine {
        return self.protocol.context.protocolEngine();
    }

    pub fn runtimeHandle(self: *const AppRuntime) app_handle.AppRuntimeHandle {
        return .{ .slot = self.runtime_id, .generation = self.generation };
    }

    pub fn appShardCount(self: *const AppRuntime) usize {
        return self.shards.count();
    }

    pub const selectAppShardForNewFlow = __app_runtime_shard.selectAppShardForNewFlow;

    pub fn ioLane(self: *AppRuntime) *queue_runtime.AppIoLane {
        return self.io_lane;
    }

    /// 物理 QueueOwner lane 通过 bindBackendLane() 绑定。注册之后，
    /// 逻辑 AppRuntime lane 有意绝不提升为第二个
    /// lease 权威。
    pub fn attachBackendQueue(self: *AppRuntime, backend_queue_id: u32, worker_id: u64) !void {
        _ = self;
        _ = backend_queue_id;
        _ = worker_id;
        return error.PhysicalLaneOwnedByQueueOwner;
    }

    pub fn assertHandle(self: *const AppRuntime, handle: app_handle.AppRuntimeHandle) !void {
        if (!self.runtimeHandle().same(handle)) return error.StaleGeneration;
    }

    /// App worker 及其 join 后 teardown 路径使用的稳定 token。mailbox
    /// 是该 RuntimeContext 私有的，因此槽位已足够；代际仍属于
    /// envelope 校验的一部分，而非所有权。
    pub fn rxConsumerId(self: *const AppRuntime) u64 {
        return @as(u64, self.runtime_id) + 1;
    }

    /// 在启动排空循环前认领 App worker 的 typed RX mailbox。
    pub fn claimTypedRxConsumer(self: *AppRuntime) !void {
        if (self.rx_consumer_token == runtime_context.RuntimeContext.RX_NO_CONSUMER) {
            self.rx_consumer_token = try self.protocol.context.claimRxConsumer(self.rxConsumerId());
            if (self.app_shards.len > 0) {
                self.app_shards[0].rx_consumer_token = self.rx_consumer_token;
            }
        }
    }

    /// 借用存活物理 AppRuntimeIo 的 typed RX/TX lane。此操作仅
    /// 发布从 App 协议运行时到 owner 的路由；它不会转移
    /// AF_XDP 队列、UMEM、环或 reclaim 所有权。
    pub fn bindBackendLane(
        self: *AppRuntime,
        source: *queue_runtime.AppIoLane,
        owner_context: *runtime_context.RuntimeContext,
    ) !void {
        try self.lanes.bind(source, owner_context);
        errdefer self.lanes.unbind(source) catch {
            swallowed.note(.runtime_best_effort);
        };
        if (self.protocol.context.executionOwner() == 0) {
            const mode: runtime_context.RuntimeContext.ExecutionMode = if (source.bindingSnapshot()) |snapshot|
                if (snapshot.affinity.direct()) .colocated_queue_owner else .cross_core_app_worker
            else
                .app_worker;
            try self.protocol.context.ensureExecutionOwner(source.ownerId(), mode);
        }
    }

    pub fn unbindBackendLane(self: *AppRuntime, source: *queue_runtime.AppIoLane) !void {
        return self.lanes.unbind(source);
    }

    pub fn backendLaneCount(self: *const AppRuntime) usize {
        return self.lanes.count();
    }

    /// 为诊断目的以值形式复制物理后端适配器身份。
    pub fn copyBackendDiagnostics(self: *const AppRuntime, queue_ids: []u32, owner_ids: []u64) usize {
        return self.lanes.copyBackendDiagnostics(queue_ids, owner_ids);
    }

    pub fn submitRxEnvelope(
        self: *AppRuntime,
        source: *queue_runtime.AppIoLane,
        envelope: *const rx_envelope.RxEnvelope,
    ) !void {
        return self.submitRxEnvelopeToShard(self.shardForHeaderHash(envelope.descriptor.flow_hash), source, envelope);
    }

    /// 把 RX envelope 提交到拥有该 flow 的 shard 的 RuntimeContext。
    /// `shard_index` 必须由*规范化 flow key*派生（一条流的每个包
    /// 哈希相同）；瞬时头哈希在 SYN/DATA/ACK 之间不同，
    /// 会把一个连接散落到多个 shard。
    pub fn submitRxEnvelopeToShard(
        self: *AppRuntime,
        shard_index: usize,
        source: *queue_runtime.AppIoLane,
        envelope: *const rx_envelope.RxEnvelope,
    ) !void {
        return self.lanes.submitRxToShard(shard_index, self.rxContextForShard(shard_index), source, envelope);
    }

    pub const shardForFlowKey = __app_runtime_shard.shardForFlowKey;

    const shardForHeaderHash = __app_runtime_shard.shardForHeaderHash;

    pub fn rxContextForShard(self: *const AppRuntime, shard_index: usize) *runtime_context.RuntimeContext {
        if (shard_index < self.app_shards.len) return self.app_shards[shard_index].protocol.context;
        return self.protocol.context;
    }

    /// 由瞬时头哈希派生的 RX envelope 目标 RuntimeContext
    /// （仅兼容路径）。
    fn rxContextForEnvelope(self: *const AppRuntime, envelope: *const rx_envelope.RxEnvelope) *runtime_context.RuntimeContext {
        return self.rxContextForShard(self.shardForHeaderHash(envelope.descriptor.flow_hash));
    }

    pub const reserveRxEnvelope = __app_runtime_spsc.reserveRxEnvelope;

    pub const reserveRxEnvelopeToShard = __app_runtime_spsc.reserveRxEnvelopeToShard;

    pub const commitReservedRx = __app_runtime_spsc.commitReservedRx;

    pub const cancelReservedRx = __app_runtime_spsc.cancelReservedRx;

    pub const recordRxSpscSourceDetach = __app_runtime_spsc.recordRxSpscSourceDetach;

    pub const recordRxSpscSourceDetachForShard = __app_runtime_spsc.recordRxSpscSourceDetachForShard;

    pub const recordRxSpscSourceRestore = __app_runtime_spsc.recordRxSpscSourceRestore;

    pub const recordRxSpscSourceRestoreForShard = __app_runtime_spsc.recordRxSpscSourceRestoreForShard;

    pub const recordRxSpscRecoveryRequired = __app_runtime_spsc.recordRxSpscRecoveryRequired;

    pub const recordRxSpscRecoveryRequiredForShard = __app_runtime_spsc.recordRxSpscRecoveryRequiredForShard;

    pub const popReservedRx = __app_runtime_spsc.popReservedRx;

    pub const popReservedRxForShard = __app_runtime_spsc.popReservedRxForShard;

    pub const rxSpscAccounting = __app_runtime_spsc.rxSpscAccounting;

    pub const copyRxSpscDiagnostics = __app_runtime_spsc.copyRxSpscDiagnostics;

    pub fn submitTxEnvelope(
        self: *AppRuntime,
        target_queue_id: u32,
        producer_owner_id: u64,
        envelope: *const tx_envelope.TxEnvelope,
    ) !void {
        return self.lanes.submitTx(target_queue_id, producer_owner_id, envelope);
    }

    pub fn retainRxResidual(self: *AppRuntime, envelope: *const rx_envelope.RxEnvelope) bool {
        if (self.rx_residual_count == self.rx_residuals.len) {
            self.rx_residual_overflow += 1;
            // 源 pending 账本仍持有该 lease。显式上报溢出，
            // 使恢复能基于该账本，而不是
            // 把此当作成功的终态动作。
            if (shouldReportPressure(self.rx_residual_overflow)) {
                std.log.warn("App Runtime typed RX residual storage full app_id={} queue={} overflow={}", .{ self.app_id, envelope.source_queue_id, self.rx_residual_overflow });
            }
            return false;
        }
        self.rx_residuals[self.rx_residual_tail] = envelope.*;
        self.rx_residual_tail = (self.rx_residual_tail + 1) % self.rx_residuals.len;
        self.rx_residual_count += 1;
        if (shouldReportPressure(self.rx_residual_count)) {
            std.log.warn("App Runtime retained typed RX rollback residual app_id={} queue={} count={}", .{ self.app_id, envelope.source_queue_id, self.rx_residual_count });
        }
        return true;
    }

    pub fn retryRxResiduals(self: *AppRuntime) void {
        while (self.rx_residual_count != 0) {
            const envelope = self.rx_residuals[self.rx_residual_head];
            const source = self.lanes.sourceForBackendQueueAny(envelope.source_queue_id) orelse break;
            self.protocol.context.enqueueRxOwnerCommand(source, &envelope, .{ .requeue = envelope.descriptor }) catch {
                // 没有 pending 账本的存活源已通过其 owner 侧 reclaim
                // 请求消费了残留。该终态动作之后不要重放
                // 陈旧的值。
                if (source.isLive()) {
                    source.validateRxHandoff(&envelope, self.protocol.context.handle()) catch |validation_err| {
                        if (validation_err != error.StaleLease) break;
                        self.rx_residual_head = (self.rx_residual_head + 1) % self.rx_residuals.len;
                        self.rx_residual_count -= 1;
                        continue;
                    };
                }
                break;
            };
            self.rx_residual_head = (self.rx_residual_head + 1) % self.rx_residuals.len;
            self.rx_residual_count -= 1;
        }
    }

    pub fn rxResidualCount(self: *const AppRuntime) usize {
        return self.rx_residual_count;
    }

    pub fn rxResidualOverflowCount(self: *const AppRuntime) usize {
        return self.rx_residual_overflow;
    }

    /// typed RX mailbox 的当前深度。App worker 循环用它在一波突发
    /// （例如 1 万连接 churn）仍有积压时保持排空模式，
    /// 避免不必要的 drive/flush 跳转与 mailbox_full 丢弃。
    pub fn rxBacklog(self: *const AppRuntime) usize {
        return self.protocol.context.rxDepth();
    }

    pub fn shardRxBacklog(self: *const AppRuntime, shard_index: usize) usize {
        // 在 SPSC 路径上 RuntimeContext mailbox 保持为空；真实
        // 积压位于 reserved/committed lane 槽位。
        if (self.lanes.rxSpscEnabled())
            return self.lanes.rxSpscReadyDepthForShard(shard_index);
        return self.app_shards[shard_index].protocol.context.rxDepth();
    }

    // Task 拆分：typed RX drain 移至 app_runtime_rx_drain.zig（纯搬移）。
    pub const drainTypedRx = __app_runtime_rx_drain.drainTypedRx;
    pub const shardDrainTypedRx = __app_runtime_rx_drain.shardDrainTypedRx;
    pub const shardHasTypedRxPending = __app_runtime_rx_drain.shardHasTypedRxPending;
    const shardDrainTypedRxSpsc = __app_runtime_rx_drain.shardDrainTypedRxSpsc;

    /// 同址 owner 循环入口。Router 决策与源绑定
    /// 已由调用方校验，因此此路径绝不把 envelope 入队到
    /// 目标 RX mailbox，也不重新进入源命令 mailbox。它拷贝进 App Engine
    /// pool，在同一 owner context 上提交源 handoff，
    /// 然后接纳克隆。
    pub fn ingestRxDirect(
        self: *AppRuntime,
        handle: app_handle.AppRuntimeHandle,
        shard_index: usize,
        source: *queue_runtime.AppIoLane,
        owner_id: u64,
        envelope: *const rx_envelope.RxEnvelope,
        now_ns: u64,
    ) !void {
        try self.assertHandle(handle);
        const context = self.rxContextForShard(shard_index);
        try context.enterExecution(owner_id, .colocated_queue_owner);
        defer context.leaveExecution(owner_id) catch |err| {
            std.log.err("AppRuntime direct RX execution owner release failed app_id={} owner={} err={}", .{ self.app_id, owner_id, err });
        };
        const engine = context.protocolEngine() orelse return error.RuntimeNotReady;
        source.validateRxHandoff(envelope, handle) catch return error.InvalidLease;
        const packet = envelope.packet orelse return error.InvalidLease;
        const copy_len = packet.data_len;
        const clone = engine.pool.alloc(@intCast(self.runtime_id), copy_len) catch |err| return err;
        errdefer engine.pool.free(clone);
        clone.data_off = engine.pool.packet_headroom;
        clone.data_len = copy_len;
        clone.l2_len = packet.l2_len;
        clone.l3_len = packet.l3_len;
        clone.l4_len = packet.l4_len;
        clone.ol_flags = packet.ol_flags;
        if (packet.data_off <= packet.buf_len and copy_len <= packet.buf_len - packet.data_off and
            clone.data_off <= clone.buf_len and copy_len <= clone.buf_len - clone.data_off)
        {
            @memcpy(clone.buf_addr[clone.data_off .. clone.data_off + copy_len], packet.buf_addr[packet.data_off .. packet.data_off + copy_len]);
        } else {
            return error.InvalidLease;
        }

        _ = source.executeRxOwnerCommand(owner_id, rx_owner_command.RxOwnerCommand.commitEnvelope(envelope, false)) catch |err| {
            source.requestRxReclaim(envelope) catch {
                swallowed.note(.runtime_best_effort);
            };
            return err;
        };
        engine.ingestBatch(&[_]*zlink.buffer.PacketBuf{clone}, now_ns);
    }

    pub fn rollbackTypedRx(self: *AppRuntime, source: *queue_runtime.AppIoLane, envelope: *const rx_envelope.RxEnvelope) bool {
        self.protocol.context.enqueueRxOwnerCommand(source, envelope, .{ .requeue = envelope.descriptor }) catch |err| {
            // envelope 已从目标 mailbox 移除。保留一个值持有的
            // 残留，直到源 owner 接受终态 abort/requeue 命令；
            // 仅记录日志会丢失该 lease。
            _ = self.retainRxResidual(envelope);
            // 若有界命令 mailbox 已满，在源账本中留下 owner 侧
            // 终态标记。即使此 AppRuntime 在 mailbox 排空之前被拆除，
            // 后端适配器也能回收它，
            // 而不发布悬空 descriptor。
            source.requestRxReclaim(envelope) catch |request_err| {
                std.log.warn("App Runtime owner residual marker failed app_id={} queue={} err={}", .{ self.app_id, envelope.source_queue_id, request_err });
            };
            if (shouldReportPressure(self.rx_residual_count + self.rx_residual_overflow)) {
                std.log.warn("App Runtime typed RX owner rollback enqueue failed app_id={} queue={} err={} residuals={} overflow={}", .{ self.app_id, envelope.source_queue_id, err, self.rx_residual_count, self.rx_residual_overflow });
            }
            return false;
        };
        return true;
    }

    pub fn openUdp(self: *AppRuntime, port: u16) !u64 {
        self.udp_handles_lock.lock();
        defer self.udp_handles_lock.unlock();
        if (self.udp_shard_handles.get(port)) |handles| {
            var closed: usize = 0;
            for (handles, 0..) |handle, index| {
                if (index >= self.app_shards.len or self.app_shards[index].protocol.connIsClosed(handle)) closed += 1;
            }
            if (closed == 0 and handles.len > 0) return handles[0];
            if (closed != handles.len) return error.WouldBlock;
        }
        const per_shard = try self.allocator.alloc(u64, self.app_shards.len);
        errdefer self.allocator.free(per_shard);
        var created: usize = 0;
        errdefer {
            var j = created;
            while (j > 0) {
                j -= 1;
                if (j < self.app_shards.len) {
                    self.app_shards[j].protocol.close(per_shard[j]) catch {
                        swallowed.note(.runtime_best_effort);
                    };
                }
            }
        }
        std.log.info("[APP_RUNTIME_OPEN_UDP] port={} shard_count={}", .{ port, self.app_shards.len });
        for (self.app_shards, 0..) |shard, i| {
            per_shard[i] = try shard.protocol.openUdp(port);
            created += 1;
            std.log.info("[OPEN_UDP] shard={} port={} handle={} shard_engine=0x{x}", .{ i, port, per_shard[i], @intFromPtr(shard.protocol.context.protocolEngine()) });
        }
        const primary_handle = per_shard[0];
        if (self.udp_shard_handles.fetchRemove(port)) |old| self.allocator.free(old.value);
        try self.udp_shard_handles.put(port, per_shard);
        return primary_handle;
    }

    /// 返回已注册的 UDP 组，而不创建替代对象。
    pub fn existingUdp(self: *AppRuntime, port: u16) !u64 {
        self.udp_handles_lock.lock();
        defer self.udp_handles_lock.unlock();
        const handles = self.udp_shard_handles.get(port) orelse return error.BadFd;
        if (handles.len == 0) return error.BadFd;
        for (handles, 0..) |handle, index| {
            if (index >= self.app_shards.len or self.app_shards[index].protocol.connIsClosed(handle)) return error.WouldBlock;
        }
        return handles[0];
    }

    /// 把快照复制到调用方自有存储，可安全跨越 rebind。
    pub fn copyUdpShardHandles(self: *AppRuntime, port: u16, storage: []u64) !?[]u64 {
        self.udp_handles_lock.lock();
        defer self.udp_handles_lock.unlock();
        const handles = self.udp_shard_handles.get(port) orelse return null;
        if (storage.len < handles.len) return error.NoSpaceLeft;
        @memcpy(storage[0..handles.len], handles);
        return storage[0..handles.len];
    }

    /// 幂等 listen：重复 bind 返回已存在的 primary listener 句柄
    /// 而不是失败。在 AppRuntime 层保留
    /// AppProtocolRuntime.listen 的历史语义。
    pub fn listen(self: *AppRuntime, port: u16) !u64 {
        if (self.protocol.context.sessions.findListenerByPort(port)) |listener_id|
            return app_handle.global().bind(self.runtimeHandle(), .listener, 0, listener_id);
        return self.listenExclusive(port);
    }

    /// 在每个 AppShard engine 上注册 listener，使哈希到任 shard 的连接
    /// 都能找到该 listener。返回 shard 0 的不透明句柄以保持 ABI 兼容；
    /// AppRuntime.accept/listener* 会聚合
    /// 存于 listener_shard_handles 的 per-shard 句柄。
    pub fn listenExclusive(self: *AppRuntime, port: u16) !u64 {
        if (self.protocol.context.sessions.findListenerByPort(port) != null) return error.AddressInUse;
        const per_shard = try self.allocator.alloc(u64, self.app_shards.len);
        errdefer self.allocator.free(per_shard);
        var created: usize = 0;
        errdefer {
            var j = created;
            while (j > 0) {
                j -= 1;
                if (j < self.app_shards.len) {
                    self.app_shards[j].protocol.closeListener(per_shard[j]);
                }
            }
        }
        for (self.app_shards, 0..) |shard, i| {
            // 处理部分所有权：已拥有该 port 的 shard
            // 复用其 listener，而不是让整个扇出失败。
            if (shard.protocol.context.sessions.findListenerByPort(port)) |listener_id| {
                per_shard[i] = try app_handle.global().bind(self.runtimeHandle(), .listener, @intCast(i), listener_id);
            } else {
                per_shard[i] = try shard.protocol.listenExclusive(port);
            }
            created += 1;
        }
        const primary_handle = per_shard[0];
        if (self.app_shards.len > 1) {
            if (self.listener_shard_handles.fetchRemove(port)) |old| self.allocator.free(old.value);
            try self.listener_shard_handles.put(port, per_shard);
        } else {
            self.allocator.free(per_shard);
        }
        if (self.completion_fn) |callback| {
            for (self.app_shards) |shard| shard.protocol.setCompletionSink(callback, self.completion_user_data.?);
        }
        return primary_handle;
    }

    pub fn getListenerShardHandles(self: *const AppRuntime, port: u16) ?[]const u64 {
        return self.listener_shard_handles.get(port);
    }

    pub fn closeListener(self: *AppRuntime, listener_handle: u64) void {
        const port = self.protocol.listenerPort(listener_handle) orelse return;
        if (self.listener_shard_handles.fetchRemove(port)) |entry| {
            for (entry.value, 0..) |shard_handle, i| {
                if (i < self.app_shards.len) self.app_shards[i].protocol.closeListener(shard_handle);
            }
            self.allocator.free(entry.value);
            return;
        }
        self.protocol.closeListener(listener_handle);
    }

    pub fn setCompletionSink(self: *AppRuntime, callback: CompletionFn, user_data: *anyopaque) void {
        self.completion_fn = callback;
        self.completion_user_data = user_data;
        self.protocol.setCompletionSink(callback, user_data);
    }

    pub fn drive(self: *AppRuntime, now_ns: u64) !void {
        execution_paths.recordAppShardProtocolDrive();
        try self.protocol.drive(now_ns);
    }

    /// 生产 worker 使用的有界 AppShard 协议 owner 驱动。Engine 信号
    /// 与完成回调共享给定预算，使单个 App 在突发时无法独占
    /// 其执行 owner。
    pub fn driveBounded(self: *AppRuntime, now_ns: u64, budget: usize) !void {
        try self.shardDriveBounded(0, now_ns, budget);
    }

    pub fn shardDriveBounded(self: *AppRuntime, shard_index: usize, now_ns: u64, budget: usize) !void {
        execution_paths.recordAppShardProtocolDrive();
        try self.app_shards[shard_index].protocol.driveBounded(now_ns, budget);
    }

    pub fn enableProtocolCommandLane(self: *AppRuntime) void {
        for (self.app_shards) |shard| shard.protocol.enableProtocolCommandLane();
        self.protocol_command_lane_enabled.store(true, .release);
    }

    pub fn setProtocolCommandWakeFn(
        self: *AppRuntime,
        wake_fn: ?app_protocol.ProtocolCommandWakeFn,
        user_data: ?*anyopaque,
    ) void {
        for (self.app_shards) |shard| shard.protocol.setProtocolCommandWakeFn(wake_fn, user_data);
    }

    pub fn disableProtocolCommandLane(self: *AppRuntime) void {
        for (self.app_shards) |shard| shard.protocol.disableProtocolCommandLane();
        self.protocol_command_lane_enabled.store(false, .release);
    }

    /// 返回纯值协议 Engine 快照，用于管理/调试溯源。
    /// Engine 仍由此 AppRuntime 持有并执行；
    /// 调用方只收到拷贝的计数器。
    pub fn protocolLockDiagnostics(self: *const AppRuntime) app_protocol.ProtocolLockDiagnostics {
        var total = app_protocol.ProtocolLockDiagnostics{};
        for (self.app_shards) |shard| {
            const diag = shard.protocol.protocolLockDiagnostics();
            total.sampled_acquires += diag.sampled_acquires;
            total.contended_acquires += diag.contended_acquires;
            total.wait_ns += diag.wait_ns;
            total.sampled_holds += diag.sampled_holds;
            total.hold_ns += diag.hold_ns;
            total.hold_unattributed += diag.hold_unattributed;
            for (&total.by_caller, diag.by_caller) |*dst, src| {
                dst.add(src);
            }
        }
        return total;
    }

    pub fn protocolCommandDiagnostics(self: *const AppRuntime) app_protocol.ProtocolCommandDiagnostics {
        var total = app_protocol.ProtocolCommandDiagnostics{};
        for (self.app_shards) |shard| {
            const diag = shard.protocol.protocolCommandDiagnostics();
            total.enqueued += diag.enqueued;
            total.executed += diag.executed;
            total.rejected += diag.rejected;
            total.send_batch_commands += diag.send_batch_commands;
            total.send_batch_items += diag.send_batch_items;
        }
        return total;
    }

    pub fn protocolStats(self: *const AppRuntime) zlink.Stats {
        return self.protocol.context.protocolEngine().?.getStats();
    }

    /// 不扫描全部会话哈希桶的周期性诊断快照。
    pub fn protocolStatsFast(self: *const AppRuntime) zlink.Stats {
        return self.protocol.context.protocolEngine().?.getStatsFast();
    }

    /// 返回 App Engine 事件队列是否达到调用方的有界准入水位。
    /// 调度器用该值在接纳更多 RX 之前处理事件；
    /// 不调整也不绕过任何队列。
    pub fn protocolEventPressure(self: *const AppRuntime, high_watermark: usize) bool {
        return self.shardProtocolEventPressure(0, high_watermark);
    }

    /// 分片 Engine 事件队列深度(单次读取,供调用方一次比较多个水位)。
    pub inline fn shardProtocolEventDepth(self: *const AppRuntime, shard_index: usize) usize {
        if (shard_index >= self.app_shards.len) return 0;
        const engine = self.app_shards[shard_index].protocol.context.protocolEngine() orelse return 0;
        return engine.eventQueueDepth();
    }

    pub fn shardProtocolEventPressure(self: *const AppRuntime, shard_index: usize, high_watermark: usize) bool {
        return self.shardProtocolEventDepth(shard_index) >= high_watermark;
    }

    pub fn shardHasPendingAccept(self: *const AppRuntime, shard_index: usize) bool {
        if (shard_index >= self.app_shards.len) return false;
        var it = self.listener_shard_handles.valueIterator();
        while (it.next()) |handles| {
            if (shard_index < handles.*.len) {
                if (self.app_shards[shard_index].protocol.listenerHasPendingAccept(handles.*[shard_index])) return true;
            }
        }
        return false;
    }

    /// App worker 调度器使用的 O(1) 协议工作探测。它有意排除
    /// 仅定时器的工作；那种情况调用方用 shardHasConnections()
    /// 配合自身的定时器节奏。
    pub inline fn shardProtocolWorkPending(self: *const AppRuntime, shard_index: usize) bool {
        if (shard_index >= self.app_shards.len) return false;
        const shard = &self.app_shards[shard_index];
        const context = shard.protocol.context;
        const engine = context.protocolEngine() orelse return false;
        return context.rxDepth() != 0 or
            context.txDepth() != 0 or
            engine.eventQueueDepth() != 0 or
            engine.txRingDepth() != 0;
    }

    pub fn shardHasConnections(self: *const AppRuntime, shard_index: usize) bool {
        if (shard_index >= self.app_shards.len) return false;
        return self.app_shards[shard_index].protocol.context.sessions.countConns() != 0 or
            self.shardHasPendingAccept(shard_index);
    }

    /// B4：O(1) 协议定时器下一到期探针（单调 ns，null=无挂起定时器）。
    /// 与 shardProtocolWorkPending 同无锁读模式：engine.nextDeadline() 返回缓存
    /// deadline 字段（非堆扫描），由本 shard worker 在 advance（持协议锁）时唯一
    /// 更新。App worker 睡前据此截断退避睡眠，精确触发 RTO/TLP/persist，不睡过
    /// deadline。良性竞态：生产者新定时器经命令通道 bump wake_seq 提前唤醒，
    /// 下轮 drive 刷新；lost-wakeup guard 仍由调用方睡前重查队列负责。
    pub inline fn shardNextDeadline(self: *const AppRuntime, shard_index: usize) ?u64 {
        if (shard_index >= self.app_shards.len) return null;
        const engine = self.app_shards[shard_index].protocol.context.protocolEngine() orelse return null;
        return engine.nextDeadline();
    }

    /// 注册 daemon 侧回收回调。每当 reclaimClosedConns 销毁一个不透明
    /// App conn token 时调用，使 UDS 层能够释放 eventfd 与
    /// per-App conn 注册。
    pub fn setReclaimConnCallback(
        self: *AppRuntime,
        callback: app_protocol.ReclaimConnFn,
        user_data: ?*anyopaque,
    ) void {
        for (self.app_shards) |*shard| {
            shard.protocol.setReclaimConnCallback(callback, user_data);
        }
    }

    /// 回收那些终态事件已投递（或已超时）、
    /// 否则其槽位绝不会被物理 shard 清理回收的
    /// 已关闭 App-runtime 连接。返回回收数量。
    pub fn reclaimClosedConns(self: *AppRuntime, now_ns: u64, budget: usize) usize {
        return self.shardReclaimClosedConns(0, now_ns, budget);
    }

    pub fn shardReclaimClosedConns(self: *AppRuntime, shard_index: usize, now_ns: u64, budget: usize) usize {
        return self.app_shards[shard_index].protocol.reclaimClosedConns(now_ns, budget);
    }

    pub fn shardReclaimSingleConn(self: *AppRuntime, shard_index: usize, local_id: u64) void {
        if (shard_index < self.app_shards.len) {
            self.app_shards[shard_index].protocol.reclaimSingleConn(local_id);
        }
    }

    /// 通过 AppRuntime 持有的 lane 接纳 AF_XDP descriptor。在任何
    /// lease 或 mailbox 状态被修改之前校验完整的带代际句柄；
    /// 后端队列身份仍属于适配器校验细节。
    pub fn ingestRxBatch(
        self: *AppRuntime,
        handle: app_handle.AppRuntimeHandle,
        owner_id: u64,
        item: descriptor.PacketDescriptor,
        packet: *zlink.buffer.PacketBuf,
        worker_count: u16,
    ) !u16 {
        try self.assertHandle(handle);
        return self.io_lane.admitPacket(owner_id, item, packet, worker_count);
    }

    /// 排空有界 typed RX mailbox 后推进 App Engine。
    /// 调用方必须出示与注册时相同的 slot/generation。
    pub fn driveEngine(
        self: *AppRuntime,
        handle: app_handle.AppRuntimeHandle,
        now_ns: u64,
        budget: usize,
    ) !usize {
        try self.assertHandle(handle);
        const drained = try self.drainTypedRx(now_ns, budget);
        try self.protocol.drive(now_ns);
        return drained;
    }

    /// 冲刷 App Engine 包，而不经由旧式全局队列兜底。返回包的
    /// 所有权在提交到后端适配器或释放之前
    /// 仍归调用方。
    pub fn flushTx(
        self: *AppRuntime,
        handle: app_handle.AppRuntimeHandle,
        out: []*zlink.buffer.PacketBuf,
    ) !usize {
        try self.assertHandle(handle);
        return self.protocol.flushTx(out);
    }

    /// 把本 AppRuntime 拥有的完成记录排空到调用方存储。
    pub fn drainCompletions(
        self: *AppRuntime,
        handle: app_handle.AppRuntimeHandle,
        out: []completion.Completion,
    ) !usize {
        try self.assertHandle(handle);
        var count: usize = 0;
        while (count < out.len) {
            out[count] = self.protocol.pollCompletion() orelse break;
            count += 1;
        }
        return count;
    }

    // Task 拆分：teardownIo 移至 app_runtime_lifecycle.zig（纯搬移）。
    pub const teardownIo = __app_runtime_lifecycle.teardownIo;

    /// 兼容兜底（P3）：把 App Engine TX 值拷贝进全局
    /// 后端适配器 mailbox。App PacketBuf 绝不越过此边界，
    /// 并在成功与失败两条路径上都同步归还 App pool。
    /// 生产 App worker 使用下方的有界变体；
    /// 此兼容入口为旧式调用方保留历史性的
    /// 排空至空行为。
    pub fn flushTxToIo(self: *AppRuntime) usize {
        return self.flushTxToIoBounded(std.math.maxInt(usize));
    }

    pub fn flushTxToIoBounded(self: *AppRuntime, budget: usize) usize {
        return self.shardFlushTxToIoBounded(0, budget);
    }

    pub fn shardFlushTxToIoBounded(self: *AppRuntime, shard_index: usize, budget: usize) usize {
        if (budget == 0) return 0;
        const shard = &self.app_shards[shard_index];
        const engine = shard.protocol.context.protocolEngine() orelse return 0;
        const global_runtime = runtime_api.getOrNull();
        var packets: [config_mod.GLOBAL_BATCH_SIZE]*zlink.buffer.PacketBuf = undefined;
        var total: usize = 0;
        var wake_mask: u64 = 0;
        defer {
            if (wake_mask != 0) {
                @import("../../ipc/uds/tx_schedule.zig").wakeShards(wake_mask);
            }
        }
        // 每次 flush 调用只解析一次 AppRuntime context；本批中的
        // 所有 TX 帧都属于该 App。
        const manager = @import("app_context.zig").getAppStackManager();
        const ctx_opt = manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle());
        defer if (ctx_opt) |c| c.releaseIngress();

        if (global_runtime == null or ctx_opt == null) {
            while (shard.tx_ready_pending.pop()) |packet| controlPacketFreeCallback(packet);
            const batch_limit = @min(packets.len, budget);
            const count = shard.protocol.flushTx(packets[0..batch_limit]) catch 0;
            for (packets[0..count]) |packet| engine.pool.free(packet);
            std.log.warn("AppRuntime TX fallback has no global IO runtime app_id={}", .{self.app_id});
            return 0;
        }
        const runtime = global_runtime.?;
        const app_ctx = ctx_opt.?;

        // D3.4: 优先重试 TX-ready 背压暂存，保持 FIFO；mailbox 仍满则停止本轮。
        while (total < budget) {
            const pending_packet = shard.tx_ready_pending.peek() orelse break;
            const target_shard = runtime.enqueueAppTxDescriptorForOwnerNoWake(app_ctx, self.runtimeHandle(), pending_packet) catch |err| {
                if (err == error.AppTxDescriptorMailboxFull) {
                    _ = shard.tx_ready_backpressure_events.fetchAdd(1, .monotonic);
                    break;
                }
                _ = shard.tx_ready_pending.pop();
                controlPacketFreeCallback(pending_packet);
                std.log.warn("AppRuntime TX-ready pending dropped app_id={} err={}", .{ self.app_id, err });
                continue;
            };
            _ = shard.tx_ready_pending.pop();
            wake_mask |= (@as(u64, 1) << @intCast(target_shard));
            total += 1;
        }

        // D3.4: 仅按暂存环剩余空间 flush 新 Engine TX（包含 ACK/重传输出）；
        // 暂存环满即停止 flush，把背压交回协议引擎，而不是静默丢帧。
        while (total < budget) {
            const free_slots = shard.tx_ready_pending.freeSlots();
            if (free_slots == 0) {
                _ = shard.tx_ready_backpressure_events.fetchAdd(1, .monotonic);
                break;
            }
            const batch_limit = @min(packets.len, budget - total, free_slots);
            const count = shard.protocol.flushTx(packets[0..batch_limit]) catch break;
            if (count == 0) break;
            for (packets[0..count]) |packet| {
                packet.free_cb = controlPacketFreeCallback;
                packet.free_ctx = @ptrCast(&engine.pool);
                const target_shard = runtime.enqueueAppTxDescriptorForOwnerNoWake(app_ctx, self.runtimeHandle(), packet) catch |err| {
                    if (err == error.AppTxDescriptorMailboxFull) {
                        _ = shard.tx_ready_backpressure_events.fetchAdd(1, .monotonic);
                        if (!shard.tx_ready_pending.push(packet)) {
                            controlPacketFreeCallback(packet);
                            std.log.err("AppRuntime TX-ready pending overflow app_id={} shard={}", .{ self.app_id, shard_index });
                        }
                        continue;
                    }
                    controlPacketFreeCallback(packet);
                    std.log.warn("AppRuntime TX zero-copy enqueue dropped app_id={} err={}", .{ self.app_id, err });
                    continue;
                };
                wake_mask |= (@as(u64, 1) << @intCast(target_shard));
                total += 1;
            }
        }
        return total;
    }

    fn controlPacketFreeCallback(pkt: *zlink.buffer.PacketBuf) void {
        const pool: *zlink.mem_pool.Pool = @ptrCast(@alignCast(pkt.free_ctx.?));
        pkt.free_cb = null;
        pkt.free_ctx = null;
        pool.free(pkt);
    }

    // Task 7.2：accept / acceptBatch 已移至 app_runtime_accept.zig。
    pub const accept = __app_runtime_accept.accept;
    pub const acceptBatch = __app_runtime_accept.acceptBatch;

    // Task 拆分：发送族移至 app_runtime_send.zig（纯搬移）。
    pub const send = __app_runtime_send.send;
    pub const sendTo = __app_runtime_send.sendTo;
    pub const sendToBatchForDispatch = __app_runtime_send.sendToBatchForDispatch;
    pub const sendLent = __app_runtime_send.sendLent;
    pub const sendLentWithGen = __app_runtime_send.sendLentWithGen;
    pub const sendBatchForDispatch = __app_runtime_send.sendBatchForDispatch;
    pub const sendLentBatchForDispatch = __app_runtime_send.sendLentBatchForDispatch;
    pub fn sendLentBatch(self: *AppRuntime, app: *@import("../../ipc/uds/app.zig").App, items: []app_protocol.SendLentBatchItem) !void {
        return __app_runtime_send.sendLentBatchForDispatch(self, app, items);
    }
    pub const protocolForHandle = __app_runtime_send.protocolForHandle;
    const resolveUdpProtocolForFlow = __app_runtime_send.resolveUdpProtocolForFlow;

    pub fn recv(self: *AppRuntime, conn_handle: u64, out: []u8) !usize {
        const protocol = self.protocolForHandle(conn_handle) orelse self.protocol;
        if (self.protocol_command_lane_enabled.load(.acquire)) return protocol.submitRecv(conn_handle, out);
        return protocol.recvCopy(conn_handle, out);
    }

    pub fn recvPacket(self: *AppRuntime, conn_handle: u64) !*zlink.buffer.PacketBuf {
        const protocol = self.protocolForHandle(conn_handle) orelse return self.protocol.recvPacket(conn_handle);
        return protocol.recvPacket(conn_handle);
    }

    /// 仅 App worker 的接收物化。协议运行时在其锁下拷贝并释放源，
    /// 之后该值才被注册
    /// 为稳定的 AppRuntime lease。
    pub fn recvPacketOwnedCopy(self: *AppRuntime, conn_handle: u64) !*zlink.buffer.PacketBuf {
        const protocol = self.protocolForHandle(conn_handle) orelse return self.protocol.recvPacketCopy(conn_handle);
        const stable = protocol.recvPacketCopy(conn_handle) catch |err| {
            std.log.warn("APP_RUNTIME_RECV_OWNED_COPY_ERROR|app_id={}|slot={}|generation={}|handle=0x{x}|err={s}", .{
                self.app_id,
                self.runtimeHandle().slot,
                self.runtimeHandle().generation,
                conn_handle,
                @errorName(err),
            });
            return err;
        };
        errdefer protocol.freeOwnedPacket(stable);
        var lease_id = self.next_runtime_lease_id.fetchAdd(1, .acq_rel);
        if (lease_id == 0) lease_id = self.next_runtime_lease_id.fetchAdd(1, .acq_rel);
        stable.lease_id = lease_id;
        stable.free_cb = stablePacketGuardCallback;
        stable.free_ctx = @ptrCast(self);
        self.stable_packet_lease_lock.lock();
        defer self.stable_packet_lease_lock.unlock();
        try self.stable_packet_leases.put(@intFromPtr(stable), lease_id);
        return stable;
    }

    /// 针对已发布 recv_ready 事件的仅 App worker 物化。协议运行时
    /// 在同一把锁下完成会话检查与拷贝，因此 close/reclaim
    /// 无法在探测与接收操作之间
    /// 使该事件失效。
    pub fn recvPacketOwnedCopyForPendingEvent(self: *AppRuntime, conn_handle: u64) !*zlink.buffer.PacketBuf {
        return self.recvPacketOwnedCopyForPendingEventOnShard(conn_handle, 0);
    }

    pub fn recvPacketOwnedCopyForPendingEventOnShard(self: *AppRuntime, conn_handle: u64, shard_index: usize) !*zlink.buffer.PacketBuf {
        if (shard_index >= self.app_shards.len) return error.BadFd;
        const protocol = self.app_shards[shard_index].protocol;
        const stable = protocol.recvPacketCopyForPendingEvent(conn_handle) catch |err| {
            if (err != error.Closed) {
                std.log.warn("APP_RUNTIME_RECV_OWNED_COPY_EVENT_ERROR|app_id={}|slot={}|generation={}|shard={}|handle=0x{x}|err={s}", .{
                    self.app_id,
                    self.runtimeHandle().slot,
                    self.runtimeHandle().generation,
                    shard_index,
                    conn_handle,
                    @errorName(err),
                });
            }
            return err;
        };
        errdefer protocol.freeOwnedPacket(stable);
        var lease_id = self.next_runtime_lease_id.fetchAdd(1, .acq_rel);
        if (lease_id == 0) lease_id = self.next_runtime_lease_id.fetchAdd(1, .acq_rel);
        stable.lease_id = lease_id;
        stable.free_cb = stablePacketGuardCallback;
        stable.free_ctx = @ptrCast(self);
        self.stable_packet_lease_lock.lock();
        defer self.stable_packet_lease_lock.unlock();
        try self.stable_packet_leases.put(@intFromPtr(stable), lease_id);
        return stable;
    }

    pub fn shardRecvCopyForPendingEvent(self: *AppRuntime, shard_index: usize, conn_handle: u64, out: []u8) !usize {
        if (shard_index >= self.app_shards.len) return error.BadFd;
        return self.app_shards[shard_index].protocol.recvCopyForPendingEvent(conn_handle, out);
    }

    pub fn shardRecvUdpCopyForPendingEvent(self: *AppRuntime, shard_index: usize, conn_handle: u64, out: []u8) !app_protocol.AppProtocolRuntime.UdpRecvMeta {
        if (shard_index >= self.app_shards.len) return error.BadFd;
        return self.app_shards[shard_index].protocol.recvUdpCopyForPendingEvent(conn_handle, out);
    }

    /// 在接收包跨入 UDS worker 之前物化一份 AppRuntime 自有拷贝。
    /// 协议接收队列把其输入所有权转移给调用方，
    /// 但 UDS 队列可能存活于连接回收之后，
    /// 绝不能保留那个可变队列对象或物理 RX 回调。
    /// 返回的包由本 AppRuntime pool 拥有，
    /// 仅通过 releasePacketOnOwner() 释放。
    pub fn cloneRuntimePacket(self: *AppRuntime, packet: *const zlink.buffer.PacketBuf) !*zlink.buffer.PacketBuf {
        const stable = try self.protocol.clonePacketToOwnedStorage(packet);
        errdefer self.protocol.freeOwnedPacket(stable);
        var lease_id = self.next_runtime_lease_id.fetchAdd(1, .acq_rel);
        if (lease_id == 0) lease_id = self.next_runtime_lease_id.fetchAdd(1, .acq_rel);
        stable.lease_id = lease_id;
        self.stable_packet_lease_lock.lock();
        defer self.stable_packet_lease_lock.unlock();
        try self.stable_packet_leases.put(@intFromPtr(stable), lease_id);
        // stable clone 绝不能经通用的 Pool.free() 调用归还。
        // 那条路径没有值 lease，否则可能清除 lease 并让槽位在
        // RuntimeData 仍引用它时变为可复用。
        stable.free_cb = stablePacketGuardCallback;
        stable.free_ctx = @ptrCast(self);
        return stable;
    }

    fn stablePacketGuardCallback(packet: *zlink.buffer.PacketBuf) void {
        const self: *AppRuntime = @ptrCast(@alignCast(packet.free_ctx orelse return));
        _ = self.stable_packet_guard_rejects.fetchAdd(1, .monotonic);
        if (self.stable_packet_guard_sampled.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
            std.log.warn("AppRuntime stable packet generic free rejected app_id={} packet=0x{x} lease={}", .{
                self.app_id, @intFromPtr(packet), packet.lease_id,
            });
        }
        // 有意原样保留该能力与 PacketBuf。owner 必须携带
        // 匹配的 lease 调用 releasePacketOnOwner()。
    }

    pub fn recvZc(self: *AppRuntime, conn_handle: u64) !struct { data: []const u8, handle: *anyopaque } {
        const stable = try self.recvPacketOwnedCopy(conn_handle);
        return .{
            .data = stable.buf_addr[stable.data_off .. stable.data_off + stable.data_len],
            .handle = stable,
        };
    }

    pub fn releasePacket(self: *AppRuntime, packet: *zlink.buffer.PacketBuf) void {
        // 外部调用方可能是 UDS/web worker 线程。在 App worker 排空
        // owner 本地释放队列之前持有该包。
        const manager = @import("app_context.zig").getAppStackManager();
        if (manager.getAppContextForRuntimeHandleRetained(self.runtimeHandle())) |ctx| {
            defer ctx.releaseIngress();
            ctx.releaseRuntimeLease(.{ .runtime = self.runtimeHandle(), .packet = packet, .lease_id = packet.lease_id });
            return;
        }
        // teardown/恢复可能在 manager 条目移除后调用此方法；
        // 此时 worker 屏障已确立所有权。
        _ = self.releasePacketOnOwner(packet, packet.lease_id);
    }

    /// 仅在 owner 线程使用的包释放，用于 App worker 排空
    /// runtime_release_queue 之后，或 teardown 中 worker join 之后。
    pub fn releasePacketOnOwner(self: *AppRuntime, packet: *zlink.buffer.PacketBuf, expected_lease_id: u64) bool {
        const packet_key = @intFromPtr(packet);
        self.stable_packet_lease_lock.lock();
        if (self.stable_packet_leases.get(packet_key)) |registered_lease_id| {
            if (expected_lease_id == 0 or
                packet.lease_id != registered_lease_id or
                expected_lease_id != registered_lease_id or
                packet.free_cb != stablePacketGuardCallback or
                packet.free_ctx != @as(?*anyopaque, @ptrCast(self)))
            {
                self.stable_packet_lease_lock.unlock();
                std.log.warn("AppRuntime stable packet lease rejected app_id={} packet=0x{x} expected={} actual={} registered={}", .{
                    self.app_id, packet_key, expected_lease_id, packet.lease_id, registered_lease_id,
                });
                return false;
            }
            _ = self.stable_packet_leases.remove(packet_key);
            self.stable_packet_lease_lock.unlock();
            packet.free_cb = null;
            packet.free_ctx = null;
            packet.lease_id = 0;
            self.protocol.freeOwnedPacket(packet);
            return true;
        }
        self.stable_packet_lease_lock.unlock();
        // 没有注册表条目的非零 lease 是未知 stable clone
        // 或陈旧/复用的能力。绝不要交给 pool。
        if (expected_lease_id != 0 or packet.lease_id != 0) {
            std.log.warn("AppRuntime unknown stable packet lease rejected app_id={} packet=0x{x} expected={} actual={}", .{
                self.app_id, packet_key, expected_lease_id, packet.lease_id,
            });
            return false;
        }
        self.protocol.releasePacket(packet);
        return true;
    }

    pub fn popCompletion(self: *AppRuntime) ?completion.Completion {
        return self.protocol.pollCompletion();
    }

    pub fn close(self: *AppRuntime, handle: u64) !void {
        const protocol = self.protocolForHandle(handle) orelse self.protocol;
        if (self.protocol_command_lane_enabled.load(.acquire)) return protocol.submitClose(handle);
        return protocol.close(handle);
    }

    pub fn abort(self: *AppRuntime, handle: u64) !void {
        const protocol = self.protocolForHandle(handle) orelse self.protocol;
        return protocol.abort(handle);
    }

    // Task 7.2：listener/conn 查询方法已移至 app_runtime_query.zig。
    pub const listenerPort = __app_runtime_query.listenerPort;
    pub const listenerHasPendingAccept = __app_runtime_query.listenerHasPendingAccept;
    pub const udpPort = __app_runtime_query.udpPort;
    pub const udpPortForShard = __app_runtime_query.udpPortForShard;
    pub const shardMayHaveUdpConns = __app_runtime_query.shardMayHaveUdpConns;
    pub const shardHasPendingRecv = __app_runtime_query.shardHasPendingRecv;
    pub const connPeerInfo = __app_runtime_query.connPeerInfo;
    pub const connConnectedAt = __app_runtime_query.connConnectedAt;
    pub const connIsClosed = __app_runtime_query.connIsClosed;

    /// App 协议 Engine 拥有该克隆；物理源释放仍
    /// 委托给全局 IoPlane owner。
    pub fn ingestPacket(self: *AppRuntime, packet: *zlink.buffer.PacketBuf, now_ns: u64) !void {
        var single = [_]*zlink.buffer.PacketBuf{packet};
        try self.ingestPacketBatch(single[0..], now_ns);
    }

    /// 批量化兼容入站路径，使高并发建连突发按有界队列批次各付一次
    /// Engine.ingestBatch 调用，而不是每包一次。
    /// 源包始终在此释放，
    /// 而成功克隆的包归 App Engine 拥有。
    pub fn ingestPacketBatch(self: *AppRuntime, packets: []*zlink.buffer.PacketBuf, now_ns: u64) !void {
        const engine = self.protocol.context.protocolEngine() orelse {
            for (packets) |packet| self.releaseSourcePacket(packet);
            return error.RuntimeNotReady;
        };
        var clones: [512]*zlink.buffer.PacketBuf = undefined;
        var clone_count: usize = 0;
        for (packets, 0..) |packet, index| {
            const clone = engine.pool.alloc(@intCast(self.runtime_id), packet.data_len) catch |err| {
                self.releaseSourcePacket(packet);
                if (clone_count != 0) engine.ingestBatch(clones[0..clone_count], now_ns);
                for (packets[index + 1 ..]) |remaining| self.releaseSourcePacket(remaining);
                return err;
            };
            const copy_len = packet.data_len;
            clone.data_off = engine.pool.packet_headroom;
            clone.data_len = copy_len;
            clone.l2_len = packet.l2_len;
            clone.l3_len = packet.l3_len;
            clone.l4_len = packet.l4_len;
            clone.ol_flags = packet.ol_flags;
            if (packet.data_off > packet.buf_len or copy_len > packet.buf_len - packet.data_off or
                clone.data_off > clone.buf_len or copy_len > clone.buf_len - clone.data_off)
            {
                engine.pool.free(clone);
                self.releaseSourcePacket(packet);
                if (clone_count != 0) engine.ingestBatch(clones[0..clone_count], now_ns);
                for (packets[index + 1 ..]) |remaining| self.releaseSourcePacket(remaining);
                return error.InvalidLease;
            }
            @memcpy(clone.buf_addr[clone.data_off .. clone.data_off + copy_len], packet.buf_addr[packet.data_off .. packet.data_off + copy_len]);
            self.releaseSourcePacket(packet);
            clones[clone_count] = clone;
            clone_count += 1;
            if (clone_count == clones.len) {
                engine.ingestBatch(clones[0..clone_count], now_ns);
                clone_count = 0;
            }
        }
        if (clone_count != 0) engine.ingestBatch(clones[0..clone_count], now_ns);
    }

    pub fn retainTx(self: *AppRuntime) bool {
        _ = self.tx_inflight.fetchAdd(1, .acq_rel);
        return true;
    }

    pub fn releaseTx(self: *AppRuntime) void {
        _ = self.tx_inflight.fetchSub(1, .acq_rel);
    }

    pub fn appPacketFreeCallback(packet: *zlink.buffer.PacketBuf) void {
        const self: *AppRuntime = @ptrCast(@alignCast(packet.free_ctx orelse return));
        packet.free_cb = null;
        packet.free_ctx = null;
        packet.completion_cb = null;
        if (self.protocol.context.protocolEngine()) |engine| engine.pool.free(packet);
        self.releaseTx();
    }

    pub fn freePacketWithoutLease(packet: *zlink.buffer.PacketBuf) void {
        const self: *AppRuntime = @ptrCast(@alignCast(packet.free_ctx orelse return));
        packet.free_cb = null;
        packet.free_ctx = null;
        packet.completion_cb = null;
        if (self.protocol.context.protocolEngine()) |engine| engine.pool.free(packet);
        self.releaseTx();
    }

    pub fn releaseSourcePacket(self: *const AppRuntime, packet: *zlink.buffer.PacketBuf) void {
        queue_runtime.lockPhysicalRxCallbackEntry();
        const callback = packet.free_cb;
        queue_runtime.unlockPhysicalRxCallbackEntry();
        if (callback) |callback_fn| {
            callback_fn(packet);
            return;
        }
        const global_runtime = runtime_api.getOrInit();
        const source = global_runtime.shardForQueue(packet.owner_core) orelse {
            std.log.warn("AppRuntime app_id={} source owner unavailable={}", .{ self.app_id, packet.owner_core });
            return;
        };
        if (source.protocolEngine()) |engine| {
            if (source.releasePhysicalRxPacket(packet)) return;
            // 即使其回调条目已被清除，物理 RX sidecar 仍拥有该
            // PacketBuf。若队列查找已陈旧（例如 teardown 期间），
            // 不要把该包交给无关的 Engine pool：那会是一次越界释放，
            // 并可能破坏存活的 sidecar 见证。
            // 记录在案的 owner 会通过其待处理
            // 物理队列回收它。
            queue_runtime.lockPhysicalRxCallbackEntry();
            const physical_sidecar = packet.completion_cb == queue_runtime.physicalRxCallbackRegistrationMarker;
            queue_runtime.unlockPhysicalRxCallbackEntry();
            if (physical_sidecar)
                return;
            engine.pool.free(packet);
        }
    }
};

test "app_runtime: rx ring age sampler keeps max and skips invalid timestamps" {
    var rt: AppRuntime = undefined;
    rt.rx_ring_age_max_ns = std.atomic.Value(u64).init(0);
    rt.rx_ring_age_samples = std.atomic.Value(u64).init(0);
    rt.noteRxRingAge(0, 1000);
    rt.noteRxRingAge(1200, 1000);
    try std.testing.expectEqual(@as(u64, 0), rt.rx_ring_age_samples.load(.monotonic));
    rt.noteRxRingAge(900, 1000);
    rt.noteRxRingAge(700, 1000);
    try std.testing.expectEqual(@as(u64, 2), rt.rx_ring_age_samples.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 300), rt.rx_ring_age_max_ns.load(.monotonic));
}
