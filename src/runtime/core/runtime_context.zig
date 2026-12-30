//! 由单个 Runtime 通道拥有的协议状态。
//!
//! 迁移期间 AppRuntimeWorker 仍是 Queue Owner 适配器。该
//! 上下文拥有协议状态，使下一步迁移可以移动执行逻辑
//! 而不移动 AF_XDP 环所有权或 App 兼容边界。
const runtime_registry_mod = @import("runtime_registry.zig");
const std = @import("std");
const config = @import("../../config.zig");
const session_mod = @import("../../core/session.zig");
const zlink = @import("zlink");
const flow_ctrl_mod = @import("../../backend/af_xdp/flow_ctrl.zig");
const queue_runtime_mod = @import("../app/app_io_lane.zig");
const tx_envelope = @import("../../io/tx_envelope.zig");
const owner_mailbox = @import("../../io/owner_mailbox.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");
const runtime_rx_mailbox = @import("../../io/runtime_rx_mailbox.zig");
const rx_owner_command = @import("../datapath/rx_owner_command.zig");
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const object_identity = @import("object_identity.zig");
const lock_metrics = @import("protocol_lock_metrics.zig");
const cache_line = @import("../../shared/cache_line.zig");
const log = @import("../../common/log.zig");
const swallowed = @import("../../common/swallowed.zig");

var teardown_warn_limiter = log.RateLimiter.init(log.RateLimiter.DEFAULT_INTERVAL_NS);

/// 64 字节缓存行填充（仅用于隔离热共享原子组，不携带语义）。
const CacheLinePad = struct {
    bytes: [cache_line.CACHE_LINE_SIZE]u8 = undefined,
};

/// 执行上下文与运行状态命中热区：三者同处一个 64B cache line。
/// execution_state 每轮被 enter/leave 访问（保持 L1 热），把 running 状态镜像
/// 放进同一行后，driveQueueLocalShard 每轮无需再读 EntrySlot 上冷的
/// entry.state（profile 中占 driveQueueLocalShard ~5% 自采样）。
pub const ExecHot = struct {
    /// running_state_mirror 未链接哨兵（RuntimeState 取值 0..3）。
    pub const mirror_unlinked: u8 = 0xFF;
    execution_state: std.atomic.Value(u64) = .init(0),
    runtime_entry_cache: ?*runtime_registry_mod.RuntimeEntry = null,
    /// running 状态镜像：0xFF 表示尚未链接（fallback 慢路径）；
    /// 合并原独立的 mirror_valid 字节，热路径一次 load 即可判定。
    running_state_mirror: std.atomic.Value(u8) = .init(mirror_unlinked),
    /// tx_lane 有待处理 TxEnvelope（生产者 submitTxChecked 置位，
    /// 属主 drain 消费型 swap 取走）。与 execution_state 同行避免每轮读 mailbox 深度。
    tx_lane_pending: std.atomic.Value(bool) = .init(false),
    /// rx_mailbox 有待处理 RxEnvelope（生产者 submitRx/submitRxValidated 置位，
    /// 属主 drain 消费型取走）。避免每轮读 rx mailbox 头尾。
    rx_mailbox_pending: std.atomic.Value(bool) = .init(false),
    /// rx_owner_commands 有待处理的源 owner 终止动作（AppIoLane 生产者
    /// enqueueRxOwnerCommand(s) 置位，属主 driveEngine 消费型取走）。
    /// 与 execution_state 同行，避免 driveEngine 每轮读 mailbox static_head/tail。
    rx_owner_pending: std.atomic.Value(bool) = .init(false),
    /// worker 有保留待重试的 TxEnvelope（retainPendingTxEnvelope 置位，
    /// 属主 driveQueueLocalShard 消费型取走）。
    pending_tx_retry: std.atomic.Value(bool) = .init(false),
    /// 属主 lane 的 bindingCapabilityStamp 热镜像（lane refresh 时同步写入）。
    /// 避免 enterExecutionLoop 每轮读 AppIoLane 远端字段（冷行 load + cmp 停顿）。
    binding_stamp_mirror: std.atomic.Value(u64) = .init(std.math.maxInt(u64)),
    /// 上次已刷新的绑定戳（仅属主线程访问），与 mirror 同行一次加载比较。
    tx_binding_stamp: u64 = std.math.maxInt(u64),
    /// 自适应批处理当前预算（ingestBackendRx 写、driveEngineInExecution 读）。
    current_adaptive_budget: usize = 512,
};
comptime {
    if (@sizeOf(ExecHot) > 64) @compileError("ExecHot must fit in one cache line");
}

pub const RuntimeContext = struct {
    // 保持类型化 RX 准入有界。更大的突发必须仍以
    // 邮箱背压的形式可见，并走源 owner 回滚路径。
    pub const RX_MAILBOX_CAPACITY: usize = 2048;
    pub const RX_DISCARD_RESIDUAL_CAPACITY: usize = 256;

    /// Engine 执行由显式 owner 身份串行化。该模式
    /// 描述绑定所选择的执行通道；它不是所有权
    /// 证明，且绝不能从物理分片或队列号推导。
    pub const ExecutionMode = enum(u8) {
        app_worker,
        colocated_queue_owner,
        cross_core_app_worker,
        draining,
    };

    pub const ExecutionError = error{
        ExecutionOwnerUnbound,
        ExecutionOwnerBusy,
        ExecutionOwnerMismatch,
        ExecutionModeMismatch,
        ExecutionNotEntered,
    };

    /// 区分执行入口，用于把 owner 冲突回指到具体调用路径（P0 低扰动观测）。
    pub const ExecutionEntryKind = enum(u8) {
        direct = 0,
        tls = 1,
        configured = 2,
        configured_retry = 3,
    };

    /// 执行权冲突快照。仅在冲突/失配分支写入，成功热路径不增加额外原子写。
    pub const ExecutionConflictDiag = struct {
        owner_busy_total: u64 = 0,
        owner_mismatch_total: u64 = 0,
        mode_mismatch_total: u64 = 0,
        last_busy_other_thread: u32 = 0,
        last_busy_this_thread: u32 = 0,
        last_busy_callsite: usize = 0,
        last_busy_entry: u8 = @intFromEnum(ExecutionEntryKind.direct),
        last_owner_mismatch_expected: u64 = 0,
        last_owner_mismatch_configured: u64 = 0,
        last_mode_mismatch_expected: u8 = 0,
        last_mode_mismatch_configured: u8 = 0,
        lock_without_owner_total: u64 = 0,
        last_lock_without_owner_callsite: usize = 0,
        last_lock_without_owner_role: u8 = 0,
        lock_without_owner_by_role: [lock_metrics.CALLER_COUNT]u64 = [_]u64{0} ** lock_metrics.CALLER_COUNT,
    };

    const ExecutionConflictState = struct {
        owner_busy_total: std.atomic.Value(u64) = .init(0),
        owner_mismatch_total: std.atomic.Value(u64) = .init(0),
        mode_mismatch_total: std.atomic.Value(u64) = .init(0),
        last_busy_other_thread: std.atomic.Value(u32) = .init(0),
        last_busy_this_thread: std.atomic.Value(u32) = .init(0),
        last_busy_callsite: std.atomic.Value(usize) = .init(0),
        last_busy_entry: std.atomic.Value(u8) = .init(@intFromEnum(ExecutionEntryKind.direct)),
        last_owner_mismatch_expected: std.atomic.Value(u64) = .init(0),
        last_owner_mismatch_configured: std.atomic.Value(u64) = .init(0),
        last_mode_mismatch_expected: std.atomic.Value(u8) = .init(0),
        last_mode_mismatch_configured: std.atomic.Value(u8) = .init(0),
        lock_without_owner_total: std.atomic.Value(u64) = .init(0),
        last_lock_without_owner_callsite: std.atomic.Value(usize) = .init(0),
        last_lock_without_owner_role: std.atomic.Value(u8) = .init(0),
        lock_without_owner_by_role: [lock_metrics.CALLER_COUNT]std.atomic.Value(u64) = [_]std.atomic.Value(u64){.init(0)} ** lock_metrics.CALLER_COUNT,
    };

    pub const TxSubmitError = error{
        TxLaneUnavailable,
        StaleBinding,
        QueueFull,
    };

    /// 邮箱消费者令牌为零表示没有 worker 拥有出队
    /// 侧。生产者从不需要该令牌；只有 pop/discard 可以使用它。
    pub const RX_NO_CONSUMER: u64 = 0;
    const RX_CONSUMER_ID_BITS: u6 = 17;
    const RX_CONSUMER_ID_MASK: u64 = (1 << RX_CONSUMER_ID_BITS) - 1;

    pub const CongestionControlState = union(enum) {
        newreno: zlink.cc_newreno.NewReno,
        bbr: zlink.bbr.Bbr,
        bbr2: zlink.bbr2.Bbr2,
        cubic: zlink.cc_cubic.Cubic,
        noop: zlink.traits.CongestionControl,

        pub fn interface(self: *CongestionControlState) zlink.traits.CongestionControl {
            return switch (self.*) {
                .newreno => |*nr| nr.interface(),
                .bbr => |*b| b.interface(),
                .bbr2 => |*b2| b2.interface(),
                .cubic => |*c| c.interface(),
                .noop => |n| n,
            };
        }
    };

    allocator: std.mem.Allocator = undefined,
    /// 全宽身份是权威来源。下面的窄字段仍是
    /// 供物理 Runtime 调用方使用的 ABI/遗留投影。
    app_handle: object_identity.AppRuntimeHandle = .{ .slot = 0, .generation = 1 },
    runtime_id: u16 = 0,
    generation: u32 = 0,
    /// §12.77: engine 指针必须独占 cache line——DWARF 显示原布局中它位于
    /// exec_hot 行尾（0xb8 vs exec_hot 0x80..0xaf），exec_hot 内生产者原子
    /// 标志被其它核每轮写入，worker 每轮 protocolEngine() 读走同一行造成
    /// 乒乓（driveQueueLocalShard annotation 12.4% local）。align(64) 隔离。
    engine: ?*zlink.Engine align(64) = null,
    sessions: session_mod.SessionTable align(64) = undefined,
    cc: CongestionControlState = .{ .bbr = zlink.bbr.Bbr.init(1460, 0) },
    flow_ctrl: flow_ctrl_mod.FlowCtrlSampler = .{},
    ingress_lane: ?*queue_runtime_mod.AppIoLane.Lane = null,
    tx_lane: ?*owner_mailbox.OwnerMailbox(tx_envelope.TxEnvelope) = null,
    rx_mailbox: runtime_rx_mailbox.RuntimeRxMailbox = undefined,
    /// 遗留丢弃适配器遇到的信封会保留到其源 owner 能执行
    /// 终止动作为止。携带 PacketBuf 的
    /// 信封绝不能被清理流程静默丢弃。
    rx_discard_residuals: []rx_envelope.RxEnvelope = &.{},
    rx_discard_residual_head: usize = 0,
    rx_discard_residual_tail: usize = 0,
    rx_discard_residual_count: usize = 0,
    rx_discard_residual_overflow: usize = 0,
    /// 权威的出队能力是打包令牌，而不是调用方可复用的逻辑 id。
    /// 新声明总是获得新代次，
    /// 因此先前 owner 的延迟操作不会影响
    /// 替代消费者。
    rx_consumer_id: std.atomic.Value(u64) = .init(RX_NO_CONSUMER),
    rx_consumer_generation: std.atomic.Value(u64) = .init(0),
    /// 生产者在校验与入队期间持有引用。清理流程
    /// 先关闭准入，再等待这些引用后开始排空。
    rx_producers_open: std.atomic.Value(bool) = .init(true),
    rx_producer_refs: std.atomic.Value(u32) = .init(0),
    // RX 消费令牌组（IO worker 写、App worker 读）独占缓存行，
    // 避免与 execution 令牌组（QueueOwner 写、并发读）在共享行上 ping-pong。
    rx_handoff_pad: CacheLinePad = .{},
    /// 由当前绑定选择的稳定 Engine 执行 owner。owner 为零
    /// 表示尚未发布执行通道。深度
    /// 计数器允许直接 RX 嵌套在所属 QueueOwner 循环内，
    /// 同时不允许不同 worker 并发进入。
    execution_owner: std.atomic.Value(u64) = .init(0),
    execution_mode: std.atomic.Value(u8) = .init(@intFromEnum(ExecutionMode.app_worker)),
    /// STAGE3: 执行深度与 owner 线程见证合并为单原子字——高 32 位
    /// thread_key(截断)、低 32 位 depth,0=未持有。原 execution_depth(u32)
    /// + execution_thread(u64) 双 RMW 合并为单次 RMW(enterExecutionLoop
    /// 每轮热路径,instructions 画像 self 2.38%)。
    exec_hot: ExecHot align(64) = .{},
    execution_pad: CacheLinePad = .{},
    /// 独立 cache line：成功热路径只读/写 exec_hot，不触碰冲突诊断行。
    exec_diag: ExecutionConflictState align(64) = .{},

    fn currentThreadKey() u64 {
        return @as(u64, @intCast(std.Thread.getCurrentId())) +% 1;
    }

    fn executionKey(owner_id: u64) ExecutionError!u64 {
        const key = owner_id +% 1;
        if (key == 0) return error.ExecutionOwnerUnbound;
        return key;
    }

    const EXEC_THREAD_SHIFT: u6 = 32;

    /// 将 OS 线程见证打包进 execution_state 高 32 位。
    inline fn packExecutionThread(thread_key: u64) u64 {
        return @as(u64, @as(u32, @truncate(thread_key))) << EXEC_THREAD_SHIFT;
    }

    pub fn configureExecutionOwner(self: *RuntimeContext, owner_id: u64, mode: ExecutionMode) ExecutionError!void {
        const owner_key = try executionKey(owner_id);
        if (self.exec_hot.execution_state.load(.acquire) != 0) return error.ExecutionOwnerBusy;
        const current = self.execution_owner.load(.acquire);
        if (current == 0) {
            if (self.execution_owner.cmpxchgStrong(0, owner_key, .acq_rel, .acquire) != null)
                return error.ExecutionOwnerBusy;
        } else if (current != owner_key) {
            return error.ExecutionOwnerMismatch;
        }
        if (self.execution_mode.load(.acquire) != @intFromEnum(mode))
            self.execution_mode.store(@intFromEnum(mode), .release);
    }

    /// 在发布新绑定之前撤销当前执行 owner。
    /// 调用方必须先建立外部 worker 停止屏障。
    pub fn revokeExecutionOwner(self: *RuntimeContext, owner_id: u64) ExecutionError!void {
        const owner_key = try executionKey(owner_id);
        if (self.execution_owner.load(.acquire) != owner_key) return error.ExecutionOwnerMismatch;
        if (self.exec_hot.execution_state.load(.acquire) != 0) return error.ExecutionOwnerBusy;
        self.execution_mode.store(@intFromEnum(ExecutionMode.draining), .release);
        self.execution_owner.store(0, .release);
    }

    pub fn ensureExecutionOwner(self: *RuntimeContext, owner_id: u64, mode: ExecutionMode) ExecutionError!void {
        try self.configureExecutionOwner(owner_id, mode);
    }

    const TlExecution = struct {
        ctx: ?*RuntimeContext = null,
        owner_key: u64 = 0,
        mode: u8 = 0,
        depth: u32 = 0,
    };

    const ExecutionTls = struct {
        threadlocal var state: TlExecution = .{};
    };

    inline fn tlMatches(self: *const RuntimeContext) bool {
        const st = &ExecutionTls.state;
        if (st.depth == 0) return false;
        const ctx = st.ctx orelse return false;
        return @intFromPtr(ctx) == @intFromPtr(self);
    }

    fn noteExecutionOwnerBusy(self: *RuntimeContext, actual: u64, thread_bits: u64, callsite: usize, entry: ExecutionEntryKind) void {
        _ = self.exec_diag.owner_busy_total.fetchAdd(1, .monotonic);
        self.exec_diag.last_busy_other_thread.store(@truncate(actual >> EXEC_THREAD_SHIFT), .monotonic);
        self.exec_diag.last_busy_this_thread.store(@truncate(thread_bits >> EXEC_THREAD_SHIFT), .monotonic);
        self.exec_diag.last_busy_callsite.store(callsite, .monotonic);
        self.exec_diag.last_busy_entry.store(@intFromEnum(entry), .monotonic);
    }

    fn noteExecutionOwnerMismatch(self: *RuntimeContext, expected_owner: u64) void {
        _ = self.exec_diag.owner_mismatch_total.fetchAdd(1, .monotonic);
        self.exec_diag.last_owner_mismatch_expected.store(expected_owner, .monotonic);
        self.exec_diag.last_owner_mismatch_configured.store(self.executionOwner(), .monotonic);
    }

    fn noteExecutionModeMismatch(self: *RuntimeContext, expected_mode: u8) void {
        _ = self.exec_diag.mode_mismatch_total.fetchAdd(1, .monotonic);
        self.exec_diag.last_mode_mismatch_expected.store(expected_mode, .monotonic);
        self.exec_diag.last_mode_mismatch_configured.store(self.execution_mode.load(.acquire), .monotonic);
    }

    fn enterExecutionAt(
        self: *RuntimeContext,
        owner_id: u64,
        mode: ExecutionMode,
        callsite: usize,
        entry: ExecutionEntryKind,
    ) ExecutionError!void {
        const owner_key = try executionKey(owner_id);
        const mode_raw = @intFromEnum(mode);
        const st = &ExecutionTls.state;
        if (tlMatches(self)) {
            if (st.owner_key != owner_key) {
                self.noteExecutionOwnerMismatch(owner_id);
                return error.ExecutionOwnerMismatch;
            }
            if (st.mode != mode_raw) {
                self.noteExecutionModeMismatch(mode_raw);
                return error.ExecutionModeMismatch;
            }
            st.depth += 1;
            return;
        }
        if (self.execution_owner.load(.acquire) != owner_key) {
            self.noteExecutionOwnerMismatch(owner_id);
            return error.ExecutionOwnerMismatch;
        }
        if (self.execution_mode.load(.acquire) != mode_raw) {
            self.noteExecutionModeMismatch(mode_raw);
            return error.ExecutionModeMismatch;
        }
        const thread_bits = packExecutionThread(currentThreadKey());
        // 直接用 cmpxchg 的结果替代前置 load：稳态 0→held 只需一次原子 RMW。
        if (self.exec_hot.execution_state.cmpxchgStrong(0, thread_bits | 1, .acq_rel, .acquire)) |actual| {
            if ((actual >> EXEC_THREAD_SHIFT) != (thread_bits >> EXEC_THREAD_SHIFT)) {
                self.noteExecutionOwnerBusy(actual, thread_bits, callsite, entry);
                return error.ExecutionOwnerBusy;
            }
            _ = self.exec_hot.execution_state.fetchAdd(1, .acq_rel);
        }
        if (st.depth == 0) {
            st.ctx = self;
            st.owner_key = owner_key;
            st.mode = mode_raw;
            st.depth = 1;
        }
    }

    pub fn enterExecution(self: *RuntimeContext, owner_id: u64, mode: ExecutionMode) ExecutionError!void {
        return self.enterExecutionAt(owner_id, mode, @returnAddress(), .direct);
    }

    pub fn leaveExecution(self: *RuntimeContext, owner_id: u64) ExecutionError!void {
        const owner_key = try executionKey(owner_id);
        const st = &ExecutionTls.state;
        if (tlMatches(self)) {
            if (st.owner_key != owner_key) return error.ExecutionOwnerMismatch;
            if (st.depth > 1) {
                st.depth -= 1;
                return;
            }
            if (self.execution_owner.load(.acquire) != owner_key)
                return error.ExecutionOwnerMismatch;
            // TLS 外层释放：state 由本线程以 depth=1 持有且高位线程键即本线程，
            // 单写者可直接 release 清空，省去每轮 leave 的 CAS RMW（并发进入者
            // 仅能在 state==0 时经 cmpxchg 获取）。
            self.exec_hot.execution_state.store(0, .release);
            st.* = .{};
            return;
        }
        if (self.execution_owner.load(.acquire) != owner_key)
            return error.ExecutionOwnerMismatch;
        const thread_bits = packExecutionThread(currentThreadKey());
        const state = self.exec_hot.execution_state.load(.acquire);
        if (state == 0) return error.ExecutionNotEntered;
        if ((state >> EXEC_THREAD_SHIFT) != (thread_bits >> EXEC_THREAD_SHIFT)) return error.ExecutionOwnerBusy;
        if (@as(u32, @truncate(state)) == 1) {
            // 深度 1 的唯一持有者释放：单写者 release store 清空。
            self.exec_hot.execution_state.store(0, .release);
        } else {
            _ = self.exec_hot.execution_state.fetchSub(1, .release);
        }
    }

    pub fn executionThreadOwnsCurrent(self: *const RuntimeContext) bool {
        if (tlMatches(self)) return true;
        const state = self.exec_hot.execution_state.load(.acquire);
        const thread_bits = packExecutionThread(currentThreadKey());
        return state != 0 and (state >> EXEC_THREAD_SHIFT) == (thread_bits >> EXEC_THREAD_SHIFT);
    }

    pub fn executionOwner(self: *const RuntimeContext) u64 {
        const key = self.execution_owner.load(.acquire);
        return if (key == 0) 0 else key - 1;
    }

    pub fn executionMode(self: *const RuntimeContext) ExecutionMode {
        return @enumFromInt(self.execution_mode.load(.acquire));
    }

    pub fn executionDepth(self: *const RuntimeContext) u32 {
        if (tlMatches(self)) return ExecutionTls.state.depth;
        return @as(u32, @truncate(self.exec_hot.execution_state.load(.acquire)));
    }

    /// 仅查询本线程 TLS 执行深度（不读共享 execution_state 原子）。
    pub inline fn tlsExecutionDepth(self: *const RuntimeContext) u32 {
        if (tlMatches(self)) return ExecutionTls.state.depth;
        return 0;
    }

    /// TLS 嵌套进入快路径（调用方已确认本线程持有该上下文）。
    pub fn enterExecutionTls(self: *RuntimeContext, owner_id: u64) ExecutionError!void {
        const owner_key = try executionKey(owner_id);
        const st = &ExecutionTls.state;
        if (tlMatches(self)) {
            if (st.owner_key != owner_key) {
                self.noteExecutionOwnerMismatch(owner_id);
                return error.ExecutionOwnerMismatch;
            }
            st.depth += 1;
            return;
        }
        try self.enterExecutionAt(owner_id, self.executionMode(), @returnAddress(), .tls);
    }

    fn enterConfiguredExecutionAt(self: *RuntimeContext, callsite: usize, entry: ExecutionEntryKind) ExecutionError!u64 {
        if (tlMatches(self)) {
            const st = &ExecutionTls.state;
            const owner_id = st.owner_key - 1;
            try self.enterExecutionAt(owner_id, @enumFromInt(st.mode), callsite, entry);
            return owner_id;
        }
        const owner_id = self.executionOwner();
        if (self.execution_owner.load(.acquire) == 0) return error.ExecutionOwnerUnbound;
        try self.enterExecutionAt(owner_id, self.executionMode(), callsite, entry);
        return owner_id;
    }

    pub fn enterConfiguredExecution(self: *RuntimeContext) ExecutionError!u64 {
        return self.enterConfiguredExecutionAt(@returnAddress(), .configured);
    }

    /// 有界重试进入执行上下文：另一个线程持有 execution 时（通常是 UDS
    /// TX drain 的 flushTx），短暂让出而不是让 App worker 丢弃整轮 RX drain。
    pub fn enterConfiguredExecutionRetry(self: *RuntimeContext, max_retries: usize) ExecutionError!u64 {
        const callsite = @returnAddress();
        var retries: usize = 0;
        while (true) {
            if (self.enterConfiguredExecutionAt(callsite, .configured_retry)) |owner_id| {
                return owner_id;
            } else |err| {
                if (err != error.ExecutionOwnerBusy or retries >= max_retries) return err;
                retries += 1;
                if (retries < 16) {
                    std.atomic.spinLoopHint();
                } else {
                    std.Thread.yield() catch {
                        swallowed.note(.thread_yield);
                    };
                }
            }
        }
    }

    pub fn executionConflictDiag(self: *const RuntimeContext) ExecutionConflictDiag {
        return .{
            .owner_busy_total = self.exec_diag.owner_busy_total.load(.monotonic),
            .owner_mismatch_total = self.exec_diag.owner_mismatch_total.load(.monotonic),
            .mode_mismatch_total = self.exec_diag.mode_mismatch_total.load(.monotonic),
            .last_busy_other_thread = self.exec_diag.last_busy_other_thread.load(.monotonic),
            .last_busy_this_thread = self.exec_diag.last_busy_this_thread.load(.monotonic),
            .last_busy_callsite = self.exec_diag.last_busy_callsite.load(.monotonic),
            .last_busy_entry = self.exec_diag.last_busy_entry.load(.monotonic),
            .last_owner_mismatch_expected = self.exec_diag.last_owner_mismatch_expected.load(.monotonic),
            .last_owner_mismatch_configured = self.exec_diag.last_owner_mismatch_configured.load(.monotonic),
            .last_mode_mismatch_expected = self.exec_diag.last_mode_mismatch_expected.load(.monotonic),
            .last_mode_mismatch_configured = self.exec_diag.last_mode_mismatch_configured.load(.monotonic),
            .lock_without_owner_total = self.exec_diag.lock_without_owner_total.load(.monotonic),
            .last_lock_without_owner_callsite = self.exec_diag.last_lock_without_owner_callsite.load(.monotonic),
            .last_lock_without_owner_role = self.exec_diag.last_lock_without_owner_role.load(.monotonic),
            .lock_without_owner_by_role = self.lockWithoutOwnerByRoleSnapshot(),
        };
    }

    fn lockWithoutOwnerByRoleSnapshot(self: *const RuntimeContext) [lock_metrics.CALLER_COUNT]u64 {
        var snapshot: [lock_metrics.CALLER_COUNT]u64 = undefined;
        for (&self.exec_diag.lock_without_owner_by_role, 0..) |*counter, role| {
            snapshot[role] = counter.load(.monotonic);
        }
        return snapshot;
    }

    /// 当前线程是否已进入本上下文执行区（TLS 保护）。供 lock/query 边界采样使用，
    /// 不修改执行状态、不参与互斥判断。
    pub fn executionHeldByCurrentThread(self: *const RuntimeContext) bool {
        const st = &ExecutionTls.state;
        return st.ctx == self and st.depth > 0;
    }

    /// 记录一次未持有本上下文 execution owner 的协议锁访问（仅诊断，不改变加锁行为）。
    pub fn noteLockWithoutExecution(self: *RuntimeContext, callsite: usize, role: u8) void {
        _ = self.exec_diag.lock_without_owner_total.fetchAdd(1, .monotonic);
        self.exec_diag.last_lock_without_owner_callsite.store(callsite, .monotonic);
        self.exec_diag.last_lock_without_owner_role.store(role, .monotonic);
        if (role < lock_metrics.CALLER_COUNT) {
            _ = self.exec_diag.lock_without_owner_by_role[role].fetchAdd(1, .monotonic);
        }
    }

    pub fn init(allocator: std.mem.Allocator, runtime: anytype) !RuntimeContext {
        const app_handle: object_identity.AppRuntimeHandle = if (@TypeOf(runtime) == object_identity.AppRuntimeHandle)
            runtime
        else
            try object_identity.AppRuntimeHandle.init(@as(u32, @intCast(runtime)), 1);
        var result = RuntimeContext{
            .allocator = allocator,
            .app_handle = app_handle,
            .runtime_id = if (app_handle.slot <= std.math.maxInt(u16)) @intCast(app_handle.slot) else 0,
            .generation = if (app_handle.generation <= std.math.maxInt(u32)) @intCast(app_handle.generation) else 0,
            .cc = .{ .bbr = zlink.bbr.Bbr.init(1460, 0) },
            .flow_ctrl = .{},
        };
        result.sessions = try session_mod.SessionTable.init(allocator);
        errdefer result.sessions.deinit();
        result.rx_mailbox = try runtime_rx_mailbox.RuntimeRxMailbox.init(allocator, RX_MAILBOX_CAPACITY);
        errdefer result.rx_mailbox.deinit(allocator);
        result.rx_discard_residuals = try allocator.alloc(rx_envelope.RxEnvelope, RX_MAILBOX_CAPACITY);
        return result;
    }

    pub fn deinit(self: *RuntimeContext) void {
        self.stopRxProducers();
        // 若没有 worker 拥有出队侧，应在销毁邮箱之前建立清理声明。
        // 这样会把携带 PacketBuf 的信封保留在
        // 残余队列中，而不是在其下方释放队列存储。
        // 活跃消费者必须完成自己的停止/排空屏障。
        if (self.rx_mailbox.len() != 0 and self.rx_consumer_id.load(.acquire) == RX_NO_CONSUMER) {
            if (self.claimRxConsumer(RX_CONSUMER_ID_MASK)) |token| {
                _ = self.discardRxMailbox(token) catch |err| {
                    log.warnRateLimited(&teardown_warn_limiter, "RuntimeContext RX teardown drain failed handle={} err={}", .{ self.app_handle.slot, err });
                };
                self.releaseRxConsumer(token) catch |err| {
                    log.warnRateLimited(&teardown_warn_limiter, "RuntimeContext RX teardown releaseRxConsumer failed handle={} err={}", .{ self.app_handle.slot, err });
                };
            } else |_| {}
        }
        if (self.engine) |engine| {
            engine.deinit();
            self.allocator.destroy(engine);
            self.engine = null;
        }
        self.sessions.deinit();
        if (self.rx_mailbox.len() != 0 or self.rx_discard_residual_count != 0) {
            std.log.warn("RuntimeContext RX teardown residuals handle={} mailbox={} retained={}", .{ self.app_handle.slot, self.rx_mailbox.len(), self.rx_discard_residual_count });
        }
        self.rx_mailbox.deinit(self.allocator);
        if (self.rx_discard_residuals.len > 0) {
            self.allocator.free(self.rx_discard_residuals);
            self.rx_discard_residuals = &.{};
        }
        self.* = undefined;
    }

    pub fn setCongestionControl(self: *RuntimeContext, algo: config.CongestionControlAlgo) void {
        switch (algo) {
            .newreno => self.cc = .{ .newreno = zlink.cc_newreno.NewReno.init(1460) },
            .bbr => self.cc = .{ .bbr = zlink.bbr.Bbr.init(1460, 0) },
            .bbr2 => self.cc = .{ .bbr2 = zlink.bbr2.Bbr2.init(1460, 0) },
            .cubic => self.cc = .{ .cubic = zlink.cc_cubic.Cubic.init(1460) },
            .noop => self.cc = .{ .noop = zlink.traits.noop() },
        }
    }

    /// 在 Queue Owner 回收属于失败 Runtime 的全部租约之后
    /// 重置协议状态。队列拥有的通道绑定保持不变。
    pub fn recover(self: *RuntimeContext) !void {
        if (self.exec_hot.execution_state.load(.acquire) != 0) return error.ExecutionOwnerBusy;

        // 在触碰当前 engine/table 之前构建替代会话表。
        // 若分配失败，旧上下文仍然有效，
        // 其 owner 可以重试恢复或执行正常清理。
        const replacement_sessions = try session_mod.SessionTable.init(self.allocator);

        self.stopRxProducers();
        self.execution_mode.store(@intFromEnum(ExecutionMode.draining), .release);
        self.execution_owner.store(0, .release);
        const ingress_lane = self.ingress_lane;
        const tx_lane = self.tx_lane;
        if (self.engine) |engine| {
            engine.deinit();
            self.allocator.destroy(engine);
        }
        self.sessions.deinit();
        self.sessions = replacement_sessions;
        self.engine = null;
        self.rx_producers_open.store(true, .release);
        self.rx_producer_refs.store(0, .release);
        self.ingress_lane = ingress_lane;
        self.tx_lane = tx_lane;
        self.app_handle.generation +%= 1;
        if (self.app_handle.generation == 0) self.app_handle.generation = 1;
        self.generation = if (self.app_handle.generation <= std.math.maxInt(u32))
            @intCast(self.app_handle.generation)
        else
            0;
    }

    /// 声明该 Runtime RX 邮箱的出队侧。逻辑 id
    /// 标识角色，而返回的打包令牌标识本次
    /// 特定声明。在另一个令牌活跃期间的任何声明都会被拒绝，
    /// 包括第二个携带相同逻辑角色 id 的调用方。
    pub fn claimRxConsumer(self: *RuntimeContext, consumer_id: u64) !u64 {
        if (consumer_id == RX_NO_CONSUMER or consumer_id > RX_CONSUMER_ID_MASK)
            return error.InvalidRxConsumer;
        while (true) {
            const current = self.rx_consumer_id.load(.acquire);
            if (current != RX_NO_CONSUMER) return error.RxMailboxConsumerBusy;
            var generation = self.rx_consumer_generation.fetchAdd(1, .acq_rel) +% 1;
            if (generation == 0) {
                generation = self.rx_consumer_generation.fetchAdd(1, .acq_rel) +% 1;
                if (generation == 0) return error.RxConsumerGenerationExhausted;
            }
            const token = packRxConsumerToken(consumer_id, generation);
            if (self.rx_consumer_id.cmpxchgWeak(
                RX_NO_CONSUMER,
                token,
                .acq_rel,
                .acquire,
            ) == null) return token;
        }
    }

    /// 释放出队令牌。释放未声明的邮箱、陈旧
    /// 令牌或其他 worker 的令牌都属于所有权错误。
    pub fn releaseRxConsumer(self: *RuntimeContext, consumer_token: u64) !void {
        if (consumer_token == RX_NO_CONSUMER) return error.InvalidRxConsumer;
        if (self.rx_consumer_id.cmpxchgStrong(
            consumer_token,
            RX_NO_CONSUMER,
            .release,
            .acquire,
        ) != null) return error.RxMailboxConsumerNotOwner;
    }

    fn validateRxConsumer(self: *const RuntimeContext, consumer_token: u64) !void {
        if (consumer_token == RX_NO_CONSUMER or
            self.rx_consumer_id.load(.acquire) != consumer_token)
        {
            return error.RxMailboxConsumerNotOwner;
        }
    }

    fn packRxConsumerToken(consumer_id: u64, generation: u64) u64 {
        return (generation << RX_CONSUMER_ID_BITS) | consumer_id;
    }

    /// 停止新的类型化 RX 生产者，并等待正在校验或入队的生产者完成。
    /// 调用方必须在排空邮箱之前建立外部 worker 停止
    /// 屏障。
    pub fn stopRxProducers(self: *RuntimeContext) void {
        self.rx_producers_open.store(false, .release);
        while (self.rx_producer_refs.load(.acquire) != 0) {
            _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = std.time.ns_per_ms }, null);
        }
    }

    fn enterRxProducer(self: *RuntimeContext) !void {
        if (!self.rx_producers_open.load(.acquire)) return error.RxMailboxClosed;
        _ = self.rx_producer_refs.fetchAdd(1, .acq_rel);
        if (!self.rx_producers_open.load(.acquire)) {
            _ = self.rx_producer_refs.fetchSub(1, .release);
            return error.RxMailboxClosed;
        }
    }

    fn leaveRxProducer(self: *RuntimeContext) void {
        _ = self.rx_producer_refs.fetchSub(1, .release);
    }

    /// 仅通过 claimRxConsumer() 返回的声明令牌进行弹出。
    pub fn popRxOwned(self: *RuntimeContext, consumer_token: u64) !?rx_envelope.RxEnvelope {
        try self.validateRxConsumer(consumer_token);
        return self.rx_mailbox.pop();
    }

    /// 仅当调用方拥有邮箱时，恢复/清理才可丢弃兼容信封。
    /// 携带报文的信封会保留在一个独立的残余队列中
    /// 供 owner 尝试回收；该方法绝不会
    /// 把它们当作已回收来处理。
    pub fn discardRxMailbox(self: *RuntimeContext, consumer_token: u64) !usize {
        try self.validateRxConsumer(consumer_token);
        if (self.rx_mailbox.len() > self.rx_discard_residuals.len - self.rx_discard_residual_count)
            return error.RxMailboxResidualFull;
        var discarded: usize = 0;
        while (try self.popRxOwned(consumer_token)) |envelope| {
            if (envelope.packet != null) {
                self.rx_discard_residuals[self.rx_discard_residual_tail] = envelope;
                self.rx_discard_residual_tail = (self.rx_discard_residual_tail + 1) % self.rx_discard_residuals.len;
                self.rx_discard_residual_count += 1;
            } else {
                discarded += 1;
            }
        }
        return discarded;
    }

    pub fn popRxDiscardResidual(self: *RuntimeContext) ?rx_envelope.RxEnvelope {
        if (self.rx_discard_residual_count == 0) return null;
        const envelope = self.rx_discard_residuals[self.rx_discard_residual_head];
        self.rx_discard_residual_head = (self.rx_discard_residual_head + 1) % self.rx_discard_residuals.len;
        self.rx_discard_residual_count -= 1;
        return envelope;
    }

    pub fn peekRxDiscardResidual(self: *const RuntimeContext) ?rx_envelope.RxEnvelope {
        if (self.rx_discard_residual_count == 0) return null;
        return self.rx_discard_residuals[self.rx_discard_residual_head];
    }

    pub fn rxDiscardResidualCount(self: *const RuntimeContext) usize {
        return self.rx_discard_residual_count;
    }

    pub fn rxConsumerId(self: *const RuntimeContext) u64 {
        return self.rx_consumer_id.load(.acquire);
    }

    pub fn queueRxConsumerId(worker_id: u16) u64 {
        return @as(u64, worker_id) + 1;
    }

    pub fn setEngine(self: *RuntimeContext, engine: *zlink.Engine) void {
        self.engine = engine;
    }

    pub fn isReady(self: *const RuntimeContext) bool {
        return self.engine != null;
    }

    pub fn identity(self: *const RuntimeContext) object_identity.ObjectIdentity {
        return self.app_handle.identity();
    }

    pub fn handle(self: *const RuntimeContext) object_identity.AppRuntimeHandle {
        return self.app_handle;
    }

    /// 将遗留 registry 代次与权威的完整
    /// AppRuntimeHandle 同步。直接写字段会导致身份校验
    /// 脑裂，因此运行时引导/恢复调用方使用该方法。
    pub fn setGeneration(self: *RuntimeContext, generation: u64) !void {
        if (generation == 0) return error.InvalidGeneration;
        self.app_handle.generation = generation;
        self.generation = if (generation <= std.math.maxInt(u32)) @intCast(generation) else 0;
    }

    pub fn validateRxEnvelope(self: *const RuntimeContext, envelope: *const rx_envelope.RxEnvelope) !void {
        try self.identity().validate(.app_runtime, self.app_handle.slot, self.app_handle.generation);
        try envelope.validateTypedBoundary(envelope.source_queue_id, self.app_handle, null);
    }

    /// 面向新类型化调用方的带校验入口 API。`submitRx` 仍是
    /// 兼容布尔 API，因为现有生产者在迁移测试期间会刻意
    /// 入队空 PacketBuf。
    pub fn submitRxValidated(
        self: *RuntimeContext,
        source_runtime: *const queue_runtime_mod.AppIoLane,
        envelope: *const rx_envelope.RxEnvelope,
    ) !void {
        try self.enterRxProducer();
        defer self.leaveRxProducer();
        // 由源运行时（而非 envelope.ledger_owner_cookie）解析
        // 存活的 AppRuntimeIo 账本槽位及其绑定的 completion 令牌。
        source_runtime.validateRxHandoff(envelope, self.app_handle) catch return error.InvalidLease;
        self.rx_mailbox.tryPush(envelope) catch return error.MailboxFull;
        self.exec_hot.rx_mailbox_pending.store(true, .release);
    }

    /// 在校验目标 RuntimeRx 身份之后，排队一个源 owner 终止动作。
    /// 源账本仍只由 AppIoLane owner 在排空该命令时访问。生产者传入
    /// 其本地 envelope 用于前置身份校验，方法据此构造紧凑票据命令。
    pub const OwnerCommandAction = union(enum) {
        /// 提交（值=是否零拷贝收养）。
        commit: bool,
        /// 中止并重排队（值=属主重排队用的描述符）。
        requeue: descriptor.PacketDescriptor,
    };

    pub fn enqueueRxOwnerCommand(
        self: *const RuntimeContext,
        source_runtime: *queue_runtime_mod.AppIoLane,
        envelope: *const rx_envelope.RxEnvelope,
        action: OwnerCommandAction,
    ) !void {
        self.validateRxEnvelope(envelope) catch return error.InvalidLease;
        const command = switch (action) {
            .commit => |adopted| rx_owner_command.RxOwnerCommand.commitEnvelope(envelope, adopted),
            .requeue => |desc| rx_owner_command.RxOwnerCommand.abortEnvelope(envelope, desc),
        };
        try source_runtime.enqueueRxOwnerCommand(command);
    }

    /// 校验并构造 commit 命令但不立即入队；供生产者在批次内累积后
    /// 经 `AppIoLane.enqueueRxOwnerCommands` 一次批量写入邮箱。
    pub fn rxOwnerCommitCommand(
        self: *const RuntimeContext,
        envelope: *const rx_envelope.RxEnvelope,
        adopted: bool,
    ) !rx_owner_command.RxOwnerCommand {
        self.validateRxEnvelope(envelope) catch return error.InvalidLease;
        return rx_owner_command.RxOwnerCommand.commitEnvelope(envelope, adopted);
    }

    pub fn protocolEngine(self: *RuntimeContext) ?*zlink.Engine {
        return self.engine;
    }

    /// 驱动该 Runtime 的协议定时器、重传与状态转换。
    /// Queue Owner 代码不得直接调用 Engine.advance。
    pub fn advance(self: *RuntimeContext, now_ns: u64) !void {
        return self.advanceBounded(now_ns, std.math.maxInt(usize));
    }

    pub fn advanceBounded(self: *RuntimeContext, now_ns: u64, timer_budget: usize) !void {
        return self.advanceWithTimeBudget(now_ns, timer_budget, 0);
    }

    /// 同时受定时器事件与墙钟时间约束地推进。当
    /// `time_budget_ns > 0` 时，若已用时间超过预算，引擎会提前返回，
    /// 将剩余工作推迟到下一次调用。
    /// 这可以防止在定时器事件（例如大量 tcp_retransmit）缓慢时，
    /// 引擎推进长时间独占 IO worker。
    pub fn advanceWithTimeBudget(self: *RuntimeContext, now_ns: u64, timer_budget: usize, time_budget_ns: u64) !void {
        const engine = self.engine orelse return error.RuntimeNotReady;
        if (tlMatches(self)) {
            if (ExecutionTls.state.mode == @intFromEnum(ExecutionMode.draining)) return error.ExecutionModeMismatch;
            try engine.advanceWithTimeBudget(now_ns, timer_budget, time_budget_ns);
            return;
        }
        if (self.execution_owner.load(.acquire) == 0) return error.ExecutionOwnerUnbound;
        const owner_id = self.executionOwner();
        const mode = self.executionMode();
        if (mode == .draining) return error.ExecutionModeMismatch;
        try self.enterExecution(owner_id, mode);
        defer self.leaveExecution(owner_id) catch {
            swallowed.note(.runtime_best_effort);
        };
        try engine.advanceWithTimeBudget(now_ns, timer_budget, time_budget_ns);
    }

    pub fn sessionTable(self: *RuntimeContext) *session_mod.SessionTable {
        return &self.sessions;
    }

    /// 绑定 Queue Owner 的有界描述符通道，但不转移
    /// AF_XDP 环所有权，也不使该通道成为第二个消费者。
    pub fn bindIngressLane(self: *RuntimeContext, lane: *queue_runtime_mod.AppIoLane.Lane) void {
        self.ingress_lane = lane;
    }

    pub fn descriptorLane(self: *RuntimeContext) ?*queue_runtime_mod.AppIoLane.Lane {
        return self.ingress_lane;
    }

    pub fn bindTxLane(self: *RuntimeContext, lane: *owner_mailbox.OwnerMailbox(tx_envelope.TxEnvelope)) void {
        self.tx_lane = lane;
    }

    pub fn hasTxLane(self: *const RuntimeContext) bool {
        return self.tx_lane != null;
    }

    pub fn txLaneMatches(self: *const RuntimeContext, queue_id: u32, owner_id: u64) bool {
        const lane = self.tx_lane orelse return false;
        return lane.queue_id == queue_id and lane.owner_id == owner_id;
    }

    pub fn txDepth(self: *RuntimeContext) usize {
        return if (self.tx_lane) |lane| lane.depth() else 0;
    }

    /// 消费型门控：swap 取走 tx_lane 待处理标志，调用方随后排空队列；
    /// 若排空中断/出错须调用 markTxLaneWork 恢复。
    pub fn takeTxLaneWork(self: *RuntimeContext) bool {
        // load-first：空轮只读热行 bool，避免每轮 lock RMW（swap）。
        if (!self.exec_hot.tx_lane_pending.load(.acquire)) return false;
        return self.exec_hot.tx_lane_pending.swap(false, .acq_rel);
    }

    pub fn markTxLaneWork(self: *RuntimeContext) void {
        self.exec_hot.tx_lane_pending.store(true, .release);
    }

    pub fn revokeTxBinding(self: *RuntimeContext) void {
        if (self.tx_lane) |lane| lane.revokeBindingCapability();
    }

    pub fn submitTxChecked(self: *RuntimeContext, producer_owner_id: u64, envelope: *const tx_envelope.TxEnvelope) TxSubmitError!void {
        const lane = self.tx_lane orelse return error.TxLaneUnavailable;
        if (lane.requiresBindingCapability()) {
            const presented = envelope.bindingCapability() orelse return error.StaleBinding;
            const expected = lane.bindingCapability() orelse return error.StaleBinding;
            if (!expected.runtime.same(presented.runtime) or
                !expected.queue.same(presented.queue) or
                expected.binding_epoch != presented.binding_epoch or
                expected.token != presented.token)
                return error.StaleBinding;
        }
        if (!lane.pushWithCapabilityRef(producer_owner_id, envelope.bindingCapability(), envelope))
            return error.QueueFull;
        self.exec_hot.tx_lane_pending.store(true, .release);
    }

    pub fn submitTx(self: *RuntimeContext, producer_owner_id: u64, envelope: *const tx_envelope.TxEnvelope) bool {
        self.submitTxChecked(producer_owner_id, envelope) catch return false;
        return true;
    }

    pub fn popTxBatch(self: *RuntimeContext, consumer_owner_id: u64, out: []tx_envelope.TxEnvelope) !usize {
        const lane = self.tx_lane orelse return error.TxLaneUnavailable;
        return lane.popBatch(consumer_owner_id, out);
    }

    pub fn bindRxMailbox(self: *RuntimeContext, mailbox: *runtime_rx_mailbox.RuntimeRxMailbox) void {
        // 上下文拥有默认邮箱；保留该钩子供需要绑定
        // 外部管理通道的适配器使用。
        _ = self;
        _ = mailbox;
    }

    pub fn rxDepth(self: *RuntimeContext) usize {
        return self.rx_mailbox.len();
    }

    /// 消费型门控（load-first）：取走 rx_mailbox 待处理标志；
    /// 排空 budget 截断或出错时调用方须 markRxMailboxWork 恢复。
    pub fn takeRxMailboxWork(self: *RuntimeContext) bool {
        if (!self.exec_hot.rx_mailbox_pending.load(.acquire)) return false;
        return self.exec_hot.rx_mailbox_pending.swap(false, .acq_rel);
    }

    pub fn markRxMailboxWork(self: *RuntimeContext) void {
        self.exec_hot.rx_mailbox_pending.store(true, .release);
    }

    /// 消费型门控（load-first）：取走 rx_owner_commands 待处理标志；
    /// drain 出错/中断时调用方须 markRxOwnerCommandWork 恢复。
    pub fn takeRxOwnerCommandWork(self: *RuntimeContext) bool {
        if (!self.hasRxOwnerCommandWork()) return false;
        return self.exec_hot.rx_owner_pending.swap(false, .acq_rel);
    }

    pub inline fn hasRxOwnerCommandWork(self: *const RuntimeContext) bool {
        return self.exec_hot.rx_owner_pending.load(.acquire);
    }

    pub fn markRxOwnerCommandWork(self: *RuntimeContext) void {
        self.exec_hot.rx_owner_pending.store(true, .release);
    }

    /// 消费型门控（load-first）：取走 pending TX 重试标志。
    pub fn takePendingTxRetryWork(self: *RuntimeContext) bool {
        if (!self.exec_hot.pending_tx_retry.load(.acquire)) return false;
        return self.exec_hot.pending_tx_retry.swap(false, .acq_rel);
    }

    pub fn markPendingTxRetryWork(self: *RuntimeContext) void {
        self.exec_hot.pending_tx_retry.store(true, .release);
    }

    pub fn submitRx(self: *RuntimeContext, envelope: *const rx_envelope.RxEnvelope) bool {
        self.enterRxProducer() catch return false;
        defer self.leaveRxProducer();
        self.rx_mailbox.tryPush(envelope) catch return false;
        self.exec_hot.rx_mailbox_pending.store(true, .release);
        return true;
    }
};

test "runtime_context: runtime context preserves full AppRuntimeHandle identity" {
    const handle = try object_identity.AppRuntimeHandle.init(0x1_0000, 0x1_0000_0000);
    var context = try RuntimeContext.init(std.testing.allocator, handle);
    defer context.deinit();
    try std.testing.expect(context.handle().same(handle));
    try context.identity().validate(.app_runtime, handle.slot, handle.generation);
    try std.testing.expectEqual(@as(u16, 0), context.runtime_id);
    try std.testing.expectEqual(@as(u32, 0), context.generation);
}
test "runtime_context: runtime context owns protocol session state" {
    var context = try RuntimeContext.init(std.testing.allocator, 3);
    defer context.deinit();
    try std.testing.expectEqual(@as(u16, 3), context.runtime_id);
    try std.testing.expect(!context.isReady());
    try std.testing.expectEqual(@as(usize, 0), context.sessions.countConns());
}

test "runtime_context: runtime context binds queue owner descriptor lane" {
    var context = try RuntimeContext.init(std.testing.allocator, 4);
    defer context.deinit();
    var lane: queue_runtime_mod.AppIoLane.Lane = .{};
    context.bindIngressLane(&lane);
    try std.testing.expect(context.descriptorLane() == &lane);
}

test "runtime_context: runtime context binds owner-local tx lane" {
    var context = try RuntimeContext.init(std.testing.allocator, 4);
    defer context.deinit();
    var lane = try owner_mailbox.OwnerMailbox(tx_envelope.TxEnvelope).init(std.testing.allocator, 4, 9, 2);
    defer lane.deinit(std.testing.allocator);
    context.bindTxLane(&lane);
    try std.testing.expectEqual(@as(usize, 0), context.txDepth());
}

test "runtime_context: runtime context rejects timer drive before engine start" {
    var context = try RuntimeContext.init(std.testing.allocator, 5);
    defer context.deinit();
    try std.testing.expectError(error.RuntimeNotReady, context.advance(1));
}

test "runtime_context: runtime context serializes Engine execution by binding owner and mode" {
    var context = try RuntimeContext.init(std.testing.allocator, 9);
    defer context.deinit();

    try context.configureExecutionOwner(41, .colocated_queue_owner);
    try std.testing.expectEqual(@as(u64, 41), context.executionOwner());
    try std.testing.expectEqual(RuntimeContext.ExecutionMode.colocated_queue_owner, context.executionMode());
    try context.enterExecution(41, .colocated_queue_owner);
    try std.testing.expectEqual(@as(u32, 1), context.executionDepth());
    try context.enterExecution(41, .colocated_queue_owner);
    try std.testing.expectEqual(@as(u32, 2), context.executionDepth());
    try std.testing.expectError(error.ExecutionOwnerMismatch, context.enterExecution(42, .colocated_queue_owner));
    try std.testing.expectError(error.ExecutionModeMismatch, context.enterExecution(41, .cross_core_app_worker));
    try context.leaveExecution(41);
    try context.leaveExecution(41);
    try std.testing.expectEqual(@as(u32, 0), context.executionDepth());
    try context.revokeExecutionOwner(41);
    try std.testing.expectEqual(@as(u64, 0), context.executionOwner());
}

test "runtime_context: execution conflicts record sampled thread, caller, and mode details" {
    var context = try RuntimeContext.init(std.testing.allocator, 11);
    defer context.deinit();

    try context.configureExecutionOwner(41, .colocated_queue_owner);
    try std.testing.expectError(error.ExecutionOwnerMismatch, context.enterExecution(42, .colocated_queue_owner));
    try std.testing.expectError(error.ExecutionModeMismatch, context.enterExecution(41, .cross_core_app_worker));
    var diag = context.executionConflictDiag();
    try std.testing.expectEqual(@as(u64, 1), diag.owner_mismatch_total);
    try std.testing.expectEqual(@as(u64, 1), diag.mode_mismatch_total);
    try std.testing.expectEqual(@as(u64, 42), diag.last_owner_mismatch_expected);
    try std.testing.expectEqual(@as(u64, 41), diag.last_owner_mismatch_configured);
    try std.testing.expectEqual(@as(u8, @intFromEnum(RuntimeContext.ExecutionMode.cross_core_app_worker)), diag.last_mode_mismatch_expected);
    try std.testing.expectEqual(@as(u8, @intFromEnum(RuntimeContext.ExecutionMode.colocated_queue_owner)), diag.last_mode_mismatch_configured);

    try std.testing.expect(!context.executionHeldByCurrentThread());
    context.noteLockWithoutExecution(0x1234, @intFromEnum(lock_metrics.Caller.mgmt));
    diag = context.executionConflictDiag();
    try std.testing.expectEqual(@as(u64, 1), diag.lock_without_owner_total);
    try std.testing.expectEqual(@as(usize, 0x1234), diag.last_lock_without_owner_callsite);
    try std.testing.expectEqual(@as(u8, @intFromEnum(lock_metrics.Caller.mgmt)), diag.last_lock_without_owner_role);
    try std.testing.expectEqual(@as(u64, 1), diag.lock_without_owner_by_role[@intFromEnum(lock_metrics.Caller.mgmt)]);

    try context.enterExecution(41, .colocated_queue_owner);
    try std.testing.expect(context.executionHeldByCurrentThread());
    const Probe = struct {
        fn run(ctx: *RuntimeContext, busy: *std.atomic.Value(bool)) void {
            _ = ctx.enterConfiguredExecution() catch |err| {
                if (err == error.ExecutionOwnerBusy) busy.store(true, .release);
                return;
            };
        }
    };
    var busy_seen = std.atomic.Value(bool).init(false);
    const thread = try std.Thread.spawn(.{}, Probe.run, .{ &context, &busy_seen });
    thread.join();
    try std.testing.expect(busy_seen.load(.acquire));
    diag = context.executionConflictDiag();
    try std.testing.expectEqual(@as(u64, 1), diag.owner_busy_total);
    try std.testing.expect(diag.last_busy_callsite != 0);
    try std.testing.expect(diag.last_busy_this_thread != 0);
    try std.testing.expect(diag.last_busy_other_thread != 0);
    try std.testing.expectEqual(@as(u8, @intFromEnum(RuntimeContext.ExecutionEntryKind.configured)), diag.last_busy_entry);
    try context.leaveExecution(41);
    try std.testing.expect(!context.executionHeldByCurrentThread());
}

test "runtime_context: runtime context accepts worker zero through namespaced owner key" {
    var context = try RuntimeContext.init(std.testing.allocator, 10);
    defer context.deinit();

    try context.configureExecutionOwner(0, .app_worker);
    try std.testing.expectEqual(@as(u64, 0), context.executionOwner());
    try context.enterExecution(0, .app_worker);
    try context.leaveExecution(0);
    try context.revokeExecutionOwner(0);
}

test "runtime_context: nested execution fast path preserves cross-thread busy and multi-runtime state" {
    var first = try RuntimeContext.init(std.testing.allocator, 12);
    defer first.deinit();
    var second = try RuntimeContext.init(std.testing.allocator, 13);
    defer second.deinit();

    try first.configureExecutionOwner(12, .app_worker);
    try first.enterExecution(12, .app_worker);
    try first.enterExecution(12, .app_worker);
    try std.testing.expectEqual(@as(u32, 2), first.executionDepth());

    const Probe = struct {
        fn run(ctx: *RuntimeContext, blocked: *std.atomic.Value(bool)) void {
            ctx.enterExecution(12, .app_worker) catch |err| {
                blocked.store(err == error.ExecutionOwnerBusy, .release);
                return;
            };
            ctx.leaveExecution(12) catch |err| {
                std.log.err("unexpected leave failure {any}", .{err});
            };
        }
    };
    var blocked = std.atomic.Value(bool).init(false);
    const thread = try std.Thread.spawn(.{}, Probe.run, .{ &first, &blocked });
    thread.join();
    try std.testing.expect(blocked.load(.acquire));

    try second.configureExecutionOwner(13, .colocated_queue_owner);
    try second.enterExecution(13, .colocated_queue_owner);
    try std.testing.expectEqual(@as(u32, 1), second.executionDepth());
    try second.leaveExecution(13);
    try std.testing.expectEqual(@as(u32, 0), second.executionDepth());

    try first.leaveExecution(12);
    try std.testing.expectEqual(@as(u32, 1), first.executionDepth());
    try first.leaveExecution(12);
    try std.testing.expectEqual(@as(u32, 0), first.executionDepth());
}

test "runtime_context: runtime context recovery resets engine while preserving lanes" {
    var context = try RuntimeContext.init(std.testing.allocator, 6);
    defer context.deinit();
    var ingress: queue_runtime_mod.AppIoLane.Lane = .{};
    context.bindIngressLane(&ingress);
    const mailbox_slots = context.rx_mailbox.slots.ptr;
    const generation = context.generation;
    try context.recover();
    try std.testing.expect(context.protocolEngine() == null);
    try std.testing.expect(context.descriptorLane() == &ingress);
    try std.testing.expectEqual(mailbox_slots, context.rx_mailbox.slots.ptr);
    try std.testing.expect(context.generation != generation);
}

test "runtime_context: runtime context recovery preserves state when replacement allocation fails" {
    var context = try RuntimeContext.init(std.testing.allocator, 7);
    defer context.deinit();
    const old_conns = context.sessions.conns.ptr;
    const old_generation = context.generation;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    context.allocator = failing.allocator();
    try std.testing.expectError(error.OutOfMemory, context.recover());
    context.allocator = std.testing.allocator;
    try std.testing.expectEqual(old_conns, context.sessions.conns.ptr);
    try std.testing.expectEqual(old_generation, context.generation);
}

test "runtime_context: runtime context recovery discards queued RX envelopes" {
    var context = try RuntimeContext.init(std.testing.allocator, 8);
    defer context.deinit();
    const consumer_id = 801;
    const envelope: rx_envelope.RxEnvelope = .{
        .descriptor = .{
            .queue_id = 1,
            .buffer_id = 2,
            .offset = 0,
            .length = 8,
            .flow_hash = 3,
            .timestamp_ns = 4,
        },
        .packet = null,
        .source_queue_id = 1,
        .target_runtime_id = 8,
        .target_generation = context.generation,
    };
    const consumer_token = try context.claimRxConsumer(consumer_id);
    try std.testing.expect(context.submitRx(&envelope));
    try std.testing.expectEqual(@as(usize, 1), try context.discardRxMailbox(consumer_token));
    try std.testing.expectEqual(@as(usize, 0), context.rxDepth());
    try std.testing.expectEqual(@as(usize, 0), try context.discardRxMailbox(consumer_token));
    try context.releaseRxConsumer(consumer_token);
}

test "runtime_context: runtime context rejects compatibility RX envelopes on validated submission" {
    var source: queue_runtime_mod.AppIoLane = undefined;
    try source.initInPlace(3, 33);
    var context = try RuntimeContext.init(std.testing.allocator, 7);
    defer context.deinit();
    const compatibility = rx_envelope.RxEnvelope{
        .descriptor = .{ .queue_id = 3, .buffer_id = 9, .offset = 0, .length = 8, .flow_hash = 0, .timestamp_ns = 0 },
        .packet = null,
        .source_queue_id = 3,
        .target_runtime_id = 7,
        .target_generation = context.generation,
    };
    try std.testing.expectError(error.InvalidLease, context.submitRxValidated(&source, &compatibility));
    try std.testing.expectEqual(@as(usize, 0), context.rxDepth());
}

test "runtime_context: runtime context submits and pops RX mailbox envelopes" {
    var context = try RuntimeContext.init(std.testing.allocator, 7);
    defer context.deinit();
    const consumer_id = 702;
    const envelope: rx_envelope.RxEnvelope = .{
        .descriptor = .{
            .queue_id = 11,
            .buffer_id = 12,
            .offset = 0,
            .length = 16,
            .flow_hash = 13,
            .timestamp_ns = 14,
        },
        .packet = null,
        .source_queue_id = 11,
        .target_runtime_id = 7,
        .target_generation = context.generation,
    };

    const consumer_token = try context.claimRxConsumer(consumer_id);
    try std.testing.expect(context.submitRx(&envelope));
    try std.testing.expectEqual(@as(usize, 1), context.rxDepth());
    const popped = (try context.popRxOwned(consumer_token)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 11), popped.descriptor.queue_id);
    try std.testing.expectEqual(@as(usize, 0), context.rxDepth());
    try std.testing.expect((try context.popRxOwned(consumer_token)) == null);
    try context.releaseRxConsumer(consumer_token);
}

test "runtime_context: runtime RX mailbox has one consumer owner" {
    var context = try RuntimeContext.init(std.testing.allocator, 91);
    defer context.deinit();

    const first_token = try context.claimRxConsumer(7001);
    try std.testing.expectError(error.RxMailboxConsumerBusy, context.claimRxConsumer(7001));
    try std.testing.expectError(error.RxMailboxConsumerBusy, context.claimRxConsumer(7002));
    try std.testing.expectError(error.RxMailboxConsumerNotOwner, context.popRxOwned(7002));
    try context.releaseRxConsumer(first_token);
    try std.testing.expectError(error.RxMailboxConsumerNotOwner, context.releaseRxConsumer(first_token));
    const second_token = try context.claimRxConsumer(7002);
    try std.testing.expect(second_token != first_token);
    try context.releaseRxConsumer(second_token);

    const stale_token = try context.claimRxConsumer(7003);
    try context.releaseRxConsumer(stale_token);
    const replacement_token = try context.claimRxConsumer(7003);
    try std.testing.expect(replacement_token != stale_token);
    try std.testing.expectError(error.RxMailboxConsumerNotOwner, context.popRxOwned(stale_token));
    try std.testing.expectError(error.RxMailboxConsumerNotOwner, context.releaseRxConsumer(stale_token));
    try context.releaseRxConsumer(replacement_token);
    context.stopRxProducers();
    try std.testing.expect(!context.submitRx(&.{
        .descriptor = .{ .queue_id = 1, .buffer_id = 2, .offset = 0, .length = 1, .flow_hash = 0, .timestamp_ns = 0 },
        .packet = null,
        .source_queue_id = 1,
        .target_runtime_id = 91,
        .target_generation = context.generation,
    }));
}

test "runtime_context: runtime context advance verifies execution owner for worker zero" {
    var context = try RuntimeContext.init(std.testing.allocator, 0);
    defer context.deinit();

    try std.testing.expectError(error.RuntimeNotReady, context.advance(100));

    const engine = try @import("protocol_engine_factory.zig").create(std.testing.allocator, config.Config{}, &context);
    context.setEngine(engine);

    try std.testing.expectError(error.ExecutionOwnerUnbound, context.advance(100));

    try context.configureExecutionOwner(0, .app_worker);
    try context.advance(100);
}
