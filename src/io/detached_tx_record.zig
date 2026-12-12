//! Detached TX 记录（detached_tx_record）
//! 从 detached_tx_ledger.zig 拆分：DetachedTxLedger 的 pin/claim/terminal
//! 生命周期操作。类型定义与 metadata 校验保留在主文件。
const std = @import("std");
const lease_state = @import("lease_state.zig");
const ledger_mod = @import("detached_tx_ledger.zig");

const LedgerError = ledger_mod.LedgerError;
const DetachedTxKey = ledger_mod.DetachedTxKey;
const PinKind = ledger_mod.PinKind;
const TerminalKind = ledger_mod.TerminalKind;
const SourceBindingKey = ledger_mod.SourceBindingKey;
const DetachedTxWitnessMetadata = ledger_mod.DetachedTxWitnessMetadata;
const State = ledger_mod.State;
const Snapshot = ledger_mod.Snapshot;
const LifecycleStats = ledger_mod.LifecycleStats;
const CompletionClaimHandle = ledger_mod.CompletionClaimHandle;
const DetachedTxPin = ledger_mod.DetachedTxPin;
const TerminalReceipt = ledger_mod.TerminalReceipt;
const DetachedTxHandle = ledger_mod.DetachedTxHandle;
const DetachedTxWitness = ledger_mod.DetachedTxWitness;
const CompletionClaimAuthority = lease_state.CompletionClaimAuthority;
const BindingCapability = ledger_mod.BindingCapability;
const defaultMetadata = ledger_mod.defaultMetadata;
const validMetadata = ledger_mod.validMetadata;

const Record = struct {
    occupied: bool = false,
    key: DetachedTxKey = .{ .slot = 0, .incarnation = 0, .transfer_id = 0 },
    source_witness: DetachedTxWitnessMetadata = undefined,
    /// 仅在目标 QueueOwner 成功 claim adoption 之后置位。它与 source_witness
    /// 分开，因此目标重绑无法对照复制的来源身份进行校验。
    target_binding_capability: ?BindingCapability = null,
    phase: State = .RESERVED,
    abort_path: AbortPath = .none,
    /// 规范 claim 存储。其地址对此记录槽位保持固定；
    /// 仅当槽位未被占用时其 incarnation 才会改变。
    completion_authority: CompletionClaimAuthority = .{},
    terminal_kind: std.atomic.Value(u8) = std.atomic.Value(u8).init(@intFromEnum(TerminalKind.none)),
    terminal_receipt_id: u64 = 0,
    callback_pins: u32 = 0,
    lease_pins: u32 = 0,
    owner_action_pending: bool = false,
    physical_reclaim_in_progress: bool = false,
};

const PinEntry = struct {
    key: DetachedTxKey,
    kind: PinKind,
};

pub const DetachedTxLedger = struct {
    allocator: std.mem.Allocator,
    slots: []Record,
    pin_receipts: std.AutoHashMap(u64, PinEntry),
    mutex: std.atomic.Mutex = .unlocked,
    instance_nonce: u64,
    closed: bool = false,
    next_transfer_id: u64 = 0,
    next_receipt_id: u64 = 0,
    active_count: usize = 0,
    terminal_duplicate_count: std.atomic.Value(u64) = .init(0),
    source_unavailable_count: std.atomic.Value(u64) = .init(0),
    rebind_blocked_count: std.atomic.Value(u64) = .init(0),

    pub const PinType = PinKind;

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !DetachedTxLedger {
        if (capacity == 0) return error.InvalidCapacity;
        const slots = try allocator.alloc(Record, capacity);
        errdefer allocator.free(slots);
        for (slots) |*slot| slot.* = .{};
        const instance_nonce = try nextLedgerInstance();
        return .{
            .allocator = allocator,
            .slots = slots,
            .pin_receipts = std.AutoHashMap(u64, PinEntry).init(allocator),
            .instance_nonce = instance_nonce,
        };
    }

    pub fn deinit(self: *DetachedTxLedger) LedgerError!void {
        self.lock();
        defer self.unlock();
        if (self.closed) return;
        if (self.active_count != 0) return error.ActiveRecords;
        self.pin_receipts.deinit();
        self.allocator.free(self.slots);
        self.slots = &.{};
        self.closed = true;
    }

    /// 为不可变来源凭证预留一个固定槽位。
    pub fn reserve(self: *DetachedTxLedger, source_witness: DetachedTxWitnessMetadata) LedgerError!DetachedTxHandle {
        if (!validMetadata(source_witness)) return error.InvalidMetadata;
        self.lock();
        defer self.unlock();
        if (self.closed) return error.ClosedLedger;
        if (source_witness.physical_owner_core != std.math.maxInt(u16)) {
            for (self.slots) |*slot| {
                if (slot.occupied and
                    slot.source_witness.packet_buf_reclaim_ticket == source_witness.packet_buf_reclaim_ticket and
                    slot.source_witness.buffer_generation == source_witness.buffer_generation and
                    slot.source_witness.lease_id == source_witness.lease_id and
                    slot.source_witness.physical_owner_core == source_witness.physical_owner_core)
                    return error.DuplicateWitness;
            }
        }

        var saw_identity_exhaustion = false;
        var saw_incarnation_mismatch = false;
        for (self.slots, 0..) |*slot, index| {
            // occupied 包含等待 owner 动作或 pin 的终态记录。
            // 残留的 pin 永远不能让槽位变为可复用。若记录被观察到处于
            // 不一致的半终结状态，owner 动作检查是额外的 fail-closed 屏障。
            if (slot.occupied or slot.callback_pins != 0 or slot.lease_pins != 0 or
                slot.owner_action_pending) continue;
            const incarnation = checkedNext(slot.key.incarnation) catch {
                saw_identity_exhaustion = true;
                continue;
            };
            const transfer_id = checkedNext(self.next_transfer_id) catch return error.IdentityExhausted;

            // 被复用的固定槽位必须获得新的 completion incarnation。
            // 否则旧的规范 claim 句柄在槽位复用后仍会保持有效。以元数据
            // 值为准；当它发生碰撞时，不要静默派生新的 authority 值。
            if (slot.key.incarnation != 0 and
                slot.completion_authority.handle().incarnationId() == source_witness.completion_incarnation)
            {
                saw_incarnation_mismatch = true;
                continue;
            }
            slot.completion_authority.resetTo(source_witness.completion_incarnation) catch
                return error.CompletionIncarnationMismatch;

            self.next_transfer_id = transfer_id;
            slot.key = .{ .slot = @intCast(index), .incarnation = incarnation, .transfer_id = transfer_id };
            slot.source_witness = source_witness;
            slot.target_binding_capability = null;
            slot.occupied = true;
            slot.phase = .RESERVED;
            slot.abort_path = .none;
            slot.terminal_kind.store(@intFromEnum(TerminalKind.none), .release);
            slot.callback_pins = 0;
            slot.lease_pins = 0;
            slot.owner_action_pending = false;
            slot.physical_reclaim_in_progress = false;
            slot.terminal_receipt_id = 0;
            self.active_count += 1;
            return .{ .ledger = self, .instance_nonce = self.instance_nonce, .key = slot.key };
        }
        if (saw_identity_exhaustion) return error.IdentityExhausted;
        if (saw_incarnation_mismatch) return error.CompletionIncarnationMismatch;
        return error.CapacityFull;
    }

    /// 预留一条记录，并将已绑定的来源 authority 移入其固定槽位。
    /// 来源 authority 在此返回之前即被失效；仅凭 incarnation 值
    /// 相匹配绝不会产生第二个 completion CAS。
    pub fn reserveWithCompletionAuthority(
        self: *DetachedTxLedger,
        source_witness: DetachedTxWitnessMetadata,
        source_authority: lease_state.CompletionClaimHandle,
    ) LedgerError!DetachedTxHandle {
        if (source_authority.incarnationId() != source_witness.completion_incarnation)
            return error.CompletionIncarnationMismatch;
        const handle = try self.reserve(source_witness);
        self.lock();
        defer self.unlock();
        const record = self.recordLockedFor(handle.key, handle.instance_nonce) catch |err| {
            return err;
        };
        source_authority.authority.transferTo(&record.completion_authority, source_witness.completion_incarnation) catch |err| {
            self.finalizeLocked(record);
            return switch (err) {
                error.StaleGeneration => error.CompletionIncarnationMismatch,
                error.DuplicateCompletion => error.TerminalAlreadyClaimed,
                error.TokenAlreadyBound => error.CompletionIncarnationMismatch,
                else => error.CompletionIncarnationMismatch,
            };
        };
        return handle;
    }

    /// 预留并接管支撑某来源 token 的 claim。token 指针仅在此 QueueOwner
    /// 调用期间使用；记录和返回的句柄都不保留任何 token、
    /// 来源 lane 或回调。
    pub fn reserveWithCompletionToken(
        self: *DetachedTxLedger,
        source_witness: DetachedTxWitnessMetadata,
        source_token: *lease_state.CompletionToken,
    ) LedgerError!DetachedTxHandle {
        const incarnation = source_token.incarnationId();
        if (incarnation == 0 or incarnation != source_witness.completion_incarnation)
            return error.CompletionIncarnationMismatch;
        const handle = try self.reserve(source_witness);
        self.lock();
        defer self.unlock();
        const record = self.recordLockedFor(handle.key, handle.instance_nonce) catch |err| {
            return err;
        };
        source_token.transferClaimTo(&record.completion_authority, incarnation) catch |err| {
            self.finalizeLocked(record);
            return switch (err) {
                error.DuplicateCompletion => error.TerminalAlreadyClaimed,
                error.StaleGeneration, error.UnboundToken, error.TokenAlreadyBound => error.CompletionIncarnationMismatch,
                else => error.CompletionIncarnationMismatch,
            };
        };
        return handle;
    }

    pub fn create(self: *DetachedTxLedger) LedgerError!DetachedTxHandle {
        return self.reserve(defaultMetadata());
    }

    pub fn createWithMetadata(self: *DetachedTxLedger, metadata: DetachedTxWitnessMetadata) LedgerError!DetachedTxHandle {
        return self.reserve(metadata);
    }

    pub fn witness(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!DetachedTxWitness {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        _ = try self.recordLockedFor(handle.key, handle.instance_nonce);
        return .{ .ledger = self, .instance_nonce = self.instance_nonce, .key = handle.key };
    }

    /// 创建指向规范 claim 的、与来源无关的值 capability。
    /// 该 capability 携带 registry 键而非固定槽位指针；
    /// 每次操作都在持有 registry 锁时重新校验记录。
    pub fn claimHandle(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!CompletionClaimHandle {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        return .{
            .ledger = self,
            .instance_nonce = self.instance_nonce,
            .key = record.key,
            .incarnation = record.completion_authority.claim.incarnationId(),
        };
    }

    pub fn snapshot(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!Snapshot {
        if (handle.ledger != self) return error.ForeignLedger;
        return self.snapshotKey(handle.key, handle.instance_nonce);
    }

    pub fn findByPacketWitness(
        self: *DetachedTxLedger,
        packet_ticket: u64,
        buffer_generation: u32,
        lease_id: u64,
    ) LedgerError!?DetachedTxHandle {
        return self.findByPacketWitnessInternal(packet_ticket, buffer_generation, lease_id, null);
    }

    /// 仅为收到回调的物理 QueueOwner 解析 packet 凭证。未捕获
    /// owner 的兼容凭证在此不被接受，因为复用的数字队列槽位
    /// 不得将其选中。
    pub fn findByPacketWitnessForPhysicalOwner(
        self: *DetachedTxLedger,
        packet_ticket: u64,
        buffer_generation: u32,
        lease_id: u64,
        physical_owner_core: u16,
    ) LedgerError!?DetachedTxHandle {
        return self.findByPacketWitnessInternal(
            packet_ticket,
            buffer_generation,
            lease_id,
            physical_owner_core,
        );
    }

    fn findByPacketWitnessInternal(
        self: *DetachedTxLedger,
        packet_ticket: u64,
        buffer_generation: u32,
        lease_id: u64,
        physical_owner_core: ?u16,
    ) LedgerError!?DetachedTxHandle {
        if (packet_ticket == 0 or buffer_generation == 0 or lease_id == 0) return null;
        self.lock();
        defer self.unlock();
        if (self.closed) return error.ClosedLedger;
        var found: ?DetachedTxHandle = null;
        for (self.slots) |*record| {
            if (!record.occupied or
                record.source_witness.packet_buf_reclaim_ticket != packet_ticket or
                record.source_witness.buffer_generation != buffer_generation or
                record.source_witness.lease_id != lease_id)
                continue;
            if (physical_owner_core) |owner_core| {
                if (record.source_witness.physical_owner_core != owner_core) continue;
            }
            if (found != null) return error.AmbiguousWitness;
            found = .{
                .ledger = self,
                .instance_nonce = self.instance_nonce,
                .key = record.key,
            };
        }
        return found;
    }

    /// 为物理 QueueOwner 回退 claim 终态动作。返回的收据保持
    /// pending，直到物理 owner 确认了实际的 PacketBuf 回收。
    /// 此方法绝不触及租约槽位或 PacketBuf。
    pub fn claimPhysicalFallback(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!TerminalReceipt {
        var fallback_witness = try self.witness(handle);
        const fallback_snapshot = try fallback_witness.snapshot();
        if (fallback_snapshot.owner_action_pending and fallback_snapshot.terminal_kind != .none)
            return self.pendingTerminalReceipt(handle);
        return switch (fallback_snapshot.phase) {
            .RESERVED, .DETACHING => blk: {
                try fallback_witness.abortReserved();
                break :blk self.claimTerminal(handle, .abort, null);
            },
            .PENDING => blk: {
                try fallback_witness.rollback();
                break :blk self.claimTerminal(handle, .rollback, null);
            },
            .ADOPTING => blk: {
                try self.abortAdoption(handle);
                break :blk self.claimTerminal(handle, .abort, null);
            },
            .ADOPTED, .IN_FLIGHT => blk: {
                try fallback_witness.abort();
                break :blk self.claimTerminal(handle, .abort, null);
            },
            .ABORTING => blk: {
                // ABORTING 保留由发起该转换的 owner 所选择的路径。
                // 先尝试 rollback，再尝试 adopted/reserved abort；
                // 两次尝试在不匹配时都不会改动记录。
                break :blk self.claimTerminal(handle, .rollback, null) catch |rollback_err| switch (rollback_err) {
                    error.InvalidTransition => self.claimTerminal(handle, .abort, null),
                    else => rollback_err,
                };
            },
            .COMPLETING, .DONE, .ABORTED, .ORPHANED => error.InvalidTransition,
        };
    }

    /// 复制当前被占用的句柄，用于恢复/重绑检查。返回的切片
    /// 不拥有任何账本状态；调用方在执行终态动作之前必须重新校验
    /// 每个句柄，因为快照收集之后记录仍可能结束。
    pub fn collectActiveHandles(self: *DetachedTxLedger, output: []DetachedTxHandle) usize {
        self.lock();
        defer self.unlock();
        var copied: usize = 0;
        for (self.slots) |*record| {
            if (copied == output.len) break;
            if (!record.occupied) continue;
            output[copied] = .{
                .ledger = self,
                .instance_nonce = self.instance_nonce,
                .key = record.key,
            };
            copied += 1;
        }
        return copied;
    }

    pub fn activeForBinding(self: *DetachedTxLedger, source_binding: SourceBindingKey) usize {
        self.lock();
        defer self.unlock();
        var count: usize = 0;
        for (self.slots) |*record| {
            if (record.occupied and record.source_witness.source_binding.eql(source_binding)) count += 1;
        }
        return count;
    }

    pub fn activeForBindingHandle(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!usize {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        const source_binding = record.source_witness.source_binding;
        var count: usize = 0;
        for (self.slots) |*candidate| {
            if (candidate.occupied and candidate.source_witness.source_binding.eql(source_binding)) count += 1;
        }
        return count;
    }

    pub fn activeCount(self: *DetachedTxLedger) usize {
        self.lock();
        defer self.unlock();
        return self.active_count;
    }

    /// 快照生命周期状态，且不暴露固定槽位记录或任何携带指针的
    /// completion authority。即使获胜记录已被回收，事件计数器
    /// 仍可用于诊断竞争。
    pub fn lifecycleStats(self: *DetachedTxLedger) LifecycleStats {
        self.lock();
        defer self.unlock();
        var stats = LifecycleStats{
            .terminal_duplicate = self.terminal_duplicate_count.load(.acquire),
            .source_unavailable = self.source_unavailable_count.load(.acquire),
            .rebind_blocked = self.rebind_blocked_count.load(.acquire),
        };
        for (self.slots) |*record| {
            if (!record.occupied) continue;
            switch (record.phase) {
                .PENDING => stats.pending += 1,
                .ADOPTED => stats.adopted += 1,
                .IN_FLIGHT => stats.in_flight += 1,
                .DONE => stats.done += 1,
                .ABORTED, .ORPHANED => stats.aborted += 1,
                .RESERVED, .DETACHING, .ADOPTING, .COMPLETING, .ABORTING => {},
            }
        }
        return stats;
    }

    /// 在选择物理回退之前记录一次来源解析未命中。这是有意
    /// 显式的，以免仅因存在 detached 记录就把成功的 rollback
    /// 误报为失败。
    pub fn noteSourceUnavailable(self: *DetachedTxLedger) void {
        _ = self.source_unavailable_count.fetchAdd(1, .monotonic);
    }

    /// 记录一次因存在活跃 detached 状态而被拒绝的重绑尝试。
    pub fn noteRebindBlocked(self: *DetachedTxLedger) void {
        _ = self.rebind_blocked_count.fetchAdd(1, .monotonic);
    }

    fn noteTerminalDuplicate(self: *DetachedTxLedger) void {
        _ = self.terminal_duplicate_count.fetchAdd(1, .monotonic);
    }

    pub fn claimDetachedHandle(self: *DetachedTxLedger, handle: CompletionClaimHandle, lease_id: u64) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (record.completion_authority.claim.incarnationId() != handle.incarnation)
            return error.CompletionIncarnationMismatch;
        if (record.terminal_kind.load(.acquire) != @intFromEnum(TerminalKind.none)) {
            self.noteTerminalDuplicate();
            if (@as(TerminalKind, @enumFromInt(record.terminal_kind.load(.acquire))) == .completion)
                return record.completion_authority.handle().claim(lease_id) catch |err| switch (err) {
                    error.DuplicateCompletion => error.DuplicateCompletion,
                    error.InvalidLeaseId => error.InvalidLeaseId,
                    else => error.CompletionIncarnationMismatch,
                };
            return error.TerminalAlreadyClaimed;
        }
        // 只有 claimTerminal 可以消费规范 claim。detached claim
        // 投影不得在 registry 安装收据之前赢得 completion CAS；
        // 否则后续的终态 claim 会看到 DuplicateCompletion，使 COMPLETING
        // 只能靠带外修复来恢复。
        return error.InvalidTransition;
    }

    pub fn wasCompletedDetachedHandle(self: *DetachedTxLedger, handle: CompletionClaimHandle, lease_id: u64) LedgerError!bool {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (record.completion_authority.claim.incarnationId() != handle.incarnation)
            return error.CompletionIncarnationMismatch;
        return record.completion_authority.handle().wasCompleted(lease_id) catch |err| switch (err) {
            error.InvalidLeaseId => error.InvalidLeaseId,
            error.StaleGeneration => error.CompletionIncarnationMismatch,
            else => error.CompletionIncarnationMismatch,
        };
    }

    /// 仅发布已显式进入 DETACHING 的记录。
    pub fn publishDetach(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        try self.transitionHandle(handle, .DETACHING, .PENDING);
    }

    pub fn claimAdopt(self: *DetachedTxLedger, handle: DetachedTxHandle, target: BindingCapability) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (!validBindingCapability(target)) return error.BindingMismatch;
        if (record.source_witness.physical_owner_core != std.math.maxInt(u16)) {
            if (target.queue.slot != record.source_witness.physical_owner_core)
                return error.BindingMismatch;
        } else if (!target.queue.same(record.source_witness.physical_queue)) {
            return error.BindingMismatch;
        }
        if (record.phase != .PENDING) return error.InvalidTransition;
        record.target_binding_capability = target;
        record.phase = .ADOPTING;
    }

    pub fn publishAdoption(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        try self.transitionHandle(handle, .ADOPTING, .ADOPTED);
    }

    pub fn returnToPending(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (record.phase != .ADOPTING) return error.InvalidTransition;
        record.target_binding_capability = null;
        record.phase = .PENDING;
    }

    pub fn abortAdoption(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (record.phase != .ADOPTING) return error.InvalidTransition;
        record.phase = .ABORTING;
        record.abort_path = .adopted;
    }

    pub fn beginSubmit(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        try self.transitionHandle(handle, .ADOPTED, .IN_FLIGHT);
    }

    pub fn requeueUnsent(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        try self.transitionHandle(handle, .IN_FLIGHT, .ADOPTED);
    }

    pub fn pin(self: *DetachedTxLedger, handle: DetachedTxHandle, kind: PinKind) LedgerError!DetachedTxPin {
        if (handle.ledger != self) return error.ForeignLedger;
        return self.pinHandle(handle, kind);
    }

    pub fn unpin(self: *DetachedTxLedger, receipt: DetachedTxPin) LedgerError!void {
        if (receipt.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(receipt.key, receipt.instance_nonce);
        const entry = self.pin_receipts.get(receipt.token) orelse return error.InvalidPin;
        if (!entry.key.eql(receipt.key) or entry.kind != receipt.kind) return error.WrongReceipt;
        _ = self.pin_receipts.remove(receipt.token);
        switch (receipt.kind) {
            .callback => {
                if (record.callback_pins == 0) return error.PinUnderflow;
                record.callback_pins -= 1;
            },
            .lease => {
                if (record.lease_pins == 0) return error.PinUnderflow;
                record.lease_pins -= 1;
            },
        }
    }

    /// 当某 sidecar owner 完成时释放一个生产侧持有的 pin。
    /// token 有意保留在 registry 内部，使被复制的信封和命令
    /// 不会意外复制出 unpin capability。
    pub fn unpinOne(self: *DetachedTxLedger, handle: DetachedTxHandle, kind: PinKind) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        var iterator = self.pin_receipts.iterator();
        while (iterator.next()) |entry| {
            if (!entry.value_ptr.key.eql(record.key) or entry.value_ptr.kind != kind) continue;
            const token = entry.key_ptr.*;
            _ = self.pin_receipts.remove(token);
            switch (kind) {
                .callback => {
                    if (record.callback_pins == 0) return error.PinUnderflow;
                    record.callback_pins -= 1;
                },
                .lease => {
                    if (record.lease_pins == 0) return error.PinUnderflow;
                    record.lease_pins -= 1;
                },
            }
            return;
        }
        return error.InvalidPin;
    }

    pub fn abortReserved(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        try self.abortReservedKey(handle.key, handle.instance_nonce);
    }

    pub fn claimTerminal(self: *DetachedTxLedger, handle: DetachedTxHandle, kind: TerminalKind, lease_id: ?u64) LedgerError!TerminalReceipt {
        if (handle.ledger != self) return error.ForeignLedger;
        return self.claimTerminalKey(handle.key, handle.instance_nonce, kind, lease_id);
    }

    /// 为获胜的终态收据预留唯一一次物理回收尝试。false 表示
    /// 另一个 owner 已提交回收；调用方不得再次触及 PacketBuf。
    pub fn beginPhysicalReclaim(self: *DetachedTxLedger, receipt: TerminalReceipt) LedgerError!bool {
        if (receipt.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.receiptRecordLocked(receipt);
        if (!record.owner_action_pending) return error.InvalidTransition;
        if (record.physical_reclaim_in_progress) return false;
        record.physical_reclaim_in_progress = true;
        return true;
    }

    /// 将失败的物理回收尝试退回 owner-action pending 状态。
    /// 终态收据对后续重试仍然有效。
    pub fn resetPhysicalReclaim(self: *DetachedTxLedger, receipt: TerminalReceipt) LedgerError!void {
        if (receipt.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.receiptRecordLocked(receipt);
        if (!record.physical_reclaim_in_progress) return error.InvalidTransition;
        record.physical_reclaim_in_progress = false;
    }

    /// 在生产方/回调丢失本地副本后重建已持久化的获胜收据。
    /// 固定记录在槽位终结之前一直保留该 token。
    pub fn terminalReceipt(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!TerminalReceipt {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        const kind: TerminalKind = @enumFromInt(record.terminal_kind.load(.acquire));
        if (kind == .none or record.terminal_receipt_id == 0)
            return error.InvalidTransition;
        return .{
            .ledger = self,
            .key = record.key,
            .instance_nonce = self.instance_nonce,
            .kind = kind,
            .token = record.terminal_receipt_id,
            .lease_id = if (kind == .completion) record.source_witness.lease_id else 0,
        };
    }

    pub fn pendingTerminalReceipt(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!TerminalReceipt {
        const receipt = try self.terminalReceipt(handle);
        const state_snapshot = try self.snapshot(handle);
        if (!state_snapshot.owner_action_pending) return error.InvalidTransition;
        return receipt;
    }

    pub fn ownerActionDone(self: *DetachedTxLedger, receipt: TerminalReceipt) LedgerError!void {
        if (receipt.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.receiptRecordLocked(receipt);
        if (!record.owner_action_pending or !record.physical_reclaim_in_progress)
            return error.InvalidTransition;
        record.owner_action_pending = false;
        record.physical_reclaim_in_progress = false;
    }

    pub fn finishTerminal(self: *DetachedTxLedger, receipt: TerminalReceipt) LedgerError!void {
        if (receipt.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.receiptRecordLocked(receipt);
        if (record.owner_action_pending) return error.OwnerActionPending;
        if (record.callback_pins != 0 or record.lease_pins != 0) return error.TerminalNotReady;
        self.finalizeLocked(record);
    }

    fn snapshotKey(self: *DetachedTxLedger, key: DetachedTxKey, instance_nonce: u64) LedgerError!Snapshot {
        self.lock();
        defer self.unlock();
        return snapshotLocked(try self.recordLockedFor(key, instance_nonce));
    }

    pub fn transitionHandle(self: *DetachedTxLedger, handle: DetachedTxHandle, expected: State, next: State) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        try self.transition(handle.key, handle.instance_nonce, expected, next);
    }

    fn transition(self: *DetachedTxLedger, key: DetachedTxKey, instance_nonce: u64, expected: State, next: State) LedgerError!void {
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(key, instance_nonce);
        if (record.phase != expected) return error.InvalidTransition;
        record.phase = next;
    }

    fn abortReservedKey(self: *DetachedTxLedger, key: DetachedTxKey, instance_nonce: u64) LedgerError!void {
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(key, instance_nonce);
        if (record.phase != .RESERVED and record.phase != .DETACHING) return error.InvalidTransition;
        record.phase = .ABORTING;
        record.abort_path = .reserved;
    }

    pub fn rollbackHandle(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (record.phase != .PENDING) return error.InvalidTransition;
        record.phase = .ABORTING;
        record.abort_path = .rollback;
    }

    pub fn abortHandle(self: *DetachedTxLedger, handle: DetachedTxHandle) LedgerError!void {
        if (handle.ledger != self) return error.ForeignLedger;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        if (record.phase != .ADOPTED and record.phase != .IN_FLIGHT) return error.InvalidTransition;
        record.phase = .ABORTING;
        record.abort_path = .adopted;
    }

    fn nextReceiptLocked(self: *DetachedTxLedger) LedgerError!u64 {
        const token = try checkedNext(self.next_receipt_id);
        self.next_receipt_id = token;
        return token;
    }

    fn claimCanonicalLocked(record: *Record, lease_id: u64) LedgerError!void {
        record.completion_authority.handle().claim(lease_id) catch |err| return switch (err) {
            error.InvalidLeaseId => error.InvalidLeaseId,
            error.DuplicateCompletion => error.TerminalAlreadyClaimed,
            error.StaleGeneration => error.CompletionIncarnationMismatch,
            else => error.CompletionIncarnationMismatch,
        };
    }

    fn claimTerminalKey(
        self: *DetachedTxLedger,
        key: DetachedTxKey,
        instance_nonce: u64,
        kind: TerminalKind,
        lease_id: ?u64,
    ) LedgerError!TerminalReceipt {
        if (kind == .none) return error.InvalidTerminalKind;
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(key, instance_nonce);
        if (@as(TerminalKind, @enumFromInt(record.terminal_kind.load(.acquire))) != .none) {
            self.noteTerminalDuplicate();
            return error.TerminalAlreadyClaimed;
        }

        var completed_lease_id: u64 = 0;
        const next_state: State = switch (kind) {
            .completion => blk: {
                completed_lease_id = lease_id orelse record.source_witness.lease_id;
                if (completed_lease_id == 0 or completed_lease_id != record.source_witness.lease_id)
                    return error.InvalidLeaseId;
                if (record.phase != .COMPLETING) return error.InvalidTransition;
                break :blk .DONE;
            },
            .abort => if (record.phase == .ABORTING and
                (record.abort_path == .reserved or record.abort_path == .adopted)) .ABORTED else return error.InvalidTransition,
            .rollback => if (record.phase == .ABORTING and record.abort_path == .rollback) .ORPHANED else return error.InvalidTransition,
            .none => return error.InvalidTerminalKind,
        };

        // 在消费规范 completion claim 之前先预留收据。
        // 收据耗尽必须让 COMPLETING 仍可恢复。
        const receipt_id = try self.nextReceiptLocked();
        if (kind == .completion) try claimCanonicalLocked(record, completed_lease_id);
        if (record.terminal_kind.cmpxchgStrong(
            @intFromEnum(TerminalKind.none),
            @intFromEnum(kind),
            .acq_rel,
            .acquire,
        ) != null) return error.TerminalAlreadyClaimed;
        record.terminal_receipt_id = receipt_id;
        record.phase = next_state;
        record.owner_action_pending = true;
        return .{
            .ledger = self,
            .key = record.key,
            .instance_nonce = self.instance_nonce,
            .kind = kind,
            .token = receipt_id,
            .lease_id = completed_lease_id,
        };
    }

    fn receiptRecordLocked(self: *DetachedTxLedger, receipt: TerminalReceipt) LedgerError!*Record {
        if (receipt.instance_nonce != self.instance_nonce) return error.StaleHandle;
        const record = try self.recordLockedFor(receipt.key, receipt.instance_nonce);
        const terminal_kind: TerminalKind = @enumFromInt(record.terminal_kind.load(.acquire));
        if (record.terminal_receipt_id != receipt.token or terminal_kind != receipt.kind)
            return error.WrongReceipt;
        if (receipt.kind == .completion and receipt.lease_id != record.source_witness.lease_id)
            return error.InvalidLeaseId;
        return record;
    }

    fn pinHandle(self: *DetachedTxLedger, handle: DetachedTxHandle, kind: PinKind) LedgerError!DetachedTxPin {
        self.lock();
        defer self.unlock();
        const record = try self.recordLockedFor(handle.key, handle.instance_nonce);
        // 终态判定不释放记录。在 owner 动作以及 callback/lease 静默
        // 仍处于 pending 时，仍可获取 pin。
        if (!record.occupied) return error.InvalidTransition;
        const token = try self.nextReceiptLocked();
        self.pin_receipts.put(token, .{ .key = record.key, .kind = kind }) catch return error.OutOfMemory;
        switch (kind) {
            .callback => {
                if (record.callback_pins == std.math.maxInt(u32)) {
                    _ = self.pin_receipts.remove(token);
                    return error.PinOverflow;
                }
                record.callback_pins += 1;
            },
            .lease => {
                if (record.lease_pins == std.math.maxInt(u32)) {
                    _ = self.pin_receipts.remove(token);
                    return error.PinOverflow;
                }
                record.lease_pins += 1;
            },
        }
        return .{
            .ledger = self,
            .key = record.key,
            .instance_nonce = self.instance_nonce,
            .kind = kind,
            .token = token,
        };
    }

    fn recordLockedFor(self: *DetachedTxLedger, key: DetachedTxKey, instance_nonce: u64) LedgerError!*Record {
        if (self.closed or instance_nonce != self.instance_nonce) return error.StaleHandle;
        if (key.slot >= self.slots.len) return error.StaleHandle;
        const record = &self.slots[key.slot];
        if (!record.occupied or !record.key.eql(key)) return error.StaleHandle;
        return record;
    }

    fn finalizeLocked(self: *DetachedTxLedger, record: *Record) void {
        // 调用方已检查终态 claim、owner 动作与 pin。
        record.occupied = false;
        self.active_count -= 1;
    }

    fn lock(self: *DetachedTxLedger) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn unlock(self: *DetachedTxLedger) void {
        self.mutex.unlock();
    }
};

// ── ledger-internal helpers（从 detached_tx_ledger.zig 随迁）──

var ledger_instance_sequence = std.atomic.Value(u64).init(1);

fn nextLedgerInstance() LedgerError!u64 {
    const value = ledger_instance_sequence.fetchAdd(1, .monotonic);
    if (value == 0 or value == std.math.maxInt(u64)) return error.IdentityExhausted;
    return value;
}

fn checkedNext(value: u64) LedgerError!u64 {
    if (value == std.math.maxInt(u64)) return error.IdentityExhausted;
    return value + 1;
}

fn snapshotLocked(record: *const Record) Snapshot {
    const source_witness = record.source_witness;
    const phase = record.phase;
    return .{
        .key = record.key,
        .metadata = source_witness,
        .source_witness = source_witness,
        .state = phase,
        .phase = phase,
        .terminal_kind = @enumFromInt(record.terminal_kind.load(.acquire)),
        .target_binding_capability = record.target_binding_capability,
        .completion_incarnation = record.completion_authority.claim.incarnationId(),
        .completed_lease_id = record.completion_authority.claim.completedLeaseId(),
        .callback_pins = record.callback_pins,
        .lease_pins = record.lease_pins,
        .owner_action_pending = record.owner_action_pending,
        .terminal_receipt_id = record.terminal_receipt_id,
        .physical_reclaim_in_progress = record.physical_reclaim_in_progress,
        .occupied = record.occupied,
        .active_for_binding = activeForBindingLocked(record),
    };
}

fn activeForBindingLocked(record: *const Record) bool {
    return record.occupied;
}

const AbortPath = enum { none, reserved, rollback, adopted };

fn validBindingCapability(capability: BindingCapability) bool {
    return capability.runtime.generation != 0 and
        capability.queue.domain == .physical_queue and
        capability.queue.generation != 0 and
        capability.binding_epoch != 0 and
        capability.token != 0;
}

fn isActive(state: State) bool {
    return switch (state) {
        .RESERVED, .DETACHING, .PENDING, .ADOPTING, .ADOPTED, .IN_FLIGHT, .COMPLETING, .ABORTING => true,
        .DONE, .ABORTED, .ORPHANED => false,
    };
}
