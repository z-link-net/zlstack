//! LENT TX 异步完成通道（SHM Ring Dataplane V2 方案 Stage 1）。
//!
//! 取代 send_lent_batch 热路径上逐批 `waitProtocolCommand` 同步往返:
//! - IO drain 线程把一批 LENT 描述符按目标 AppShard 分组装入静态 slot,
//!   投递协议命令后**立即返回**,不等待协议执行结果;
//! - AppShard worker 执行完毕后把命令指针发布到该 App 的 done 队列
//!   (MPSC:多个 protocol shard 的生产者,单 drain 线程消费者);
//! - drain 线程在下一轮先收割 done 队列,对完成的 slot 执行与同步路径
//!   完全相同的 finalize(错误分类、retry FIFO 回填、chunk 归还/状态迁移)。
//!
//! 顺序保证:同一 TCP 连接归属唯一 protocol shard;每个 shard 至多一个
//! 在途批次(in-flight gate),未获 gate 的组整组退回调用方进 retry FIFO,
//! 因此连接内字节序与同步路径等价;跨连接重排语义沿用 dispatch 既有声明。
//! 数据面纪律:不使用 std.Io.Future;done 队列容量 ≥ slot 总数,
//! 每条已投递命令在 slot 复用前必被收割,结构性不可能溢出。

const std = @import("std");
const app_protocol_types = @import("app_protocol_types.zig");
const app_context = @import("app_context.zig");
const mpsc_queue = @import("../core/mpsc_queue.zig");
const ShmDescriptor = @import("zlstack_abi").ipc.ShmDescriptor;

pub const LENT_ASYNC_BATCH_CAPACITY: usize = 32;
pub const LENT_ASYNC_SLOTS: usize = 16;
pub const LENT_ASYNC_DONE_CAPACITY: usize = 2 * LENT_ASYNC_SLOTS;
/// gate 表上限:AppRuntime protocol shard 数上界(与 MAX_SHM_SHARDS 同值)。
pub const LENT_ASYNC_MAX_GATES: usize = 16;

const ProtocolCommand = app_protocol_types.ProtocolCommand;
const SendLentBatchItem = app_protocol_types.SendLentBatchItem;
const SendBatchItem = app_protocol_types.SendBatchItem;
pub const LentDoneQueue = app_protocol_types.LentDoneQueue;

/// 一个在途批次的全部状态:命令 + 描述符/条目副本 + 生命周期引用。
/// done 队列里流转的是 `*ProtocolCommand`,收割方经 @fieldParentPtr
/// 反查回 slot(命令存储嵌在 slot 内)。
pub const LentAsyncSlot = struct {
    command: ProtocolCommand = .{ .kind = .send_lent_batch, .handle = 0, .data = &.{} },
    entries: [LENT_ASYNC_BATCH_CAPACITY]ShmDescriptor = undefined,
    items: [LENT_ASYNC_BATCH_CAPACITY]SendLentBatchItem = undefined,
    count: usize = 0,
    /// 本批来源:retry FIFO(retry_prefix=true,回填仍走队首)或新 ring 数据。
    retry_prefix: bool = false,
    /// ingress 引用(与 retainLentAppContext 配对),收割 finalize 后释放。
    ingress: ?*app_context.AppContext = null,
    gate_index: usize = 0,
    in_use: bool = false,
    /// 最近一次提交的单调时间戳；drain 线程独占写，供 P0 在途年龄观测。
    submitted_ts_ns: u64 = 0,
};

/// 拷贝 TX(send_batch)的在途批次槽位。entries 直接保存 ShmDescriptor
/// (finalize 仅使用 entry.desc),buffer 释放在收割 finalize 中执行,与
/// 同步路径一致。与 LentAsyncSlot 共享同一 done 队列与 gate 表:
/// 每个 protocol shard 同时至多一个在途异步批次(lend 或 copy),
/// 因此混合模式切换下的连接内字节序与同步路径等价。
pub const TxBatchSlot = struct {
    command: ProtocolCommand = .{ .kind = .send_batch, .handle = 0, .data = &.{} },
    entries: [LENT_ASYNC_BATCH_CAPACITY]ShmDescriptor = undefined,
    items: [LENT_ASYNC_BATCH_CAPACITY]SendBatchItem = undefined,
    count: usize = 0,
    retry_prefix: bool = false,
    ingress: ?*app_context.AppContext = null,
    gate_index: usize = 0,
    in_use: bool = false,
    /// 最近一次提交的单调时间戳；drain 线程独占写，供 P0 在途年龄观测。
    submitted_ts_ns: u64 = 0,
};

pub const LentAsyncCounters = struct {
    submitted_batches: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    submitted_items: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    reaped_batches: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    gate_backpressure: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    slot_backpressure: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
};

/// 每 App 一份:静态 slot 池 + done 队列 + per-shard in-flight gate。
/// 池与 gate 仅由该 App 的固定 drain IO 线程(drain_shard 独占)操作;
/// done 队列生产者是多 protocol shard worker(MPSC push 内部加锁)。
pub const LentAsyncState = struct {
    done: ?LentDoneQueue = null,
    slots: [LENT_ASYNC_SLOTS]LentAsyncSlot = [_]LentAsyncSlot{.{}} ** LENT_ASYNC_SLOTS,
    free: [LENT_ASYNC_SLOTS]*LentAsyncSlot = undefined,
    free_top: usize = 0,
    txb_slots: [LENT_ASYNC_SLOTS]TxBatchSlot = [_]TxBatchSlot{.{}} ** LENT_ASYNC_SLOTS,
    txb_free: [LENT_ASYNC_SLOTS]*TxBatchSlot = undefined,
    txb_free_top: usize = 0,
    /// gate 以不透明指针占位(仅用作“该 shard 有在途异步批次”标记,
    /// 收割只依赖 slot.gate_index,不解引用此指针)。
    gates: [LENT_ASYNC_MAX_GATES]?*anyopaque = [_]?*anyopaque{null} ** LENT_ASYNC_MAX_GATES,
    /// 已投递未收割的 slot 数(drain 线程视角,单线程读写)。
    pending: usize = 0,
    /// 供跨线程诊断读取的待收割槽位数镜像；仅在 submit/reap 转换时更新。
    pending_visible: std.atomic.Value(u64) = .init(0),
    /// 当前在途批次中最早提交的单调时间戳；0 表示无在途（P0 观测）。
    oldest_pending_ts_ns: std.atomic.Value(u64) = .init(0),
    /// 在途批次携带的应用数据总字节数（P0 TX 在途字节观测）。
    inflight_bytes: std.atomic.Value(u64) = .init(0),
    /// 单消费者收割身份(MpscQueue.pop 只允许一个线程):正常由 drain 线程
    /// 持有;teardown 在 disable lane 后强制接管,再排空 done 队列。
    reap_claim: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// 置位后新批次不再走异步提交(回退同步语义),供 closePool 前收口。
    closing: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    counters: LentAsyncCounters = .{},

    pub fn init(self: *LentAsyncState, allocator: std.mem.Allocator) !void {
        self.done = try LentDoneQueue.init(allocator, LENT_ASYNC_DONE_CAPACITY);
        self.pending = 0;
        self.pending_visible.store(0, .monotonic);
        self.oldest_pending_ts_ns.store(0, .release);
        self.inflight_bytes.store(0, .monotonic);
        self.free_top = 0;
        for (&self.slots) |*slot| {
            slot.in_use = false;
            self.pushFree(slot);
        }
        self.txb_free_top = 0;
        for (&self.txb_slots) |*slot| {
            slot.in_use = false;
            self.pushTxbFree(slot);
        }
    }

    pub fn deinit(self: *LentAsyncState, allocator: std.mem.Allocator) void {
        if (self.done) |*q| q.deinit(allocator);
        self.done = null;
        self.pending_visible.store(0, .monotonic);
        self.oldest_pending_ts_ns.store(0, .release);
        self.inflight_bytes.store(0, .monotonic);
    }

    /// 提交成功后更新跨线程可见的 pending/最老在途时间与在途字节（drain 线程独占）。
    pub fn noteSubmitted(self: *LentAsyncState, now_ns: u64, batch_bytes: u64) void {
        const previous = self.pending_visible.fetchAdd(1, .monotonic);
        if (previous == 0) self.oldest_pending_ts_ns.store(now_ns, .release);
        if (batch_bytes != 0) _ = self.inflight_bytes.fetchAdd(batch_bytes, .monotonic);
    }

    /// 收割后递减 pending/在途字节并按在途槽位刷新最老时间戳（drain 线程独占）。
    pub fn noteReaped(self: *LentAsyncState, batch_bytes: u64) void {
        if (batch_bytes != 0) _ = self.inflight_bytes.fetchSub(batch_bytes, .monotonic);
        const previous = self.pending_visible.fetchSub(1, .monotonic);
        if (previous <= 1) {
            self.pending_visible.store(0, .monotonic);
            self.oldest_pending_ts_ns.store(0, .release);
            return;
        }
        self.refreshOldestPending();
    }

    pub fn refreshOldestPending(self: *LentAsyncState) void {
        var oldest: u64 = 0;
        for (&self.slots) |*slot| {
            if (!slot.in_use) continue;
            const ts = slot.submitted_ts_ns;
            if (ts != 0 and (oldest == 0 or ts < oldest)) oldest = ts;
        }
        for (&self.txb_slots) |*slot| {
            if (!slot.in_use) continue;
            const ts = slot.submitted_ts_ns;
            if (ts != 0 and (oldest == 0 or ts < oldest)) oldest = ts;
        }
        self.oldest_pending_ts_ns.store(oldest, .release);
    }

    pub fn oldestPendingAgeNs(self: *const LentAsyncState, now_ns: u64) u64 {
        const ts = self.oldest_pending_ts_ns.load(.acquire);
        if (ts == 0 or now_ns <= ts) return 0;
        return now_ns - ts;
    }

    fn pushFree(self: *LentAsyncState, slot: *LentAsyncSlot) void {
        if (self.free_top >= LENT_ASYNC_SLOTS) return;
        self.free[self.free_top] = slot;
        self.free_top += 1;
    }

    fn pushTxbFree(self: *LentAsyncState, slot: *TxBatchSlot) void {
        if (self.txb_free_top >= LENT_ASYNC_SLOTS) return;
        self.txb_free[self.txb_free_top] = slot;
        self.txb_free_top += 1;
    }

    /// drain 线程独占调用,无锁。
    pub fn acquireSlot(self: *LentAsyncState) ?*LentAsyncSlot {
        if (self.free_top == 0) {
            _ = self.counters.slot_backpressure.fetchAdd(1, .monotonic);
            return null;
        }
        self.free_top -= 1;
        const slot = self.free[self.free_top];
        slot.in_use = true;
        slot.count = 0;
        slot.retry_prefix = false;
        slot.ingress = null;
        slot.submitted_ts_ns = 0;
        return slot;
    }

    pub fn releaseSlot(self: *LentAsyncState, slot: *LentAsyncSlot) void {
        slot.in_use = false;
        slot.submitted_ts_ns = 0;
        slot.command = .{ .kind = .send_lent_batch, .handle = 0, .data = &.{} };
        self.pushFree(slot);
    }

    pub inline fn gateForShard(shard_index: usize) usize {
        return shard_index % LENT_ASYNC_MAX_GATES;
    }

    pub fn acquireTxbSlot(self: *LentAsyncState) ?*TxBatchSlot {
        if (self.txb_free_top == 0) {
            _ = self.counters.slot_backpressure.fetchAdd(1, .monotonic);
            return null;
        }
        self.txb_free_top -= 1;
        const slot = self.txb_free[self.txb_free_top];
        slot.in_use = true;
        slot.count = 0;
        slot.retry_prefix = false;
        slot.ingress = null;
        slot.submitted_ts_ns = 0;
        return slot;
    }

    pub fn releaseTxbSlot(self: *LentAsyncState, slot: *TxBatchSlot) void {
        slot.in_use = false;
        slot.submitted_ts_ns = 0;
        slot.command = .{ .kind = .send_batch, .handle = 0, .data = &.{} };
        self.pushTxbFree(slot);
    }

    /// 抢占某 protocol shard 的在途窗口;失败表示该 shard 已有在途批次。
    /// 成功后由调用方记录 slot.gate_index(槽类型对 lane 不透明)。
    pub fn tryGateAcquire(self: *LentAsyncState, gate_index: usize, slot: *anyopaque) bool {
        if (gate_index >= LENT_ASYNC_MAX_GATES) return false;
        if (self.gates[gate_index] != null) {
            _ = self.counters.gate_backpressure.fetchAdd(1, .monotonic);
            return false;
        }
        self.gates[gate_index] = slot;
        return true;
    }

    pub fn gateRelease(self: *LentAsyncState, gate_index: usize) void {
        if (gate_index >= LENT_ASYNC_MAX_GATES) return;
        self.gates[gate_index] = null;
    }

    /// 收割者 CAS 认领单消费者身份;失败者本轮不得 pop。认领成功后须配对
    /// releaseReap,否则后续 drain 线程无法收割(teardown 路径不再释放)。
    pub fn tryClaimReap(self: *LentAsyncState) bool {
        return self.reap_claim.cmpxchgStrong(false, true, .acquire, .monotonic) == null;
    }

    pub fn releaseReap(self: *LentAsyncState) void {
        self.reap_claim.store(false, .release);
    }

    /// 收割一条已完成命令对应的 slot:命令指针 → 宿主 slot。
    pub fn slotFromCommand(cmd_opt: ?*ProtocolCommand) ?*LentAsyncSlot {
        const cmd = cmd_opt orelse return null;
        return @fieldParentPtr("command", cmd);
    }

    /// 拷贝 TX 命令 → 宿主 TxBatchSlot。kind 必须先由调用方判定,
    /// 避免把 lend 命令误映射到 copy 槽(反之亦然)。
    pub fn txbSlotFromCommand(cmd: *ProtocolCommand) *TxBatchSlot {
        return @fieldParentPtr("command", cmd);
    }
};

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

const testing = std.testing;

test "lent_async_lane: slot pool acquire/release conserves slots" {
    var state = LentAsyncState{};
    try state.init(testing.allocator);
    defer state.deinit(testing.allocator);

    var acquired: [LENT_ASYNC_SLOTS]*LentAsyncSlot = undefined;
    for (0..LENT_ASYNC_SLOTS) |i| {
        acquired[i] = state.acquireSlot() orelse return error.TestUnexpectedResult;
        try testing.expect(acquired[i].in_use);
    }
    // 池耗尽:返回 null 并计入背压,不返回重复 slot。
    try testing.expect(state.acquireSlot() == null);
    try testing.expectEqual(@as(u64, 1), state.counters.slot_backpressure.load(.monotonic));

    // slot 地址互不相同(静态池成员)。
    for (0..LENT_ASYNC_SLOTS) |i| {
        for (i + 1..LENT_ASYNC_SLOTS) |j| {
            try testing.expect(acquired[i] != acquired[j]);
        }
    }
    for (acquired[0..LENT_ASYNC_SLOTS]) |slot| state.releaseSlot(slot);
    try testing.expect(state.acquireSlot() != null);
}

test "lent_async_lane: gates are per-shard and release restores availability" {
    var state = LentAsyncState{};
    try state.init(testing.allocator);
    defer state.deinit(testing.allocator);

    const slot_a = state.acquireSlot() orelse return error.TestUnexpectedResult;
    const slot_b = state.acquireSlot() orelse return error.TestUnexpectedResult;
    try testing.expect(state.tryGateAcquire(3, slot_a));
    // 同 shard 第二个批次必须被 gate 拒绝(保连接内 FIFO)。
    try testing.expect(!state.tryGateAcquire(3, slot_b));
    // 不同 shard 独立。
    try testing.expect(state.tryGateAcquire(4, slot_b));
    state.gateRelease(3);
    // 释放后同 shard 可再次获得。
    try testing.expect(state.tryGateAcquire(3, slot_b));
    state.gateRelease(3);
    state.gateRelease(4);
    try testing.expectEqual(@as(u64, 1), state.counters.gate_backpressure.load(.monotonic));
}

test "lent_async_lane: done queue carries command and maps back to slot" {
    var state = LentAsyncState{};
    try state.init(testing.allocator);
    defer state.deinit(testing.allocator);
    const queue = &(state.done orelse return error.TestUnexpectedResult);

    const slot = state.acquireSlot() orelse return error.TestUnexpectedResult;
    slot.count = 2;
    slot.command.async_done = true;
    slot.command.done_queue = queue;
    try testing.expect(queue.push(&slot.command));
    const popped = queue.pop() orelse return error.TestUnexpectedResult;
    const back = LentAsyncState.slotFromCommand(popped) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(slot, back);
    try testing.expectEqual(@as(usize, 2), back.count);
    // 容量不变量:done 容量 ≥ slot 总数,全池投递也不会 full。
    try testing.expect(queue.capacity() >= LENT_ASYNC_SLOTS);
}

test "lent_async_lane: pending diagnostics track bytes and oldest timestamp across reaps" {
    var state = LentAsyncState{};
    try state.init(testing.allocator);
    defer state.deinit(testing.allocator);

    const first = state.acquireSlot() orelse return error.TestUnexpectedResult;
    const second = state.acquireSlot() orelse return error.TestUnexpectedResult;
    first.submitted_ts_ns = 1000;
    second.submitted_ts_ns = 2000;
    state.pending = 2;
    state.noteSubmitted(1000, 5);
    state.noteSubmitted(2000, 7);
    try testing.expectEqual(@as(u64, 2), state.pending_visible.load(.monotonic));
    try testing.expectEqual(@as(u64, 12), state.inflight_bytes.load(.monotonic));
    try testing.expectEqual(@as(u64, 1000), state.oldest_pending_ts_ns.load(.acquire));
    try testing.expectEqual(@as(u64, 200), state.oldestPendingAgeNs(1200));

    state.releaseSlot(first);
    state.pending -= 1;
    state.noteReaped(5);
    try testing.expectEqual(@as(u64, 1), state.pending_visible.load(.monotonic));
    try testing.expectEqual(@as(u64, 7), state.inflight_bytes.load(.monotonic));
    try testing.expectEqual(@as(u64, 2000), state.oldest_pending_ts_ns.load(.acquire));
    try testing.expectEqual(@as(u64, 50), state.oldestPendingAgeNs(2050));

    state.releaseSlot(second);
    state.pending -= 1;
    state.noteReaped(7);
    try testing.expectEqual(@as(u64, 0), state.pending_visible.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), state.inflight_bytes.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), state.oldest_pending_ts_ns.load(.acquire));
}
