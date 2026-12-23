//! shard_gc.zig - Per-Worker 分片独立延迟垃圾回收器 (方案 01 阶段三)
//!
//! 将原单线程全局扫描集中式 GC 下沉到各个数据面 Worker Shard：
//! - 维护固定深度的本地 FIFO 环 (MAX_PENDING_SLOTS = 16384)
//! - 记录连接关闭的 monotonicNowNs 时间戳
//! - 在 Worker 主循环中以受控的单轮 Budget (<= 32) 执行增量平摊回收
//! - 严格限制单轮调用耗时 < 1.5µs，彻底消除全局互斥锁竞争与 CPU 尖峰
//!
//! P2-3: GC 三层机制统一说明
//! 本模块是 GC 三层架构的第一层，负责 IO Worker SessionTable 的连接回收。
//! 三层各自操作不同的 SessionTable 实例，职责不重叠：
//! 1. ShardGc (本模块) — IO Worker 的 SessionTable，在 worker_loop 中每轮调用
//! 2. reclaimClosedConns (protocol_reclaim.zig) — App Worker 的 App SessionTable，
//!    在 app_stack_manager.zig 中每 2ms/100ms 双层定时调用
//! 3. runtime_recovery.zig — 观测线程的安全网兜底扫描，仅在前两层失效时触发
//! 三层不合并的原因：操作不同 SessionTable、不同调用频率、不同锁保护机制。

const std = @import("std");
const session_mod = @import("../../core/session.zig");
const SessionTable = session_mod.SessionTable;

const Mutex = struct {
    m: std.atomic.Mutex = .unlocked,
    pub fn lock(self: *Mutex) void {
        while (!self.m.tryLock()) {
            std.atomic.spinLoopHint();
        }
    }
    pub fn unlock(self: *Mutex) void {
        self.m.unlock();
    }
};

pub const ShardGc = struct {
    pub const MAX_PENDING_SLOTS: u32 = 16384;
    pub const PENDING_MASK: u32 = MAX_PENDING_SLOTS - 1;

    mutex: Mutex = .{},
    shard_id: u16,
    pending_slots: [MAX_PENDING_SLOTS]u32 = undefined,
    closed_timestamps: [MAX_PENDING_SLOTS]u64 = undefined,
    head: u32 = 0,
    tail: u32 = 0,
    count: u32 = 0,
    /// 与 count 同点位更新的原子镜像(锁内写,release):空队列时
    /// runIncrementalGc 免锁快返回,避免每轮空转加锁(instructions 画像热点)。
    pending_hint: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    pub fn init(shard_id: u16) ShardGc {
        return .{
            .mutex = .{},
            .shard_id = shard_id,
            .pending_slots = undefined,
            .closed_timestamps = undefined,
            .head = 0,
            .tail = 0,
            .count = 0,
        };
    }

    /// 注册已关闭连接至本分片待回收 FIFO 环
    pub fn pushClosed(self: *ShardGc, session_table: *SessionTable, slot: u32, now_ns: u64) void {
        self.mutex.lock();
        defer self.mutex.unlock();

        if (self.count >= MAX_PENDING_SLOTS) {
            // 环满触发紧急防御机制：强制回收最老的槽位
            const oldest_slot = self.pending_slots[self.head];
            session_table.destroyConn(oldest_slot);
            self.head = (self.head + 1) & PENDING_MASK;
            self.count -= 1;
        }
        self.pending_slots[self.tail] = slot;
        self.closed_timestamps[self.tail] = now_ns;
        self.tail = (self.tail + 1) & PENDING_MASK;
        self.count += 1;
        self.pending_hint.store(self.count, .release);
    }

    /// 在 Worker 主驱动循环中平摊执行增量回收
    /// budget: 单轮最大回收槽位数 (通常 <= 32)
    /// 返回实际回收的槽位数
    pub fn runIncrementalGc(self: *ShardGc, session_table: *SessionTable, budget: u32, now_ns: u64, time_wait_reclaim_timeout_ms: u64) u32 {
        // STAGE3: 空队列免锁快路径(每轮调用;原空轮也取 mutex 自旋)。
        if (self.pending_hint.load(.acquire) == 0) return 0;
        self.mutex.lock();
        defer self.mutex.unlock();

        var reclaimed: u32 = 0;
        // 短连接与基准测试场景：已标记为 closed 的连接或超时 time_wait 连接
        const TIME_WAIT_TIMEOUT_NS: u64 = time_wait_reclaim_timeout_ms * std.time.ns_per_ms;

        while (self.count > 0 and reclaimed < budget) {
            const slot = self.pending_slots[self.head];
            const closed_at = self.closed_timestamps[self.head];

            const session = session_table.getConn(slot) orelse {
                self.advanceHead();
                continue;
            };

            // 检查连接是否满足回收条件：已关闭或超过关闭等待阈值
            if (session.state == .closed or
                (session.state == .closing and (now_ns -% closed_at) > TIME_WAIT_TIMEOUT_NS))
            {
                session_table.destroyConn(slot);
                self.advanceHead();
                reclaimed += 1;
            } else {
                // FIFO 按时间递增，若最老条目尚未满足条件，提前终止本轮探测
                break;
            }
        }
        return reclaimed;
    }

    inline fn advanceHead(self: *ShardGc) void {
        self.head = (self.head + 1) & PENDING_MASK;
        self.count -= 1;
        self.pending_hint.store(self.count, .release);
    }
};

// ============================================================================
// 单元测试
// ============================================================================
test "ShardGc: FIFO queueing and incremental bounded reclamation" {
    var gc = ShardGc.init(0);
    var table = try SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const c1 = try table.createAcceptedConn(1, 0, 100, 8080);
    const c2 = try table.createAcceptedConn(2, 0, 100, 8080);
    const c3 = try table.createAcceptedConn(3, 0, 100, 8080);

    table.conns[c1].markClosed();
    table.conns[c2].markClosed();
    table.conns[c3].markClosed();

    gc.pushClosed(&table, @intCast(c1), 1000);
    gc.pushClosed(&table, @intCast(c2), 2000);
    gc.pushClosed(&table, @intCast(c3), 3000);

    try std.testing.expectEqual(@as(u32, 3), gc.count);

    // 增量回收：第一轮 budget = 2
    const rec1 = gc.runIncrementalGc(&table, 2, 4000, 1000);
    try std.testing.expectEqual(@as(u32, 2), rec1);
    try std.testing.expectEqual(@as(u32, 1), gc.count);

    // 增量回收：第二轮 budget = 2 (剩余 1 个)
    const rec2 = gc.runIncrementalGc(&table, 2, 4000, 1000);
    try std.testing.expectEqual(@as(u32, 1), rec2);
    try std.testing.expectEqual(@as(u32, 0), gc.count);
}
