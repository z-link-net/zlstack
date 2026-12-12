//! Phase 8 / Task 12.2: Lend Arbiter —— TX 零拷贝/拷贝双水位迟滞仲裁器
//!
//! 设计：docs/2026-10-03-umem-zero-copy-hybrid-design.md §3.1-3.2 / §4
//!
//! 职责：
//! - 维护 lend 池空闲块计数（专用轻量 mutex 串行化 owner / CQ takeover）
//! - 双水位迟滞判定：free ≥ high → zero_copy；free ≤ low → copy；区间内保持
//! - mode 快照发布：u8 原子写 ShmPoolHeader.lend_tx_mode（单写多读）
//! - 版本/配置守卫：active=false 时恒 copy（旧 app 强制 forced_off 语义）
//!
//! 守恒不变量（设计 §4）：
//! - 池耗尽或 lend_count==0 → 恒 copy，绝不发布 zero_copy
//! - 初始模式 copy（保守默认），首个 evaluate 在空闲池健康时翻到 zero_copy

const std = @import("std");
const zabi = @import("zlstack_abi");

pub const Mode = zabi.shm_pool.LendTxMode;

pub const LendArbiter = struct {
    pub const Snapshot = struct {
        lend_count: u32,
        high_watermark: u32,
        low_watermark: u32,
        free: u32,
        active: bool,
        mode: Mode,
        switches: u64,
    };

    fn lock(self: *LendArbiter) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    /// 持锁期间不执行任何 App 生命周期操作或回调。
    /// 调用方须在整个事务期间保持每个 header 存活。
    pub fn acquireAndPublish(self: *LendArbiter, count: u32, headers: []const *zabi.shm_pool.ShmPoolHeader) void {
        self.lock();
        defer self.mutex.unlock();
        self.onLendAcquiredBatch(count);
        _ = self.evaluate();
        for (headers) |header| self.publish(header);
    }

    pub fn returnAndPublish(self: *LendArbiter, header: *zabi.shm_pool.ShmPoolHeader) void {
        self.lock();
        defer self.mutex.unlock();
        self.onLendReturned();
        _ = self.evaluate();
        self.publish(header);
    }

    pub fn evaluateAndPublish(self: *LendArbiter, header: *zabi.shm_pool.ShmPoolHeader) void {
        self.lock();
        defer self.mutex.unlock();
        _ = self.evaluate();
        self.publish(header);
    }

    pub fn snapshot(self: *LendArbiter) Snapshot {
        self.lock();
        defer self.mutex.unlock();
        return .{
            .lend_count = self.lend_count,
            .high_watermark = self.high_watermark,
            .low_watermark = self.low_watermark,
            .free = self.free,
            .active = self.active,
            .mode = self.mode,
            .switches = self.switches,
        };
    }
    mutex: std.atomic.Mutex = .unlocked,
    /// lend 池总块数（0 = 无借出池，恒 copy）
    lend_count: u32,
    /// 高水位绝对值（free ≥ high → zero_copy），由 init 按 pct 预计算
    high_watermark: u32,
    /// 低水位绝对值（free ≤ low → copy）
    low_watermark: u32,
    /// 当前空闲块数（由 mutex 保护）
    free: u32 = 0,
    /// 守卫开关：false = 恒 copy（config forced_off / 旧 app / 无借出池）
    active: bool = true,
    /// 当前模式（迟滞状态机）
    mode: Mode = .copy,
    /// watermark_switch 计数（观测指标，Task 12.4 接入 CLI）
    switches: u64 = 0,

    /// 创建仲裁器。
    /// - lend_count == 0：恒 copy（degenerate，水位阈值归零也不发布 zero_copy）
    /// - high_pct/low_pct 为百分比；调用方需保证 low < high ≤ 100（Task 12.1
    /// 的 checkLendWatermarks 已 fail-closed 校验），此处不重复校验。
    pub fn init(lend_count: u32, high_pct: u32, low_pct: u32, active: bool) LendArbiter {
        const high: u32 = @as(u32, @intCast((@as(u64, lend_count) * high_pct) / 100));
        const low: u32 = @as(u32, @intCast((@as(u64, lend_count) * low_pct) / 100));
        return .{
            .lend_count = lend_count,
            .high_watermark = high,
            .low_watermark = low,
            .free = lend_count,
            .active = active,
        };
    }

    /// 借出一块（owner worker 在 FLAG_LENT 提交点调用）。饱和递减。
    fn onLendAcquired(self: *LendArbiter) void {
        self.free -|= 1;
    }

    /// 批量借出（owner worker 在批量 FLAG_LENT 提交点调用）。饱和递减。
    fn onLendAcquiredBatch(self: *LendArbiter, count: u32) void {
        self.free -|= count;
    }

    /// 归还一块（owner worker 在 lend completion 归还点调用）。饱和递增。
    fn onLendReturned(self: *LendArbiter) void {
        if (self.free >= self.lend_count) return;
        self.free += 1;
    }

    /// 迟滞判定并推进状态机。返回当前模式。
    /// 区间 (low, high) 内保持现模式（迟滞防乒乓，设计 §3.1）。
    fn evaluate(self: *LendArbiter) Mode {
        const next: Mode = if (!self.active or self.lend_count == 0 or self.free <= self.low_watermark)
            .copy
        else if (self.free >= self.high_watermark)
            .zero_copy
        else
            self.mode;
        if (next != self.mode) {
            self.mode = next;
            self.switches += 1;
        }
        return self.mode;
    }

    /// 将当前模式原子发布到 SHM pool header（release 序）。
    /// 调用方：owner worker evaluate 之后；app 侧 acquire 读（Task 12.3）。
    fn publish(self: *const LendArbiter, header: *zabi.shm_pool.ShmPoolHeader) void {
        header.lend_tx_mode.store(@intFromEnum(self.mode), .release);
    }

    /// 当前模式（不推进状态机）。
    fn currentMode(self: *const LendArbiter) Mode {
        return self.mode;
    }
};

test "arbiter: watermark thresholds math" {
    // 8192 块 / high 75% / low 25% → 6144 / 2048
    var a = LendArbiter.init(8192, 75, 25, true);
    try std.testing.expectEqual(@as(u32, 6144), a.high_watermark);
    try std.testing.expectEqual(@as(u32, 2048), a.low_watermark);
    try std.testing.expectEqual(@as(u32, 8192), a.free);
    try std.testing.expectEqual(Mode.copy, a.currentMode()); // 初始保守 copy
}

test "arbiter: hysteresis band holds mode" {
    var a = LendArbiter.init(8192, 75, 25, true);
    // 空闲满池 → zero_copy
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate());
    // 区间内（2049..6143）→ 保持 zero_copy
    a.free = 5000;
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate());
    a.free = 2049;
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate());
    // 跌破低水位 → copy
    a.free = 2048;
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    // 区间内回升 → 保持 copy
    a.free = 3000;
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    // 达到高水位 → zero_copy
    a.free = 6144;
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate());
    // 4 次翻转（初始 copy→zc 不计 switch，之后 zc→copy→copy 保持→copy 保持→zc）
    try std.testing.expectEqual(@as(u64, 3), a.switches);
}

test "arbiter: exhausted pool degrades to copy" {
    var a = LendArbiter.init(8192, 75, 25, true);
    _ = a.evaluate(); // → zero_copy
    // 模拟池耗尽：逐块借出
    var i: u32 = 0;
    while (i < 8192) : (i += 1) a.onLendAcquired();
    try std.testing.expectEqual(@as(u32, 0), a.free);
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    // 归还少量仍 copy
    var j: u32 = 0;
    while (j < 100) : (j += 1) a.onLendReturned();
    try std.testing.expectEqual(@as(u32, 100), a.free);
    try std.testing.expectEqual(Mode.copy, a.evaluate());
}

test "arbiter: saturating counters" {
    var a = LendArbiter.init(16, 75, 25, true);
    // 空借出：free 饱和在 0
    var i: u32 = 0;
    while (i < 32) : (i += 1) a.onLendAcquired();
    try std.testing.expectEqual(@as(u32, 0), a.free);
    // 空归还：free 饱和在 lend_count
    var j: u32 = 0;
    while (j < 32) : (j += 1) a.onLendReturned();
    try std.testing.expectEqual(@as(u32, 16), a.free);
}

test "arbiter: zero lend_count stays copy (degenerate)" {
    var a = LendArbiter.init(0, 75, 25, true);
    try std.testing.expectEqual(@as(u32, 0), a.free);
    // lend_count==0：即使阈值数学上满足也恒 copy
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    try std.testing.expectEqual(@as(u64, 0), a.switches);
}

test "arbiter: inactive guard forces copy (old app forced_off)" {
    var a = LendArbiter.init(8192, 75, 25, false);
    // 池全空闲也必须恒 copy：版本守卫（旧 app）/ config forced_off 语义
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    try std.testing.expectEqual(Mode.copy, a.evaluate());
    try std.testing.expectEqual(@as(u64, 0), a.switches);
}

test "arbiter: publish writes header byte with mode value" {
    var a = LendArbiter.init(64, 75, 25, true);
    var header: zabi.shm_pool.ShmPoolHeader = undefined;
    header.lend_tx_mode = std.atomic.Value(u8).init(@intFromEnum(Mode.copy));
    a.publish(&header);
    try std.testing.expectEqual(@intFromEnum(Mode.copy), header.lend_tx_mode.load(.acquire));
    _ = a.evaluate(); // free=64 ≥ high(48) → zero_copy
    a.publish(&header);
    try std.testing.expectEqual(@intFromEnum(Mode.zero_copy), header.lend_tx_mode.load(.acquire));
}

test "arbiter: tiny pool boundary (high==low+1 band collapse)" {
    // count=2: high=1, low=0 → 迟滞带为空，free∈{0,1,2} 确定性判定无乒乓
    var a = LendArbiter.init(2, 75, 25, true);
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate()); // free=2 ≥ 1
    a.free = 1;
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate()); // free=1 ≥ high=1
    a.free = 0;
    try std.testing.expectEqual(Mode.copy, a.evaluate()); // free=0 ≤ low=0
    a.free = 1;
    try std.testing.expectEqual(Mode.zero_copy, a.evaluate());
}

test "arbiter: concurrent owner completion and snapshot preserve accounting and publication" {
    const Worker = struct {
        fn run(arb: *LendArbiter, header: *zabi.shm_pool.ShmPoolHeader) void {
            const headers = [_]*zabi.shm_pool.ShmPoolHeader{header};
            for (0..2000) |_| {
                arb.acquireAndPublish(1, &headers);
                arb.returnAndPublish(header);
            }
        }
    };
    var arb = LendArbiter.init(4, 75, 25, true);
    var header: zabi.shm_pool.ShmPoolHeader = undefined;
    header.lend_tx_mode = .init(@intFromEnum(Mode.copy));
    arb.evaluateAndPublish(&header);
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |thread| thread.join();
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{ &arb, &header });
        started += 1;
    }
    for (0..2000) |_| {
        const state = arb.snapshot();
        try std.testing.expect(state.free <= state.lend_count);
        if (state.free <= state.low_watermark) try std.testing.expectEqual(Mode.copy, state.mode);
        if (state.free >= state.high_watermark) try std.testing.expectEqual(Mode.zero_copy, state.mode);
    }
    for (threads[0..started]) |thread| thread.join();
    started = 0;
    const final = arb.snapshot();
    try std.testing.expectEqual(@as(u32, 4), final.free);
    try std.testing.expectEqual(Mode.zero_copy, final.mode);
    try std.testing.expectEqual(@intFromEnum(final.mode), header.lend_tx_mode.load(.acquire));
}
