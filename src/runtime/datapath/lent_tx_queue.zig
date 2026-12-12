//! 直接 UMEM 借出 TX 投递队列（lent_tx_queue）。
//!
//! App 直写共享 UMEM 借出 chunk 后，以 FLAG_LENT 描述符投递。daemon 侧
//! AppShard worker 把帧构建进借出 chunk（zlink sendExternal，零拷贝），
//! 再把一个 value-only 的 LentTxItem 投递给借出队列（queue-0）的 owner，
//! 由 owner 直接把该 chunk 提交到其 engine TX ring（is_inside 直提路径，
//! 无二次拷贝），completion 时把 chunk 归还 App 的 SHM lend 空闲栈。
//!
//! LentTxItem 携带的 App 指针在投递前 retainProducer（生产者在 drain 期间
//! 已持有引用；此处为 chunk 在途期间追加一次），归还回调 releaseProducer，
//! 保证 App 及其 SHM pool 在 chunk 返回前不会被销毁。

const std = @import("std");
const mpsc_queue = @import("../core/mpsc_queue.zig");
const App = @import("../../ipc/uds/app.zig").App;
const zlink = @import("zlink");

pub const LENT_MAILBOX_CAPACITY: usize = 16384;

/// 借出 TX 投递项：chunk 已在 UMEM 内构建好帧，owner 直接提交。
pub const LentTxItem = struct {
    /// 借出 chunk 所属 App（retained producer，完成归还时 release）。
    /// nullable 以兼容 MpscQueue 的 zero-initialization 要求。
    app: ?*App,
    /// UMEM 全局 chunk 序号（借出队列 UMEM 内）。
    chunk_idx: u32,
    /// App 共享借出几何中来源池的下标。
    logical_queue: u32,
    /// 每次借出的 generation，防止陈旧归还。
    generation: u32 = 0,
    app_id: u16 = 0,
    app_generation: u32 = 0,
    frame_len: u16 = 0,
    l2_len: u8 = 0,
    l3_len: u8 = 0,
    l4_len: u8 = 0,
    ol_flags: u64 = 0,
    /// Phase 8 / Task 12.5 埋点：sendLentLocked push 时刻（CLOCK_MONOTONIC ns）。
    /// owner pop 时计算 mailbox 滞留（19-25ms 空闲慢轮定位，2026-10-04）。
    queued_ns: u64 = 0,
};

/// Phase 8 / Task 12.5 埋点：lent 项 mailbox 滞留观测（微秒）。
/// max 用 CAS 维护；采样器（LEND_HEARTBEAT）读走后归零。
pub var lent_dwell_max_us = std.atomic.Value(u64).init(0);
pub var lent_dwell_sum_us = std.atomic.Value(u64).init(0);
pub var lent_dwell_count = std.atomic.Value(u64).init(0);

pub fn recordDwellUs(dwell_us: u64) void {
    _ = lent_dwell_sum_us.fetchAdd(dwell_us, .monotonic);
    _ = lent_dwell_count.fetchAdd(1, .monotonic);
    var cur = lent_dwell_max_us.load(.monotonic);
    while (dwell_us > cur) {
        if (lent_dwell_max_us.cmpxchgWeak(cur, dwell_us, .monotonic, .monotonic)) |observed| {
            cur = observed;
        } else break;
    }
}

/// 采样器读走：返回 (max_us, avg_us) 并重置窗口。
pub fn takeDwellSample() struct { max_us: u64, avg_us: u64, count: u64 } {
    const max_us = lent_dwell_max_us.swap(0, .monotonic);
    const count = lent_dwell_count.swap(0, .monotonic);
    const sum_us = lent_dwell_sum_us.swap(0, .monotonic);
    const avg_us = if (count != 0) sum_us / count else 0;
    return .{ .max_us = max_us, .avg_us = avg_us, .count = count };
}

/// Phase 8 / Task 12.5 埋点：lent 批量命令等待（tx_drain 提交命令 → AppShard
/// 执行完成，含命令排队 + sendExternal 帧构建 + mailbox push 的整段）。
pub var lent_cmd_wait_max_us = std.atomic.Value(u64).init(0);
pub var lent_cmd_wait_sum_us = std.atomic.Value(u64).init(0);
pub var lent_cmd_wait_count = std.atomic.Value(u64).init(0);

pub fn recordCmdWaitUs(wait_us: u64) void {
    _ = lent_cmd_wait_sum_us.fetchAdd(wait_us, .monotonic);
    _ = lent_cmd_wait_count.fetchAdd(1, .monotonic);
    var cur = lent_cmd_wait_max_us.load(.monotonic);
    while (wait_us > cur) {
        if (lent_cmd_wait_max_us.cmpxchgWeak(cur, wait_us, .monotonic, .monotonic)) |observed| {
            cur = observed;
        } else break;
    }
}

pub fn takeCmdWaitSample() struct { max_us: u64, avg_us: u64, count: u64 } {
    const max_us = lent_cmd_wait_max_us.swap(0, .monotonic);
    const count = lent_cmd_wait_count.swap(0, .monotonic);
    const sum_us = lent_cmd_wait_sum_us.swap(0, .monotonic);
    const avg_us = if (count != 0) sum_us / count else 0;
    return .{ .max_us = max_us, .avg_us = avg_us, .count = count };
}

/// 单写单读（AppShard worker 写，queue-0 owner 读）有界投递队列。
pub const LentTxMailbox = struct {
    queue: mpsc_queue.MpscQueue(LentTxItem) = undefined,
    enqueued: std.atomic.Value(u64) = .init(0),
    dequeued: std.atomic.Value(u64) = .init(0),
    dropped_full: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator) !LentTxMailbox {
        return initWithCapacity(allocator, LENT_MAILBOX_CAPACITY);
    }

    pub fn initWithCapacity(allocator: std.mem.Allocator, queue_capacity: usize) !LentTxMailbox {
        return .{
            .queue = try mpsc_queue.MpscQueue(LentTxItem).init(allocator, queue_capacity),
            .enqueued = .init(0),
            .dequeued = .init(0),
            .dropped_full = .init(0),
        };
    }

    pub fn deinit(self: *LentTxMailbox, allocator: std.mem.Allocator) void {
        // 残留项必须归还 chunk 并释放 producer 引用，否则借出池泄漏。
        while (self.queue.pop()) |item| {
            if (item.app) |app| {
                _ = app.shm_pool.lendReturnInFlightWithGen(item.logical_queue, item.chunk_idx, item.generation);
                app.releaseProducer();
            }
        }
        self.queue.deinit(allocator);
        self.* = undefined;
    }

    pub fn push(self: *LentTxMailbox, item: LentTxItem) bool {
        if (!self.queue.push(item)) {
            _ = self.dropped_full.fetchAdd(1, .monotonic);
            return false;
        }
        _ = self.enqueued.fetchAdd(1, .monotonic);
        return true;
    }

    pub fn popBatch(self: *LentTxMailbox, out: []LentTxItem) usize {
        const count = self.queue.popBatch(out);
        if (count != 0) _ = self.dequeued.fetchAdd(count, .monotonic);
        return count;
    }

    pub fn depth(self: *LentTxMailbox) usize {
        return self.queue.len();
    }

    pub const capacity = LENT_MAILBOX_CAPACITY;
};

test "lent_tx_queue: lent TX mailbox round-trips a chunk item" {
    var mailbox = try LentTxMailbox.init(std.testing.allocator);
    defer mailbox.deinit(std.testing.allocator);
    const app: *App = @ptrFromInt(0x1000);
    const item = LentTxItem{ .app = app, .chunk_idx = 512, .logical_queue = 0, .frame_len = 74 };
    try std.testing.expect(mailbox.push(item));
    var out: [4]LentTxItem = undefined;
    const n = mailbox.popBatch(&out);
    try std.testing.expectEqual(@as(usize, 1), n);
    try std.testing.expectEqual(@as(u32, 512), out[0].chunk_idx);
    try std.testing.expect(out[0].app == app);
}

test "lent_tx_queue: mailbox teardown returns to the originating queue" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/lend_pool", .{tmp.sub_path});
    var app: App = undefined;
    app.shm_pool = try @import("zlstack_abi").shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.producer_refs = .init(1);
    app.shm_pool.header.lend_queue_count = 2;
    for (0..2) |i| {
        app.shm_pool.header.lend_queues[i].chunk_base = 100;
        app.shm_pool.header.lend_queues[i].chunk_count = 2;
    }
    app.shm_pool.lendInitStack();
    const token = app.shm_pool.lendAcquireTokenForQueue(1) orelse return error.ShouldAcquire;
    try std.testing.expect(app.shm_pool.lendClaimForTx(1, token.chunk_idx, token.generation));
    var mailbox = try LentTxMailbox.initWithCapacity(std.testing.allocator, 4);
    try std.testing.expect(mailbox.push(.{ .app = &app, .chunk_idx = token.chunk_idx, .logical_queue = 1, .generation = token.generation }));
    mailbox.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u32, 2), app.shm_pool.header.lend_queues[0].free_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), app.shm_pool.header.lend_queues[1].free_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), app.producer_refs.load(.acquire));
}

test "lent_tx_queue: lent TX mailbox is bounded and reports drops" {
    var mailbox = try LentTxMailbox.init(std.testing.allocator);
    defer mailbox.deinit(std.testing.allocator);
    const app: *App = @ptrFromInt(0x2000);
    const item = LentTxItem{ .app = app, .chunk_idx = 0, .logical_queue = 0 };
    var pushed: usize = 0;
    while (mailbox.push(item)) pushed += 1;
    try std.testing.expectEqual(LENT_MAILBOX_CAPACITY, pushed);
    try std.testing.expectEqual(@as(u64, 1), mailbox.dropped_full.load(.monotonic));
    // 显式清空：deinit 会对伪 App 指针调用 lendReturnChunk/releaseProducer。
    var out: [1024]LentTxItem = undefined;
    while (mailbox.popBatch(&out) != 0) {}
}
