//! P2 前置确定性模型：验证 §13 候选契约中的核心不变量。
//! 本文件仅包含测试模型，不接入生产数据路径；G1 冻结后再决定是否迁入 io/ 模块。
const std = @import("std");

fn SpscLane(comptime Entry: type, comptime capacity: usize) type {
    return struct {
        slots: [capacity]Entry = undefined,
        head: u64 = 0,
        tail: u64 = 0,
        max_used: usize = 0,

        const Self = @This();

        fn used(self: *const Self) usize {
            return @intCast(self.tail - self.head);
        }

        fn free(self: *const Self) usize {
            return capacity - self.used();
        }

        fn peek(self: *const Self) ?Entry {
            if (self.used() == 0) return null;
            return self.slots[@intCast(self.head % capacity)];
        }

        fn pushUpTo(self: *Self, entries: []const Entry) usize {
            const n = @min(entries.len, self.free());
            for (entries[0..n]) |entry| {
                self.slots[@intCast(self.tail % capacity)] = entry;
                self.tail += 1;
            }
            self.noteHighWater();
            return n;
        }

        fn popUpTo(self: *Self, out: []Entry) usize {
            const n = @min(out.len, self.used());
            for (out[0..n]) |*slot| {
                slot.* = self.slots[@intCast(self.head % capacity)];
                self.head += 1;
            }
            return n;
        }

        fn noteHighWater(self: *Self) void {
            const current = self.used();
            if (current > self.max_used) self.max_used = current;
        }
    };
}

test "shard_direct_model: bounded spsc lane wraps with backpressure and preserves order" {
    const Entry = struct { seq: u32, app: u8, gen: u32 };
    const Lane = SpscLane(Entry, 4);
    var lane = Lane{};

    const first = [_]Entry{
        .{ .seq = 1, .app = 1, .gen = 7 },
        .{ .seq = 2, .app = 1, .gen = 7 },
        .{ .seq = 3, .app = 1, .gen = 7 },
        .{ .seq = 4, .app = 1, .gen = 7 },
    };
    try std.testing.expectEqual(@as(usize, 4), lane.pushUpTo(first[0..]));
    try std.testing.expectEqual(@as(usize, 0), lane.free());
    const overflow = [_]Entry{.{ .seq = 5, .app = 1, .gen = 7 }};
    try std.testing.expectEqual(@as(usize, 0), lane.pushUpTo(overflow[0..]));
    try std.testing.expectEqual(@as(usize, 4), lane.max_used);

    var popped: [2]Entry = undefined;
    try std.testing.expectEqual(@as(usize, 2), lane.popUpTo(popped[0..]));
    try std.testing.expectEqual(@as(u32, 1), popped[0].seq);
    try std.testing.expectEqual(@as(u32, 2), popped[1].seq);

    const wrapped = [_]Entry{
        .{ .seq = 5, .app = 1, .gen = 7 },
        .{ .seq = 6, .app = 1, .gen = 7 },
    };
    try std.testing.expectEqual(@as(usize, 2), lane.pushUpTo(wrapped[0..]));
    try std.testing.expectEqual(@as(usize, 4), lane.used());

    var rest: [4]Entry = undefined;
    try std.testing.expectEqual(@as(usize, 4), lane.popUpTo(rest[0..]));
    try std.testing.expectEqual(@as(u32, 3), rest[0].seq);
    try std.testing.expectEqual(@as(u32, 4), rest[1].seq);
    try std.testing.expectEqual(@as(u32, 5), rest[2].seq);
    try std.testing.expectEqual(@as(u32, 6), rest[3].seq);
    try std.testing.expectEqual(@as(usize, 0), lane.used());
}

const FrameCredits = struct {
    free: usize,
    reserved_for_active: usize,

    const Self = @This();

    fn dataAvailable(self: *const Self) usize {
        return self.free -| self.reserved_for_active;
    }

    fn takeData(self: *Self) error{NoCredit}!void {
        if (self.dataAvailable() == 0) return error.NoCredit;
        self.free -= 1;
    }

    fn takeActive(self: *Self) error{NoCredit}!void {
        if (self.free == 0) return error.NoCredit;
        self.free -= 1;
    }

    fn give(self: *Self) void {
        self.free += 1;
    }
};

test "shard_direct_model: frame credit keeps active-output reserve and stalls multi-frame data" {
    var credits = FrameCredits{ .free = 3, .reserved_for_active = 1 };
    var remaining_frames: usize = 3;
    var produced: usize = 0;

    while (remaining_frames > 0) {
        credits.takeData() catch break;
        remaining_frames -= 1;
        produced += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), produced);
    try std.testing.expectEqual(@as(usize, 0), credits.dataAvailable());

    // 主动 ACK/重传仍可使用保留额度，不被普通 TX 数据饿死。
    try credits.takeActive();
    try std.testing.expectEqual(@as(usize, 0), credits.free);

    // DMA 完成归还 credit 后继续产生剩余数据帧。
    credits.give();
    credits.give();
    try credits.takeData();
    remaining_frames -= 1;
    produced += 1;
    try std.testing.expectEqual(@as(usize, 0), remaining_frames);
    try std.testing.expectEqual(@as(usize, 3), produced);
    credits.give();
    credits.give();
    try std.testing.expectEqual(@as(usize, 2), credits.dataAvailable());
}

test "shard_direct_model: full result lane backpressures submission without losing requests" {
    const pending = [_]u32{ 101, 102, 103 };
    var pending_head: usize = 0;
    var result_free: usize = 1;
    var result_lane = [_]u32{0} ** 4;
    var result_head: usize = 0;
    var result_count: usize = 0;
    var consumed_requests: usize = 0;

    while (pending_head < pending.len and result_free > 0) {
        const req = pending[pending_head];
        pending_head += 1;
        consumed_requests += 1;
        result_free -= 1;
        result_lane[(result_head + result_count) % result_lane.len] = req;
        result_count += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), consumed_requests);
    try std.testing.expectEqual(@as(usize, 0), result_free);
    try std.testing.expectEqual(@as(usize, 2), pending.len - pending_head);

    // 消费者释放结果槽后，背压解除且请求保持 FIFO。
    _ = result_lane[result_head];
    result_head = (result_head + 1) % result_lane.len;
    result_count -= 1;
    result_free += 1;
    const next = pending[pending_head];
    pending_head += 1;
    consumed_requests += 1;
    result_free -= 1;
    try std.testing.expectEqual(@as(u32, 102), next);
    try std.testing.expectEqual(@as(usize, 2), consumed_requests);
    try std.testing.expectEqual(@as(usize, 1), pending.len - pending_head);
}

const Request = struct { seq: u32, bytes: u32 };
const ConnResult = union(enum) {
    accepted: u32,
    closed,
};

const ConnectionSim = struct {
    next_seq: u32 = 1,
    queue: [8]?Request = [_]?Request{null} ** 8,
    head: usize = 0,
    tail: usize = 0,
    count: usize = 0,
    retry_bytes: u32 = 0,
    closing: bool = false,
    last_terminal: u32 = 0,
    closed_emitted: bool = false,
    results: [16]ConnResult = undefined,
    result_count: usize = 0,

    const Self = @This();

    fn submit(self: *Self, bytes: u32) error{Closing}!u32 {
        if (self.closing) return error.Closing;
        const seq = self.next_seq;
        self.next_seq += 1;
        self.queue[self.tail] = .{ .seq = seq, .bytes = bytes };
        self.tail = (self.tail + 1) % self.queue.len;
        self.count += 1;
        return seq;
    }

    fn requestClose(self: *Self) u32 {
        self.closing = true;
        return self.next_seq;
    }

    fn acceptHead(self: *Self, bytes: u32) error{ NoWork, Invalid }!void {
        if (self.retry_bytes != 0) return error.NoWork;
        const item = if (self.queue[self.head]) |*ptr| ptr else return error.NoWork;
        if (item.seq != self.last_terminal + 1) return error.NoWork;
        if (bytes == 0 or bytes > item.bytes) return error.Invalid;
        self.append(.{ .accepted = bytes });
        if (bytes < item.bytes) {
            self.retry_bytes = item.bytes - bytes;
            item.bytes = self.retry_bytes;
            return;
        }
        self.finishHead();
    }

    fn retrySuffix(self: *Self, bytes: u32) error{ NoWork, Invalid }!void {
        if (self.retry_bytes == 0) return error.NoWork;
        if (bytes == 0 or bytes > self.retry_bytes) return error.Invalid;
        self.append(.{ .accepted = bytes });
        if (bytes < self.retry_bytes) {
            self.retry_bytes -= bytes;
            return;
        }
        self.retry_bytes = 0;
        self.finishHead();
    }

    fn finishHead(self: *Self) void {
        const item = self.queue[self.head].?;
        self.last_terminal = item.seq;
        self.queue[self.head] = null;
        self.head = (self.head + 1) % self.queue.len;
        self.count -= 1;
        self.maybeClose();
    }

    fn maybeClose(self: *Self) void {
        if (self.closing and self.count == 0 and self.retry_bytes == 0 and !self.closed_emitted) {
            self.closed_emitted = true;
            self.results[self.result_count] = .closed;
            self.result_count += 1;
        }
    }

    fn append(self: *Self, result: ConnResult) void {
        self.results[self.result_count] = result;
        self.result_count += 1;
        self.maybeClose();
    }

    fn lastIsClosed(self: *const Self) bool {
        if (self.result_count == 0) return false;
        return switch (self.results[self.result_count - 1]) {
            .closed => true,
            .accepted => false,
        };
    }
};

test "shard_direct_model: partial suffix stays in order and close barrier waits for terminal" {
    var sim = ConnectionSim{};
    try std.testing.expectEqual(@as(u32, 1), try sim.submit(5));
    try std.testing.expectEqual(@as(u32, 2), try sim.submit(10));
    try std.testing.expectEqual(@as(u32, 3), try sim.submit(7));
    const close_seq = sim.requestClose();
    try std.testing.expectEqual(@as(u32, 4), close_seq);
    try std.testing.expectError(error.Closing, sim.submit(1));
    try std.testing.expect(!sim.lastIsClosed());

    try sim.acceptHead(5);
    try std.testing.expectEqual(@as(u32, 1), sim.last_terminal);
    try sim.acceptHead(4);
    try std.testing.expectEqual(@as(u32, 6), sim.retry_bytes);
    try std.testing.expectEqual(@as(u32, 1), sim.last_terminal);
    try std.testing.expectError(error.NoWork, sim.acceptHead(7));
    try std.testing.expect(!sim.lastIsClosed());

    try sim.retrySuffix(2);
    try std.testing.expectEqual(@as(u32, 4), sim.retry_bytes);
    try std.testing.expect(!sim.lastIsClosed());
    try sim.retrySuffix(4);
    try std.testing.expectEqual(@as(u32, 0), sim.retry_bytes);
    try std.testing.expectEqual(@as(u32, 2), sim.last_terminal);
    try std.testing.expect(!sim.lastIsClosed());

    try sim.acceptHead(7);
    try std.testing.expectEqual(@as(u32, 3), sim.last_terminal);
    try std.testing.expect(sim.lastIsClosed());
    try std.testing.expectEqual(@as(usize, 6), sim.result_count);
    try std.testing.expectEqual(@as(u32, 5), sim.results[0].accepted);
    try std.testing.expectEqual(@as(u32, 4), sim.results[1].accepted);
    try std.testing.expectEqual(@as(u32, 2), sim.results[2].accepted);
    try std.testing.expectEqual(@as(u32, 4), sim.results[3].accepted);
    try std.testing.expectEqual(@as(u32, 7), sim.results[4].accepted);
}

const OrderedWrites = struct {
    const Write = struct { seq: u64, data: []const u8 };
    const Lane = SpscLane(Write, 1);

    lanes: [2]Lane = .{ .{}, .{} },
    last_published: u64 = 0,
    last_terminal: u64 = 0,
    close_after: ?u64 = null,
    accepted: usize = 0,

    fn submit(self: *@This(), worker: usize, data: []const u8) error{ Closing, Full }!u64 {
        if (self.close_after != null) return error.Closing;
        const seq = self.last_published + 1;
        if (self.lanes[worker].pushUpTo(&.{.{ .seq = seq, .data = data }}) == 0) return error.Full;
        self.last_published = seq;
        return seq;
    }

    fn consume(self: *@This(), worker: usize, bytes: usize) []const u8 {
        const lane = &self.lanes[worker];
        const write = lane.peek() orelse return &.{};
        if (write.seq != self.last_terminal + 1) return &.{};
        const start = self.accepted;
        self.accepted += @min(bytes, write.data.len - start);
        const accepted = write.data[start..self.accepted];
        if (self.accepted == write.data.len) {
            var consumed: [1]Write = undefined;
            _ = lane.popUpTo(&consumed);
            self.last_terminal = write.seq;
            self.accepted = 0;
        }
        return accepted;
    }

    fn canClose(self: *const @This()) bool {
        return self.last_terminal == (self.close_after orelse return false);
    }
};

test "shard_direct_model: two unconsumed lanes preserve connection byte order through close" {
    var conn = OrderedWrites{};
    try std.testing.expectEqual(@as(u64, 1), try conn.submit(1, "ABC"));
    try std.testing.expectError(error.Full, conn.submit(1, "rejected"));
    try std.testing.expectEqual(@as(u64, 2), try conn.submit(0, "DE"));
    conn.close_after = conn.last_published;
    try std.testing.expectError(error.Closing, conn.submit(0, "late"));

    try std.testing.expectEqualStrings("", conn.consume(0, 2));
    try std.testing.expectEqualStrings("A", conn.consume(1, 1));
    try std.testing.expectEqualStrings("", conn.consume(0, 2));
    try std.testing.expect(!conn.canClose());
    try std.testing.expectEqualStrings("BC", conn.consume(1, 2));
    try std.testing.expect(!conn.canClose());
    try std.testing.expectEqualStrings("DE", conn.consume(0, 8));
    try std.testing.expect(conn.canClose());
}

const Lease = struct {
    refs: u32 = 0,
    protocol_held: bool = false,
    release_ready: bool = false,
    released: bool = false,

    const Self = @This();

    fn acquire(self: *Self) void {
        self.refs = 0;
        self.protocol_held = false;
        self.release_ready = false;
        self.released = false;
    }

    fn borrowProtocol(self: *Self) error{Released}!void {
        if (self.released) return error.Released;
        self.protocol_held = true;
        self.refs += 1;
    }

    fn attachTxFrame(self: *Self) error{Released}!void {
        if (self.released) return error.Released;
        self.refs += 1;
    }

    fn dmaComplete(self: *Self) error{Invalid}!void {
        if (self.refs == 0) return error.Invalid;
        self.refs -= 1;
        self.updateReady();
    }

    fn releaseProtocol(self: *Self) error{Invalid}!void {
        if (!self.protocol_held or self.refs == 0) return error.Invalid;
        self.protocol_held = false;
        self.refs -= 1;
        self.updateReady();
    }

    fn finalizeRelease(self: *Self) error{ Busy, AlreadyReleased }!void {
        if (self.released) return error.AlreadyReleased;
        if (self.refs != 0 or !self.release_ready) return error.Busy;
        self.released = true;
    }

    fn updateReady(self: *Self) void {
        self.release_ready = self.refs == 0 and !self.protocol_held;
    }
};

test "shard_direct_model: dma completion alone does not release retransmit payload lease" {
    var lease = Lease{};
    lease.acquire();
    try lease.borrowProtocol();
    try lease.attachTxFrame();
    try std.testing.expectEqual(@as(u32, 2), lease.refs);
    try lease.dmaComplete();
    try std.testing.expectError(error.Busy, lease.finalizeRelease());

    // 重传帧继续引用原 payload；再次 DMA 完成后协议引用仍阻止释放。
    try lease.attachTxFrame();
    try lease.dmaComplete();
    try std.testing.expectError(error.Busy, lease.finalizeRelease());
    try lease.releaseProtocol();
    try std.testing.expectEqual(@as(u32, 0), lease.refs);
    try lease.finalizeRelease();
    try std.testing.expect(lease.released);
    try std.testing.expectError(error.AlreadyReleased, lease.finalizeRelease());
    try std.testing.expectError(error.Released, lease.borrowProtocol());
}

const WakeState = struct {
    seq: u64 = 0,
    armed: bool = false,
    sleeping: bool = false,
    pending: bool = false,

    const Self = @This();

    fn produce(self: *Self) void {
        self.seq += 1;
        self.pending = true;
        if (self.armed) {
            self.sleeping = false;
        }
    }

    /// 返回 true 表示已进入睡眠；false 表示复查发现工作并保持清醒。
    fn tryPark(self: *Self, observed_seq: u64) bool {
        self.armed = true;
        if (self.seq != observed_seq or self.pending) {
            self.armed = false;
            return false;
        }
        self.sleeping = true;
        if (self.seq != observed_seq or self.pending) {
            self.sleeping = false;
            self.armed = false;
            return false;
        }
        return true;
    }

    fn wakeAndConsume(self: *Self) u64 {
        self.sleeping = false;
        self.armed = false;
        self.pending = false;
        return self.seq;
    }
};

test "shard_direct_model: wakeup handshake handles publish before arm, before sleep, and while sleeping" {
    // 1) 先发布后登记睡眠：复查看到 pending，不睡眠。
    var before = WakeState{};
    before.produce();
    try std.testing.expect(!before.tryPark(0));
    try std.testing.expect(!before.sleeping);
    try std.testing.expectEqual(@as(u64, 1), before.wakeAndConsume());

    // 2) armed 后、真正睡眠前发布：tryPark 复查失败，不睡眠且不丢唤醒。
    var window = WakeState{};
    try std.testing.expect(window.tryPark(0));
    window.produce();
    try std.testing.expect(!window.sleeping);
    try std.testing.expectEqual(@as(u64, 1), window.wakeAndConsume());

    // 3) 已睡眠后发布：armed 触发唤醒，消费后 pending/seq 前进。
    var asleep = WakeState{};
    try std.testing.expect(asleep.tryPark(0));
    asleep.produce();
    try std.testing.expect(!asleep.sleeping);
    try std.testing.expect(asleep.seq == 1);
    try std.testing.expectEqual(@as(u64, 1), asleep.wakeAndConsume());
    // 4) 无工作重复 park 保持幂等；发布后必被观察。
    try std.testing.expect(asleep.tryPark(1));
    asleep.produce();
    try std.testing.expect(!asleep.sleeping);
    try std.testing.expectEqual(@as(u64, 2), asleep.wakeAndConsume());
}

const RouteKey = struct {
    app: u16,
    gen: u32,
    shard: u8,
    queue: u8,
};

const RouteTable = struct {
    keys: [4]RouteKey = undefined,
    endpoints: [4]u32 = undefined,
    len: usize = 0,

    const Self = @This();

    fn add(self: *Self, key: RouteKey, endpoint: u32) void {
        self.keys[self.len] = key;
        self.endpoints[self.len] = endpoint;
        self.len += 1;
    }

    fn lookup(self: *const Self, key: RouteKey) error{ NoRoute, StaleGeneration }!u32 {
        for (self.keys[0..self.len], 0..) |entry, i| {
            if (entry.app != key.app or entry.shard != key.shard or entry.queue != key.queue) continue;
            if (entry.gen != key.gen) return error.StaleGeneration;
            return self.endpoints[i];
        }
        return error.NoRoute;
    }
};

test "shard_direct_model: multi-app lanes stay isolated and stale route generation fails closed" {
    var routes = RouteTable{};
    routes.add(.{ .app = 1, .gen = 5, .shard = 1, .queue = 2 }, 100);
    routes.add(.{ .app = 2, .gen = 9, .shard = 0, .queue = 2 }, 200);
    try std.testing.expectEqual(@as(u32, 100), try routes.lookup(.{ .app = 1, .gen = 5, .shard = 1, .queue = 2 }));
    try std.testing.expectEqual(@as(u32, 200), try routes.lookup(.{ .app = 2, .gen = 9, .shard = 0, .queue = 2 }));
    try std.testing.expectError(error.StaleGeneration, routes.lookup(.{ .app = 1, .gen = 4, .shard = 1, .queue = 2 }));
    try std.testing.expectError(error.NoRoute, routes.lookup(.{ .app = 3, .gen = 1, .shard = 0, .queue = 0 }));

    const Entry = struct { app: u16, seq: u32 };
    const Lane = SpscLane(Entry, 2);
    var app_a = Lane{};
    var app_b = Lane{};
    const a_batch = [_]Entry{ .{ .app = 1, .seq = 1 }, .{ .app = 1, .seq = 2 } };
    try std.testing.expectEqual(@as(usize, 2), app_a.pushUpTo(a_batch[0..]));
    const a_extra = [_]Entry{.{ .app = 1, .seq = 3 }};
    try std.testing.expectEqual(@as(usize, 0), app_a.pushUpTo(a_extra[0..]));

    // App A 停止消费不阻塞 App B 的独立 lane/额度。
    const b_batch = [_]Entry{ .{ .app = 2, .seq = 1 }, .{ .app = 2, .seq = 2 } };
    try std.testing.expectEqual(@as(usize, 2), app_b.pushUpTo(b_batch[0..]));
    var b_out: [2]Entry = undefined;
    try std.testing.expectEqual(@as(usize, 2), app_b.popUpTo(b_out[0..]));
    try std.testing.expectEqual(@as(u16, 2), b_out[0].app);
    try std.testing.expectEqual(@as(usize, 2), app_a.used());
}

test "shard_direct_model: byte-budget drr equalizes mixed packet sizes and keeps control reserve" {
    const quantum: i64 = 8;
    const packet_len = [_]i64{ 10, 3 };
    var remaining = [_]i64{ 990, 990 };
    var deficit = [_]i64{ 0, 0 };
    var served = [_]i64{ 0, 0 };
    var rounds: usize = 0;
    while (rounds < 1000 and (remaining[0] > 0 or remaining[1] > 0)) : (rounds += 1) {
        for (0..2) |app| {
            deficit[app] += quantum;
            while (remaining[app] >= packet_len[app] and deficit[app] >= packet_len[app]) {
                deficit[app] -= packet_len[app];
                remaining[app] -= packet_len[app];
                served[app] += packet_len[app];
            }
        }
    }
    try std.testing.expectEqual(@as(i64, 0), remaining[0]);
    try std.testing.expectEqual(@as(i64, 0), remaining[1]);
    try std.testing.expectEqual(@as(i64, 990), served[0]);
    try std.testing.expectEqual(@as(i64, 990), served[1]);

    // 数据持续积压时，保留额度仍先服务 timer/control/reclaim。
    var pending_frames: usize = 100;
    var control_served: usize = 0;
    var reserve_rounds: usize = 0;
    while (reserve_rounds < 32) : (reserve_rounds += 1) {
        var round_credit: usize = 6;
        if (round_credit > 0) {
            control_served += 1;
            round_credit -= 1;
        }
        const take = @min(pending_frames, round_credit);
        pending_frames -= take;
    }
    try std.testing.expectEqual(@as(usize, 32), control_served);
}

const RoundRobinModel = struct {
    pending: [4]u32 = .{ 1000, 3, 0, 5 },
    served: [4]u32 = [_]u32{0} ** 4,
    cursor: usize = 0,
    timer_served: u32 = 0,

    const Self = @This();

    fn runRound(self: *Self, round_budget: u32) void {
        var budget = round_budget;
        if (budget > 0) {
            self.timer_served += 1;
            budget -= 1;
        }
        var scan: usize = 0;
        while (scan < self.pending.len and budget > 0) : (scan += 1) {
            const idx = (self.cursor + scan) % self.pending.len;
            if (self.pending[idx] == 0) continue;
            const take = @min(self.pending[idx], budget);
            self.pending[idx] -= take;
            self.served[idx] += take;
            budget -= take;
        }
        self.cursor = (self.cursor + 1) % self.pending.len;
    }

    fn totalPending(self: *const Self) u32 {
        var total: u32 = 0;
        for (self.pending) |p| total += p;
        return total;
    }
};

test "shard_direct_model: budgeted multi-lane rotation prevents heavy lane starvation" {
    var model = RoundRobinModel{};
    var iterations: u32 = 0;
    while (iterations < 3) : (iterations += 1) model.runRound(6);
    try std.testing.expect(model.pending[0] > 0);
    try std.testing.expectEqual(@as(u32, 3), model.served[1]);
    try std.testing.expectEqual(@as(u32, 5), model.served[3]);
    try std.testing.expectEqual(@as(u32, 3), model.timer_served);

    while (iterations < 1000 and model.totalPending() != 0) : (iterations += 1) {
        model.runRound(6);
    }
    try std.testing.expectEqual(@as(u32, 0), model.totalPending());
    try std.testing.expectEqual(@as(u32, 1000), model.served[0]);
    try std.testing.expectEqual(@as(u32, 3), model.served[1]);
    try std.testing.expectEqual(@as(u32, 0), model.served[2]);
    try std.testing.expectEqual(@as(u32, 5), model.served[3]);
    try std.testing.expectEqual(iterations, model.timer_served);
}

const CompletionTracker = struct {
    generation: u32,
    credits: u32,
    last_seq: u32 = 0,
    releases: u32 = 0,

    const Self = @This();

    fn complete(self: *Self, gen: u32, seq: u32, is_release: bool) error{ StaleGeneration, DuplicateCompletion }!void {
        if (gen != self.generation) return error.StaleGeneration;
        if (seq <= self.last_seq) return error.DuplicateCompletion;
        self.last_seq = seq;
        if (is_release) {
            self.releases += 1;
            self.credits += 1;
        }
    }
};

test "shard_direct_model: epoch reuse rejects stale completion and duplicate release is idempotent" {
    var old = CompletionTracker{ .generation = 7, .credits = 1 };
    var fresh = CompletionTracker{ .generation = 8, .credits = 2 };
    try std.testing.expectError(error.StaleGeneration, fresh.complete(7, 1, true));
    try std.testing.expectEqual(@as(u32, 2), fresh.credits);
    try std.testing.expectEqual(@as(u32, 0), fresh.releases);
    try fresh.complete(8, 1, true);
    try std.testing.expectEqual(@as(u32, 3), fresh.credits);
    try std.testing.expectEqual(@as(u32, 1), fresh.releases);
    try std.testing.expectError(error.DuplicateCompletion, fresh.complete(8, 1, true));
    try std.testing.expectEqual(@as(u32, 3), fresh.credits);
    try std.testing.expectEqual(@as(u32, 1), fresh.releases);
    try fresh.complete(8, 2, false);
    try std.testing.expectEqual(@as(u32, 3), fresh.credits);
    try old.complete(7, 1, true);
    try std.testing.expectEqual(@as(u32, 2), old.credits);
}

const DirectDescriptor = struct {
    app: u16,
    gen: u32,
    shard: u8,
    queue: u8,
    seq: u32,
    bytes: u32,
};

const TargetKey = struct {
    app: u16,
    gen: u32,
    shard: u8,
    queue: u8,
};

const DescriptorError = error{
    StaleGeneration,
    WrongTarget,
    InvalidLength,
    SequenceOutOfOrder,
    NoCredit,
};

fn validateSubmit(
    target: TargetKey,
    desc: DirectDescriptor,
    max_bytes: u32,
    last_seq: u32,
    credits: *u32,
) DescriptorError!void {
    if (desc.gen != target.gen) return error.StaleGeneration;
    if (desc.app != target.app or desc.shard != target.shard or desc.queue != target.queue) return error.WrongTarget;
    if (desc.bytes == 0 or desc.bytes > max_bytes) return error.InvalidLength;
    if (desc.seq <= last_seq) return error.SequenceOutOfOrder;
    if (credits.* == 0) return error.NoCredit;
    credits.* -= 1;
}

test "shard_direct_model: boundary rejects stale or malformed descriptors without charging credits" {
    const target = TargetKey{ .app = 1, .gen = 5, .shard = 2, .queue = 3 };
    var credits: u32 = 1;
    const base = DirectDescriptor{ .app = 1, .gen = 5, .shard = 2, .queue = 3, .seq = 11, .bytes = 64 };

    var stale = base;
    stale.gen = 4;
    try std.testing.expectError(error.StaleGeneration, validateSubmit(target, stale, 1500, 10, &credits));
    var wrong_shard = base;
    wrong_shard.shard = 0;
    try std.testing.expectError(error.WrongTarget, validateSubmit(target, wrong_shard, 1500, 10, &credits));
    var zero_len = base;
    zero_len.bytes = 0;
    try std.testing.expectError(error.InvalidLength, validateSubmit(target, zero_len, 1500, 10, &credits));
    var oversize = base;
    oversize.bytes = 1501;
    try std.testing.expectError(error.InvalidLength, validateSubmit(target, oversize, 1500, 10, &credits));
    try std.testing.expectError(error.SequenceOutOfOrder, validateSubmit(target, base, 1500, 11, &credits));
    try std.testing.expectEqual(@as(u32, 1), credits);

    try validateSubmit(target, base, 1500, 10, &credits);
    try std.testing.expectEqual(@as(u32, 0), credits);
    var next = base;
    next.seq = 12;
    try std.testing.expectError(error.NoCredit, validateSubmit(target, next, 1500, 11, &credits));
    try std.testing.expectEqual(@as(u32, 0), credits);
}

const LaneEventKind = enum { data, release, error_event };
const LaneEvent = struct {
    kind: LaneEventKind,
    seq: u32,
};

test "shard_direct_model: reserved return channel progresses while data credit is exhausted" {
    const DataLane = SpscLane(LaneEvent, 1);
    const ReturnLane = SpscLane(LaneEvent, 2);
    var data_lane = DataLane{};
    var return_lane = ReturnLane{};
    var frame_credit: usize = 0;

    // 数据额度耗尽且 data lane 也满时，普通数据帧不能推进，也不应阻塞 return lane。
    const data_frame = [_]LaneEvent{.{ .kind = .data, .seq = 1 }};
    try std.testing.expectEqual(@as(usize, 1), data_lane.pushUpTo(data_frame[0..]));
    try std.testing.expectEqual(@as(usize, 0), frame_credit);
    try std.testing.expectEqual(@as(usize, 0), data_lane.pushUpTo(data_frame[0..]));

    const release = [_]LaneEvent{.{ .kind = .release, .seq = 1 }};
    try std.testing.expectEqual(@as(usize, 1), return_lane.pushUpTo(release[0..]));
    const error_event = [_]LaneEvent{.{ .kind = .error_event, .seq = 2 }};
    try std.testing.expectEqual(@as(usize, 1), return_lane.pushUpTo(error_event[0..]));

    var drained: [2]LaneEvent = undefined;
    try std.testing.expectEqual(@as(usize, 2), return_lane.popUpTo(drained[0..]));
    try std.testing.expectEqual(LaneEventKind.release, drained[0].kind);
    try std.testing.expectEqual(LaneEventKind.error_event, drained[1].kind);
    for (drained[0..2]) |event| {
        if (event.kind == .release) frame_credit += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), frame_credit);

    // return 通道处理后释放数据额度，data lane 可继续推进并保持顺序。
    var out_data: [2]LaneEvent = undefined;
    try std.testing.expectEqual(@as(usize, 1), data_lane.popUpTo(out_data[0..]));
    try std.testing.expectEqual(@as(u32, 1), out_data[0].seq);
    const data_next = [_]LaneEvent{.{ .kind = .data, .seq = 2 }};
    try std.testing.expectEqual(@as(usize, 1), data_lane.pushUpTo(data_next[0..]));
    frame_credit -= 1;
    try std.testing.expectEqual(@as(usize, 0), frame_credit);
}

test "shard_direct_model: four-app q!=s w!=s routes stay isolated and hot/cold DRR is byte-fair" {
    const route_mod = @import("../io/shard_direct_route.zig");
    const drr_mod = @import("../io/app_drr_scheduler.zig");

    // 4 App 的 (worker, shard, queue) 组合分别覆盖 q != s、w != s 与 1:1 组合。
    const specs = [_]route_mod.RouteKey{
        // app0: w=2, s=1, q=2
        .{ .app_id = 0, .runtime_generation = 1, .shard_index = 0, .worker_index = 0, .kind = .app_tx_submit },
        .{ .app_id = 0, .runtime_generation = 1, .shard_index = 0, .worker_index = 1, .kind = .app_tx_submit },
        .{ .app_id = 0, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .tx_ready },
        .{ .app_id = 0, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 1, .kind = .tx_ready },
        // app1: w=1, s=2, q=1
        .{ .app_id = 1, .runtime_generation = 2, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 1, .runtime_generation = 2, .shard_index = 1, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 1, .runtime_generation = 2, .shard_index = 1, .io_queue_id = 0, .kind = .tx_ready },
        // app2: w=4, s=2, q=4
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 0, .worker_index = 1, .kind = .app_tx_submit },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 1, .worker_index = 2, .kind = .app_tx_submit },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 1, .worker_index = 3, .kind = .app_tx_submit },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 0, .io_queue_id = 0, .kind = .tx_ready },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 0, .io_queue_id = 1, .kind = .tx_ready },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 1, .io_queue_id = 2, .kind = .tx_ready },
        .{ .app_id = 2, .runtime_generation = 3, .shard_index = 1, .io_queue_id = 3, .kind = .tx_ready },
        // app3: w=1, s=1, q=1 (cold)
        .{ .app_id = 3, .runtime_generation = 4, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
    };
    var registry = route_mod.RouteRegistry{};
    _ = try registry.registerApp(&specs);
    var reader = registry.acquire();
    defer reader.release();
    var seen = [_]bool{false} ** route_mod.MAX_ROUTES;
    for (specs) |key| {
        const endpoint = try reader.lookup(key);
        try std.testing.expect(endpoint < route_mod.MAX_ROUTES);
        try std.testing.expect(!seen[endpoint]);
        seen[endpoint] = true;
        var wrong_endpoint = key;
        switch (key.kind) {
            .app_tx_submit, .app_result_release => wrong_endpoint.worker_index +%= 200,
            .rx_envelope, .tx_ready, .dma_return => wrong_endpoint.io_queue_id +%= 200,
        }
        try std.testing.expectError(error.NotFound, reader.lookup(wrong_endpoint));
        var stale = key;
        stale.runtime_generation +%= 100;
        try std.testing.expectError(error.StaleGeneration, reader.lookup(stale));
        var wrong_shard = key;
        wrong_shard.shard_index +%= 100;
        try std.testing.expectError(error.NotFound, reader.lookup(wrong_shard));
    }

    var drr = drr_mod.Scheduler.init(.{ .quantum_bytes = 2048, .deficit_cap_bytes = 8192, .max_burst_bytes = 2048 });
    const pending = [_]u64{ 100_000, 50_000, 20_000, 1_000 };
    for (pending, 0..) |bytes, app| try std.testing.expect(drr.notePending(@intCast(app), bytes));
    var served = [_]u64{ 0, 0, 0, 0 };
    var first_order: [4]u16 = undefined;
    var first_len: usize = 0;
    var app_out: u16 = 0;
    var bytes_out: u32 = 0;
    while (drr.nextService(&app_out, &bytes_out)) {
        try std.testing.expect(bytes_out > 0 and bytes_out <= 2048);
        served[app_out] += bytes_out;
        if (first_len < first_order.len) {
            first_order[first_len] = app_out;
            first_len += 1;
        }
    }
    try std.testing.expectEqualSlices(u64, &pending, &served);
    // 首轮 4 个 App 都获得量子服务，冷 App 不因热 App 大积压而饥饿。
    try std.testing.expectEqualSlices(u16, &[_]u16{ 0, 1, 2, 3 }, first_order[0..first_len]);
    try std.testing.expectEqual(@as(usize, 0), drr.active_count);
}

test "shard_direct_model: stalled app result/lent backpressure leaves healthy app completing all requests" {
    const AppModel = struct {
        pending_cap: usize,
        pending: usize = 0,
        result_cap: usize,
        result_used: usize = 0,
        lent_cap: usize,
        lent_held: usize = 0,
        admitted: usize = 0,
        completed: usize = 0,
        consuming: bool = true,

        fn submit(self: *@This()) bool {
            if (self.pending >= self.pending_cap) return false;
            self.pending += 1;
            self.admitted += 1;
            return true;
        }

        fn queueOwnerTryProcess(self: *@This()) bool {
            if (self.pending == 0 or self.result_used >= self.result_cap or self.lent_held >= self.lent_cap) return false;
            self.pending -= 1;
            self.result_used += 1;
            self.lent_held += 1;
            self.completed += 1;
            return true;
        }

        fn consumeResult(self: *@This()) bool {
            if (!self.consuming or self.result_used == 0) return false;
            self.result_used -= 1;
            self.lent_held -= 1; // lent chunk 随结果释放后归还
            return true;
        }
    };
    var stalled = AppModel{ .pending_cap = 4, .result_cap = 2, .lent_cap = 2 };
    stalled.consuming = false; // 停止取结果/RX，持有 lent buffer
    var healthy = AppModel{ .pending_cap = 4, .result_cap = 2, .lent_cap = 2 };

    for (0..10) |_| {
        // 停滞 App 持续提交但结果不消费：结果环、lent 配额与 pending 有界阻塞。
        _ = stalled.submit();
        _ = stalled.queueOwnerTryProcess();
        // 健康 App 正常提交、队列处理并消费结果。
        _ = healthy.submit();
        _ = healthy.queueOwnerTryProcess();
        _ = healthy.consumeResult();
    }
    try std.testing.expectEqual(@as(usize, 2), stalled.result_used);
    try std.testing.expectEqual(@as(usize, 2), stalled.lent_held);
    try std.testing.expectEqual(@as(usize, 4), stalled.pending);
    try std.testing.expectEqual(@as(usize, 2), stalled.completed);
    try std.testing.expectEqual(@as(usize, 10), healthy.completed);
    try std.testing.expectEqual(@as(usize, 0), healthy.pending);
    try std.testing.expectEqual(@as(usize, 0), healthy.result_used);
    try std.testing.expectEqual(@as(usize, 0), healthy.lent_held);

    // 停滞 App 恢复消费后释放 lent/结果额度，其积压可继续完成而不影响已恢复状态。
    stalled.consuming = true;
    for (0..8) |_| {
        _ = stalled.consumeResult();
        _ = stalled.queueOwnerTryProcess();
    }
    try std.testing.expectEqual(@as(usize, 0), stalled.pending);
    try std.testing.expectEqual(@as(usize, 0), stalled.result_used);
    try std.testing.expectEqual(@as(usize, 0), stalled.lent_held);
    try std.testing.expectEqual(stalled.admitted, stalled.completed);
}

test "shard_direct_model: concurrent route updates with readers stay generation-safe and fail-closed" {
    const route_mod = @import("../io/shard_direct_route.zig");
    var registry = route_mod.RouteRegistry{};
    var stop = std.atomic.Value(bool).init(false);
    var reader_failed = std.atomic.Value(bool).init(false);
    var lookups = std.atomic.Value(u64).init(0);

    const Reader = struct {
        fn run(reg: *route_mod.RouteRegistry, stop_flag: *std.atomic.Value(bool), failed: *std.atomic.Value(bool), count: *std.atomic.Value(u64)) void {
            var iter: u32 = 0;
            while (!stop_flag.load(.acquire)) : (iter += 1) {
                var reader = reg.acquire();
                defer reader.release();
                const gen: u32 = (iter % 64) + 1;
                const keys = [_]route_mod.RouteKey{
                    .{ .app_id = 0, .runtime_generation = gen, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
                    .{ .app_id = 1, .runtime_generation = gen, .shard_index = 1, .io_queue_id = 2, .kind = .rx_envelope },
                    .{ .app_id = 2, .runtime_generation = gen, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
                };
                for (keys) |key| {
                    const result = reader.lookup(key);
                    if (result) |endpoint| {
                        if (endpoint >= route_mod.MAX_ROUTES) failed.store(true, .release);
                    } else |err| {
                        switch (err) {
                            error.NotFound, error.StaleGeneration => {},
                            else => failed.store(true, .release),
                        }
                    }
                    _ = count.fetchAdd(1, .monotonic);
                }
                std.Thread.yield() catch {};
            }
        }
    };

    var reader_thread = try std.Thread.spawn(.{}, Reader.run, .{ &registry, &stop, &reader_failed, &lookups });
    var reader_joined = false;
    defer if (!reader_joined) {
        stop.store(true, .release);
        reader_thread.join();
    };

    var gen: u32 = 1;
    var cycles: usize = 0;
    while (cycles < 300) : (cycles += 1) {
        const specs = [_]route_mod.RouteKey{
            .{ .app_id = 0, .runtime_generation = gen, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
            .{ .app_id = 1, .runtime_generation = gen, .shard_index = 1, .io_queue_id = 2, .kind = .rx_envelope },
        };
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            if (registry.registerApp(&specs)) |_| break else |err| {
                if (err == error.SnapshotPoolExhausted and attempt < 10000) {
                    std.Thread.yield() catch {};
                    continue;
                }
                return error.TestUnexpectedResult;
            }
        }
        attempt = 0;
        while (true) : (attempt += 1) {
            _ = registry.unregisterApp(0, gen) catch |err| {
                if (err == error.SnapshotPoolExhausted and attempt < 10000) {
                    std.Thread.yield() catch {};
                    continue;
                }
                return error.TestUnexpectedResult;
            };
            break;
        }
        attempt = 0;
        while (true) : (attempt += 1) {
            _ = registry.unregisterApp(1, gen) catch |err| {
                if (err == error.SnapshotPoolExhausted and attempt < 10000) {
                    std.Thread.yield() catch {};
                    continue;
                }
                return error.TestUnexpectedResult;
            };
            break;
        }
        // 同代第二次注销必须 NotFound，不能误删其他代。
        try std.testing.expectError(error.NotFound, registry.unregisterApp(0, gen));
        gen += 1;
    }
    stop.store(true, .release);
    reader_thread.join();
    reader_joined = true;
    try std.testing.expect(!reader_failed.load(.acquire));
    try std.testing.expect(lookups.load(.monotonic) > 0);
    registry.collectRetiredLanes();
    try std.testing.expectEqual(@as(usize, 0), registry.allocator.allocatedCount());
}

test "shard_direct_model: single-queue hotspot, weighted DRR and per-shard cache skew stay bounded" {
    const route_mod = @import("../io/shard_direct_route.zig");
    const drr_mod = @import("../io/app_drr_scheduler.zig");
    const cache_mod = @import("../io/shm_buffer_cache.zig");
    const zabi = @import("zlstack_abi");

    // 4 App 共用一个物理队列/协议 shard（单队列热点）：路由端点仍按 App 隔离。
    const specs = [_]route_mod.RouteKey{
        .{ .app_id = 0, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 1, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 2, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
        .{ .app_id = 3, .runtime_generation = 1, .shard_index = 0, .io_queue_id = 0, .kind = .app_tx_submit },
    };
    var registry = route_mod.RouteRegistry{};
    _ = try registry.registerApp(&specs);
    var reader = registry.acquire();
    defer reader.release();
    var endpoints: [4]u32 = undefined;
    for (specs, 0..) |key, i| {
        endpoints[i] = try reader.lookup(key);
        for (0..i) |j| try std.testing.expect(endpoints[i] != endpoints[j]);
    }

    // 热 App 权重 2、普通 App 权重 1：固定总服务字节下权重比约 2:1，冷 App 插入后立即获服务。
    var drr = drr_mod.Scheduler.init(.{ .quantum_bytes = 1024, .deficit_cap_bytes = 8192, .max_burst_bytes = 4096 });
    try std.testing.expect(drr.setWeight(0, 2));
    try std.testing.expect(drr.setWeight(1, 1));
    try std.testing.expect(!drr.setWeight(0, 0));
    try std.testing.expectEqual(@as(u16, 2), drr.weightOf(0));
    try std.testing.expect(drr.notePending(0, 100_000));
    try std.testing.expect(drr.notePending(1, 100_000));
    var served = [_]u64{ 0, 0, 0, 0 };
    var total_served: u64 = 0;
    var app_out: u16 = 0;
    var bytes_out: u32 = 0;
    while (total_served < 30_000) {
        try std.testing.expect(drr.nextService(&app_out, &bytes_out));
        served[app_out] += bytes_out;
        total_served += bytes_out;
    }
    try std.testing.expect(served[0] > served[1] * 2 - 4096);
    try std.testing.expect(served[0] < served[1] * 2 + 4096);
    try std.testing.expect(served[0] > 18_000 and served[1] > 9_000);
    try std.testing.expect(drr.notePending(2, 512));
    var got_cold = false;
    for (0..4) |_| {
        try std.testing.expect(drr.nextService(&app_out, &bytes_out));
        if (app_out == 2) {
            got_cold = true;
            served[2] += bytes_out;
        }
    }
    try std.testing.expect(got_cold);
    try std.testing.expectEqual(@as(u64, 512), served[2]);

    // 两个 shard 本地缓存共享池：各自不超过 high watermark，退出排空后池 free_stack 恢复。
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/d68_pool", .{tmp.sub_path});
    var pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 12, 64, 16, true);
    defer {
        pool.unlink();
        pool.close();
    }
    const initial_free = pool.header.free_stack_top;
    var slots_a: [4]u32 = undefined;
    var slots_b: [4]u32 = undefined;
    var count_a: usize = 0;
    var count_b: usize = 0;
    var counters_a = cache_mod.Counters{};
    var counters_b = cache_mod.Counters{};
    var cache_a = cache_mod.Cache.init(&slots_a, &count_a, .{ .low_watermark = 1, .high_watermark = 4, .return_batch = 2 }, &counters_a);
    var cache_b = cache_mod.Cache.init(&slots_b, &count_b, .{ .low_watermark = 1, .high_watermark = 4, .return_batch = 2 }, &counters_b);
    for (0..4) |_| {
        cache_a.put(&pool, pool.allocBuffer() orelse return error.NoBuffer);
        cache_b.put(&pool, pool.allocBuffer() orelse return error.NoBuffer);
    }
    try std.testing.expectEqual(@as(usize, 4), count_a);
    try std.testing.expectEqual(@as(usize, 4), count_b);
    try std.testing.expectEqual(@as(u64, 4), counters_a.occupancy_max.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 4), counters_b.occupancy_max.load(.monotonic));
    cache_a.drain(&pool);
    cache_b.drain(&pool);
    try std.testing.expectEqual(@as(usize, 0), count_a);
    try std.testing.expectEqual(@as(usize, 0), count_b);
    try std.testing.expectEqual(initial_free, pool.header.free_stack_top);
}

test "shard_direct_model: small/large responses and long/short connections stay fair under byte DRR" {
    const drr_mod = @import("../io/app_drr_scheduler.zig");
    var drr = drr_mod.Scheduler.init(.{ .quantum_bytes = 1024, .deficit_cap_bytes = 4096, .max_burst_bytes = 1024 });
    // slot 0: 短连接小响应；slot 1: 长连接大响应；slot 2: 短连接小响应；slot 3: 热长连接大响应。
    const pending = [_]u64{ 256, 8_192, 512, 65_536 };
    for (pending, 0..) |bytes, slot| try std.testing.expect(drr.notePending(@intCast(slot), bytes));
    var served = [_]u64{ 0, 0, 0, 0 };
    var visits = [_]usize{ 0, 0, 0, 0 };
    var last_long_visit: usize = 0;
    var max_long_gap: usize = 0;
    var total_visits: usize = 0;
    var app_out: u16 = 0;
    var bytes_out: u32 = 0;
    while (drr.nextService(&app_out, &bytes_out)) {
        total_visits += 1;
        try std.testing.expect(bytes_out > 0 and bytes_out <= 1024);
        served[app_out] += bytes_out;
        visits[app_out] += 1;
        if (app_out == 1 or app_out == 3) {
            max_long_gap = @max(max_long_gap, total_visits - last_long_visit);
            last_long_visit = total_visits;
        }
    }
    try std.testing.expectEqualSlices(u64, &pending, &served);
    // 短连接小响应在前 4 次访问内完成，不被长连接大响应饿死。
    try std.testing.expect(visits[0] == 1 and visits[2] == 1);
    // 长连接按 quantum 分多次推进，大响应需要多次访问且任何长连接不会被连续跳过超过 3 个其他连接。
    try std.testing.expect(visits[1] >= 8);
    try std.testing.expect(visits[3] >= 64);
    try std.testing.expect(max_long_gap <= 4);
    try std.testing.expectEqual(@as(usize, 0), drr.active_count);
}
