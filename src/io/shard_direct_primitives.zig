//! P2 基础原语预实现：SPSC 有界环、独立 credit 与 sequence+armed 唤醒握手。
//! 尚未接入生产数据路径；待 P1 契约冻结与 P3 集成步骤后使用。

const std = @import("std");

pub fn SpscRing(comptime T: type, comptime capacity: usize) type {
    comptime if (capacity == 0 or (capacity & (capacity - 1)) != 0) {
        @compileError("SpscRing capacity must be a power of two");
    };
    return struct {
        const Self = @This();
        const mask = capacity - 1;

        entries: [capacity]T = undefined,
        head: std.atomic.Value(usize) align(64) = .init(0),
        tail: std.atomic.Value(usize) align(64) = .init(0),

        comptime {
            if (@offsetOf(Self, "head") / 64 == @offsetOf(Self, "tail") / 64) {
                @compileError("SpscRing head/tail must occupy distinct cache lines");
            }
        }

        pub fn push(self: *Self, item: T) bool {
            const tail = self.tail.load(.monotonic);
            const head = self.head.load(.acquire);
            if (tail -% head >= capacity) return false;
            self.entries[tail & mask] = item;
            self.tail.store(tail +% 1, .release);
            return true;
        }

        pub fn pop(self: *Self) ?T {
            const head = self.head.load(.monotonic);
            const tail = self.tail.load(.acquire);
            if (head == tail) return null;
            const item = self.entries[head & mask];
            self.head.store(head +% 1, .release);
            return item;
        }

        /// 批量提交：返回实际接受条数，所有条目只做一次 release 发布。
        pub fn pushBatch(self: *Self, items: []const T) usize {
            const tail = self.tail.load(.monotonic);
            const head = self.head.load(.acquire);
            const used = @min(tail -% head, capacity);
            const free = capacity - used;
            const count = @min(items.len, free);
            if (count == 0) return 0;
            for (items[0..count], 0..) |item, i| {
                self.entries[(tail +% i) & mask] = item;
            }
            self.tail.store(tail +% count, .release);
            return count;
        }

        /// 批量消费：返回实际取出的条数，所有条目只做一次 release 发布。
        pub fn popBatch(self: *Self, out: []T) usize {
            const head = self.head.load(.monotonic);
            const tail = self.tail.load(.acquire);
            const used = @min(tail -% head, capacity);
            const count = @min(out.len, used);
            if (count == 0) return 0;
            for (0..count) |i| {
                out[i] = self.entries[(head +% i) & mask];
            }
            self.head.store(head +% count, .release);
            return count;
        }

        pub fn depth(self: *const Self) usize {
            const tail = self.tail.load(.acquire);
            const head = self.head.load(.acquire);
            return @min(tail -% head, capacity);
        }

        pub fn isFull(self: *const Self) bool {
            return self.depth() >= capacity;
        }
    };
}

pub const CreditCounter = struct {
    limit: u64,
    used: std.atomic.Value(u64) = .init(0),

    const Self = @This();

    pub const Error = error{OverRelease};

    pub fn init(limit: u64) Self {
        return .{ .limit = limit };
    }

    pub fn tryTake(self: *Self, amount: u64) bool {
        if (amount > self.limit) return false;
        var current = self.used.load(.monotonic);
        while (true) {
            if (current > self.limit or amount > self.limit - current) return false;
            if (self.used.cmpxchgWeak(current, current + amount, .acq_rel, .monotonic)) |actual| {
                current = actual;
                continue;
            }
            return true;
        }
    }

    pub fn release(self: *Self, amount: u64) Error!void {
        var current = self.used.load(.monotonic);
        while (true) {
            if (current < amount) return error.OverRelease;
            if (self.used.cmpxchgWeak(current, current - amount, .acq_rel, .monotonic)) |actual| {
                current = actual;
                continue;
            }
            return;
        }
    }

    pub fn usedValue(self: *const Self) u64 {
        return self.used.load(.acquire);
    }

    pub fn available(self: *const Self) u64 {
        const value = self.usedValue();
        return if (value >= self.limit) 0 else self.limit - value;
    }
};

pub const ChannelCreditLimits = struct {
    requests: u64 = 256,
    results: u64 = 256,
    data_frames: u64 = 512,
    active_frames: u64 = 64,
    bytes: u64 = 4 * 1024 * 1024,
};

/// 通道级多轴 credit：请求/结果槽、数据帧、主动输出保留帧、字节额度。
/// 请求准入先预留结果槽，帧提交同时预留帧与字节；失败时回滚已占用部分。
pub const ChannelCredits = struct {
    requests: CreditCounter,
    results: CreditCounter,
    data_frames: CreditCounter,
    active_frames: CreditCounter,
    bytes: CreditCounter,

    const Self = @This();
    pub const Error = error{OverRelease};

    pub fn init(limits: ChannelCreditLimits) Self {
        return .{
            .requests = CreditCounter.init(limits.requests),
            .results = CreditCounter.init(limits.results),
            .data_frames = CreditCounter.init(limits.data_frames),
            .active_frames = CreditCounter.init(limits.active_frames),
            .bytes = CreditCounter.init(limits.bytes),
        };
    }

    pub fn reserveRequest(self: *Self, result_slots: u64) bool {
        if (!self.results.tryTake(result_slots)) return false;
        if (!self.requests.tryTake(1)) {
            self.results.release(result_slots) catch return false;
            return false;
        }
        return true;
    }

    pub fn releaseRequest(self: *Self, result_slots: u64) Error!void {
        try self.requests.release(1);
        try self.results.release(result_slots);
    }

    pub fn releaseResult(self: *Self, result_slots: u64) Error!void {
        try self.results.release(result_slots);
    }

    pub fn takeDataFrame(self: *Self, payload_bytes: u64) bool {
        if (!self.data_frames.tryTake(1)) return false;
        if (!self.bytes.tryTake(payload_bytes)) {
            self.data_frames.release(1) catch return false;
            return false;
        }
        return true;
    }

    pub fn returnDataFrame(self: *Self, payload_bytes: u64) Error!void {
        try self.data_frames.release(1);
        try self.bytes.release(payload_bytes);
    }

    pub fn takeActiveFrame(self: *Self) bool {
        return self.active_frames.tryTake(1);
    }

    pub fn returnActiveFrame(self: *Self) Error!void {
        try self.active_frames.release(1);
    }
};

pub const LaneSchedulerConfig = struct {
    packets: u32 = 64,
    bytes: u32 = 256 * 1024,
    time_ns: u64 = 200_000,
    reserved_packets: u32 = 8,
    reserved_bytes: u32 = 16 * 1024,
};

/// 单轮调度：数据预算与保留控制预算分离，active-lane 轮转由 ActiveLaneMask 提供。
pub const LaneScheduler = struct {
    active: ActiveLaneMask = .{},
    data_budget: BudgetWindow = undefined,
    control_budget: BudgetWindow = undefined,

    const Self = @This();

    pub fn beginRound(self: *Self, config: LaneSchedulerConfig, now_ns: u64) void {
        const reserved_packets = @min(config.reserved_packets, config.packets);
        const reserved_bytes = @min(config.reserved_bytes, config.bytes);
        self.data_budget = BudgetWindow.init(
            config.packets - reserved_packets,
            config.bytes - reserved_bytes,
            config.time_ns,
            now_ns,
        );
        self.control_budget = BudgetWindow.init(
            reserved_packets,
            reserved_bytes,
            config.time_ns,
            now_ns,
        );
    }

    pub fn nextLane(self: *Self) ?usize {
        return self.active.next();
    }

    pub fn tryChargeControl(self: *Self, packets: u32, bytes: u32, now_ns: u64) bool {
        return self.control_budget.tryCharge(packets, bytes, now_ns);
    }

    pub fn tryChargeData(self: *Self, packets: u32, bytes: u32, now_ns: u64) bool {
        return self.data_budget.tryCharge(packets, bytes, now_ns);
    }

    pub fn dataExhausted(self: *const Self, now_ns: u64) bool {
        return self.data_budget.exhausted(now_ns);
    }
};

/// 有界唤醒握手：消费者先 observe，再检查/登记 armed，随后 futex wait。
/// 生产者发布工作后调用 notify；若消费者已 armed，则原子清除 armed 并唤醒。
pub const WakeGate = struct {
    seq: std.atomic.Value(u32) align(64) = .init(0),
    armed: std.atomic.Value(bool) align(64) = .init(false),

    const Self = @This();

    pub fn observe(self: *const Self) u32 {
        return self.seq.load(.acquire);
    }

    /// 在观察者完成工作队列复查后登记 armed。若期间 notify 已推进序号则返回 false，
    /// 调用方不得睡眠而应重新检查工作。
    pub fn arm(self: *Self, observed: u32) bool {
        self.armed.store(true, .seq_cst);
        if (self.seq.load(.acquire) != observed) {
            self.armed.store(false, .release);
            return false;
        }
        return true;
    }

    pub fn disarm(self: *Self) void {
        self.armed.store(false, .release);
    }

    pub fn isArmed(self: *const Self) bool {
        return self.armed.load(.acquire);
    }

    pub fn notify(self: *Self) void {
        _ = self.seq.fetchAdd(1, .release);
        if (self.armed.swap(false, .acq_rel)) {
            _ = std.os.linux.futex(
                @ptrCast(&self.seq.raw),
                .{ .cmd = .WAKE, .private = true },
                1,
                .{ .val2 = 0 },
                null,
                0,
            );
        }
    }

    /// 等待序号变化；timeout_ns>0 时为有界等待。调用方须在返回后重新检查工作队列。
    pub fn wait(self: *Self, observed: u32, timeout_ns: u64) void {
        var timeout = std.os.linux.timespec{
            .sec = @intCast(timeout_ns / std.time.ns_per_s),
            .nsec = @intCast(timeout_ns % std.time.ns_per_s),
        };
        _ = std.os.linux.futex(
            @ptrCast(&self.seq.raw),
            .{ .cmd = .WAIT, .private = true },
            observed,
            .{ .timeout = &timeout },
            null,
            0,
        );
    }
};

/// 64 槽位以内的 active-lane 就绪位图与轮转游标，用于有界公平调度。
pub const ActiveLaneMask = struct {
    mask: std.atomic.Value(u64) = .init(0),
    cursor: std.atomic.Value(u32) = .init(0),

    const Self = @This();

    pub fn setActive(self: *Self, lane: usize, active: bool) void {
        if (lane >= 64) return;
        const bit = @as(u64, 1) << @intCast(lane);
        if (active) {
            _ = self.mask.fetchOr(bit, .acq_rel);
        } else {
            _ = self.mask.fetchAnd(~bit, .acq_rel);
        }
    }

    pub fn next(self: *Self) ?usize {
        const bits = self.mask.load(.acquire);
        if (bits == 0) return null;
        const start = self.cursor.load(.monotonic) & 63;
        var offset: usize = 0;
        while (offset < 64) : (offset += 1) {
            const lane = (start + offset) & 63;
            const bit = @as(u64, 1) << @intCast(lane);
            if ((bits & bit) != 0) {
                self.cursor.store(@intCast((lane + 1) & 63), .release);
                return lane;
            }
        }
        return null;
    }

    pub fn activeCount(self: *const Self) usize {
        return @popCount(self.mask.load(.acquire));
    }
};

/// 单轮多维预算：包数、字节数与时间三轴上界；保留预算由调用方独立核算。
pub const BudgetWindow = struct {
    max_packets: u32,
    max_bytes: u32,
    max_time_ns: u64,
    packets: u32 = 0,
    bytes: u32 = 0,
    start_ns: u64,

    const Self = @This();

    pub fn init(max_packets: u32, max_bytes: u32, max_time_ns: u64, start_ns: u64) Self {
        return .{
            .max_packets = max_packets,
            .max_bytes = max_bytes,
            .max_time_ns = max_time_ns,
            .start_ns = start_ns,
        };
    }

    pub fn exhausted(self: *const Self, now_ns: u64) bool {
        return self.packets >= self.max_packets or
            self.bytes >= self.max_bytes or
            (now_ns > self.start_ns and now_ns - self.start_ns >= self.max_time_ns);
    }

    pub fn tryCharge(self: *Self, packets: u32, bytes: u32, now_ns: u64) bool {
        if (self.exhausted(now_ns)) return false;
        if (packets > self.max_packets - self.packets) return false;
        if (bytes > self.max_bytes - self.bytes) return false;
        self.packets += packets;
        self.bytes += bytes;
        return true;
    }
};

test "shard_direct_primitives: spsc ring batch wrap and bounded backpressure" {
    var ring = SpscRing(u32, 4){};
    const first = [_]u32{ 1, 2, 3, 4, 5 };
    try std.testing.expectEqual(@as(usize, 4), ring.pushBatch(first[0..]));
    try std.testing.expect(ring.isFull());
    try std.testing.expect(!ring.push(6));

    var out: [2]u32 = undefined;
    try std.testing.expectEqual(@as(usize, 2), ring.popBatch(out[0..]));
    try std.testing.expectEqual(@as(u32, 1), out[0]);
    try std.testing.expectEqual(@as(u32, 2), out[1]);

    const more = [_]u32{ 5, 6 };
    try std.testing.expectEqual(@as(usize, 2), ring.pushBatch(more[0..]));
    var rest: [4]u32 = undefined;
    try std.testing.expectEqual(@as(usize, 4), ring.popBatch(rest[0..]));
    try std.testing.expectEqual(@as(u32, 3), rest[0]);
    try std.testing.expectEqual(@as(u32, 4), rest[1]);
    try std.testing.expectEqual(@as(u32, 5), rest[2]);
    try std.testing.expectEqual(@as(u32, 6), rest[3]);
    try std.testing.expectEqual(@as(usize, 0), ring.depth());
}

test "shard_direct_primitives: spsc ring cross-thread order under bounded pressure" {
    const total: u32 = 20000;
    var ring = SpscRing(u32, 16){};
    const Producer = struct {
        fn run(r: *SpscRing(u32, 16), count: u32) void {
            var value: u32 = 0;
            while (value < count) {
                if (r.push(value)) {
                    value += 1;
                } else {
                    std.atomic.spinLoopHint();
                }
            }
        }
    };
    const Consumer = struct {
        fn run(r: *SpscRing(u32, 16), ok: *std.atomic.Value(bool), count: u32) void {
            var expected: u32 = 0;
            while (expected < count) {
                if (r.pop()) |value| {
                    if (value != expected) ok.store(false, .release);
                    expected += 1;
                } else {
                    std.atomic.spinLoopHint();
                }
            }
        }
    };
    var ok = std.atomic.Value(bool).init(true);
    const producer = try std.Thread.spawn(.{}, Producer.run, .{ &ring, total });
    const consumer = try std.Thread.spawn(.{}, Consumer.run, .{ &ring, &ok, total });
    producer.join();
    consumer.join();
    try std.testing.expect(ok.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), ring.depth());
}

test "shard_direct_primitives: credit counter preserves quota and rejects over-release" {
    var credits = CreditCounter.init(3);
    try std.testing.expect(credits.tryTake(2));
    try std.testing.expectEqual(@as(u64, 1), credits.available());
    try std.testing.expect(!credits.tryTake(2));
    try std.testing.expectEqual(@as(u64, 2), credits.usedValue());
    try credits.release(1);
    try std.testing.expect(credits.tryTake(2));
    try std.testing.expectEqual(@as(u64, 3), credits.usedValue());
    try std.testing.expectEqual(@as(u64, 0), credits.available());
    try credits.release(3);
    try std.testing.expectError(error.OverRelease, credits.release(1));
    try std.testing.expectEqual(@as(u64, 0), credits.usedValue());
}

test "shard_direct_primitives: channel credits compose request result frame byte axes with rollback" {
    var credits = ChannelCredits.init(.{
        .requests = 2,
        .results = 2,
        .data_frames = 2,
        .active_frames = 1,
        .bytes = 100,
    });
    try std.testing.expect(credits.reserveRequest(1));
    try std.testing.expect(!credits.reserveRequest(2)); // 结果槽不足，请求额度不变
    try std.testing.expectEqual(@as(u64, 1), credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 1), credits.results.usedValue());
    try std.testing.expect(credits.reserveRequest(1));
    try std.testing.expectEqual(@as(u64, 2), credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 2), credits.results.usedValue());
    try credits.releaseRequest(1);
    try credits.releaseRequest(1);
    try std.testing.expectEqual(@as(u64, 0), credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 0), credits.results.usedValue());

    try std.testing.expect(credits.takeDataFrame(60));
    try std.testing.expect(!credits.takeDataFrame(50)); // 字节不足，帧额度回滚
    try std.testing.expectEqual(@as(u64, 1), credits.data_frames.usedValue());
    try std.testing.expect(credits.takeDataFrame(40));
    try std.testing.expect(!credits.takeDataFrame(1));
    try std.testing.expect(credits.takeActiveFrame());
    try std.testing.expect(!credits.takeActiveFrame());

    try credits.returnDataFrame(60);
    try credits.returnDataFrame(40);
    try credits.returnActiveFrame();
    try std.testing.expectEqual(@as(u64, 0), credits.data_frames.usedValue());
    try std.testing.expectEqual(@as(u64, 0), credits.bytes.usedValue());
}

test "shard_direct_primitives: active lane mask rotates fairly and skips inactive lanes" {
    var lanes = ActiveLaneMask{};
    try std.testing.expectEqual(@as(?usize, null), lanes.next());
    lanes.setActive(0, true);
    lanes.setActive(2, true);
    lanes.setActive(5, true);
    try std.testing.expectEqual(@as(usize, 3), lanes.activeCount());
    try std.testing.expectEqual(@as(?usize, 0), lanes.next());
    try std.testing.expectEqual(@as(?usize, 2), lanes.next());
    try std.testing.expectEqual(@as(?usize, 5), lanes.next());
    try std.testing.expectEqual(@as(?usize, 0), lanes.next());

    lanes.setActive(2, false);
    const seen_after = [_]?usize{ lanes.next(), lanes.next(), lanes.next() };
    try std.testing.expectEqual(@as(?usize, 5), seen_after[0]);
    try std.testing.expectEqual(@as(?usize, 0), seen_after[1]);
    try std.testing.expectEqual(@as(?usize, 5), seen_after[2]);
    lanes.setActive(0, false);
    lanes.setActive(5, false);
    try std.testing.expectEqual(@as(?usize, null), lanes.next());
}

test "shard_direct_primitives: lane scheduler separates reserved control budget and data rotation" {
    var scheduler = LaneScheduler{};
    scheduler.active.setActive(0, true);
    scheduler.active.setActive(2, true);
    scheduler.active.setActive(5, true);
    scheduler.beginRound(.{
        .packets = 6,
        .bytes = 200,
        .time_ns = 1000,
        .reserved_packets = 1,
        .reserved_bytes = 20,
    }, 1000);
    try std.testing.expect(scheduler.tryChargeControl(1, 20, 1000));
    try std.testing.expect(!scheduler.tryChargeControl(1, 1, 1000));

    try std.testing.expectEqual(@as(?usize, 0), scheduler.nextLane());
    try std.testing.expect(scheduler.tryChargeData(1, 50, 1010));
    try std.testing.expectEqual(@as(?usize, 2), scheduler.nextLane());
    try std.testing.expect(!scheduler.tryChargeData(1, 200, 1020));
    try std.testing.expectEqual(@as(?usize, 5), scheduler.nextLane());
    try std.testing.expect(scheduler.tryChargeData(1, 40, 1030));
    try std.testing.expect(!scheduler.tryChargeData(4, 1, 1040));
    try std.testing.expect(!scheduler.dataExhausted(1040));
    try std.testing.expect(scheduler.tryChargeData(3, 90, 1050));
    try std.testing.expect(scheduler.dataExhausted(1050));

    scheduler.beginRound(.{
        .packets = 10,
        .bytes = 100,
        .time_ns = 1000,
        .reserved_packets = 1,
        .reserved_bytes = 10,
    }, 5000);
    try std.testing.expect(scheduler.tryChargeData(1, 10, 5001));
    try std.testing.expect(!scheduler.dataExhausted(5999));
    try std.testing.expect(scheduler.dataExhausted(6000));
}

test "shard_direct_primitives: budget window enforces packet byte and time limits" {
    var budget = BudgetWindow.init(2, 100, 1000, 10000);
    try std.testing.expect(budget.tryCharge(1, 60, 10000));
    try std.testing.expect(!budget.tryCharge(1, 50, 10050));
    try std.testing.expect(budget.tryCharge(1, 40, 10100));
    try std.testing.expect(budget.exhausted(10200));
    try std.testing.expect(!budget.tryCharge(0, 0, 10200));

    var time_budget = BudgetWindow.init(100, 100000, 1000, 20000);
    try std.testing.expect(!time_budget.exhausted(20999));
    try std.testing.expect(time_budget.exhausted(21000));
    try std.testing.expect(!time_budget.tryCharge(1, 1, 21000));
}

test "shard_direct_primitives: wake gate notify/arm interleavings and cross-thread wake" {
    var gate = WakeGate{};
    const observed = gate.observe();
    gate.notify();
    try std.testing.expect(!gate.arm(observed));
    try std.testing.expect(!gate.isArmed());

    const observed2 = gate.observe();
    try std.testing.expect(gate.arm(observed2));
    try std.testing.expect(gate.isArmed());
    gate.notify();
    try std.testing.expect(!gate.isArmed());
    try std.testing.expect(gate.observe() != observed2);

    var sleeping = WakeGate{};
    var started = std.atomic.Value(bool).init(false);
    var finished = std.atomic.Value(bool).init(false);
    const Waiter = struct {
        fn run(g: *WakeGate, started_flag: *std.atomic.Value(bool), done: *std.atomic.Value(bool)) void {
            const wait_observed = g.observe();
            if (!g.arm(wait_observed)) return;
            started_flag.store(true, .release);
            g.wait(wait_observed, 2 * std.time.ns_per_s);
            g.disarm();
            done.store(true, .release);
        }
    };
    const waiter = try std.Thread.spawn(.{}, Waiter.run, .{ &sleeping, &started, &finished });
    while (!started.load(.acquire)) std.atomic.spinLoopHint();
    sleeping.notify();
    waiter.join();
    try std.testing.expect(finished.load(.acquire));
    try std.testing.expect(!sleeping.isArmed());
}
