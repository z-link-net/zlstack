//! P2 假 IO/协议执行器集成模型：用真实 SpscRing/WakeGate/ChannelCredits 驱动。
//! 仅测试模块，不接入生产数据路径。

const std = @import("std");
const primitives = @import("../io/shard_direct_primitives.zig");

const BatchEntry = struct {
    seq: u32,
    bytes: u32,
};

const DoneEntry = struct {
    seq: u32,
    bytes: u32,
    generation: u32,
};

const CompletionGuard = struct {
    generation: u32,
    next_seq: u32 = 0,

    const Self = @This();
    pub const Error = error{ StaleGeneration, DuplicateSequence, SequenceGap };

    pub fn accept(self: *Self, done: DoneEntry) Error!void {
        if (done.generation != self.generation) return error.StaleGeneration;
        if (done.seq < self.next_seq) return error.DuplicateSequence;
        if (done.seq != self.next_seq) return error.SequenceGap;
        self.next_seq += 1;
    }
};

test "shard_direct_actor: paused protocol and completion guard reject stale duplicate events" {
    var guard = CompletionGuard{ .generation = 9 };
    try guard.accept(.{ .seq = 0, .bytes = 16, .generation = 9 });
    try std.testing.expectError(error.DuplicateSequence, guard.accept(.{ .seq = 0, .bytes = 16, .generation = 9 }));
    try std.testing.expectError(error.StaleGeneration, guard.accept(.{ .seq = 1, .bytes = 16, .generation = 8 }));
    try std.testing.expectError(error.SequenceGap, guard.accept(.{ .seq = 2, .bytes = 16, .generation = 9 }));
    try std.testing.expectEqual(@as(u32, 1), guard.next_seq);

    var credits = primitives.ChannelCredits.init(.{
        .requests = 2,
        .results = 2,
        .data_frames = 2,
        .active_frames = 1,
        .bytes = 128,
    });
    var submit = primitives.SpscRing(BatchEntry, 2){};
    var done = primitives.SpscRing(DoneEntry, 2){};

    for (0..2) |i| {
        try std.testing.expect(credits.reserveRequest(1));
        try std.testing.expect(submit.push(.{ .seq = @intCast(i), .bytes = 16 }));
    }
    try std.testing.expect(!submit.push(.{ .seq = 2, .bytes = 16 }));
    try std.testing.expectEqual(@as(usize, 2), submit.depth());

    // 协议侧暂停：done ring 也有限容量，IO 侧必须消费后才能继续。
    for (0..2) |_| {
        const entry = submit.pop().?;
        try std.testing.expect(credits.takeDataFrame(entry.bytes));
        try std.testing.expect(done.push(.{ .seq = entry.seq, .bytes = entry.bytes, .generation = 9 }));
    }
    try std.testing.expect(done.isFull());
    var reaped: [2]DoneEntry = undefined;
    try std.testing.expectEqual(@as(usize, 2), done.popBatch(reaped[0..]));
    for (reaped) |entry| {
        try credits.returnDataFrame(entry.bytes);
        try credits.releaseRequest(1);
    }
    try std.testing.expectEqual(@as(u64, 0), credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 0), credits.data_frames.usedValue());
    try std.testing.expectEqual(@as(u64, 0), credits.bytes.usedValue());
}

test "shard_direct_actor: published results retain their credits until consumed" {
    var credits = primitives.ChannelCredits.init(.{
        .requests = 1,
        .results = 2,
        .data_frames = 1,
        .active_frames = 1,
        .bytes = 64,
    });
    var results = primitives.SpscRing(DoneEntry, 2){};

    for (0..2) |seq| {
        try std.testing.expect(credits.reserveRequest(1));
        try std.testing.expect(results.push(.{ .seq = @intCast(seq), .bytes = 16, .generation = 9 }));
        try credits.releaseRequest(0);
    }
    try std.testing.expectEqual(@as(u64, 0), credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 2), credits.results.usedValue());
    try std.testing.expect(!credits.reserveRequest(1));
    try std.testing.expect(credits.takeActiveFrame());
    try credits.returnActiveFrame();

    try std.testing.expectEqual(@as(u32, 0), results.pop().?.seq);
    try credits.releaseResult(1);
    try std.testing.expect(credits.reserveRequest(1));
    try std.testing.expect(results.push(.{ .seq = 2, .bytes = 16, .generation = 9 }));
    try credits.releaseRequest(0);

    for (1..3) |seq| {
        try std.testing.expectEqual(@as(u32, @intCast(seq)), results.pop().?.seq);
        try credits.releaseResult(1);
    }
    try std.testing.expectEqual(@as(u64, 0), credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 0), credits.results.usedValue());
    try std.testing.expectEqual(@as(usize, 0), results.depth());
}

const ActorChannel = struct {
    submit: primitives.SpscRing(BatchEntry, 4) = .{},
    done: primitives.SpscRing(DoneEntry, 4) = .{},
    submit_wake: primitives.WakeGate = .{},
    done_wake: primitives.WakeGate = .{},
    credits: primitives.ChannelCredits,
    stop: std.atomic.Value(bool) = .init(false),

    const Self = @This();
};

test "shard_direct_actor: threaded fake io and protocol preserve order credits and wake" {
    const total: u32 = 2000;
    var channel = ActorChannel{
        .credits = primitives.ChannelCredits.init(.{
            .requests = 32,
            .results = 32,
            .data_frames = 32,
            .active_frames = 4,
            .bytes = 8192,
        }),
    };
    var failed = std.atomic.Value(bool).init(false);
    const Protocol = struct {
        fn run(ch: *ActorChannel, fail: *std.atomic.Value(bool)) void {
            while (true) {
                var batch: [4]BatchEntry = undefined;
                const count = ch.submit.popBatch(batch[0..]);
                if (count == 0) {
                    if (ch.stop.load(.acquire)) return;
                    const observed = ch.submit_wake.observe();
                    if (ch.submit.depth() != 0 or ch.stop.load(.acquire)) continue;
                    if (ch.submit_wake.arm(observed)) {
                        ch.submit_wake.wait(observed, 2 * std.time.ns_per_ms);
                        ch.submit_wake.disarm();
                    }
                    continue;
                }
                for (batch[0..count]) |entry| {
                    while (!ch.credits.takeDataFrame(entry.bytes)) {
                        if (ch.stop.load(.acquire)) {
                            fail.store(true, .release);
                            return;
                        }
                        std.atomic.spinLoopHint();
                    }
                    const done = DoneEntry{ .seq = entry.seq, .bytes = entry.bytes, .generation = 9 };
                    while (!ch.done.push(done)) {
                        if (ch.stop.load(.acquire)) {
                            fail.store(true, .release);
                            return;
                        }
                        std.atomic.spinLoopHint();
                    }
                    ch.done_wake.notify();
                }
            }
        }
    };
    const protocol = try std.Thread.spawn(.{}, Protocol.run, .{ &channel, &failed });

    var guard = CompletionGuard{ .generation = 9 };
    var next_seq: u32 = 0;
    var reaped: u32 = 0;
    while (reaped < total) {
        var done_buf: [4]DoneEntry = undefined;
        const done_count = channel.done.popBatch(done_buf[0..]);
        if (done_count > 0) {
            for (done_buf[0..done_count]) |done| {
                guard.accept(done) catch {
                    failed.store(true, .release);
                    continue;
                };
                reaped += 1;
                channel.credits.returnDataFrame(done.bytes) catch {
                    failed.store(true, .release);
                };
                channel.credits.releaseRequest(1) catch {
                    failed.store(true, .release);
                };
            }
            continue;
        }
        if (next_seq < total) {
            if (channel.credits.reserveRequest(1)) {
                const entry = BatchEntry{ .seq = next_seq, .bytes = 16 + (next_seq % 64) };
                if (channel.submit.push(entry)) {
                    next_seq += 1;
                    channel.submit_wake.notify();
                } else {
                    channel.credits.releaseRequest(1) catch {
                        failed.store(true, .release);
                    };
                }
            }
        } else {
            const observed = channel.done_wake.observe();
            if (channel.done.depth() == 0) {
                if (channel.done_wake.arm(observed)) {
                    channel.done_wake.wait(observed, 2 * std.time.ns_per_ms);
                    channel.done_wake.disarm();
                }
            }
        }
        std.atomic.spinLoopHint();
    }
    channel.stop.store(true, .release);
    channel.submit_wake.notify();
    protocol.join();

    try std.testing.expect(!failed.load(.acquire));
    try std.testing.expectEqual(total, reaped);
    try std.testing.expectEqual(total, guard.next_seq);
    try std.testing.expectEqual(@as(u64, 0), channel.credits.requests.usedValue());
    try std.testing.expectEqual(@as(u64, 0), channel.credits.results.usedValue());
    try std.testing.expectEqual(@as(u64, 0), channel.credits.data_frames.usedValue());
    try std.testing.expectEqual(@as(u64, 0), channel.credits.bytes.usedValue());
    try std.testing.expectEqual(@as(usize, 0), channel.submit.depth());
    try std.testing.expectEqual(@as(usize, 0), channel.done.depth());
}
