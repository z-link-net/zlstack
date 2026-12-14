//! UDP 组关闭期间 App 投递的准入屏障。
const std = @import("std");
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;
const config_mod = @import("../../config.zig");

pub const Gate = struct {
    const closed_bit: usize = @as(usize, 1) << (@bitSizeOf(usize) - 1);
    const active_mask = closed_bit - 1;
    const max_wait_iterations: usize = 10_000_000;

    state: std.atomic.Value(usize) = .init(0),
    /// 关闭栅栏等待上限；AppContext 初始化时按配置覆盖。
    timeout_ns: u64 = @as(u64, (config_mod.Config{}).udp_close_gate_timeout_ms) * std.time.ns_per_ms,

    /// Worker 绝不在此等待：它们必须始终能执行 close 命令。
    pub fn tryEnter(self: *Gate) bool {
        var current = self.state.load(.seq_cst);
        while (current & closed_bit == 0 and current & active_mask != active_mask) {
            current = self.state.cmpxchgWeak(current, current + 1, .seq_cst, .seq_cst) orelse return true;
        }
        return false;
    }

    pub fn leave(self: *Gate) void {
        _ = self.state.fetchSub(1, .seq_cst);
    }

    /// 调用方串行化 close 事务，且必须在成功后重新打开。
    pub fn pause(self: *Gate) !void {
        return self.pauseWithClock(monotonicNowNs, max_wait_iterations);
    }

    fn pauseWithClock(self: *Gate, comptime nowNs: anytype, comptime max_iterations: usize) !void {
        const old = self.state.fetchOr(closed_bit, .seq_cst);
        if (old & closed_bit != 0) return error.WouldBlock;
        if (self.state.load(.seq_cst) & active_mask == 0) return;
        const start = nowNs();
        var previous = start;
        var iterations: usize = 0;
        while (self.state.load(.seq_cst) & active_mask != 0) {
            const now = nowNs();
            if (start == 0 or now == 0 or now < previous or now - start >= self.timeout_ns or iterations >= max_iterations) {
                self.reopen();
                return error.WouldBlock;
            }
            previous = now;
            iterations += 1;
            std.atomic.spinLoopHint();
        }
    }

    pub fn reopen(self: *Gate) void {
        _ = self.state.fetchAnd(active_mask, .seq_cst);
    }
};

test "udp delivery gate: close waits for existing work and rejects new work" {
    var gate = Gate{};
    try std.testing.expect(gate.tryEnter());
    const Waiter = struct {
        gate: *Gate,
        entered: std.atomic.Value(bool) = .init(false),
        complete: std.atomic.Value(bool) = .init(false),
        failed: std.atomic.Value(bool) = .init(false),
        fn run(self: *@This()) void {
            self.entered.store(true, .release);
            self.gate.pause() catch {
                self.failed.store(true, .release);
                return;
            };
            self.complete.store(true, .release);
        }
    };
    var waiter = Waiter{ .gate = &gate };
    const thread = try std.Thread.spawn(.{}, Waiter.run, .{&waiter});
    while (gate.state.load(.seq_cst) & Gate.closed_bit == 0 and !waiter.failed.load(.acquire)) std.atomic.spinLoopHint();
    const completed_early = waiter.complete.load(.acquire);
    const entered_while_paused = gate.tryEnter();
    if (entered_while_paused) gate.leave();
    gate.leave();
    thread.join();
    try std.testing.expect(!waiter.failed.load(.acquire));
    try std.testing.expect(!completed_early);
    try std.testing.expect(!entered_while_paused);
    try std.testing.expect(waiter.complete.load(.acquire));
    gate.reopen();
    try std.testing.expect(gate.tryEnter());
    gate.leave();
}

test "udp delivery gate: clock failure while waiting reopens without losing work" {
    const Clock = struct {
        var calls: usize = 0;
        fn now() u64 {
            calls += 1;
            return if (calls == 1) 100 else 0;
        }
    };
    var gate: Gate = .{};
    try std.testing.expect(gate.tryEnter());
    Clock.calls = 0;
    try std.testing.expectError(error.WouldBlock, gate.pauseWithClock(Clock.now, Gate.max_wait_iterations));
    try std.testing.expect(gate.tryEnter());
    gate.leave();
    gate.leave();
    try gate.pause();
    gate.reopen();
}

test "udp delivery gate: backward clock while waiting reopens" {
    const Clock = struct {
        var calls: usize = 0;
        fn now() u64 {
            calls += 1;
            return if (calls == 1) 100 else 99;
        }
    };
    var gate: Gate = .{};
    try std.testing.expect(gate.tryEnter());
    Clock.calls = 0;
    try std.testing.expectError(error.WouldBlock, gate.pauseWithClock(Clock.now, Gate.max_wait_iterations));
    try std.testing.expect(gate.tryEnter());
    gate.leave();
    gate.leave();
}

test "udp delivery gate: frozen clock has bounded retries and preserves active work" {
    const Clock = struct {
        var calls: usize = 0;
        fn now() u64 {
            calls += 1;
            return 100;
        }
    };
    var gate: Gate = .{};
    try std.testing.expect(gate.tryEnter());
    Clock.calls = 0;
    try std.testing.expectError(error.WouldBlock, gate.pauseWithClock(Clock.now, 3));
    try std.testing.expectEqual(@as(usize, 5), Clock.calls);
    try std.testing.expect(gate.tryEnter());
    gate.leave();
    gate.leave();
    try gate.pause();
    gate.reopen();
}

test "udp delivery gate: clock retreat after advancement fails" {
    const Clock = struct {
        var calls: usize = 0;
        fn now() u64 {
            calls += 1;
            return switch (calls) {
                1 => 100,
                2 => 110,
                else => 105,
            };
        }
    };
    var gate: Gate = .{};
    try std.testing.expect(gate.tryEnter());
    Clock.calls = 0;
    try std.testing.expectError(error.WouldBlock, gate.pauseWithClock(Clock.now, 10));
    gate.leave();
    try gate.pause();
    gate.reopen();
}

test "udp delivery gate: timed out pause reopens without discarding active work" {
    var gate = Gate{};
    try std.testing.expect(gate.tryEnter());
    try std.testing.expectError(error.WouldBlock, gate.pause());
    try std.testing.expect(gate.tryEnter());
    gate.leave();
    gate.leave();
    try gate.pause();
    try std.testing.expectError(error.WouldBlock, gate.pause());
    try std.testing.expect(!gate.tryEnter());
    gate.reopen();
    try std.testing.expect(gate.tryEnter());
    gate.leave();
}
