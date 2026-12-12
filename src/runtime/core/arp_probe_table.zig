//! 固定容量、同步的 ARP 探测合并表，用于合并正在进行的 ARP 探测。
//! 该模块独立存在，且刻意不接入生产路径。

const std = @import("std");

const Mutex = struct {
    inner: std.atomic.Mutex = .unlocked,

    fn lock(self: *Mutex) void {
        while (!self.inner.tryLock()) std.atomic.spinLoopHint();
    }

    fn unlock(self: *Mutex) void {
        self.inner.unlock();
    }
};

pub fn ProbeTable(comptime capacity: usize) type {
    if (capacity == 0) @compileError("probe table capacity must be non-zero");

    return struct {
        const Self = @This();

        const State = enum { free, reserved, committed };
        const Entry = struct {
            state: State = .free,
            ip: [4]u8 = .{ 0, 0, 0, 0 },
            generation: u64 = 0,
            started_at_ns: u64 = 0,
        };

        pub const Token = struct {
            owner_id: u64,
            slot: usize,
            generation: u64,
        };

        pub const Reservation = union(enum) {
            token: Token,
            merged: void,
        };

        pub const Error = error{ InvalidIp, InvalidOwnerId, ClockRegression, Full, GenerationExhausted, StaleToken, NotCommitted };

        mutex: Mutex = .{},
        entries: [capacity]Entry = [_]Entry{.{}} ** capacity,
        owner_id: u64,
        ttl_ns: u64,
        next_generation: u64 = 0,

        /// owner_id 必须非零，且在存活的表实例之间唯一，
        /// 包括进程重启后陈旧令牌仍可能残留的场景。
        /// 调用方负责提供这种隔离；仅靠 u64
        /// 不能保证全局唯一性。
        pub fn init(owner_id: u64, ttl_ns: u64) Error!Self {
            if (owner_id == 0) return error.InvalidOwnerId;
            return .{ .owner_id = owner_id, .ttl_ns = ttl_ns };
        }

        /// 在发送探测之前预留一个 IP。针对同一存活 IP 的并发预留
        /// 会合并；被合并的调用方不会获得取消令牌。
        pub fn reserve(self: *Self, ip: [4]u8, now_ns: u64) Error!Reservation {
            if (!validIp(ip)) return error.InvalidIp;
            self.mutex.lock();
            defer self.mutex.unlock();
            self.expire(now_ns);

            for (self.entries) |entry| {
                if (entry.state != .free and std.mem.eql(u8, &entry.ip, &ip)) {
                    if (now_ns < entry.started_at_ns) return error.ClockRegression;
                    return .{ .merged = {} };
                }
            }
            var free_slot: ?usize = null;
            for (self.entries, 0..) |entry, slot| {
                if (entry.state == .free) {
                    free_slot = slot;
                    break;
                }
            }
            const slot = free_slot orelse return error.Full;
            if (self.next_generation == std.math.maxInt(u64)) return error.GenerationExhausted;
            self.next_generation += 1;
            self.entries[slot] = .{ .state = .reserved, .ip = ip, .generation = self.next_generation, .started_at_ns = now_ns };
            return .{ .token = .{ .owner_id = self.owner_id, .slot = slot, .generation = self.next_generation } };
        }

        /// 将成功发送的探测标记为进行中并允许接收回复。
        /// 在该调用之前到达的回复会被刻意拒绝。
        pub fn commit(self: *Self, token: Token, now_ns: u64) Error!void {
            self.mutex.lock();
            defer self.mutex.unlock();
            self.expire(now_ns);
            const entry = try self.getToken(token);
            if (now_ns < entry.started_at_ns) return error.ClockRegression;
            if (entry.state != .reserved) return error.StaleToken;
            entry.state = .committed;
        }

        /// 仅取消由该精确代次标识的预留。
        pub fn cancel(self: *Self, token: Token, now_ns: u64) Error!bool {
            self.mutex.lock();
            defer self.mutex.unlock();
            self.expire(now_ns);
            const entry = try self.getToken(token);
            if (now_ns < entry.started_at_ns) return error.ClockRegression;
            entry.* = .{};
            return true;
        }

        /// 在清除匹配的探测之前先发布。加锁顺序为先探测表
        /// 后邻居表；切勿以相反顺序获取这些锁。
        /// 被拒绝或失败的更新会让该探测仍可用于重试。
        pub fn publishReply(self: *Self, neighbors: anytype, ip: [4]u8, mac: [6]u8, now_ns: u64) !bool {
            if (!validIp(ip)) return error.InvalidIp;
            self.mutex.lock();
            defer self.mutex.unlock();
            self.expire(now_ns);
            for (&self.entries) |*entry| {
                if (entry.state != .free and std.mem.eql(u8, &entry.ip, &ip)) {
                    if (now_ns < entry.started_at_ns) return error.ClockRegression;
                    if (entry.state != .committed) return false;
                    if (!try neighbors.update(ip, mac, now_ns)) return error.NeighborNotUpdated;
                    entry.* = .{};
                    return true;
                }
            }
            return false;
        }

        // 仅用于遗留状态机测试；生产环境必须先发布。
        fn consume(self: *Self, ip: [4]u8, now_ns: u64) Error!bool {
            if (!@import("builtin").is_test) @compileError("test only");
            if (!validIp(ip)) return error.InvalidIp;
            self.mutex.lock();
            defer self.mutex.unlock();
            self.expire(now_ns);
            for (&self.entries) |*entry| {
                if (entry.state != .free and std.mem.eql(u8, &entry.ip, &ip)) {
                    if (now_ns < entry.started_at_ns) return error.ClockRegression;
                    if (entry.state != .committed) return false;
                    entry.* = .{};
                    return true;
                }
            }
            return false;
        }

        fn getToken(self: *Self, token: Token) Error!*Entry {
            if (token.owner_id != self.owner_id or token.slot >= capacity) return error.StaleToken;
            const entry = &self.entries[token.slot];
            if (entry.state == .free or entry.generation != token.generation) return error.StaleToken;
            return entry;
        }

        fn expire(self: *Self, now_ns: u64) void {
            for (&self.entries) |*entry| {
                if (entry.state != .free and now_ns >= entry.started_at_ns and now_ns - entry.started_at_ns >= self.ttl_ns) entry.* = .{};
            }
        }

        fn validIp(ip: [4]u8) bool {
            if (ip[0] == 0 or ip[0] >= 224) return false;
            return !std.mem.eql(u8, &ip, &.{ 255, 255, 255, 255 });
        }
    };
}

test "arp_probe_table: reservation must commit before reply can consume" {
    var table = try ProbeTable(2).init(1, 100);
    const ip = [4]u8{ 192, 0, 2, 1 };
    const token = (try table.reserve(ip, 10)).token;
    try std.testing.expect(!(try table.consume(ip, 10)));
    try table.commit(token, 11);
    try std.testing.expect(try table.consume(ip, 12));
    try std.testing.expect(!(try table.consume(ip, 12)));
}

test "arp_probe_table: coalesces duplicate target without giving cancellation authority" {
    var table = try ProbeTable(1).init(1, 100);
    const ip = [4]u8{ 198, 51, 100, 1 };
    const first = (try table.reserve(ip, 1)).token;
    try std.testing.expect((try table.reserve(ip, 2)) == .merged);
    try table.commit(first, 3);
    try std.testing.expect(try table.consume(ip, 4));
}

test "arp_probe_table: expiry releases capacity and stale token cannot cancel reused slot" {
    var table = try ProbeTable(1).init(1, 10);
    const a = (try table.reserve(.{ 203, 0, 113, 1 }, 1)).token;
    try std.testing.expectError(error.Full, table.reserve(.{ 203, 0, 113, 2 }, 2));
    const b = (try table.reserve(.{ 203, 0, 113, 2 }, 11)).token;
    try std.testing.expectError(error.StaleToken, table.cancel(a, 11));
    try table.commit(b, 12);
    try std.testing.expect(try table.consume(.{ 203, 0, 113, 2 }, 13));
}

test "arp_probe_table: token from another instance cannot cancel request" {
    var first = try ProbeTable(1).init(101, 100);
    var second = try ProbeTable(1).init(202, 100);
    const old_token = (try first.reserve(.{ 10, 0, 0, 1 }, 1)).token;
    const new_token = (try second.reserve(.{ 10, 0, 0, 2 }, 1)).token;
    try std.testing.expectEqual(old_token.slot, new_token.slot);
    try std.testing.expectEqual(old_token.generation, new_token.generation);
    try std.testing.expectError(error.StaleToken, second.cancel(old_token, 2));
    try second.commit(new_token, 2);
    try std.testing.expect(try second.consume(.{ 10, 0, 0, 2 }, 3));
}

test "arp_probe_table: rejects zero owner identifier" {
    try std.testing.expectError(error.InvalidOwnerId, ProbeTable(1).init(0, 100));
}

test "arp_probe_table: validates IP, time order, and generation exhaustion" {
    var table = try ProbeTable(1).init(1, 100);
    try std.testing.expectError(error.InvalidIp, table.reserve(.{ 0, 0, 0, 1 }, 1));
    const token = (try table.reserve(.{ 10, 0, 0, 1 }, 5)).token;
    try std.testing.expectError(error.ClockRegression, table.commit(token, 4));
    try table.commit(token, 5);
    try std.testing.expectError(error.ClockRegression, table.consume(.{ 10, 0, 0, 1 }, 4));
    try std.testing.expect(try table.consume(.{ 10, 0, 0, 1 }, 6));

    table.next_generation = std.math.maxInt(u64);
    try std.testing.expectError(error.GenerationExhausted, table.reserve(.{ 10, 0, 0, 2 }, 7));
}

test "arp_probe_table: unrelated later timestamp does not reject a valid commit" {
    var table = try ProbeTable(2).init(101, 100);
    const a = (try table.reserve(.{ 10, 0, 0, 1 }, 10)).token;
    _ = try table.reserve(.{ 10, 0, 0, 2 }, 20);
    try table.commit(a, 11);
    try std.testing.expect(try table.consume(.{ 10, 0, 0, 1 }, 12));
}

test "arp_probe_table: unrelated later timestamp does not strand cancellation" {
    var table = try ProbeTable(2).init(102, 100);
    const a = (try table.reserve(.{ 10, 0, 0, 1 }, 10)).token;
    _ = try table.reserve(.{ 10, 0, 0, 2 }, 20);
    try std.testing.expect(try table.cancel(a, 11));
    try std.testing.expect(!(try table.consume(.{ 10, 0, 0, 1 }, 20)));
}

test "arp_probe_table: failed neighbor publication retains pending reply" {
    const NeighborTable = @import("arp_neighbor_table.zig").NeighborTable;
    const ip = [4]u8{ 192, 0, 2, 1 };
    const other = [4]u8{ 192, 0, 2, 2 };
    const mac = [6]u8{ 2, 3, 4, 5, 6, 7 };
    var neighbors = NeighborTable(1).init(50);
    try std.testing.expect(try neighbors.update(other, mac, 1));
    var probes = try ProbeTable(1).init(101, 200);
    const token = (try probes.reserve(ip, 10)).token;
    try probes.commit(token, 11);
    try std.testing.expectError(error.Full, probes.publishReply(&neighbors, ip, mac, 12));
    try std.testing.expect(try probes.publishReply(&neighbors, ip, mac, 51));
    try std.testing.expectEqual(mac, neighbors.lookup(ip, 51).?);
    try std.testing.expect(!(try probes.publishReply(&neighbors, ip, mac, 52)));
}

test "arp_probe_table: only committed valid and newer replies publish" {
    const NeighborTable = @import("arp_neighbor_table.zig").NeighborTable;
    const ip = [4]u8{ 192, 0, 2, 1 };
    const mac = [6]u8{ 2, 3, 4, 5, 6, 7 };
    var neighbors = NeighborTable(1).init(100);
    var probes = try ProbeTable(1).init(102, 100);
    const token = (try probes.reserve(ip, 10)).token;
    try std.testing.expect(!(try probes.publishReply(&neighbors, ip, mac, 11)));
    try std.testing.expect(neighbors.lookup(ip, 11) == null);
    try probes.commit(token, 12);
    try std.testing.expectError(error.InvalidMac, probes.publishReply(&neighbors, ip, .{ 1, 0, 0, 0, 0, 0 }, 13));
    try std.testing.expect(try neighbors.update(ip, mac, 15));
    try std.testing.expectError(error.NeighborNotUpdated, probes.publishReply(&neighbors, ip, mac, 14));
    try std.testing.expect(try probes.publishReply(&neighbors, ip, mac, 16));
}
