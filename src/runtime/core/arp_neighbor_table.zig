//! 有界的线程安全 IPv4 到 MAC 邻居值。该模块独立存在，
//! 且刻意不接入生产路径。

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

pub fn NeighborTable(comptime capacity: usize) type {
    if (capacity == 0) @compileError("neighbor table capacity must be non-zero");

    return struct {
        const Self = @This();

        const Entry = struct {
            occupied: bool = false,
            ip: [4]u8 = .{ 0, 0, 0, 0 },
            mac: [6]u8 = .{ 0, 0, 0, 0, 0, 0 },
            updated_at_ns: u64 = 0,
        };

        mutex: Mutex = .{},
        entries: [capacity]Entry = [_]Entry{.{}} ** capacity,
        ttl_ns: u64,

        pub const UpdateError = error{ InvalidIp, InvalidMac, Full };

        pub fn init(ttl_ns: u64) Self {
            return .{ .ttl_ns = ttl_ns };
        }

        /// 在单调时间戳下存储一个值。当时间戳不晚于当前已存值时
        /// 返回 false。
        pub fn update(self: *Self, ip: [4]u8, mac: [6]u8, now_ns: u64) UpdateError!bool {
            if (!validIp(ip)) return error.InvalidIp;
            if (!validMac(mac)) return error.InvalidMac;

            self.mutex.lock();
            defer self.mutex.unlock();

            var free_slot: ?usize = null;
            for (&self.entries, 0..) |*entry, i| {
                if (!entry.occupied) {
                    if (free_slot == null) free_slot = i;
                    continue;
                }
                if (std.mem.eql(u8, &entry.ip, &ip)) {
                    if (now_ns <= entry.updated_at_ns) return false;
                    entry.mac = mac;
                    entry.updated_at_ns = now_ns;
                    return true;
                }
                if (isExpired(entry.updated_at_ns, now_ns, self.ttl_ns) and free_slot == null) {
                    free_slot = i;
                }
            }

            const slot = free_slot orelse return error.Full;
            self.entries[slot] = .{
                .occupied = true,
                .ip = ip,
                .mac = mac,
                .updated_at_ns = now_ns,
            };
            return true;
        }

        /// 仅返回单调年龄严格小于 TTL 的条目。
        pub fn lookup(self: *Self, ip: [4]u8, now_ns: u64) ?[6]u8 {
            if (!validIp(ip)) return null;

            self.mutex.lock();
            defer self.mutex.unlock();

            for (&self.entries) |*entry| {
                if (!entry.occupied or !std.mem.eql(u8, &entry.ip, &ip)) continue;
                if (now_ns < entry.updated_at_ns) return null;
                // 在下一次更新或显式复用槽位之前保留该时间戳作为水位线；
                // 延迟到达的旧事件不得使其复活。
                if (isExpired(entry.updated_at_ns, now_ns, self.ttl_ns)) return null;
                return entry.mac;
            }
            return null;
        }

        fn isExpired(updated_at_ns: u64, now_ns: u64, ttl_ns: u64) bool {
            return now_ns >= updated_at_ns and now_ns - updated_at_ns >= ttl_ns;
        }

        fn validIp(ip: [4]u8) bool {
            if (ip[0] == 0 or ip[0] >= 224) return false;
            return !std.mem.eql(u8, &ip, &.{ 255, 255, 255, 255 });
        }

        fn validMac(mac: [6]u8) bool {
            const all_zero = std.mem.eql(u8, &mac, &.{ 0, 0, 0, 0, 0, 0 });
            return !all_zero and (mac[0] & 1) == 0;
        }
    };
}

test "arp_neighbor_table: validates values and enforces exact expiry boundary" {
    var table = NeighborTable(2).init(100);
    const ip = [4]u8{ 192, 0, 2, 1 };
    const mac = [6]u8{ 2, 0, 0, 0, 0, 1 };

    try std.testing.expectError(error.InvalidIp, table.update(.{ 0, 0, 0, 0 }, mac, 10));
    try std.testing.expectError(error.InvalidIp, table.update(.{ 239, 1, 1, 1 }, mac, 10));
    try std.testing.expectError(error.InvalidIp, table.update(.{ 255, 255, 255, 255 }, mac, 10));
    try std.testing.expectError(error.InvalidMac, table.update(ip, .{ 0, 0, 0, 0, 0, 0 }, 10));
    try std.testing.expectError(error.InvalidMac, table.update(ip, .{ 1, 0, 0, 0, 0, 1 }, 10));

    try std.testing.expect(try table.update(ip, mac, 10));
    try std.testing.expectEqual(mac, table.lookup(ip, 109).?);
    try std.testing.expect(table.lookup(ip, 110) == null);
}

test "arp_neighbor_table: stale writes cannot replace values and future reads miss" {
    var table = NeighborTable(1).init(100);
    const ip = [4]u8{ 198, 51, 100, 7 };
    const first = [6]u8{ 2, 0, 0, 0, 0, 1 };
    const stale = [6]u8{ 2, 0, 0, 0, 0, 2 };

    try std.testing.expect(try table.update(ip, first, 50));
    try std.testing.expect(!(try table.update(ip, stale, 49)));
    try std.testing.expect(!(try table.update(ip, stale, 50)));
    try std.testing.expectEqual(first, table.lookup(ip, 50).?);
    try std.testing.expect(table.lookup(ip, 49) == null);
}

test "arp_neighbor_table: old-time lookup does not clear a newer entry" {
    var table = NeighborTable(1).init(100);
    const ip = [4]u8{ 198, 51, 100, 8 };
    const mac = [6]u8{ 2, 0, 0, 0, 0, 8 };
    try std.testing.expect(try table.update(ip, mac, 100));
    try std.testing.expect(table.lookup(ip, 99) == null);
    try std.testing.expectEqual(mac, table.lookup(ip, 100).?);
}

test "arp_neighbor_table: old-time update cannot reclaim a newer entry" {
    var table = NeighborTable(1).init(100);
    const ip_a = [4]u8{ 198, 51, 100, 9 };
    const ip_b = [4]u8{ 198, 51, 100, 10 };
    const mac = [6]u8{ 2, 0, 0, 0, 0, 9 };
    try std.testing.expect(try table.update(ip_a, mac, 100));
    try std.testing.expectError(error.Full, table.update(ip_b, mac, 99));
    try std.testing.expectEqual(mac, table.lookup(ip_a, 100).?);
}

test "arp_neighbor_table: expired lookup cannot reopen entry to older updates" {
    var table = NeighborTable(1).init(100);
    const ip = [4]u8{ 198, 51, 100, 11 };
    const first = [6]u8{ 2, 0, 0, 0, 0, 1 };
    const stale = [6]u8{ 2, 0, 0, 0, 0, 2 };
    try std.testing.expect(try table.update(ip, first, 100));
    try std.testing.expect(table.lookup(ip, 200) == null);
    try std.testing.expect(!(try table.update(ip, stale, 99)));
    try std.testing.expectEqual(first, table.lookup(ip, 100).?);
}

test "arp_neighbor_table: full table rejects insertion without evicting valid entries" {
    var table = NeighborTable(1).init(100);
    const mac = [6]u8{ 2, 0, 0, 0, 0, 1 };
    const ip_a = [4]u8{ 203, 0, 113, 1 };
    const ip_b = [4]u8{ 203, 0, 113, 2 };
    try std.testing.expect(try table.update(ip_a, mac, 10));
    try std.testing.expectError(error.Full, table.update(ip_b, mac, 20));
    try std.testing.expectEqual(mac, table.lookup(ip_a, 20).?);
    try std.testing.expect(table.lookup(ip_b, 20) == null);
    try std.testing.expect(try table.update(ip_b, mac, 110));
}

const ConcurrentContext = struct {
    table: *NeighborTable(8),
    id: u8,
    failures: *std.atomic.Value(u32),
};

fn concurrentWriter(context: *ConcurrentContext) void {
    const ip = [4]u8{ 10, 0, 0, context.id };
    const mac = [6]u8{ 2, 0, 0, 0, 0, context.id };
    var i: u64 = 1;
    while (i <= 500) : (i += 1) {
        _ = context.table.update(ip, mac, i) catch {
            _ = context.failures.fetchAdd(1, .monotonic);
            return;
        };
        _ = context.table.lookup(ip, i);
    }
}

test "arp_neighbor_table: concurrent readers and writers preserve complete values" {
    var table = NeighborTable(8).init(10_000);
    var failures: std.atomic.Value(u32) = .init(0);
    var contexts: [8]ConcurrentContext = undefined;
    var threads: [8]std.Thread = undefined;
    var started: usize = 0;
    errdefer {
        for (threads[0..started]) |*thread| thread.join();
    }
    for (0..8) |i| {
        contexts[i] = .{ .table = &table, .id = @intCast(i + 1), .failures = &failures };
        threads[i] = try std.Thread.spawn(.{}, concurrentWriter, .{&contexts[i]});
        started += 1;
    }
    for (&threads) |*thread| thread.join();
    started = 0;
    try std.testing.expectEqual(@as(u32, 0), failures.load(.monotonic));
    for (contexts) |context| {
        const ip = [4]u8{ 10, 0, 0, context.id };
        const expected = [6]u8{ 2, 0, 0, 0, 0, context.id };
        try std.testing.expectEqual(expected, table.lookup(ip, 500).?);
    }
}
