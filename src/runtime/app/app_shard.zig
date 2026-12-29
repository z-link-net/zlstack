//! 纯值 AppShard 工厂与流亲和契约。
//!
//! 首个生产配置为每个 App 使用一个分片。本模块显式定义身份、配额与
//! 新流选择规则，而不暴露 Engine、SessionTable、lane 或物理 QueueOwner 指针。

const std = @import("std");
const zlink = @import("zlink");
const identity = @import("../core/object_identity.zig");
const app_protocol_runtime = @import("app_protocol_runtime.zig");

pub const AppShardHandle = struct {
    app: identity.AppRuntimeHandle,
    shard_index: u16,
    generation: u32,

    pub fn same(self: AppShardHandle, other: AppShardHandle) bool {
        return self.app.same(other.app) and self.shard_index == other.shard_index and self.generation == other.generation;
    }
};

pub const Quota = struct {
    rx: u32 = 16384,
    tx: u32 = 16384,
    connections: u32 = 16384,
};

pub const Resource = enum { rx, tx, connections };

pub const Usage = struct {
    rx: u32 = 0,
    tx: u32 = 0,
    connections: u32 = 0,
};

pub const Error = error{ StaleGeneration, QuotaExceeded };

pub const AppShard = struct {
    handle: AppShardHandle,
    quota: Quota,
};

pub const Factory = struct {
    allocator: std.mem.Allocator,
    shards: []AppShard,
    usage: []Usage,

    pub fn init(allocator: std.mem.Allocator, app: identity.AppRuntimeHandle, shard_count: u16, quota: Quota) !Factory {
        const bounded = @max(@as(u16, 1), @min(shard_count, 64));
        const shards = try allocator.alloc(AppShard, bounded);
        errdefer allocator.free(shards);
        const usage = try allocator.alloc(Usage, bounded);
        errdefer allocator.free(usage);
        for (shards, 0..) |*shard, index| {
            shard.* = .{
                .handle = .{ .app = app, .shard_index = @intCast(index), .generation = 1 },
                .quota = quota,
            };
        }
        @memset(usage, .{});
        return .{ .allocator = allocator, .shards = shards, .usage = usage };
    }

    pub fn deinit(self: *Factory) void {
        self.allocator.free(self.shards);
        self.allocator.free(self.usage);
        self.shards = &.{};
        self.usage = &.{};
    }

    pub fn count(self: *const Factory) usize {
        return self.shards.len;
    }

    /// 压力只可影响新流放置。调用方提供归一化的流哈希；
    /// 已建立的路径保留其返回值。
    pub fn selectNewFlow(self: *const Factory, flow_hash: u64) AppShardHandle {
        return self.shards[@intCast(flow_hash % self.shards.len)].handle;
    }

    pub fn validateEstablished(self: *const Factory, handle: AppShardHandle) bool {
        for (self.shards) |shard| {
            if (shard.handle.same(handle)) return true;
        }
        return false;
    }

    pub fn quotaFor(self: *const Factory, handle: AppShardHandle) ?Quota {
        for (self.shards) |shard| {
            if (shard.handle.same(handle)) return shard.quota;
        }
        return null;
    }

    fn indexOf(self: *const Factory, handle: AppShardHandle) ?usize {
        for (self.shards, 0..) |shard, index| {
            if (shard.handle.same(handle)) return index;
        }
        return null;
    }

    pub fn usageFor(self: *const Factory, handle: AppShardHandle) ?Usage {
        const index = self.indexOf(handle) orelse return null;
        return self.usage[index];
    }

    pub fn tryReserve(self: *Factory, handle: AppShardHandle, resource: Resource) Error!void {
        const index = self.indexOf(handle) orelse return error.StaleGeneration;
        const quota = self.shards[index].quota;
        const current = switch (resource) {
            .rx => self.usage[index].rx,
            .tx => self.usage[index].tx,
            .connections => self.usage[index].connections,
        };
        const limit = switch (resource) {
            .rx => quota.rx,
            .tx => quota.tx,
            .connections => quota.connections,
        };
        if (current >= limit) return error.QuotaExceeded;
        switch (resource) {
            .rx => self.usage[index].rx += 1,
            .tx => self.usage[index].tx += 1,
            .connections => self.usage[index].connections += 1,
        }
    }

    pub fn release(self: *Factory, handle: AppShardHandle, resource: Resource) Error!void {
        const index = self.indexOf(handle) orelse return error.StaleGeneration;
        const value = switch (resource) {
            .rx => &self.usage[index].rx,
            .tx => &self.usage[index].tx,
            .connections => &self.usage[index].connections,
        };
        if (value.* != 0) value.* -= 1;
    }
};

/// Shard-Direct copy TX 消费中的未完成提交（TCP partial/WouldBlock 重试）。
pub const DirectTxPending = struct {
    active: bool = false,
    lane_index: u32 = 0,
    position: u64 = 0,
    conn_id: u64 = 0,
    buf_index: u32 = 0,
    offset: u32 = 0,
    len: u32 = 0,
    sent: u32 = 0,
    enqueue_ns: u64 = 0,
    generation: u32 = 0,
    is_lent: bool = false,
    lent_queue: u32 = 0,
    /// D6.7: 无 credit/部分发送后的下次重试时间（0 表示立即可重试）。
    next_retry_ns: u64 = 0,
    /// UDP 描述符（conn_id 为编码目标，不参与 TCP close barrier）。
    is_udp: bool = false,
    /// 同连接后续 pending 链：-1 表示无，否则指向下一个 pending 槽位。
    next_same_conn: i16 = -1,
    /// 是否被同连接更早的 pending 阻挡（阻挡期间不得发送/重试）。
    has_older: bool = false,
};

/// 与 shard_direct_shm.MAX_LANES（64）一致：每 lane 至多一个 pending 头。
/// 索引使用 lane_index，保证同一 lane/连接后缀顺序且不阻塞其他 lane。
pub const MAX_DIRECT_TX_PENDING: usize = 64;

/// D6.7: 单连接在 pending 链中可占用的最大槽位数，防止一条慢连接（长后缀链）
/// 耗尽整个共享 pending slab 而饿死其他连接。超过该上限后该连接的新描述符
/// 保留在 lane 头（有界 HOL 背压），其余连接仍可继续消费其他 lane。
/// 该值仅约束“同连接后缀”路径（连接已有 pending 时），新连接首个 pending 不受限。
pub const DIRECT_TX_PENDING_PER_CONN: usize = 8;

/// D3.4: AppShard→QueueOwner TX-ready 背压暂存环容量。
/// 仅暂存已从 Engine flushTx 取出的 PacketBuf 指针；环满则停止继续 flush
/// Engine TX，形成协议侧背压，不再因 mailbox 满静默丢弃已接受 TCP 字节。
pub const TX_READY_PENDING_CAPACITY: usize = 256;

pub const TxReadyPending = struct {
    entries: [TX_READY_PENDING_CAPACITY]?*zlink.buffer.PacketBuf = [_]?*zlink.buffer.PacketBuf{null} ** TX_READY_PENDING_CAPACITY,
    head: usize = 0,
    len: usize = 0,

    pub fn push(self: *TxReadyPending, packet: *zlink.buffer.PacketBuf) bool {
        if (self.len >= TX_READY_PENDING_CAPACITY) return false;
        self.entries[(self.head + self.len) & (TX_READY_PENDING_CAPACITY - 1)] = packet;
        self.len += 1;
        return true;
    }

    pub fn peek(self: *const TxReadyPending) ?*zlink.buffer.PacketBuf {
        if (self.len == 0) return null;
        return self.entries[self.head];
    }

    pub fn pop(self: *TxReadyPending) ?*zlink.buffer.PacketBuf {
        if (self.len == 0) return null;
        const packet = self.entries[self.head];
        self.entries[self.head] = null;
        self.head = (self.head + 1) & (TX_READY_PENDING_CAPACITY - 1);
        self.len -= 1;
        return packet;
    }

    pub fn freeSlots(self: *const TxReadyPending) usize {
        return TX_READY_PENDING_CAPACITY - self.len;
    }
};

/// 当前线程 tid 的 TLS 缓存：owner 校验路径每轮都会读取，
/// 避免每次比较都被迫走 gettid 系统调用（Debug/ReleaseSafe 下亦然）。
threadlocal var cached_thread_tid: i32 = 0;

fn currentThreadId() i32 {
    if (comptime @import("builtin").os.tag != .linux) return 0;
    if (cached_thread_tid == 0) {
        cached_thread_tid = @intCast(@import("std").os.linux.gettid());
    }
    return cached_thread_tid;
}

/// 每分片协议运行时，拥有独立的 Engine、SessionTable 与 worker。
/// 每个 AppShardRuntime 拥有自己的 AppProtocolRuntime（其内含一个
/// 带独立 Engine、SessionTable 与 protocol_lock 的 RuntimeContext）。
pub const AppShardRuntime = struct {
    handle: AppShardHandle,
    protocol: *app_protocol_runtime.AppProtocolRuntime,
    is_running: std.atomic.Value(bool),
    shard_index: u16,
    rx_consumer_token: u64,
    /// D5.4: AppShard owner 线程 id（0 表示尚未绑定）；用于调用边界断言。
    owner_thread_id: std.atomic.Value(i32) = std.atomic.Value(i32).init(0),
    /// D3.7: 多 worker lane 轮转游标（仅本 AppShard owner 线程读写）。
    direct_tx_cursor: u16 = 0,
    /// D3.4: TX-ready 背压暂存（仅 AppShard owner 线程消费，teardown 回收）。
    tx_ready_pending: TxReadyPending = .{},
    tx_ready_backpressure_events: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// D6.7/D6.5: pending slab；active mask 避免空闲 App 每轮全表扫描 64 槽位。
    direct_tx_pending: [MAX_DIRECT_TX_PENDING]DirectTxPending = [_]DirectTxPending{.{}} ** MAX_DIRECT_TX_PENDING,
    direct_tx_pending_mask: u64 = 0,
    /// pending slab 满背压后的短暂退避截止时间，避免 lane 仍有数据但无法转 pending 时忙自旋。
    direct_tx_backoff_until_ns: u64 = 0,
    /// D6.5: pending 槽位历史高水位（用于限额/容量基线）。
    direct_pending_high_water: u32 = 0,

    const RX_NO_CONSUMER: u64 = 0;

    pub fn deinit(self: *AppShardRuntime) void {
        while (self.tx_ready_pending.pop()) |packet| {
            if (packet.free_cb) |cb| {
                cb(packet);
            } else if (self.protocol.context.protocolEngine()) |engine| {
                engine.pool.free(packet);
            }
        }
        self.protocol.deinit();
    }

    pub fn hasTxReadyPending(self: *const AppShardRuntime) bool {
        return self.tx_ready_pending.len != 0;
    }

    pub fn bindOwnerThread(self: *AppShardRuntime) void {
        if (comptime @import("builtin").os.tag == .linux) {
            self.owner_thread_id.store(currentThreadId(), .release);
        }
    }

    pub fn isOwnerThread(self: *const AppShardRuntime) bool {
        if (comptime @import("builtin").os.tag != .linux) return true;
        const owner = self.owner_thread_id.load(.acquire);
        if (owner == 0) return true;
        return owner == currentThreadId();
    }

    pub fn hasDirectPending(self: *const AppShardRuntime) bool {
        return self.direct_tx_pending_mask != 0;
    }

    pub fn directPendingCount(self: *const AppShardRuntime) usize {
        return @popCount(self.direct_tx_pending_mask);
    }

    pub fn hasDirectPendingForConn(self: *const AppShardRuntime, conn_id: u64) bool {
        var mask = self.direct_tx_pending_mask;
        while (mask != 0) {
            const slot: usize = @intCast(@ctz(mask));
            mask &= mask - 1;
            const p = &self.direct_tx_pending[slot];
            if (p.active and p.conn_id == conn_id) return true;
        }
        return false;
    }

    pub fn hasTcpDirectPendingForConn(self: *const AppShardRuntime, conn_id: u64) bool {
        var mask = self.direct_tx_pending_mask;
        while (mask != 0) {
            const slot: usize = @intCast(@ctz(mask));
            mask &= mask - 1;
            const p = &self.direct_tx_pending[slot];
            if (p.active and !p.is_udp and p.conn_id == conn_id) return true;
        }
        return false;
    }

    /// D6.7: 指定连接当前在 pending 链中占用的槽位数（用于单连接上限检查）。
    pub fn directPendingConnCount(self: *const AppShardRuntime, conn_id: u64) usize {
        var count: usize = 0;
        var mask = self.direct_tx_pending_mask;
        while (mask != 0) {
            const slot: usize = @intCast(@ctz(mask));
            mask &= mask - 1;
            const p = &self.direct_tx_pending[slot];
            if (p.active and p.conn_id == conn_id) count += 1;
        }
        return count;
    }

    pub fn allocDirectPendingSlot(self: *AppShardRuntime) ?usize {
        const free = ~self.direct_tx_pending_mask;
        if (free == 0) return null;
        const slot: usize = @intCast(@ctz(free));
        if (slot >= MAX_DIRECT_TX_PENDING) return null;
        return slot;
    }

    /// 将新 pending 槽位挂到同连接 pending 链尾部；已有更早 pending 时置 has_older。
    pub fn attachDirectPendingConn(self: *AppShardRuntime, slot: usize) void {
        const conn_id = self.direct_tx_pending[slot].conn_id;
        var head_idx: ?usize = null;
        var mask = self.direct_tx_pending_mask;
        while (mask != 0) {
            const idx: usize = @intCast(@ctz(mask));
            mask &= mask - 1;
            const p = &self.direct_tx_pending[idx];
            if (idx != slot and p.active and p.conn_id == conn_id) {
                head_idx = idx;
                break;
            }
        }
        const head = head_idx orelse return;
        var tail = head;
        var guard: usize = 0;
        while (self.direct_tx_pending[tail].next_same_conn >= 0 and guard < self.direct_tx_pending.len) : (guard += 1) {
            tail = @intCast(self.direct_tx_pending[tail].next_same_conn);
        }
        self.direct_tx_pending[tail].next_same_conn = @intCast(slot);
        self.direct_tx_pending[slot].has_older = true;
    }

    /// 清除 pending 槽位并让同连接下一个 pending 变为可运行。
    pub fn detachDirectPending(self: *AppShardRuntime, slot: usize) void {
        const next = self.direct_tx_pending[slot].next_same_conn;
        if (next >= 0 and @as(usize, @intCast(next)) < self.direct_tx_pending.len) {
            self.direct_tx_pending[@intCast(next)].has_older = false;
        }
        self.direct_tx_pending_mask &= ~(@as(u64, 1) << @intCast(slot));
        self.direct_tx_pending[slot] = .{};
    }

    pub fn rxConsumerId(self: *const AppShardRuntime) u64 {
        return @as(u64, self.shard_index) + 1;
    }
};

test "app_shard: AppShard factory creates bounded independent value identities" {
    const app = try identity.AppRuntimeHandle.init(0x8000, 7);
    var factory = try Factory.init(std.testing.allocator, app, 3, .{ .rx = 11, .tx = 13, .connections = 17 });
    defer factory.deinit();
    try std.testing.expectEqual(@as(usize, 3), factory.count());
    const first = factory.selectNewFlow(1);
    const same = factory.selectNewFlow(1);
    try std.testing.expect(first.same(same));
    try std.testing.expect(factory.validateEstablished(first));
    try std.testing.expectEqual(@as(u32, 11), factory.quotaFor(first).?.rx);
}

test "app_shard: AppShard factory keeps flow affinity while distributing new hashes" {
    const app = try identity.AppRuntimeHandle.init(0x8001, 9);
    var factory = try Factory.init(std.testing.allocator, app, 4, .{});
    defer factory.deinit();
    const a = factory.selectNewFlow(4);
    const b = factory.selectNewFlow(5);
    try std.testing.expect(!a.same(b));
    try std.testing.expectEqual(a.shard_index, factory.selectNewFlow(4).shard_index);
}

test "app_shard: AppShard quota is isolated and stale generation fails closed" {
    const app = try identity.AppRuntimeHandle.init(0x8002, 10);
    var factory = try Factory.init(std.testing.allocator, app, 2, .{ .rx = 1, .tx = 1, .connections = 1 });
    defer factory.deinit();
    const a = factory.selectNewFlow(0);
    const b = factory.selectNewFlow(1);
    try factory.tryReserve(a, .rx);
    try std.testing.expectError(error.QuotaExceeded, factory.tryReserve(a, .rx));
    try factory.tryReserve(b, .rx);
    try std.testing.expectEqual(@as(u32, 1), factory.usageFor(a).?.rx);
    try std.testing.expectEqual(@as(u32, 1), factory.usageFor(b).?.rx);
    try std.testing.expectError(error.StaleGeneration, factory.tryReserve(.{ .app = app, .shard_index = 0, .generation = 99 }, .rx));
    try factory.release(a, .rx);
    try std.testing.expectEqual(@as(u32, 0), factory.usageFor(a).?.rx);
}
test "app_shard: cached thread id matches gettid and stays stable" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const actual: i32 = @intCast(@import("std").os.linux.gettid());
    try std.testing.expectEqual(actual, currentThreadId());
    try std.testing.expectEqual(currentThreadId(), currentThreadId());
}

test "app_shard: TX-ready pending ring is bounded and preserves FIFO across wrap" {
    var ring = TxReadyPending{};
    var bytes = [_]u8{0} ** 8;
    var packets: [TX_READY_PENDING_CAPACITY + 4]zlink.buffer.PacketBuf = undefined;
    for (0..packets.len) |i| {
        packets[i] = zlink.buffer.PacketBuf.init(&bytes);
    }
    for (0..TX_READY_PENDING_CAPACITY) |i| {
        try std.testing.expect(ring.push(&packets[i]));
    }
    try std.testing.expect(!ring.push(&packets[TX_READY_PENDING_CAPACITY]));
    try std.testing.expectEqual(@as(usize, 0), ring.freeSlots());
    // 消耗 3 个再压回 3 个验证环绕与 FIFO。
    for (0..3) |i| {
        try std.testing.expectEqual(&packets[i], ring.pop().?);
    }
    try std.testing.expect(ring.push(&packets[TX_READY_PENDING_CAPACITY]));
    try std.testing.expect(ring.push(&packets[TX_READY_PENDING_CAPACITY + 1]));
    try std.testing.expect(ring.push(&packets[TX_READY_PENDING_CAPACITY + 2]));
    try std.testing.expectEqual(&packets[3], ring.peek().?);
    var popped: usize = 3;
    while (ring.pop() != null) popped += 1;
    try std.testing.expectEqual(TX_READY_PENDING_CAPACITY + 3, popped);
}
