//! App worker 与 ABI 路径共享的公开协议运行时值类型。
const std = @import("std");
const completion = @import("../../core/completion.zig");
const identity = @import("../core/object_identity.zig");
const lock_metrics = @import("../core/protocol_lock_metrics.zig");
const uds_app = @import("../../ipc/uds/app.zig");
const zlink = @import("zlink");
const mpsc_queue = @import("../core/mpsc_queue.zig");

pub const AppRuntimeHandle = identity.AppRuntimeHandle;
pub const CompletionFn = *const fn (user_data: *anyopaque, event: completion.Completion) void;

/// AppRuntime TX drain 使用的纯值发送请求。在同步批量命令完成前，
/// 调用方持有这些切片；AppShard worker 在发布命令完成前写入每项结果。
pub const SendBatchItem = struct {
    handle: u64,
    data: []const u8,
    result_bytes: usize = 0,
    result_error: ?anyerror = null,
    result_done: bool = false,
};

/// AppRuntime TX drain 用于批量 UDP 发送的 UDP sendTo 请求。
/// 每项携带 dst_ip、dst_port、handle_or_port 与载荷切片。
/// 在 sendToBatchLocked 返回前，调用方持有这些切片。
pub const SendToBatchItem = struct {
    handle_or_port: u64,
    dst_ip: u32,
    dst_port: u16,
    data: []const u8,
    result_bytes: usize = 0,
    result_error: ?anyerror = null,
    result_done: bool = false,
    /// 在协议锁下选定的实际分片本地 UDP 能力凭据。
    /// 仅在能成功捕获身份时才在 ARP miss 时设置。
    arp_retry_handle: u64 = 0,
};

pub const SendLentResult = struct {
    bytes: usize,
    transferred_ownership: bool,
};

pub const SendLentBatchItem = struct {
    handle: u64,
    chunk_idx: u32,
    generation: u32 = 0,
    data: []const u8,
    result_bytes: usize = 0,
    result_error: ?anyerror = null,
    result_done: bool = false,
    transferred_ownership: bool = false,
};

pub const ProtocolCommand = struct {
    pub const Kind = enum(u8) { send, send_batch, recv, close, accept, send_lent, send_lent_batch };

    kind: Kind,
    handle: u64,
    data: []const u8,
    output: []u8 = &.{},
    result_bytes: usize = 0,
    result_handle: u64 = 0,
    result_error: ?anyerror = null,
    batch: []SendBatchItem = &.{},
    lent_batch: []SendLentBatchItem = &.{},
    /// FLAG_LENT 投递时的 UMEM 借出 chunk 序号（send_lent）。
    chunk_idx: u32 = 0,
    /// FLAG_LENT 投递时的借出代次凭据（send_lent）。
    generation: u32 = 0,
    /// 借出 chunk 所属 App（send_lent 期间被 drain retain；
    /// 执行时追加 producer 引用直至 chunk 归还）。nullable 兼容队列 zero-init。
    app: ?*uds_app.App = null,
    transferred_ownership: bool = false,
    done: std.atomic.Value(bool) = .init(false),
    waiter_sleeping: std.atomic.Value(bool) = .init(false),
    /// 供同步生产者等待者使用的独立对齐 futex 字。布尔值仍是 ABI 可见的
    /// 完成发布；该序号仅在短暂无争用自旋后避免固定 nanosleep。
    done_seq: std.atomic.Value(u32) align(4) = .init(0),
    /// Stage1 LENT 异步完成通道：置位表示本命令由 AppShard worker 执行后
    /// 推送进 done_queue 交 IO drain 线程批量收割，无同步等待者。
    async_done: bool = false,
    done_queue: ?*LentDoneQueue = null,
};

/// LENT 异步完成队列类型：多 protocol shard worker 生产、单 drain 线程消费。
pub const LentDoneQueue = mpsc_queue.MpscQueue(?*ProtocolCommand);

/// 已发布但尚未等待的 send-batch 命令的调用方自有存储。
pub const SendBatchTicket = struct {
    command: ProtocolCommand = undefined,
};

pub const SendLentBatchTicket = struct {
    command: ProtocolCommand = undefined,
};

pub const State = enum { registered, active, draining, destroyed };
pub const ProtocolCommandLaneState = enum(u8) { disabled, enabled, draining };
pub const DeferredEventMask = struct {
    connected: bool = false,
    recv_ready: bool = false,
    send_ready: bool = false,
    listener: ?zlink.ListenerHandle = null,
};

pub inline fn connKey(zconn: zlink.ConnHandle) u64 {
    return (@as(u64, zconn.generation) << 32) | @as(u64, zconn.slot);
}

// P0-PERF: 未接入连接积压的 O(1) 哈希表容量。
pub const DEFERRED_EVENT_CAPACITY: usize = 65536;
// 即使配置的事件预算很大，也要保持协议锁持有时间有界。控制面调用
// （accept/recv/close）共享此运行时，必须在事件批次之间获得机会。
pub const PROTOCOL_EVENT_LOCK_SLICE: usize = 16;
pub const PROTOCOL_COMMAND_BATCH_CAPACITY: usize = 256;
/// 命令生产者在连接频繁变动期间可使 FIFO 保持非空。
/// 限制单次协议锁持有时间，同时保留更大的暂存缓冲，
/// 以兼容使用旧 256 项预算的调用方。
pub const PROTOCOL_COMMAND_LOCK_SLICE: usize = 16;
pub const PROTOCOL_LOCK_SAMPLE_MASK: u32 = 63;

pub const ProtocolLockDiagnostics = struct {
    sampled_acquires: u64 = 0,
    contended_acquires: u64 = 0,
    wait_ns: u64 = 0,
    sampled_holds: u64 = 0,
    hold_ns: u64 = 0,
    /// 按调用方角色分组（立项 20261106 特性二）。上面 5 个聚合计数器口径完全不变，
    /// 本数组是它们的按角色细分：`sum(by_caller[*].contended) == contended_acquires`，
    /// 但 hold 侧可能有残差，残差在 `hold_unattributed` 里可见。
    by_caller: [lock_metrics.CALLER_COUNT]lock_metrics.CallerStats =
        std.mem.zeroes([lock_metrics.CALLER_COUNT]lock_metrics.CallerStats),
    /// unlock 时本线程没有配对的获取记录（跳线程释放或配对失衡），故持有量无法归因。
    hold_unattributed: u64 = 0,
};

/// 取锁调用方角色（详见 `protocol_lock_metrics.zig` 模块头）。
pub const ProtocolLockCaller = lock_metrics.Caller;

/// 在当前线程进入某个调用方角色的作用域，返回旧角色供 `exitLockCaller` 恢复。
/// 只在入口函数标注一次即可覆盖其全部嵌套取锁点。
pub fn enterLockCaller(caller: ProtocolLockCaller) ProtocolLockCaller {
    return lock_metrics.enterCaller(caller);
}

pub fn exitLockCaller(prev: ProtocolLockCaller) void {
    lock_metrics.exitCaller(prev);
}

pub const ProtocolCommandDiagnostics = struct {
    enqueued: u64 = 0,
    executed: u64 = 0,
    rejected: u64 = 0,
    send_batch_commands: u64 = 0,
    send_batch_items: u64 = 0,
};

pub const ProtocolCommandWakeFn = *const fn (*anyopaque) void;

/// daemon 侧关闭连接回收契约：App worker 循环对 App 自有的 SessionTable
/// 执行增量 GC（物理分片 cleanupClosedConns 看不到这些 conn）。已销毁的 conn
/// 通过此回调上报，使 UDS 层可释放 eventfd 与 conn 注册；该调用始终在
/// 协议锁之外进行。
pub const ReclaimConnFn = *const fn (user_data: ?*anyopaque, opaque_conn: u64) void;

pub const HandleCacheEntry = struct { local_id: u64 = 0, token: u64 = 0 };

pub const ConnHandleCache = struct {
    entries: [4096]HandleCacheEntry = [_]HandleCacheEntry{.{}} ** 4096,

    fn slot(local_id: u64) usize {
        const HASH_PRIME: u64 = 0x9e3779b97f4a7c15;
        return @as(usize, @truncate((local_id *% HASH_PRIME) >> 52)) & (4096 - 1);
    }

    pub fn get(self: *const ConnHandleCache, local_id: u64) ?u64 {
        const entry = &self.entries[slot(local_id)];
        if (entry.local_id == local_id and entry.token != 0) return entry.token;
        return null;
    }

    pub fn put(self: *ConnHandleCache, local_id: u64, token: u64) void {
        self.entries[slot(local_id)] = .{ .local_id = local_id, .token = token };
    }

    pub fn invalidate(self: *ConnHandleCache, local_id: u64) void {
        const entry = &self.entries[slot(local_id)];
        if (entry.local_id == local_id) entry.* = .{};
    }
};
pub const UdpPortConn = struct { port: u16 = 0, conn_id: u32 = 0 };

pub const UdpPortRegistry = struct {
    entries: [16]UdpPortConn = [_]UdpPortConn{.{}} ** 16,
    count: usize = 0,
    registered: std.atomic.Value(bool) = .init(false),

    pub fn items(self: *const UdpPortRegistry) []const UdpPortConn {
        return self.entries[0..self.count];
    }

    pub fn add(self: *UdpPortRegistry, port: u16, conn_id: u32) void {
        if (self.count < self.entries.len) {
            self.entries[self.count] = .{ .port = port, .conn_id = conn_id };
            self.count += 1;
        }
        self.registered.store(true, .release);
    }

    pub fn removeConn(self: *UdpPortRegistry, conn_id: u32) void {
        var index: usize = 0;
        while (index < self.count) {
            if (self.entries[index].conn_id == conn_id) {
                self.count -= 1;
                self.entries[index] = self.entries[self.count];
                continue;
            }
            index += 1;
        }
    }

    pub fn isRegistered(self: *const UdpPortRegistry) bool {
        return self.registered.load(.monotonic);
    }
};

/// 同步协议命令通道的完整可变状态。
/// 生产/消费/状态门控/统计/唤醒节流属于同一生命周期，收敛为一个子结构，
/// 避免 AppProtocolRuntime 上散落十余个 protocol_command_* 字段。
pub const CommandLane = struct {
    queue: mpsc_queue.MpscQueue(?*ProtocolCommand) = undefined,
    state: std.atomic.Value(ProtocolCommandLaneState) = .init(.disabled),
    gate: std.atomic.Value(bool) = .init(false),
    admissions: std.atomic.Value(usize) = .init(0),
    inflight: std.atomic.Value(usize) = .init(0),
    enqueued: std.atomic.Value(u64) = .init(0),
    executed: std.atomic.Value(u64) = .init(0),
    rejected: std.atomic.Value(u64) = .init(0),
    send_batch_commands: std.atomic.Value(u64) = .init(0),
    send_batch_items: std.atomic.Value(u64) = .init(0),
    wake_pending: std.atomic.Value(bool) = .init(false),
    wake_fn: ?ProtocolCommandWakeFn = null,
    wake_user_data: ?*anyopaque = null,

    pub fn deinit(self: *CommandLane, allocator: std.mem.Allocator) void {
        self.queue.deinit(allocator);
    }
};

test "protocol types: udp port registry add and remove keeps swap-order semantics" {
    var reg = UdpPortRegistry{};
    reg.add(1000, 1);
    reg.add(1000, 2);
    reg.add(2000, 3);
    try std.testing.expectEqual(@as(usize, 3), reg.count);
    try std.testing.expect(reg.isRegistered());

    reg.removeConn(1);
    try std.testing.expectEqual(@as(usize, 2), reg.count);
    for (reg.items()) |entry| try std.testing.expect(entry.conn_id != 1);

    reg.removeConn(3);
    reg.removeConn(2);
    try std.testing.expectEqual(@as(usize, 0), reg.count);
}

test "protocol types: conn handle cache roundtrip and invalidation" {
    var cache = ConnHandleCache{};
    try std.testing.expectEqual(@as(?u64, null), cache.get(7));
    cache.put(7, 0xabc);
    try std.testing.expectEqual(@as(?u64, 0xabc), cache.get(7));
    cache.invalidate(7);
    try std.testing.expectEqual(@as(?u64, null), cache.get(7));
}
