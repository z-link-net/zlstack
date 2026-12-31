//! 每 App 的协议执行上下文。
//!
//! 本类型有意不拥有任何物理 Queue、AppIoLane、XSK、UMEM、后端上下文或环。
//! 物理 TX 通过后续的 TxEnvelope sink 消费；协议状态保持在本 AppRuntime 本地。
const std = @import("std");
const bootstrap = @import("../core/bootstrap.zig");
const config = @import("../../config.zig");
const util = @import("../../common/util.zig");
const completion = @import("../../core/completion.zig");
const session_mod = @import("../../core/session.zig");
const engine_factory = @import("../core/protocol_engine_factory.zig");
const runtime_context_mod = @import("../core/runtime_context.zig");
const identity = @import("../core/object_identity.zig");
const app_handle = @import("app_handle.zig");
const lock_metrics = @import("../core/protocol_lock_metrics.zig");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const mpsc_queue = @import("../core/mpsc_queue.zig");
const protocol_reclaim = @import("../datapath/protocol_reclaim.zig");
const protocol_command_lane = @import("../datapath/protocol_command_lane.zig");
const app_owned_packet_pool = @import("app_owned_packet_pool.zig");
const app_protocol_listener = @import("app_protocol_listener.zig");
const app_protocol_send = @import("app_protocol_send.zig");
const app_protocol_accept = @import("app_protocol_accept.zig");
const app_protocol_conn_abi = @import("app_protocol_conn_abi.zig");
const uds_app = @import("../../ipc/uds/app.zig");
const uds_state = @import("../../ipc/uds/state.zig");
const lent_tx_mod = @import("../datapath/lent_tx_queue.zig");
const swallowed = @import("../../common/swallowed.zig");
const ArpProbeTable = @import("../core/arp_probe_table.zig").ProbeTable(32);

test "app_protocol_runtime: lent TX rejects cross-App and cross-chunk payloads" {
    var umem: [12288]u8 = @splat(0);
    const valid = umem[4096 + zabi.ipc.UMEM_HEADROOM .. 4096 + zabi.ipc.UMEM_HEADROOM + 10];
    try std.testing.expect(validLentAppPayload(2, 1, 1, 0, 16, 1, &umem, valid));
    try std.testing.expect(!validLentAppPayload(1, 0, 1, 0, 16, 1, &umem, valid));
    try std.testing.expect(!validLentAppPayload(2, 0, 1, 0, 16, 1, &umem, valid));
    try std.testing.expect(!validLentAppPayload(2, 1, 1, 0, 16, 1, &umem, umem[4095..4100]));
    try std.testing.expect(!validLentAppPayload(2, 1, 1, 0, 16, 1, &umem, umem[8180..8200]));
}

test "app_protocol_runtime: ARP probes and replies stay with the owning runtime" {
    const testing = std.testing;
    const cfg = config.Config{ .backend = .tap };
    const first = try AppProtocolRuntime.create(testing.allocator, try AppRuntimeHandle.init(0x8020, 1), 0, cfg);
    defer first.deinit();
    const second = try AppProtocolRuntime.create(testing.allocator, try AppRuntimeHandle.init(0x8021, 1), 0, cfg);
    defer second.deinit();
    const engine = first.context.protocolEngine().?;
    const local_ip = engine.cfg.iface.ip;
    const local_mac = engine.cfg.iface.mac;
    const target = (local_ip & 0xffffff00) | (if (local_ip & 0xff == 2) @as(u32, 3) else 2);
    const mac = [6]u8{ 2, 3, 4, 5, 6, 7 };
    first.lockProtocol();
    first.requestUdpNeighborLocked(engine, target);
    first.unlockProtocol();
    var packets: [1]*zlink.buffer.PacketBuf = undefined;
    try testing.expectEqual(@as(usize, 1), engine.flushTx(&packets));
    defer engine.pool.free(packets[0]);
    const frame = packets[0].head();
    try testing.expectEqual(zlink.ethernet.ETHER_TYPE_ARP, std.mem.readInt(u16, frame[12..14], .big));
    const hop = try engine.udpNextHop(target);
    try testing.expectEqual(hop, std.mem.readInt(u32, frame[38..42], .big));
    const now_ns = @import("../core/runtime_tx.zig").monotonicNowNs();
    try testing.expect(!second.acceptArpReply(hop, mac, local_ip, local_mac, now_ns));
    try testing.expect(!first.acceptArpReply(hop +% 1, mac, local_ip, local_mac, now_ns));
    try testing.expect(!first.acceptArpReply(hop, mac, local_ip +% 1, local_mac, now_ns));
    first.lockProtocol();
    const accepted_while_locked = first.acceptArpReply(hop, mac, local_ip, local_mac, now_ns);
    first.unlockProtocol();
    try testing.expect(!accepted_while_locked);
    try testing.expect(first.acceptArpReply(hop, mac, local_ip, local_mac, now_ns));
    try testing.expectEqual(mac, engine.arp_cache.getNoLru(hop).?.mac);
    try testing.expect(!first.acceptArpReply(hop, mac, local_ip, local_mac, now_ns));
}

test "app_protocol_runtime: stale UDP opaque handle cannot fall back to another port" {
    const testing = std.testing;
    const cfg = config.Config{ .backend = .tap };
    const protocol = try AppProtocolRuntime.create(testing.allocator, try AppRuntimeHandle.init(0x8022, 71), 0, cfg);
    defer protocol.deinit();
    const stale = try protocol.openUdp(53080);
    try protocol.close(stale);
    const current = try protocol.openUdp(53081);
    const engine = protocol.context.protocolEngine().?;
    const target: u32 = 0xc0000202;
    engine.arp_cache.insert(try engine.udpNextHop(target), .{ 2, 3, 4, 5, 6, 7 }, 1);
    try testing.expectError(error.BadFd, protocol.sendTo(stale, target, 53, "a"));
    // 低位为零的无效不透明令牌过去会选中第一个 UDP 端口。
    try testing.expectError(error.BadFd, protocol.sendTo(0xffff000000000000, target, 53, "a"));
    try testing.expectEqual(@as(usize, 1), try protocol.sendTo(current, target, 53, "a"));
}

test "app_protocol_runtime: ARP miss captures the UDP handle before concurrent close and rebind" {
    const testing = std.testing;
    const Closer = struct {
        protocol: *AppProtocolRuntime,
        handle: u64,
        started: std.atomic.Value(bool) = .init(false),
        result: ?anyerror = null,
        pub fn run(self: *@This()) void {
            self.started.store(true, .release);
            self.protocol.close(self.handle) catch |err| {
                self.result = err;
            };
        }
    };
    const cfg = config.Config{ .backend = .tap };
    const protocol = try AppProtocolRuntime.create(testing.allocator, try AppRuntimeHandle.init(0x8023, 72), 0, cfg);
    defer protocol.deinit();
    protocol.arp_iface = null;
    const original = try protocol.openUdp(53080);
    const engine = protocol.context.protocolEngine().?;
    const target: u32 = 0xc6336401;
    const hop = try engine.udpNextHop(target);
    engine.arp_cache.remove(hop);
    var item = SendToBatchItem{ .handle_or_port = 53080, .dst_ip = target, .dst_port = 53, .data = "a" };
    var closer = Closer{ .protocol = protocol, .handle = original };
    protocol.lockProtocol();
    const thread = std.Thread.spawn(.{}, Closer.run, .{&closer}) catch |err| {
        protocol.unlockProtocol();
        return err;
    };
    while (!closer.started.load(.acquire)) std.atomic.spinLoopHint();
    _ = protocol.sendToBatchLocked((&item)[0..1]);
    protocol.unlockProtocol();
    thread.join();
    try testing.expect(closer.result == null);
    try testing.expect(item.result_done);
    try testing.expectEqual(error.ArpIncomplete, item.result_error.?);
    try testing.expectEqual(original, item.arp_retry_handle);
    const replacement = try protocol.openUdp(53080);
    try testing.expect(replacement != original);
    engine.arp_cache.insert(hop, .{ 2, 3, 4, 5, 6, 7 }, 1);
    try testing.expectError(error.BadFd, protocol.sendTo(item.arp_retry_handle, target, 53, "a"));
    try testing.expectEqual(@as(usize, 1), try protocol.sendTo(replacement, target, 53, "a"));
}

test "app_protocol_runtime: lent mailbox wakes its physical owner only after successful publication" {
    const Probe = struct {
        var woke: ?u16 = null;
        const Mailbox = struct {
            accept: bool,
            pub fn push(self: *@This(), _: u8) bool {
                return self.accept;
            }
        };
        pub fn wake(shard: u16) void {
            woke = shard;
        }
    };
    const Owner = struct { shard_idx: u16, app_lent_mailbox: Probe.Mailbox };
    var owner = Owner{ .shard_idx = 3, .app_lent_mailbox = .{ .accept = false } };
    Probe.woke = null;
    try std.testing.expect(!publishLentAndWake(&owner, @as(u8, 1), Probe.wake));
    try std.testing.expect(Probe.woke == null);
    owner.app_lent_mailbox.accept = true;
    try std.testing.expect(publishLentAndWake(&owner, @as(u8, 1), Probe.wake));
    try std.testing.expectEqual(@as(?u16, 3), Probe.woke);
}

const protocol_types = @import("app_protocol_types.zig");
const app_protocol_io = @import("app_protocol_io.zig");
const validLentAppPayload = app_protocol_io.validLentAppPayload;
const publishLentAndWake = app_protocol_io.publishLentAndWake;
const isStaleRecvError = app_protocol_io.isStaleRecvError;
pub const AppRuntimeHandle = protocol_types.AppRuntimeHandle;
pub const CompletionFn = protocol_types.CompletionFn;
pub const SendBatchItem = protocol_types.SendBatchItem;
pub const SendToBatchItem = protocol_types.SendToBatchItem;
pub const SendLentResult = protocol_types.SendLentResult;
pub const SendLentBatchItem = protocol_types.SendLentBatchItem;
pub const ProtocolCommand = protocol_types.ProtocolCommand;
pub const SendBatchTicket = protocol_types.SendBatchTicket;
pub const SendLentBatchTicket = protocol_types.SendLentBatchTicket;
pub const State = protocol_types.State;
pub const ProtocolCommandLaneState = protocol_types.ProtocolCommandLaneState;
pub const DeferredEventMask = protocol_types.DeferredEventMask;
pub const DEFERRED_EVENT_CAPACITY = protocol_types.DEFERRED_EVENT_CAPACITY;
pub const PROTOCOL_EVENT_LOCK_SLICE = protocol_types.PROTOCOL_EVENT_LOCK_SLICE;
pub const PROTOCOL_COMMAND_BATCH_CAPACITY = protocol_types.PROTOCOL_COMMAND_BATCH_CAPACITY;
pub const PROTOCOL_COMMAND_LOCK_SLICE = protocol_types.PROTOCOL_COMMAND_LOCK_SLICE;
pub const ProtocolLockDiagnostics = protocol_types.ProtocolLockDiagnostics;
pub const ProtocolLockCaller = protocol_types.ProtocolLockCaller;
pub const enterLockCaller = protocol_types.enterLockCaller;
pub const exitLockCaller = protocol_types.exitLockCaller;
pub const ProtocolCommandDiagnostics = protocol_types.ProtocolCommandDiagnostics;
pub const ProtocolCommandWakeFn = protocol_types.ProtocolCommandWakeFn;
pub const ReclaimConnFn = protocol_types.ReclaimConnFn;
pub const HandleCacheEntry = protocol_types.HandleCacheEntry;
pub const UdpPortConn = protocol_types.UdpPortConn;
pub const connKey = protocol_types.connKey;
const PROTOCOL_LOCK_SAMPLE_MASK = protocol_types.PROTOCOL_LOCK_SAMPLE_MASK;

threadlocal var protocol_lock_sample_tick: u32 = 0;
threadlocal var protocol_lock_sample_runtime: ?*AppProtocolRuntime = null;
threadlocal var protocol_lock_sample_start_ns: u64 = 0;
/// 本线程当前持锁的获取时角色（获取时写入、释放时消费）。它同时充当
/// “同线程 lock/unlock 已配对”的凭证：unlock 时为 null 即归因失败，计入
/// `hold_unattributed`而不是静默漏计（跳线程释放或配对失衡都会走到这里）。
threadlocal var protocol_lock_acquired_caller: ?lock_metrics.Caller = null;

pub const AppProtocolRuntime = struct {
    app: AppRuntimeHandle,
    /// 创建时的配置快照。绑定到本实例，使运行时及其拆出的 I/O 模块
    /// 永不直接读取 `bootstrap.config()`。
    cfg: config.Config,
    /// AppRuntime 内的 AppShard 索引。并入不透明 ABI 对象绑定，
    /// 使每分片会话/连接槽永不碰撞。
    shard_index: u16 = 0,
    allocator: std.mem.Allocator,
    arp_iface: ?@import("../core/arp_preload.zig").InterfaceName,
    context: *runtime_context_mod.RuntimeContext,
    listeners: std.AutoHashMap(u16, u64),
    /// Engine 事件可能在 ABI accept 调用物化对应 App SessionTable 条目之前到达。
    /// 保留这些值事件直到 accept 绑定 zlink 连接，而不是丢弃数据。
    // 事件可能在 accept_conn 把 zlink 连接绑定到 App 自有 SessionTable 之前到达。
    // 以 connKey(zconn) 为键，实现 O(1) 查找、插入与重放，无需线性扫描。
    deferred_events: std.AutoHashMap(u64, DeferredEventMask),
    completion_fn: ?CompletionFn = null,
    completion_user_data: ?*anyopaque = null,
    reclaim_conn_fn: ?ReclaimConnFn = null,
    reclaim_conn_user_data: ?*anyopaque = null,
    /// D3.6: close 命令 barrier；返回 true 时暂不执行该连接 close，等待前序 TX 消费。
    close_barrier_fn: ?*const fn (user_data: ?*anyopaque, shard_index: u16, conn_id: u64) bool = null,
    close_barrier_user_data: ?*anyopaque = null,
    protocol_lock: std.atomic.Mutex = .unlocked,
    lock_stats: lock_metrics.LockMetrics = .{},
    /// 同步命令在完成前由调用方以值方式拥有；有界队列只转移指针，
    /// 而调用方在等待。这在把 Engine 写入移到 AppShard worker 的同时
    /// 保持 ABI 返回契约。
    command_lane: protocol_types.CommandLane = .{},
    state: State = .active,
    /// 增量 App-session 回收的游标。关闭只在 App worker 线程上发生，
    /// 因此无需原子操作。
    reclaim_cursor: usize = 0,
    last_reclaim_ns: u64 = 0,
    recv_copy_failure_sampled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    owned_packets: app_owned_packet_pool.Pool = .{},

    /// 分片本地的直连句柄缓存。（P0-PERF）
    /// Fibonacci 乘法哈希（见 opaqueObject），打散指针低位零；（P1-PERF 2026-09-16 (Opt16)）
    /// 保持 4096 槽位避免额外内存/缓存压力，命中率从 ~12.5% 提升至 ~50%。
    conn_handle_cache: protocol_types.ConnHandleCache = .{},
    udp_ports: protocol_types.UdpPortRegistry = .{},
    /// 令牌绝不逃出本协议实例。因此其实时分配地址足以隔离
    /// 同时存活的探测表。
    arp_probes: ArpProbeTable,

    pub fn create(allocator: std.mem.Allocator, app: AppRuntimeHandle, shard_index: u16, cfg: config.Config) !*AppProtocolRuntime {
        const self = try allocator.create(AppProtocolRuntime);
        errdefer allocator.destroy(self);
        const context = try allocator.create(runtime_context_mod.RuntimeContext);
        errdefer allocator.destroy(context);
        context.* = try runtime_context_mod.RuntimeContext.init(allocator, app);
        errdefer context.deinit();
        if (!context.handle().same(app)) return error.IdentityMismatch;
        const engine = try engine_factory.create(allocator, cfg, context);
        engine.shard_idx = shard_index;
        engine.pool.owner_core = shard_index;
        try context.configureExecutionOwner(@as(u64, @intCast(app.slot)), .app_worker);
        const listeners = std.AutoHashMap(u16, u64).init(allocator);
        var command_lane = protocol_types.CommandLane{};
        command_lane.queue = try mpsc_queue.MpscQueue(?*ProtocolCommand).init(allocator, 4096);
        errdefer command_lane.deinit(allocator);
        self.* = .{
            .app = app,
            .cfg = cfg,
            .shard_index = shard_index,
            .allocator = allocator,
            .arp_iface = @import("../core/arp_preload.zig").boundInterface(cfg),
            .context = context,
            .listeners = listeners,
            .deferred_events = std.AutoHashMap(u64, DeferredEventMask).init(allocator),
            .command_lane = command_lane,
            .arp_probes = try ArpProbeTable.init(@intFromPtr(self), @as(u64, cfg.arp_probe_timeout_ms) * std.time.ns_per_ms),
        };
        self.owned_packets.cfg = &self.cfg;
        // 预分配建立突发事件积压哈希表
        try self.deferred_events.ensureTotalCapacity(@max(cfg.deferred_event_capacity, 1));
        return self;
    }

    pub fn deinit(self: *AppProtocolRuntime) void {
        if (self.state == .destroyed) return;
        self.disableProtocolCommandLane();
        self.state = .draining;
        // 在 runtime 拆除前，App worker 已由 AppContext join。
        // 在其不透明绑定与回收回调仍有效时关闭每个残留 SessionTable 槽；
        // 下面的 deinit 会撤销该 runtime。
        _ = protocol_reclaim.reclaimAllConnsForTeardown(self);
        self.lockProtocol();
        var iterator = self.listeners.valueIterator();
        while (iterator.next()) |listener_id| {
            app_handle.global().unbindObject(self.app, .listener, self.shard_index, listener_id.*);
            self.context.sessions.destroyListener(listener_id.*);
        }
        app_handle.global().unbindRuntime(self.app);
        self.listeners.clearAndFree();
        self.deferred_events.deinit();
        self.command_lane.deinit(self.allocator);
        self.owned_packets.deinit(self.allocator);
        self.unlockProtocol();
        self.context.deinit();
        self.allocator.destroy(self.context);
        self.state = .destroyed;
        self.allocator.destroy(self);
    }

    pub fn isActive(self: *const AppProtocolRuntime) bool {
        return self.state == .active and self.context.isReady();
    }

    pub fn identity(self: *const AppProtocolRuntime) AppRuntimeHandle {
        return self.app;
    }

    pub fn listenExclusive(self: *AppProtocolRuntime, port: u16) !u64 {
        self.lockProtocol();
        defer self.unlockProtocol();
        if (!self.isActive()) return error.RuntimeNotReady;
        if (self.context.sessions.findListenerByPort(port) != null) return error.AddressInUse;

        const listener_id = try self.context.sessions.createListener(port, @intCast(self.app.slot));
        errdefer self.context.sessions.destroyListener(listener_id);
        _ = self.context.sessions.activateListener(listener_id);
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        const zlistener = try engine.listen(port);
        try self.context.sessions.bindZlinkListener(listener_id, zlistener);
        try self.context.sessions.markListenerIngressReady(listener_id);
        // IPv6 双栈：若引擎配置了本地 IPv6 地址，
        // 同时在同一端口注册一个 IPv6 listener，使 IPv6 连接
        // 能与 IPv4 一并被接受。
        if (engine.hasIpv6()) {
            if (engine.listen6(port)) |zlistener6| {
                self.context.sessions.bindZlinkListener6(listener_id, zlistener6) catch |err| {
                    std.log.warn("bindZlinkListener6({}) failed (non-fatal): {any}", .{ port, err });
                };
            } else |err| {
                std.log.warn("listen6({}) failed (non-fatal): {any}", .{ port, err });
            }
        }
        try self.listeners.put(port, listener_id);
        return try self.opaqueObject(.listener, listener_id);
    }
    pub fn openUdp(self: *AppProtocolRuntime, port: u16) !u64 {
        self.lockProtocol();
        defer self.unlockProtocol();
        if (!self.isActive()) return error.RuntimeNotReady;
        const conn_id = try self.context.sessions.createConn(port, @intCast(self.app.slot));
        errdefer self.context.sessions.destroyConn(conn_id);
        const conn = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
        conn.protocol = .udp;
        conn.physical_protocol_registration = false;
        conn.local_port = port;
        conn.state = .bound;
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        const zconn = engine.openUdp(port) catch |err| switch (err) {
            error.NoMem => return error.NoMem,
            else => return error.WouldBlock,
        };
        std.log.info("[APP_PROTO_OPEN_UDP] shard={} port={} engine=0x{x} zconn={any} active_udp={d}", .{ self.shard_index, port, @intFromPtr(engine), zconn, engine.sessions.udp.count });
        errdefer engine.close(zconn) catch {
            swallowed.note(.runtime_best_effort);
        };
        try self.context.sessions.bindZlinkConn(conn_id, zconn);
        self.udp_ports.add(port, @intCast(conn_id));
        return try self.opaqueObject(.conn, conn_id);
    }

    pub fn listen(self: *AppProtocolRuntime, port: u16) !u64 {
        return app_protocol_listener.listen(self, port);
    }

    pub fn closeListener(self: *AppProtocolRuntime, handle: u64) void {
        app_protocol_listener.closeListener(self, handle);
    }

    pub fn closeListenerChecked(self: *AppProtocolRuntime, handle: u64) !void {
        return app_protocol_listener.closeListenerChecked(self, handle);
    }

    pub fn listenerPort(self: *AppProtocolRuntime, handle: u64) ?u16 {
        return app_protocol_listener.listenerPort(self, handle);
    }

    pub fn listenerHasPendingAccept(self: *AppProtocolRuntime, handle: u64) bool {
        return app_protocol_listener.listenerHasPendingAccept(self, handle);
    }

    pub fn udpPort(self: *AppProtocolRuntime, handle: u64) ?u16 {
        const conn_id = self.decodeObject(handle, .conn) catch return null;
        const conn = self.context.sessions.getConn(conn_id) orelse return null;
        return if (conn.protocol == .udp) conn.local_port else null;
    }

    /// 非破坏性可读性探测，用于判断某个 recv_ready completion 是否仍有
    /// 数据支撑。同一 conn 的重复 completion 是正常的（Engine 仅在其自身
    /// 队列 pending 时合并），因此单凭 WouldBlock 无法区分“过期提示”与
    /// “数据尚不可见”。任何内部错误都保守返回 `true`，使事件保持入队，
    /// 而非冒丢失唤醒的风险。
    pub fn hasPendingRecv(self: *AppProtocolRuntime, handle: u64) bool {
        const conn_id = self.decodeObject(handle, .conn) catch return true;
        const session = self.context.sessions.getConn(conn_id) orelse return true;
        if (session.state == .closed) return true;
        const zconn = session.zlink_conn orelse return true;
        const engine = self.context.protocolEngine() orelse return true;
        return engine.hasReadablePackets(zconn);
    }

    pub fn connPeerInfo(self: *AppProtocolRuntime, handle: u64) @import("../../core/conn.zig").PeerInfo {
        self.lockProtocol();
        defer self.unlockProtocol();
        const conn_id = self.decodeObject(handle, .conn) catch return .{};
        const session = self.context.sessions.getConn(conn_id) orelse return .{};
        var info = @import("../../core/conn.zig").PeerInfo{ .generation = session.generation };
        if (session.zlink_conn) |zconn| {
            if (self.context.protocolEngine()) |engine| {
                if (engine.getPeerAddr(zconn)) |pn| {
                    info = @import("../../core/conn.zig").peerInfoFromZlinkAddr(pn.family, pn.ip4, pn.ip6, pn.port, session.generation);
                } else |_| {}
            }
        }
        return info;
    }

    pub fn connConnectedAt(self: *AppProtocolRuntime, handle: u64) ?u64 {
        self.lockProtocol();
        defer self.unlockProtocol();
        const conn_id = self.decodeObject(handle, .conn) catch return null;
        const conn = self.context.sessions.getConn(conn_id) orelse return null;
        return if (conn.connected_at_ns > 0) conn.connected_at_ns else null;
    }

    /// 供延迟 recv handoff 使用的纯值状态检查。recv_ready completion 可能
    /// 比 ABI close 请求存活更久；调用方在触碰 Engine RX 池之前
    /// 会丢弃这些过期工作。
    pub fn connIsClosed(self: *AppProtocolRuntime, handle: u64) bool {
        self.lockProtocol();
        defer self.unlockProtocol();
        const conn_id = self.decodeObject(handle, .conn) catch return true;
        const conn = self.context.sessions.getConn(conn_id) orelse return true;
        return conn.state == .closed;
    }

    pub fn setCompletionSink(self: *AppProtocolRuntime, callback: CompletionFn, user_data: *anyopaque) void {
        self.completion_fn = callback;
        self.completion_user_data = user_data;
    }

    pub fn drive(self: *AppProtocolRuntime, now_ns: u64) !void {
        return self.driveWithBudget(now_ns, std.math.maxInt(usize));
    }

    /// 以有界工作量驱动 AppShard 协议属主。
    ///
    /// 兼容的 `drive()` API 保持其历史“排空至空”行为，但生产环境的 App worker
    /// 不得让某个 App 消费无界的 completion/event 积压而饿死其他 App 或拆除。
    /// Engine 事件与 App completion 回调共享该预算；预算耗尽后产生的回调
    /// 留在队列中等待下一轮。
    pub fn driveBounded(self: *AppProtocolRuntime, now_ns: u64, budget: usize) !void {
        if (budget == 0) return;
        return self.driveWithBudget(now_ns, budget);
    }

    pub fn driveWithBudget(self: *AppProtocolRuntime, now_ns: u64, budget: usize) !void {
        return app_protocol_io.driveWithBudget(self, now_ns, budget);
    }

    /// 注册一个回调，用于接收 daemon 侧 App-runtime 回收扫描所销毁的不透明
    /// conn 令牌。UDS 层用它释放每 App 的 eventfd 与 conn 注册。
    pub fn setReclaimConnCallback(self: *AppProtocolRuntime, callback: ReclaimConnFn, user_data: ?*anyopaque) void {
        protocol_reclaim.setReclaimConnCallback(self, callback, user_data);
    }

    pub fn reclaimClosedConns(self: *AppProtocolRuntime, now_ns: u64, budget: usize) usize {
        return protocol_reclaim.reclaimClosedConns(self, now_ns, budget);
    }

    pub fn reclaimSingleConn(self: *AppProtocolRuntime, local_id: u64) void {
        protocol_reclaim.reclaimSingleConn(self, local_id);
    }

    pub fn reclaimAllConnsForTeardown(self: *AppProtocolRuntime) usize {
        return protocol_reclaim.reclaimAllConnsForTeardown(self);
    }

    /// 串行化 Engine TX 环提取与 App API 调用。调用方仅在拷贝并释放之前
    /// 拥有返回的 PacketBuf。
    pub fn flushTx(self: *AppProtocolRuntime, out: []*zlink.buffer.PacketBuf) !usize {
        const owner_id = try self.context.enterConfiguredExecution();
        defer self.context.leaveExecution(owner_id) catch |err| {
            std.log.err("AppProtocolRuntime TX execution owner release failed owner={} err={}", .{ owner_id, err });
        };
        self.lockProtocol();
        defer self.unlockProtocol();
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        return engine.flushTx(out);
    }

    pub fn drainEngineSignals(self: *AppProtocolRuntime) !usize {
        const owner_id = try self.context.enterConfiguredExecution();
        defer self.context.leaveExecution(owner_id) catch |err| {
            std.log.err("AppProtocolRuntime signal execution owner release failed owner={} err={}", .{ owner_id, err });
        };
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        var events: [256]zlink.Event = undefined;
        var total: usize = 0;
        var pushed_any = false;
        while (true) {
            const count = engine.pollEvents(&events);
            if (count == 0) break;
            for (events[0..count]) |event| {
                if (try self.processEvent(event)) |item| {
                    try self.context.sessions.pushCompletion(item);
                    pushed_any = true;
                }
            }
            total += count;
            if (count < events.len) break;
        }
        if (pushed_any) {
            uds_state.signalRetryWork();
        }
        return total;
    }

    /// 在调用方持有已配置执行令牌与协议锁的前提下，最多排空 `budget`
    /// 个 Engine 事件。该接口有意与兼容的 drainEngineSignals() API 分开。
    pub fn drainEngineSignalsBoundedLocked(self: *AppProtocolRuntime, budget: usize) !usize {
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        var events: [256]zlink.Event = undefined;
        var total: usize = 0;
        var pushed_any = false;
        while (total < budget) {
            const limit = @min(events.len, budget - total);
            const count = engine.pollEvents(events[0..limit]);
            if (count == 0) break;
            for (events[0..count]) |event| {
                if (try self.processEvent(event)) |item| {
                    try self.context.sessions.pushCompletion(item);
                    pushed_any = true;
                }
            }
            total += count;
            if (count < limit) break;
        }
        if (pushed_any) {
            uds_state.signalRetryWork();
        }
        return total;
    }

    pub fn accept(self: *AppProtocolRuntime, handle: u64) !u64 {
        return app_protocol_accept.accept(self, handle);
    }

    pub fn acceptLocked(self: *AppProtocolRuntime, handle: u64) !u64 {
        return app_protocol_accept.acceptLocked(self, handle);
    }

    pub fn notifyCompletions(self: *AppProtocolRuntime, events: []const completion.Completion) void {
        app_protocol_accept.notifyCompletions(self, events);
    }

    pub fn replayDeferredEventsForConn(self: *AppProtocolRuntime, zconn: zlink.ConnHandle, conn_id: u64) !bool {
        return app_protocol_accept.replayDeferredEventsForConn(self, zconn, conn_id);
    }

    pub fn send(self: *AppProtocolRuntime, handle: u64, data: []const u8) !usize {
        return app_protocol_send.send(self, handle, data);
    }

    pub fn sendLocked(self: *AppProtocolRuntime, handle: u64, data: []const u8) !usize {
        return app_protocol_send.sendLocked(self, handle, data);
    }

    pub fn sendResolvedLocked(self: *AppProtocolRuntime, conn_id: u64, data: []const u8) !usize {
        return app_protocol_send.sendResolvedLocked(self, conn_id, data);
    }

    pub fn sendTo(self: *AppProtocolRuntime, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8) !usize {
        return app_protocol_send.sendTo(self, handle_or_port, dst_ip, dst_port, data);
    }

    pub fn sendToBatchLocked(self: *AppProtocolRuntime, items: []SendToBatchItem) bool {
        return app_protocol_send.sendToBatchLocked(self, items);
    }

    pub fn sendToLocked(self: *AppProtocolRuntime, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8) !usize {
        return app_protocol_send.sendToLocked(self, handle_or_port, dst_ip, dst_port, data);
    }

    pub fn sendToLockedWithIdentity(self: *AppProtocolRuntime, handle_or_port: u64, dst_ip: u32, dst_port: u16, data: []const u8, retry_handle: ?*u64) !usize {
        return app_protocol_send.sendToLockedWithIdentity(self, handle_or_port, dst_ip, dst_port, data, retry_handle);
    }

    /// 在持有协议锁时调用；worker 稍后把已入队的 ARP 帧刷到其现有的
    /// 物理 TX lane。不保留任何 UDP 载荷。
    pub fn requestUdpNeighborLocked(self: *AppProtocolRuntime, engine: *zlink.Engine, dst_ip: u32) void {
        const hop = engine.udpNextHop(dst_ip) catch return;
        var ip: [4]u8 = undefined;
        std.mem.writeInt(u32, &ip, hop, .big);
        const now_ns = @import("../core/runtime_tx.zig").monotonicNowNs();
        const reservation = self.arp_probes.reserve(ip, now_ns) catch return;
        const token = switch (reservation) {
            .merged => return,
            .token => |value| value,
        };
        const queued = engine.requestArp(hop, now_ns) catch false;
        if (!queued) {
            _ = self.arp_probes.cancel(token, now_ns) catch false;
            return;
        }
        self.arp_probes.commit(token, now_ns) catch {
            _ = self.arp_probes.cancel(token, now_ns) catch false;
        };
    }

    /// 调用方必须保留 AppContext 直到本函数返回。
    /// 只有匹配本活跃分片 pending 探测的回复才会被学习。
    pub fn acceptArpReply(self: *AppProtocolRuntime, ip: u32, mac: [6]u8, local_ip: u32, local_mac: [6]u8, now_ns: u64) bool {
        // 物理 RX 不能等待应用协议锁。错过的回复会让探测保持 pending
        // 直到过期，以便后续发送重试。
        if (!self.protocol_lock.tryLock()) return false;
        defer self.protocol_lock.unlock();
        const engine = self.context.protocolEngine() orelse return false;
        if (engine.cfg.iface.ip != local_ip or !std.mem.eql(u8, &engine.cfg.iface.mac, &local_mac)) return false;
        const Publisher = struct {
            engine: *zlink.Engine,
            pub fn update(p: *@This(), addr: [4]u8, value: [6]u8, stamp: u64) !bool {
                if (p.engine.arp_cache.capacity == 0) return false;
                p.engine.arp_cache.insert(std.mem.readInt(u32, &addr, .big), value, stamp);
                return true;
            }
        };
        var publisher = Publisher{ .engine = engine };
        var addr: [4]u8 = undefined;
        std.mem.writeInt(u32, &addr, ip, .big);
        return self.arp_probes.publishReply(&publisher, addr, mac, now_ns) catch false;
    }

    /// 在 AppShard worker 上执行借出 chunk 零拷贝发送。
    /// 前置：调用方（UDS drain）已持有 app 引用；此处为在途 chunk 追加
    /// producer 引用，完成归还时由 LentTxMailbox 归还路径 release。
    pub fn sendLentLocked(self: *AppProtocolRuntime, app: *uds_app.App, handle: u64, chunk_idx: u32, generation: u32, data: []const u8) !SendLentResult {
        return app_protocol_io.sendLentLocked(self, app, handle, chunk_idx, generation, data);
    }

    pub fn sendLentResolvedLocked(self: *AppProtocolRuntime, app: *uds_app.App, conn_id: u64, chunk_idx: u32, generation: u32, data: []const u8) !SendLentResult {
        return app_protocol_io.sendLentResolvedLocked(self, app, conn_id, chunk_idx, generation, data);
    }

    /// 仅供 owner 内已校验 lend 分区和载荷切片的直消费路径使用；租约状态仍逐次核验。
    pub fn sendLentPreparedLocked(
        self: *AppProtocolRuntime,
        app: *uds_app.App,
        conn_id: u64,
        chunk_idx: u32,
        generation: u32,
        lend_queue: u32,
        physical_queue: u32,
        umem: []u8,
        data: []const u8,
    ) !SendLentResult {
        return app_protocol_io.sendLentPreparedLocked(self, app, conn_id, chunk_idx, generation, lend_queue, physical_queue, umem, data);
    }

    /// 向 AppShard 属主提交一次同步发送。生产者保留输入切片直到本函数返回，
    /// 因此现有的 SHM ABI 路径无需拷贝载荷。lane 已满是背压，
    /// 与 Engine.send 一样映射为 WouldBlock。
    pub fn submitSend(self: *AppProtocolRuntime, handle: u64, data: []const u8) !usize {
        var command = ProtocolCommand{ .kind = .send, .handle = handle, .data = data };
        try self.submitProtocolCommand(&command);
        return command.result_bytes;
    }

    /// 直接 UMEM 借出零拷贝发送。payload 已由 App 直写共享 UMEM
    /// 借出 chunk（data 指向 chunk 内 payload 区）；AppShard worker 通过
    /// Engine.sendExternal 把帧构建进同一 chunk（零拷贝），再投递 LentTxItem
    /// 给 queue-0 owner 直提。返回帧长度（>payload 长度）表示成功。
    pub fn submitSendLentWithGen(self: *AppProtocolRuntime, app: *uds_app.App, handle: u64, chunk_idx: u32, generation: u32, data: []const u8) !SendLentResult {
        var command = ProtocolCommand{ .kind = .send_lent, .handle = handle, .data = data, .chunk_idx = chunk_idx, .generation = generation, .app = app };
        try self.submitProtocolCommand(&command);
        return SendLentResult{
            .bytes = command.result_bytes,
            .transferred_ownership = command.transferred_ownership,
        };
    }

    pub fn submitSendLent(self: *AppProtocolRuntime, app: *uds_app.App, handle: u64, chunk_idx: u32, data: []const u8) !SendLentResult {
        return self.submitSendLentWithGen(app, handle, chunk_idx, 0, data);
    }

    /// 将多次发送作为一条属主命令提交。各项在持有本分片协议锁时按切片顺序
    /// 执行；瞬时背压会停止该批次，使 TX drain 能按序重试当前尾部。
    pub fn submitSendBatch(self: *AppProtocolRuntime, items: []SendBatchItem) !void {
        if (items.len == 0) return;
        var ticket = SendBatchTicket{};
        try self.beginSendBatch(items, &ticket);
        try self.finishSendBatch(&ticket);
    }

    /// 发布一条 send-batch 命令而不等待其属主 worker。
    /// 调用方必须保持 `ticket` 与 `items` 存活直到 finishSendBatch。
    pub fn beginSendBatch(self: *AppProtocolRuntime, items: []SendBatchItem, ticket: *SendBatchTicket) !void {
        ticket.command = ProtocolCommand{ .kind = .send_batch, .handle = 0, .data = &.{}, .batch = items };
        try self.enqueueProtocolCommand(&ticket.command);
    }

    /// 等待由 beginSendBatch 先前发布的 ticket。
    pub fn finishSendBatch(self: *AppProtocolRuntime, ticket: *SendBatchTicket) !void {
        try self.waitProtocolCommand(&ticket.command);
    }

    /// 发布一条 send-lent-batch 命令而不等待其属主 worker。
    /// 调用方必须保持 `ticket` 与 `items` 存活直到 finishSendLentBatch。
    pub fn beginSendLentBatch(self: *AppProtocolRuntime, app: *uds_app.App, items: []SendLentBatchItem, ticket: *SendLentBatchTicket) !void {
        ticket.command = ProtocolCommand{ .kind = .send_lent_batch, .handle = 0, .data = &.{}, .lent_batch = items, .app = app };
        try self.enqueueProtocolCommand(&ticket.command);
    }

    /// 等待由 beginSendLentBatch 先前发布的 ticket。
    pub fn finishSendLentBatch(self: *AppProtocolRuntime, ticket: *SendLentBatchTicket) !void {
        try self.waitProtocolCommand(&ticket.command);
    }

    pub fn submitAccept(self: *AppProtocolRuntime, handle: u64) !u64 {
        var command = ProtocolCommand{ .kind = .accept, .handle = handle, .data = &.{} };
        try self.submitProtocolCommand(&command);
        return command.result_handle;
    }

    pub fn submitRecv(self: *AppProtocolRuntime, handle: u64, out: []u8) !usize {
        var command = ProtocolCommand{ .kind = .recv, .handle = handle, .data = &.{}, .output = out };
        try self.submitProtocolCommand(&command);
        return command.result_bytes;
    }

    pub fn submitClose(self: *AppProtocolRuntime, handle: u64) !void {
        var command = ProtocolCommand{ .kind = .close, .handle = handle, .data = &.{} };
        try self.submitProtocolCommand(&command);
    }

    pub fn enqueueProtocolCommand(self: *AppProtocolRuntime, command: *ProtocolCommand) !void {
        return protocol_command_lane.enqueueProtocolCommand(self, command);
    }

    pub fn waitProtocolCommand(self: *AppProtocolRuntime, command: *ProtocolCommand) !void {
        return protocol_command_lane.waitProtocolCommand(self, command);
    }

    pub fn submitProtocolCommand(self: *AppProtocolRuntime, command: *ProtocolCommand) !void {
        return protocol_command_lane.submitProtocolCommand(self, command);
    }

    pub fn completeProtocolCommand(command: *ProtocolCommand) void {
        protocol_command_lane.completeProtocolCommand(command);
    }

    pub fn enableProtocolCommandLane(self: *AppProtocolRuntime) void {
        protocol_command_lane.enableProtocolCommandLane(self);
    }

    pub fn setProtocolCommandWakeFn(
        self: *AppProtocolRuntime,
        wake_fn: ?ProtocolCommandWakeFn,
        user_data: ?*anyopaque,
    ) void {
        protocol_command_lane.setProtocolCommandWakeFn(self, wake_fn, user_data);
    }

    pub fn disableProtocolCommandLane(self: *AppProtocolRuntime) void {
        protocol_command_lane.disableProtocolCommandLane(self);
    }

    pub fn drainProtocolCommands(self: *AppProtocolRuntime, budget: usize) !usize {
        return protocol_command_lane.drainProtocolCommands(self, budget);
    }

    pub fn setCloseBarrier(
        self: *AppProtocolRuntime,
        barrier_fn: ?*const fn (user_data: ?*anyopaque, shard_index: u16, conn_id: u64) bool,
        user_data: ?*anyopaque,
    ) void {
        self.close_barrier_fn = barrier_fn;
        self.close_barrier_user_data = user_data;
    }

    /// App worker 空闲路径使用的非阻塞探测，用于判断已注册的睡眠
    /// 是否仍可能存在未排空的命令边沿。
    pub fn hasPendingProtocolCommands(self: *AppProtocolRuntime) bool {
        return !self.command_lane.queue.isEmpty();
    }

    pub fn rejectPendingProtocolCommands(self: *AppProtocolRuntime) void {
        protocol_command_lane.rejectPendingProtocolCommands(self);
    }

    pub fn notifyPendingCompletions(self: *AppProtocolRuntime) void {
        protocol_command_lane.notifyPendingCompletions(self);
    }

    pub fn lockCommandGate(self: *AppProtocolRuntime) void {
        protocol_command_lane.lockCommandGate(self);
    }

    pub fn unlockCommandGate(self: *AppProtocolRuntime) void {
        protocol_command_lane.unlockCommandGate(self);
    }

    pub fn recvPacket(self: *AppProtocolRuntime, handle: u64) !*zlink.buffer.PacketBuf {
        self.lockProtocol();
        defer self.unlockProtocol();
        const conn_id = try self.decodeConn(handle);
        const session = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
        const zconn = session.zlink_conn orelse return error.BadFd;
        const packet = try self.context.protocolEngine().?.recvPacket(zconn);
        try self.context.sessions.noteRecv(conn_id, packet.data_len);
        return packet;
    }

    /// 在持有协议属主锁时拷贝一个接收包。源 PacketBuf 绝不暴露给可能运行在
    /// UDS 线程上的调用方，其释放与 Engine 池拷贝有序。
    pub fn recvCopy(self: *AppProtocolRuntime, handle: u64, out: []u8) !usize {
        self.lockProtocol();
        defer self.unlockProtocol();
        return self.recvCopyLocked(handle, out);
    }

    pub fn recvCopyLocked(self: *AppProtocolRuntime, handle: u64, out: []u8) !usize {
        const conn_id = try self.decodeConn(handle);
        const session = self.context.sessions.getConn(conn_id) orelse return error.BadFd;
        const zconn = session.zlink_conn orelse return error.BadFd;
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        const packet = engine.recvPacket(zconn) catch |err| {
            self.sampleRecvCopyFailure("engine_recv", handle, conn_id, err, null);
            return err;
        };
        defer engine.releaseRxPacket(packet);
        // 零拷贝接纳的缓冲位于物理 QueueOwner 的池中，而非本 Engine 的池：
        // 接受任何由其已安装回收回调认证的缓冲，只拒绝真正无回调的外部数据。
        if (!engine.getPool().validatePacketData(packet) and packet.free_cb == null) return error.BadFd;
        const bytes = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
        const count = @min(bytes.len, out.len);
        @memcpy(out[0..count], bytes[0..count]);
        try self.context.sessions.noteRecv(conn_id, count);
        return count;
    }

    /// 在持有协议锁时物化一个独立的 AppRuntime 池包。本方法返回后
    /// AppRuntime 才登记返回的值租约；跨过该边界时不再有源 PacketBuf 存活。
    pub fn recvPacketCopy(self: *AppProtocolRuntime, handle: u64) !*zlink.buffer.PacketBuf {
        return self.recvPacketCopyInternal(handle, false);
    }

    /// 物化一个 recv_ready 值事件。该事件可能在 close/reclaim 运行前已入队，
    /// 因此过期的能力/会话状态对该内部路径是正常的终态结果。普通 ABI 路径
    /// 保持严格：过期的调用方句柄仍返回 BadFd。
    pub fn recvPacketCopyForPendingEvent(self: *AppProtocolRuntime, handle: u64) !*zlink.buffer.PacketBuf {
        return self.recvPacketCopyInternal(handle, true);
    }

    /// 在持有协议锁时把载荷字节直接物化到调用方提供的切片（例如 SHM 缓冲），
    /// 绕过中间的 PacketBuf 分配。
    pub fn recvCopyForPendingEvent(self: *AppProtocolRuntime, handle: u64, out: []u8) !usize {
        return app_protocol_io.recvCopyForPendingEvent(self, handle, out);
    }

    pub const UdpRecvMeta = struct {
        bytes_copied: usize,
        src_ip: u32,
        dst_ip: u32,
        src_port: u16,
        dst_port: u16,
    };

    pub fn recvUdpCopyForPendingEvent(self: *AppProtocolRuntime, handle: u64, out: []u8) !UdpRecvMeta {
        self.lockProtocol();
        defer self.unlockProtocol();
        const conn_id = self.decodeConn(handle) catch |err| {
            if (isStaleRecvError(err)) return error.Closed;
            self.sampleRecvCopyFailure("decode", handle, null, err, null);
            return err;
        };
        const session = self.context.sessions.getConn(conn_id) orelse {
            return error.Closed;
        };
        if (session.state == .closed) return error.Closed;
        const zconn = session.zlink_conn orelse {
            return error.Closed;
        };
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        const packet = engine.recvPacket(zconn) catch |err| {
            if (isStaleRecvError(err)) return error.Closed;
            self.sampleRecvCopyFailure("engine_recv", handle, conn_id, err, null);
            return err;
        };
        var release_packet = true;
        defer if (release_packet) engine.releaseRxPacket(packet);
        if (packet.refcnt == 0) {
            self.sampleRecvCopyFailure("packet_released", handle, conn_id, error.Closed, packet);
            release_packet = false;
            return error.Closed;
        }
        if (!engine.getPool().validatePacketData(packet) and packet.free_cb == null) {
            const err = error.BadFd;
            self.sampleRecvCopyFailure("packet_validate", handle, conn_id, err, packet);
            return err;
        }

        var src_port: u16 = 0;
        var dst_port: u16 = session.local_port orelse 0;
        var src_ip: u32 = 0;
        var dst_ip: u32 = 0;

        if (packet.data_off >= 28) {
            const udp_hdr = packet.buf_addr + packet.data_off - 8;
            src_port = std.mem.readInt(u16, udp_hdr[0..2], .big);
            const r_dst = std.mem.readInt(u16, udp_hdr[2..4], .big);
            if (r_dst != 0) dst_port = r_dst;

            const ip_tail = packet.buf_addr + packet.data_off - 16;
            src_ip = std.mem.readInt(u32, ip_tail[0..4], .big);
            dst_ip = std.mem.readInt(u32, ip_tail[4..8], .big);
        }

        const bytes = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
        const count = @min(bytes.len, out.len);
        @memcpy(out[0..count], bytes[0..count]);
        try self.context.sessions.noteRecv(conn_id, count);
        return .{
            .bytes_copied = count,
            .src_ip = src_ip,
            .dst_ip = dst_ip,
            .src_port = src_port,
            .dst_port = dst_port,
        };
    }

    pub fn recvPacketCopyInternal(self: *AppProtocolRuntime, handle: u64, pending_event: bool) !*zlink.buffer.PacketBuf {
        self.lockProtocol();
        defer self.unlockProtocol();
        const conn_id = self.decodeConn(handle) catch |err| {
            if (pending_event and isStaleRecvError(err)) return error.Closed;
            self.sampleRecvCopyFailure("decode", handle, null, err, null);
            return err;
        };
        const session = self.context.sessions.getConn(conn_id) orelse {
            if (pending_event) return error.Closed;
            const err = error.BadFd;
            self.sampleRecvCopyFailure("session", handle, conn_id, err, null);
            return err;
        };
        // close() 与延迟 recv 物化共享本协议锁。把 closed 检查放在与
        // Engine recv/copy 相同的关键区内，使 close 无法在调用方侧探测
        // 与本操作之间使该 session 失效。
        if (session.state == .closed) return error.Closed;
        const zconn = session.zlink_conn orelse {
            if (pending_event) return error.Closed;
            const err = error.BadFd;
            self.sampleRecvCopyFailure("zlink", handle, conn_id, err, null);
            return err;
        };
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        const packet = engine.recvPacket(zconn) catch |err| {
            if (pending_event and isStaleRecvError(err)) return error.Closed;
            self.sampleRecvCopyFailure("engine_recv", handle, conn_id, err, null);
            return err;
        };
        // 并发的 close/reclaim 缺陷可能在连接投递 handoff 中留下过期指针。
        // refcnt 一旦为零，池就不再持有活跃引用；再次释放会重复其
        // freelist 条目并放大后续跨轮损坏。
        var release_packet = true;
        defer if (release_packet) engine.releaseRxPacket(packet);
        if (packet.refcnt == 0) {
            if (pending_event) {
                self.sampleRecvCopyFailure("packet_released", handle, conn_id, error.Closed, packet);
                release_packet = false;
                return error.Closed;
            }
            self.sampleRecvCopyFailure("packet_released", handle, conn_id, error.BadFd, packet);
            release_packet = false;
            return error.BadFd;
        }
        if (!engine.getPool().validatePacketData(packet) and packet.free_cb == null) {
            const err = error.BadFd;
            self.sampleRecvCopyFailure("packet_validate", handle, conn_id, err, packet);
            return err;
        }
        const copy_len = packet.data_len;
        const stable = try self.copyPacketToOwnedStorage(packet);
        try self.context.sessions.noteRecv(conn_id, copy_len);
        release_packet = false;
        engine.releaseRxPacket(packet);
        return stable;
    }

    /// AppRuntime 数据可能比协议 Engine 接收队列存活更久。将物化的包保留在
    /// 本 runtime 的分配器上，而不是复用 Engine TX/RX 池（其槽位会被协议执行
    /// 并发回收）。AppRuntime 租约注册表仍是释放权威。
    ///
    /// 该入口供已拥有源 PacketBuf、但不另外持有协议属主锁的调用方使用。
    /// 在与 drive/recv/close 相同的锁下校验并拷贝源，否则并发的 Engine 轮次
    /// 可能在校验与 memcpy 之间回收或改动源。
    pub fn clonePacketToOwnedStorage(self: *AppProtocolRuntime, packet: *const zlink.buffer.PacketBuf) !*zlink.buffer.PacketBuf {
        self.lockProtocol();
        defer self.unlockProtocol();
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        if (!engine.getPool().validatePacketData(packet) and packet.free_cb == null) return error.BadFd;
        return self.copyPacketToOwnedStorage(packet);
    }

    /// 内部拷贝原语。除非源包已从 Engine 属主分离，调用方必须持有 protocol_lock。
    pub fn copyPacketToOwnedStorage(self: *AppProtocolRuntime, packet: *const zlink.buffer.PacketBuf) !*zlink.buffer.PacketBuf {
        const headroom = @as(usize, self.context.protocolEngine().?.getPool().packet_headroom);
        return self.owned_packets.copy(self.allocator, headroom, packet);
    }

    /// 释放由 copyPacketToOwnedStorage 返回的包。将分配器操作保持在协议属主锁下，
    /// 使 App worker drive、UDS 释放与拆除不会并发改动 runtime 自有的存储。
    pub fn freeOwnedPacket(self: *AppProtocolRuntime, packet: *zlink.buffer.PacketBuf) void {
        self.lockProtocol();
        defer self.unlockProtocol();
        self.owned_packets.release(self.allocator, packet);
    }

    pub fn sampleRecvCopyFailure(
        self: *AppProtocolRuntime,
        stage: []const u8,
        handle: u64,
        conn_id: ?u64,
        err: anyerror,
        packet: ?*const zlink.buffer.PacketBuf,
    ) void {
        if (self.recv_copy_failure_sampled.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return;
        const binding = app_handle.global().resolve(handle);
        const binding_runtime: AppRuntimeHandle = if (binding) |value| value.runtime else .{ .slot = 0, .generation = 0 };
        const packet_addr: usize = if (packet) |value| @intFromPtr(value) else 0;
        const buf_addr: usize = if (packet) |value| @intFromPtr(value.buf_addr) else 0;
        const free_cb: usize = if (packet) |value| if (value.free_cb) |callback| @intFromPtr(callback) else 0 else 0;
        const free_ctx: usize = if (packet) |value| if (value.free_ctx) |ctx| @intFromPtr(ctx) else 0 else 0;
        const completion_cb: usize = if (packet) |value| if (value.completion_cb) |callback| @intFromPtr(callback) else 0 else 0;
        const pool = if (packet) |_| self.context.protocolEngine().?.getPool() else null;
        const pool_contains = if (packet) |value| pool.?.contains(value) else false;
        const pool_owns_data = if (packet) |value| pool.?.ownsPacketData(value) else false;
        const pool_valid = if (packet) |value| pool.?.validatePacketData(value) else false;
        std.log.warn("APP_RUNTIME_RECV_COPY_FAILURE|app_slot={}|app_generation={}|stage={s}|err={s}|handle=0x{x}|conn_id={}|binding_present={}|binding_slot={}|binding_generation={}|binding_local={}", .{
            self.app.slot,
            self.app.generation,
            stage,
            @errorName(err),
            handle,
            conn_id orelse 0,
            binding != null,
            binding_runtime.slot,
            binding_runtime.generation,
            if (binding) |value| value.local_id else 0,
        });
        if (packet) |value| {
            std.log.warn("APP_RUNTIME_RECV_COPY_PACKET|app_slot={}|app_generation={}|stage={s}|packet_addr=0x{x}|buf_addr=0x{x}|data_off={}|data_len={}|buf_len={}|refcnt={}|owner_core={}|free_cb=0x{x}|free_ctx=0x{x}|completion_cb=0x{x}|lease_queue={}|lease_generation={}|lease_id={}|pool_contains={}|pool_owns_data={}|pool_valid={}", .{
                self.app.slot,
                self.app.generation,
                stage,
                packet_addr,
                buf_addr,
                value.data_off,
                value.data_len,
                value.buf_len,
                value.refcnt,
                value.owner_core,
                free_cb,
                free_ctx,
                completion_cb,
                value.lease_queue,
                value.lease_generation,
                value.lease_id,
                pool_contains,
                pool_owns_data,
                pool_valid,
            });
        }
    }

    pub fn validatePacketData(self: *AppProtocolRuntime, packet: *const zlink.buffer.PacketBuf) !void {
        const engine = self.context.protocolEngine() orelse return error.RuntimeNotReady;
        if (!engine.getPool().validatePacketData(packet) and packet.free_cb == null) return error.BadFd;
    }

    pub fn recv(self: *AppProtocolRuntime, handle: u64, out: []u8) !usize {
        return app_protocol_conn_abi.recv(self, handle, out);
    }

    pub fn recvZc(self: *AppProtocolRuntime, handle: u64) !struct { data: []const u8, handle: *anyopaque } {
        return app_protocol_conn_abi.recvZc(self, handle);
    }

    pub fn releasePacket(self: *AppProtocolRuntime, packet: *zlink.buffer.PacketBuf) void {
        app_protocol_conn_abi.releasePacket(self, packet);
    }

    pub fn pollCompletion(self: *AppProtocolRuntime) ?completion.Completion {
        return app_protocol_conn_abi.pollCompletion(self);
    }

    pub fn close(self: *AppProtocolRuntime, handle: u64) !void {
        return app_protocol_conn_abi.close(self, handle);
    }

    pub fn closeLocked(self: *AppProtocolRuntime, handle: u64) !void {
        return app_protocol_conn_abi.closeLocked(self, handle);
    }

    pub fn abort(self: *AppProtocolRuntime, handle: u64) !void {
        return app_protocol_conn_abi.abort(self, handle);
    }

    pub fn abortLocked(self: *AppProtocolRuntime, handle: u64) !void {
        return app_protocol_conn_abi.abortLocked(self, handle);
    }

    pub fn beginDrain(self: *AppProtocolRuntime) void {
        if (self.state == .active) self.state = .draining;
    }

    pub fn processEvent(self: *AppProtocolRuntime, event: zlink.Event) !?completion.Completion {
        return app_protocol_io.processEvent(self, event);
    }

    pub fn invalidateConnHandleCache(self: *AppProtocolRuntime, local_id: u64) void {
        self.conn_handle_cache.invalidate(local_id);
    }

    pub fn opaqueObject(self: *AppProtocolRuntime, object_type: app_handle.ObjectType, local_id: u64) !u64 {
        if (object_type == .conn) {
            // P1-PERF 2026-09-16 (Opt16): Fibonacci 乘法散列（黄金分割比常数）。
            // 堆分配指针低 3~4 位恒为 0，朴素截断导致仅 ~512/4096 槽有效利用。
            // 64 位乘法散列彻底打散低位零，使 8,000 连接均匀分布，命中率 ~50%。
            // 移位量 52 = 64 - 12（log2(4096)），直接用字面量规避 u6 类型推断问题。
            if (self.conn_handle_cache.get(local_id)) |token| {
                // 防御已回收/换代的失效句柄：通过无锁 resolve 校验 slot.used 与 generation
                if (app_handle.global().resolve(token)) |binding| {
                    if (binding.local_id == local_id and binding.shard_index == self.shard_index and binding.runtime.same(self.app)) {
                        return token;
                    }
                }
            }
            const token = try app_handle.global().bind(self.app, object_type, self.shard_index, local_id);
            self.conn_handle_cache.put(local_id, token);
            return token;
        }
        return app_handle.global().bind(self.app, object_type, self.shard_index, local_id);
    }

    pub fn decodeObject(self: *AppProtocolRuntime, handle: u64, object_type: app_handle.ObjectType) !u64 {
        if (!app_handle.OpaqueHandleTable.isOpaque(handle)) {
            return handle;
        }
        return app_handle.global().resolveForRuntime(handle, self.app, object_type, self.shard_index) catch return error.BadFd;
    }

    pub fn decodeConn(self: *AppProtocolRuntime, handle: u64) !u64 {
        if (self.decodeObject(handle, .conn)) |id| {
            return id;
        } else |_| {
            if (handle < self.context.sessions.conns.len) {
                return handle;
            }
            return error.BadFd;
        }
    }

    pub fn lockProtocol(self: *AppProtocolRuntime) void {
        // 调用方角色在获取时一次读取（threadlocal），P0 诊断与既有锁统计共用同一角色。
        const caller = lock_metrics.currentCaller();
        // P0 诊断：记录未持有 execution owner 的协议锁路径（例如 IO/UDS/mgmt 读取），
        // 仅做 TLS 读取与采样计数，不改变锁语义。
        if (!self.context.executionHeldByCurrentThread()) {
            self.context.noteLockWithoutExecution(@returnAddress(), @intFromEnum(caller));
        }
        const sample_hold = (protocol_lock_sample_tick & PROTOCOL_LOCK_SAMPLE_MASK) == 0;
        protocol_lock_sample_tick +%= 1;
        const caller_stats = &self.lock_stats.by_caller[@intFromEnum(caller)];
        if (!self.protocol_lock.tryLock()) {
            _ = self.lock_stats.contended_acquires.fetchAdd(1, .monotonic);
            _ = caller_stats.contended_acquires.fetchAdd(1, .monotonic);
            // TTAS (Test-and-Test-and-Set) 模式：
            // 在自旋等待期间优先使用只读的 L1 cache load，消除对总线和其它核心的 CAS 独占风暴，
            // 并彻底消除在自旋循环内部频繁进入 VDSO 获取时间戳的系统开销。
            while (true) {
                while (@atomicLoad(std.atomic.Mutex, &self.protocol_lock, .monotonic) != .unlocked) {
                    std.atomic.spinLoopHint();
                }
                if (self.protocol_lock.tryLock()) break;
            }
        }
        protocol_lock_acquired_caller = caller;
        if (sample_hold) {
            _ = self.lock_stats.sampled_acquires.fetchAdd(1, .monotonic);
            _ = caller_stats.sampled_acquires.fetchAdd(1, .monotonic);
            protocol_lock_sample_runtime = self;
            protocol_lock_sample_start_ns = util.monotonicNowNs();
        }
    }

    pub fn unlockProtocol(self: *AppProtocolRuntime) void {
        // 归因用获取时的角色，而不是释放时的当前角色：入口作用域与 defer 链的
        // 书写顺序不应改变结论（同线程假设见 protocol_lock_metrics.zig 模块头）。
        const acquired_caller = protocol_lock_acquired_caller;
        protocol_lock_acquired_caller = null;
        if (protocol_lock_sample_runtime == self) {
            const held_ns = util.monotonicNowNs() -| protocol_lock_sample_start_ns;
            _ = self.lock_stats.sampled_holds.fetchAdd(1, .monotonic);
            _ = self.lock_stats.hold_ns.fetchAdd(held_ns, .monotonic);
            if (acquired_caller) |caller| {
                const caller_stats = &self.lock_stats.by_caller[@intFromEnum(caller)];
                _ = caller_stats.sampled_holds.fetchAdd(1, .monotonic);
                _ = caller_stats.hold_ns.fetchAdd(held_ns, .monotonic);
            } else {
                _ = self.lock_stats.hold_unattributed.fetchAdd(1, .monotonic);
            }
            protocol_lock_sample_runtime = null;
            protocol_lock_sample_start_ns = 0;
        } else if (acquired_caller == null) {
            // 未采样且本线程无获取记录：不配对的释放，必须可见而不是静默。
            _ = self.lock_stats.hold_unattributed.fetchAdd(1, .monotonic);
        }
        self.protocol_lock.unlock();
    }

    pub fn protocolLockDiagnostics(self: *const AppProtocolRuntime) ProtocolLockDiagnostics {
        var diag: ProtocolLockDiagnostics = .{
            .sampled_acquires = self.lock_stats.sampled_acquires.load(.monotonic),
            .contended_acquires = self.lock_stats.contended_acquires.load(.monotonic),
            .wait_ns = self.lock_stats.wait_ns.load(.monotonic),
            .sampled_holds = self.lock_stats.sampled_holds.load(.monotonic),
            .hold_ns = self.lock_stats.hold_ns.load(.monotonic),
            .hold_unattributed = self.lock_stats.hold_unattributed.load(.monotonic),
        };
        for (&diag.by_caller, &self.lock_stats.by_caller) |*dst, *src| {
            dst.* = src.snapshot();
        }
        return diag;
    }

    pub fn protocolCommandDiagnostics(self: *const AppProtocolRuntime) ProtocolCommandDiagnostics {
        return .{
            .enqueued = self.command_lane.enqueued.load(.monotonic),
            .executed = self.command_lane.executed.load(.monotonic),
            .rejected = self.command_lane.rejected.load(.monotonic),
            .send_batch_commands = self.command_lane.send_batch_commands.load(.monotonic),
            .send_batch_items = self.command_lane.send_batch_items.load(.monotonic),
        };
    }
};

test "app_protocol_runtime: close barrier defers close until copy TX pending clears" {
    const testing = std.testing;
    const cfg = config.Config{ .backend = .tap };
    const runtime = try AppProtocolRuntime.create(testing.allocator, try AppRuntimeHandle.init(0x8022, 1), 0, cfg);
    defer runtime.deinit();
    const Barrier = struct {
        var block: bool = true;
        fn check(_: ?*anyopaque, shard_index: u16, conn_id: u64) bool {
            _ = shard_index;
            _ = conn_id;
            return block;
        }
    };
    Barrier.block = true;
    runtime.setCloseBarrier(Barrier.check, null);
    runtime.enableProtocolCommandLane();
    defer runtime.disableProtocolCommandLane();

    var command = ProtocolCommand{ .kind = .close, .handle = 0x1234, .data = &.{} };
    try runtime.enqueueProtocolCommand(&command);
    try testing.expectEqual(@as(usize, 0), try runtime.drainProtocolCommands(8));
    try testing.expect(!command.done.load(.acquire));
    try testing.expect(runtime.hasPendingProtocolCommands());

    Barrier.block = false;
    try testing.expectEqual(@as(usize, 1), try runtime.drainProtocolCommands(8));
    try testing.expect(command.done.load(.acquire));
    try testing.expect(command.result_error != null);
}
