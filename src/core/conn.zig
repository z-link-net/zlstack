// ============================================================================
//! 连接对象
//! 连接对象定义
//
//! 功能说明：
//! - 表示一个 TCP 连接的内部状态
//! - 维护与 zlink.ConnHandle 的绑定关系
//! - 跟踪收发字节数和就绪状态
//! - 使用 packed struct 优化标志位存储
//
//! 字段说明：
//! - id: zlstack 内部连接 ID
//! - flow_id: 流标识符（用于 Worker 分配）
//! - worker: 所属 Worker ID
//! - state: 连接状态（init/connected/closed）
//! - zlink_conn: 绑定的 zlink 连接句柄
//! - flags: 紧凑标志位（accept_queued/rx_ready/tx_ready）
//! - rx_bytes/tx_bytes: 累计收发字节数
// ============================================================================
const std = @import("std");
const types = @import("../common/types.zig");
const zlink = @import("zlink");
const zabi = @import("zlstack_abi");
const SocketState = types.SocketState;
const pipeline = @import("../observability/pipeline_counters.zig");
const util = @import("../common/util.zig");
const route_mod = @import("../ipc/uds/delivery_route.zig");

pub const DeliveryKind = enum {
    connected,
    recv_ready,
    send_ready,
};

pub const TransportProtocol = enum {
    tcp,
    udp,
};

pub const PendingReplayKind = DeliveryKind;

pub const DeliveryState = enum(u3) {
    idle,
    pending,
    materialized,
    queued,
    staged_wakeup_pending,
};

pub const TerminalKind = enum {
    none,
    closed,
    reset,
    err,
};

const StagedKind = enum {
    connected,
    recv_ready,
    send_ready,
    terminal,
};

// 仅为较旧的进程内调用方保留。投递路径使用 DeliveryState。
pub const PendingReplay = packed struct(u8) {
    connected: bool = false,
    recv_ready: bool = false,
    send_ready: bool = false,
    _unused: u5 = 0,
};

pub const PeerInfo = struct {
    family: u16 = 0, // 0=未知, 2=AF_INET, 10=AF_INET6
    ip4: u32 = 0, // 网络序字节（与 sockaddr_in.addr 一致）
    ip6: [16]u8 = [_]u8{0} ** 16,
    port: u16 = 0, // 网络序字节（与 PeerAddr.port 一致）
    generation: u64 = 0,
};

pub fn peerInfoFromZlink(ip: u32, port: u16, generation: u64) PeerInfo {
    return peerInfoFromZlinkAddr(2, ip, [_]u8{0} ** 16, port, generation);
}

pub fn peerInfoFromZlinkAddr(family: u16, ip4: u32, ip6: [16]u8, port: u16, generation: u64) PeerInfo {
    var out = PeerInfo{ .generation = generation };
    if (family == 10) {
        out.family = 10;
        out.ip6 = ip6;
        out.port = std.mem.nativeToBig(u16, port);
    } else if (family == 2 and ip4 != 0) {
        out.family = 2;
        out.ip4 = std.mem.nativeToBig(u32, ip4);
        out.port = std.mem.nativeToBig(u16, port);
    }
    return out;
}

pub const Conn = struct {
    id: u64,
    /// 连接代际（daemon 单调递增；用于 AcceptConnResp/控制环防 ABA）
    generation: u64 = 0,
    flow_id: types.FlowId,
    worker: types.WorkerId,
    state: SocketState = .init,
    protocol: TransportProtocol = .tcp,
    physical_protocol_registration: bool = false,
    listener_id: ?u64 = null,
    local_port: ?u16 = null,
    zlink_conn: ?zlink.ConnHandle = null,

    // 标志位打包以提高缓存效率
    flags: packed struct(u8) {
        accept_queued: bool = false,
        rx_ready: bool = false,
        tx_ready: bool = false,
        _unused: u5 = 0,
    } = .{},

    connected_delivery: DeliveryState = .idle,
    recv_delivery: DeliveryState = .idle,
    send_delivery: DeliveryState = .idle,
    staged_desc: ?zabi.ipc.ShmDescriptor = null,
    staged_route: ?route_mod.DeliveryRouteSidecarV1 = null,
    staged_kind: ?StagedKind = null,
    terminal: TerminalKind = .none,
    terminal_delivery: DeliveryState = .idle,
    terminal_pending_behind_staged: bool = false,
    /// Terminal 事件被 note 的时间戳（纳秒），用于超时兜底回收。
    /// 0 表示尚未 noteTerminal 或已被 clearTerminalPending 清理。
    terminal_noted_at_ns: u64 = 0,
    /// 连接建立时间戳（纳秒），用于检测连接泄漏。
    /// 如果连接在 connected 状态停留超过阈值，cleanupClosedConns 会强制关闭。
    connected_at_ns: u64 = 0,
    /// 连接进入 closed 状态的时间戳（纳秒）。App-runtime 连接在引擎发出
    /// .closed/.reset/.err 时只 markClosed，不 noteTerminal，因此 App 侧的
    /// 回收无法依赖 terminalIsTimedOut；此字段提供等价的强制回收依据。
    closed_at_ns: u64 = 0,
    /// accept_ready 事件被 shm_forward 回放的时间戳（纳秒）。
    /// 0 表示尚未设置，用于测量 register_pending 等待时长（accept_ready→accept_conn IPC）。
    pending_accept_ts_ns: u64 = 0,

    rx_bytes: usize = 0,
    tx_bytes: usize = 0,

    /// 侵入式 stale 回收链表指针（SessionTable 槽位索引）（P1-PERF 2026-09-08）。
    /// 连接进入 closed 状态后由 SessionTable.pushStale 挂入 O(1) 双向链表，
    /// reclaimClosedConns 直接从链头遍历已关闭连接，无需每轮扫全表。
    /// 0xFFFFFFFF 表示不在链表中。此字段仅 SessionTable.reclaim 路径使用。
    stale_prev: u32 = 0xFFFFFFFF,
    stale_next: u32 = 0xFFFFFFFF,
    /// 幂等守卫：避免同一连接被多次 pushStale 重复挂链。
    stale_linked: bool = false,

    fn deliveryState(self: *Conn, kind: DeliveryKind) *DeliveryState {
        return switch (kind) {
            .connected => &self.connected_delivery,
            .recv_ready => &self.recv_delivery,
            .send_ready => &self.send_delivery,
        };
    }

    fn stagedKind(kind: DeliveryKind) StagedKind {
        return switch (kind) {
            .connected => .connected,
            .recv_ready => .recv_ready,
            .send_ready => .send_ready,
        };
    }

    pub fn noteDelivery(self: *Conn, kind: DeliveryKind) void {
        if (self.terminal != .none and kind != .recv_ready) return;
        const state = self.deliveryState(kind);
        if (state.* == .idle) state.* = .pending;
    }

    pub fn markPendingReplay(self: *Conn, kind: PendingReplayKind) void {
        self.noteDelivery(kind);
    }

    pub fn isPending(self: *const Conn, kind: DeliveryKind) bool {
        const state = switch (kind) {
            .connected => self.connected_delivery,
            .recv_ready => self.recv_delivery,
            .send_ready => self.send_delivery,
        };
        return state == .pending or state == .staged_wakeup_pending;
    }

    pub fn isWakePending(self: *const Conn, kind: DeliveryKind) bool {
        const state = switch (kind) {
            .connected => self.connected_delivery,
            .recv_ready => self.recv_delivery,
            .send_ready => self.send_delivery,
        };
        return state == .staged_wakeup_pending;
    }

    pub fn markDescriptorStaged(self: *Conn, kind: DeliveryKind, desc: zabi.ipc.ShmDescriptor) void {
        self.markDescriptorStagedWithRoute(kind, desc, null);
    }

    pub fn markDescriptorStagedWithRoute(
        self: *Conn,
        kind: DeliveryKind,
        desc: zabi.ipc.ShmDescriptor,
        route: ?route_mod.DeliveryRouteSidecarV1,
    ) void {
        std.debug.assert(self.terminal == .none);
        std.debug.assert(self.staged_desc == null);
        const state = self.deliveryState(kind);
        std.debug.assert(state.* == .pending or state.* == .materialized);
        state.* = .staged_wakeup_pending;
        self.staged_desc = desc;
        self.staged_route = route;
        self.staged_kind = stagedKind(kind);
    }

    /// 所属分片已物化描述符并交给
    /// 守护进程侧 App 投递队列。App 尚不可见。
    pub fn markDescriptorQueued(self: *Conn, kind: DeliveryKind, desc: zabi.ipc.ShmDescriptor) void {
        self.markDescriptorQueuedWithRoute(kind, desc, null);
    }

    pub fn markDescriptorQueuedWithRoute(
        self: *Conn,
        kind: DeliveryKind,
        desc: zabi.ipc.ShmDescriptor,
        route: ?route_mod.DeliveryRouteSidecarV1,
    ) void {
        std.debug.assert(self.terminal == .none);
        const state = self.deliveryState(kind);
        std.debug.assert(state.* == .pending or state.* == .materialized);
        state.* = .queued;
        if (self.staged_desc == null) {
            self.staged_desc = desc;
            self.staged_route = route;
            self.staged_kind = stagedKind(kind);
        }
    }

    pub fn markTerminalDescriptorQueued(self: *Conn, desc: zabi.ipc.ShmDescriptor) void {
        self.markTerminalDescriptorQueuedWithRoute(desc, null);
    }

    pub fn markTerminalDescriptorQueuedWithRoute(
        self: *Conn,
        desc: zabi.ipc.ShmDescriptor,
        route: ?route_mod.DeliveryRouteSidecarV1,
    ) void {
        std.debug.assert(self.terminal != .none);
        std.debug.assert(self.terminal_delivery == .pending or self.terminal_delivery == .materialized);
        self.terminal_delivery = .queued;
        if (self.staged_desc == null) {
            self.staged_desc = desc;
            self.staged_route = route;
            self.staged_kind = .terminal;
        }
        self.terminal_pending_behind_staged = false;
    }

    /// App 投递消费者已将排队描述符提交到 SHM。
    pub fn markQueuedDescriptorPublished(self: *Conn) void {
        switch (self.staged_kind orelse {
            std.log.err("conn.markQueuedDescriptorPublished: staged_kind is null (conn_id={})", .{self.id});
            return;
        }) {
            .connected => self.connected_delivery = .staged_wakeup_pending,
            .recv_ready => self.recv_delivery = .staged_wakeup_pending,
            .send_ready => self.send_delivery = .staged_wakeup_pending,
            .terminal => self.terminal_delivery = .staged_wakeup_pending,
        }
    }

    /// 所属分片已将协议数据消费到 App 拥有的缓冲区，
    /// 但 App MPSC 队列已满。在后续入队成功前，
    /// 该描述符仍归分片所有。
    pub fn markDescriptorMaterialized(self: *Conn, kind: DeliveryKind, desc: zabi.ipc.ShmDescriptor) void {
        self.markDescriptorMaterializedWithRoute(kind, desc, null);
    }

    pub fn markDescriptorMaterializedWithRoute(
        self: *Conn,
        kind: DeliveryKind,
        desc: zabi.ipc.ShmDescriptor,
        route: ?route_mod.DeliveryRouteSidecarV1,
    ) void {
        std.debug.assert(self.staged_desc == null);
        const state = self.deliveryState(kind);
        std.debug.assert(state.* == .pending);
        state.* = .materialized;
        self.staged_desc = desc;
        self.staged_route = route;
        self.staged_kind = stagedKind(kind);
    }

    pub fn markTerminalDescriptorMaterialized(self: *Conn, desc: zabi.ipc.ShmDescriptor) void {
        self.markTerminalDescriptorMaterializedWithRoute(desc, null);
    }

    pub fn markTerminalDescriptorMaterializedWithRoute(
        self: *Conn,
        desc: zabi.ipc.ShmDescriptor,
        route: ?route_mod.DeliveryRouteSidecarV1,
    ) void {
        std.debug.assert(self.staged_desc == null);
        std.debug.assert(self.terminal_delivery == .pending);
        self.terminal_delivery = .materialized;
        self.staged_desc = desc;
        self.staged_route = route;
        self.staged_kind = .terminal;
    }

    pub fn hasMaterializedDescriptor(self: *const Conn) bool {
        return switch (self.staged_kind orelse return false) {
            .connected => self.connected_delivery == .materialized,
            .recv_ready => self.recv_delivery == .materialized,
            .send_ready => self.send_delivery == .materialized,
            .terminal => self.terminal_delivery == .materialized,
        };
    }

    /// App 投递消费者已提交并成功通知
    /// App，因此排队描述符无需再在分片本地跟踪。
    pub fn markQueuedWakeDelivered(self: *Conn) void {
        switch (self.staged_kind orelse {
            std.log.err("conn.markQueuedWakeDelivered: staged_kind is null (conn_id={})", .{self.id});
            return;
        }) {
            .connected => self.connected_delivery = .idle,
            .recv_ready => self.recv_delivery = .idle,
            .send_ready => self.send_delivery = .idle,
            .terminal => self.terminal_delivery = .idle,
        }
        self.staged_desc = null;
        self.staged_route = null;
        self.staged_kind = null;
        if (self.terminalIsPending()) self.terminal_pending_behind_staged = false;
    }

    pub fn markTerminalDescriptorStaged(self: *Conn, desc: zabi.ipc.ShmDescriptor) void {
        self.markTerminalDescriptorStagedWithRoute(desc, null);
    }

    pub fn markTerminalDescriptorStagedWithRoute(
        self: *Conn,
        desc: zabi.ipc.ShmDescriptor,
        route: ?route_mod.DeliveryRouteSidecarV1,
    ) void {
        std.debug.assert(self.terminal != .none);
        std.debug.assert(self.staged_desc == null);
        std.debug.assert(self.terminal_delivery == .pending);
        self.terminal_delivery = .staged_wakeup_pending;
        self.staged_desc = desc;
        self.staged_route = route;
        self.staged_kind = .terminal;
        self.terminal_pending_behind_staged = false;
    }

    /// 清除一个非终止的暂存描述符，为终止投递腾出空间。
    /// 当连接在存在挂起非终止暂存描述符时关闭：
    /// 该非终止投递已过期（连接已关闭）且必须丢弃，
    /// 以便终止事件（关闭通知）能够被物化和投递。
    pub fn clearNonTerminalStaged(self: *Conn) void {
        if (self.staged_kind) |kind| {
            switch (kind) {
                .terminal => return, // 不清除终止暂存描述符
                .connected => self.connected_delivery = .idle,
                .recv_ready => self.recv_delivery = .idle,
                .send_ready => self.send_delivery = .idle,
            }
        }
        self.staged_desc = null;
        self.staged_route = null;
        self.staged_kind = null;
        if (self.terminalIsPending()) self.terminal_pending_behind_staged = false;
    }

    pub fn markWakeDelivered(self: *Conn, kind: DeliveryKind) void {
        std.debug.assert(self.staged_kind == stagedKind(kind));
        const state = self.deliveryState(kind);
        std.debug.assert(state.* == .staged_wakeup_pending);
        state.* = .idle;
        self.staged_desc = null;
        self.staged_route = null;
        self.staged_kind = null;
        if (self.terminalIsPending()) self.terminal_pending_behind_staged = false;
    }

    pub fn markTerminalWakeDelivered(self: *Conn) void {
        std.debug.assert(self.staged_kind == .terminal);
        std.debug.assert(self.terminal_delivery == .staged_wakeup_pending);
        self.terminal_delivery = .idle;
        self.staged_desc = null;
        self.staged_route = null;
        self.staged_kind = null;
    }

    pub fn noteTerminal(self: *Conn, kind: TerminalKind) void {
        if (kind == .none or self.terminal != .none) return;

        self.terminal = kind;
        self.terminal_delivery = .pending;
        self.terminal_noted_at_ns = util.monotonicNowNs();
        if (self.staged_kind != .connected) self.connected_delivery = .idle;
        if (kind != .closed and self.staged_kind != .recv_ready) self.recv_delivery = .idle;
        if (self.staged_kind != .send_ready) self.send_delivery = .idle;
        self.terminal_pending_behind_staged = self.staged_desc != null or (kind == .closed and self.recv_delivery == .pending);
    }

    /// App 停止时清理 terminal pending 状态，允许 cleanupClosedConns 回收 slot。
    /// 不影响已 materialized/queued 的 terminal（那些由 delivery_queue 持有）。
    pub fn clearTerminalPending(self: *Conn) void {
        if (self.terminal_delivery == .pending or self.terminal_delivery == .staged_wakeup_pending) {
            self.terminal = .none;
            self.terminal_delivery = .idle;
            self.terminal_noted_at_ns = 0;
        }
    }

    /// Terminal 事件是否已超时（用于兜底回收泄漏的连接 slot）。
    pub fn terminalIsTimedOut(self: *const Conn, now_ns: u64, timeout_ns: u64) bool {
        return self.terminal != .none and
            self.terminal_noted_at_ns != 0 and
            (now_ns -% self.terminal_noted_at_ns) >= timeout_ns;
    }

    pub fn hasStagedDescriptor(self: *const Conn) bool {
        return self.staged_desc != null;
    }

    pub fn stagedDeliveryKind(self: *const Conn) ?DeliveryKind {
        return switch (self.staged_kind orelse return null) {
            .connected => .connected,
            .recv_ready => .recv_ready,
            .send_ready => .send_ready,
            .terminal => null,
        };
    }

    pub fn stagedDeliveryRoute(self: *const Conn) ?route_mod.DeliveryRouteSidecarV1 {
        return self.staged_route;
    }

    pub fn terminalIsPending(self: *const Conn) bool {
        return self.terminal != .none and self.terminal_delivery != .idle;
    }

    pub fn nextPendingDelivery(self: *const Conn) ?DeliveryKind {
        if (self.staged_desc != null) return null;
        if (self.connected_delivery == .pending) return .connected;
        if (self.recv_delivery == .pending) return .recv_ready;
        if (self.send_delivery == .pending and self.terminal == .none) return .send_ready;
        return null;
    }

    pub fn isRetryable(self: *const Conn) bool {
        // FIX: 已关闭连接在有 pending terminal 或 pending recv 时都需要重试。
        if (self.state == .closed) {
            return self.terminalIsPending() or self.recv_delivery == .pending;
        }
        if (self.terminalIsPending()) return true;
        if (self.staged_desc != null) {
            return self.hasMaterializedDescriptor();
        }
        return self.nextPendingDelivery() != null;
    }

    pub fn hasPendingReplay(self: *const Conn) bool {
        return self.staged_desc != null or self.terminalIsPending() or self.nextPendingDelivery() != null;
    }

    // 遗留的检查/清除辅助函数。新的 IPC 转发从不调用此 API。
    pub fn takePendingReplay(self: *Conn) PendingReplay {
        const pending = PendingReplay{
            .connected = self.connected_delivery == .pending,
            .recv_ready = self.recv_delivery == .pending,
            .send_ready = self.send_delivery == .pending,
        };
        self.connected_delivery = .idle;
        self.recv_delivery = .idle;
        self.send_delivery = .idle;
        return pending;
    }

    pub fn clearPendingReplay(self: *Conn) void {
        self.connected_delivery = .idle;
        self.recv_delivery = .idle;
        self.send_delivery = .idle;
        self.staged_desc = null;
        self.staged_route = null;
        self.staged_kind = null;
        self.terminal = .none;
        self.terminal_delivery = .idle;
        self.terminal_pending_behind_staged = false;
    }

    /// 清除指定 kind 的 delivery 状态为 idle（P4-opt）。
    /// 用于 makeRecvItem 返回 .no_data 时清除 recv_delivery，
    /// 防止 recv_ready 事件数据已被消费后的重复无效重试（no_pending 风暴）。
    /// 安全性：engine.advance() 在新数据到达时会生成新的 recv_ready 事件，
    /// 通过 noteDelivery 重新设置 recv_delivery = .pending。
    pub fn clearDelivery(self: *Conn, kind: DeliveryKind) void {
        const state = self.deliveryState(kind);
        state.* = .idle;
    }

    // 标记连接为已连接状态，同时设置发送就绪标志
    pub fn markConnected(self: *Conn) void {
        self.state = .connected;
        self.flags.tx_ready = true;
        self.connected_at_ns = util.monotonicNowNs();
        pipeline.incConnEstablished();
    }

    // 标记连接为关闭状态，清除收发就绪标志
    // 幂等守卫：同一连接可能经由 app_runtime_worker 事件（.closed/.reset/.err）
    // 和 ABI close() 两条路径调用 markClosed，仅首次转换时递增计数器
    pub fn markClosed(self: *Conn) void {
        if (self.state == .closed) return;
        self.state = .closed;
        self.flags.rx_ready = false;
        self.flags.tx_ready = false;
        if (self.closed_at_ns == 0) self.closed_at_ns = util.monotonicNowNs();
        pipeline.incConnClose();
    }

    // 记录接收字节数并设置接收就绪标志
    pub fn noteRx(self: *Conn, n: usize) void {
        self.rx_bytes += n;
        if (n > 0) {
            self.flags.rx_ready = true;
        }
    }

    // 记录发送字节数并设置发送就绪标志
    pub fn noteTx(self: *Conn, n: usize) void {
        self.tx_bytes += n;
        if (n > 0) {
            self.flags.tx_ready = true;
        }
    }
};

test "conn: peerInfoFromZlink converts IPv4/port to network-order bytes" {
    const testing = std.testing;
    const info = peerInfoFromZlink(0xC0A80164, 8080, 42);
    try testing.expectEqual(@as(u16, 2), info.family);
    try testing.expectEqual(std.mem.nativeToBig(u32, 0xC0A80164), info.ip4);
    try testing.expectEqual(std.mem.nativeToBig(u16, 8080), info.port);
    try testing.expectEqual(@as(u64, 42), info.generation);

    const unknown = peerInfoFromZlink(0, 0, 5);
    try testing.expectEqual(@as(u16, 0), unknown.family);
    try testing.expectEqual(@as(u32, 0), unknown.ip4);
    try testing.expectEqual(@as(u64, 5), unknown.generation);

    const ip6 = [_]u8{ 0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    const v6 = peerInfoFromZlinkAddr(10, 0, ip6, 443, 8);
    try testing.expectEqual(@as(u16, 10), v6.family);
    try testing.expectEqualSlices(u8, &ip6, &v6.ip6);
    try testing.expectEqual(std.mem.nativeToBig(u16, 443), v6.port);
    try testing.expectEqual(@as(u64, 8), v6.generation);
}
