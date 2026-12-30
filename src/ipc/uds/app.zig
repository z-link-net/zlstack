//! UDS App 运行时状态：App 结构、连接表、TX 重试 FIFO 与交付队列。
const std = @import("std");
const zabi = @import("zlstack_abi");
const shm_pool = @import("zlstack_abi").shm_pool;
const mpsc = @import("../../runtime/core/mpsc_queue.zig");
const pipeline = @import("../../observability/pipeline_counters.zig");
const object_identity = @import("../../runtime/core/object_identity.zig");
const route_mod = @import("delivery_route.zig");
const swallowed = @import("../../common/swallowed.zig");
const util = @import("../../common/util.zig");

pub const DeliveryKind = enum {
    connected,
    recv_ready,
    send_ready,
    terminal,
};

/// 由拥有它的网络 shard 产生，仅由 UDS 线程消费。
/// 其描述符已物化；消费者从不访问
/// shard 本地的 Conn 或 Engine 状态。
pub const DeliveryItem = struct {
    shard_idx: u16,
    conn_id: u64,
    kind: DeliveryKind,
    desc: zabi.ipc.ShmDescriptor,
    rx_efd: i32,
    /// 显式路由域与代际感知身份。这是内部
    /// daemon 元数据，绝不进入冻结的 v1 IPC/SHM 布局。
    route: route_mod.DeliveryRouteSidecarV1,
    /// AppRuntime 完成事件已通过消费
    /// AppRuntime Engine 数据包确认。旧式 QueueLocal 交付仍需要
    /// 物理 shard ACK 路径。
    ack_required: bool = true,
    /// 入队时间戳 (ns)，用于检测交付队列中的（P0-DELIVERY-AGE 2026-08-02）
    /// 排队年龄，定位 RX→App 交付路径的秒级延迟。
    enqueue_ns: u64 = 0,

    pub fn init(
        route: route_mod.DeliveryRouteSidecarV1,
        conn_id: u64,
        kind: DeliveryKind,
        desc: zabi.ipc.ShmDescriptor,
        rx_efd: i32,
        ack_required: bool,
        enqueue_ns: u64,
        max_shards: usize,
    ) !DeliveryItem {
        try route.validate(max_shards);
        return .{
            .shard_idx = route.projectedShard(),
            .conn_id = conn_id,
            .kind = kind,
            .desc = desc,
            .rx_efd = rx_efd,
            .route = route,
            .ack_required = ack_required,
            .enqueue_ns = enqueue_ns,
        };
    }

    pub fn validate(self: DeliveryItem, max_shards: usize) !void {
        try self.route.validate(max_shards);
        if (self.shard_idx != self.route.projectedShard()) return error.RouteProjectionMismatch;
        if (self.desc.conn_id != self.conn_id) return error.ConnectionIdentityMismatch;
    }
};

pub const DELIVERY_QUEUE_CAPACITY = 65536;
pub const DELIVERY_RETRY_CAPACITY = 65536;
// P0-FIX 2026-08-31: 从 32 扩至 256，与 shm_forward.TX_DISPATCH_BUDGET 对齐。
// 原先 32 项在 5000 并发时被单轮 256 描述符中的 WouldBlock 一次性打满，
// flushAppTxBatch 对满 FIFO 执行 std.debug.assert(false) → daemon panic。
pub const TX_RETRY_CAPACITY = 256;
pub const UDP_ARP_RETRY_CAPACITY = 64;
pub const UdpArpRetry = struct {
    desc: zabi.ipc.ShmDescriptor,
    handle: u64,
    next_ns: u64,
    deadline_ns: u64,
};

pub const Mutex = struct {
    m: std.atomic.Mutex = .unlocked,
    pub fn lock(self: *Mutex) void {
        var spins: usize = 0;
        while (!self.m.tryLock()) {
            spins += 1;
            if (spins < 64) {
                std.atomic.spinLoopHint();
            } else if (spins < 512) {
                std.atomic.spinLoopHint();
            } else {
                // B15: 高竞争长尾时真正让出 CPU，避免活锁持续空耗
                std.Thread.yield() catch {
                    swallowed.note(.thread_yield);
                };
                spins = 0;
            }
        }
    }
    pub fn unlock(self: *Mutex) void {
        self.m.unlock();
    }
};

pub const PRODUCER_STOP_BIT: u32 = 0x8000_0000;
pub const PRODUCER_REF_MASK: u32 = 0x7fff_ffff;

pub const App = struct {
    pub const ListenerNotifyState = struct {
        accept_pending: bool = false,
        sending: bool = false,
    };

    /// 计算 app 的 TX drain shard：静态亲和，app_id % io_worker_count。
    /// shard 0 还承载兼容/控制面的额外工作；从 app_id 开始轮转，避免
    /// 第一个 AppRuntime 永久占用 shard 0，并让多 App 的独占 drain 从
    /// 非零 shard 开始分布。io_worker_count 必须是 IO worker 数
    /// （processing worker 不调用 forwardShmTraffic，不能作为 drain shard）。
    /// io_worker_count < 1 时回退到 0。
    pub fn computeDrainShard(app_id: u32, io_worker_count: usize) u16 {
        if (app_id == 0 or io_worker_count < 1) return 0;
        return @intCast(@as(u64, app_id) % @as(u64, io_worker_count));
    }

    app_id: u32,
    /// 权威 AppRuntime 身份。`app_shard_id` 仍是旧式
    /// worker 亲和投影，不得用于校验运行时
    /// 所有权或解码 AppRuntime 对象句柄。
    app_runtime_handle: ?object_identity.AppRuntimeHandle = null,
    app_context: ?*@import("../../runtime/app/app_context.zig").AppContext = null,
    /// 在早期断连清理期间 AppContext 从 AppStackManager 发布中
    /// 移除时设置；App.deinit 随后负责直接拆除。
    app_context_detached: bool = false,
    app_shard_id: u16 = 0,
    /// 该 app 的 UDS 交付由哪个 UDS worker 线程处理。
    /// 必须与 client_worker_id 相同：同一 worker 独占 AppRuntime 的
    /// completion/data/delivery 和 socket 路径，避免多个 worker 竞争消费。
    uds_worker_id: u16 = 0,
    /// 该 app 的 UDS socket fd 由哪个 UDS worker 线程管理。
    /// 按 shared client-fd projection 分配，Worker 0 接受新连接后转发到
    /// 对应 worker，实现 IPC 消息处理（accept_conn/close_conn 等）的跨
    /// worker 并行化，避免 fd 固定步长导致多个 App 落到同一 worker。
    client_worker_id: u16 = 0,
    /// 该 app 的 SHM TX ring 由哪个 shard 独占 drain。
    /// register_app 时按 app_id 静态分配（app_id - 1) % shard_count），
    /// 替代旧的"所有 app 都由 shard 0 独占 drain"架构单点；
    /// 多 app 时 TX drain 负载按 shard 分布，单 app 时保持 shard 0 语义。
    drain_shard: u16 = 0,
    /// 注册时协商的 App worker 数（用于 per-worker sleeping 位图映射）。
    worker_count: u32 = 1,
    /// 交接协议使用的旧式客户端提供 PID。
    pid: i32,
    /// 注册时内核报告的 PID。这标识 socket 对端，
    /// 而不是之后可能继承共享映射的每个进程。
    peer_pid: ?i32 = null,
    pidfd: i32 = -1,
    starttime: u64 = 0,
    /// 仅在清理将 App 隔离后使用的中断式溢出链。
    quarantine_next: ?*App = null,
    quarantine_reason: []const u8 = "",
    quarantine_time_ns: u64 = 0,
    quarantine_bytes: usize = 0,
    socket_fd: i32,
    /// App 级共享通知通道（替代逐连接 eventfd）。
    rx_efd: i32 = -1,
    tx_efd: i32 = -1,
    /// Stage3-①: per-worker RX 唤醒 eventfd（daemon 创建，register_app 响应
    /// SCM_RIGHTS 下发）。RX 数据面唤醒按 (shard%shard_count)%worker_count
    /// 直达归属 worker，消除共享 rx_efd 在 app 全部 worker epoll 上的惊群。
    /// count==0 = 未协商，全部回退 rx_efd。
    worker_rx_efds: [zabi.ipc.MAX_WORKER_RX_EFDS]i32 = [_]i32{-1} ** zabi.ipc.MAX_WORKER_RX_EFDS,
    worker_rx_efd_count: u32 = 0,
    has_shm_pool: bool = false,
    /// 注册协商：客户端请求 ABI>=3 且 daemon 支持 peer passthrough v2。
    peer_passthrough_v2: bool = false,
    /// 注册响应已为该 App 协商独立数据面 region。
    shard_direct_negotiated: bool = false,
    shm_pool: shm_pool.ShmPool,
    conns: std.ArrayList(u64),
    conn_indices: std.AutoHashMapUnmanaged(u64, usize) = .{},
    runtime_conn_rx_eventfds: std.AutoHashMap(u64, i32),
    runtime_conn_tx_eventfds: std.AutoHashMap(u64, i32),
    runtime_conns_count: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    /// 非共享（私有 per-conn rx_efd）连接数；为 0 且 app.rx_efd 有效时
    /// runtimeRxEventFd 可无锁直接返回 app.rx_efd。
    private_rx_conns_count: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    /// per-app 锁保护 conns 并发访问（P1-PERF 2026-08-03）。
    /// accept_conn 和 close_conn handler 不再需要 global_apps_lock 来修改 conns，
    /// 消除 accept/close 之间的锁竞争。
    conns_lock: Mutex = .{},
    write_mutex: Mutex = .{},
    /// 旧 TX 环与异步完成由 IO drain 和 UDS force drain 互斥消费。
    tx_drain_lock: std.atomic.Mutex = .unlocked,
    listener_mutex: Mutex = .{},
    /// 串行化 App UMEM 借出栈的一次性初始化。
    lend_geometry_mutex: Mutex = .{},
    lend_geometry_published: bool = false,
    rx_drain_mutex: Mutex = .{},
    listeners: std.AutoHashMap(u64, ListenerNotifyState),
    listener_retry_cursor: usize = 0,
    delivery_queue: mpsc.MpscQueue(DeliveryItem),
    delivery_pending: ?DeliveryItem = null,
    /// 从 delivery_queue 弹出但尚未提交到 App RX
    /// ring 的条目。有界且由 UDS 交付消费者拥有。
    delivery_retry: [DELIVERY_RETRY_CAPACITY]DeliveryItem = undefined,
    delivery_retry_count: usize = 0,
    delivery_wake_pending: ?DeliveryItem = null,
    delivery_ack_pending: ?DeliveryItem = null,
    /// 由 App 所在的 UDS worker 持有，连接代际在执行 close 时重新校验。
    deferred_uds_closes: [4 * zabi.ipc.CLOSE_BATCH_MAX]u64 = undefined,
    deferred_uds_close_count: usize = 0,
    deferred_uds_read_paused: bool = false,
    /// daemon 拥有的 FIFO，用于离开共享 TX ring 后
    /// 遭遇瞬时背压的 AppRuntime TX 描述符。
    ///
    /// D-1 修复（混沌矩阵取证）：原注释假定"drain owner 是唯一生产者/消费者"，
    /// 但实测 drainTxTrafficForApp 会从**两个执行上下文**抵达同一个 App——
    /// IO worker（shm_forward.drainRetainedApps→flushShard）与 UDS server
    /// （close_conn.processConnClose→drainTxTrafficForApp）。非原子的
    /// `tx_retry_count -= 1` 在守卫与减法之间被并发夹入即整数下溢 panic
    /// （app.zig:457，两条栈各命中）。故对 FIFO 的四个改写访问器加 per-App
    /// `tx_retry_lock` 串行化；head/tail/count/数组的读改在锁内成对完成，
    /// dequeue 取到的每项唯一、计数不可能下溢。计数读取也必须持锁，
    /// 避免与并发写入形成数据竞争。锁为非重入且访问器互不调用。
    tx_retry: [TX_RETRY_CAPACITY]zabi.ipc.ShmDescriptor = undefined,
    tx_retry_lock: Mutex = .{},
    tx_retry_head: usize = 0,
    tx_retry_tail: usize = 0,
    tx_retry_count: usize = 0,
    /// FIFO 0→非空时的单调时间戳；0 表示当前无重试在途（P0 最老在途年龄观测）。
    tx_retry_first_ns: std.atomic.Value(u64) = .init(0),
    udp_arp_retry: [UDP_ARP_RETRY_CAPACITY]?UdpArpRetry = [_]?UdpArpRetry{null} ** UDP_ARP_RETRY_CAPACITY,
    udp_arp_retry_lock: Mutex = .{},
    /// retry FIFO 耗尽导致 daemon panic 的计数（P0-FIX 2026-08-31）。
    /// enqueueTxRetry 返回 false 时调用方须释放 buffer 并递增此计数，
    /// 不再 std.debug.assert(false) 崩溃（洪水下丢帧优先于 daemon 崩溃）。
    tx_retry_exhausted: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 未经认证队列的借出重试描述符不进入任何
    /// freelist。其 chunk 索引不是 SHM buffer 索引。
    tx_retry_lent_unreclaimed: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// Stuck-retry 探测（回归修复 2026-10-18）：drainTxTrafficForApp 连续
    /// "hasTxRetry 且零净进展"的轮数；关闭路径与 IO worker 可并发访问。
    /// 超阈值时 drainTxRetryBuffers 强制
    /// 清空，防止单条持久失败 retry 在 FIFO 中 neither 成功 nor 耗尽而
    /// busy-loop（exhaustion 仅在 FIFO 满 256 时触发，单条 stuck 永不触发）。
    tx_retry_stall_rounds: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    producer_refs: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    stopping: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    pool_closed: bool = false,
    /// Stage1 LENT 异步完成通道状态(仅 AF_XDP + lent_async_tx 且注册期分配
    /// 成功时非 null;分配失败保持 null 并自动退化同步路径)。
    lent_async: ?*@import("../../runtime/app/lent_async_lane.zig").LentAsyncState = null,
    /// D1.5 Shard-Direct 独立 region（shard_direct_attach 分配；-1/null 表示未 attach）。
    shard_direct_fd: i32 = -1,
    shard_direct_mapping: ?[]align(4096) u8 = null,
    shard_direct_layout: ?zabi.shard_direct_shm.Layout = null,
    /// 已由注册事务发布到全局 shard-direct 路由表。
    shard_direct_route_registered: bool = false,
    shard_direct_route_epoch: u64 = 0,

    pub fn appGeneration(self: *const App) u16 {
        if (self.app_runtime_handle) |h| return @truncate(h.generation);
        return 0;
    }

    /// 发布 listener 通知投影。分配失败是
    /// bind 事务语义的一部分；调用方必须回滚 listener，
    /// 而不是只静默发布协议侧对象。
    pub fn addListener(self: *App, listener_id: u64) !void {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        try self.listeners.put(listener_id, .{});
    }

    pub fn hasListener(self: *App, listener_id: u64) bool {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        return self.listeners.contains(listener_id);
    }

    pub fn listenerCount(self: *App) usize {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        return self.listeners.count();
    }

    pub fn addConn(self: *App, conn_id: u64) void {
        self.conns_lock.lock();
        defer self.conns_lock.unlock();
        self.addConnLocked(conn_id);
    }

    pub fn addConnLocked(self: *App, conn_id: u64) void {
        if (self.conn_indices.contains(conn_id)) return;
        const idx = self.conns.items.len;
        self.conns.append(std.heap.c_allocator, conn_id) catch return;
        self.conn_indices.put(std.heap.c_allocator, conn_id, idx) catch {
            swallowed.note(.ipc_best_effort);
        };
    }

    pub fn removeConn(self: *App, conn_id: u64) bool {
        self.conns_lock.lock();
        defer self.conns_lock.unlock();
        return self.removeConnLocked(conn_id);
    }

    pub fn removeConnLocked(self: *App, conn_id: u64) bool {
        if (self.conn_indices.fetchRemove(conn_id)) |entry| {
            const idx = entry.value;
            if (idx < self.conns.items.len) {
                const last_idx = self.conns.items.len - 1;
                _ = self.conns.swapRemove(idx);
                if (idx < last_idx and idx < self.conns.items.len) {
                    const moved_conn = self.conns.items[idx];
                    self.conn_indices.put(std.heap.c_allocator, moved_conn, idx) catch {
                        swallowed.note(.ipc_best_effort);
                    };
                }
                return true;
            }
        }
        return false;
    }

    pub fn addRuntimeConn(self: *App, conn_id: u64, rx_efd: i32, tx_efd: i32) void {
        self.conns_lock.lock();
        defer self.conns_lock.unlock();
        const private_rx = self.rx_efd < 0 or rx_efd != self.rx_efd;
        if (private_rx) _ = self.private_rx_conns_count.fetchAdd(1, .release);
        self.runtime_conn_rx_eventfds.put(conn_id, rx_efd) catch {
            if (private_rx) _ = self.private_rx_conns_count.fetchSub(1, .release);
            swallowed.note(.ipc_best_effort);
        };
        self.runtime_conn_tx_eventfds.put(conn_id, tx_efd) catch {
            swallowed.note(.ipc_best_effort);
        };
        self.addConnLocked(conn_id);
        _ = self.runtime_conns_count.fetchAdd(1, .release);
    }

    pub fn removeRuntimeConn(self: *App, conn_id: u64) struct { rx: i32, tx: i32 } {
        self.conns_lock.lock();
        defer self.conns_lock.unlock();
        const rx = self.runtime_conn_rx_eventfds.fetchRemove(conn_id);
        const tx = self.runtime_conn_tx_eventfds.fetchRemove(conn_id);
        if (rx) |entry| {
            if (self.rx_efd < 0 or entry.value != self.rx_efd) {
                _ = self.private_rx_conns_count.fetchSub(1, .release);
            }
        }
        if (rx != null or tx != null) {
            _ = self.runtime_conns_count.fetchSub(1, .release);
        }
        _ = self.removeConnLocked(conn_id);
        return .{
            .rx = if (rx) |entry| entry.value else -1,
            .tx = if (tx) |entry| entry.value else -1,
        };
    }

    /// Stage3-①: sub-ring → app worker 的唤醒归属映射（纯函数，供
    /// rxEfdForShard 与 appIsAwakeForShard 共用，保证两侧公式永不漂移）。
    pub inline fn workerRxTargetIndex(shard_count: usize, worker_count: usize, shard_idx: usize) usize {
        return @mod(@mod(shard_idx, shard_count), worker_count);
    }

    /// Stage3-①: 目标 app worker 的 RX 唤醒 fd；未协商/越界时回退共享 rx_efd。
    pub fn rxEfdForShard(self: *App, shard_idx: usize) i32 {
        const n: usize = @intCast(self.worker_rx_efd_count);
        if (n == 0 or !self.has_shm_pool) return self.rx_efd;
        const shard_count: usize = self.shm_pool.header.shard_count;
        if (shard_count == 0 or n > self.worker_rx_efds.len) return self.rx_efd;
        const efd = self.worker_rx_efds[workerRxTargetIndex(shard_count, n, shard_idx)];
        return if (efd >= 0) efd else self.rx_efd;
    }

    pub fn runtimeRxEventFd(self: *App, conn_id: u64) ?i32 {
        if (self.runtime_conns_count.load(.acquire) == 0) return null;
        // 共享 eventfd 是生产默认路径：所有连接都使用 app.rx_efd 时无需
        // 每次唤醒查询都抢 conns_lock + hashmap 查找。
        if (self.rx_efd >= 0 and self.private_rx_conns_count.load(.acquire) == 0) return self.rx_efd;
        self.conns_lock.lock();
        defer self.conns_lock.unlock();
        return self.runtime_conn_rx_eventfds.get(conn_id);
    }

    pub fn removeListener(self: *App, listener_id: u64) void {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        _ = self.listeners.remove(listener_id);
    }

    /// 合并 accept 通知，因为 listener 的 accept backlog
    /// 是权威的载荷来源。
    pub fn noteAcceptReady(self: *App, listener_id: u64) void {
        if (self.stopping.load(.acquire)) return;

        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        if (self.listeners.getPtr(listener_id)) |notify| {
            notify.accept_pending = true;
        } else {
            // 回退：若 listener_id 不直接在 listeners 中（例如编码句柄与不透明句柄），
            // 将该 app 的所有已注册 listener 标记为待处理，以便 drain 发生。
            var marked = false;
            var it = self.listeners.valueIterator();
            while (it.next()) |notify| {
                notify.accept_pending = true;
                marked = true;
            }
            if (!marked) {
                std.log.warn("noteAcceptReady: listener_id={} NOT FOUND and app has no listeners", .{listener_id});
            }
        }
    }

    pub fn hasPendingAccepts(self: *App) bool {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        var it = self.listeners.valueIterator();
        while (it.next()) |notify| {
            if (notify.accept_pending) return true;
        }
        return false;
    }

    /// 认领一个待处理 listener 通知。调用方必须完成
    /// 本次尝试，使 EAGAIN 时 listener 轮次保持待处理。
    pub fn claimPendingAccept(self: *App) ?u64 {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        if (self.listeners.count() == 0) return null;

        const start = self.listener_retry_cursor % self.listeners.count();
        var index: usize = 0;
        var it = self.listeners.iterator();
        while (it.next()) |entry| : (index += 1) {
            if (index < start) continue;
            if (entry.value_ptr.accept_pending and !entry.value_ptr.sending) {
                entry.value_ptr.sending = true;
                entry.value_ptr.accept_pending = false;
                self.listener_retry_cursor = index + 1;
                pipeline.incAcceptClaim();
                return entry.key_ptr.*;
            }
        }

        it = self.listeners.iterator();
        index = 0;
        while (it.next()) |entry| : (index += 1) {
            if (index >= start) break;
            if (entry.value_ptr.accept_pending and !entry.value_ptr.sending) {
                entry.value_ptr.sending = true;
                entry.value_ptr.accept_pending = false;
                self.listener_retry_cursor = index + 1;
                pipeline.incAcceptClaim();
                return entry.key_ptr.*;
            }
        }
        return null;
    }

    pub fn completePendingAccept(self: *App, listener_id: u64, delivered: bool) void {
        self.listener_mutex.lock();
        defer self.listener_mutex.unlock();
        if (self.listeners.getPtr(listener_id)) |notify| {
            notify.sending = false;
            if (delivered) {
                pipeline.incAcceptComplete();
            } else {
                notify.accept_pending = true;
            }
        }
    }

    pub fn hasActiveProducers(self: *const App) bool {
        return (self.producer_refs.load(.acquire) & PRODUCER_REF_MASK) != 0;
    }

    pub fn beginStopping(self: *App) bool {
        if (self.stopping.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return false;
        var refs = self.producer_refs.load(.acquire);
        while ((refs & PRODUCER_STOP_BIT) == 0) {
            if (self.producer_refs.cmpxchgWeak(refs, refs | PRODUCER_STOP_BIT, .acq_rel, .acquire) == null) break;
            refs = self.producer_refs.load(.acquire);
        }
        return true;
    }

    /// 获取 App 生产者引用且不与 App 拆除竞态。高位
    /// 与低位引用计数构成一个 CAS 准入状态，因此停止者
    /// 不会在生产者发布其引用时观察到零并释放 App 存储。
    /// 发布其引用。
    pub fn retainProducer(self: *App) bool {
        var refs = self.producer_refs.load(.acquire);
        while ((refs & PRODUCER_STOP_BIT) == 0) {
            const count = refs & PRODUCER_REF_MASK;
            if (count == PRODUCER_REF_MASK) return false;
            if (self.producer_refs.cmpxchgWeak(refs, refs + 1, .acq_rel, .acquire) == null) return true;
            refs = self.producer_refs.load(.acquire);
        }
        return false;
    }

    pub fn releaseProducer(self: *App) void {
        var refs = self.producer_refs.load(.acquire);
        while (true) {
            const count = refs & PRODUCER_REF_MASK;
            if (count == 0) return;
            const next = (refs & PRODUCER_STOP_BIT) | (count - 1);
            if (self.producer_refs.cmpxchgWeak(refs, next, .acq_rel, .acquire) == null) return;
            refs = self.producer_refs.load(.acquire);
        }
    }

    pub fn waitForProducers(self: *App) void {
        // 屏障是生命周期要求，但生产者引用可能由睡眠的
        // QueueOwner 在拆除撤销 App 后释放。
        // 此处无界自旋会把这种正常交接变成专用
        // 100% CPU 清理线程。为常见情况保留短暂自旋阶段，
        // 然后让出调度器，直到拥有者释放其引用。
        var spins: usize = 0;
        while ((self.producer_refs.load(.acquire) & PRODUCER_REF_MASK) != 0) {
            if (spins < 64) {
                std.atomic.spinLoopHint();
                spins += 1;
            } else {
                _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = std.time.ns_per_ms }, null);
                spins = 0;
            }
        }
    }

    pub fn enqueueTxRetry(self: *App, desc: zabi.ipc.ShmDescriptor) bool {
        self.tx_retry_lock.lock();
        defer self.tx_retry_lock.unlock();
        if (self.tx_retry_count == TX_RETRY_CAPACITY) return false;
        if (self.tx_retry_count == 0) self.tx_retry_first_ns.store(util.monotonicNowNs(), .release);
        self.tx_retry[self.tx_retry_tail] = desc;
        self.tx_retry_tail = (self.tx_retry_tail + 1) % TX_RETRY_CAPACITY;
        self.tx_retry_count += 1;
        return true;
    }

    /// 按源顺序原子追加弹出的 SHM 后缀。若此操作失败，
    /// 调用方保留每个描述符的所有权。
    pub fn enqueueTxRetryBatch(self: *App, descs: []const zabi.ipc.ShmDescriptor) bool {
        self.tx_retry_lock.lock();
        defer self.tx_retry_lock.unlock();
        if (descs.len > TX_RETRY_CAPACITY - self.tx_retry_count) return false;
        if (descs.len == 0) return true;
        if (self.tx_retry_count == 0) self.tx_retry_first_ns.store(util.monotonicNowNs(), .release);
        for (descs) |desc| {
            self.tx_retry[self.tx_retry_tail] = desc;
            self.tx_retry_tail = (self.tx_retry_tail + 1) % TX_RETRY_CAPACITY;
            self.tx_retry_count += 1;
        }
        return true;
    }

    /// 在仍排队的后缀之前恢复已出队的重试前缀。
    /// 插入后输入切片仍保持 FIFO 顺序。
    pub fn enqueueTxRetryFrontBatch(self: *App, descs: []const zabi.ipc.ShmDescriptor) bool {
        self.tx_retry_lock.lock();
        defer self.tx_retry_lock.unlock();
        if (descs.len > TX_RETRY_CAPACITY - self.tx_retry_count) return false;
        if (descs.len == 0) return true;
        if (self.tx_retry_count == 0) self.tx_retry_first_ns.store(util.monotonicNowNs(), .release);
        var i = descs.len;
        while (i > 0) {
            i -= 1;
            self.tx_retry_head = (self.tx_retry_head + TX_RETRY_CAPACITY - 1) % TX_RETRY_CAPACITY;
            self.tx_retry[self.tx_retry_head] = descs[i];
            self.tx_retry_count += 1;
        }
        return true;
    }

    pub fn dequeueTxRetry(self: *App, out: *zabi.ipc.ShmDescriptor) bool {
        self.tx_retry_lock.lock();
        defer self.tx_retry_lock.unlock();
        if (self.tx_retry_count == 0) return false;
        out.* = self.tx_retry[self.tx_retry_head];
        self.tx_retry_head = (self.tx_retry_head + 1) % TX_RETRY_CAPACITY;
        self.tx_retry_count -= 1;
        if (self.tx_retry_count == 0) self.tx_retry_first_ns.store(0, .release);
        return true;
    }

    pub fn txRetryCount(self: *App) usize {
        self.tx_retry_lock.lock();
        defer self.tx_retry_lock.unlock();
        return self.tx_retry_count;
    }

    pub fn txRetryOldestAgeNs(self: *App, now_ns: u64) u64 {
        const first_ns = self.tx_retry_first_ns.load(.acquire);
        if (first_ns == 0 or now_ns <= first_ns) return 0;
        return now_ns - first_ns;
    }

    pub fn enqueueUdpArpRetry(self: *App, item: UdpArpRetry) bool {
        self.udp_arp_retry_lock.lock();
        defer self.udp_arp_retry_lock.unlock();
        for (&self.udp_arp_retry) |*slot| {
            if (slot.* == null) {
                slot.* = item;
                return true;
            }
        }
        return false;
    }

    pub fn popDueUdpArpRetry(self: *App, now_ns: u64) ?UdpArpRetry {
        self.udp_arp_retry_lock.lock();
        defer self.udp_arp_retry_lock.unlock();
        for (&self.udp_arp_retry) |*slot| {
            if (slot.*) |item| {
                if (now_ns >= item.next_ns or now_ns >= item.deadline_ns) {
                    slot.* = null;
                    return item;
                }
            }
        }
        return null;
    }

    pub fn earliestUdpArpRetry(self: *App) u64 {
        self.udp_arp_retry_lock.lock();
        defer self.udp_arp_retry_lock.unlock();
        var earliest: u64 = std.math.maxInt(u64);
        for (self.udp_arp_retry) |slot| if (slot) |item| {
            earliest = @min(earliest, @min(item.next_ns, item.deadline_ns));
        };
        return earliest;
    }

    pub fn drainUdpArpRetries(self: *App, port: ?u16) u32 {
        self.udp_arp_retry_lock.lock();
        defer self.udp_arp_retry_lock.unlock();
        var released: u32 = 0;
        for (&self.udp_arp_retry) |*slot| {
            if (slot.*) |item| {
                if (port != null and @as(u16, @truncate(item.desc.conn_id)) != port.?) continue;
                slot.* = null;
                if (item.desc.buf_index != 0) {
                    self.shm_pool.releaseBuffer(item.desc.buf_index);
                    released += 1;
                }
            }
        }
        return released;
    }

    pub fn hasTxRetry(self: *App) bool {
        return self.txRetryCount() > 0;
    }

    pub fn recordUnreclaimedLent(self: *App, count: u32) void {
        if (count == 0) return;
        _ = self.tx_retry_lent_unreclaimed.fetchAdd(count, .monotonic);
        std.log.info("TX lent chunks not reclaimed app_id={} count={} (queue ownership unavailable)", .{ self.app_id, count });
    }

    pub fn drainTxRetryBuffers(self: *App) u32 {
        if (self.pool_closed) return 0;
        var released: u32 = 0;
        var unreclaimed: u32 = 0;
        var desc: zabi.ipc.ShmDescriptor = undefined;
        while (self.dequeueTxRetry(&desc)) {
            if (desc.flags & zabi.ipc.ShmDescriptor.FLAG_LENT != 0) {
                unreclaimed += 1;
                continue;
            }
            if (desc.buf_index != 0) {
                self.shm_pool.releaseBuffer(desc.buf_index);
                released += 1;
            }
        }
        self.recordUnreclaimedLent(unreclaimed);
        return released;
    }

    /// 在此 app 独占其 pool 时排空已提交描述符。
    /// 已暂存 buffer 出现在 RX ring 中，因此这是它们唯一的拆除
    /// 释放路径。
    pub fn drainCommittedRxBuffers(self: *App) u32 {
        if (self.pool_closed) return 0;
        self.rx_drain_mutex.lock();
        defer self.rx_drain_mutex.unlock();

        var released: u32 = 0;
        var desc: zabi.ipc.ShmDescriptor = undefined;
        const max_drain = self.shm_pool.header.buffer_count;
        var attempts: u32 = 0;
        while (attempts < max_drain and self.shm_pool.rxPop(&desc)) : (attempts += 1) {
            if (desc.buf_index != 0) {
                self.shm_pool.releaseBuffer(desc.buf_index);
                released += 1;
            }
        }
        return released;
    }

    pub fn drainCommittedUdpRxBuffers(self: *App) u32 {
        if (self.pool_closed) return 0;
        var released: u32 = 0;
        var desc: zabi.shm_pool.ShmUdpDesc = undefined;
        while (self.shm_pool.udpPop(&desc)) {
            if (desc.slot_id != 0 and desc.slot_id < self.shm_pool.header.buffer_count) {
                self.shm_pool.releaseBuffer(desc.slot_id);
                released += 1;
            }
        }
        return released;
    }

    /// 生产者停止后，在取消映射前归还排队的 UDP ARP buffer。
    pub fn closePool(self: *App) u32 {
        if (self.pool_closed) return 0;
        const arp_buffers = self.drainUdpArpRetries(null);
        self.shm_pool.unlink();
        self.shm_pool.close();
        self.pool_closed = true;
        return arp_buffers;
    }

    pub fn deinit(self: *App) void {
        const app_stack_manager = @import("../../runtime/app/app_context.zig").getAppStackManager();
        if (self.app_context_detached) {
            if (self.app_context) |ctx| ctx.deinit();
        } else {
            app_stack_manager.destroyAppContext(self.app_id);
        }
        _ = self.drainTxRetryBuffers();
        _ = self.closePool();
        if (self.shard_direct_mapping) |mapping| {
            std.posix.munmap(mapping);
            self.shard_direct_mapping = null;
        }
        if (self.shard_direct_fd >= 0) {
            _ = std.os.linux.close(self.shard_direct_fd);
            self.shard_direct_fd = -1;
        }
        self.shard_direct_layout = null;
        if (self.lent_async) |la| {
            // 全部在途 slot 已收割才释放池与 done 队列;残留(执行器仍可能
            // 迟发 push)时刻意保留内存,由 chunk quarantine 兜底回收。
            if (la.pending == 0) {
                la.deinit(std.heap.c_allocator);
                std.heap.c_allocator.destroy(la);
                self.lent_async = null;
            }
        }
        self.delivery_queue.deinit(std.heap.c_allocator);
        self.conns.deinit(std.heap.c_allocator);
        self.conn_indices.deinit(std.heap.c_allocator);
        self.runtime_conn_rx_eventfds.deinit();
        self.runtime_conn_tx_eventfds.deinit();
        self.listeners.deinit();
        if (self.rx_efd >= 0) _ = std.os.linux.close(self.rx_efd);
        if (self.tx_efd >= 0) _ = std.os.linux.close(self.tx_efd);
        for (0..@min(@as(usize, @intCast(self.worker_rx_efd_count)), self.worker_rx_efds.len)) |i| {
            if (self.worker_rx_efds[i] >= 0) _ = std.os.linux.close(self.worker_rx_efds[i]);
            self.worker_rx_efds[i] = -1;
        }
        self.worker_rx_efd_count = 0;
        if (self.pidfd >= 0) {
            _ = std.os.linux.close(self.pidfd);
            self.pidfd = -1;
        }
    }
};

test "app: workerRxTargetIndex matches sub-ring ownership contract" {
    const testing = @import("std").testing;
    // 1:1（worker==shard）：6%4=2 → 2%4=2
    try testing.expectEqual(@as(usize, 2), App.workerRxTargetIndex(4, 4, 6));
    // worker < shard 折叠：3%4=3 → 3%2=1
    try testing.expectEqual(@as(usize, 1), App.workerRxTargetIndex(4, 2, 3));
    // shard 回绕：4%4=0 → 0%3=0；5%4=1 → 1%3=1
    try testing.expectEqual(@as(usize, 0), App.workerRxTargetIndex(4, 3, 4));
    try testing.expectEqual(@as(usize, 1), App.workerRxTargetIndex(4, 3, 5));
}

test "app: computeDrainShard maps apps round-robin across shards" {
    // AppRuntime drain 从非零 shard 开始，避免第一个 App 永久占用
    // shard 0 的兼容/控制热路径。
    try std.testing.expectEqual(@as(u16, 1), App.computeDrainShard(1, 4));
    try std.testing.expectEqual(@as(u16, 2), App.computeDrainShard(2, 4));
    try std.testing.expectEqual(@as(u16, 3), App.computeDrainShard(3, 4));
    try std.testing.expectEqual(@as(u16, 0), App.computeDrainShard(4, 4));
    // 超过 shard 数后回绕
    try std.testing.expectEqual(@as(u16, 1), App.computeDrainShard(5, 4));
    // 8 队列：第 8 个 app 回绕到 shard 0
    try std.testing.expectEqual(@as(u16, 0), App.computeDrainShard(8, 8));
    // 边界：shard_count=1 全部 shard 0；无 shard 时回退 0；app_id=0 回退 0
    try std.testing.expectEqual(@as(u16, 0), App.computeDrainShard(7, 1));
    try std.testing.expectEqual(@as(u16, 0), App.computeDrainShard(3, 0));
    try std.testing.expectEqual(@as(u16, 0), App.computeDrainShard(0, 4));
}

test "app: producer admission CAS gate blocks new refs after stopping" {
    var app: App = undefined;
    app.producer_refs = .init(0);
    app.stopping = .init(false);

    try std.testing.expect(app.retainProducer());
    try std.testing.expect(app.retainProducer());
    try std.testing.expectEqual(@as(u32, 2), app.producer_refs.load(.acquire) & PRODUCER_REF_MASK);
    try std.testing.expect(app.beginStopping());
    try std.testing.expect(!app.retainProducer());
    try std.testing.expect(!app.beginStopping());

    app.releaseProducer();
    app.releaseProducer();
    app.waitForProducers();
    try std.testing.expectEqual(@as(u32, PRODUCER_STOP_BIT), app.producer_refs.load(.acquire));
}

test "app: App TX retry FIFO preserves descriptor order" {
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);

    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 11, .buf_index = 1, .offset = 0, .len = 4, .flags = 0 }));
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 22, .buf_index = 2, .offset = 3, .len = 5, .flags = 0 }));

    var first: zabi.ipc.ShmDescriptor = undefined;
    var second: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&first));
    try std.testing.expect(app.dequeueTxRetry(&second));
    try std.testing.expectEqual(@as(u64, 11), first.conn_id);
    try std.testing.expectEqual(@as(u64, 22), second.conn_id);
    try std.testing.expect(!app.dequeueTxRetry(&first));
}

test "app: UDP ARP retry bounds capacity and reclaims only selected ports" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/pool", .{tmp.sub_path});
    var app: App = undefined;
    app.shm_pool = try shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    app.has_shm_pool = true;
    app.pool_closed = false;
    app.udp_arp_retry_lock = .{};
    app.udp_arp_retry = [_]?UdpArpRetry{null} ** UDP_ARP_RETRY_CAPACITY;
    defer _ = app.closePool();
    const first = app.shm_pool.allocBuffer().?;
    const second = app.shm_pool.allocBuffer().?;
    const a = UdpArpRetry{ .desc = .{ .conn_id = 100, .buf_index = first, .offset = 0, .len = 1, .flags = zabi.ipc.ShmDescriptor.FLAG_UDP }, .handle = 1, .next_ns = 20, .deadline_ns = 100 };
    const b = UdpArpRetry{ .desc = .{ .conn_id = 200, .buf_index = second, .offset = 0, .len = 1, .flags = zabi.ipc.ShmDescriptor.FLAG_UDP }, .handle = 2, .next_ns = 30, .deadline_ns = 100 };
    try std.testing.expect(app.enqueueUdpArpRetry(a));
    try std.testing.expect(app.enqueueUdpArpRetry(b));
    try std.testing.expectEqual(@as(u64, 20), app.earliestUdpArpRetry());
    try std.testing.expect(app.popDueUdpArpRetry(19) == null);
    try std.testing.expectEqual(@as(u32, 1), app.drainUdpArpRetries(100));
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[first].load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[second].load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), app.drainUdpArpRetries(null));
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[second].load(.acquire));
    const filler = UdpArpRetry{ .desc = .{ .conn_id = 1, .buf_index = 0, .offset = 0, .len = 0, .flags = zabi.ipc.ShmDescriptor.FLAG_UDP }, .handle = 1, .next_ns = 20, .deadline_ns = 100 };
    for (0..UDP_ARP_RETRY_CAPACITY) |_| try std.testing.expect(app.enqueueUdpArpRetry(filler));
    try std.testing.expect(!app.enqueueUdpArpRetry(filler));
    try std.testing.expectEqual(@as(u32, 0), app.drainUdpArpRetries(null));
    try std.testing.expectEqual(std.math.maxInt(u64), app.earliestUdpArpRetry());

    var pending = a;
    pending.desc.buf_index = app.shm_pool.allocBuffer().?;
    try std.testing.expect(app.enqueueUdpArpRetry(pending));
    try std.testing.expectEqual(@as(u32, 1), app.closePool());
    try std.testing.expectEqual(std.math.maxInt(u64), app.earliestUdpArpRetry());
    try std.testing.expectEqual(@as(u32, 0), app.closePool());
}

test "app: retry reclaim keeps lent chunks out of the SHM buffer freelist" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/pool", .{tmp.sub_path});
    var app: App = undefined;
    app.app_id = 101;
    app.shm_pool = try shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    app.has_shm_pool = true;
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.pool_closed = false;
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_lent_unreclaimed = .init(0);
    const lent_alias = app.shm_pool.allocBuffer().?;
    const ordinary = app.shm_pool.allocBuffer().?;
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 1, .buf_index = lent_alias, .offset = 0, .len = 1, .flags = zabi.ipc.ShmDescriptor.FLAG_LENT }));
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 2, .buf_index = 0, .offset = 0, .len = 1, .flags = zabi.ipc.ShmDescriptor.FLAG_LENT }));
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 3, .buf_index = ordinary, .offset = 0, .len = 1, .flags = 0 }));
    try std.testing.expectEqual(@as(u32, 1), app.drainTxRetryBuffers());
    try std.testing.expectEqual(@as(u64, 2), app.tx_retry_lent_unreclaimed.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[lent_alias].load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[ordinary].load(.acquire));
    app.shm_pool.releaseBuffer(lent_alias);
}

test "app: App TX retry FIFO appends a mixed popped suffix after older retries" {
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = TX_RETRY_CAPACITY - 2;
    app.tx_retry_tail = TX_RETRY_CAPACITY - 2;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 90, .buf_index = 90, .offset = 0, .len = 1, .flags = 0 }));

    var suffix: [48]zabi.ipc.ShmDescriptor = undefined; // 大于一个 TX 批次
    for (&suffix, 0..) |*desc, i| {
        desc.* = .{
            .conn_id = 100 + i,
            .buf_index = @intCast(100 + i),
            .offset = if (i == 7) 3 else 0,
            .len = if (i == 7) 9 else 1,
            .flags = if (i % 3 == 0) zabi.ipc.ShmDescriptor.FLAG_UDP else if (i % 3 == 1) zabi.ipc.ShmDescriptor.FLAG_LENT else 0,
        };
    }
    try std.testing.expect(app.enqueueTxRetryBatch(&suffix));
    try std.testing.expectEqual(@as(usize, 49), app.tx_retry_count);

    var out: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&out));
    try std.testing.expectEqual(@as(u64, 90), out.conn_id); // 较早的重试保持在前
    for (suffix) |expected| {
        try std.testing.expect(app.dequeueTxRetry(&out));
        try std.testing.expectEqual(expected.conn_id, out.conn_id);
        try std.testing.expectEqual(expected.buf_index, out.buf_index);
        try std.testing.expectEqual(expected.offset, out.offset);
        try std.testing.expectEqual(expected.len, out.len);
        try std.testing.expectEqual(expected.flags, out.flags);
    }
    try std.testing.expect(!app.dequeueTxRetry(&out));
}

test "app: App TX retry FIFO restores a failed batch before its unconsumed suffix" {
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = TX_RETRY_CAPACITY - 2;
    app.tx_retry_tail = TX_RETRY_CAPACITY - 2;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    const initially_queued = [_]zabi.ipc.ShmDescriptor{
        .{ .conn_id = 11, .buf_index = 11, .offset = 0, .len = 1, .flags = 0 },
        .{ .conn_id = 22, .buf_index = 22, .offset = 0, .len = 1, .flags = 0 },
        .{ .conn_id = 33, .buf_index = 33, .offset = 0, .len = 1, .flags = 0 },
        .{ .conn_id = 44, .buf_index = 44, .offset = 0, .len = 1, .flags = 0 },
    };
    const remaining = initially_queued[2..];
    try std.testing.expect(app.enqueueTxRetryBatch(&initially_queued));

    // 模拟前两个条目被出队，以及首批次的
    // partial/WouldBlock 结果在后续重试仍保留时被恢复。
    var dequeued: zabi.ipc.ShmDescriptor = undefined;
    try std.testing.expect(app.dequeueTxRetry(&dequeued));
    try std.testing.expect(app.dequeueTxRetry(&dequeued));
    const failed_batch = [_]zabi.ipc.ShmDescriptor{
        .{ .conn_id = 11, .buf_index = 11, .offset = 5, .len = 7, .flags = 0 },
        .{ .conn_id = 22, .buf_index = 22, .offset = 0, .len = 9, .flags = zabi.ipc.ShmDescriptor.FLAG_UDP },
    };
    try std.testing.expect(app.enqueueTxRetryFrontBatch(&failed_batch));

    const expected_order = failed_batch ++ remaining;
    for (expected_order) |expected| {
        try std.testing.expect(app.dequeueTxRetry(&dequeued));
        try std.testing.expectEqual(expected.conn_id, dequeued.conn_id);
        try std.testing.expectEqual(expected.offset, dequeued.offset);
        try std.testing.expectEqual(expected.len, dequeued.len);
        try std.testing.expectEqual(expected.flags, dequeued.flags);
    }
    try std.testing.expect(!app.dequeueTxRetry(&dequeued));
}
