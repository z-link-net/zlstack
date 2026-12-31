// ============================================================================
//! 会话管理表
//! 会话生命周期、查找与回收管理
//
//! 功能说明：
//! - 管理所有 TCP 连接和监听器的生命周期
//! - 维护 zlink 句柄到 zlstack 内部 ID 的映射
//! - 提供完成事件队列
//! - 实现连接查找缓存加速查找
//
//! 数据结构：
//! - conns: 连接数组，容量取自 max_tcp_conn 配置（默认 16384）
//! - listeners: 监听器数组，容量取自 max_listeners 配置（默认 4096）
//! - conn_by_zlink_slot: zlink slot → zlstack conn_id 的直接映射
//! - listener_by_zlink_slot: zlink slot → zlstack listener_id 的直接映射
//! - lookup_cache: 最近使用的连接查找缓存
//! - completions: 完成事件队列，供应用层消费
//
//! 线程安全：
//! - SessionTable 由单个 Worker 独占访问，无跨线程竞争
//! - Completion Queue 使用 Mutex 保护，支持跨线程推送/弹出
// ============================================================================
const std = @import("std");
const config_access = @import("../config_access.zig");
const conn_mod = @import("conn.zig");
const listener_mod = @import("listener.zig");
const completion = @import("completion.zig");
const zlink = @import("zlink");
const trace = @import("../observability/trace.zig");
const pipeline = @import("../observability/pipeline_counters.zig");

// 曾经存在跨 shard 的全局连接映射表（g_global_conn_map）。由于 zlink slot
// 在不同 shard 间独立分配、并非全局唯一，跨 shard 共享该表会发生 slot 覆盖
// 碰撞，且高吞吐下会引入全局锁争抢。快路径查找已完全走本地 session table
// （conn_by_zlink_slot + lookup_cache），该空存根及其引用计数已删除。

pub const SessionTable = struct {
    pub const DEFAULT_MAX_CONNS: usize = 65536;
    pub const DEFAULT_MAX_LISTENERS: usize = 4096;
    pub const MAX_CONNS = DEFAULT_MAX_CONNS;
    pub const MAX_LISTENERS = DEFAULT_MAX_LISTENERS;
    const LOOKUP_CACHE_SIZE = 1024;
    const CacheEntry = struct { slot: u32, id: u32 };

    allocator: std.mem.Allocator,
    max_conns: usize,
    max_listeners: usize,
    max_zlink_listener_slots: usize,
    conns: []conn_mod.Conn,
    listeners: []listener_mod.Listener,
    conn_in_use: std.DynamicBitSet,
    listener_in_use: std.DynamicBitSet,

    free_conns: []u32,
    free_conn_top: usize,
    free_listeners: []u32,
    free_listener_top: usize,

    listener_by_port: std.AutoHashMap(u16, u32),
    completions: completion.Queue,

    // zlink slot → zlstack conn_id 映射。使用 HashMap 以支持可能很大的 UDP slot
    //（zlink 的 slot 是 u32，理论上可达 2^32），同时避免为 rare 大 slot 预分配巨型数组。
    conn_by_zlink_slot: std.AutoHashMap(u32, u32),
    // zlink slot → zlstack listener_id 直接映射。listener slot 数量可控，保持数组。
    listener_by_zlink_slot: []u32,

    dirty_listeners: std.ArrayListUnmanaged(u32),
    next_conn_generation: u64 = 0,
    replay_cursor: usize = 0,
    gc_cursor: usize = 0,

    /// O(1) 已关闭连接回收链表（P1-PERF 2026-09-08）。
    /// 连接进入 closed 状态时 pushStale(slot)，reclaimClosedConns 从链头
    /// 依次遍历，替代每轮全表位图扫描（空闲/稀疏期开销降为 0）。
    /// 槽位索引编码，链表节点即 conns[slot]，通过 Conn.stale_prev/stale_next
    /// 侵入式指针维护；0xFFFFFFFF 表示链表为空/不在链中。
    stale_head: u32 = 0xFFFFFFFF,
    stale_tail: u32 = 0xFFFFFFFF,
    stale_count: usize = 0,

    // 流缓存
    lookup_cache: [LOOKUP_CACHE_SIZE]CacheEntry = [_]CacheEntry{.{ .slot = 0xFFFFFFFF, .id = 0 }} ** LOOKUP_CACHE_SIZE,

    // 初始化会话表，预分配连接数组、监听器数组和 zlink 映射数组
    pub fn init(allocator: std.mem.Allocator) !SessionTable {
        const max_conns: usize = config_access.get().max_tcp_conn;
        const max_listeners: usize = config_access.get().max_listeners;
        // listener slot 映射数组：按 TCP 连接槽上限对齐，避免与 zlink 监听器句柄空间失配。
        const max_zlink_listener_slots: usize = std.math.ceilPowerOfTwo(usize, @max(max_conns, 1)) catch return error.OutOfMemory;

        // 在进入下一个可能失败的阶段前，把每次成功分配置于 errdefer 之下。
        // SessionTable 按值返回，因此对部分初始化的值调用其完整
        // deinit 会触及未定义的位图/映射；应改为
        // 逐个释放各资源。
        const conns = try allocator.alloc(conn_mod.Conn, max_conns);
        errdefer allocator.free(conns);
        const listeners = try allocator.alloc(listener_mod.Listener, max_listeners);
        errdefer allocator.free(listeners);

        var conn_by_zlink_slot = std.AutoHashMap(u32, u32).init(allocator);
        errdefer conn_by_zlink_slot.deinit();
        try conn_by_zlink_slot.ensureTotalCapacity(@intCast(@max(16, max_conns / 4)));

        const listener_by_zlink_slot = try allocator.alloc(u32, max_zlink_listener_slots);
        errdefer allocator.free(listener_by_zlink_slot);
        const free_conns = try allocator.alloc(u32, max_conns);
        errdefer allocator.free(free_conns);
        const free_listeners = try allocator.alloc(u32, max_listeners);
        errdefer allocator.free(free_listeners);

        @memset(listener_by_zlink_slot, 0xFFFFFFFF);

        var conn_in_use = try std.DynamicBitSet.initEmpty(allocator, max_conns);
        errdefer conn_in_use.deinit();
        var listener_in_use = try std.DynamicBitSet.initEmpty(allocator, max_listeners);
        errdefer listener_in_use.deinit();

        var self = SessionTable{
            .allocator = allocator,
            .max_conns = max_conns,
            .max_listeners = max_listeners,
            .max_zlink_listener_slots = max_zlink_listener_slots,
            .conns = conns,
            .listeners = listeners,
            .conn_in_use = conn_in_use,
            .listener_in_use = listener_in_use,
            .free_conns = free_conns,
            .free_conn_top = max_conns,
            .free_listeners = free_listeners,
            .free_listener_top = max_listeners,
            .listener_by_port = std.AutoHashMap(u16, u32).init(allocator),
            .completions = completion.Queue.init(allocator),
            .conn_by_zlink_slot = conn_by_zlink_slot,
            .listener_by_zlink_slot = listener_by_zlink_slot,
            .dirty_listeners = std.ArrayListUnmanaged(u32).empty,
            .gc_cursor = 0,
        };

        for (0..max_conns) |i| {
            self.free_conns[i] = @intCast(max_conns - 1 - i);
        }
        for (0..max_listeners) |i| {
            self.free_listeners[i] = @intCast(max_listeners - 1 - i);
        }

        return self;
    }

    // 销毁会话表，释放所有监听器资源和分配的内存
    pub fn deinit(self: *SessionTable) void {
        var it = self.listener_in_use.iterator(.{});
        while (it.next()) |idx| {
            self.listeners[idx].deinit();
        }
        self.allocator.free(self.conns);
        self.allocator.free(self.listeners);
        self.allocator.free(self.free_listeners);
        self.conn_by_zlink_slot.deinit();
        self.allocator.free(self.listener_by_zlink_slot);
        self.allocator.free(self.free_conns);
        self.conn_in_use.deinit();
        self.listener_in_use.deinit();
        self.dirty_listeners.deinit(self.allocator);
        self.completions.deinit();
        self.listener_by_port.deinit();
    }

    // 增量回收已关闭的连接
    // - scan_limit: 每轮最多扫描的在用槽位数，避免大表全量扫描阻塞事件循环
    // - close_budget: 每轮最多销毁的连接数，控制单次 gc 延迟
    // 调用点（createConn/createAcceptedConn）在 free slots 低于阈值时触发，
    // 将原来 free_conn_top==0 时的一次性全表扫描分摊到多次增量回收中。
    pub fn gc(self: *SessionTable) void {
        const scan_limit = 512;
        const close_budget = 64;
        var to_destroy: [close_budget]u32 = undefined;
        var count: usize = 0;
        var scanned: usize = 0;
        const max = self.conns.len;
        if (max == 0) return;

        var idx = self.gc_cursor;
        while (scanned < scan_limit and count < close_budget) {
            if (self.conn_in_use.isSet(idx)) {
                scanned += 1;
                const conn = &self.conns[idx];
                // FIX: 仅当连接已关闭且无 pending terminal 事件时才回收。
                // 与 cleanupClosedConns 保持一致的检查，避免 gc 提前销毁
                // 仍有 terminal 事件待投递的连接，导致终端通知永久丢失。
                // P2-fix: 跳过仍有 zlink_conn 的连接（即使 terminal 已被
                // clearTerminalPending 清理），这些连接应由 cleanupClosedConns
                // 处理 UDS 状态（eventfd/conn_apps）后再销毁。
                if (conn.state == .closed and !conn.terminalIsPending() and conn.zlink_conn == null) {
                    to_destroy[count] = @intCast(idx);
                    count += 1;
                }
            }
            idx = (idx + 1) % max;
            if (idx == self.gc_cursor) break;
        }
        self.gc_cursor = idx;

        for (to_destroy[0..count]) |dest_idx| {
            self.destroyConn(dest_idx);
        }
    }

    fn gcThreshold(self: *const SessionTable) usize {
        return @max(64, self.max_conns / 4);
    }

    // 创建一个新连接，从空闲池中分配连接 ID
    pub fn createConn(self: *SessionTable, flow_id: u64, worker: u16) !u64 {
        if (self.free_conn_top == 0) {
            self.gc();
        }
        if (self.free_conn_top == 0) {
            pipeline.incConnAllocFail();
            return error.NoMem;
        }
        self.free_conn_top -= 1;
        const idx = self.free_conns[self.free_conn_top];
        self.conns[idx] = .{ .id = idx, .flow_id = flow_id, .worker = worker };
        self.conn_in_use.set(idx);
        pipeline.incConnAlloc();
        return idx;
    }

    // 为已接受的连接创建连接对象，绑定 zlink slot 作为 flow_id
    pub fn createAcceptedConn(self: *SessionTable, zlink_slot: u32, worker: u16, listener_id: u64, local_port: u16) !u64 {
        if (self.free_conn_top == 0) {
            self.gc();
        }
        if (self.free_conn_top == 0) {
            pipeline.incConnAllocFail();
            return error.NoMem;
        }
        self.free_conn_top -= 1;
        const idx = self.free_conns[self.free_conn_top];
        self.next_conn_generation +%= 1;
        if (self.next_conn_generation == 0) self.next_conn_generation = 1;
        self.conns[idx] = .{
            .id = idx,
            .generation = self.next_conn_generation,
            .flow_id = zlink_slot, // 使用 zlink 槽位作为已接受连接的 flow_id
            .worker = worker,
            .listener_id = listener_id,
            .local_port = local_port,
            .state = .init,
            .flags = .{},
        };
        self.conn_in_use.set(idx);
        pipeline.incConnAlloc();
        trace.emit(.conn_accept, idx, 1);
        return idx;
    }

    // 创建一个新监听器，从空闲池中分配监听器 ID，并注册到端口映射表
    pub fn createListener(self: *SessionTable, port: u16, worker: u16) !u64 {
        if (self.findListenerByPort(port) != null) return error.AddressInUse;
        if (self.free_listener_top == 0) return error.NoMem;
        self.free_listener_top -= 1;
        const idx = self.free_listeners[self.free_listener_top];
        errdefer {
            self.free_listeners[self.free_listener_top] = idx;
            self.free_listener_top += 1;
            self.listener_in_use.unset(idx);
        }
        self.listeners[idx] = listener_mod.Listener.init(self.allocator, idx, worker, port);
        self.listener_in_use.set(idx);
        try self.listener_by_port.put(port, idx);
        return idx;
    }

    // 激活监听器，使其可接受新连接
    pub fn activateListener(self: *SessionTable, listener_id: u64) bool {
        if (listener_id >= self.max_listeners) return false;
        if (!self.listener_in_use.isSet(@intCast(listener_id))) return false;
        self.listeners[@intCast(listener_id)].activate();
        return true;
    }

    // 将监听器绑定到 zlink ListenerHandle，建立 zlink slot 映射
    pub fn bindZlinkListener(self: *SessionTable, listener_id: u64, handle: zlink.ListenerHandle) !void {
        if (listener_id >= self.max_listeners) return error.BadFd;
        if (handle.slot >= self.listener_by_zlink_slot.len) return error.BadFd;
        const listener = &self.listeners[@intCast(listener_id)];
        listener.zlink_listener = handle;
        listener.markZlinkBound();
        self.listener_by_zlink_slot[handle.slot] = @intCast(listener_id);
    }

    // 将监听器绑定到 IPv6 zlink ListenerHandle，建立 zlink slot 映射
    pub fn bindZlinkListener6(self: *SessionTable, listener_id: u64, handle: zlink.ListenerHandle) !void {
        if (listener_id >= self.max_listeners) return error.BadFd;
        if (handle.slot >= self.listener_by_zlink_slot.len) return error.BadFd;
        const listener = &self.listeners[@intCast(listener_id)];
        listener.zlink_listener6 = handle;
        self.listener_by_zlink_slot[handle.slot] = @intCast(listener_id);
    }

    // 将连接绑定到 zlink ConnHandle，建立 zlink slot 映射并更新流缓存
    pub fn bindZlinkConn(self: *SessionTable, conn_id: u64, handle: zlink.ConnHandle) !void {
        const conn = self.getConn(conn_id) orelse return error.BadFd;
        try self.conn_by_zlink_slot.put(handle.slot, @intCast(conn_id));
        conn.zlink_conn = handle;

        // 更新流缓存
        const idx = handle.slot % LOOKUP_CACHE_SIZE;
        self.lookup_cache[idx] = .{ .slot = handle.slot, .id = @intCast(conn_id) };
    }

    // 更新流缓存，供外部手动绑定路径使用
    pub fn updateLookupCache(self: *SessionTable, slot: u32, conn_id: u64) void {
        const idx = slot % LOOKUP_CACHE_SIZE;
        self.lookup_cache[idx] = .{ .slot = slot, .id = @intCast(conn_id) };
    }

    // 解除连接与 zlink ConnHandle 的绑定，清除 zlink slot 映射和流缓存
    pub fn unbindZlinkConn(self: *SessionTable, conn_id: u64) void {
        const conn = self.getConn(conn_id) orelse return;
        if (conn.zlink_conn) |handle| {
            _ = self.conn_by_zlink_slot.remove(handle.slot);
            // 使缓存失效
            const idx = handle.slot % LOOKUP_CACHE_SIZE;
            if (self.lookup_cache[idx].slot == handle.slot) {
                self.lookup_cache[idx].slot = 0xFFFFFFFF;
            }
            conn.zlink_conn = null;
        }
    }

    // 解除监听器与 zlink ListenerHandle 的绑定，清除 zlink slot 映射
    pub fn unbindZlinkListener(self: *SessionTable, listener_id: u64) void {
        if (listener_id >= self.max_listeners) return;
        const listener = &self.listeners[@intCast(listener_id)];
        if (listener.zlink_listener) |handle| {
            if (handle.slot < self.listener_by_zlink_slot.len) {
                self.listener_by_zlink_slot[handle.slot] = 0xFFFFFFFF;
            }
            listener.zlink_listener = null;
        }
        if (listener.zlink_listener6) |handle6| {
            if (handle6.slot < self.listener_by_zlink_slot.len) {
                self.listener_by_zlink_slot[handle6.slot] = 0xFFFFFFFF;
            }
            listener.zlink_listener6 = null;
        }
    }

    fn connHandleMatches(self: *const SessionTable, conn_id: u32, handle: zlink.ConnHandle) bool {
        if (conn_id >= self.max_conns) return false;
        if (!self.conn_in_use.isSet(conn_id)) return false;
        const conn = &self.conns[conn_id];
        const bound = conn.zlink_conn orelse return false;
        return bound.slot == handle.slot and bound.generation == handle.generation;
    }

    // 通过 zlink ConnHandle 查找连接 ID（使用流缓存加速）
    pub fn lookupConnByZlink(self: *const SessionTable, handle: zlink.ConnHandle) ?u64 {
        // 只查本地映射表：zlink slot 在每个 shard 上独立分配、并不全局唯一，
        // 跨 shard 全局索引会互相覆盖，因此跨 shard 寻址走显式的
        // lookupConnCrossShard（由持有 shard 指针的调用方选择目标表）。
        const idx = handle.slot % LOOKUP_CACHE_SIZE;
        const entry = self.lookup_cache[idx];
        if (entry.slot == handle.slot and self.connHandleMatches(entry.id, handle)) return entry.id;
        const val = self.conn_by_zlink_slot.get(handle.slot) orelse {
            return null;
        };
        if (!self.connHandleMatches(val, handle)) {
            return null;
        }

        // 更新缓存 (使用 const_cast)
        const self_mut = @as(*SessionTable, @ptrCast(@constCast(self)));
        self_mut.lookup_cache[idx] = .{ .slot = handle.slot, .id = val };
        return @intCast(val);
    }

    // 通过 zlink slot 单独反查本地连接 ID（用于跨 shard 复合索引）
    pub fn lookupConnByZlinkSlotOnly(self: *const SessionTable, slot: u32) ?u64 {
        const val = self.conn_by_zlink_slot.get(slot) orelse return null;
        return @intCast(val);
    }

    // 跨 Shard 连接寻址辅助函数：通过 (shard_idx, zlink_handle) 快速定位连接
    pub fn lookupConnCrossShard(shards: []const *const SessionTable, shard_idx: usize, handle: zlink.ConnHandle) ?u64 {
        if (shard_idx >= shards.len) return null;
        return shards[shard_idx].lookupConnByZlink(handle);
    }

    // 通过 zlink ListenerHandle 查找监听器 ID
    pub fn lookupListenerByZlink(self: *const SessionTable, handle: zlink.ListenerHandle) ?u64 {
        if (handle.slot >= self.listener_by_zlink_slot.len) return null;
        const val = self.listener_by_zlink_slot[handle.slot];
        if (val == 0xFFFFFFFF) return null;
        return val;
    }

    // 根据连接 ID 获取连接对象指针
    pub fn getConn(self: *SessionTable, conn_id: u64) ?*conn_mod.Conn {
        if (conn_id >= self.max_conns) return null;
        if (!self.conn_in_use.isSet(@intCast(conn_id))) return null;
        return &self.conns[@intCast(conn_id)];
    }

    // 根据监听器 ID 获取监听器对象指针
    pub fn getListener(self: *SessionTable, listener_id: u64) ?*listener_mod.Listener {
        if (listener_id >= self.max_listeners) return null;
        if (!self.listener_in_use.isSet(@intCast(listener_id))) return null;
        return &self.listeners[@intCast(listener_id)];
    }

    // 根据端口号查找已激活的监听器 ID
    pub fn findListenerByPort(self: *SessionTable, port: u16) ?u64 {
        const listener_id = self.listener_by_port.get(port) orelse return null;
        if (self.getListener(listener_id)) |listener| {
            if (listener.active) return listener_id;
        }
        return null;
    }

    // 标记监听器的后端队列已绑定
    pub fn markListenerBackendQueueBound(self: *SessionTable, listener_id: u64) !void {
        const listener = self.getListener(listener_id) orelse return error.BadFd;
        listener.markBackendQueueBound();
    }

    // 标记监听器的 XSK Map 已注册
    pub fn markListenerXskmapRegistered(self: *SessionTable, listener_id: u64) !void {
        const listener = self.getListener(listener_id) orelse return error.BadFd;
        listener.markXskmapRegistered();
    }

    // 标记监听器的入站通道已就绪，可接收新连接
    pub fn markListenerIngressReady(self: *SessionTable, listener_id: u64) !void {
        const listener = self.getListener(listener_id) orelse return error.BadFd;
        listener.markIngressReady();
    }

    // 标记监听器运行时错误状态
    pub fn markListenerRuntimeError(self: *SessionTable, listener_id: u64, err: listener_mod.ListenerRuntimeError) !void {
        const listener = self.getListener(listener_id) orelse return error.BadFd;
        listener.markRuntimeError(err);
    }

    // 将已接受的连接入队到监听器的待接受队列，并标记监听器为脏
    pub fn queueAccept(self: *SessionTable, listener_id: u64, conn_id: u64) !void {
        const listener = self.getListener(listener_id) orelse return error.BadFd;
        std.log.debug("SESSION queueAccept listener={} conn={} port={} worker={}", .{ listener_id, conn_id, listener.port, listener.worker });
        try listener.enqueueAccept(conn_id);
        listener.accept_notify_pending = true;
        if (!listener.is_dirty) {
            try self.dirty_listeners.append(self.allocator, @intCast(listener_id));
            listener.is_dirty = true;
        }
    }

    // 从监听器的待接受队列中弹出一个已接受的连接
    pub fn accept(self: *SessionTable, listener_id: u64) ?u64 {
        const listener = self.getListener(listener_id) orelse return null;
        const conn_id = listener.acceptOne() orelse return null;
        if (listener.peekAccept() != null) {
            // 之前的 accept_ready 边沿可能已经发布
            // 并从 dirty_listeners 中移除。只要
            // backlog 中仍有连接就保留该边沿；否则没有后续 SYN 的监听器
            // 会永久搁置其余待处理 accept。
            listener.accept_notify_pending = true;
            if (!listener.is_dirty) {
                self.dirty_listeners.append(self.allocator, @intCast(listener_id)) catch |err| {
                    // 为诊断保留该值状态。下一次
                    // queueAccept 或显式重试路径可在分配
                    // 压力解除后发布它。
                    std.log.err("SESSION accept: failed to retain pending listener edge listener={} err={any}", .{ listener_id, err });
                    return conn_id;
                };
                listener.is_dirty = true;
            }
        }
        return conn_id;
    }

    pub fn notePendingReplay(self: *SessionTable, conn_id: u64, kind: conn_mod.PendingReplayKind) void {
        if (self.getConn(conn_id)) |conn| conn.markPendingReplay(kind);
    }

    /// 为完整 ABI 连接句柄（而非数组索引）记录事件。
    pub fn notePendingReplayForHandle(self: *SessionTable, conn_handle: u64, kind: conn_mod.DeliveryKind) void {
        if (self.getConnByHandle(conn_handle)) |conn| conn.noteDelivery(kind);
    }

    pub fn getConnByHandle(self: *SessionTable, conn_handle: u64) ?*conn_mod.Conn {
        return self.getConn(@import("zlstack_abi").Handle.decodeLocalId(conn_handle));
    }

    pub fn takePendingReplay(self: *SessionTable, conn_id: u64) ?conn_mod.PendingReplay {
        const conn = self.getConn(conn_id) orelse return null;
        return conn.takePendingReplay();
    }

    pub fn clearPendingReplay(self: *SessionTable, conn_id: u64) void {
        if (self.getConn(conn_id)) |conn| conn.clearPendingReplay();
    }

    pub fn clearPendingReplayForHandle(self: *SessionTable, conn_handle: u64) void {
        if (self.getConnByHandle(conn_handle)) |conn| conn.clearPendingReplay();
    }

    /// 以有界轮询方式访问可重试连接。
    pub fn forEachRetryable(self: *SessionTable, cursor: *usize, limit: usize, context: anytype, comptime callback: fn (@TypeOf(context), u64, *conn_mod.Conn) void) usize {
        if (limit == 0 or self.max_conns == 0) return 0;

        const MaskInt = std.DynamicBitSet.MaskInt;
        const masks = self.conn_in_use.unmanaged.masks;
        const mask_count = (self.max_conns + @bitSizeOf(MaskInt) - 1) / @bitSizeOf(MaskInt);
        const bits_per_mask: usize = @bitSizeOf(MaskInt);
        const max_conns = self.max_conns;

        var visited: usize = 0;
        var scanned: usize = 0;
        var start = cursor.* % max_conns;

        while (scanned < max_conns and visited < limit) {
            const mask_idx = start / bits_per_mask;
            if (mask_idx >= mask_count) {
                if (scanned >= max_conns) break;
                start = 0;
                continue;
            }
            var mask = masks[mask_idx];
            // 清除 start 之前的位（已扫描过）
            const bit_off = start % bits_per_mask;
            if (bit_off > 0) mask &= ~((@as(MaskInt, 1) << @as(std.math.Log2Int(MaskInt), @intCast(bit_off))) - 1);
            // 清除最后一个 mask 的 padding 位
            if (mask_idx == mask_count - 1) {
                const padding = mask_count * bits_per_mask - max_conns;
                if (padding > 0) mask &= ~((@as(MaskInt, 1) << @as(std.math.Log2Int(MaskInt), @intCast(bits_per_mask - padding))) - 1);
            }

            if (mask == 0) {
                // 当前 mask 无更多 set bit，跳到下一个 mask
                const step = bits_per_mask - bit_off;
                scanned += step;
                start = (mask_idx + 1) * bits_per_mask;
                if (start >= max_conns) {
                    if (scanned >= max_conns) break;
                    start = 0;
                }
                continue;
            }

            const bit = @ctz(mask);
            const idx = mask_idx * bits_per_mask + bit;
            const step = idx - start + 1;
            scanned += step;
            start = idx + 1;
            cursor.* = idx + 1;

            const conn = &self.conns[idx];
            if (conn.isRetryable()) {
                callback(context, idx, conn);
                visited += 1;
            }

            if (start >= max_conns) {
                if (scanned >= max_conns) break;
                start = 0;
            }
        }
        return visited;
    }

    pub fn retryCursor(self: *SessionTable) *usize {
        return &self.replay_cursor;
    }

    // 记录连接发送字节数
    pub fn noteSend(self: *SessionTable, conn_id: u64, n: usize) !void {
        const conn = self.getConn(conn_id) orelse return error.BadFd;
        conn.noteTx(n);
    }

    // 记录连接接收字节数
    pub fn noteRecv(self: *SessionTable, conn_id: u64, n: usize) !void {
        const conn = self.getConn(conn_id) orelse return error.BadFd;
        conn.noteRx(n);
    }

    // 标记连接为关闭状态
    pub fn closeConn(self: *SessionTable, conn_id: u64) !void {
        const conn = self.getConn(conn_id) orelse return error.BadFd;
        conn.markClosed();
        self.pushStale(@intCast(conn_id));
    }

    /// 挂入 stale 回收链表（幂等）（P1-PERF 2026-09-08）。
    /// 连接进入 closed 状态时调用一次；已挂链再次调用为 no-op。
    /// 由 SessionTable 持有锁的调用方（closeConn/reclaimClosedConns）调用。
    pub fn pushStale(self: *SessionTable, slot: u32) void {
        if (slot >= self.max_conns) return;
        if (!self.conn_in_use.isSet(@intCast(slot))) return;
        const conn = &self.conns[slot];
        if (conn.stale_linked) return;
        conn.stale_linked = true;
        conn.stale_next = 0xFFFFFFFF;
        conn.stale_prev = self.stale_tail;
        if (self.stale_tail != 0xFFFFFFFF) {
            self.conns[self.stale_tail].stale_next = slot;
        } else {
            self.stale_head = slot;
        }
        self.stale_tail = slot;
        self.stale_count += 1;
    }

    /// 从 stale 链表弹出链头槽位（不销毁连接）（P1-PERF 2026-09-08）。
    /// 返回 None 表示链表为空。
    pub fn popStale(self: *SessionTable) ?u32 {
        if (self.stale_head == 0xFFFFFFFF) return null;
        const slot = self.stale_head;
        const conn = &self.conns[slot];
        self.stale_head = conn.stale_next;
        if (self.stale_head != 0xFFFFFFFF) {
            self.conns[self.stale_head].stale_prev = 0xFFFFFFFF;
        } else {
            self.stale_tail = 0xFFFFFFFF;
        }
        conn.stale_next = 0xFFFFFFFF;
        conn.stale_prev = 0xFFFFFFFF;
        conn.stale_linked = false;
        self.stale_count -= 1;
        return slot;
    }

    /// 从 stale 链表移除指定槽位（幂等）（P1-PERF 2026-09-08）。
    pub fn unlinkStale(self: *SessionTable, slot: u32) void {
        if (slot >= self.max_conns) return;
        const conn = &self.conns[slot];
        if (!conn.stale_linked) return;
        const prev = conn.stale_prev;
        const next = conn.stale_next;
        if (prev != 0xFFFFFFFF) {
            self.conns[prev].stale_next = next;
        } else {
            self.stale_head = next;
        }
        if (next != 0xFFFFFFFF) {
            self.conns[next].stale_prev = prev;
        } else {
            self.stale_tail = prev;
        }
        conn.stale_prev = 0xFFFFFFFF;
        conn.stale_next = 0xFFFFFFFF;
        conn.stale_linked = false;
        self.stale_count -= 1;
    }

    // 销毁连接，解除 zlink 绑定并归还连接 ID 到空闲池
    pub fn destroyConn(self: *SessionTable, conn_id: u64) void {
        if (conn_id >= self.max_conns) return;
        if (!self.conn_in_use.isSet(@intCast(conn_id))) return;
        // P1-PERF: 销毁前必须从 stale 回收链表摘除，避免悬垂指针。
        self.unlinkStale(@intCast(conn_id));
        // 销毁是生命周期的终止边界。超时/恢复
        // 路径可能先于 zlink 发出 close 事件到达；应计入该
        // 隐式关闭，而非在槽位回收后让 conn_established - conn_close
        // 永久虚高。
        self.conns[conn_id].markClosed();
        self.unbindZlinkConn(conn_id);
        self.conn_in_use.unset(@intCast(conn_id));
        if (self.free_conn_top < self.max_conns) {
            self.free_conns[self.free_conn_top] = @intCast(conn_id);
            self.free_conn_top += 1;
        }
        pipeline.incConnDestroy();
    }

    // 销毁监听器，解除 zlink 绑定、移除端口映射并归还监听器 ID 到空闲池
    pub fn destroyListener(self: *SessionTable, listener_id: u64) void {
        if (listener_id >= self.max_listeners or !self.listener_in_use.isSet(@intCast(listener_id))) return;
        self.unbindZlinkListener(listener_id);
        const port = self.listeners[listener_id].port;
        _ = self.listener_by_port.remove(port);
        self.listeners[listener_id].deinit();
        self.listener_in_use.unset(@intCast(listener_id));
        self.free_listeners[self.free_listener_top] = @intCast(listener_id);
        self.free_listener_top += 1;
    }

    test "session: session table rejects duplicate active listener port" {
        var table = try SessionTable.init(std.testing.allocator);
        defer table.deinit();
        const first = try table.createListener(8080, 1);
        try std.testing.expect(table.activateListener(first));
        try std.testing.expectError(error.AddressInUse, table.createListener(8080, 2));
        table.destroyListener(first);
        const second = try table.createListener(8080, 2);
        try std.testing.expect(table.activateListener(second));
    }

    test "session: session table reclaims closed connections incrementally" {
        var table = try SessionTable.init(std.testing.allocator);
        defer table.deinit();
        const conn = try table.createConn(1, 0);
        try table.closeConn(conn);
        table.gc();
        try std.testing.expect(table.getConn(conn) == null);
        try std.testing.expectEqual(@as(usize, table.max_conns), table.free_conn_top);
    }

    test "session: stale list maintains O(1) FIFO and unlinks on destroy (Task3)" {
        var table = try SessionTable.init(std.testing.allocator);
        defer table.deinit();
        const c1 = try table.createConn(1, 0);
        const c2 = try table.createConn(2, 0);
        const c3 = try table.createConn(3, 0);
        try table.closeConn(c1);
        try table.closeConn(c2);
        try std.testing.expectEqual(@as(usize, 2), table.stale_count);
        // FIFO: 链头顺序 c1 → c2
        try std.testing.expectEqual(@as(u32, @intCast(c1)), table.popStale().?);
        try std.testing.expectEqual(@as(usize, 1), table.stale_count);
        // destroy 已 in-list 的连接必须自动摘链
        try table.closeConn(c3);
        try std.testing.expectEqual(@as(usize, 2), table.stale_count);
        table.destroyConn(c2);
        try std.testing.expectEqual(@as(usize, 1), table.stale_count);
        // 剩余链头应为 c3（c2 已被 destroy 摘除）
        try std.testing.expectEqual(@as(u32, @intCast(c3)), table.popStale().?);
        try std.testing.expect(table.popStale() == null);
        try std.testing.expectEqual(@as(usize, 0), table.stale_count);
    }

    // 推送一个完成事件到完成队列
    pub fn pushCompletion(self: *SessionTable, ev: completion.Completion) !void {
        try self.completions.push(ev);
        if (ev.typ == .recv_ready or ev.typ == .connected or ev.typ == .accept_ready) {
            std.log.debug("SESSION pushCompletion typ={any} conn_id={any} listener_id={any} depth={}", .{
                ev.typ,
                ev.conn_id,
                ev.listener_id,
                self.completionDepth(),
            });
        }
    }

    // 批量推送完成事件到完成队列
    pub fn pushCompletionBatch(self: *SessionTable, evs: []const completion.Completion) !void {
        try self.completions.pushBatch(evs);
    }

    /// §12.76: 空 dirty_listeners 快路径（publishAndDrainInExecution 每轮调用）。
    pub inline fn hasDirtyListeners(self: *const SessionTable) bool {
        return self.dirty_listeners.items.len != 0;
    }

    // 完成事件在 ABI 边界合成，而非由数据面发出。
    // 发布待处理的完成事件，遍历脏监听器列表并推送 accept_ready 事件
    pub fn publishPending(self: *SessionTable, budget: usize) !usize {
        var published: usize = 0;
        var idx: usize = 0;

        while (idx < self.dirty_listeners.items.len and published < budget) {
            const listener_id = self.dirty_listeners.items[idx];
            const listener = self.getListener(listener_id) orelse {
                idx += 1;
                continue;
            };

            if (listener.accept_notify_pending and listener.peekAccept() != null) {
                try self.pushCompletion(.{
                    .typ = .accept_ready,
                    .worker = listener.worker,
                    .listener_id = listener_id,
                    .conn_id = null,
                });
                listener.accept_notify_pending = false;
                published += 1;
            }

            listener.is_dirty = false;
            idx += 1;
        }

        if (idx > 0) {
            const remaining = self.dirty_listeners.items.len - idx;
            if (remaining > 0) {
                std.mem.copyForwards(u32, self.dirty_listeners.items[0..remaining], self.dirty_listeners.items[idx..]);
            }
            self.dirty_listeners.items.len = remaining;
        }

        return published;
    }

    // 从完成队列弹出一个完成事件
    pub fn popCompletion(self: *SessionTable) ?completion.Completion {
        return self.completions.pop();
    }

    // 从完成队列批量弹出完成事件到输出缓冲区
    pub fn popCompletionBatch(self: *SessionTable, out: []completion.Completion) usize {
        return self.completions.popBatch(out);
    }

    // 获取完成队列的待处理事件数（边缘触发）
    pub fn edgePendingDepth(self: *const SessionTable) usize {
        return self.completions.len();
    }

    // 获取完成队列的待处理事件数
    pub fn pendingDepth(self: *const SessionTable) usize {
        return self.edgePendingDepth();
    }

    // 获取完成队列深度（用于调试和监控）
    pub fn completionDepth(self: *const SessionTable) usize {
        return self.completions.len();
    }

    /// 无锁判断是否有待处理完成事件（供每轮门控，避免 len() 的互斥锁）。
    pub fn hasPendingCompletions(self: *const SessionTable) bool {
        return self.completions.hasPending();
    }

    // 统计当前活跃连接数
    pub fn countConns(self: *const SessionTable) usize {
        return self.max_conns - self.free_conn_top;
    }

    // 统计当前活跃监听器数
    pub fn countListeners(self: *const SessionTable) usize {
        return self.max_listeners - self.free_listener_top;
    }

    // 检查监听器 ID 是否有效且正在使用
    pub fn containsListener(self: *const SessionTable, listener_id: u64) bool {
        if (listener_id >= self.max_listeners) return false;
        return self.listener_in_use.isSet(@intCast(listener_id));
    }

    // 检查连接 ID 是否有效且正在使用
    pub fn containsConn(self: *const SessionTable, conn_id: u64) bool {
        if (conn_id >= self.max_conns) return false;
        return self.conn_in_use.isSet(@intCast(conn_id));
    }
};
