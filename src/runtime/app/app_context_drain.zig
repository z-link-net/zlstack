//! AppContext 排空辅助：从 app_context.zig 拆出的完成事件与数据弹出逻辑。
//! 从 app_context.zig 拆分：primary/deferred completion 弹出、runtime data
//! 弹出、runtime RX 事件深度、runtime data 投递开始、packet 快照。
const std = @import("std");
const completion = @import("../../core/completion.zig");
const PacketBuf = @import("zlink").buffer.PacketBuf;
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;
const app_context_mod = @import("app_context.zig");
const AppContext = app_context_mod.AppContext;
const RuntimeDataItem = AppContext.RuntimeDataItem;

/// 只弹出主 completion 队列。延迟记录保持独立，
/// 使 UDS worker 能对无关事件取得进展。
pub fn popPrimaryCompletion(self: *AppContext) ?completion.Completion {
    return self.completion_queue.pop() orelse null;
}
/// 只弹出延迟 completion FIFO。UDS 排空借此
/// 检查可重试事件，而不让一条阻塞记录掩盖较新的
/// 主 completion（如 accept_ready）。
pub fn popDeferredCompletion(self: *AppContext) ?completion.Completion {
    self.deferred_completion_lock.lock();
    if (self.deferred_completion) |event| {
        self.deferred_completion = null;
        self.deferred_completion_lock.unlock();
        return event;
    }
    if (self.deferred_completion_count > 0) {
        const event = self.deferred_completion_backlog[self.deferred_completion_head];
        self.deferred_completion_head = (self.deferred_completion_head + 1) % self.deferred_completion_backlog.len;
        self.deferred_completion_count -= 1;
        self.deferred_completion_lock.unlock();
        return event;
    }
    self.deferred_completion_lock.unlock();
    return null;
}
pub fn popRuntimeData(self: *AppContext) ?RuntimeDataItem {
    self.deferred_runtime_data_lock.lock();
    if (self.deferred_runtime_data_count > 0) {
        const item = self.deferred_runtime_data_backlog[self.deferred_runtime_data_head];
        self.deferred_runtime_data_head = (self.deferred_runtime_data_head + 1) % self.deferred_runtime_data_backlog.len;
        self.deferred_runtime_data_count -= 1;
        self.deferred_runtime_data_lock.unlock();
        return item;
    }
    self.deferred_runtime_data_lock.unlock();
    return self.runtime_data_queue.pop() orelse null;
}
pub fn runtimeRxEventDepth(self: *AppContext) usize {
    var total: usize = 0;
    for (self.shard_rx_events) |srx| {
        // 免锁近似深度:deferred_count_atomic 与 count 在锁内同点位更新,
        // 读数仅用于待处理探测;真正的 pop 仍在锁内完成。
        total += srx.deferred_count_atomic.load(.acquire) + srx.queue.len();
    }
    return total;
}
pub fn runtimeRxEventDepthForShard(self: *AppContext, shard_index: usize) usize {
    if (shard_index >= self.shard_rx_events.len) return 0;
    const srx = self.shard_rx_events[shard_index];
    return srx.deferred_count_atomic.load(.acquire) + srx.queue.len();
}
/// 为一次 UDS 投递尝试认领一个已入队项。重复项会被
/// 消费而不触碰其 PacketBuf，因此较早的释放不会
/// 改动或释放同一池槽的后续占用者。
pub fn beginRuntimeDataDelivery(self: *AppContext, lease_id: u64) bool {
    if (lease_id == 0) return true;
    self.runtime_lease_lock.lock();
    defer self.runtime_lease_lock.unlock();
    const state = self.runtime_lease_states.getPtr(lease_id) orelse return false;
    if (state.* != .queued) {
        _ = self.path_runtime_lease_duplicates.fetchAdd(1, .monotonic);
        return false;
    }
    state.* = .delivering;
    return true;
}
pub fn snapshotRuntimePacket(self: *const AppContext, packet: *PacketBuf) RuntimeDataItem {
    return .{
        .event = undefined,
        .lease = .{ .runtime = self.stack_runtime.runtimeHandle(), .packet = packet, .lease_id = packet.lease_id },
        .enqueued_ns = monotonicNowNs(),
        .packet_identity = @intFromPtr(packet),
        .buf_identity = @intFromPtr(packet.buf_addr),
        .enqueued_refcnt = packet.refcnt,
        .enqueued_data_off = packet.data_off,
        .enqueued_data_len = packet.data_len,
        .enqueued_buf_len = packet.buf_len,
    };
}

/// 分片 RX 事件入队（快路径免锁队列；溢出进锁内 deferred 环）。
pub fn pushShardRxEvent(self: *AppContext, shard_index: usize, event: completion.Completion) bool {
    if (shard_index >= self.shard_rx_events.len) return false;
    const srx = self.shard_rx_events[shard_index];
    if (srx.queue.push(event)) return true;
    srx.lock.lock();
    defer srx.lock.unlock();
    if (srx.count < srx.deferred.len) {
        srx.deferred[srx.tail] = event;
        srx.tail = (srx.tail + 1) % srx.deferred.len;
        srx.count += 1;
        srx.deferred_count_atomic.store(srx.count, .release);
        return true;
    }
    // 绝不将此事件送回 UDS 路径：那会使外部线程再次改动
    // App Engine 池。
    std.log.err("App Runtime recv event backlog full app_id={} shard={} conn_id={}", .{ self.app_id, shard_index, event.conn_id orelse 0 });
    return false;
}

/// 分片 RX 事件出队（快路径免锁队列；deferred 非空才取锁）。
pub fn popRuntimeRxEventForShard(self: *AppContext, shard_index: usize) ?completion.Completion {
    if (shard_index >= self.shard_rx_events.len) return null;
    const srx = self.shard_rx_events[shard_index];
    if (srx.deferred_count_atomic.load(.acquire) > 0) {
        srx.lock.lock();
        if (srx.count > 0) {
            const event = srx.deferred[srx.head];
            srx.head = (srx.head + 1) % srx.deferred.len;
            srx.count -= 1;
            srx.deferred_count_atomic.store(srx.count, .release);
            srx.lock.unlock();
            return event;
        }
        srx.lock.unlock();
    }
    return srx.queue.pop() orelse null;
}
