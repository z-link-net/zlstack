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
        srx.lock.lock();
        const deferred = srx.count;
        srx.lock.unlock();
        total += deferred + srx.queue.len();
    }
    return total;
}
pub fn runtimeRxEventDepthForShard(self: *AppContext, shard_index: usize) usize {
    if (shard_index >= self.shard_rx_events.len) return 0;
    const srx = self.shard_rx_events[shard_index];
    srx.lock.lock();
    const deferred = srx.count;
    srx.lock.unlock();
    return deferred + srx.queue.len();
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
