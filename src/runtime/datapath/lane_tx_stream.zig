//! AppRuntimeWorker TX 流（lane_tx_stream）。
//
// 2026-09-09: 从巨石源文件 app_runtime_worker.zig 拆出的 TX 流
// 关注点。物理 TX 提交（engine TX ring → backend）与借出 chunk 直提在
// tx_egress.zig（含 drainLentTx/直接 UMEM 借出）；本模块承载 lane
// 侧 TX completion 回调（NIC completion → QueueOwner 收缩），并重导出
// tx_egress 的 TX 流入口，使 app_runtime_worker 的 TX 委托统一经本模块路由。
const std = @import("std");
const zlink = @import("zlink");
const worker_mod = @import("../app/app_runtime_worker.zig");
const AppRuntimeWorker = worker_mod.AppRuntimeWorker;
const tx_egress = @import("tx_egress.zig");
const lent_tx_mod = @import("lent_tx_queue.zig");

/// TX completion 回调：NIC completion ring 收缩后，把完成事件交给
/// QueueOwner 的 completeTxPacket（池回收/TX region 归还）。
/// 跨 core 调用（任意 IO worker/backend 线程），不允许触碰 shard 本地状态。
pub fn txCompletionCallback(pkt: *zlink.buffer.PacketBuf) void {
    const rt = @import("../core/init.zig").getOrNull() orelse return;
    const queue_id: usize = pkt.lease_queue;
    if (queue_id >= rt.shards.len) {
        if (rt.shards[0].protocolEngine()) |engine| engine.pool.free(pkt);
        return;
    }
    if (rt.shards[queue_id].queue_runtime) |queue_runtime| {
        queue_runtime.completeTxPacket(queue_runtime.ownerId(), pkt) catch |err| {
            if (err != error.UnknownBuffer) {
                std.log.err("txCompletionCallback: complete TX failed queue={} buffer={} err={}", .{ queue_id, @as(u32, @truncate(@intFromPtr(pkt))), err });
            }
        };
    }
}

// ============================================================================
// TX 流委托（engine TX ring → backend / 借出 chunk 直提）
// ============================================================================
// 保持单一事实来源在 tx_egress.zig；此处命名化 lane_tx_stream 路由。

pub const drainTypedTxDescriptors = tx_egress.drainTypedTxDescriptors;
pub const flushEngineTx = tx_egress.flushEngineTx;
pub const sendTxBatch = tx_egress.sendTxBatch;
pub const purgePendingEngineTx = tx_egress.purgePendingEngineTx;
pub const pendingEngineTxCount = tx_egress.pendingEngineTxCount;
pub const retainPendingTxEnvelope = tx_egress.retainPendingTxEnvelope;
pub const pendingTxEnvelopeHint = tx_egress.pendingTxEnvelopeHint;
pub const retryPendingTxEnvelopes = tx_egress.retryPendingTxEnvelopes;
pub const popPendingTxEnvelope = tx_egress.popPendingTxEnvelope;
pub const drainLentTx = tx_egress.drainLentTx;
pub const refreshTxBindingCapability = tx_egress.refreshTxBindingCapability;
pub const LentTxItem = lent_tx_mod.LentTxItem;
pub const LentTxMailbox = lent_tx_mod.LentTxMailbox;
