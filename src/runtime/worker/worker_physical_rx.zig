//! 物理 RX 回收（worker_physical_rx）
//! 从 app_runtime_worker.zig 拆分：物理 RX 回收生命周期、
//! 隔离/重试与退役回收。
const std = @import("std");
const physical_rx_reclaim = @import("../datapath/physical_rx_reclaim.zig");
const AppRuntimeWorker = @import("../app/app_runtime_worker.zig").AppRuntimeWorker;
const PhysicalRxReclaim = physical_rx_reclaim.PhysicalRxReclaim;

pub fn enterPhysicalExecution(self: *AppRuntimeWorker) !bool {
    if (self.runtime_context.executionDepth() != 0) {
        if (self.runtime_context.executionOwner() != self.worker_id)
            return error.ExecutionOwnerMismatch;
        if (!self.runtime_context.executionThreadOwnsCurrent())
            return error.ExecutionOwnerBusy;
        return false;
    }
    const mode = self.selectedExecutionMode();
    try self.runtime_context.ensureExecutionOwner(self.worker_id, mode);
    try self.runtime_context.enterExecution(self.worker_id, mode);
    return true;
}

pub fn appendRetiredPhysicalRxLocked(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    physical_rx_reclaim.appendRetiredPhysicalRxLocked(self, work);
}

pub fn reapRetiredPhysicalRxLocked(self: *AppRuntimeWorker) void {
    physical_rx_reclaim.reapRetiredPhysicalRxLocked(self);
}

pub fn reapRetiredPhysicalRx(self: *AppRuntimeWorker) void {
    physical_rx_reclaim.reapRetiredPhysicalRx(self);
}

pub fn finishPhysicalRxReclaimLocked(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) bool {
    return physical_rx_reclaim.finishPhysicalRxReclaimLocked(self, work);
}

pub fn finishPhysicalRxReclaim(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    physical_rx_reclaim.finishPhysicalRxReclaim(self, work);
}

pub fn quarantinePhysicalRxReclaimLocked(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    physical_rx_reclaim.quarantinePhysicalRxReclaimLocked(self, work);
}

pub fn quarantinePhysicalRxReclaim(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) void {
    physical_rx_reclaim.quarantinePhysicalRxReclaim(self, work);
}

/// 仅在记录的 QueueOwner 上重试隔离工作。当记录的 engine/owner
/// 见证恢复且 PacketBuf 仍指向该精确边车时，
/// 重试才符合条件。零引用报文
/// 的物理回收已完成；它会在不触碰当前占用者的情况下退役，
/// 而正引用报文会返回正常的
/// QueueOwner 回收状态机。
pub fn retryQuarantinedPhysicalRx(self: *AppRuntimeWorker) void {
    physical_rx_reclaim.retryQuarantinedPhysicalRx(self);
}

pub fn destroyRetiredPhysicalRx(self: *AppRuntimeWorker) void {
    physical_rx_reclaim.destroyRetiredPhysicalRx(self);
}

pub fn processPhysicalRxWork(self: *AppRuntimeWorker, work: *PhysicalRxReclaim) bool {
    return physical_rx_reclaim.processPhysicalRxWork(self, work);
}

pub fn processPendingPhysicalRx(self: *AppRuntimeWorker) void {
    physical_rx_reclaim.processPendingPhysicalRx(self);
}
