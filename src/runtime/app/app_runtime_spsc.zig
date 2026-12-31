//! AppRuntime 的 SPSC RX 路径。
//! 从 app_runtime.zig 拆分：per-source SPSC RX reserve/commit/cancel/pop、
//! source detach/restore 记录、accounting 与诊断。
const std = @import("std");
const rx_envelope = @import("../../io/rx_envelope.zig");
const runtime_lanes = @import("app_runtime_lanes.zig");
const queue_runtime = @import("app_io_lane.zig");
const AppRuntime = @import("app_runtime.zig").AppRuntime;

pub fn reserveRxEnvelope(self: *AppRuntime, source: *queue_runtime.AppIoLane) !?runtime_lanes.AppRuntimeBackendBindings.RxReservation {
    return self.lanes.reserveRx(source);
}

pub fn reserveRxEnvelopeToShard(self: *AppRuntime, shard_index: usize, source: *queue_runtime.AppIoLane) !?runtime_lanes.AppRuntimeBackendBindings.RxReservation {
    return self.lanes.reserveRxForShard(shard_index, source);
}

pub fn commitReservedRx(
    self: *AppRuntime,
    reservation: runtime_lanes.AppRuntimeBackendBindings.RxReservation,
    envelope: *const rx_envelope.RxEnvelope,
) !void {
    return self.lanes.commitRx(reservation, envelope);
}

pub fn cancelReservedRx(self: *AppRuntime, reservation: runtime_lanes.AppRuntimeBackendBindings.RxReservation) !void {
    return self.lanes.cancelRx(reservation);
}

pub fn recordRxSpscSourceDetach(self: *AppRuntime, source: *queue_runtime.AppIoLane) void {
    self.lanes.recordRxSpscSourceDetach(source);
}

pub fn recordRxSpscSourceDetachForShard(self: *AppRuntime, shard_index: usize, source: *queue_runtime.AppIoLane) void {
    self.lanes.recordRxSpscSourceDetachForShard(shard_index, source);
}

pub fn recordRxSpscSourceRestore(self: *AppRuntime, source: *queue_runtime.AppIoLane) void {
    self.lanes.recordRxSpscSourceRestore(source);
}

pub fn recordRxSpscSourceRestoreForShard(self: *AppRuntime, shard_index: usize, source: *queue_runtime.AppIoLane) void {
    self.lanes.recordRxSpscSourceRestoreForShard(shard_index, source);
}

pub fn recordRxSpscRecoveryRequired(self: *AppRuntime, source: *queue_runtime.AppIoLane) void {
    self.lanes.recordRxSpscRecoveryRequired(source);
}

pub fn recordRxSpscRecoveryRequiredForShard(self: *AppRuntime, shard_index: usize, source: *queue_runtime.AppIoLane) void {
    self.lanes.recordRxSpscRecoveryRequiredForShard(shard_index, source);
}

pub fn popReservedRx(self: *AppRuntime, cursor: *usize) ?runtime_lanes.AppRuntimeBackendBindings.SpscPop {
    return self.lanes.popRxSpsc(cursor);
}

pub fn popReservedRxForShard(self: *AppRuntime, shard_index: usize, cursor: *usize) ?runtime_lanes.AppRuntimeBackendBindings.SpscPop {
    return self.lanes.popRxSpscForShard(shard_index, cursor);
}

pub fn rxSpscAccounting(self: *const AppRuntime) runtime_lanes.AppRuntimeBackendBindings.SpscAccounting {
    return self.lanes.rxSpscAccounting();
}

pub fn copyRxSpscDiagnostics(
    self: *const AppRuntime,
    out: []runtime_lanes.AppRuntimeBackendBindings.SpscLaneDiagnostic,
) runtime_lanes.AppRuntimeBackendBindings.SpscScheduleSnapshot {
    return self.lanes.copyRxSpscDiagnostics(out);
}
