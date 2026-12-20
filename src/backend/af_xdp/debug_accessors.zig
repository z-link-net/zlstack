//! AF_XDP 诊断与状态访问器（debug_accessors）
//! 从 af_xdp/main.zig 拆分：debug/telemetry/queue/ring 状态查询与就绪判定。
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const debug = @import("debug.zig");
const counters = @import("counters.zig");
const telemetry_mod = @import("telemetry.zig");
const sim = @import("sim.zig");
const types_mod = @import("types.zig");
const zlink = @import("zlink");

const main = @import("main.zig");
const RealCtx = types_mod.RealCtx;
const MAX_QUEUES = types_mod.MAX_QUEUES;
const QueueTelemetry = types_mod.QueueTelemetry;

pub fn debugCtx() *RealCtx {
    if (main.current_ctx) |ctx| return ctx;
    for (main.real_contexts[0..]) |*ctx| {
        if (ctx.bind_ok or ctx.xsk_fd != null) return ctx;
    }
    return &main.real_contexts[0];
}

pub fn debugStageName() []const u8 {
    return debug.debugStageName();
}

pub fn debugWakeupCount() usize {
    return main.wakeup_count;
}

pub fn debugRxSeenPackets() usize {
    return counters.rx_seen_packets.load(.monotonic);
}

pub fn debugHasOpenXsk() bool {
    return isDataPlaneReady();
}

pub fn debugQueue() u32 {
    const ctx = debugCtx();
    return ctx.queue;
}

pub fn debugUmemBytes() usize {
    const ctx = debugCtx();
    return ctx.umem_bytes;
}

pub fn debugUmemAllocated() bool {
    const ctx = debugCtx();
    return ctx.umem_mem != null;
}

pub fn debugRxRingReady() bool {
    const ctx = debugCtx();
    return ctx.rx_ring != null;
}

pub fn debugTxRingReady() bool {
    const ctx = debugCtx();
    return ctx.tx_ring != null;
}

pub fn debugRxEntries() u32 {
    const ctx = debugCtx();
    return ctx.rx_entries;
}

pub fn debugTxEntries() u32 {
    const ctx = debugCtx();
    return ctx.tx_entries;
}

pub fn debugPollFdCalls() usize {
    const ctx = debugCtx();
    return ctx.poll_fd_calls;
}

pub fn debugPollFdLastErrno() u16 {
    const ctx = debugCtx();
    return ctx.poll_fd_last_errno;
}

pub fn debugNeedWakeup() bool {
    const ctx = debugCtx();
    if (debug.init_stage.load(.acquire) == .sim_ready) return sim.sim_need_wakeup.load(.acquire);
    if (ctx.fill_ring) |fill| return (fill.flags.* & 1) != 0;
    return false;
}

pub const debugTxCopyTelemetry = telemetry_mod.debugTxCopyTelemetry;

pub fn debugQueueTelemetry(queue_id: u32) QueueTelemetry {
    return telemetry_mod.debugQueueTelemetry(main.real_contexts, queue_id);
}

pub fn debugPollCalls() u64 {
    return counters.g_poll_calls.load(.monotonic);
}

pub fn debugPollWakeCount() u64 {
    return counters.g_poll_wake_count.load(.monotonic);
}

pub fn debugEmptyWakeupCount() u64 {
    return counters.g_empty_wakeup_count.load(.monotonic);
}

pub fn debugDropCount() u64 {
    return counters.g_drop_count.load(.monotonic);
}

pub const BackendDebugSnapshot = telemetry_mod.BackendDebugSnapshot;
pub const debugBackendSnapshot = telemetry_mod.debugBackendSnapshot;
pub const AfXdpQueueSnapshot = telemetry_mod.AfXdpQueueSnapshot;

pub fn queueSnapshot(queue_id: u32) ?AfXdpQueueSnapshot {
    return telemetry_mod.queueSnapshot(main.real_contexts, queue_id);
}

pub fn debugFillLevel() usize {
    const ctx = debugCtx();
    if (debug.init_stage.load(.acquire) == .sim_ready) return sim.sim_fill_level.load(.acquire);
    if (ctx.fill_ring) |fill| {
        const prod = @atomicLoad(u32, fill.producer, .acquire);
        const cons = fill.consumer.*;
        const level = prod -% cons;
        std.log.info("debugFillLevel: producer={} consumer={} level={} mask={}", .{ prod, cons, level, fill.mask });
        return level;
    }
    return 0;
}

pub fn debugCompLevel() usize {
    const ctx = debugCtx();
    if (debug.init_stage.load(.acquire) == .sim_ready) return sim.sim_comp_level.load(.acquire);
    if (ctx.comp_ring) |comp| {
        const prod = @atomicLoad(u32, comp.producer, .acquire);
        const cons = comp.consumer.*;
        return prod -% cons;
    }
    return 0;
}

pub fn debugRxDropped() usize {
    return debug.debugRxDropped();
}

pub fn debugTxInvalid() usize {
    return debug.debugTxInvalid();
}

pub fn debugIfindex() u32 {
    const ctx = debugCtx();
    return ctx.ifindex;
}

pub fn debugBindAttempted() bool {
    const ctx = debugCtx();
    return ctx.bind_attempted;
}

pub fn debugBindOk() bool {
    return isDataPlaneReady();
}

pub fn debugMapRegistered() bool {
    return isDataPlaneReady();
}

pub fn debugBindLastErrno() u16 {
    const ctx = debugCtx();
    return ctx.bind_last_errno;
}

pub fn debugBindLastFlags() u16 {
    const ctx = debugCtx();
    return ctx.bind_last_flags;
}

pub fn debugBindCalls() u32 {
    const ctx = debugCtx();
    return ctx.bind_calls;
}

pub fn debugXskFd() i32 {
    const ctx = debugCtx();
    return ctx.xsk_fd orelse -1;
}

pub fn isDataPlaneReady() bool {
    if (debug.init_stage.load(.acquire) != .real_ready) return false;
    const queue_count = bootstrap.config().af_xdp_queue_count;
    if (queue_count == 0 or queue_count > MAX_QUEUES) return false;
    const base_queue = bootstrap.config().af_xdp_queue;
    if (base_queue >= MAX_QUEUES or queue_count > MAX_QUEUES - base_queue) return false;
    const start: usize = @intCast(base_queue);
    const end: usize = start + @as(usize, @intCast(queue_count));
    for (main.real_contexts[start..end]) |*ctx| {
        if (!ctx.bind_ok or !ctx.map_registered) return false;
    }
    return true;
}

pub fn waitForDataPlaneReady(timeout_ms: u32) bool {
    const deadline = monotonicNowMs() + timeout_ms;
    while (monotonicNowMs() < deadline) {
        if (isDataPlaneReady()) return true;
        var req = std.os.linux.timespec{ .sec = 0, .nsec = 50 * 1000 * 1000 };
        _ = std.os.linux.nanosleep(&req, null);
    }
    return isDataPlaneReady();
}

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
const monotonicNowMs = @import("../../common/util.zig").monotonicNowMs;

pub fn isProtectedFd(fd: i32) bool {
    if (main.current_ctx) |ctx| {
        if (ctx.xsk_fd) |xfd| {
            return xfd == fd;
        }
    }
    return false;
}
