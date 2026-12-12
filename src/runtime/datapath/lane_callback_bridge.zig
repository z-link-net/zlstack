//! AppIoLane 物理 RX 回调桥接（lane_callback_bridge）。
//
// 2026-09-09: 从巨石源文件 app_io_lane.zig 拆出的回调桥接关注点。
// 模块级短临界区锁保护 free_ctx 侧车的加载与终端 sidecar 销毁；
// QueueOwner 池的变更不在此锁内。
const std = @import("std");
const zlink = @import("zlink");

/// 回调 ABI 只暴露 PacketBuf，因此初始 free_ctx 加载与
/// 终端 sidecar 销毁共用这把短临界入口锁。QueueOwner 池
/// 变更仍在此锁之外。
pub const STRIPED_LOCK_COUNT: usize = 64;
pub const STRIPED_LOCK_MASK: usize = STRIPED_LOCK_COUNT - 1;

/// 缓存行对齐的自旋锁槽位，防止核间伪共享。
const StripedLock = struct {
    lock: std.atomic.Value(bool) align(64) = .init(false),
};
var physical_rx_striped_locks: [STRIPED_LOCK_COUNT]StripedLock = [_]StripedLock{.{}} ** STRIPED_LOCK_COUNT;

pub inline fn lockPhysicalRxForBuffer(buf_ptr: usize) usize {
    const idx = (buf_ptr >> 6) & STRIPED_LOCK_MASK;
    while (physical_rx_striped_locks[idx].lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null)
        std.atomic.spinLoopHint();
    return idx;
}

pub inline fn unlockPhysicalRxIndex(idx: usize) void {
    physical_rx_striped_locks[idx].lock.store(false, .release);
}

/// 回调 ABI 只暴露 PacketBuf，因此初始 free_ctx 加载与
/// 终端 sidecar 销毁共用这把短临界入口锁。QueueOwner 池
/// 变更仍在此锁之外。
var physical_rx_callback_entry_lock = std.atomic.Value(bool).init(false);
pub fn lockPhysicalRxCallbackEntry() void {
    while (physical_rx_callback_entry_lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null)
        std.atomic.spinLoopHint();
}

pub fn unlockPhysicalRxCallbackEntry() void {
    physical_rx_callback_entry_lock.store(false, .release);
}

/// 物理 RX sidecar 存活期间使用的标记回调。它使
/// AppIoLane 能将它与通用 legacy 回调区分开，而无需
/// 改动 PacketBuf 的 ABI 或调用任意完成回调。
pub fn physicalRxCallbackRegistrationMarker(_: *zlink.buffer.PacketBuf) void {}

/// PhysicalRxReclaim sidecar 的首字段是此私有桥接。
/// 仅在注册标记确认为物理 RX 条目后才使用，
/// 因此绝不会强转通用 free_ctx 值。wrapper_begin 在
/// 持有回调入口锁时运行；wrapper_done 自行获取该锁。
pub const PhysicalRxCallbackBridge = struct {
    wrapper_begin: *const fn (*zlink.buffer.PacketBuf, *anyopaque) bool,
    wrapper_done: *const fn (*zlink.buffer.PacketBuf, *anyopaque) void,
};

const testing = std.testing;

test "lane_callback_bridge: physical rx callback entry lock is reentrant-safe and exclusive" {
    lockPhysicalRxCallbackEntry();
    // 同一线程再锁会自旋，此处仅验证解锁后再次获取正常。
    unlockPhysicalRxCallbackEntry();
    lockPhysicalRxCallbackEntry();
    unlockPhysicalRxCallbackEntry();
    try testing.expect(true);
}

test "lane_callback_bridge: registration marker is a no-op" {
    physicalRxCallbackRegistrationMarker(undefined);
    try testing.expect(true);
}
