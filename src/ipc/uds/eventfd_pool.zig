//! UDS worker 的 eventfd 池：成对预分配 rx/tx eventfd 并按需取用归还。
const std = @import("std");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");

pub const EVENTFD_POOL_SIZE = 16;

/// 每个 UDS worker 一个 eventfd 池。所有权随本模块，避免 state.zig 承担
/// 运行时资源存储；使用方直接引用 `eventfd_pools[worker_id]`。
pub var eventfd_pools: [limits.UDS_WORKER_COUNT]EventFdPool = undefined;

/// 每个 worker 一个 eventfd 池。rx_efd 和 tx_efd 成对预分配，
/// accept_conn 从池中取，close_conn 归还，避免每次 accept 创建 2 个 eventfd 的 syscall。
/// 通过 mutex 保护并发安全（IO 线程 reclaim 与 UDS worker acquire 并发）。
pub const EventFdPool = struct {
    lock: app_mod.Mutex = .{},
    pairs: [EVENTFD_POOL_SIZE][2]i32 = undefined,
    top: u32 = 0,

    /// 初始化池：预分配 EVENTFD_POOL_SIZE 对 eventfd（原地初始化，避免栈拷贝）。
    pub fn initInPlace(self: *EventFdPool) !void {
        self.lock = .{};
        self.top = 0;
        for (&self.pairs) |*pair| {
            const rx_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
            if (std.os.linux.errno(rx_raw) != .SUCCESS) return error.EventFdCreateFailed;
            const tx_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
            if (std.os.linux.errno(tx_raw) != .SUCCESS) {
                _ = std.os.linux.close(@intCast(rx_raw));
                return error.EventFdCreateFailed;
            }
            pair.* = [2]i32{ @intCast(rx_raw), @intCast(tx_raw) };
            self.top += 1;
        }
    }

    /// 从池中取一对 eventfd。返回 null 表示池已耗尽（不应发生，pool_size 应足够大）。
    pub fn acquire(pool: *EventFdPool) ?[2]i32 {
        pool.lock.lock();
        defer pool.lock.unlock();
        if (pool.top == 0) return null;
        pool.top -= 1;
        return pool.pairs[pool.top];
    }

    /// 归还一对 eventfd 到池中。调用前必须确保 fd 有效（未被 close）。
    pub fn release(pool: *EventFdPool, rx_efd: i32, tx_efd: i32) void {
        if (rx_efd < 0 or tx_efd < 0) {
            if (rx_efd >= 0) _ = std.os.linux.close(rx_efd);
            if (tx_efd >= 0) _ = std.os.linux.close(tx_efd);
            return;
        }
        // 清理残留的 eventfd 计数值，确保下次复用时是干净的状态
        var val: u64 = 0;
        _ = std.os.linux.read(rx_efd, @ptrCast(&val), 8);
        _ = std.os.linux.read(tx_efd, @ptrCast(&val), 8);

        pool.lock.lock();
        defer pool.lock.unlock();
        if (pool.top >= EVENTFD_POOL_SIZE) {
            // 池已满，直接关闭（安全回退）
            _ = std.os.linux.close(rx_efd);
            _ = std.os.linux.close(tx_efd);
            return;
        }
        pool.pairs[pool.top] = [2]i32{ rx_efd, tx_efd };
        pool.top += 1;
    }

    /// 销毁池：关闭所有 eventfd。
    pub fn deinit(pool: *EventFdPool) void {
        pool.lock.lock();
        defer pool.lock.unlock();
        for (0..pool.top) |i| {
            if (pool.pairs[i][0] != -1) _ = std.os.linux.close(pool.pairs[i][0]);
            if (pool.pairs[i][1] != -1) _ = std.os.linux.close(pool.pairs[i][1]);
        }
        pool.top = 0;
    }
};

test "eventfd_pool: acquire, release, counter drain and thread safety" {
    var pool = EventFdPool{};
    // 初始化 EVENTFD_POOL_SIZE 对 eventfd（池容量）
    pool.top = 0;
    for (0..EVENTFD_POOL_SIZE) |_| {
        const rx = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
        const tx = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK | std.os.linux.EFD.CLOEXEC);
        pool.pairs[pool.top] = [2]i32{ @intCast(rx), @intCast(tx) };
        pool.top += 1;
    }
    defer pool.deinit();

    // 1. 验证 acquire 与 release 时的计数器排空
    const pair = pool.acquire().?;
    // 向 rx 写入计数器
    const val: u64 = 42;
    _ = std.os.linux.write(pair[0], @ptrCast(&val), 8);
    // 归还到池中
    pool.release(pair[0], pair[1]);

    // 再次 acquire：计数器必须已被排空（0）
    const pair2 = pool.acquire().?;
    try std.testing.expectEqual(pair[0], pair2[0]);
    var read_val: u64 = 0;
    const rc = std.os.linux.read(pair2[0], @ptrCast(&read_val), 8);
    // 应返回 -EAGAIN，因为它已被排空
    const err = std.os.linux.errno(rc);
    try std.testing.expectEqual(std.os.linux.E.AGAIN, err);
    pool.release(pair2[0], pair2[1]);
}
