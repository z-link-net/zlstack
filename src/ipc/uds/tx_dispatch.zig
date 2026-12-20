//! UDS TX 派发/调度存储表。
//!
//! 从 state.zig 拆出的 TX 派发与调度存储：每 shard 的派发环、每 app 的
//! 调度槽及其 per-app 锁。入队/出队/唤醒函数仍留在 state.zig，通过 `txd.*`
//! 引用本模块，避免与交付 ack / app 注册表形成循环 import。

const std = @import("std");
const zabi = @import("zlstack_abi");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");

const App = app_mod.App;

pub const TX_DISPATCH_CAPACITY = 8192;

/// 一个应用拥有的描述符，从 shard zero 交给连接
/// 所属 shard。应用 buffer 保持拥有，直到目标
/// 发送它或观察到终态发送失败。
pub const TxDispatchEntry = struct {
    /// 可空以便整表零初始化落 .bss（非空指针无法用 std.mem.zeroes）。
    /// 入队路径始终写入有效 App，null 只会出现在 head/tail/count 未覆盖的空闲槽。
    app: ?*App,
    desc: zabi.ipc.ShmDescriptor,
};

pub const TxDispatchQueue = struct {
    // 零初始化以便整表落 .bss；槽位有效性由 head/tail/count 判定。
    entries: [TX_DISPATCH_CAPACITY]TxDispatchEntry = std.mem.zeroes([TX_DISPATCH_CAPACITY]TxDispatchEntry),
    head: usize = 0,
    tail: usize = 0,
    count: usize = 0,
    lock: app_mod.Mutex = .{},

    pub fn tryPush(self: *TxDispatchQueue, entry: TxDispatchEntry) bool {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.count == self.entries.len) return false;
        self.entries[self.head] = entry;
        self.head = (self.head + 1) % self.entries.len;
        self.count += 1;
        return true;
    }

    pub fn pop(self: *TxDispatchQueue) ?TxDispatchEntry {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.count == 0) return null;
        const entry = self.entries[self.tail];
        self.tail = (self.tail + 1) % self.entries.len;
        self.count -= 1;
        return entry;
    }

    pub fn depth(self: *TxDispatchQueue) usize {
        self.lock.lock();
        defer self.lock.unlock();
        return self.count;
    }
};

pub const TxDispatch = struct {
    queue: TxDispatchQueue = .{},
    ready_efd: i32 = -1,
    space_efd: i32 = -1,
    ready_epoll_fd: i32 = -1,
    retry_head: ?TxDispatchEntry = null,
};

pub const TxSchedule = struct {
    app: ?*App = null,
    app_id: u32 = 0,
    scheduled: bool = false,
    pending_head: ?TxDispatchEntry = null,
};

/// TX schedule 锁从全局单锁改为 per-app 锁（P0-PERF 2026-08-01）。
/// 全局锁被 4 个 IO worker 的 drainTxTraffic + app 的 noteAppTxReady 共享，
/// 单一 cache line 在 4-5 个 CPU 间弹跳（perf 实证 forwardShmTraffic 内
/// Mutex.tryLock 占其 self 的 48%）。合法 app_id 为 1..MAX_APPS；
/// 每个锁只保护同索引的槽位，ID 复用前必须清除旧槽位。
/// 惰性 prune 标记：由 cleanupAppByFd 设置，UDS 循环在下次迭代时执行 prune。
/// 避免在每个客户端命令后都扫描 tx_schedules。
pub const TxDispatchState = struct {
    tx_dispatches: [limits.MAX_SHARDS]TxDispatch = [_]TxDispatch{.{}} ** limits.MAX_SHARDS,
    tx_schedules: [limits.MAX_APPS]TxSchedule = [_]TxSchedule{.{}} ** limits.MAX_APPS,
    tx_schedule_locks: [limits.MAX_APPS]app_mod.Mutex = [_]app_mod.Mutex{.{}} ** limits.MAX_APPS,
    tx_schedule_dirty: bool = false,
};

/// UDS TX 派发/调度表唯一实例（原 4 个模块级变量收敛为单一结构体）。
pub var tables: TxDispatchState = .{};
