// ============================================================================
//! 完成事件队列
//! 完成事件队列定义
//
//! 功能说明：
//! - 存储从 zlink 协议引擎产生的事件
//! - 事件类型直接使用 zabi.EventType（v1 ABI 唯一真相源）
//! - 支持批量推送和弹出操作
//! - 使用 Mutex 保护，支持跨线程安全访问
//
//! 事件类型（来自 zabi.EventType）：
//! - accept_ready: 新连接待接受
//! - connected: TCP 连接已建立
//! - recv_ready: 有数据可读
//! - send_ready: 可发送数据
//! - closed: 连接已关闭
//! - err: 错误发生
//! - udp_recv_ready: UDP 数据报就绪
//
//! 性能优化：
//! - 环形缓冲区实现，避免频繁内存分配
//! - 动态扩容，初始 256，每次翻倍
//! - 批量操作减少锁竞争
// ============================================================================
const std = @import("std");
const types = @import("../common/types.zig");
const zabi = @import("zlstack_abi");
const swallowed = @import("../common/swallowed.zig");

pub const Completion = struct {
    typ: zabi.EventType, // v1 ABI 唯一真相源（不再独立定义 EventType 镜像）
    worker: types.WorkerId = 0,
    conn_id: ?u64 = null,
    listener_id: ?u64 = null,
};

pub const Queue = struct {
    allocator: std.mem.Allocator,
    items: []Completion = &.{},

    mutex: std.atomic.Mutex = .unlocked,
    head: usize = 0,
    tail: usize = 0,

    capacity: usize = 0,
    mask: usize = 0, // capacity - 1, assuming power of 2

    // 自旋等待获取互斥锁。纯自旋在持锁线程被调度器抢占时会整核空转，
    // 因此先短自旋争取短临界区，长时间争用后退让一次 CPU。
    inline fn lock(self: *Queue) void {
        var spins: u32 = 0;
        while (!self.mutex.tryLock()) {
            if (spins < 64) {
                std.atomic.spinLoopHint();
                spins += 1;
            } else {
                std.Thread.yield() catch {
                    swallowed.note(.thread_yield);
                };
                spins = 0;
            }
        }
    }

    // 释放互斥锁
    inline fn unlock(self: *Queue) void {
        self.mutex.unlock();
    }

    // 初始化完成队列，初始容量为 0（延迟分配）
    pub fn init(allocator: std.mem.Allocator) Queue {
        return .{
            .allocator = allocator,
            .items = &.{},
            .capacity = 0,
            .mask = 0,
        };
    }

    // 销毁完成队列，释放环形缓冲区内存
    pub fn deinit(self: *Queue) void {
        self.lock();
        defer self.unlock();
        if (self.capacity > 0) {
            self.allocator.free(self.items);
        }
        self.items = &.{};
        self.capacity = 0;
        self.mask = 0;
    }

    // 确保队列有足够的容量（需在持锁状态下调用）
    fn ensureCapacity(self: *Queue, min_capacity: usize) !void {
        // 必须在持有互斥锁时调用
        if (self.capacity >= min_capacity) return;
        var new_cap: usize = if (self.capacity == 0) @as(usize, 256) else self.capacity;
        while (new_cap < min_capacity) {
            new_cap *= 2;
        }
        const new_items = try self.allocator.alloc(Completion, new_cap);

        const h = self.head;
        const t = self.tail;
        const count = t - h;

        if (count > 0) {
            var i: usize = 0;
            while (i < count) : (i += 1) {
                new_items[i] = self.items[(h + i) & self.mask];
            }
        }
        if (self.capacity > 0) {
            self.allocator.free(self.items);
        }
        self.items = new_items;
        self.capacity = new_cap;
        self.mask = new_cap - 1;
        self.head = 0;
        self.tail = count;
    }

    // 推送一个完成事件到队列尾部
    pub fn push(self: *Queue, item: Completion) !void {
        self.lock();
        defer self.unlock();
        const h = self.head;
        var t = self.tail;

        if (t - h >= self.capacity) {
            try self.ensureCapacity(t - h + 1);
            t = self.tail;
        }

        self.items[t & self.mask] = item;
        self.tail = t + 1;
    }

    // 批量推送完成事件到队列尾部
    pub fn pushBatch(self: *Queue, items: []const Completion) !void {
        if (items.len == 0) return;
        self.lock();
        defer self.unlock();
        const h = self.head;
        var t = self.tail;

        if (t - h + items.len > self.capacity) {
            try self.ensureCapacity(t - h + items.len);
            t = self.tail;
        }

        for (items, 0..) |item, i| {
            self.items[(t + i) & self.mask] = item;
        }
        self.tail = t + items.len;
    }

    // 从队列头部弹出一个完成事件
    pub fn pop(self: *Queue) ?Completion {
        if (@as(*const volatile usize, &self.head).* == @as(*const volatile usize, &self.tail).*) return null;
        self.lock();
        defer self.unlock();
        const h = self.head;
        const t = self.tail;

        if (h == t) return null;

        const item = self.items[h & self.mask];
        self.head = h + 1;
        return item;
    }

    // 从队列头部批量弹出完成事件到输出缓冲区
    pub fn popBatch(self: *Queue, out: []Completion) usize {
        if (@as(*const volatile usize, &self.head).* == @as(*const volatile usize, &self.tail).*) return 0;
        self.lock();
        defer self.unlock();
        const h = self.head;
        const t = self.tail;

        const n = @min(t - h, out.len);
        if (n == 0) return 0;

        for (0..n) |i| {
            out[i] = self.items[(h + i) & self.mask];
        }
        self.head = h + n;
        return n;
    }

    /// 只判断队列是否有待处理事件（无锁）。供每轮热路径门控使用，
    /// 避免 len() 在非空时获取互斥锁的开销。
    pub fn hasPending(self: *const Queue) bool {
        return @as(*const volatile usize, &self.head).* != @as(*const volatile usize, &self.tail).*;
    }

    // 获取队列中待处理事件的数量
    pub fn len(self: *const Queue) usize {
        if (@as(*const volatile usize, &self.head).* == @as(*const volatile usize, &self.tail).*) return 0;
        const self_mut = @as(*Queue, @ptrCast(@constCast(self)));
        self_mut.lock();
        defer self_mut.unlock();
        return self.tail - self.head;
    }

    // 复制队列尾部最近的 n 个完成事件到输出缓冲区（不弹出）
    pub fn copyRecent(self: *const Queue, out: []Completion) usize {
        const self_mut = @as(*Queue, @ptrCast(@constCast(self)));
        self_mut.lock();
        defer self_mut.unlock();
        const h = self.head;
        const t = self.tail;
        const available = t - h;
        const n = @min(out.len, available);
        if (n == 0 or self.capacity == 0) return 0;

        for (0..n) |i| {
            out[i] = self.items[(t - n + i) & self.mask];
        }
        return n;
    }
};

test "completion: pushBatch grows capacity when incoming batch exceeds current capacity" {
    const testing = std.testing;
    var q = Queue.init(testing.allocator);
    defer q.deinit();

    var batch: [586]Completion = undefined;
    for (&batch, 0..) |*item, i| {
        item.* = .{ .typ = .recv_ready, .conn_id = @intCast(i) };
    }

    try q.pushBatch(batch[0..]);
    try testing.expectEqual(@as(usize, 586), q.len());
    try testing.expect(q.capacity >= 586);
}
