// ============================================================================
//! 监听器对象
//! 监听器对象定义
//
//! 功能说明：
//! - 表示一个 TCP 监听端口的内部状态
//! - 维护与 zlink.ListenerHandle 的绑定关系
//! - 管理待接受的连接队列（pending_accepts）
//! - 跟踪监听器的运行时状态（zlink_bound/backend_queue_bound/xskmap_registered）
//
//! 生命周期：
//! 1. createListener → 创建监听器
//! 2. activateListener → 激活监听器
//! 3. bindZlinkListener → 绑定 zlink 句柄
//! 4. markBackendQueueBound → 绑定后端队列
//! 5. markXskmapRegistered → 注册 XSK Map
//! 6. markIngressReady → 标记可接收连接
//! 7. enqueueAccept → 入队待接受连接
//! 8. accept → 弹出已接受连接
// ============================================================================
const std = @import("std");
const types = @import("../common/types.zig");
const zlink = @import("zlink");

const Mutex = struct {
    m: std.atomic.Mutex = .unlocked,
    pub fn lock(self: *Mutex) void {
        while (!self.m.tryLock()) {
            std.atomic.spinLoopHint();
        }
    }
    pub fn unlock(self: *Mutex) void {
        self.m.unlock();
    }
};

pub const ListenerRuntimeState = struct {
    zlink_listener_bound: bool = false,
    backend_queue_bound: bool = false,
    xskmap_registered: bool = false,
    ingress_ready: bool = false,
    last_error: ?ListenerRuntimeError = null,
};

pub const ListenerRuntimeError = enum(u8) {
    none,
    no_engine,
    engine_listen_failed,
    backend_queue_unbound,
    xskmap_register_failed,
    ingress_not_ready,
};

pub const Listener = struct {
    allocator: std.mem.Allocator,
    id: u64,
    worker: types.WorkerId,
    port: u16,
    zlink_listener: ?zlink.ListenerHandle = null,
    zlink_listener6: ?zlink.ListenerHandle = null,
    active: bool = false,
    accept_notify_pending: bool = false,
    pending_accepts: std.ArrayListUnmanaged(u64),
    accept_head: usize = 0,
    accept_lock: Mutex = .{},
    is_dirty: bool = false,
    app_tag: [16]u8 = undefined,
    app_tag_len: u8 = 0,
    runtime_state: ListenerRuntimeState = .{},

    // 初始化监听器，设置 ID、Worker、端口，默认激活
    pub fn init(allocator: std.mem.Allocator, id: u64, worker: types.WorkerId, port: u16) Listener {
        var self = Listener{
            .allocator = allocator,
            .id = id,
            .worker = worker,
            .port = port,
            .zlink_listener = null,
            .zlink_listener6 = null,
            .active = true,
            .pending_accepts = std.ArrayListUnmanaged(u64).empty,
        };
        self.app_tag_len = 0;
        return self;
    }

    // 设置监听器的应用标签
    pub fn setTag(self: *Listener, tag: []const u8) void {
        const len = @min(tag.len, self.app_tag.len);
        @memcpy(self.app_tag[0..len], tag[0..len]);
        self.app_tag_len = @intCast(len);
    }

    // 释放监听器的待接受队列资源
    pub fn deinit(self: *Listener) void {
        self.pending_accepts.deinit(self.allocator);
    }

    // 激活监听器，使其可接受新连接
    pub fn activate(self: *Listener) void {
        self.active = true;
    }

    // 标记监听器已绑定 zlink ListenerHandle
    pub fn markZlinkBound(self: *Listener) void {
        self.runtime_state.zlink_listener_bound = true;
        self.runtime_state.last_error = null;
    }

    // 标记监听器已绑定后端队列
    pub fn markBackendQueueBound(self: *Listener) void {
        self.runtime_state.backend_queue_bound = true;
    }

    // 标记监听器的 XSK Map 已注册
    pub fn markXskmapRegistered(self: *Listener) void {
        self.runtime_state.xskmap_registered = true;
        self.runtime_state.last_error = null;
    }

    // 标记监听器入站通道已就绪
    pub fn markIngressReady(self: *Listener) void {
        self.runtime_state.ingress_ready = true;
        self.runtime_state.last_error = null;
    }

    // 标记监听器运行时错误
    pub fn markRuntimeError(self: *Listener, err: ListenerRuntimeError) void {
        self.runtime_state.last_error = err;
    }

    // 将已接受的连接 ID 入队到待接受队列
    pub fn enqueueAccept(self: *Listener, conn_id: u64) !void {
        self.accept_lock.lock();
        defer self.accept_lock.unlock();
        try self.pending_accepts.append(self.allocator, conn_id);
        self.accept_notify_pending = true;
    }

    // 压缩待接受队列，移除已消费的前缀以保持 O(1) 出队性能
    fn maybeCompactAcceptQueue(self: *Listener) void {
        // 在热路径保持出队 O(1)，同时周期性压缩已消费前缀。
        if (self.accept_head == 0) return;
        const len = self.pending_accepts.items.len;
        if (self.accept_head < 4096 and self.accept_head * 2 < len) return;
        if (self.accept_head >= len) {
            self.pending_accepts.clearRetainingCapacity();
            self.accept_head = 0;
            return;
        }

        const remaining = len - self.accept_head;
        std.mem.copyForwards(
            u64,
            self.pending_accepts.items[0..remaining],
            self.pending_accepts.items[self.accept_head..len],
        );
        self.pending_accepts.items.len = remaining;
        self.accept_head = 0;
    }

    // 从待接受队列中弹出一个已接受的连接 ID
    pub fn acceptOne(self: *Listener) ?u64 {
        self.accept_lock.lock();
        defer self.accept_lock.unlock();
        if (self.accept_head >= self.pending_accepts.items.len) return null;
        const conn_id = self.pending_accepts.items[self.accept_head];
        self.accept_head += 1;
        self.maybeCompactAcceptQueue();
        return conn_id;
    }

    // 查看待接受队列头部，但不弹出
    pub fn peekAccept(self: *Listener) ?u64 {
        self.accept_lock.lock();
        defer self.accept_lock.unlock();
        if (self.accept_head >= self.pending_accepts.items.len) return null;
        return self.pending_accepts.items[self.accept_head];
    }
};
