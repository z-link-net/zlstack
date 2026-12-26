//! 面向保持进程内所有权的资源的 Owner 本地邮箱封装。
//! 消费者是 Queue Owner；生产者必须指明目标 owner。
const std = @import("std");
const mpsc = @import("../runtime/core/mpsc_queue.zig");
const binding = @import("../runtime/core/binding_snapshot.zig");

pub fn OwnerMailbox(comptime T: type) type {
    return struct {
        const Self = @This();
        queue: mpsc.MpscQueue(T) = undefined,
        /// AppIoLane 内嵌其回滚邮箱，因此构造时无需分配第二个 owner
        /// 对象，也无需跨线程释放。常规 TX 邮箱继续使用上方的 `queue`。
        storage: ?[]T = null,
        // 生产者热行与消费者热行分处独立 cache line：rxOwnerCommandDepth /
        // txDepth 每轮 load static_head（生产者写），而 drain 每轮 store
        // static_tail（属主写），相邻会跨核 false sharing。
        static_head: std.atomic.Value(usize) align(64) = .init(0),
        static_tail: std.atomic.Value(usize) align(64) = .init(0),
        static_lock: std.atomic.Value(bool) = .init(false),
        queue_id: u32 = 0,
        owner_id: u64 = 0,
        /// 存在时，每个生产侧生产者都必须出示这个精确的 binding
        /// capability。null 值仅保留给尚无物理绑定的显式
        /// 兼容性/测试邮箱。
        binding_capability: ?binding.BindingCapability = null,
        binding_required: bool = false,

        pub fn init(allocator: std.mem.Allocator, queue_id: u32, owner_id: u64, capacity: usize) !Self {
            return .{
                .queue = try mpsc.MpscQueue(T).init(allocator, capacity),
                .queue_id = queue_id,
                .owner_id = owner_id,
            };
        }

        /// 将 owner 邮箱绑定到调用方持有的固定存储。这样 RX 回滚命令
        /// 通道仍属于 AppIoLane 的所有权对象，同时保留相同的
        /// MPSC/单消费者契约。
        pub fn initStatic(storage: []T, queue_id: u32, owner_id: u64) Self {
            std.debug.assert(storage.len != 0 and (storage.len & (storage.len - 1)) == 0);
            return .{
                .storage = storage,
                .queue_id = queue_id,
                .owner_id = owner_id,
            };
        }

        pub fn setBindingCapability(self: *Self, capability: ?binding.BindingCapability) void {
            self.binding_capability = capability;
            self.binding_required = capability != null;
        }

        /// 撤销先前绑定的邮箱。已撤销的邮箱不同于未绑定的兼容邮箱：
        /// 在发布新的 capability 之前，所有生产者都会被拒绝。
        pub fn revokeBindingCapability(self: *Self) void {
            self.binding_capability = null;
            self.binding_required = true;
        }

        pub fn bindingCapability(self: *const Self) ?binding.BindingCapability {
            return self.binding_capability;
        }

        pub fn requiresBindingCapability(self: *const Self) bool {
            return self.binding_required;
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            if (self.storage == null) self.queue.deinit(allocator);
        }

        fn acceptsCapability(self: *const Self, capability: ?binding.BindingCapability) bool {
            if (!self.binding_required) return true;
            const expected = self.binding_capability orelse return false;
            const presented = capability orelse return false;
            return expected.runtime.same(presented.runtime) and
                expected.queue.same(presented.queue) and
                expected.binding_epoch == presented.binding_epoch and
                expected.token == presented.token and
                expected.binding_epoch != 0 and expected.token != 0;
        }

        fn staticPush(self: *Self, item: *const T) bool {
            const slots = self.storage.?;
            var retries: usize = 0;
            while (self.static_lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
                if (retries < 10) {
                    std.atomic.spinLoopHint();
                } else {
                    var ts = std.os.linux.timespec{ .sec = 0, .nsec = std.time.ns_per_us };
                    _ = std.os.linux.nanosleep(&ts, null);
                }
                retries += 1;
                if (retries > 100) return false;
            }
            defer self.static_lock.store(false, .release);
            const head = self.static_head.load(.monotonic);
            const tail = self.static_tail.load(.acquire);
            if (head -% tail >= slots.len) return false;
            slots[head & (slots.len - 1)] = item.*;
            self.static_head.store(head +% 1, .release);
            return true;
        }

        /// 兼容性生产者入口。已绑定的生产邮箱会拒绝这种形式，
        /// 因为它没有 capability 凭证。
        pub fn push(self: *Self, producer_owner_id: u64, item: T) bool {
            return self.pushWithCapability(producer_owner_id, null, item);
        }

        /// 生产侧生产者入口。capability 在入队边界随值一并复制，
        /// 因此即便数字 owner id 被复用，过期的生产者在重绑后
        /// 也无法注入工作。
        pub fn pushWithCapability(
            self: *Self,
            producer_owner_id: u64,
            capability: ?binding.BindingCapability,
            item: T,
        ) bool {
            _ = producer_owner_id;
            if (!self.acceptsCapability(capability)) return false;
            if (self.storage != null) return self.staticPush(&item);
            return self.queue.push(item);
        }

        /// 引用版本入口：避免大元素（如 TxEnvelope/RxOwnerCommand）经
        /// 按值形参再复制一次，仅在写入队槽时拷贝一次。
        pub fn pushWithCapabilityRef(
            self: *Self,
            producer_owner_id: u64,
            capability: ?binding.BindingCapability,
            item: *const T,
        ) bool {
            _ = producer_owner_id;
            if (!self.acceptsCapability(capability)) return false;
            if (self.storage != null) return self.staticPush(item);
            return self.queue.pushRef(item);
        }

        /// 批量引用入队：一次加锁、一次写 static_head，让消费者每轮
        /// depth() 读到更稳定的头（大幅降低生产者/消费者跨核失效）。
        /// 返回实际入队条数（0..items.len；容量不足时截断）。
        pub fn pushBatchWithCapabilityRef(
            self: *Self,
            producer_owner_id: u64,
            capability: ?binding.BindingCapability,
            items: []const T,
        ) usize {
            _ = producer_owner_id;
            if (items.len == 0) return 0;
            if (!self.acceptsCapability(capability)) return 0;
            if (self.storage != null) return self.staticPushBatchRef(items);
            var pushed: usize = 0;
            while (pushed < items.len) : (pushed += 1) {
                if (!self.queue.pushRef(&items[pushed])) break;
            }
            return pushed;
        }

        fn staticPushBatchRef(self: *Self, items: []const T) usize {
            const slots = self.storage.?;
            var retries: usize = 0;
            while (self.static_lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
                if (retries < 10) {
                    std.atomic.spinLoopHint();
                } else {
                    var ts = std.os.linux.timespec{ .sec = 0, .nsec = std.time.ns_per_us };
                    _ = std.os.linux.nanosleep(&ts, null);
                }
                retries += 1;
                if (retries > 100) return 0;
            }
            defer self.static_lock.store(false, .release);
            const head = self.static_head.load(.monotonic);
            const tail = self.static_tail.load(.acquire);
            const free = slots.len -| (head -% tail);
            const count = @min(items.len, free);
            if (count == 0) return 0;
            for (0..count) |i| {
                const item_ptr: *const T = &items[i];
                slots[(head + i) & (slots.len - 1)] = item_ptr.*;
            }
            self.static_head.store(head +% count, .release);
            return count;
        }

        pub fn popBatch(self: *Self, consumer_owner_id: u64, out: []T) error{NotOwner}!usize {
            if (consumer_owner_id != self.owner_id) return error.NotOwner;
            if (self.storage) |slots| {
                const tail = self.static_tail.load(.acquire);
                const head = self.static_head.load(.acquire);
                const count = @min(head -% tail, out.len);
                for (0..count) |i| out[i] = slots[(tail + i) & (slots.len - 1)];
                self.static_tail.store(tail +% count, .release);
                return count;
            }
            return self.queue.popBatch(out);
        }

        pub fn depth(self: *Self) usize {
            if (self.storage != null)
                return self.static_head.load(.acquire) -% self.static_tail.load(.acquire);
            return self.queue.len();
        }

        comptime {
            // static_head（生产者）与 static_tail（属主消费者）须分处不同
            // 64B cache line，避免 rxOwnerCommandDepth/txDepth 每轮读与
            // drain 写互相跨核失效。
            if (@offsetOf(Self, "static_head") / 64 == @offsetOf(Self, "static_tail") / 64) {
                @compileError("OwnerMailbox static_head/static_tail must occupy distinct cache lines");
            }
        }
    };
}

test "owner_mailbox: owner mailbox restricts consumer to queue owner" {
    var mailbox = try OwnerMailbox(u32).init(std.testing.allocator, 2, 9, 4);
    defer mailbox.deinit(std.testing.allocator);
    try std.testing.expect(mailbox.push(3, 11));
    var out: [1]u32 = undefined;
    try std.testing.expectError(error.NotOwner, mailbox.popBatch(8, &out));
    try std.testing.expectEqual(@as(usize, 1), try mailbox.popBatch(9, &out));
    try std.testing.expectEqual(@as(u32, 11), out[0]);
}

test "owner_mailbox: bound owner mailbox rejects stale producer capability" {
    const object_identity = @import("../runtime/core/object_identity.zig");
    const runtime = try object_identity.AppRuntimeHandle.init(4, 9);
    const queue = try object_identity.ObjectIdentity.init(.physical_queue, 2, 1);
    const snapshot = try binding.BindingSnapshot.init(runtime, queue, 1, .{
        .owner_cpu = 2,
        .runtime_cpu = 2,
        .co_located = true,
    });
    const stale = try binding.BindingSnapshot.init(runtime, queue, 2, .{
        .owner_cpu = 2,
        .runtime_cpu = 3,
        .co_located = false,
    });
    var mailbox = try OwnerMailbox(u32).init(std.testing.allocator, 2, 9, 4);
    defer mailbox.deinit(std.testing.allocator);
    mailbox.setBindingCapability(snapshot.capability);
    try std.testing.expect(!mailbox.pushWithCapability(3, stale.capability, 11));
    try std.testing.expect(!mailbox.push(3, 12));
    try std.testing.expect(mailbox.pushWithCapability(3, snapshot.capability, 13));
    var out: [1]u32 = undefined;
    try std.testing.expectEqual(@as(usize, 1), try mailbox.popBatch(9, &out));
    try std.testing.expectEqual(@as(u32, 13), out[0]);
    mailbox.revokeBindingCapability();
    try std.testing.expect(!mailbox.pushWithCapability(3, snapshot.capability, 14));
}
