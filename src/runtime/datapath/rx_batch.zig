//! 生产 RX 路径的包/描述符/disposition 批次。
//!
//! RxBatch 持有一个条目切片。报文指针、描述符、租约身份与路由决策因此
//! 在批量被压缩时始终保持对齐。
const std = @import("std");
const zlink = @import("zlink");
const io_descriptor = @import("../../dispatch/descriptor_dispatch.zig");

pub const Disposition = enum {
    pending,
    local,
    typed_app,
    rejected,
};

pub const IngressPath = enum {
    unclassified,
    typed_rx,
};

pub const ProtocolOwner = enum {
    none,
    queue_owner,
    app_runtime,
};

pub const Reason = enum(u8) {
    none,
    no_listener,
    runtime_unavailable,
    stale_generation,
    wrong_owner,
    mailbox_full,
    descriptor_invalid,
    lease_invalid,
    requeue_failed,
    allocation_failed,
};

pub const Item = struct {
    packet: *zlink.buffer.PacketBuf,
    descriptor: io_descriptor.PacketDescriptor,
    /// AppIoLane 准入创建相应租约与描述符后
    /// 为 true。这使终端路径只释放其
    /// 真正拥有的描述符，包括被拒绝项。
    admitted: bool = false,
    disposition: Disposition = .pending,
    reason: Reason = .none,
    ingress_path: IngressPath = .unclassified,
    protocol_owner: ProtocolOwner = .none,
    path_recorded: bool = false,
    terminal_accounted: bool = false,
};

pub const RxBatch = struct {
    allocator: std.mem.Allocator,
    capacity: usize,
    storage: std.ArrayList(Item),
    // 管理线程在 IO worker 变更批次时对该值做快照。
    // 保持诊断状态独立于可变 item
    // 数组，使并发快照不会观察到撕裂枚举或在其下
    // 被压缩的向量。
    last_failure_reason: std.atomic.Value(u8) = std.atomic.Value(u8).init(@intFromEnum(Reason.none)),

    pub const Error = error{BatchFull};

    pub fn init(allocator: std.mem.Allocator, capacity: usize) !RxBatch {
        var batch = RxBatch{
            .allocator = allocator,
            .capacity = capacity,
            .storage = std.ArrayList(Item).empty,
        };
        errdefer batch.storage.deinit(allocator);
        try batch.storage.ensureTotalCapacity(allocator, capacity);
        return batch;
    }

    pub fn deinit(self: *RxBatch) void {
        self.storage.deinit(self.allocator);
    }

    pub fn clear(self: *RxBatch) void {
        self.storage.clearRetainingCapacity();
    }

    pub fn append(self: *RxBatch, item: Item) (Error || std.mem.Allocator.Error)!void {
        if (self.storage.items.len >= self.capacity) return error.BatchFull;
        try self.storage.append(self.allocator, item);
        if (item.reason != .none) self.recordFailureReason(item.reason);
    }

    pub fn len(self: *const RxBatch) usize {
        return self.storage.items.len;
    }

    pub fn items(self: *RxBatch) []Item {
        return self.storage.items;
    }

    pub fn constItems(self: *const RxBatch) []const Item {
        return self.storage.items;
    }

    /// 返回最近的失败原因，且不触碰可变 item 数组。
    /// 当 IO worker 拥有并变更批次时，管理线程也会
    /// 调用此函数。
    pub fn failureReason(self: *const RxBatch) Reason {
        const raw = self.last_failure_reason.load(.acquire);
        return if (raw <= @intFromEnum(Reason.allocation_failed)) @enumFromInt(raw) else .allocation_failed;
    }

    pub fn recordFailureReason(self: *RxBatch, reason: Reason) void {
        if (reason != .none) self.last_failure_reason.store(@intFromEnum(reason), .release);
    }

    /// 仅保留具有所需 disposition 的项。包与描述符
    /// 身份从唯一权威 item 切片一并复制。
    pub fn compactFor(self: *RxBatch, disposition: Disposition) void {
        var write_idx: usize = 0;
        for (self.storage.items) |item| {
            if (item.disposition == disposition) {
                self.storage.items[write_idx] = item;
                write_idx += 1;
            }
        }
        self.storage.shrinkRetainingCapacity(write_idx);
    }

    /// 移除一个终端项，同时保持包元数据同步。
    pub fn removeAt(self: *RxBatch, index: usize) void {
        std.debug.assert(index < self.storage.items.len);
        const tail_start = index + 1;
        if (tail_start < self.storage.items.len) {
            std.mem.copyForwards(Item, self.storage.items[index..], self.storage.items[tail_start..]);
        }
        self.storage.shrinkRetainingCapacity(self.storage.items.len - 1);
    }
};

test "rx_batch: RxBatch failureReason reuses terminal reason enum" {
    var batch = try RxBatch.init(std.testing.allocator, 2);
    defer batch.deinit();
    var packet: zlink.buffer.PacketBuf = undefined;
    try batch.append(.{
        .packet = &packet,
        .descriptor = undefined,
        .reason = .mailbox_full,
    });
    try std.testing.expectEqual(Reason.mailbox_full, batch.failureReason());
}
