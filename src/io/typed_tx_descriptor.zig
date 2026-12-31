//! 纯值语义的 App 到 QueueOwner TX 描述符。
//!
//! 该描述符携带 App 身份与线缆元数据，但绝不携带 App 的
//! PacketBuf 指针或物理租约。QueueOwner 在校验代际后分配物理
//! 缓冲区，并从那一刻起负责其回收。AppTxCopy 仍作为兼容回退。

const std = @import("std");
const mpsc_queue = @import("../runtime/core/mpsc_queue.zig");
const object_identity = @import("../runtime/core/object_identity.zig");
const app_tx_copy = @import("app_tx_copy.zig");
const zlink = @import("zlink");
const swallowed = @import("../common/swallowed.zig");

pub const MAX_PAYLOAD_BYTES: usize = app_tx_copy.MAX_PAYLOAD_BYTES;
pub const MAILBOX_CAPACITY: usize = app_tx_copy.MAILBOX_CAPACITY;

pub const TypedTxDescriptor = struct {
    app: object_identity.AppRuntimeHandle,
    target_queue_id: u32 = 0,
    len: u16 = 0,
    l2_len: u8 = 0,
    l3_len: u8 = 0,
    l4_len: u8 = 0,
    ol_flags: u64 = 0,
    seq: u32 = 0,
    flow_hash: u32 = 0,
    packet: ?*zlink.buffer.PacketBuf = null,

    pub fn fromPacket(
        app: object_identity.AppRuntimeHandle,
        packet: *const zlink.buffer.PacketBuf,
        flow_hash: u32,
    ) !TypedTxDescriptor {
        if (packet.data_len > MAX_PAYLOAD_BYTES) return error.AppTxOversize;
        const copy_len = packet.data_len;
        const copy_off = packet.data_off;
        if (copy_off + copy_len > packet.buf_len) return error.AppTxOversize;
        var descriptor: TypedTxDescriptor = undefined;
        descriptor.app = app;
        descriptor.target_queue_id = 0;
        descriptor.len = copy_len;
        descriptor.l2_len = packet.l2_len;
        descriptor.l3_len = packet.l3_len;
        descriptor.l4_len = packet.l4_len;
        descriptor.ol_flags = packet.ol_flags;
        descriptor.seq = packet.seq;
        descriptor.flow_hash = flow_hash;
        descriptor.packet = @constCast(packet);
        return descriptor;
    }

    pub fn fromPacketRef(
        app: object_identity.AppRuntimeHandle,
        packet: *zlink.buffer.PacketBuf,
        flow_hash: u32,
    ) TypedTxDescriptor {
        var descriptor: TypedTxDescriptor = undefined;
        descriptor.app = app;
        descriptor.target_queue_id = 0;
        descriptor.len = packet.data_len;
        descriptor.l2_len = packet.l2_len;
        descriptor.l3_len = packet.l3_len;
        descriptor.l4_len = packet.l4_len;
        descriptor.ol_flags = packet.ol_flags;
        descriptor.seq = packet.seq;
        descriptor.flow_hash = flow_hash;
        descriptor.packet = packet;
        return descriptor;
    }

    pub fn data(self: *const TypedTxDescriptor) []const u8 {
        if (self.packet) |pkt| {
            return pkt.buf_addr[pkt.data_off .. pkt.data_off + pkt.data_len];
        }
        return &.{};
    }
};

pub const Mailbox = struct {
    queue: mpsc_queue.MpscQueue(TypedTxDescriptor) = undefined,
    enqueued: std.atomic.Value(u64) = .init(0),
    dequeued: std.atomic.Value(u64) = .init(0),
    dropped_full: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator) !Mailbox {
        return initWithCapacity(allocator, MAILBOX_CAPACITY);
    }

    pub fn initWithCapacity(allocator: std.mem.Allocator, queue_capacity: usize) !Mailbox {
        return .{
            .queue = try mpsc_queue.MpscQueue(TypedTxDescriptor).init(allocator, queue_capacity),
            .enqueued = .init(0),
            .dequeued = .init(0),
            .dropped_full = .init(0),
        };
    }

    pub fn deinit(self: *Mailbox, allocator: std.mem.Allocator) void {
        while (self.queue.pop() != null) {}
        self.queue.deinit(allocator);
        self.* = undefined;
    }

    pub fn push(self: *Mailbox, descriptor: TypedTxDescriptor) bool {
        // pushDetailed 的 .contended 是瞬时自旋锁竞争，不代表队列已满；
        // 直接按失败丢弃会把响应包交给 TCP/QUIC 重传放大尾延迟。竞争时让出后重试。
        var retries: usize = 0;
        while (true) {
            switch (self.queue.pushDetailed(descriptor)) {
                .ok => {
                    _ = self.enqueued.fetchAdd(1, .monotonic);
                    return true;
                },
                .full => {
                    _ = self.dropped_full.fetchAdd(1, .monotonic);
                    return false;
                },
                .contended => {
                    retries += 1;
                    if (retries < 8) {
                        std.atomic.spinLoopHint();
                    } else {
                        std.Thread.yield() catch {
                            swallowed.note(.thread_yield);
                        };
                    }
                },
            }
        }
    }

    pub fn popBatch(self: *Mailbox, out: []TypedTxDescriptor) usize {
        const count = self.queue.popBatch(out);
        if (count != 0) _ = self.dequeued.fetchAdd(count, .monotonic);
        return count;
    }

    pub fn depth(self: *Mailbox) usize {
        return self.queue.len();
    }
};

test "typed_tx_descriptor: typed TX descriptor is value-only and preserves App generation" {
    const app = try object_identity.AppRuntimeHandle.init(0x9001, 0x1_0000_0001);
    var bytes: [96]u8 = [_]u8{0} ** 96;
    for (&bytes, 0..) |*byte, index| byte.* = @intCast(index);
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = @intCast(bytes.len);
    packet.data_off = 8;
    packet.data_len = 40;
    packet.l2_len = 14;
    packet.l3_len = 20;
    packet.l4_len = 6;
    packet.seq = 77;

    const descriptor = try TypedTxDescriptor.fromPacket(app, &packet, 0x1234);
    try std.testing.expect(descriptor.app.same(app));
    try std.testing.expectEqual(@as(u16, 40), descriptor.len);
    try std.testing.expectEqual(@as(u32, 77), descriptor.seq);
    try std.testing.expectEqualSlices(u8, bytes[8..48], descriptor.data());
}

test "typed_tx_descriptor: typed TX descriptor mailbox is bounded" {
    var mailbox = try Mailbox.init(std.testing.allocator);
    defer mailbox.deinit(std.testing.allocator);
    const app = try object_identity.AppRuntimeHandle.init(0x9002, 1);
    const item = TypedTxDescriptor{ .app = app, .len = 1 };
    var pushed: usize = 0;
    while (mailbox.push(item)) pushed += 1;
    try std.testing.expectEqual(MAILBOX_CAPACITY, pushed);
    try std.testing.expectEqual(@as(u64, 1), mailbox.dropped_full.load(.monotonic));
}
