//! AppRuntime 到 Queue Owner 的值语义兼容 TX 交接。
//!
//! ### 通道定位说明 (Channel Role & Tier)
//! - **推荐主通道 (Primary / Recommended)**: 生产环境推荐使用基于共享内存与描述符的
//!   零拷贝主通道（Zero-Copy via `AppRuntimeIo` / `typed_tx_descriptor.zig`），
//!   具备最高吞吐与零拷贝语义。
//! - **非特权/测试回退通道 (Unprivileged / Test Fallback)**: 本模块（`AppTxCopy` 与 `AppTxMailbox`）
//!   定位为兼容性回退与非特权/轻量测试通道。
//! - **安全边界与约束**:
//!   1. 严格受限的值拷贝：单包最大载荷限制为 `MAX_PAYLOAD_BYTES` (1536 字节)；
//!   2. 纯值语义（Value Semantics）：不传递内部 `PacketBuf` 指针或底层物理所有权元数据；
//!   3. 适用于无需配置特权 SHM 租约的快速测试、非特权客户端接入或极端异常时的降级回退。
const std = @import("std");
const mpsc_queue = @import("../runtime/core/mpsc_queue.zig");
const object_identity = @import("../runtime/core/object_identity.zig");
const zlink = @import("zlink");

pub const MAX_PAYLOAD_BYTES: usize = 1536;
pub const MAILBOX_CAPACITY: usize = 2048;

/// 非特权/测试回退通道的定长值语义 TX 数据包。
/// 适用于无需直接共享底层 PacketBuf 生命周期的回退复制场景。
pub const AppTxCopy = struct {
    handle: object_identity.AppRuntimeHandle,
    target_queue_id: u32 = 0,
    len: u16 = 0,
    l2_len: u8 = 0,
    l3_len: u8 = 0,
    l4_len: u8 = 0,
    ol_flags: u64 = 0,
    seq: u32 = 0,
    flow_hash: u32 = 0,
    payload: [MAX_PAYLOAD_BYTES]u8 = undefined,

    pub fn fromPacket(
        handle: object_identity.AppRuntimeHandle,
        packet: *const zlink.buffer.PacketBuf,
        flow_hash: u32,
    ) !AppTxCopy {
        if (packet.data_len > MAX_PAYLOAD_BYTES) return error.AppTxOversize;
        // 一次性快照字段。拷贝过程中重复读取 packet.data_len 会与并发交接形成竞争，
        // 并触发 @memcpy 长度检查 panic。
        const copy_len = packet.data_len;
        const copy_off = packet.data_off;
        if (copy_off + copy_len > packet.buf_len or copy_len > MAX_PAYLOAD_BYTES)
            return error.AppTxOversize;
        var copy: AppTxCopy = undefined;
        copy.handle = handle;
        copy.target_queue_id = 0;
        copy.len = copy_len;
        copy.l2_len = packet.l2_len;
        copy.l3_len = packet.l3_len;
        copy.l4_len = packet.l4_len;
        copy.ol_flags = packet.ol_flags;
        copy.seq = packet.seq;
        copy.flow_hash = flow_hash;
        @memcpy(copy.payload[0..copy_len], packet.buf_addr[copy_off .. copy_off + copy_len]);
        return copy;
    }

    pub fn data(self: *const AppTxCopy) []const u8 {
        return self.payload[0..self.len];
    }
};

/// 非特权/测试回退通道的有界 MPSC 邮箱。
/// 队列元素全为纯值拷贝（AppTxCopy），deinit 时可安全丢弃残留数据，
/// 无需跨线程归还或介入底层 PacketBuf 租约回收。
pub const AppTxMailbox = struct {
    queue: mpsc_queue.MpscQueue(AppTxCopy) = undefined,
    enqueued: std.atomic.Value(u64) = .init(0),
    dequeued: std.atomic.Value(u64) = .init(0),
    dropped_full: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator) !AppTxMailbox {
        return initWithCapacity(allocator, MAILBOX_CAPACITY);
    }

    pub fn initWithCapacity(allocator: std.mem.Allocator, queue_capacity: usize) !AppTxMailbox {
        return .{
            .queue = try mpsc_queue.MpscQueue(AppTxCopy).init(allocator, queue_capacity),
            .enqueued = .init(0),
            .dequeued = .init(0),
            .dropped_full = .init(0),
        };
    }

    pub fn deinit(self: *AppTxMailbox, allocator: std.mem.Allocator) void {
        while (self.queue.pop() != null) {}
        self.queue.deinit(allocator);
        self.* = undefined;
    }

    pub fn push(self: *AppTxMailbox, item: AppTxCopy) bool {
        if (!self.queue.push(item)) {
            _ = self.dropped_full.fetchAdd(1, .monotonic);
            return false;
        }
        _ = self.enqueued.fetchAdd(1, .monotonic);
        return true;
    }

    pub fn popBatch(self: *AppTxMailbox, out: []AppTxCopy) usize {
        const count = self.queue.popBatch(out);
        if (count != 0) _ = self.dequeued.fetchAdd(count, .monotonic);
        return count;
    }

    pub fn depth(self: *AppTxMailbox) usize {
        return self.queue.len();
    }
};

test "app_tx_copy: AppTxCopy preserves value metadata and full generation" {
    const handle = try object_identity.AppRuntimeHandle.init(0x8001, 0x1_0000_0001);
    var bytes: [64]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @intCast(i);
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = @intCast(bytes.len);
    packet.data_off = 4;
    packet.data_len = 32;
    packet.l2_len = 14;
    packet.l3_len = 20;
    packet.l4_len = 20;
    packet.ol_flags = 0x55;
    packet.seq = 0xAABBCCDD;
    packet.owner_core = 7;
    packet.lease_queue = 11;
    packet.lease_generation = 22;
    packet.lease_id = 33;
    const owner_core = packet.owner_core;
    const lease_queue = packet.lease_queue;
    const lease_generation = packet.lease_generation;
    const lease_id = packet.lease_id;

    const copy = try AppTxCopy.fromPacket(handle, &packet, 0x12345678);
    try std.testing.expect(copy.handle.same(handle));
    try std.testing.expectEqual(@as(u16, 32), copy.len);
    try std.testing.expectEqual(@as(u32, 0xAABBCCDD), copy.seq);
    try std.testing.expectEqual(@as(u32, 0x12345678), copy.flow_hash);
    try std.testing.expectEqualSlices(u8, bytes[4..36], copy.data());
    try std.testing.expectEqual(owner_core, packet.owner_core);
    try std.testing.expectEqual(lease_queue, packet.lease_queue);
    try std.testing.expectEqual(lease_generation, packet.lease_generation);
    try std.testing.expectEqual(lease_id, packet.lease_id);
    try std.testing.expectEqual(@as(u16, 32), packet.data_len);
}

test "app_tx_copy: AppTxCopy rejects payload larger than compatibility bound" {
    const handle = try object_identity.AppRuntimeHandle.init(0x8001, 1);
    var bytes: [MAX_PAYLOAD_BYTES + 1]u8 = [_]u8{0} ** (MAX_PAYLOAD_BYTES + 1);
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = @intCast(bytes.len);
    try std.testing.expectError(error.AppTxOversize, AppTxCopy.fromPacket(handle, &packet, 0));
}

test "app_tx_copy: AppTxMailbox counts bounded drops without retaining pointers" {
    var mailbox = try AppTxMailbox.init(std.testing.allocator);
    defer mailbox.deinit(std.testing.allocator);
    const handle = try object_identity.AppRuntimeHandle.init(0x8001, 9);
    const item = AppTxCopy{ .handle = handle, .len = 1 };
    var pushed: usize = 0;
    while (mailbox.push(item)) pushed += 1;
    try std.testing.expectEqual(MAILBOX_CAPACITY, pushed);
    try std.testing.expectEqual(@as(u64, 1), mailbox.dropped_full.load(.monotonic));
    var out: [MAILBOX_CAPACITY]AppTxCopy = undefined;
    try std.testing.expectEqual(MAILBOX_CAPACITY, mailbox.popBatch(&out));
    try std.testing.expectEqual(@as(u64, MAILBOX_CAPACITY), mailbox.dequeued.load(.monotonic));
    try std.testing.expect(out[0].handle.same(handle));
}
