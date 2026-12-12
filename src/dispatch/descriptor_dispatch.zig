//! 队列本地有界描述符通道。载荷永不进入该队列。
const std = @import("std");
const buffer_lease = @import("../io/buffer_lease.zig");

pub const WireDescriptorBytes = 48;
pub const WireError = error{
    Truncated,
    ValueOutOfRange,
    InvalidOwner,
    StaleGeneration,
    StaleLease,
    QueueMismatch,
    BufferMismatch,
    OutOfBounds,
};

pub const PacketDescriptor = struct {
    queue_id: u32,
    buffer_id: u32,
    offset: u32,
    length: u32,
    flow_hash: u64,
    timestamp_ns: u64,
    generation: u32 = 0,
    lease_id: u64 = 0,
    flags: u32 = 0,

    pub fn valid(self: PacketDescriptor, queue_id: u32, buffer_bytes: u32) bool {
        const end = @as(u64, self.offset) + @as(u64, self.length);
        return self.queue_id == queue_id and end <= buffer_bytes;
    }
};

/// 供未来跨进程消费方使用的定长、无指针描述符。
/// 整数字段按小端编码；这不传输 UMEM。
pub const WireDescriptor = [WireDescriptorBytes]u8;

pub fn encodeWire(descriptor: PacketDescriptor, destination: []u8) WireError!void {
    if (destination.len != WireDescriptorBytes) return error.Truncated;
    std.mem.writeInt(u32, destination[0..4], descriptor.generation, .little);
    std.mem.writeInt(u64, destination[4..12], descriptor.lease_id, .little);
    std.mem.writeInt(u32, destination[12..16], descriptor.queue_id, .little);
    std.mem.writeInt(u32, destination[16..20], descriptor.buffer_id, .little);
    std.mem.writeInt(u32, destination[20..24], descriptor.offset, .little);
    std.mem.writeInt(u32, destination[24..28], descriptor.length, .little);
    std.mem.writeInt(u64, destination[28..36], descriptor.flow_hash, .little);
    std.mem.writeInt(u64, destination[36..44], descriptor.timestamp_ns, .little);
    std.mem.writeInt(u32, destination[44..48], descriptor.flags, .little);
}

pub fn decodeWire(source: []const u8) WireError!PacketDescriptor {
    if (source.len != WireDescriptorBytes) return error.Truncated;
    const offset = std.mem.readInt(u32, source[20..24], .little);
    const length = std.mem.readInt(u32, source[24..28], .little);
    return .{
        .generation = std.mem.readInt(u32, source[0..4], .little),
        .lease_id = std.mem.readInt(u64, source[4..12], .little),
        .queue_id = std.mem.readInt(u32, source[12..16], .little),
        .buffer_id = std.mem.readInt(u32, source[16..20], .little),
        .offset = offset,
        .length = length,
        .flow_hash = std.mem.readInt(u64, source[28..36], .little),
        .timestamp_ns = std.mem.readInt(u64, source[36..44], .little),
        .flags = std.mem.readInt(u32, source[44..48], .little),
    };
}

pub fn validateWire(descriptor: PacketDescriptor, lease: buffer_lease.LeaseSnapshot, queue_id: u32, buffer_bytes: u32, expected_owner: buffer_lease.Owner) WireError!void {
    if (lease.owner == .free or lease.owner != expected_owner) return error.InvalidOwner;
    if (descriptor.generation != lease.generation) return error.StaleGeneration;
    if (descriptor.lease_id != lease.lease_id) return error.StaleLease;
    if (descriptor.queue_id != queue_id or lease.owner_queue != queue_id) return error.QueueMismatch;
    if (descriptor.buffer_id != lease.buffer_id) return error.BufferMismatch;
    if (!descriptor.valid(queue_id, buffer_bytes)) return error.OutOfBounds;
}

pub fn decodeAndValidateWire(source: []const u8, lease: buffer_lease.LeaseSnapshot, queue_id: u32, buffer_bytes: u32, expected_owner: buffer_lease.Owner) WireError!PacketDescriptor {
    const descriptor = try decodeWire(source);
    try validateWire(descriptor, lease, queue_id, buffer_bytes, expected_owner);
    return descriptor;
}

pub fn DescriptorDispatch(comptime capacity: usize) type {
    comptime if (capacity == 0 or (capacity & (capacity - 1)) != 0)
        @compileError("descriptor dispatch capacity must be a power of two");
    return struct {
        const Self = @This();
        slots: [capacity]PacketDescriptor = undefined,
        producer: std.atomic.Value(usize) = .init(0),
        consumer: std.atomic.Value(usize) = .init(0),

        pub fn push(self: *Self, item: PacketDescriptor) bool {
            const prod = self.producer.load(.monotonic);
            const cons = self.consumer.load(.acquire);
            if (prod -% cons >= capacity) return false;
            self.slots[prod & (capacity - 1)] = item;
            self.producer.store(prod +% 1, .release);
            return true;
        }

        pub fn pop(self: *Self) ?PacketDescriptor {
            const cons = self.consumer.load(.monotonic);
            const prod = self.producer.load(.acquire);
            if (cons == prod) return null;
            const item = self.slots[cons & (capacity - 1)];
            self.consumer.store(cons +% 1, .release);
            return item;
        }

        /// 在不推进 lane 的情况下读取当前消费者条目。
        /// 单消费者可在 pop() 前将其作为提示；生产者只在
        /// producer 处发布，因此头槽位不会在其下方改变。
        pub fn peek(self: *const Self) ?PacketDescriptor {
            const cons = self.consumer.load(.monotonic);
            const prod = self.producer.load(.acquire);
            if (cons == prod) return null;
            return self.slots[cons & (capacity - 1)];
        }

        pub fn depth(self: *const Self) usize {
            return self.producer.load(.acquire) -% self.consumer.load(.acquire);
        }
    };
}

test "descriptor_dispatch: descriptor lane is bounded and preserves metadata" {
    var lane = DescriptorDispatch(2){};
    const item = PacketDescriptor{ .queue_id = 1, .buffer_id = 9, .offset = 64, .length = 128, .flow_hash = 42, .timestamp_ns = 3 };
    try std.testing.expect(lane.push(item));
    try std.testing.expect(lane.push(item));
    try std.testing.expect(!lane.push(item));
    try std.testing.expectEqual(item, lane.peek().?);
    try std.testing.expectEqual(@as(u32, 9), lane.pop().?.buffer_id);
    try std.testing.expectEqual(@as(usize, 1), lane.depth());
}

test "descriptor_dispatch: wire descriptor is fixed width and round trips without pointers" {
    const descriptor = PacketDescriptor{ .queue_id = 3, .buffer_id = 9, .offset = 64, .length = 128, .flow_hash = 42, .timestamp_ns = 3, .generation = 7, .lease_id = 11, .flags = 5 };
    var wire: WireDescriptor = undefined;
    try encodeWire(descriptor, &wire);
    try std.testing.expectEqual(WireDescriptorBytes, @sizeOf(WireDescriptor));
    try std.testing.expectEqual(descriptor, try decodeWire(&wire));
    try std.testing.expectError(error.Truncated, decodeWire(wire[0 .. WireDescriptorBytes - 1]));
    try std.testing.expectError(error.Truncated, encodeWire(descriptor, wire[0 .. WireDescriptorBytes - 1]));
}

test "descriptor_dispatch: wire descriptor validation rejects stale, bounds, and illegal owners" {
    const descriptor = PacketDescriptor{ .queue_id = 3, .buffer_id = 9, .offset = 64, .length = 128, .flow_hash = 0, .timestamp_ns = 0, .generation = 7, .lease_id = 11 };
    var wire: WireDescriptor = undefined;
    try encodeWire(descriptor, &wire);
    const lease = buffer_lease.LeaseSnapshot{ .buffer_id = 9, .generation = 7, .lease_id = 11, .owner = .protocol, .owner_queue = 3 };
    try std.testing.expectEqual(descriptor, try decodeAndValidateWire(&wire, lease, 3, 256, .protocol));
    try std.testing.expectError(error.StaleGeneration, decodeAndValidateWire(&wire, .{ .buffer_id = 9, .generation = 6, .lease_id = 11, .owner = .protocol, .owner_queue = 3 }, 3, 256, .protocol));
    try std.testing.expectError(error.StaleLease, decodeAndValidateWire(&wire, .{ .buffer_id = 9, .generation = 7, .lease_id = 10, .owner = .protocol, .owner_queue = 3 }, 3, 256, .protocol));
    try std.testing.expectError(error.QueueMismatch, decodeAndValidateWire(&wire, .{ .buffer_id = 9, .generation = 7, .lease_id = 11, .owner = .protocol, .owner_queue = 4 }, 3, 256, .protocol));
    try std.testing.expectError(error.BufferMismatch, decodeAndValidateWire(&wire, .{ .buffer_id = 8, .generation = 7, .lease_id = 11, .owner = .protocol, .owner_queue = 3 }, 3, 256, .protocol));
    try std.testing.expectError(error.OutOfBounds, decodeAndValidateWire(&wire, lease, 3, 100, .protocol));
    try std.testing.expectError(error.InvalidOwner, decodeAndValidateWire(&wire, .{ .buffer_id = 9, .generation = 7, .lease_id = 11, .owner = .free, .owner_queue = 3 }, 3, 256, .protocol));
}
