//! Shard-Direct 独立 region 服务端分配与生命周期（D1.5/D1.6 预实现）。
//! 使用 memfd 创建独立映射，初始化头部与 per-(worker,shard) lane controls。

const std = @import("std");
const zabi = @import("zlstack_abi");
const shm = zabi.shard_direct_shm;

pub const AttachError = error{
    NotSupported,
    InvalidArgument,
    OutOfMemory,
    SyscallFailed,
};

pub const Attachment = struct {
    fd: i32,
    mapping: []align(4096) u8,
    layout: shm.Layout,

    pub fn destroy(self: *Attachment) void {
        if (self.fd < 0) return;
        std.posix.munmap(self.mapping);
        _ = std.os.linux.close(self.fd);
        self.fd = -1;
    }
};

pub fn laneIndex(
    worker_index: usize,
    shard_index: usize,
    shard_count: usize,
    kind: shm.LaneKind,
) usize {
    return (worker_index * shard_count + shard_index) * 2 + @intFromEnum(kind);
}

pub fn toZabiError(err: anyerror) zabi.Error {
    return switch (err) {
        error.NotSupported => .NOT_SUPPORTED,
        error.InvalidArgument => .INVALID,
        error.OutOfMemory => .NO_MEMORY,
        else => .UNKNOWN,
    };
}

fn initRegion(attachment: *Attachment, app_id: u16, app_generation: u64) void {
    const layout = attachment.layout;
    const header: *shm.ShardDirectRegionHeader = @ptrCast(@alignCast(attachment.mapping.ptr));
    shm.initHeader(header, app_id, app_generation, layout);
    const lanes_ptr: [*]shm.ShardDirectLaneControl = @ptrCast(@alignCast(attachment.mapping.ptr + layout.lanes_offset));
    const workers: usize = layout.worker_count;
    const shards: usize = layout.shard_count;
    for (0..workers) |worker| {
        for (0..shards) |shard| {
            const tx_index = laneIndex(worker, shard, shards, .app_tx_submit);
            lanes_ptr[tx_index] = .{
                .capacity = layout.ring_capacity,
                .mask = layout.ring_mask,
                .worker_index = @intCast(worker),
                .shard_index = @intCast(shard),
                .kind = @intFromEnum(shm.LaneKind.app_tx_submit),
                .epoch = app_generation,
            };
            const result_index = laneIndex(worker, shard, shards, .app_result_release);
            lanes_ptr[result_index] = .{
                .capacity = layout.ring_capacity,
                .mask = layout.ring_mask,
                .worker_index = @intCast(worker),
                .shard_index = @intCast(shard),
                .kind = @intFromEnum(shm.LaneKind.app_result_release),
                .epoch = app_generation,
            };
        }
    }
}

pub fn create(
    app_id: u16,
    app_generation: u64,
    worker_count: usize,
    shard_count: usize,
    requested_version: u32,
    requested_capacity: u32,
) AttachError!Attachment {
    if (requested_version != 0 and requested_version != shm.LAYOUT_VERSION) return error.NotSupported;
    if (worker_count == 0 or worker_count > std.math.maxInt(u16)) return error.InvalidArgument;
    if (shard_count == 0 or shard_count > std.math.maxInt(u16)) return error.InvalidArgument;
    const ring_capacity = if (requested_capacity == 0) shm.DEFAULT_RING_CAPACITY else requested_capacity;
    const layout = shm.computeLayout(@intCast(worker_count), @intCast(shard_count), ring_capacity) catch return error.InvalidArgument;
    if (layout.total_size > 64 * 1024 * 1024) return error.InvalidArgument;

    const name: [:0]const u8 = "zlstack_shard_direct";
    const mfd = std.os.linux.syscall2(std.os.linux.SYS.memfd_create, @intFromPtr(name.ptr), @as(u32, 1));
    if (std.os.linux.errno(mfd) != .SUCCESS) return error.OutOfMemory;
    const raw_fd: i32 = @intCast(mfd);
    errdefer _ = std.os.linux.close(raw_fd);
    const ftruncate_rc = std.os.linux.syscall2(std.os.linux.SYS.ftruncate, @intCast(raw_fd), layout.total_size);
    if (std.os.linux.errno(ftruncate_rc) != .SUCCESS) return error.SyscallFailed;
    const mmap_rc = std.os.linux.mmap(null, layout.total_size, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, raw_fd, 0);
    if (std.os.linux.errno(mmap_rc) != .SUCCESS) return error.SyscallFailed;
    const mapped_ptr: [*]align(4096) u8 = @ptrFromInt(@as(usize, @bitCast(mmap_rc)));
    const mapping = mapped_ptr[0..layout.total_size];
    errdefer std.posix.munmap(mapping);

    var attachment = Attachment{ .fd = raw_fd, .mapping = mapping, .layout = layout };
    initRegion(&attachment, app_id, app_generation);
    return attachment;
}

test "shard_direct_attach: creates initialized region with per-worker-shard lanes" {
    var attachment = try create(3, 77, 2, 2, 0, 0);
    defer attachment.destroy();
    const layout = attachment.layout;
    try std.testing.expectEqual(@as(usize, 8), layout.lane_count);
    try std.testing.expectEqual(@as(u32, 256), layout.ring_capacity);
    try std.testing.expectEqual(@as(usize, 264_320), layout.total_size);

    const header: *const shm.ShardDirectRegionHeader = @ptrCast(@alignCast(attachment.mapping.ptr));
    const validated = try shm.validateHeader(header, attachment.mapping.len);
    try std.testing.expectEqual(layout, validated);
    try std.testing.expectEqual(@as(u16, 3), header.app_id);
    try std.testing.expectEqual(@as(u64, 77), header.app_generation);

    const lanes: [*]const shm.ShardDirectLaneControl = @ptrCast(@alignCast(attachment.mapping.ptr + layout.lanes_offset));
    for (0..layout.lane_count) |index| {
        try std.testing.expectEqual(layout.ring_capacity, lanes[index].capacity);
        try std.testing.expectEqual(layout.ring_mask, lanes[index].mask);
        try std.testing.expectEqual(@as(u64, 77), lanes[index].epoch);
    }
    const tx_10 = laneIndex(1, 0, 2, .app_tx_submit);
    const res_10 = laneIndex(1, 0, 2, .app_result_release);
    try std.testing.expectEqual(@as(u16, 1), lanes[tx_10].worker_index);
    try std.testing.expectEqual(@as(u16, 0), lanes[tx_10].shard_index);
    try std.testing.expectEqual(@as(u8, @intFromEnum(shm.LaneKind.app_tx_submit)), lanes[tx_10].kind);
    try std.testing.expectEqual(@as(u8, @intFromEnum(shm.LaneKind.app_result_release)), lanes[res_10].kind);
    try std.testing.expectEqual(@as(u16, 1), lanes[res_10].worker_index);
    try std.testing.expectEqual(@as(u16, 0), lanes[res_10].shard_index);
}

test "shard_direct_attach: invalid geometry and version rejected" {
    try std.testing.expectError(error.NotSupported, create(1, 1, 2, 2, 2, 0));
    try std.testing.expectError(error.InvalidArgument, create(1, 1, 0, 2, 0, 0));
    try std.testing.expectError(error.InvalidArgument, create(1, 1, 2, 0, 0, 0));
    try std.testing.expectError(error.InvalidArgument, create(1, 1, 2, 2, 0, 300));
    try std.testing.expectError(error.InvalidArgument, create(1, 1, 16, 16, 0, 0));
}

test "shard_direct_attach: destroy closes memfd and is idempotent" {
    var attachment = try create(5, 9, 1, 1, 0, 0);
    const fd = attachment.fd;
    try std.testing.expect(fd >= 0);
    const before = std.os.linux.fcntl(fd, 1, 0);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(before));
    attachment.destroy();
    try std.testing.expectEqual(@as(i32, -1), attachment.fd);
    const after = std.os.linux.fcntl(fd, 1, 0);
    try std.testing.expectEqual(std.os.linux.E.BADF, std.os.linux.errno(after));
    // 二次 destroy 必须是无操作，不能重复 munmap/close。
    attachment.destroy();
    try std.testing.expectEqual(@as(i32, -1), attachment.fd);
}
