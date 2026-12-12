//! AF_XDP BPF 辅助模块
const std = @import("std");

pub const PortOwnerState = extern struct {
    pid: i32,
    generation: u32,
    listen_refs: u32,
    explicit_refs: u32,
    protocol_mask: u32,
};

pub const BPF_MAP_LOOKUP_ELEM: u32 = 1;
pub const BPF_MAP_UPDATE_ELEM: u32 = 2;
pub const BPF_MAP_DELETE_ELEM: u32 = 3;
pub const BPF_MAP_GET_NEXT_KEY: u32 = 4;
pub const BPF_OBJ_GET: u32 = 7;
pub const BPF_OBJ_PIN: u32 = 8;

pub const PortOwnerIterOps = struct {
    ctx: *anyopaque,
    get_next_key: *const fn (ctx: *anyopaque, current_key: ?u32, next_key: *u32) anyerror!bool,
    lookup: *const fn (ctx: *anyopaque, key: u32, out_state: *PortOwnerState) anyerror!void,
};

const ObjAttr = extern struct {
    pathname: u64,
    bpf_fd: u32,
    file_flags: u32,
};

const MapElemAttr = extern struct {
    map_fd: u32,
    pad: u32,
    key: u64,
    value: u64,
    flags: u64,
};

fn copyPinnedPath(path: []const u8) [256:0]u8 {
    var path_buf: [256:0]u8 = undefined;
    const path_len = @min(path.len, 255);
    @memcpy(path_buf[0..path_len], path[0..path_len]);
    path_buf[path_len] = 0;
    return path_buf;
}

pub fn bpfObjGet(path: [*:0]const u8) !i32 {
    var attr = std.mem.zeroes(ObjAttr);
    attr.pathname = @intFromPtr(path);
    const rc = std.os.linux.syscall3(std.os.linux.SYS.bpf, BPF_OBJ_GET, @intFromPtr(&attr), @sizeOf(ObjAttr));
    const signed_rc = @as(isize, @bitCast(rc));
    if (signed_rc < 0) {
        const eno = std.os.linux.errno(rc);
        if (eno != .NOENT) {
            std.log.err("bpfObjGet: failed path={s} rc={} errno={}", .{ path, signed_rc, @intFromEnum(eno) });
        }
        return error.BpfObjGetFailed;
    }
    return @intCast(signed_rc);
}

pub fn openPinnedMap(map_pin: []const u8) !i32 {
    var path_buf = copyPinnedPath(map_pin);
    return bpfObjGet(&path_buf);
}

pub fn bpfMapUpdateElem(map_fd: i32, key_ptr: *const anyopaque, value_ptr: *const anyopaque, flags: u64) !void {
    var attr = std.mem.zeroes(MapElemAttr);
    attr.map_fd = @intCast(map_fd);
    attr.key = @intFromPtr(key_ptr);
    attr.value = @intFromPtr(value_ptr);
    attr.flags = flags;
    const rc = std.os.linux.syscall3(std.os.linux.SYS.bpf, BPF_MAP_UPDATE_ELEM, @intFromPtr(&attr), @sizeOf(MapElemAttr));
    if (@as(isize, @bitCast(rc)) < 0) {
        const eno = std.os.linux.errno(rc);
        std.log.err("bpfMapUpdateElem: failed map_fd={} rc={} errno={}", .{ map_fd, @as(isize, @bitCast(rc)), @intFromEnum(eno) });
        return error.BpfMapUpdateFailed;
    }
}

/// 原子地插入一个此前不存在的哈希表条目。
pub fn bpfMapInsertElem(map_fd: i32, key_ptr: *const anyopaque, value_ptr: *const anyopaque) !void {
    var attr = std.mem.zeroes(MapElemAttr);
    attr.map_fd = @intCast(map_fd);
    attr.key = @intFromPtr(key_ptr);
    attr.value = @intFromPtr(value_ptr);
    attr.flags = 1; // BPF_NOEXIST
    const rc = std.os.linux.syscall3(std.os.linux.SYS.bpf, BPF_MAP_UPDATE_ELEM, @intFromPtr(&attr), @sizeOf(MapElemAttr));
    if (@as(isize, @bitCast(rc)) < 0) {
        if (std.os.linux.errno(rc) == .EXIST) return error.AddressInUse;
        return error.BpfMapUpdateFailed;
    }
}

pub fn bpfMapLookupElem(map_fd: i32, key_ptr: *const anyopaque, value_ptr: *anyopaque) !void {
    var attr = std.mem.zeroes(MapElemAttr);
    attr.map_fd = @intCast(map_fd);
    attr.key = @intFromPtr(key_ptr);
    attr.value = @intFromPtr(value_ptr);
    const rc = std.os.linux.syscall3(std.os.linux.SYS.bpf, BPF_MAP_LOOKUP_ELEM, @intFromPtr(&attr), @sizeOf(MapElemAttr));
    if (@as(isize, @bitCast(rc)) < 0) {
        const eno = std.os.linux.errno(rc);
        std.log.err("bpfMapLookupElem: failed map_fd={} rc={} errno={}", .{ map_fd, @as(isize, @bitCast(rc)), @intFromEnum(eno) });
        return error.BpfMapLookupFailed;
    }
}

pub fn deleteMapElem(map_fd: i32, key_ptr: *const anyopaque) !void {
    var attr = std.mem.zeroes(MapElemAttr);
    attr.map_fd = @intCast(map_fd);
    attr.key = @intFromPtr(key_ptr);
    const rc = std.os.linux.syscall3(std.os.linux.SYS.bpf, BPF_MAP_DELETE_ELEM, @intFromPtr(&attr), @sizeOf(MapElemAttr));
    if (@as(isize, @bitCast(rc)) < 0) {
        const eno = std.os.linux.errno(rc);
        if (eno != .NOENT) {
            std.log.err("deleteMapElem: failed map_fd={} rc={} errno={}", .{ map_fd, @as(isize, @bitCast(rc)), @intFromEnum(eno) });
            return error.BpfMapDeleteFailed;
        }
    }
}

pub fn bpfMapGetNextKey(map_fd: i32, current_key_ptr: ?*const anyopaque, next_key_ptr: *anyopaque) !bool {
    var attr = std.mem.zeroes(MapElemAttr);
    attr.map_fd = @intCast(map_fd);
    attr.key = if (current_key_ptr) |ptr| @intFromPtr(ptr) else 0;
    attr.value = @intFromPtr(next_key_ptr);
    const rc = std.os.linux.syscall3(std.os.linux.SYS.bpf, BPF_MAP_GET_NEXT_KEY, @intFromPtr(&attr), @sizeOf(MapElemAttr));
    if (@as(isize, @bitCast(rc)) < 0) {
        const eno = std.os.linux.errno(rc);
        if (eno == .NOENT) return false;
        std.log.err("bpfMapGetNextKey: failed map_fd={} rc={} errno={}", .{ map_fd, @as(isize, @bitCast(rc)), @intFromEnum(eno) });
        return error.BpfMapGetNextKeyFailed;
    }
    return true;
}

pub fn putXskIntoPinnedMap(fd: i32, queue_id: u32, map_pin: []const u8, map_registered: *bool) !void {
    const xsk_map_fd = try openPinnedMap(map_pin);
    defer _ = std.os.linux.close(xsk_map_fd);
    const value_fd: u32 = @intCast(fd);
    try bpfMapUpdateElem(xsk_map_fd, &queue_id, &value_fd, 0);
    std.log.info("putXskIntoPinnedMap: registered fd={} queue={}", .{ fd, queue_id });
    map_registered.* = true;
}

pub fn deleteXskFromPinnedMap(queue_id: u32, map_pin: []const u8) void {
    const xsk_map_fd = openPinnedMap(map_pin) catch {
        std.log.warn("deleteXskFromPinnedMap: cannot open pinned map {s}", .{map_pin});
        return;
    };
    defer _ = std.os.linux.close(xsk_map_fd);
    deleteMapElem(xsk_map_fd, &queue_id) catch {
        std.log.info("deleteXskFromPinnedMap: queue={} already clear (nothing to delete)", .{queue_id});
        return;
    };
    std.log.info("deleteXskFromPinnedMap: cleared stale XSK entry for queue={}", .{queue_id});
}

pub fn registerPortInPinnedMap(port: u16, map_pin: []const u8) !void {
    const map_fd = try openPinnedMap(map_pin);
    defer _ = std.os.linux.close(map_fd);
    const key: u32 = port;
    const val: u32 = 0; // 映射到 queue 0（避免 ixgbe 跨队列 redirect 限制）
    try bpfMapUpdateElem(map_fd, &key, &val, 0);
    std.log.info("registerPortInPinnedMap: port={} registered in pinned map (queue={})", .{ port, val });
}

pub fn unregisterPortInPinnedMap(port: u16, map_pin: []const u8) !void {
    const map_fd = try openPinnedMap(map_pin);
    defer _ = std.os.linux.close(map_fd);
    const key: u32 = port;
    try deleteMapElem(map_fd, &key);
}

pub fn registerPortOwnerState(port: u16, state_map_pin: []const u8, state: PortOwnerState) !void {
    const map_fd = try openPinnedMap(state_map_pin);
    defer _ = std.os.linux.close(map_fd);
    const key: u32 = port;
    try bpfMapUpdateElem(map_fd, &key, &state, 0);
    std.log.info("registerPortOwnerState: port={} owner_pid={} generation={} listen_refs={} explicit_refs={}", .{
        port, state.pid, state.generation, state.listen_refs, state.explicit_refs,
    });
}

pub fn lookupPortOwnerState(port: u16, state_map_pin: []const u8, out_state: *PortOwnerState) !void {
    const map_fd = try openPinnedMap(state_map_pin);
    defer _ = std.os.linux.close(map_fd);
    const key: u32 = port;
    try bpfMapLookupElem(map_fd, &key, out_state);
}

pub fn iteratePortOwnerStateWithOps(ops: PortOwnerIterOps, it: *usize, out_port: *u16, out_state: *PortOwnerState) !bool {
    var current_key: ?u32 = null;
    if (it.* != 0) current_key = @as(u32, @intCast(it.* - 1));
    var next_key: u32 = 0;
    if (!(try ops.get_next_key(ops.ctx, current_key, &next_key))) return false;
    try ops.lookup(ops.ctx, next_key, out_state);
    out_port.* = @truncate(next_key);
    it.* = @as(usize, next_key) + 1;
    return true;
}

const OwnerStateMapCtx = struct { map_fd: i32 };

fn ownerStateGetNextKey(ctx: *anyopaque, current_key: ?u32, next_key: *u32) anyerror!bool {
    const real: *OwnerStateMapCtx = @ptrCast(@alignCast(ctx));
    if (current_key) |key| return try bpfMapGetNextKey(real.map_fd, &key, next_key);
    return try bpfMapGetNextKey(real.map_fd, null, next_key);
}

fn ownerStateLookup(ctx: *anyopaque, key: u32, out_state: *PortOwnerState) anyerror!void {
    const real: *OwnerStateMapCtx = @ptrCast(@alignCast(ctx));
    try bpfMapLookupElem(real.map_fd, &key, out_state);
}

pub fn iteratePortOwnerState(state_map_pin: []const u8, it: *usize, out_port: *u16, out_state: *PortOwnerState) !bool {
    const map_fd = try openPinnedMap(state_map_pin);
    defer _ = std.os.linux.close(map_fd);
    var ctx = OwnerStateMapCtx{ .map_fd = map_fd };
    return try iteratePortOwnerStateWithOps(.{
        .ctx = &ctx,
        .get_next_key = ownerStateGetNextKey,
        .lookup = ownerStateLookup,
    }, it, out_port, out_state);
}

pub fn unregisterPortOwnerState(port: u16, state_map_pin: []const u8) !void {
    const map_fd = try openPinnedMap(state_map_pin);
    defer _ = std.os.linux.close(map_fd);
    const key: u32 = port;
    try deleteMapElem(map_fd, &key);
}
