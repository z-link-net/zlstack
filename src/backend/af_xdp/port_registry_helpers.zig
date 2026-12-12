//! 端口注册表辅助函数
//! 提供 nextOwner、BPF 映射操作和 PortRegistry 实例创建等便捷函数
const std = @import("std");
const bpf = @import("bpf.zig");
const port_registry = @import("port_registry.zig");
const pin_paths = @import("pin_paths.zig");

var g_cached_pid: std.atomic.Value(i32) = std.atomic.Value(i32).init(0);
var g_owner_generation: std.atomic.Value(u32) = std.atomic.Value(u32).init(0);

// 生成下一个所有者标识 (当前 PID + 递增代际号)
pub fn nextOwner() port_registry.Owner {
    return .{
        .pid = std.os.linux.getpid(),
        .generation = g_owner_generation.fetchAdd(1, .monotonic) + 1,
    };
}

/// 向后兼容导出：实现集中在 pin_paths.zig。
pub const ownerStateMapPin = pin_paths.ownerStateMapPin;
// 将端口放入重定向 BPF Map
pub fn putRedirectMap(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
    _ = ctx;
    const ports_map_pin = pin_paths.portsMapPin();
    const map_fd = try bpf.openPinnedMap(ports_map_pin);
    defer _ = std.os.linux.close(map_fd);

    const key: u32 = port;
    try bpf.bpfMapUpdateElem(map_fd, &key, &value, 0);
}

// 从重定向 BPF Map 中删除端口
pub fn claimRedirectMap(ctx: *anyopaque, port: u16, value: u32) anyerror!void {
    _ = ctx;
    const path = pin_paths.portsMapPin();
    const fd = try bpf.openPinnedMap(path);
    defer _ = std.os.linux.close(fd);
    const key: u32 = port;
    try bpf.bpfMapInsertElem(fd, &key, &value);
}

pub fn delRedirectMap(ctx: *anyopaque, port: u16) anyerror!void {
    _ = ctx;
    const ports_map_pin = pin_paths.portsMapPin();
    try bpf.unregisterPortInPinnedMap(port, ports_map_pin);
}

pub fn putOwnerState(ctx: *anyopaque, port: u16, owner: port_registry.Owner, state: port_registry.PortDebugState) anyerror!void {
    _ = ctx;
    try bpf.registerPortOwnerState(port, pin_paths.ownerStateMapPin(), .{
        .pid = owner.pid,
        .generation = owner.generation,
        .listen_refs = state.listen_refs,
        .explicit_refs = state.explicit_refs,
        .protocol_mask = state.protocol_mask,
    });
}

pub fn claimOwnerState(ctx: *anyopaque, port: u16, owner: port_registry.Owner, state: port_registry.PortDebugState) anyerror!void {
    _ = ctx;
    const fd = try bpf.openPinnedMap(pin_paths.ownerStateMapPin());
    defer _ = std.os.linux.close(fd);
    const key: u32 = port;
    const value = bpf.PortOwnerState{
        .pid = owner.pid,
        .generation = owner.generation,
        .listen_refs = state.listen_refs,
        .explicit_refs = state.explicit_refs,
        .protocol_mask = state.protocol_mask,
    };
    try bpf.bpfMapInsertElem(fd, &key, &value);
}

pub fn delOwnerState(ctx: *anyopaque, port: u16) anyerror!void {
    _ = ctx;
    try bpf.unregisterPortOwnerState(port, pin_paths.ownerStateMapPin());
}

pub fn iterOwnerState(ctx: *anyopaque, it: *usize, port: *u16, owner: *port_registry.Owner, state: *port_registry.PortDebugState) bool {
    _ = ctx;
    var owner_state: bpf.PortOwnerState = undefined;
    const ok = bpf.iteratePortOwnerState(pin_paths.ownerStateMapPin(), it, port, &owner_state) catch return false;
    if (!ok) return false;

    owner.* = .{
        .pid = owner_state.pid,
        .generation = owner_state.generation,
    };
    state.* = .{
        .listen_refs = owner_state.listen_refs,
        .explicit_refs = owner_state.explicit_refs,
        .protocol_mask = owner_state.protocol_mask,
    };
    return true;
}

// 创建并初始化 PortRegistry 实例
pub fn makePortRegistry() port_registry.PortRegistry {
    return port_registry.PortRegistry.init(std.heap.c_allocator, .{
        .ctx = undefined,
        .put_redirect = putRedirectMap,
        .claim_redirect = claimRedirectMap,
        .del_redirect = delRedirectMap,
        .put_owner = putOwnerState,
        .claim_owner = claimOwnerState,
        .del_owner = delOwnerState,
        .iter_owner = iterOwnerState,
    });
}

// 获取缓存的 PID 引用
pub fn getCachedPid() *std.atomic.Value(i32) {
    return &g_cached_pid;
}

// 获取所有者代际号原子变量引用
pub fn getOwnerGeneration() *std.atomic.Value(u32) {
    return &g_owner_generation;
}
