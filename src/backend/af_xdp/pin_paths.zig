//! AF_XDP BPF pin 路径解析。
//! 所有 /sys/fs/bpf/zlstack/* 默认值集中在此，避免调用点重复字面量。
const std = @import("std");
const config_access = @import("../../config_access.zig");

pub const default_ports_map_pin = "/sys/fs/bpf/zlstack/xdp_ports"; // allow-hardcoded: BPF pin default, overridable via af_xdp_portsmap_pin
pub const default_owner_state_pin = "/sys/fs/bpf/zlstack/xdp_port_owners"; // allow-hardcoded: BPF pin default, overridable via af_xdp_port_owners_pin
pub const default_config_pin: [:0]const u8 = "/sys/fs/bpf/zlstack/xdp_config"; // allow-hardcoded: BPF pin default, overridable via ZLSTACK_AF_XDP_CONFIG_PIN

pub fn portsMapPin() []const u8 {
    return config_access.get().af_xdp_portsmap_pin orelse default_ports_map_pin;
}

pub fn ownerStateMapPin() []const u8 {
    if (config_access.get().af_xdp_port_owners_pin) |path| return path;
    const ports_map_pin = portsMapPin();
    if (std.fs.path.dirname(ports_map_pin)) |dir| {
        const allocator = std.heap.c_allocator;
        const static = struct {
            var cached: ?[]const u8 = null;
        };
        if (static.cached) |c| return c;
        const path = std.fs.path.join(allocator, &.{ dir, "xdp_port_owners" }) catch default_owner_state_pin;
        static.cached = path;
        return path;
    }
    return default_owner_state_pin;
}

var g_config_pin_buf: [std.fs.max_path_bytes:0]u8 = undefined;

/// xdp_config 需要 NUL 结尾路径供 bpf_obj_get 使用。
pub fn configMapPin() [*:0]const u8 {
    if (config_access.get().af_xdp_config_pin) |path| {
        if (path.len == 0) return default_config_pin.ptr;
        const n = @min(path.len, g_config_pin_buf.len);
        @memcpy(g_config_pin_buf[0..n], path[0..n]);
        g_config_pin_buf[n] = 0;
        return g_config_pin_buf[0..n :0].ptr;
    }
    if (std.c.getenv("ZLSTACK_AF_XDP_CONFIG_PIN")) |path| return path;
    const ports_map_pin = portsMapPin();
    if (std.fs.path.dirname(ports_map_pin)) |dir| {
        const allocator = std.heap.c_allocator;
        const static = struct {
            var cached: ?[:0]const u8 = null;
        };
        if (static.cached) |c| return c.ptr;
        const path = std.fmt.allocPrintSentinel(allocator, "{s}/xdp_config", .{dir}, 0) catch
            return default_config_pin.ptr;
        static.cached = path;
        return path.ptr;
    }
    return default_config_pin.ptr;
}

test "pin_paths: default ports map pin" {
    const saved = config_access.get().af_xdp_portsmap_pin;
    defer config_access.getMut().af_xdp_portsmap_pin = saved;
    config_access.getMut().af_xdp_portsmap_pin = null;
    try std.testing.expectEqualStrings(default_ports_map_pin, portsMapPin());
}

test "pin_paths: explicit ports map and owner overrides are honored" {
    const saved_ports = config_access.get().af_xdp_portsmap_pin;
    const saved_owners = config_access.get().af_xdp_port_owners_pin;
    const saved_config = config_access.get().af_xdp_config_pin;
    defer {
        config_access.getMut().af_xdp_portsmap_pin = saved_ports;
        config_access.getMut().af_xdp_port_owners_pin = saved_owners;
        config_access.getMut().af_xdp_config_pin = saved_config;
    }

    config_access.getMut().af_xdp_portsmap_pin = "/tmp/zlstack-pins/xdp_ports";
    try std.testing.expectEqualStrings("/tmp/zlstack-pins/xdp_ports", portsMapPin());

    config_access.getMut().af_xdp_port_owners_pin = "/tmp/zlstack-pins/custom_owners";
    try std.testing.expectEqualStrings("/tmp/zlstack-pins/custom_owners", ownerStateMapPin());

    config_access.getMut().af_xdp_config_pin = "/tmp/zlstack-pins/custom_config";
    try std.testing.expectEqualStrings("/tmp/zlstack-pins/custom_config", std.mem.span(configMapPin()));
}

test "pin_paths: config pin defaults to sibling of ports map" {
    const saved_ports = config_access.get().af_xdp_portsmap_pin;
    defer config_access.getMut().af_xdp_portsmap_pin = saved_ports;
    config_access.getMut().af_xdp_portsmap_pin = null;
    const path = std.mem.span(configMapPin());
    try std.testing.expect(std.mem.endsWith(u8, path, "/xdp_config"));
}
