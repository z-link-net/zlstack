//! 网络参数自动探测（接口、MAC、IP、掩码、MTU、网关）。
const std = @import("std");
const os_paths = @import("os_paths.zig");

pub const DetectedNetInfo = struct {
    iface: []const u8,
    mac: []const u8,
    ip: []const u8,
    netmask: []const u8,
    mtu: u16,
    gateway: ?[]const u8,
};

fn readSysfsFile(path: [:0]const u8, out: []u8) !usize {
    const fd = std.os.linux.open(path, @as(std.os.linux.O, @bitCast(@as(u32, 0))), 0);
    if (std.os.linux.errno(fd) != .SUCCESS) return error.FileNotFound;
    const sfd: i32 = @intCast(fd);
    defer _ = std.os.linux.close(sfd);
    const n = std.os.linux.read(sfd, out.ptr, out.len);
    if (n <= 0) return error.ReadFailed;
    return @intCast(n);
}

/// 解析 /proc/net/dev 获取系统中所有网络接口，寻找首个处于 UP 状态的非 lo 物理接口
pub fn findFirstActiveInterface(alloc: std.mem.Allocator) ?[]const u8 {
    var dev_buf: [4096]u8 = undefined;
    const n = readSysfsFile(os_paths.proc_net_dev, &dev_buf) catch return null;
    var lines = std.mem.splitScalar(u8, dev_buf[0..n], '\n');
    _ = lines.next(); // 跳过表头 1
    _ = lines.next(); // 跳过表头 2

    while (lines.next()) |line| {
        const colon_pos = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const raw_name = std.mem.trim(u8, line[0..colon_pos], " \t\r\n");
        if (raw_name.len == 0 or std.mem.eql(u8, raw_name, "lo")) continue;

        // 检查 /sys/class/net/{raw_name}/operstate
        var path_buf: [128:0]u8 = undefined;
        const state_path = std.fmt.bufPrintZ(&path_buf, os_paths.sys_class_net_operstate_fmt, .{raw_name}) catch continue;
        var state_raw: [32]u8 = undefined;
        if (readSysfsFile(state_path, &state_raw) catch null) |sn| {
            const trimmed = std.mem.trim(u8, state_raw[0..sn], " \r\n\t");
            if (std.mem.eql(u8, trimmed, "up")) {
                return alloc.dupe(u8, raw_name) catch null;
            }
        }
    }
    return null;
}

/// 自动探测指定网卡（或首个活跃网卡）的网络配置参数
pub fn autoDetectInterface(alloc: std.mem.Allocator, target_iface: ?[]const u8) !DetectedNetInfo {
    const iface = if (target_iface) |i|
        try alloc.dupe(u8, i)
    else
        findFirstActiveInterface(alloc) orelse return error.NoActiveInterfaceFound;

    var mac_str: []const u8 = "";
    var mtu_val: u16 = 1500;
    var ip_str: []const u8 = "";
    var netmask_str: []const u8 = "255.255.255.0"; // allow-hardcoded: 自动探测失败时的 /24 回退默认
    var gateway_str: ?[]const u8 = null;

    // 1. 读取 MAC 地址 (/sys/class/net/{iface}/address)
    var path_buf: [128:0]u8 = undefined;
    if (std.fmt.bufPrintZ(&path_buf, os_paths.sys_class_net_address_fmt, .{iface})) |mac_path| {
        var raw: [64]u8 = undefined;
        if (readSysfsFile(mac_path, &raw) catch null) |n| {
            const trimmed = std.mem.trim(u8, raw[0..n], " \r\n\t");
            if (trimmed.len > 0) {
                mac_str = try alloc.dupe(u8, trimmed);
            }
        }
    } else |_| {}

    // 2. 读取 MTU (/sys/class/net/{iface}/mtu)
    if (std.fmt.bufPrintZ(&path_buf, os_paths.sys_class_net_mtu_fmt, .{iface})) |mtu_path| {
        var raw: [64]u8 = undefined;
        if (readSysfsFile(mtu_path, &raw) catch null) |n| {
            const trimmed = std.mem.trim(u8, raw[0..n], " \r\n\t");
            if (std.fmt.parseInt(u16, trimmed, 10)) |v| {
                mtu_val = v;
            } else |_| {}
        }
    } else |_| {}

    // 3. 通过 ioctl 获取 IP 与 Netmask
    const sock_rc = std.os.linux.socket(std.os.linux.AF.INET, std.os.linux.SOCK.DGRAM, 0);
    if (std.os.linux.errno(sock_rc) == .SUCCESS) {
        const sock: std.posix.fd_t = @intCast(sock_rc);
        defer _ = std.os.linux.close(sock);

        const ifreq = extern struct {
            ifr_name: [16]u8,
            ifr_addr: extern struct {
                sin_family: u16,
                sin_port: u16,
                sin_addr: u32,
                sin_zero: [8]u8,
            },
        };
        var ifr: ifreq = undefined;
        @memset(&ifr.ifr_name, 0);
        const copy_len = @min(iface.len, ifr.ifr_name.len - 1);
        @memcpy(ifr.ifr_name[0..copy_len], iface[0..copy_len]);

        const SIOCGIFADDR: usize = 0x8915;
        if (std.os.linux.ioctl(sock, SIOCGIFADDR, @intFromPtr(&ifr)) == 0) {
            const b = @as([4]u8, @bitCast(ifr.ifr_addr.sin_addr));
            var ip_buf: [16]u8 = undefined;
            const res = std.fmt.bufPrint(&ip_buf, "{}.{}.{}.{}", .{ b[0], b[1], b[2], b[3] }) catch "";
            if (res.len > 0) {
                ip_str = try alloc.dupe(u8, res);
            }
        }

        const SIOCGIFNETMASK: usize = 0x891b;
        if (std.os.linux.ioctl(sock, SIOCGIFNETMASK, @intFromPtr(&ifr)) == 0) {
            const b = @as([4]u8, @bitCast(ifr.ifr_addr.sin_addr));
            var mask_buf: [16]u8 = undefined;
            const res = std.fmt.bufPrint(&mask_buf, "{}.{}.{}.{}", .{ b[0], b[1], b[2], b[3] }) catch "";
            if (res.len > 0) {
                netmask_str = try alloc.dupe(u8, res);
            }
        }
    }

    // 4. 解析 /proc/net/route 获取网关
    var route_raw: [4096]u8 = undefined;
    if (readSysfsFile(os_paths.proc_net_route, &route_raw) catch null) |n| {
        var lines = std.mem.splitScalar(u8, route_raw[0..n], '\n');
        _ = lines.next(); // 跳过表头
        var candidate_gw: ?u32 = null;
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            var tokens = std.mem.tokenizeAny(u8, line, " \t");
            const r_iface = tokens.next() orelse continue;
            const r_dest = tokens.next() orelse continue;
            const r_gw = tokens.next() orelse continue;

            // 优先匹配当前接口专用的默认路由出口
            if (std.mem.eql(u8, r_iface, iface) and std.mem.eql(u8, r_dest, "00000000") and !std.mem.eql(u8, r_gw, "00000000")) {
                candidate_gw = std.fmt.parseInt(u32, r_gw, 16) catch null;
                break;
            }
            // 备选：系统全局默认网关
            if (std.mem.eql(u8, r_dest, "00000000") and !std.mem.eql(u8, r_gw, "00000000") and candidate_gw == null) {
                candidate_gw = std.fmt.parseInt(u32, r_gw, 16) catch null;
            }
        }
        if (candidate_gw) |gw_int| {
            const b = @as([4]u8, @bitCast(gw_int));
            var gw_buf: [16]u8 = undefined;
            const res = std.fmt.bufPrint(&gw_buf, "{}.{}.{}.{}", .{ b[0], b[1], b[2], b[3] }) catch "";
            if (res.len > 0) {
                gateway_str = try alloc.dupe(u8, res);
            }
        }
    }

    if (mac_str.len == 0 or ip_str.len == 0) return error.IncompleteInterfaceInfo;

    return DetectedNetInfo{
        .iface = iface,
        .mac = mac_str,
        .ip = ip_str,
        .netmask = netmask_str,
        .mtu = mtu_val,
        .gateway = gateway_str,
    };
}
