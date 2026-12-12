//! 从内核 ARP/邻居表预加载绑定接口的条目。
const std = @import("std");
const os_paths = @import("../../common/os_paths.zig");
const zlink = @import("zlink");
const linux = std.os.linux;
const config = @import("../../config.zig");

/// 自有的 Linux 接口名。协议运行时比其输入 Config 值存活更久，
/// 因此不得保留该值借用的字符串。
pub const InterfaceName = struct {
    bytes: [15]u8 = [_]u8{0} ** 15,
    len: u8,

    fn slice(self: *const InterfaceName) []const u8 {
        return self.bytes[0..self.len];
    }
};

/// TAP 是内存后端；DPDK 可能使用 PCI 设备或 vdev，其实际 Linux
/// 接口并不由该配置认证。
pub fn boundInterface(cfg: config.Config) ?InterfaceName {
    if (cfg.backend != .af_xdp) return null;
    const name = cfg.af_xdp_iface orelse return null;
    if (name.len == 0 or name.len > 15) return null;
    var result = InterfaceName{ .len = @intCast(name.len) };
    @memcpy(result.bytes[0..name.len], name);
    return result;
}

/// 从内核 ARP 表（默认 /proc/net/arp）读取条目，预热 zlink ARP 缓存。
/// 防止 zlink 启动时网关 MAC 未知导致断网。
/// 表路径可用 `ZLSTACK_ARP_TABLE` 覆盖，便于测试注入固定 ARP 表实现 hermetic 运行。
pub fn preloadFromKernel(engine: *zlink.Engine, iface: ?InterfaceName) void {
    const name = iface orelse return;
    const path: []const u8 = if (std.c.getenv("ZLSTACK_ARP_TABLE")) |raw|
        std.mem.span(raw)
    else
        os_paths.proc_net_arp;
    // 直接用 linux open 系统调用（避免 std.fs API 在 Zig 0.16 的变动）
    var path_buf: [256:0]u8 = undefined;
    if (path.len >= path_buf.len) {
        std.log.warn("arp_preload: ARP table path too long ({} bytes), skipping", .{path.len});
        return;
    }
    @memcpy(path_buf[0..path.len], path);
    path_buf[path.len] = 0;

    const fd_rc = linux.open(&path_buf, .{ .ACCMODE = .RDONLY }, 0);
    if (linux.errno(fd_rc) != .SUCCESS) {
        std.log.warn("arp_preload: failed to open {s}, errno={any}", .{ path, linux.errno(fd_rc) });
        return;
    }
    const fd: i32 = @intCast(fd_rc);
    defer _ = linux.close(fd);

    var buf: [8192]u8 = undefined;
    const read_rc = linux.read(fd, &buf, buf.len);
    if (linux.errno(read_rc) != .SUCCESS) {
        std.log.warn("arp_preload: failed to read {s}, errno={any}", .{ path, linux.errno(read_rc) });
        return;
    }
    const n: usize = @intCast(read_rc);
    std.log.info("arp_preload: read {} bytes from {s}", .{ n, path });
    if (n == 0) return;

    // 完整读取可能在某个接口标识中途结束。不要将截断的更
    // 长设备名误认为所配置的设备。
    const length = if (n == buf.len) (std.mem.lastIndexOfScalar(u8, buf[0..n], '\n') orelse return) + 1 else n;
    const content = buf[0..length];
    var lines = std.mem.splitScalar(u8, content, '\n');
    _ = lines.next(); // 跳过 header 行

    var now_ns: u64 = 0;
    {
        var ts: linux.timespec = undefined;
        _ = linux.clock_gettime(linux.CLOCK.MONOTONIC, &ts);
        now_ns = @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
    }

    const count = preloadEntries(engine.getArpCache(), &lines, name.slice(), now_ns);
    std.log.warn("arp_preload: preloaded {} ARP entries from kernel", .{count});
}

fn preloadEntries(arp_cache: *zlink.arp.ArpCache, lines: *std.mem.SplitIterator(u8, .scalar), iface: []const u8, now_ns: u64) u32 {
    if (arp_cache.capacity == 0) return 0;
    var count: u32 = 0;
    while (lines.next()) |line| {
        if (line.len < 40) continue;
        const flags = parseFlagsFromArpLine(line) orelse continue;
        if (flags & 0x2 == 0) continue; // Skip incomplete entries
        const ip = parseIpv4FromArpLine(line) orelse continue;
        const mac = parseMacFromArpLine(line) orelse continue;
        const device = parseDeviceFromArpLine(line) orelse continue;
        if (!std.mem.eql(u8, device, iface)) continue;
        if (ip >> 24 == 0 or ip >> 24 >= 224 or mac[0] & 1 != 0 or std.mem.allEqual(u8, &mac, 0)) continue;
        // ATF_PERM 仅适用于配置的静态条目。动态内核邻居必须过期，
        // 以便对端 MAC 变化后能够重新发现。
        if (flags & 0x4 != 0) arp_cache.insertPermanent(ip, mac) else arp_cache.insert(ip, mac, now_ns);
        count += 1;
        std.log.info("arp_preload: cached {} -> {x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2}:{x:0>2} permanent={}", .{
            ip, mac[0], mac[1], mac[2], mac[3], mac[4], mac[5], flags & 0x4 != 0,
        });
    }
    return count;
}

fn parseDeviceFromArpLine(line: []const u8) ?[]const u8 {
    var parts = std.mem.tokenizeAny(u8, line, " \t");
    for (0..5) |_| _ = parts.next() orelse return null;
    return parts.next();
}

/// 解析 /proc/net/arp 行中的 Flags
fn parseFlagsFromArpLine(line: []const u8) ?u32 {
    var parts = std.mem.tokenizeAny(u8, line, " \t");
    _ = parts.next(); // IP
    _ = parts.next(); // HW type
    const flags_str = parts.next() orelse return null;
    if (std.mem.startsWith(u8, flags_str, "0x")) {
        return std.fmt.parseInt(u32, flags_str[2..], 16) catch null;
    }
    return std.fmt.parseInt(u32, flags_str, 16) catch null;
}

/// 解析 /proc/net/arp 行中的 IP 地址
/// 格式: "192.168.2.1 0x1 0x2 2c:b2:1a:17:ab:ec * ens16f0"
fn parseIpv4FromArpLine(line: []const u8) ?u32 {
    var parts = std.mem.tokenizeAny(u8, line, " \t");
    const ip_str = parts.next() orelse return null;
    return zlink.types.ipv4FromString(ip_str);
}

/// 解析 /proc/net/arp 行中的 MAC 地址
fn parseMacFromArpLine(line: []const u8) ?[6]u8 {
    var parts = std.mem.tokenizeAny(u8, line, " \t");
    _ = parts.next(); // IP
    _ = parts.next(); // HW type
    _ = parts.next(); // Flags
    const mac_str = parts.next() orelse return null;
    if (mac_str.len < 17) return null;

    var mac: [6]u8 = undefined;
    var hex_parts = std.mem.splitScalar(u8, mac_str, ':');
    var i: usize = 0;
    while (hex_parts.next()) |hex| : (i += 1) {
        if (i >= 6) return null;
        mac[i] = std.fmt.parseInt(u8, hex, 16) catch return null;
    }
    if (i != 6) return null;
    return mac;
}

test "arp_preload: only the bound interface populates expiring neighbors" {
    var cache = try zlink.arp.ArpCache.init(std.testing.allocator, 8);
    defer cache.deinit();
    cache.setTimeoutNs(50);
    const table =
        "192.0.2.1 0x1 0x2 02:00:00:00:00:01 * eth0\n" ++
        "192.0.2.1 0x1 0x2 02:00:00:00:00:02 * eth1\n" ++
        "192.0.2.2 0x1 0x6 02:00:00:00:00:03 * eth1\n" ++
        "192.0.2.3 0x1 0x2 01:00:00:00:00:04 * eth1\n";
    var lines = std.mem.splitScalar(u8, table, '\n');
    try std.testing.expectEqual(@as(u32, 2), preloadEntries(&cache, &lines, "eth1", 100));
    const dynamic = cache.getNoLru(0xc0000201).?;
    try std.testing.expectEqual([6]u8{ 2, 0, 0, 0, 0, 2 }, dynamic.mac);
    try std.testing.expectEqual(@as(u64, 150), dynamic.expires_at_ns);
    try std.testing.expect(cache.getNoLru(0xc0000202).?.expires_at_ns > 150);
    try std.testing.expect(cache.getNoLru(0xc0000203) == null);
}

test "arp_preload: interface identity is owned and requires AF_XDP binding" {
    var name = [_]u8{ 'e', 't', 'h', '1' };
    var cfg = config.Config{ .backend = .af_xdp, .af_xdp_iface = &name };
    const selected = boundInterface(cfg).?;
    name[3] = '2';
    try std.testing.expectEqualStrings("eth1", selected.slice());
    cfg.af_xdp_iface = "";
    try std.testing.expect(boundInterface(cfg) == null);
    cfg.af_xdp_iface = "1234567890123456";
    try std.testing.expect(boundInterface(cfg) == null);
    cfg.backend = .tap;
    cfg.af_xdp_iface = "eth1";
    try std.testing.expect(boundInterface(cfg) == null);
    cfg.backend = .dpdk;
    cfg.dpdk_interface = "0000:00:01.0";
    try std.testing.expect(boundInterface(cfg) == null);
}
