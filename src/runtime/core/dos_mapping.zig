//! 将 zlstack `[zlink]` DoS 配置映射到 zlink `Config.dos`。
const zlink = @import("zlink");
const config = @import("../../config.zig");

pub fn apply(zcfg: *zlink.Config, cfg: config.Config) void {
    zcfg.dos.rate_limit.max_syn_per_sec = cfg.dos_max_syn_per_sec;
    zcfg.dos.rate_limit.max_udp_per_sec = cfg.dos_max_udp_per_sec;
    zcfg.dos.rate_limit.max_icmp_per_sec = cfg.dos_max_icmp_per_sec;
    zcfg.dos.rate_limit.enable_udp_limit = cfg.dos_enable_udp_limit;
    zcfg.dos.rate_limit.enable_icmp_limit = cfg.dos_enable_icmp_limit;
    zcfg.dos.enable_syn_cookie = cfg.dos_enable_syn_cookie;
    zcfg.dos.max_half_open_connections = cfg.dos_max_half_open_connections;
    zcfg.dos.max_connections_per_ip = cfg.dos_max_connections_per_ip;
}

test "dos mapping: zlstack fields reach zlink Config.dos" {
    const testing = std.testing;
    const cfg = config.Config{
        .dos_max_syn_per_sec = 1234,
        .dos_max_udp_per_sec = 567,
        .dos_max_icmp_per_sec = 89,
        .dos_enable_udp_limit = false,
        .dos_enable_icmp_limit = false,
        .dos_enable_syn_cookie = false,
        .dos_max_half_open_connections = 42,
        .dos_max_connections_per_ip = 7,
    };
    var zcfg = zlink.defaultConfig();
    apply(&zcfg, cfg);
    try testing.expectEqual(@as(u32, 1234), zcfg.dos.rate_limit.max_syn_per_sec);
    try testing.expectEqual(@as(u32, 567), zcfg.dos.rate_limit.max_udp_per_sec);
    try testing.expectEqual(@as(u32, 89), zcfg.dos.rate_limit.max_icmp_per_sec);
    try testing.expectEqual(false, zcfg.dos.rate_limit.enable_udp_limit);
    try testing.expectEqual(false, zcfg.dos.rate_limit.enable_icmp_limit);
    try testing.expectEqual(false, zcfg.dos.enable_syn_cookie);
    try testing.expectEqual(@as(u32, 42), zcfg.dos.max_half_open_connections);
    try testing.expectEqual(@as(u32, 7), zcfg.dos.max_connections_per_ip);
}

const std = @import("std");
