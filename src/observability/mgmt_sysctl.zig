//! mgmt_sysctl.zig — 管理面 sysctl 键表与读写路由
//
//! 从 mgmt_server.zig 拆出：sysctl 键规格、列出/查询/设置实现。
//! 由 mgmt_server.zig 引用以保持命令行为不变。

const std = @import("std");
const config_access = @import("../config_access.zig");
const config_mod = @import("../config.zig");
const swallowed = @import("../common/swallowed.zig");

const SysctlMutability = enum {
    runtime,
    restart_required,

    fn label(self: SysctlMutability) []const u8 {
        return switch (self) {
            .runtime => "runtime",
            .restart_required => "restart_required",
        };
    }
};

const SysctlKey = enum {
    log_level,
    zlink_max_tcp_conn,
    zlink_tcp_msl_ms,
    net_backend,
    net_interface,
    global_workers,
    global_app_shard_count,
    global_rx_spsc_capacity,
    mem_umem_size_mb,
    af_xdp_queue_count,
    af_xdp_rx_entries,
    af_xdp_tx_entries,
    af_xdp_fill_entries,
    af_xdp_comp_entries,
    af_xdp_lend_chunks,
    af_xdp_hugepages,
    zlink_max_rx_frames_per_conn,
    zlink_pool_size_2048,
    stats_sample_interval_ms,
    stats_idle_sleep_us,
    stats_heap_trim_interval_ms,
    zlink_flow_ctrl_enabled,
    zlink_flow_ctrl_sample_interval_ms,
    global_reclaim_gc_budget,
    global_reclaim_gc_scan_limit,
    global_reclaim_terminal_timeout_ms,
    global_reclaim_closed_force_timeout_ms,
    global_time_wait_reclaim_timeout_ms,
    global_ingress_pressure_idle_ms,
    global_ingress_pressure_expire_budget,
    global_cid_route_idle_ms,
    global_cid_route_expire_budget,
};

const SysctlSpec = struct {
    name: []const u8,
    key: SysctlKey,
    mutability: SysctlMutability,
};

const sysctl_specs = [_]SysctlSpec{
    .{ .name = "log.level", .key = .log_level, .mutability = .runtime },
    .{ .name = "zlink.max_tcp_conn", .key = .zlink_max_tcp_conn, .mutability = .runtime },
    .{ .name = "zlink.tcp_msl_ms", .key = .zlink_tcp_msl_ms, .mutability = .runtime },
    .{ .name = "net.backend", .key = .net_backend, .mutability = .restart_required },
    .{ .name = "net.interface", .key = .net_interface, .mutability = .restart_required },
    .{ .name = "global.workers", .key = .global_workers, .mutability = .restart_required },
    .{ .name = "global.app_shard_count", .key = .global_app_shard_count, .mutability = .restart_required },
    .{ .name = "global.rx_spsc_capacity", .key = .global_rx_spsc_capacity, .mutability = .restart_required },
    .{ .name = "mem.umem_size_mb", .key = .mem_umem_size_mb, .mutability = .restart_required },
    .{ .name = "af_xdp.queue_count", .key = .af_xdp_queue_count, .mutability = .restart_required },
    .{ .name = "af_xdp.rx_entries", .key = .af_xdp_rx_entries, .mutability = .restart_required },
    .{ .name = "af_xdp.tx_entries", .key = .af_xdp_tx_entries, .mutability = .restart_required },
    .{ .name = "af_xdp.fill_entries", .key = .af_xdp_fill_entries, .mutability = .restart_required },
    .{ .name = "af_xdp.comp_entries", .key = .af_xdp_comp_entries, .mutability = .restart_required },
    .{ .name = "af_xdp.lend_chunks", .key = .af_xdp_lend_chunks, .mutability = .restart_required },
    .{ .name = "af_xdp.hugepages", .key = .af_xdp_hugepages, .mutability = .restart_required },
    .{ .name = "zlink.max_rx_frames_per_conn", .key = .zlink_max_rx_frames_per_conn, .mutability = .restart_required },
    .{ .name = "zlink.pool_size_2048", .key = .zlink_pool_size_2048, .mutability = .restart_required },
    .{ .name = "stats.sample_interval_ms", .key = .stats_sample_interval_ms, .mutability = .runtime },
    .{ .name = "stats.idle_sleep_us", .key = .stats_idle_sleep_us, .mutability = .runtime },
    .{ .name = "stats.heap_trim_interval_ms", .key = .stats_heap_trim_interval_ms, .mutability = .runtime },
    .{ .name = "zlink.flow_ctrl_enabled", .key = .zlink_flow_ctrl_enabled, .mutability = .runtime },
    .{ .name = "zlink.flow_ctrl_sample_interval_ms", .key = .zlink_flow_ctrl_sample_interval_ms, .mutability = .runtime },
    .{ .name = "global.reclaim_gc_budget", .key = .global_reclaim_gc_budget, .mutability = .runtime },
    .{ .name = "global.reclaim_gc_scan_limit", .key = .global_reclaim_gc_scan_limit, .mutability = .runtime },
    .{ .name = "global.reclaim_terminal_timeout_ms", .key = .global_reclaim_terminal_timeout_ms, .mutability = .runtime },
    .{ .name = "global.reclaim_closed_force_timeout_ms", .key = .global_reclaim_closed_force_timeout_ms, .mutability = .runtime },
    .{ .name = "global.time_wait_reclaim_timeout_ms", .key = .global_time_wait_reclaim_timeout_ms, .mutability = .runtime },
    .{ .name = "global.ingress_pressure_idle_ms", .key = .global_ingress_pressure_idle_ms, .mutability = .runtime },
    .{ .name = "global.ingress_pressure_expire_budget", .key = .global_ingress_pressure_expire_budget, .mutability = .runtime },
    .{ .name = "global.cid_route_idle_ms", .key = .global_cid_route_idle_ms, .mutability = .runtime },
    .{ .name = "global.cid_route_expire_budget", .key = .global_cid_route_expire_budget, .mutability = .runtime },
};

fn findSysctlSpec(name: []const u8) ?SysctlSpec {
    for (sysctl_specs) |spec| {
        if (std.mem.eql(u8, spec.name, name)) return spec;
    }
    return null;
}

fn writeSysctlEntry(writer: anytype, spec: SysctlSpec) void {
    const log_mod = @import("../common/log.zig");
    const cfg = config_access.get();
    const tag = spec.mutability.label();
    const res = switch (spec.key) {
        .log_level => writer.print("{s} = {s} [{s}]\n", .{ spec.name, @tagName(log_mod.getLevel()), tag }),
        .zlink_max_tcp_conn => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtMaxTcpConn(), tag }),
        .zlink_tcp_msl_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtTcpMslMs(), tag }),
        .net_backend => writer.print("{s} = {s} [{s}]\n", .{ spec.name, @tagName(cfg.backend), tag }),
        .net_interface => writer.print("{s} = {s} [{s}]\n", .{ spec.name, cfg.af_xdp_iface orelse "auto", tag }),
        .global_workers => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.workers, tag }),
        .global_app_shard_count => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.app_shard_count, tag }),
        .global_rx_spsc_capacity => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.rx_spsc_capacity, tag }),
        .mem_umem_size_mb => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_umem_bytes / (1024 * 1024), tag }),
        .af_xdp_queue_count => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_queue_count, tag }),
        .af_xdp_rx_entries => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_rx_entries, tag }),
        .af_xdp_tx_entries => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_tx_entries, tag }),
        .af_xdp_fill_entries => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_fill_entries, tag }),
        .af_xdp_comp_entries => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_comp_entries, tag }),
        .af_xdp_lend_chunks => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.af_xdp_lend_chunks, tag }),
        .af_xdp_hugepages => writer.print("{s} = {} [{s}]\n", .{ spec.name, cfg.af_xdp_hugepages, tag }),
        .zlink_max_rx_frames_per_conn => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.max_rx_frames_per_conn, tag }),
        .zlink_pool_size_2048 => writer.print("{s} = {d} [{s}]\n", .{ spec.name, cfg.pool_size_2048, tag }),
        .stats_sample_interval_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtStatsSampleIntervalMs(), tag }),
        .stats_idle_sleep_us => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtStatsIdleSleepUs(), tag }),
        .stats_heap_trim_interval_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtHeapTrimIntervalMs(), tag }),
        .zlink_flow_ctrl_enabled => writer.print("{s} = {} [{s}]\n", .{ spec.name, config_mod.rtFlowCtrlEnabled(), tag }),
        .zlink_flow_ctrl_sample_interval_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtFlowCtrlSampleIntervalMs(), tag }),
        .global_reclaim_gc_budget => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtReclaimGcBudget(), tag }),
        .global_reclaim_gc_scan_limit => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtReclaimGcScanLimit(), tag }),
        .global_reclaim_terminal_timeout_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtReclaimTerminalTimeoutMs(), tag }),
        .global_reclaim_closed_force_timeout_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtReclaimClosedForceTimeoutMs(), tag }),
        .global_time_wait_reclaim_timeout_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtTimeWaitReclaimTimeoutMs(), tag }),
        .global_ingress_pressure_idle_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtIngressPressureIdleMs(), tag }),
        .global_ingress_pressure_expire_budget => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtIngressPressureExpireBudget(), tag }),
        .global_cid_route_idle_ms => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtCidRouteIdleMs(), tag }),
        .global_cid_route_expire_budget => writer.print("{s} = {d} [{s}]\n", .{ spec.name, config_mod.rtCidRouteExpireBudget(), tag }),
    };
    res catch {
        swallowed.note(.mgmt_io);
    };
}

fn applySysctlSet(writer: anytype, key_name: []const u8, raw_val: []const u8) void {
    const spec = findSysctlSpec(key_name) orelse {
        writer.print("error: unknown sysctl key '{s}'\n", .{key_name}) catch {
            swallowed.note(.mgmt_io);
        };
        return;
    };
    if (spec.mutability == .restart_required) {
        writer.print("error: '{s}' requires daemon restart (restart_required)\n", .{spec.name}) catch {
            swallowed.note(.mgmt_io);
        };
        return;
    }

    switch (spec.key) {
        .log_level => {
            const log_mod = @import("../common/log.zig");
            const level: log_mod.Level = if (std.mem.eql(u8, raw_val, "err"))
                .err
            else if (std.mem.eql(u8, raw_val, "warn"))
                .warn
            else if (std.mem.eql(u8, raw_val, "info"))
                .info
            else if (std.mem.eql(u8, raw_val, "debug"))
                .debug
            else {
                writer.print("error: invalid log.level '{s}' (expected err|warn|info|debug)\n", .{raw_val}) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            log_mod.setLevel(level);
            writer.print("ok: log.level = {s} (runtime)\n", .{@tagName(level)}) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .zlink_max_tcp_conn => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for zlink.max_tcp_conn: '{s}'\n", .{raw_val}) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            const current = config_mod.rtMaxTcpConn();
            if (parsed == 0 or parsed > current) {
                writer.print("error: zlink.max_tcp_conn can only shrink at runtime (1..={d}); enlarging requires daemon restart\n", .{current}) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            const applied = config_mod.rtSetMaxTcpConn(parsed);
            writer.print("ok: zlink.max_tcp_conn = {d} (runtime)\n", .{applied}) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .zlink_tcp_msl_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for zlink.tcp_msl_ms: '{s}'\n", .{raw_val}) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (parsed < 10 or parsed > 60_000) {
                writer.writeAll("error: zlink.tcp_msl_ms must be within 10..=60000\n") catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            config_mod.rtSetTcpMslMs(parsed);
            writer.print("ok: zlink.tcp_msl_ms = {d} (runtime)\n", .{parsed}) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .zlink_flow_ctrl_enabled => {
            const on: bool = if (std.mem.eql(u8, raw_val, "true") or std.mem.eql(u8, raw_val, "1"))
                true
            else if (std.mem.eql(u8, raw_val, "false") or std.mem.eql(u8, raw_val, "0"))
                false
            else {
                writer.print("error: invalid bool for {s}: '{s}' (expected true|false)\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            config_mod.rtSetFlowCtrlEnabled(on);
            writer.print("ok: {s} = {} (runtime)\n", .{ spec.name, on }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .stats_sample_interval_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetStatsSampleIntervalMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .stats_idle_sleep_us => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetStatsIdleSleepUs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .stats_heap_trim_interval_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetHeapTrimIntervalMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .zlink_flow_ctrl_sample_interval_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetFlowCtrlSampleIntervalMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_reclaim_gc_budget => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetReclaimGcBudget(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_reclaim_gc_scan_limit => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetReclaimGcScanLimit(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_reclaim_terminal_timeout_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetReclaimTerminalTimeoutMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_reclaim_closed_force_timeout_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetReclaimClosedForceTimeoutMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_time_wait_reclaim_timeout_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetTimeWaitReclaimTimeoutMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_ingress_pressure_idle_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetIngressPressureIdleMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_ingress_pressure_expire_budget => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetIngressPressureExpireBudget(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_cid_route_idle_ms => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetCidRouteIdleMs(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        .global_cid_route_expire_budget => {
            const parsed = std.fmt.parseUnsigned(u32, raw_val, 10) catch {
                writer.print("error: invalid u32 for {s}: '{s}'\n", .{ spec.name, raw_val }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            if (!config_mod.rtSetCidRouteExpireBudget(parsed)) {
                writer.print("error: {s} value {d} out of range\n", .{ spec.name, parsed }) catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            }
            writer.print("ok: {s} = {d} (runtime)\n", .{ spec.name, parsed }) catch {
                swallowed.note(.mgmt_io);
            };
        },
        else => unreachable, // unreachable-proof: all .runtime keys are handled above
    }
}

/// `sysctl` 命令族：list / get <key> / set <key>=<val>（区分 runtime 与 restart_required）。
pub fn routeSysctl(writer: anytype, it: anytype) void {
    const sub = it.next() orelse "list";
    if (std.mem.eql(u8, sub, "list") or std.mem.eql(u8, sub, "-a")) {
        for (sysctl_specs) |spec| {
            writeSysctlEntry(writer, spec);
        }
        return;
    }
    if (std.mem.eql(u8, sub, "get")) {
        const key_name = it.next() orelse {
            writer.writeAll("error: sysctl get requires <key>\n") catch {
                swallowed.note(.mgmt_io);
            };
            return;
        };
        const spec = findSysctlSpec(key_name) orelse {
            writer.print("error: unknown sysctl key '{s}'\n", .{key_name}) catch {
                swallowed.note(.mgmt_io);
            };
            return;
        };
        writeSysctlEntry(writer, spec);
        return;
    }
    if (std.mem.eql(u8, sub, "set") or std.mem.eql(u8, sub, "-w")) {
        const arg = it.next() orelse {
            writer.writeAll("error: sysctl set requires <key>=<value>\n") catch {
                swallowed.note(.mgmt_io);
            };
            return;
        };
        if (std.mem.indexOfScalar(u8, arg, '=')) |eq| {
            applySysctlSet(writer, arg[0..eq], arg[eq + 1 ..]);
        } else {
            const val = it.next() orelse {
                writer.writeAll("error: sysctl set requires <key>=<value>\n") catch {
                    swallowed.note(.mgmt_io);
                };
                return;
            };
            applySysctlSet(writer, arg, val);
        }
        return;
    }
    writer.writeAll("usage: sysctl [list|get <key>|set <key>=<value>]\n") catch {
        swallowed.note(.mgmt_io);
    };
}
