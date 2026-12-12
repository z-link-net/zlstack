// debug-print-surface: zlstat CLI 将用法、错误与统计写入 stdout/stderr。
//! zlstat 统计读取器：从二进制统计快照读取并输出。
const std = @import("std");
const os_paths = @import("os_paths");
const zabi = @import("zlstack_abi");

pub const StatsSnapshot = extern struct {
    rx_packets: u64 = 0,
    tx_packets: u64 = 0,
    rx_bytes: u64 = 0,
    tx_bytes: u64 = 0,
    errors: u64 = 0,
    session_lookup_hits: u64 = 0,
    session_lookup_misses: u64 = 0,
    listener_lookup_hits: u64 = 0,
    listener_lookup_misses: u64 = 0,
    session_inserts: u64 = 0,
    session_evictions: u64 = 0,
};

/// 与 zlstackd mgmt_server 共用的文件头契约（16B）：
///   magic='ZLST' / version=1 / flags / snapshot_size / reserved
/// 只接受带头的 versioned 文件；无魔数或版本不符一律拒绝。
pub const STATS_FILE_MAGIC: u32 = zabi.contract.magic.stats_file;
pub const STATS_FILE_VERSION: u16 = zabi.contract.stats_file_version;

pub const StatsFileHeader = extern struct {
    magic: u32,
    version: u16,
    flags: u16,
    snapshot_size: u32,
    reserved: u32,
};

extern "c" fn getenv(name: [*:0]const u8) ?[*:0]u8;

fn printUsage() void {
    std.debug.print(
        \\Usage: zlstat-bin [options]
        \\Options:
        \\  --all             Display full binary statistics and lookup hit ratios
        \\  --interval, -i <N> Sample and refresh statistics every N seconds
        \\  -h, --help        Display this help message
        \\
    , .{});
}

fn readAndPrint(path_c: [*:0]const u8, show_all: bool, sample_mode: []const u8, period_ms: u32, prev: ?StatsSnapshot) ?StatsSnapshot {
    _ = show_all;
    const fd = std.os.linux.open(path_c, .{}, 0);
    if (std.os.linux.errno(fd) != .SUCCESS) {
        std.debug.print("Error: Could not open stats.bin at {s}\n", .{path_c});
        return null;
    }
    defer _ = std.os.linux.close(@intCast(fd));

    var raw: [@sizeOf(StatsFileHeader) + @sizeOf(StatsSnapshot)]u8 = undefined;
    const raw_read = std.os.linux.read(@intCast(fd), &raw, raw.len);
    if (std.os.linux.errno(raw_read) != .SUCCESS or raw_read == 0) {
        std.debug.print("Error: Could not read stats.bin at {s} (errno={d})\n", .{ path_c, @intFromEnum(std.os.linux.errno(raw_read)) });
        return null;
    }
    const bytes_read: usize = @intCast(raw_read);

    if (bytes_read < @sizeOf(StatsFileHeader)) {
        std.debug.print("Error: Read {d} bytes, expected at least {d} (header)\n", .{ bytes_read, @sizeOf(StatsFileHeader) });
        return null;
    }
    var header: StatsFileHeader = undefined;
    @memcpy(std.mem.asBytes(&header), raw[0..@sizeOf(StatsFileHeader)]);
    if (header.magic != STATS_FILE_MAGIC) {
        std.debug.print("Error: stats.bin magic mismatch (expect 0x{X:0>8})\n", .{STATS_FILE_MAGIC});
        return null;
    }
    if (header.version != STATS_FILE_VERSION) {
        std.debug.print("Error: Unsupported stats.bin version {d} (expect {d})\n", .{ header.version, STATS_FILE_VERSION });
        return null;
    }
    if (header.snapshot_size != @sizeOf(StatsSnapshot)) {
        std.debug.print("Error: stats.bin snapshot_size {d} != {d} (ABI drift)\n", .{ header.snapshot_size, @sizeOf(StatsSnapshot) });
        return null;
    }
    const offset = @sizeOf(StatsFileHeader);
    if (bytes_read < offset + @sizeOf(StatsSnapshot)) {
        std.debug.print("Error: Read {d} bytes, expected {d} (header+snapshot)\n", .{ bytes_read, offset + @sizeOf(StatsSnapshot) });
        return null;
    }
    var snapshot: StatsSnapshot = std.mem.zeroes(StatsSnapshot);
    @memcpy(std.mem.asBytes(&snapshot), raw[offset..][0..@sizeOf(StatsSnapshot)]);

    const sess_total = snapshot.session_lookup_hits + snapshot.session_lookup_misses;
    const sess_ratio: f64 = if (sess_total > 0)
        (@as(f64, @floatFromInt(snapshot.session_lookup_hits)) * 100.0) / @as(f64, @floatFromInt(sess_total))
    else
        0.0;

    const listen_total = snapshot.listener_lookup_hits + snapshot.listener_lookup_misses;
    const listen_ratio: f64 = if (listen_total > 0)
        (@as(f64, @floatFromInt(snapshot.listener_lookup_hits)) * 100.0) / @as(f64, @floatFromInt(listen_total))
    else
        0.0;

    // 输出格式版本：新增/重命名字段时递增，供采集侧拒绝不兼容文本。
    std.debug.print("format_version=1\n", .{});
    std.debug.print("stats_format=v1\n", .{});
    std.debug.print("sample_mode={s} sample_period_ms={d}\n", .{ sample_mode, period_ms });
    std.debug.print("--- ZLStack Binary Stats (Ultra Fast / Raw Syscall) ---\n", .{});
    if (prev) |p| {
        std.debug.print("rx_packets: {d} (delta: +{d})\n", .{ snapshot.rx_packets, snapshot.rx_packets -% p.rx_packets });
        std.debug.print("tx_packets: {d} (delta: +{d})\n", .{ snapshot.tx_packets, snapshot.tx_packets -% p.tx_packets });
        std.debug.print("rx_bytes: {d} (delta: +{d})\n", .{ snapshot.rx_bytes, snapshot.rx_bytes -% p.rx_bytes });
        std.debug.print("tx_bytes: {d} (delta: +{d})\n", .{ snapshot.tx_bytes, snapshot.tx_bytes -% p.tx_bytes });
        std.debug.print("errors: {d} (delta: +{d})\n", .{ snapshot.errors, snapshot.errors -% p.errors });
    } else {
        std.debug.print("rx_packets: {d}\n", .{snapshot.rx_packets});
        std.debug.print("tx_packets: {d}\n", .{snapshot.tx_packets});
        std.debug.print("rx_bytes: {d}\n", .{snapshot.rx_bytes});
        std.debug.print("tx_bytes: {d}\n", .{snapshot.tx_bytes});
        std.debug.print("errors: {d}\n", .{snapshot.errors});
    }
    std.debug.print("session_lookup_hits: {d}\n", .{snapshot.session_lookup_hits});
    std.debug.print("session_lookup_misses: {d}\n", .{snapshot.session_lookup_misses});
    std.debug.print("session_hit_ratio: {d:.2}%\n", .{sess_ratio});
    std.debug.print("listener_lookup_hits: {d}\n", .{snapshot.listener_lookup_hits});
    std.debug.print("listener_lookup_misses: {d}\n", .{snapshot.listener_lookup_misses});
    std.debug.print("listener_hit_ratio: {d:.2}%\n", .{listen_ratio});
    std.debug.print("session_inserts: {d}\n", .{snapshot.session_inserts});
    std.debug.print("session_evictions: {d}\n", .{snapshot.session_evictions});
    return snapshot;
}

pub fn main(init: std.process.Init.Minimal) !void {
    const allocator = std.heap.c_allocator;
    const args = init.args.toSlice(allocator) catch |err| {
        std.log.err("Failed to parse arguments: {any}", .{err});
        return err;
    };
    defer allocator.free(args);

    var show_all: bool = false;
    var interval_s: u32 = 0;
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            printUsage();
            return;
        } else if (std.mem.eql(u8, arg, "--all")) {
            show_all = true;
        } else if (std.mem.eql(u8, arg, "--interval") or std.mem.eql(u8, arg, "-i")) {
            if (i + 1 < args.len) {
                i += 1;
                interval_s = std.fmt.parseInt(u32, args[i], 10) catch 1;
            } else {
                interval_s = 1;
            }
        }
    }

    const path_c = getenv("STATS_BIN") orelse os_paths.stats_bin.ptr;

    if (interval_s == 0) {
        _ = readAndPrint(path_c, show_all, "instant", 0, null);
        return;
    }

    var prev: ?StatsSnapshot = null;
    while (true) {
        const cur = readAndPrint(path_c, show_all, "delta", interval_s * 1000, prev);
        if (cur) |c| {
            prev = c;
        }
        _ = std.os.linux.nanosleep(&.{ .sec = @intCast(interval_s), .nsec = 0 }, null);
    }
}
