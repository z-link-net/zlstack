const std = @import("std");

var enabled_state = std.atomic.Value(u8).init(0);
var seen: [8][65536]u32 = [_][65536]u32{[_]u32{0} ** 65536} ** 8;

pub fn enabled() bool {
    const state = enabled_state.load(.monotonic);
    if (state != 0) return state == 2;
    const on = if (std.c.getenv("ZLSTACK_RX_RETRANS_TRACE")) |v| v[0] != 0 else false;
    enabled_state.store(if (on) 2 else 1, .monotonic);
    return on;
}

fn parseTcpData(frame: []const u8) ?struct { sport: u16, seq: u32, flags: u8 } {
    if (frame.len < 54) return null;
    if (frame[12] != 0x08 or frame[13] != 0x00 or frame[23] != 6) return null;
    const ihl: usize = @as(usize, frame[14] & 0x0f) * 4;
    if (ihl < 20) return null;
    const off = 14 + ihl;
    if (frame.len < off + 20) return null;
    const total_len: usize = (@as(usize, frame[16]) << 8) | frame[17];
    const tcp_hl: usize = @as(usize, frame[off + 12] >> 4) * 4;
    if (tcp_hl < 20 or total_len <= ihl + tcp_hl) return null;
    const sport = (@as(u16, frame[off]) << 8) | frame[off + 1];
    const seq = std.mem.readInt(u32, frame[off + 4 ..][0..4], .big);
    const flags = frame[off + 13];
    return .{ .sport = sport, .seq = seq, .flags = flags };
}

var seen_at_ns: [8][65536]u64 = [_][65536]u64{[_]u64{0} ** 65536} ** 8;

inline fn monoNowNs() u64 {
    return @import("util.zig").monotonicNowNs();
}

pub fn observe(stage: u8, frame: []const u8) void {
    if (!enabled()) return;
    const p = parseTcpData(frame) orelse return;
    if (stage >= seen.len) return;
    if (seen[stage][p.sport] == p.seq and p.seq != 0) {
        const names = [_][]const u8{ "af_xdp", "io_scratch", "submit_entry", "typed_accepted", "app_poll", "app_materialized", "app_committed", "engine_call" };
        const now = monoNowNs();
        const age_ms: u64 = if (now > seen_at_ns[stage][p.sport]) (now - seen_at_ns[stage][p.sport]) / std.time.ns_per_ms else 0;
        std.log.warn("RX_RETRANS_TRACE|ts_ns={d}|age_ms={d}|stage={s}|port={d}|seq={d}|flags=0x{x}", .{ now, age_ms, names[stage], p.sport, p.seq, p.flags });
    } else {
        seen[stage][p.sport] = p.seq;
        seen_at_ns[stage][p.sport] = monoNowNs();
    }
}

pub fn logDrop(tag: []const u8, frame: ?[]const u8) void {
    if (frame) |f| {
        if (parseTcpData(f)) |p| {
            std.log.warn("RX_DRAIN_DROP|tag={s}|port={d}|seq={d}|flags=0x{x}", .{ tag, p.sport, p.seq, p.flags });
            return;
        }
    }
    std.log.warn("RX_DRAIN_DROP|tag={s}", .{tag});
}
