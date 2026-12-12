//! mgmt_mirror.zig — 管理面 mirror 命令族
//
//! 从 mgmt_server.zig 拆出：tap mirror 的 status/enable/disable 路由。
//! 由 mgmt_server.zig 引用以保持命令行为不变。

const std = @import("std");
const swallowed = @import("../common/swallowed.zig");

/// `mirror` 命令族：status / enable(含参数解析) / disable。enable 失败时把错误写入
/// response，由 handleConnection 末尾统一 flush（与原内联分支的提前 writeAllReliable+return 输出等价）。
pub fn routeMirror(writer: anytype, it: anytype) void {
    const tap_mirror = @import("tap_mirror.zig");
    const sub = it.next() orelse "status";
    if (std.mem.eql(u8, sub, "status")) {
        const st = tap_mirror.global_tap_mirror.getStatus();
        writer.print("enabled={}\ndev_name={s}\nsample_rate={d}\nport_filter={d}\nmirrored_packets={d}\ndropped_packets={d}\nqueue_occupancy={d}\n", .{
            st.enabled,
            std.mem.sliceTo(&st.dev_name, 0),
            st.sample_rate,
            st.port_filter,
            st.mirrored_packets,
            st.dropped_packets,
            st.queue_occupancy,
        }) catch {
            swallowed.note(.mgmt_io);
        };
    } else if (std.mem.eql(u8, sub, "on") or std.mem.eql(u8, sub, "enable")) {
        var dev: []const u8 = "zl0";
        var rate: u32 = 1;
        var port: u16 = 0;
        var src_port: u16 = 0;
        var proto: u8 = 0;

        while (it.next()) |token| {
            if (std.mem.eql(u8, token, "--dev") or std.mem.eql(u8, token, "-d")) {
                if (it.next()) |d| dev = d;
            } else if (std.mem.eql(u8, token, "--rate") or std.mem.eql(u8, token, "-r")) {
                if (it.next()) |r| rate = std.fmt.parseInt(u32, r, 10) catch 1;
            } else if (std.mem.eql(u8, token, "--port") or std.mem.eql(u8, token, "-p")) {
                if (it.next()) |p| port = std.fmt.parseInt(u16, p, 10) catch 0;
            } else if (std.mem.eql(u8, token, "--src-port")) {
                if (it.next()) |sp| src_port = std.fmt.parseInt(u16, sp, 10) catch 0;
            } else if (std.mem.eql(u8, token, "--proto")) {
                if (it.next()) |pr| {
                    if (std.mem.eql(u8, pr, "tcp") or std.mem.eql(u8, pr, "TCP")) {
                        proto = 6;
                    } else if (std.mem.eql(u8, pr, "udp") or std.mem.eql(u8, pr, "UDP")) {
                        proto = 17;
                    } else {
                        proto = std.fmt.parseInt(u8, pr, 10) catch 0;
                    }
                }
            } else {
                if (std.fmt.parseInt(u32, token, 10)) |v| {
                    rate = v;
                } else |_| dev = token;
            }
        }

        tap_mirror.global_tap_mirror.enable(dev, rate, port) catch |err| {
            writer.print("error: failed to enable tap mirror: {any}\n", .{err}) catch {
                swallowed.note(.mgmt_io);
            };
            return;
        };
        if (src_port != 0 or proto != 0) {
            tap_mirror.global_tap_mirror.setFiveTuple(.{
                .dst_port = port,
                .src_port = src_port,
                .proto = proto,
            });
        }
        writer.print("ok: tap mirror enabled dev={s} rate={d} port={d} src_port={d} proto={d}\n", .{ dev, rate, port, src_port, proto }) catch {
            swallowed.note(.mgmt_io);
        };
    } else if (std.mem.eql(u8, sub, "off") or std.mem.eql(u8, sub, "disable")) {
        tap_mirror.global_tap_mirror.disable();
        writer.writeAll("ok: tap mirror disabled\n") catch {
            swallowed.note(.mgmt_io);
        };
    }
}
