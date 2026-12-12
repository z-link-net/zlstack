//! ZLStack 虚拟 TAP 抓包镜像通道
//!
//! 在数据面关键路径上提供无锁、零反压的在线报文采样与镜像能力。
//! 开启诊断模式时，将指定采样或匹配五元组的报文头（默认抓取前 256 字节）
//! 投递至无锁环形队列，由后台独立的 TapWriter 线程写入宿主机虚拟 TAP 网卡（zl-tap0），
//! 彻底恢复使用 tcpdump -i zl-tap0 抓包排障的能力。

const std = @import("std");
const os_paths = @import("../common/os_paths.zig");
const os_compat = @import("../common/os_compat.zig");

pub const SNAPLEN: usize = 256;
pub const RING_CAPACITY: usize = 4096;
const IFNAMSIZ: usize = 16;
const IFF_TAP: c_short = 0x0002;
const IFF_NO_PI: c_short = 0x1000;
const TUNSETIFF: u32 = 0x400454ca;

const ifreq = extern struct {
    ifr_name: [IFNAMSIZ]u8 = [_]u8{0} ** IFNAMSIZ,
    ifr_flags: c_short = 0,
    pad: [22]u8 = [_]u8{0} ** 22,
};

pub const MirroredPacket = struct {
    len: u16 = 0,
    data: [SNAPLEN]u8 = undefined,
};

pub const FiveTupleFilter = struct {
    src_ip: u32 = 0, // 主机字节序，0 = 任意
    dst_ip: u32 = 0,
    src_port: u16 = 0, // 0 = 任意
    dst_port: u16 = 0,
    proto: u8 = 0, // 0 = 任意, 6 = TCP, 17 = UDP
};

pub const TapMirrorStatus = struct {
    enabled: bool,
    dev_name: [IFNAMSIZ]u8,
    sample_rate: u32,
    port_filter: u16,
    has_five_tuple: bool = false,
    mirrored_packets: u64,
    dropped_packets: u64,
    queue_occupancy: usize,
};

pub const TapMirror = struct {
    enabled: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    sample_rate: std.atomic.Value(u32) = std.atomic.Value(u32).init(1),
    port_filter: std.atomic.Value(u16) = std.atomic.Value(u16).init(0),
    sample_counter: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    // 五元组精确过滤
    five_tuple_src_ip: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    five_tuple_dst_ip: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    five_tuple_src_port: std.atomic.Value(u16) = std.atomic.Value(u16).init(0),
    five_tuple_dst_port: std.atomic.Value(u16) = std.atomic.Value(u16).init(0),
    five_tuple_proto: std.atomic.Value(u8) = std.atomic.Value(u8).init(0),

    dev_name: [IFNAMSIZ]u8 = [_]u8{0} ** IFNAMSIZ,
    dev_len: usize = 0,
    tap_fd: std.atomic.Value(i32) = std.atomic.Value(i32).init(-1),

    // SPSC / MPSC 环形队列
    buffer: [RING_CAPACITY]MirroredPacket = undefined,
    head: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    tail: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),

    mirrored_packets: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    dropped_packets: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    thread: ?std.Thread = null,
    running: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    pub fn init() TapMirror {
        var m: TapMirror = .{};
        const default_name = "zl0";
        @memcpy(m.dev_name[0..default_name.len], default_name);
        m.dev_len = default_name.len;
        return m;
    }

    /// 打开 Linux /dev/net/tun 并创建指定名称的 TAP 设备，自动将网卡置为 UP 状态
    fn openTunDevice(name: []const u8) !i32 {
        const path = os_paths.dev_net_tun;
        var path_buf: [32:0]u8 = undefined;
        @memcpy(path_buf[0..path.len], path);
        const O_RDWR: u32 = 2;
        const O_NONBLOCK: u32 = 0o4000;
        const os_flags = @as(std.os.linux.O, @bitCast(O_RDWR | O_NONBLOCK));
        const fd = std.os.linux.open(&path_buf, os_flags, 0);
        if (std.os.linux.errno(fd) != .SUCCESS) {
            return error.TunOpenFailed;
        }
        const tap_fd: i32 = @intCast(fd);
        errdefer _ = std.os.linux.close(tap_fd);

        var req: ifreq = .{
            .ifr_flags = IFF_TAP | IFF_NO_PI,
        };
        const clen = @min(name.len, IFNAMSIZ - 1);
        @memcpy(req.ifr_name[0..clen], name[0..clen]);
        req.ifr_name[clen] = 0;

        const rc = std.os.linux.ioctl(tap_fd, TUNSETIFF, @intFromPtr(&req));
        if (std.os.linux.errno(rc) != .SUCCESS) {
            return error.TunIoctlFailed;
        }

        // 尝试自动将虚拟 TAP 设备置为 UP 状态 (IFF_UP | IFF_RUNNING)
        const sock_fd = std.os.linux.socket(std.os.linux.AF.INET, std.os.linux.SOCK.DGRAM, 0);
        if (std.os.linux.errno(sock_fd) == .SUCCESS) {
            defer _ = std.os.linux.close(@intCast(sock_fd));
            const SIOCGIFFLAGS: u32 = 0x8913;
            const SIOCSIFFLAGS: u32 = 0x8914;
            const IFF_UP: c_short = 0x0001;
            const IFF_RUNNING: c_short = 0x0040;
            var s_req: ifreq = .{};
            @memcpy(s_req.ifr_name[0..clen], name[0..clen]);
            s_req.ifr_name[clen] = 0;
            if (std.os.linux.errno(std.os.linux.ioctl(@intCast(sock_fd), SIOCGIFFLAGS, @intFromPtr(&s_req))) == .SUCCESS) {
                s_req.ifr_flags |= (IFF_UP | IFF_RUNNING);
                _ = std.os.linux.ioctl(@intCast(sock_fd), SIOCSIFFLAGS, @intFromPtr(&s_req));
            }
        }

        return tap_fd;
    }

    /// 启用镜像
    pub fn enable(self: *TapMirror, name: []const u8, rate: u32, port: u16) !void {
        if (self.enabled.load(.acquire)) {
            // 已在运行，仅更新参数
            self.sample_rate.store(@max(1, rate), .release);
            self.port_filter.store(port, .release);
            return;
        }

        const dev = if (name.len > 0) name else "zl0";
        @memset(&self.dev_name, 0);
        const clen = @min(dev.len, IFNAMSIZ - 1);
        @memcpy(self.dev_name[0..clen], dev[0..clen]);
        self.dev_len = clen;

        const fd = openTunDevice(dev) catch |err| blk: {
            std.log.warn("tap_mirror: failed to open tun device {s}: {any} (simulating in memory)", .{ dev, err });
            break :blk -1;
        };

        self.tap_fd.store(fd, .release);
        self.sample_rate.store(@max(1, rate), .release);
        self.port_filter.store(port, .release);

        self.running.store(true, .release);
        self.enabled.store(true, .release);

        if (self.thread == null) {
            self.thread = std.Thread.spawn(.{}, writerLoop, .{self}) catch |err| {
                std.log.err("tap_mirror: failed to spawn writer thread: {any}", .{err});
                self.running.store(false, .release);
                self.enabled.store(false, .release);
                if (fd >= 0) _ = std.os.linux.close(fd);
                self.tap_fd.store(-1, .release);
                return err;
            };
        }
    }

    /// 停止镜像
    pub fn disable(self: *TapMirror) void {
        if (!self.enabled.swap(false, .acq_rel)) return;
        self.running.store(false, .release);

        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }

        const fd = self.tap_fd.swap(-1, .acq_rel);
        if (fd >= 0) {
            _ = std.os.linux.close(fd);
        }
    }

    /// 析构清理
    pub fn deinit(self: *TapMirror) void {
        self.disable();
    }

    /// 获取当前状态
    pub fn getStatus(self: *const TapMirror) TapMirrorStatus {
        const h = self.head.load(.monotonic);
        const t = self.tail.load(.monotonic);
        const occ = if (h >= t) (h - t) else (RING_CAPACITY - t + h);

        const has_five_tuple = (self.five_tuple_src_ip.load(.monotonic) != 0 or
            self.five_tuple_dst_ip.load(.monotonic) != 0 or
            self.five_tuple_src_port.load(.monotonic) != 0 or
            self.five_tuple_dst_port.load(.monotonic) != 0 or
            self.five_tuple_proto.load(.monotonic) != 0);

        return .{
            .enabled = self.enabled.load(.monotonic),
            .dev_name = self.dev_name,
            .sample_rate = self.sample_rate.load(.monotonic),
            .port_filter = self.port_filter.load(.monotonic),
            .has_five_tuple = has_five_tuple,
            .mirrored_packets = self.mirrored_packets.load(.monotonic),
            .dropped_packets = self.dropped_packets.load(.monotonic),
            .queue_occupancy = occ,
        };
    }

    /// 设置五元组精确过滤
    pub fn setFiveTuple(self: *TapMirror, filter: FiveTupleFilter) void {
        self.five_tuple_src_ip.store(filter.src_ip, .release);
        self.five_tuple_dst_ip.store(filter.dst_ip, .release);
        self.five_tuple_src_port.store(filter.src_port, .release);
        self.five_tuple_dst_port.store(filter.dst_port, .release);
        self.five_tuple_proto.store(filter.proto, .release);
    }

    /// 数据面零反压镜像入口 (Zero-Backpressure Packet Mirror Hook)
    pub fn mirrorPacket(self: *TapMirror, packet: []const u8) void {
        if (!self.enabled.load(.monotonic)) return;
        if (packet.len < 14) return; // 小于以太网头

        // 五元组 / 端口过滤检查
        const f_src_ip = self.five_tuple_src_ip.load(.monotonic);
        const f_dst_ip = self.five_tuple_dst_ip.load(.monotonic);
        const f_src_port = self.five_tuple_src_port.load(.monotonic);
        const f_dst_port = self.five_tuple_dst_port.load(.monotonic);
        const f_proto = self.five_tuple_proto.load(.monotonic);
        const has_five_tuple = (f_src_ip != 0 or f_dst_ip != 0 or f_src_port != 0 or f_dst_port != 0 or f_proto != 0);

        if (has_five_tuple) {
            if (!matchFiveTuple(packet, .{
                .src_ip = f_src_ip,
                .dst_ip = f_dst_ip,
                .src_port = f_src_port,
                .dst_port = f_dst_port,
                .proto = f_proto,
            })) return;
        } else {
            const pf = self.port_filter.load(.monotonic);
            if (pf != 0 and !matchPort(packet, pf)) return;
        }

        // 采样率过滤检查
        const rate = self.sample_rate.load(.monotonic);
        if (rate > 1) {
            const cnt = self.sample_counter.fetchAdd(1, .monotonic);
            if ((cnt % rate) != 0) return;
        }

        // 入环检查（如果队列满则直接统计 dropped 并立即返回，绝不阻塞数据面）
        const h = self.head.load(.monotonic);
        const t = self.tail.load(.acquire);
        const next_h = (h + 1) % RING_CAPACITY;
        if (next_h == t) {
            _ = self.dropped_packets.fetchAdd(1, .monotonic);
            return;
        }

        // 写入缓冲区 (仅截取首部 SNAPLEN 长度)
        const copy_len: u16 = @intCast(@min(packet.len, SNAPLEN));
        var slot = &self.buffer[h];
        slot.len = copy_len;
        @memcpy(slot.data[0..copy_len], packet[0..copy_len]);

        self.head.store(next_h, .release);
        _ = self.mirrored_packets.fetchAdd(1, .monotonic);
    }

    pub fn matchFiveTuple(packet: []const u8, filter: FiveTupleFilter) bool {
        if (packet.len < 14) return false;
        const ether_type = (@as(u16, packet[12]) << 8) | packet[13];

        if (ether_type == 0x0800) {
            if (packet.len < 34) return false;
            const ihl: usize = @as(usize, packet[14] & 0x0F) * 4;
            if (ihl < 20 or packet.len < 14 + ihl + 4) return false;

            const proto = packet[23];
            if (filter.proto != 0 and proto != filter.proto) return false;

            const src_ip = std.mem.readInt(u32, packet[26..30], .big);
            const dst_ip = std.mem.readInt(u32, packet[30..34], .big);
            if (filter.src_ip != 0 and src_ip != filter.src_ip) return false;
            if (filter.dst_ip != 0 and dst_ip != filter.dst_ip) return false;

            const l4_offset = 14 + ihl;
            const src_p = (@as(u16, packet[l4_offset]) << 8) | packet[l4_offset + 1];
            const dst_p = (@as(u16, packet[l4_offset + 2]) << 8) | packet[l4_offset + 3];
            if (filter.src_port != 0 and src_p != filter.src_port) return false;
            if (filter.dst_port != 0 and dst_p != filter.dst_port) return false;

            return true;
        } else if (ether_type == 0x86DD) {
            const IPV6_HDR_LEN: usize = 40;
            if (packet.len < 14 + IPV6_HDR_LEN + 4) return false;
            var next_proto = packet[14 + 6];
            var l4_offset: usize = 14 + IPV6_HDR_LEN;

            while (l4_offset + 4 <= packet.len) {
                switch (next_proto) {
                    6, 17 => {
                        if (filter.proto != 0 and next_proto != filter.proto) return false;
                        const src_p = (@as(u16, packet[l4_offset]) << 8) | packet[l4_offset + 1];
                        const dst_p = (@as(u16, packet[l4_offset + 2]) << 8) | packet[l4_offset + 3];
                        if (filter.src_port != 0 and src_p != filter.src_port) return false;
                        if (filter.dst_port != 0 and dst_p != filter.dst_port) return false;
                        return true;
                    },
                    0, 43, 60 => {
                        if (l4_offset + 8 > packet.len) return false;
                        next_proto = packet[l4_offset];
                        const ext_len = (@as(usize, packet[l4_offset + 1]) + 1) * 8;
                        l4_offset += ext_len;
                    },
                    44 => {
                        if (l4_offset + 8 > packet.len) return false;
                        next_proto = packet[l4_offset];
                        l4_offset += 8;
                    },
                    else => return false,
                }
            }
        }
        return false;
    }

    pub fn matchPort(packet: []const u8, target_port: u16) bool {
        if (packet.len < 14) return false;
        const ether_type = (@as(u16, packet[12]) << 8) | packet[13];

        if (ether_type == 0x0800) {
            // IPv4
            if (packet.len < 34) return false;
            const ihl: usize = @as(usize, packet[14] & 0x0F) * 4;
            if (ihl < 20 or packet.len < 14 + ihl + 4) return false;

            const l4_offset = 14 + ihl;
            const src_p = (@as(u16, packet[l4_offset]) << 8) | packet[l4_offset + 1];
            const dst_p = (@as(u16, packet[l4_offset + 2]) << 8) | packet[l4_offset + 3];
            return (src_p == target_port or dst_p == target_port);
        } else if (ether_type == 0x86DD) {
            // IPv6
            const IPV6_HDR_LEN: usize = 40;
            if (packet.len < 14 + IPV6_HDR_LEN + 4) return false;

            var next_proto = packet[14 + 6]; // Next Header 字段
            var l4_offset: usize = 14 + IPV6_HDR_LEN;

            // 处理常见扩展头链
            while (l4_offset + 4 <= packet.len) {
                switch (next_proto) {
                    6, 17 => { // TCP 或 UDP
                        const src_p = (@as(u16, packet[l4_offset]) << 8) | packet[l4_offset + 1];
                        const dst_p = (@as(u16, packet[l4_offset + 2]) << 8) | packet[l4_offset + 3];
                        return (src_p == target_port or dst_p == target_port);
                    },
                    0, 43, 60 => { // Hop-by-Hop、Routing、Destination Options
                        if (l4_offset + 8 > packet.len) return false;
                        next_proto = packet[l4_offset];
                        const ext_len = (@as(usize, packet[l4_offset + 1]) + 1) * 8;
                        l4_offset += ext_len;
                    },
                    44 => { // 分片头（8 字节）
                        if (l4_offset + 8 > packet.len) return false;
                        next_proto = packet[l4_offset];
                        l4_offset += 8;
                    },
                    else => return false,
                }
            }
            return false;
        }

        return false;
    }

    fn writerLoop(self: *TapMirror) void {
        while (self.running.load(.monotonic)) {
            const h = self.head.load(.acquire);
            const t = self.tail.load(.monotonic);

            if (h == t) {
                os_compat.time.sleepMs(1);
                continue;
            }

            const fd = self.tap_fd.load(.monotonic);
            const slot = &self.buffer[t];

            if (fd >= 0 and slot.len > 0) {
                _ = std.os.linux.write(fd, slot.data[0..slot.len].ptr, slot.len);
            }

            self.tail.store((t + 1) % RING_CAPACITY, .release);
        }
    }
};

// 全局单例
pub var global_tap_mirror: TapMirror = TapMirror.init();

test "tap_mirror: matchPort inspection" {
    // 构造一个 IPv4 TCP 报文 (Ethernet 14B + IPv4 20B + TCP 20B)
    var frame = [_]u8{0} ** 54;
    // 以太类型 IPv4
    frame[12] = 0x08;
    frame[13] = 0x00;
    // IPv4 头部长度 5（20 字节）
    frame[14] = 0x45;
    // 协议 TCP = 6
    frame[23] = 6;
    // 源端口 = 12345（0x3039）
    frame[34] = 0x30;
    frame[35] = 0x39;
    // 目的端口 = 8080（0x1F90）
    frame[36] = 0x1F;
    frame[37] = 0x90;

    try std.testing.expect(TapMirror.matchPort(&frame, 8080));
    try std.testing.expect(TapMirror.matchPort(&frame, 12345));
    try std.testing.expect(!TapMirror.matchPort(&frame, 80));
}

test "tap_mirror: matchPort IPv6 inspection" {
    // 构造一个 IPv6 TCP 报文 (Ethernet 14B + IPv6 40B + TCP 20B = 74B)
    var frame = [_]u8{0} ** 74;
    // 以太类型 IPv6
    frame[12] = 0x86;
    frame[13] = 0xDD;
    // 版本 6
    frame[14] = 0x60;
    // 下一个头 TCP = 6（偏移 14 + 6 = 20）
    frame[20] = 6;
    // 源端口 = 54321（0xD431），偏移 14 + 40 = 54
    frame[54] = 0xD4;
    frame[55] = 0x31;
    // 目的端口 = 8443（0x20FB），偏移 56
    frame[56] = 0x20;
    frame[57] = 0xFB;

    try std.testing.expect(TapMirror.matchPort(&frame, 8443));
    try std.testing.expect(TapMirror.matchPort(&frame, 54321));
    try std.testing.expect(!TapMirror.matchPort(&frame, 80));
}

test "tap_mirror: ring buffer basic queueing and sample rate" {
    var mirror = TapMirror.init();
    defer mirror.deinit();

    // 禁用状态下丢弃
    mirror.mirrorPacket("sample-packet-less-than-14");
    var st = mirror.getStatus();
    try std.testing.expect(!st.enabled);
    try std.testing.expectEqual(@as(u64, 0), st.mirrored_packets);

    // 人工激活状态 (不绑定实际 tun 设备以支持沙箱测试)
    mirror.enabled.store(true, .release);
    mirror.sample_rate.store(2, .release); // 每 2 个包采 1 个

    var dummy_pkt = [_]u8{0} ** 64;
    dummy_pkt[12] = 0x08;
    dummy_pkt[13] = 0x00;
    dummy_pkt[14] = 0x45;

    mirror.mirrorPacket(&dummy_pkt); // 0 % 2 == 0 -> 被采样
    mirror.mirrorPacket(&dummy_pkt); // 1 % 2 == 1 -> 被跳过
    mirror.mirrorPacket(&dummy_pkt); // 2 % 2 == 0 -> 被采样

    st = mirror.getStatus();
    try std.testing.expectEqual(@as(u64, 2), st.mirrored_packets);
}

test "tap_mirror: matchFiveTuple inspection" {
    // 构造一个 IPv4 TCP 报文 (Ethernet 14B + IPv4 20B + TCP 20B)
    var frame = [_]u8{0} ** 54;
    frame[12] = 0x08;
    frame[13] = 0x00;
    frame[14] = 0x45; // IHL = 5
    frame[23] = 6; // TCP
    // IP 192.168.2.148 -> 0xC0A80294
    frame[26] = 192;
    frame[27] = 168;
    frame[28] = 2;
    frame[29] = 148;
    // IP 192.168.2.31 -> 0xC0A8021F
    frame[30] = 192;
    frame[31] = 168;
    frame[32] = 2;
    frame[33] = 31;
    // 源端口 = 12345
    frame[34] = 0x30;
    frame[35] = 0x39;
    // 目的端口 = 8080
    frame[36] = 0x1F;
    frame[37] = 0x90;

    // 完全匹配
    try std.testing.expect(TapMirror.matchFiveTuple(&frame, .{
        .src_ip = 0xC0A80294,
        .dst_ip = 0xC0A8021F,
        .src_port = 12345,
        .dst_port = 8080,
        .proto = 6,
    }));

    // 仅匹配部分字段 (例如仅匹配目标端口和协议)
    try std.testing.expect(TapMirror.matchFiveTuple(&frame, .{
        .dst_port = 8080,
        .proto = 6,
    }));

    // IP 不匹配
    try std.testing.expect(!TapMirror.matchFiveTuple(&frame, .{
        .src_ip = 0xC0A80295,
    }));

    // 协议不匹配 (UDP 17 vs TCP 6)
    try std.testing.expect(!TapMirror.matchFiveTuple(&frame, .{
        .proto = 17,
    }));
}
