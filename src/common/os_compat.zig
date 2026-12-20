//! zlstack OS 兼容层
//! 封装 Zig 标准库中易变的 API，确保在不同版本 Zig 编译器下稳定编译
//! 提供时间、文件系统、网络和 I/O 操作的统一接口

const std = @import("std");

/// ZLStack OS 兼容层
/// ═══════════════════════════════════════════════════════════
/// 该模块封装了 Zig 标准库中易变（Volatile）的 API。
/// 目标是确保 zlstack 在不同版本的 Zig 编译器下均能稳定编译。
/// ═══════════════════════════════════════════════════════════
pub const time = struct {
    /// 获取单调递增的毫秒时间戳
    pub fn milliTimestamp() i64 {
        // 某些环境缺失 std.time.milliTimestamp，回退到系统调用
        if (@hasDecl(std.time, "milliTimestamp")) {
            return std.time.milliTimestamp();
        } else {
            var ts: std.os.linux.timespec = undefined;
            _ = std.os.linux.clock_gettime(std.os.linux.CLOCK.MONOTONIC, &ts);
            // 处理不同版本 timespec 字段名差异 (.sec/.tv_sec)
            const sec = if (@hasField(std.os.linux.timespec, "sec")) ts.sec else ts.tv_sec;
            const nsec = if (@hasField(std.os.linux.timespec, "nsec")) ts.nsec else ts.tv_nsec;
            return @intCast(sec * 1000 + @divTrunc(nsec, 1000000));
        }
    }

    /// 获取单调递增的纳秒时间戳
    pub fn nanoTimestamp() i128 {
        var ts: std.os.linux.timespec = undefined;
        _ = std.os.linux.clock_gettime(std.os.linux.CLOCK.MONOTONIC, &ts);
        const sec = if (@hasField(std.os.linux.timespec, "sec")) ts.sec else ts.tv_sec;
        const nsec = if (@hasField(std.os.linux.timespec, "nsec")) ts.nsec else ts.tv_nsec;
        return @as(i128, sec) * 1_000_000_000 + @as(i128, nsec);
    }

    /// 睡眠指定毫秒数（兼容不同 Zig 版本；v1: 直接 nanosleep）
    pub fn sleepMs(ms: u64) void {
        var req: std.os.linux.timespec = .{
            .sec = @intCast(ms / 1000),
            .nsec = @intCast((ms % 1000) * std.time.ns_per_ms),
        };
        _ = std.os.linux.nanosleep(&req, null);
    }
};

pub const fs = struct {
    pub const OpenFlags = struct {
        write: bool = false,
        create: bool = false,
        truncate: bool = false,
        nofollow: bool = false,
        nonblock: bool = false,
        mode: u16 = 0o644,
    };

    /// 创建绝对路径目录
    pub fn makeDirAbsolute(path: []const u8) !void {
        var path_buf: [256:0]u8 = undefined;
        if (path.len >= 256) return error.PathTooLong;
        @memcpy(path_buf[0..path.len], path);
        path_buf[path.len] = 0;

        const rc = std.os.linux.mkdir(&path_buf, 0o755);
        const err = std.os.linux.errno(rc);
        if (err != .SUCCESS and err != .EXIST) return error.AccessDenied;
    }

    /// 打开绝对路径文件
    pub fn openFileAbsolute(path: []const u8, flags: OpenFlags) !i32 {
        var path_buf: [256:0]u8 = undefined;
        if (path.len >= 256) return error.PathTooLong;
        @memcpy(path_buf[0..path.len], path);
        path_buf[path.len] = 0;

        const O = std.os.linux.O;
        const T = @TypeOf(if (@hasDecl(O, "RDONLY")) O.RDONLY else if (@hasField(O, "RDONLY")) O.RDONLY else @as(u32, 0));
        _ = T;

        // Linux x86_64 标准 O_* 标志
        const O_RDONLY: u32 = 0;
        const O_WRONLY: u32 = 1;
        const O_CREAT: u32 = 64;
        const O_TRUNC: u32 = 512;
        const O_NONBLOCK: u32 = 0o4000;
        const O_NOFOLLOW: u32 = 0o400000;

        var os_flags_val: u32 = if (flags.write) O_WRONLY else O_RDONLY;
        if (flags.create) os_flags_val |= O_CREAT;
        if (flags.truncate) os_flags_val |= O_TRUNC;
        if (flags.nofollow) os_flags_val |= O_NOFOLLOW;
        if (flags.nonblock) os_flags_val |= O_NONBLOCK;
        const os_flags = @as(std.os.linux.O, @bitCast(os_flags_val));

        const fd = std.os.linux.open(&path_buf, os_flags, flags.mode);
        if (std.os.linux.errno(fd) != .SUCCESS) return error.FileNotFound;
        const sfd: i32 = @intCast(fd);
        return sfd;
    }

    pub fn close(fd: i32) void {
        _ = std.os.linux.close(fd);
    }

    pub fn writeAll(fd: i32, data: []const u8) !void {
        const rc = std.os.linux.write(fd, data.ptr, data.len);
        if (rc < 0) return error.WriteError;
    }
};

pub const net = struct {
    /// 启动 Unix 域套接字监听
    pub fn listenUnix(path: []const u8) !i32 {
        var path_buf: [256:0]u8 = undefined;
        if (path.len >= 256) return error.PathTooLong;
        @memcpy(path_buf[0..path.len], path);
        path_buf[path.len] = 0;

        // 清理旧的 Socket 文件
        _ = std.os.linux.unlink(&path_buf);

        const fd = std.os.linux.socket(std.os.linux.AF.UNIX, std.os.linux.SOCK.STREAM, 0);
        if (std.os.linux.errno(fd) != .SUCCESS) return error.SocketError;
        const sfd: i32 = @intCast(fd);

        var addr: std.os.linux.sockaddr.un = std.mem.zeroes(std.os.linux.sockaddr.un);
        addr.family = std.os.linux.AF.UNIX;
        @memcpy(addr.path[0..path.len], path);
        addr.path[path.len] = 0;

        const b_rc = std.os.linux.bind(sfd, @ptrCast(&addr), @as(u32, @intCast(@sizeOf(std.os.linux.sockaddr.un))));
        if (std.os.linux.errno(b_rc) != .SUCCESS) {
            _ = std.os.linux.close(sfd);
            return error.BindError;
        }
        const chmod_rc = std.os.linux.chmod(path_buf[0..path.len :0].ptr, 0o600);
        if (std.os.linux.errno(chmod_rc) != .SUCCESS) {
            _ = std.os.linux.close(sfd);
            _ = std.os.linux.unlink(path_buf[0..path.len :0].ptr);
            return error.ChmodError;
        }

        const l_rc = std.os.linux.listen(sfd, 16);
        if (std.os.linux.errno(l_rc) != .SUCCESS) {
            _ = std.os.linux.close(sfd);
            _ = std.os.linux.unlink(path_buf[0..path.len :0].ptr);
            return error.ListenError;
        }

        return sfd;
    }

    const PeerUcred = extern struct {
        pid: i32,
        uid: u32,
        gid: u32,
    };

    const SO_PEERCRED: u32 = 17;

    /// 校验 Unix 连接对端是否与当前进程同 UID（使用内核凭据，不信任客户端声明）。
    pub fn peerSameUid(fd: i32) bool {
        if (fd < 0) return false;
        var cred: PeerUcred = undefined;
        var cred_len: std.os.linux.socklen_t = @sizeOf(PeerUcred);
        const rc = std.os.linux.syscall5(
            std.os.linux.SYS.getsockopt,
            @as(usize, @intCast(fd)),
            std.os.linux.SOL.SOCKET,
            SO_PEERCRED,
            @intFromPtr(&cred),
            @intFromPtr(&cred_len),
        );
        if (std.os.linux.errno(rc) != .SUCCESS) return false;
        return cred.uid == std.os.linux.getuid();
    }

    /// 解析点分十进制 IPv4 地址为网络字节序数值。
    fn parseIpv4(ip: []const u8) !u32 {
        var it = std.mem.splitScalar(u8, ip, '.');
        var value: u32 = 0;
        var parts: u8 = 0;
        while (it.next()) |part| {
            if (parts == 4 or part.len == 0) return error.InvalidAddress;
            const octet = std.fmt.parseInt(u8, part, 10) catch return error.InvalidAddress;
            value = (value << 8) | octet;
            parts += 1;
        }
        if (parts != 4) return error.InvalidAddress;
        return std.mem.nativeToBig(u32, value);
    }

    /// 在指定 IPv4 地址上启动 TCP 监听。
    pub fn listenTcpOn(ip: []const u8, port: u16) !i32 {
        const host = try parseIpv4(ip);
        const fd = std.os.linux.socket(std.os.linux.AF.INET, std.os.linux.SOCK.STREAM | std.os.linux.SOCK.CLOEXEC, 0);
        if (std.os.linux.errno(fd) != .SUCCESS) return error.SocketError;
        const sfd: i32 = @intCast(fd);

        var optval: c_int = 1;
        _ = std.os.linux.setsockopt(sfd, std.os.linux.SOL.SOCKET, std.os.linux.SO.REUSEADDR, @ptrCast(&optval), @sizeOf(c_int));

        var addr = std.os.linux.sockaddr.in{
            .family = std.os.linux.AF.INET,
            .port = std.mem.nativeToBig(u16, port),
            .addr = host,
        };

        const b_rc = std.os.linux.bind(sfd, @ptrCast(&addr), @as(u32, @intCast(@sizeOf(std.os.linux.sockaddr.in))));
        if (std.os.linux.errno(b_rc) != .SUCCESS) {
            _ = std.os.linux.close(sfd);
            return error.BindError;
        }

        const l_rc = std.os.linux.listen(sfd, 64);
        if (std.os.linux.errno(l_rc) != .SUCCESS) {
            _ = std.os.linux.close(sfd);
            return error.ListenError;
        }

        return sfd;
    }

    /// 启动 TCP 套接字监听 (0.0.0.0:port)。
    /// 需要限制暴露面时改用 listenTcpOn。
    pub fn listenTcp(port: u16) !i32 {
        return listenTcpOn("0.0.0.0", port); // allow-hardcoded: 全接口监听便捷函数，限制暴露面请用 listenTcpOn
    }
};

pub const io = struct {
    /// 稳定的固定缓冲区流实现
    pub const FixedBufferStream = struct {
        buf: []u8,
        pos: usize = 0,

        pub fn init(buf: []u8) FixedBufferStream {
            return .{ .buf = buf };
        }

        pub fn writer(self: *FixedBufferStream) Writer {
            return .{ .stream = self };
        }

        pub fn getWritten(self: FixedBufferStream) []const u8 {
            return self.buf[0..self.pos];
        }
    };

    pub const Writer = struct {
        stream: *FixedBufferStream,

        pub fn writeAll(self: Writer, data: []const u8) !void {
            const avail = self.stream.buf.len - self.stream.pos;
            const to_copy = @min(data.len, avail);
            @memcpy(self.stream.buf[self.stream.pos .. self.stream.pos + to_copy], data[0..to_copy]);
            self.stream.pos += to_copy;
            if (to_copy < data.len) return error.NoSpaceLeft;
        }

        pub fn print(self: Writer, comptime fmt: []const u8, args: anytype) !void {
            const msg = std.fmt.bufPrint(self.stream.buf[self.stream.pos..], fmt, args) catch |err| {
                if (err == error.NoSpaceLeft) return error.NoSpaceLeft;
                return err;
            };
            self.stream.pos += msg.len;
        }
    };
};

test "os_compat: listenUnix creates owner-only socket" {
    const pid = std.os.linux.getpid();
    var path_buf: [128:0]u8 = undefined;
    const path = try std.fmt.bufPrint(path_buf[0..127], "/tmp/zlstack-listen-test-{d}.sock", .{pid});
    path_buf[path.len] = 0;
    _ = std.os.linux.unlink(path_buf[0..path.len :0].ptr);
    const fd = try net.listenUnix(path);
    defer {
        _ = std.os.linux.close(fd);
        _ = std.os.linux.unlink(path_buf[0..path.len :0].ptr);
    }
    var st: std.os.linux.Statx = undefined;
    const rc = std.os.linux.statx(std.os.linux.AT.FDCWD, path_buf[0..path.len :0].ptr, 0, .{ .MODE = true }, &st);
    if (std.os.linux.errno(rc) == .SUCCESS) {
        try std.testing.expectEqual(@as(u16, 0o600), st.mode & 0o777);
    }
}

test "os_compat: peerSameUid accepts same-user Unix sockets" {
    var fds: [2]i32 = undefined;
    const rc = std.os.linux.socketpair(std.os.linux.AF.UNIX, std.os.linux.SOCK.SEQPACKET, 0, &fds);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(rc));
    defer _ = std.os.linux.close(fds[0]);
    defer _ = std.os.linux.close(fds[1]);
    try std.testing.expect(net.peerSameUid(fds[0]));
    try std.testing.expect(!net.peerSameUid(-1));
}
