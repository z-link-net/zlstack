//! zlstack 通用工具函数
//! 提供 errno 映射、对齐、时间戳、环境变量、文件路径和线程绑定等基础功能

const std = @import("std");

// 常用错误码常量映射
pub const Errno = struct {
    pub const AGAIN = @intFromEnum(std.posix.E.AGAIN);
    pub const CONNREFUSED = @intFromEnum(std.posix.E.CONNREFUSED);
    pub const CONNRESET = @intFromEnum(std.posix.E.CONNRESET);
    pub const NETUNREACH = @intFromEnum(std.posix.E.NETUNREACH);
    pub const AFNOSUPPORT = @intFromEnum(std.posix.E.AFNOSUPPORT);
    pub const ADDRINUSE = @intFromEnum(std.posix.E.ADDRINUSE);
    pub const PERM = @intFromEnum(std.posix.E.PERM);
    pub const NOTSOCK = @intFromEnum(std.posix.E.NOTSOCK);
    pub const BADF = @intFromEnum(std.posix.E.BADF);
    pub const INVAL = @intFromEnum(std.posix.E.INVAL);
    pub const NOTCONN = @intFromEnum(std.posix.E.NOTCONN);
    pub const IO = @intFromEnum(std.posix.E.IO);
    pub const NOMEM = @intFromEnum(std.posix.E.NOMEM);
    pub const NOTSUP = @intFromEnum(std.posix.E.OPNOTSUPP);
};

// 设置系统 errno 值
pub fn setErrno(errno_value: c_int) void {
    std.c._errno().* = errno_value;
}

// 将 Zig 错误类型转换为系统 errno
pub fn osErrToErrno(err: anyerror) c_int {
    return switch (err) {
        error.WouldBlock => Errno.AGAIN,
        error.ConnectionRefused => Errno.CONNREFUSED,
        error.ConnectionResetByPeer => Errno.CONNRESET,
        error.NetworkUnreachable => Errno.NETUNREACH,
        error.AddressFamilyNotSupported => Errno.AFNOSUPPORT,
        error.AddressInUse => Errno.ADDRINUSE,
        error.PermissionDenied => Errno.PERM,
        error.FileDescriptorNotASocket => Errno.NOTSOCK,
        error.NotOpenForWriting => Errno.BADF,
        error.NotOpenForReading => Errno.BADF,
        error.InvalidArgument => Errno.INVAL,
        error.NotConnected => Errno.NOTCONN,
        else => Errno.IO,
    };
}

// 将值向上对齐到指定边界
pub fn alignUp(value: usize, align_to: usize) usize {
    return (value + align_to - 1) & ~(align_to - 1);
}

// 获取当前 Unix 毫秒时间戳
pub fn nowUnixMs() i64 {
    return std.time.milliTimestamp();
}

// 检查环境变量是否启用（值为 1/true/yes 时为真）
pub fn envEnabled(name: [:0]const u8) bool {
    const p = std.c.getenv(name) orelse return false;
    const v = std.mem.span(p);
    return std.mem.eql(u8, v, "1") or std.ascii.eqlIgnoreCase(v, "true") or std.ascii.eqlIgnoreCase(v, "yes");
}

// 获取环境变量值
pub fn envValue(name: [:0]const u8) ?[]const u8 {
    const p = std.c.getenv(name) orelse return null;
    return std.mem.span(p);
}

// 获取单调时钟的纳秒时间戳（全仓唯一规范实现）
// 走 libc/vDSO 路径（~25ns），避免裸 syscall（KVM 下可达 µs 级）；
// clock_gettime 失败时返回 0，读取方以减法计算差值时不会读到未初始化脏值。
// 其余模块禁止再各自实现，应通过 `pub const monotonicNowNs = @import(...).monotonicNowNs;` 委托本函数。
pub inline fn monotonicNowNs() u64 {
    var ts: std.c.timespec = .{ .sec = 0, .nsec = 0 };
    const rc = std.c.clock_gettime(std.c.CLOCK.MONOTONIC, &ts);
    return if (rc == 0)
        @intCast(@as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec)))
    else
        0;
}

// 粗粒度单调时钟（CLOCK_MONOTONIC_COARSE，精度约 1-4ms）：用于交付排队年龄等
// 诊断性时间戳。内核/vDSO 直接读取缓存的粗粒度时间，不触发 kvm 时钟读，适合
// 每包路径；需要 ns 级精度或用于超时判定时仍使用 monotonicNowNs。
pub inline fn monotonicCoarseNs() u64 {
    var ts: std.c.timespec = .{ .sec = 0, .nsec = 0 };
    const rc = std.c.clock_gettime(std.c.CLOCK.MONOTONIC_COARSE, &ts);
    return if (rc == 0)
        @intCast(@as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec)))
    else
        monotonicNowNs();
}

// 获取单调时钟的毫秒时间戳（低频/诊断场景复用纳秒规范源）
pub inline fn monotonicNowMs() u64 {
    return monotonicNowNs() / 1_000_000;
}

// 检查文件路径是否存在
pub fn pathExists(path: []const u8) bool {
    var zbuf: [384]u8 = undefined;
    if (path.len + 1 > zbuf.len) return false;
    @memcpy(zbuf[0..path.len], path);
    zbuf[path.len] = 0;
    const rc = std.os.linux.access(@ptrCast(&zbuf), std.posix.F_OK);
    return std.os.linux.errno(rc) == .SUCCESS;
}

// 将当前线程绑定到指定核心
pub fn pinThreadToCore(core_id: u32) !void {
    var cpuset: [16]u64 = [_]u64{0} ** 16;
    const word = core_id / 64;
    const bit = core_id % 64;
    if (word >= cpuset.len) return error.InvalidArgument;
    cpuset[word] |= (@as(u64, 1) << @intCast(bit));

    const rc = std.os.linux.syscall3(std.os.linux.SYS.sched_setaffinity, 0, @sizeOf(@TypeOf(cpuset)), @intFromPtr(&cpuset));
    if (std.os.linux.errno(rc) != .SUCCESS) {
        return error.PermissionDenied;
    }
}
