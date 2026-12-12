//! debug-print-surface: 本模块是原始日志汇；std.log 与异步日志器在此写入。
//! zlstack 日志系统
//! 支持同步和异步两种输出模式，异步模式下使用无锁环形缓冲区分发日志

const std = @import("std");
const atomic = std.atomic;

// 日志级别枚举
pub const Level = enum(u8) { err, warn, info, debug };

// 全局日志级别，低于该级别的日志将被过滤
var global_level: Level = .debug;
// 是否启用异步日志
var is_async: bool = false;

// 设置全局日志级别
pub fn setLevel(level: Level) void {
    global_level = level;
}

// 获取当前全局日志级别
pub fn getLevel() Level {
    return global_level;
}

// 检查指定级别是否启用
pub fn enabled(level: Level) bool {
    return @intFromEnum(level) <= @intFromEnum(global_level);
}

// 单条日志最大长度
const MAX_LOG_MSG = 256;
// 环形缓冲区大小（必须为 2 的幂）
const RING_SIZE = 4096;
const RING_MASK = RING_SIZE - 1;

// 环形缓冲区日志条目
const LogEntry = struct {
    timestamp: i64,
    level: Level,
    len: u16,
    data: [MAX_LOG_MSG]u8,
    ready: atomic.Value(bool),
};

// 异步日志记录器，使用无锁环形缓冲区
const AsyncLogger = struct {
    entries: []LogEntry,
    head: atomic.Value(usize) = atomic.Value(usize).init(0),
    tail: atomic.Value(usize) = atomic.Value(usize).init(0),
    stop: atomic.Value(bool) = atomic.Value(bool).init(false),
    thread: ?std.Thread = null,

    // 初始化异步日志记录器
    pub fn init(allocator: std.mem.Allocator) !*AsyncLogger {
        const self = try allocator.create(AsyncLogger);
        self.entries = try allocator.alloc(LogEntry, RING_SIZE);
        for (self.entries) |*entry| {
            entry.ready = atomic.Value(bool).init(false);
        }
        self.head.store(0, .release);
        self.tail.store(0, .release);
        self.stop.store(false, .release);
        self.thread = try std.Thread.spawn(.{}, loggerLoop, .{self});
        return self;
    }

    // 销毁异步日志记录器
    pub fn deinit(self: *AsyncLogger, allocator: std.mem.Allocator) void {
        self.stop.store(true, .release);
        if (self.thread) |t| t.join();
        allocator.free(self.entries);
        allocator.destroy(self);
    }

    // 日志消费线程主循环
    fn loggerLoop(self: *AsyncLogger) void {
        while (!self.stop.load(.acquire) or self.head.load(.acquire) != self.tail.load(.acquire)) {
            const h = self.head.load(.acquire);
            if (h == self.tail.load(.acquire)) {
                var req = std.os.linux.timespec{ .sec = 0, .nsec = 10 * 1000 * 1000 };
                _ = std.os.linux.nanosleep(&req, null);
                continue;
            }

            const entry = &self.entries[h & RING_MASK];
            if (!entry.ready.load(.acquire)) {
                var req = std.os.linux.timespec{ .sec = 0, .nsec = 1 * 1000 * 1000 };
                _ = std.os.linux.nanosleep(&req, null);
                continue;
            }

            std.debug.print("[zlstack:{s}] {s}\n", .{ @tagName(entry.level), entry.data[0..entry.len] });

            entry.ready.store(false, .release);
            self.head.store(h +% 1, .release);
        }
    }

    // 向环形缓冲区推送日志消息
    pub fn push(self: *AsyncLogger, level: Level, msg: []const u8) void {
        const t = self.tail.fetchAdd(1, .acq_rel);
        const entry = &self.entries[t & RING_MASK];

        while (entry.ready.load(.acquire)) {
            std.atomic.spinLoopHint();
        }

        entry.timestamp = std.time.milliTimestamp();
        entry.level = level;
        entry.len = @min(@as(u16, @intCast(msg.len)), MAX_LOG_MSG);
        @memcpy(entry.data[0..entry.len], msg[0..entry.len]);
        entry.ready.store(true, .release);
    }
};

// 全局异步日志记录器实例
var g_logger: ?*AsyncLogger = null;

// 初始化日志系统（根据环境变量 ZLSTACK_LOG_ASYNC 决定是否启用异步模式）
pub fn init() void {
    if (std.c.getenv("ZLSTACK_LOG_ASYNC")) |env| {
        const s = std.mem.span(env);
        if (std.mem.eql(u8, s, "1") or std.mem.eql(u8, s, "true")) {
            is_async = true;
            g_logger = AsyncLogger.init(std.heap.c_allocator) catch null;
        }
    }
}

// 销毁日志系统
pub fn deinit() void {
    if (g_logger) |l| {
        l.deinit(std.heap.c_allocator);
        g_logger = null;
    }
}

// 输出日志（支持格式化字符串，自动添加 [zlstack:level] 前缀）
pub fn print(level: Level, comptime fmt: []const u8, args: anytype) void {
    if (!enabled(level)) return;

    if (is_async and g_logger != null) {
        var buf: [MAX_LOG_MSG]u8 = undefined;
        const msg = std.fmt.bufPrint(&buf, fmt, args) catch "log format error";
        g_logger.?.push(level, msg);
    } else {
        std.debug.print("[zlstack:{s}] " ++ fmt ++ "\n", .{@tagName(level)} ++ args);
    }
}

/// 统一的 std_options，供 main.zig 和 lib.zig 共享，消除双 root 模块配置漂移
pub const default_std_options: std.Options = .{
    .logFn = stdLogFn,
    .log_level = .warn,
};

pub fn stdLogFn(
    comptime message_level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    if (@intFromEnum(message_level) > @intFromEnum(default_std_options.log_level)) return;
    const level_txt = comptime message_level.asText();
    const prefix2 = if (scope == .default) "" else "(" ++ @tagName(scope) ++ "): ";
    std.debug.print("[" ++ level_txt ++ "] " ++ prefix2 ++ format ++ "\n", args);
}

/// 轻量级无锁限频告警器，用于热路径及异常风暴下的日志限频，避免同步 stderr 系统调用挂死数据面
pub const RateLimiter = struct {
    last_emit_ns: atomic.Value(i64) = atomic.Value(i64).init(0),
    suppressed_count: atomic.Value(usize) = atomic.Value(usize).init(0),
    interval_ns: i64,

    pub const DEFAULT_INTERVAL_NS: i64 = 1_000_000_000; // 默认 1 秒

    pub fn init(interval_ns: i64) RateLimiter {
        return .{
            .interval_ns = interval_ns,
        };
    }

    /// 尝试触发告警。如果允许输出，返回压制的历史次数（0 或更大）；若处于限频期则返回 null
    pub fn shouldEmit(self: *RateLimiter, now_ns: i64) ?usize {
        const last = self.last_emit_ns.load(.monotonic);
        if (now_ns - last < self.interval_ns) {
            _ = self.suppressed_count.fetchAdd(1, .monotonic);
            return null;
        }
        if (self.last_emit_ns.cmpxchgWeak(last, now_ns, .monotonic, .monotonic) == null) {
            return self.suppressed_count.swap(0, .monotonic);
        } else {
            _ = self.suppressed_count.fetchAdd(1, .monotonic);
            return null;
        }
    }
};

const os_compat = @import("os_compat.zig");

/// 限频日志打印函数（仅在超过 interval_ns 时输出一次，并带上被压制的次数）
///
/// 时基契约：nanoTimestamp() 走 CLOCK.MONOTONIC（os_compat.zig），保证单调不回拨，
/// 因此 shouldEmit 的 (now_ns - last) 差值不会为负、限频窗口不会因 NTP 校时而失效。
/// 若未来更换时基，必须保持单调时钟，否则需改用单调差值保护。
pub fn warnRateLimited(limiter: *RateLimiter, comptime format: []const u8, args: anytype) void {
    const now: i64 = @truncate(os_compat.time.nanoTimestamp());
    if (limiter.shouldEmit(now)) |suppressed| {
        if (suppressed > 0) {
            std.log.warn(format ++ " (suppressed {} similar warnings)", args ++ .{suppressed});
        } else {
            std.log.warn(format, args);
        }
    }
}

test "RateLimiter: 限频窗口内抑制、窗口外放行并带回压制计数" {
    var limiter = RateLimiter.init(1000); // 1000ns 窗口
    const t0: i64 = 1_000_000;

    // 首次放行（last=0，now-last >= interval）
    try std.testing.expect(limiter.shouldEmit(t0) != null);
    // 窗口内连续抑制
    try std.testing.expectEqual(@as(?usize, null), limiter.shouldEmit(t0 + 10));
    try std.testing.expectEqual(@as(?usize, null), limiter.shouldEmit(t0 + 20));
    // 越过窗口后放行，并报告被压制的 2 次
    const emitted = limiter.shouldEmit(t0 + 1000);
    try std.testing.expect(emitted != null);
    try std.testing.expectEqual(@as(usize, 2), emitted.?);
    // 放行后计数清零，窗口内再次抑制
    try std.testing.expectEqual(@as(?usize, null), limiter.shouldEmit(t0 + 1100));
}

test "log: os_compat.time.nanoTimestamp 单调递增（CLOCK.MONOTONIC）" {
    const a = os_compat.time.nanoTimestamp();
    const b = os_compat.time.nanoTimestamp();
    // 单调时钟保证 b >= a，绝不回拨
    try std.testing.expect(b >= a);
}
