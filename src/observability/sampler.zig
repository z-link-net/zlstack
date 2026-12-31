//! CONTRACT 架构：异步采样器
//! 带外统计，不影响数据路径热代码

// zlstack 异步采样器（CONTRACT 架构）
// 带外统计采样，以固定间隔读取全局原子统计快照并通过回调通知消费者
// 不侵入数据路径热代码
const std = @import("std");
const config_access = @import("../config_access.zig");
const config_mod = @import("../config.zig");
const stats_mod = @import("stats.zig");

pub const Sampler = struct {
    // 采样间隔（纳秒）
    sample_interval_ns: u64,

    // 采样线程（legacy 专用线程路径；后 daemon 走 Io.Group 周期任务）
    sample_thread: ?std.Thread = null,
    stop_flag: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    // 采样回调
    ctx: ?*anyopaque = null,
    callback: ?*const fn (*anyopaque, StatsSnapshot) void = null,

    // Io.Group 周期任务状态
    last_sample_ns: u64 = 0,
    last_trim_ns: u64 = 0,
    started_on_group: bool = false,

    pub const StatsSnapshot = stats_mod.StatsSnapshot;

    pub fn init(interval_ms: u64) Sampler {
        return .{
            .sample_interval_ns = interval_ms * 1_000_000,
        };
    }

    /// 在 ControlPlaneIoGroup 上注册采样周期任务。每 `tick_us`
    /// 微秒检查一次时间戳，达到采样间隔（默认 1s）才读取全局统计快照并调用
    /// 回调。取代专用采样线程 + 10ms nanosleep 忙等（无独立线程/无自旋）。
    /// 任务取消由调用方对 group 调用 deinit() 统一处理。
    pub fn startOnIoGroup(self: *Sampler, group: *@import("../controlplane/control_plane_io_group.zig").ControlPlaneIoGroup, tick_us: i64) !void {
        self.stop_flag.store(false, .release);
        self.last_sample_ns = 0;
        self.last_trim_ns = 0;
        self.started_on_group = true;
        try group.spawnPeriodic(tick_us, self, periodicTick);
    }

    /// 每 tick 执行的采样检查：未达采样间隔直接返回；达到则取快照并回调。
    fn periodicTick(ctx: *anyopaque) void {
        const self: *Sampler = @ptrCast(@alignCast(ctx));
        if (self.stop_flag.load(.acquire)) return;
        var ts: std.os.linux.timespec = undefined;
        _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
        const now_ns = @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));
        const interval_ns = @as(u64, config_mod.rtStatsSampleIntervalMs()) * std.time.ns_per_ms;
        if (self.last_sample_ns > 0 and now_ns - self.last_sample_ns < interval_ns) return;

        // 低频堆内存修剪：间隔由 heap_trim_interval_ms 配置驱动，
        // 将空闲页通过 MADV_DONTNEED 归还 OS。
        if (self.last_trim_ns == 0 or now_ns -| self.last_trim_ns >= @as(u64, config_mod.rtHeapTrimIntervalMs()) * std.time.ns_per_ms) {
            trimHeapMemory();
            self.last_trim_ns = now_ns;
        }

        const stats = stats_mod.globalStats().snapshot();
        if (self.callback) |cb| {
            cb(self.ctx.?, stats);
        }
        self.last_sample_ns = now_ns;
    }

    /// legacy 专用线程启动路径（保留给非 daemon 调用方；daemon 使用 Io.Group）。
    pub fn start(self: *Sampler) void {
        self.stop_flag.store(false, .release);
        self.sample_thread = std.Thread.spawn(.{}, sampleLoop, .{self}) catch return;
    }

    pub fn stop(self: *Sampler) void {
        self.stop_flag.store(true, .release);
        if (self.sample_thread) |thread| {
            thread.join();
            self.sample_thread = null;
        }
    }

    pub fn setCallback(self: *Sampler, ctx: *anyopaque, comptime cb: *const fn (*anyopaque, StatsSnapshot) void) void {
        self.ctx = ctx;
        self.callback = @ptrCast(@alignCast(cb));
    }

    fn sampleLoop(self: *Sampler) void {
        var last_sample_ns: u64 = 0;

        while (!self.stop_flag.load(.acquire)) {
            // 获取当前时间
            var ts: std.os.linux.timespec = undefined;
            _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
            const now_ns = @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));

            // 采样间隔检查
            const interval_ns = @as(u64, config_mod.rtStatsSampleIntervalMs()) * std.time.ns_per_ms;
            if (last_sample_ns > 0 and now_ns - last_sample_ns < interval_ns) {
                // P0-CPU-FIX: 1ms → 10ms 空闲睡眠。
                // 之前 1ms sleep 导致 1000 唤醒/s，仅检查时间戳就消耗 ~4.6% CPU。
                // 10ms sleep → 100 唤醒/s → ~0.5% CPU，采样精度仍为 1s（误差 < 10ms）。
                const sleep_ts = std.os.linux.timespec{ .sec = 0, .nsec = @intCast(@as(u64, config_mod.rtStatsIdleSleepUs()) * std.time.ns_per_us) };
                _ = std.os.linux.nanosleep(&sleep_ts, null);
                continue;
            }

            // 低频堆内存修剪：间隔由 heap_trim_interval_ms 配置驱动。
            if (self.last_trim_ns == 0 or now_ns -| self.last_trim_ns >= @as(u64, config_mod.rtHeapTrimIntervalMs()) * std.time.ns_per_ms) {
                trimHeapMemory();
                self.last_trim_ns = now_ns;
            }

            // 从全局统计读取快照（原子操作）
            const stats = stats_mod.globalStats().snapshot();

            // 调用回调
            if (self.callback) |cb| {
                cb(self.ctx.?, stats);
            }

            last_sample_ns = now_ns;
        }
    }
};

const builtin = @import("builtin");
extern "c" fn malloc_trim(pad: usize) c_int;

/// 释放 glibc 堆中未使用的物理内存页给操作系统
pub fn trimHeapMemory() void {
    if (comptime builtin.os.tag == .linux and builtin.link_libc) {
        _ = malloc_trim(0);
    }
}

// 全局采样器实例
var g_sampler: ?Sampler = null;

pub fn getSampler() *Sampler {
    if (g_sampler == null) {
        g_sampler = Sampler.init(config_mod.rtStatsSampleIntervalMs());
    }
    return &g_sampler.?;
}

pub fn startSampling() void {
    getSampler().start();
}

pub fn stopSampling() void {
    if (g_sampler) |*s| {
        s.stop();
    }
}

test "sampler: trimHeapMemory releases unused pages" {
    trimHeapMemory();
}
