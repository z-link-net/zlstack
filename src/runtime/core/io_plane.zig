//! 全局 IO Plane worker 所有者。
//!
//! IoPlane 只拥有执行 worker 以及对已初始化 StackRuntime 的引用。
//! StackRuntime 拥有 BackendOps、队列、XSK、UMEM、
//! 环以及物理回收。该模块绝不能初始化或反初始化
//! 第二个后端实例。
const std = @import("std");
const config_mod = @import("../../config.zig");
const runtime_api = @import("runtime.zig");
const MAX_PHYSICAL_QUEUES: u32 = 64;

pub const IoPlane = struct {
    allocator: std.mem.Allocator,
    runtime: *runtime_api.StackRuntime,
    io_workers: []std.Thread,
    is_running: std.atomic.Value(bool),
    queue_count: u16,

    pub fn init(allocator: std.mem.Allocator, runtime: *runtime_api.StackRuntime) !*IoPlane {
        const self = try allocator.create(IoPlane);
        self.* = .{
            .allocator = allocator,
            .runtime = runtime,
            .io_workers = &[_]std.Thread{},
            .is_running = std.atomic.Value(bool).init(false),
            .queue_count = 0,
        };
        return self;
    }

    pub fn start(self: *IoPlane) !void {
        if (self.is_running.load(.acquire)) return;

        const cfg = config_mod.load(self.allocator);
        self.queue_count = @intCast(cfg.effectiveQueueCount());
        if (self.queue_count == 0) self.queue_count = 1;
        const base_queue = if (cfg.backend == .af_xdp) cfg.af_xdp_queue else 0;
        if (base_queue >= MAX_PHYSICAL_QUEUES or self.queue_count > MAX_PHYSICAL_QUEUES - base_queue)
            return error.InvalidQueueConfiguration;

        self.io_workers = try self.allocator.alloc(std.Thread, self.queue_count);
        self.is_running.store(true, .release);
        self.runtime.is_event_loop_running.store(true, .release);

        var started: usize = 0;
        errdefer {
            self.is_running.store(false, .release);
            self.runtime.is_event_loop_running.store(false, .release);
            for (self.io_workers[0..started]) |*thread| thread.join();
            self.allocator.free(self.io_workers);
            self.io_workers = &[_]std.Thread{};
        }
        while (started < self.io_workers.len) : (started += 1) {
            self.io_workers[started] = try std.Thread.spawn(.{}, ioWorkerLoop, .{ self, @as(u16, @intCast(started)) });
        }
    }

    pub fn stop(self: *IoPlane) void {
        if (!self.is_running.swap(false, .acq_rel)) return;
        self.runtime.is_event_loop_running.store(false, .release);
        for (self.io_workers) |*thread| thread.join();
        self.allocator.free(self.io_workers);
        self.io_workers = &[_]std.Thread{};
    }

    pub fn deinit(self: *IoPlane) void {
        self.stop();
        self.allocator.destroy(self);
    }

    pub fn isRunning(self: *const IoPlane) bool {
        return self.is_running.load(.acquire);
    }

    fn ioWorkerLoop(self: *IoPlane, worker_id: u16) void {
        const zig_api = @import("../../abi/zig_api.zig");
        const os_compat = @import("../../common/os_compat.zig");
        // 保留 CPU 0 专供 OS 与管理网卡 (ens18 / SSH) 软中断使用，
        // 默认将 IO workers 绑定到 CPU 1..4（避免 worker 0 抢占 CPU 0 造成断网假死）。
        // 可通过环境变量 ZLSTACK_IO_CPU_BASE 自定义起始核心。
        const base_cpu: u16 = if (std.c.getenv("ZLSTACK_IO_CPU_BASE")) |v| blk: {
            const span = std.mem.span(v);
            break :blk std.fmt.parseInt(u16, span, 10) catch 1;
        } else 1;
        const cpu_id = base_cpu + worker_id;
        const bind_queue: u32 = if (self.runtime.config.backend == .af_xdp)
            self.runtime.config.af_xdp_queue + worker_id
        else
            worker_id;
        zig_api.bindWorkerToQueue(worker_id, bind_queue, 0, cpu_id) catch |err| {
            std.log.err("IO Plane worker {} bindWorkerToQueue failed: {any}", .{ worker_id, err });
        };
        std.log.info("IO Plane worker {} bound to queue {} (cpu_id={})", .{ worker_id, bind_queue, cpu_id });

        while (self.is_running.load(.acquire)) {
            // 自适应休眠：交由内层 zig_api.waitOn 根据 shard.last_rx_ns 与 io_idle_block_us
            // 进行时间自适应衰减（MTL 活跃窗口）与分级退避，避免瞬时无包误入 1ms 内核阻塞。
            _ = zig_api.waitOnNoCompletionDepth(worker_id, 0) catch |err| {
                std.log.err("IO Plane worker {} waitOn failed: {any}", .{ worker_id, err });
                os_compat.time.sleepMs(1);
                continue;
            };
        }
    }
};

test "io_plane: io plane attaches to one runtime without owning backend" {
    const runtime: *runtime_api.StackRuntime = @ptrFromInt(0x1000);
    const plane = try IoPlane.init(std.testing.allocator, runtime);
    defer plane.allocator.destroy(plane);
    try std.testing.expectEqual(runtime, plane.runtime);
    try std.testing.expect(!plane.isRunning());
}
