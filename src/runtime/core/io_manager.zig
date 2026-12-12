//! 单个全局 IoPlane 的生命周期适配器。
//!
//! BackendOps、队列、XSK、UMEM、环以及物理回收属于 IoPlane
//! 所引用的 StackRuntime。IoManager 只创建 IoPlane、
//! 启动/汇合其 worker，且自身从不调用 backend.init/deinit。
const std = @import("std");
const io_plane_mod = @import("io_plane.zig");
const runtime = @import("runtime_init.zig");
const app_context = @import("../app/app_context.zig");
const Mutex = @import("../../ipc/uds/app.zig").Mutex;
const runtime_debug = @import("runtime_debug.zig");
const swallowed = @import("../../common/swallowed.zig");

pub const IoManager = struct {
    allocator: std.mem.Allocator,
    plane: ?*io_plane_mod.IoPlane = null,
    lifecycle_lock: Mutex = .{},
    /// 用于 UDS 控制面心跳的无锁健康位。完整的
    /// debugIoPlane() 快照会遍历/锁定流状态，不适合
    /// 作为每次 epoll 循环的存活检查。
    plane_running: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    pub fn init(allocator: std.mem.Allocator) !*IoManager {
        const self = try allocator.create(IoManager);
        self.* = .{ .allocator = allocator };
        return self;
    }

    pub fn startIfNeeded(self: *IoManager) !void {
        self.lifecycle_lock.lock();
        defer self.lifecycle_lock.unlock();

        if (self.plane) |plane| {
            if (self.plane_running.load(.acquire) and plane.isRunning()) return;
            // 已停止的 plane 绝不会被复用。显式保持该指针不变量，
            // 使失败/重启的 bind 不会泄漏旧的 plane。
            self.plane_running.store(false, .release);
            plane.deinit();
            self.plane = null;
        }

        // 这是 bind_port 使用的唯一懒启动入口。
        // StackRuntime 初始化拥有唯一的 BackendOps 实例。
        const stack_runtime = runtime.getOrInit();
        const plane = try io_plane_mod.IoPlane.init(self.allocator, stack_runtime);
        errdefer plane.deinit();
        try plane.start();
        self.plane = plane;
        self.plane_running.store(true, .release);
    }

    /// 在全局 IO Plane 启动之后，为一个 AppRuntime 发布当前所有存活的
    /// 物理 QueueOwner 绑定。报文处理只能读取这些已发布的绑定；
    /// 不得在 RX 热路径中发现或创建
    /// 绑定。
    pub fn bindAppRuntime(self: *IoManager, app_runtime: anytype) !void {
        self.lifecycle_lock.lock();
        defer self.lifecycle_lock.unlock();

        const plane = self.plane orelse return error.IoPlaneUnavailable;
        if (!self.plane_running.load(.acquire) or !plane.isRunning())
            return error.IoPlaneUnavailable;

        var bound: usize = 0;
        var bound_sources: [64]?*const @import("../app/app_io_lane.zig").AppIoLane = [_]?*const @import("../app/app_io_lane.zig").AppIoLane{null} ** 64;
        errdefer {
            for (bound_sources[0..bound]) |source| {
                if (source) |value| app_runtime.unbindBackendLane(@constCast(value)) catch {
                    swallowed.note(.runtime_best_effort);
                };
            }
        }

        for (plane.runtime.shards) |*shard| {
            if (!shard.is_io_worker) continue;
            const source = shard.queue_runtime orelse continue;
            var added = true;
            app_runtime.bindBackendLane(source, shard.runtime_context) catch |err| switch (err) {
                error.DuplicateLane => added = false,
                else => return err,
            };
            if (added) {
                if (bound >= bound_sources.len) return error.TooManyQueueOwners;
                bound_sources[bound] = source;
                bound += 1;
            }
        }
    }

    pub fn stopIfIdle(self: *IoManager) void {
        if (app_context.getAppStackManager().active_apps_count.load(.acquire) != 0) return;
        self.stop();
    }

    pub fn stop(self: *IoManager) void {
        self.lifecycle_lock.lock();
        defer self.lifecycle_lock.unlock();
        if (self.plane) |plane| {
            self.plane_running.store(false, .release);
            plane.deinit();
            self.plane = null;
        }
    }

    pub fn isRunning(self: *const IoManager) bool {
        return self.plane_running.load(.acquire);
    }

    pub fn forceStop(self: *IoManager) void {
        self.stop();
    }

    /// 返回有界的仅含值 IO plane 快照。owner 数组携带
    /// 物理队列与 owner ID，绝不携带 AppIoLane 指针。
    pub fn debugIoPlane(self: *IoManager) runtime_debug.DebugIoPlaneInfo {
        var info = runtime_debug.DebugIoPlaneInfo{};
        const plane = self.plane orelse return info;
        info.running = plane.isRunning();
        info.queue_count = plane.queue_count;
        info.flow_route_count = plane.runtime.ingress_router.flowCount();
        info.listener_route_count = plane.runtime.ingress_router.listenerCount();
        info.runtime_count = plane.runtime.ingress_router.runtimeCount();
        info.failure_reason = plane.runtime.ingress_router.failureReason();
        const cid_stats = plane.runtime.ingress_router.cidRouteStats();
        info.cid_route_count = cid_stats.count;
        info.cid_route_capacity = cid_stats.capacity;
        info.cid_route_hits = cid_stats.hits;
        info.cid_route_misses = cid_stats.misses;
        info.cid_route_overwritten = cid_stats.overwritten;
        for (plane.runtime.shards) |*shard| {
            if (!shard.is_io_worker) continue;
            if (info.physical_owner_count >= info.physical_owner_queue_ids.len) break;
            if (shard.queue_runtime) |queue_runtime| {
                const index = info.physical_owner_count;
                info.physical_owner_queue_ids[index] = queue_runtime.backendQueueId();
                info.physical_owner_ids[index] = queue_runtime.ownerId();
                info.physical_owner_count += 1;
                if (info.failure_reason == .none) info.failure_reason = shard.rx_batch.failureReason();
            }
        }
        return info;
    }

    pub fn deinit(self: *IoManager) void {
        self.forceStop();
        self.allocator.destroy(self);
    }
};

var g_io_manager: ?*IoManager = null;
var g_io_manager_lock: Mutex = .{};

pub fn getIoManager() *IoManager {
    g_io_manager_lock.lock();
    defer g_io_manager_lock.unlock();
    if (g_io_manager) |mgr| return mgr;
    g_io_manager = IoManager.init(std.heap.c_allocator) catch |err| {
        std.log.err("Failed to init IoManager: {any}", .{err});
        std.process.exit(1);
    };
    return g_io_manager.?;
}

pub fn shutdown() void {
    g_io_manager_lock.lock();
    defer g_io_manager_lock.unlock();
    if (g_io_manager) |mgr| {
        mgr.deinit();
        g_io_manager = null;
    }
}

test "io_manager: concurrent callers obtain one global manager" {
    const Worker = struct {
        fn run(result: **IoManager) void {
            result.* = getIoManager();
        }
    };
    var results: [16]*IoManager = undefined;
    var threads: [16]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |thread| thread.join();
    for (&threads, &results) |*thread, *result| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{result});
        started += 1;
    }
    for (threads[0..started]) |thread| thread.join();
    started = 0;
    for (results) |result| try std.testing.expect(result == results[0]);
}

test "io_manager: io manager starts with one runtime-backed plane" {
    const manager = try IoManager.init(std.testing.allocator);
    defer manager.allocator.destroy(manager);
    try std.testing.expect(manager.plane == null);
}
