//! 用于本地契约测试的 AppRuntime V2 生命周期探测。
//!
//! 此辅助模块有意从 AppRuntimeHandle 和
//! AppContext 状态证明 App 所有权。它绝不从物理 shard 推断 App 身份。
const std = @import("std");
const config_mod = @import("../../config.zig");
const app_context = @import("../../runtime/app/app_context.zig");
const app_handle = @import("../../runtime/app/app_handle.zig");
const io_manager = @import("../../runtime/core/io_manager.zig");
const ingress_router = @import("../../runtime/datapath/ingress_router.zig");
const runtime = @import("../../runtime/core/init.zig");

pub const RegisteredApp = struct {
    app_id: u32,
    handle: app_handle.AppRuntimeHandle,
    context: *app_context.AppContext,
};

pub const BoundListener = struct {
    handle: app_handle.AppRuntimeHandle,
    listener: u64,
    port: u16,
};

const OwnedListener = struct {
    app_id: u32,
    bound: BoundListener,
};

pub const AppProbe = struct {
    allocator: std.mem.Allocator,
    manager: *app_context.AppStackManager,
    router: ?*ingress_router.IngressRouter,
    apps: std.ArrayList(RegisteredApp),
    listeners: std.ArrayList(OwnedListener),
    previous_config: config_mod.Config,

    pub fn init(allocator: std.mem.Allocator, backend: config_mod.BackendKind) !AppProbe {
        const previous_config = config_mod.global;
        config_mod.global.backend = backend;
        errdefer config_mod.global = previous_config;

        const manager = app_context.getAppStackManager();

        return .{
            .allocator = allocator,
            // 使用生产 AppStackManager 单例：全局 TX 查找
            // 和此探测的 App worker 现在解析同一注册表。
            .manager = manager,
            // 物理运行时拥有生产 Router。它在 bind 时
            // 惰性解析，因此仅注册的探测不会创建
            // IoPlane 或初始化后端状态。
            .router = null,
            .apps = std.ArrayList(RegisteredApp).empty,
            .listeners = std.ArrayList(OwnedListener).empty,
            .previous_config = previous_config,
        };
    }

    pub fn deinit(self: *AppProbe) void {
        // 投影移除必须先于监听器关闭，使迟到的关闭无法
        // 撤销替换 App 的端口映射。
        var listener_index = self.listeners.items.len;
        while (listener_index != 0) {
            listener_index -= 1;
            const owned = self.listeners.items[listener_index];
            if (self.router) |router| {
                _ = router.unbindListener(.tcp(owned.bound.port), owned.bound.handle) catch {};
            }
            _ = self.manager.unbindPortForHandle(
                owned.app_id,
                owned.bound.port,
                owned.bound.handle,
            ) catch {};
        }

        // 在 AppContext 被移除且其 worker 被 join 之前，
        // 通过各自的 AppRuntime 关闭不透明监听器句柄。
        for (self.listeners.items) |owned| {
            for (self.apps.items) |registered| {
                if (registered.app_id == owned.app_id and registered.handle.same(owned.bound.handle)) {
                    registered.context.stack_runtime.closeListener(owned.bound.listener);
                    break;
                }
            }
        }

        var app_index = self.apps.items.len;
        while (app_index != 0) {
            app_index -= 1;
            const registered = self.apps.items[app_index];
            if (self.router) |router| {
                router.unregisterRuntime(registered.handle) catch |err| switch (err) {
                    error.RuntimeUnavailable => {},
                    else => {},
                };
            }
            if (self.manager.unregisterAppStack(registered.app_id)) |removed| {
                removed.deinit();
            }
        }

        self.listeners.deinit(self.allocator);
        self.apps.deinit(self.allocator);

        // stopIfIdle 是 bind_port 使用的生命周期边界。全局
        // 生产 Router 和 App manager 仍归各自运行时所有。
        io_manager.getIoManager().stopIfIdle();
        config_mod.global = self.previous_config;
        self.* = undefined;
    }

    pub fn registerApp(self: *AppProbe, app_id: u32) !RegisteredApp {
        const handle = try self.manager.allocateRuntimeHandle(1);
        errdefer self.manager.releaseRuntimeHandle(handle);

        const context = try self.manager.createAppContextWithHandle(app_id, handle, &config_mod.global);
        errdefer {
            if (self.manager.unregisterAppStack(app_id)) |removed| removed.deinit();
        }

        const registered = RegisteredApp{
            .app_id = app_id,
            .handle = handle,
            .context = context,
        };
        try self.apps.append(self.allocator, registered);
        return registered;
    }

    pub fn expectRegisteredState(self: *AppProbe, registered: RegisteredApp, port: u16) !void {
        try std.testing.expect(registered.context.stack_runtime.protocolEngine() != null);
        try std.testing.expectEqual(@as(usize, 0), registered.context.stack_runtime.sessionTable().countListeners());
        try std.testing.expect(!registered.context.stack_runtime.ownsListenerPort(port));
        try std.testing.expect(self.manager.getAppContextForPort(port) == null);
        try std.testing.expect(io_manager.getIoManager().plane == null);
        try std.testing.expect(registered.context.stack_runtime.isRunning());
        try std.testing.expect(registered.context.worker_threads.len > 0);
        try std.testing.expectEqual(registered.handle, registered.context.stack_runtime.runtimeHandle());
        try std.testing.expect(registered.context.stack_runtime.protocol.identity().same(registered.handle));
        try std.testing.expectEqual(registered.context, self.manager.getAppContextForRuntimeHandle(registered.handle));
    }

    pub fn bindPort(self: *AppProbe, registered: RegisteredApp, port: u16) !BoundListener {
        const current = self.manager.getAppContextForRuntimeHandle(registered.handle) orelse return error.AppNotFound;
        if (current != registered.context) return error.StaleGeneration;
        if (self.manager.getAppContextForPort(port) != null) return error.AddressInUse;

        const listener = try registered.context.stack_runtime.listenExclusive(port);
        errdefer registered.context.stack_runtime.closeListener(listener);

        try io_manager.getIoManager().startIfNeeded();
        const router = runtime.getOrInit().ingress_router;
        self.router = router;
        try router.registerRuntime(registered.handle, 0);
        errdefer router.unregisterRuntime(registered.handle) catch {};
        try router.bindListener(.tcp(port), registered.handle);
        errdefer router.unbindListener(.tcp(port), registered.handle) catch {};
        try self.manager.projectPortForHandle(registered.app_id, port, registered.handle);

        const bound = BoundListener{
            .handle = registered.handle,
            .listener = listener,
            .port = port,
        };
        self.listeners.append(self.allocator, .{ .app_id = registered.app_id, .bound = bound }) catch |err| {
            _ = self.manager.unbindPortForHandle(registered.app_id, port, registered.handle) catch {};
            return err;
        };
        return bound;
    }

    /// 在测试直接构造 SessionTable/Engine 状态之前
    /// 停止并 join App worker。这是有意显式的，
    /// 而不是依赖针对 worker 循环的时序。
    pub fn stopWorkerForTest(self: *AppProbe, registered: RegisteredApp) void {
        self.manager.stopWorkerForTest(registered.context);
    }

    pub fn startWorkerForTest(self: *AppProbe, registered: RegisteredApp) !void {
        try self.manager.startWorkerForTest(registered.context);
    }

    pub fn expectBoundState(self: *AppProbe, registered: RegisteredApp, port: u16, listener: u64) !void {
        try std.testing.expect(listener != 0);
        try std.testing.expect(registered.context.stack_runtime.ownsListenerPort(port));
        try std.testing.expectEqual(@as(?u16, port), registered.context.stack_runtime.listenerPort(listener));
        try std.testing.expectEqual(registered.context, self.manager.getAppContextForPort(port));
        const router = self.router orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(registered.handle, router.lookupListener(.tcp(port)).?);
        try std.testing.expectEqual(@as(usize, 1), ioPlaneCountValue());
    }

    pub fn ioPlaneCount(self: *const AppProbe) usize {
        _ = self;
        return ioPlaneCountValue();
    }
};

fn ioPlaneCountValue() usize {
    return if (io_manager.getIoManager().plane != null) 1 else 0;
}
