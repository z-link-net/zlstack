//! UDS App / listener 注册表。
//!
//! 从 state.zig 拆出的控制面注册表：活跃 App 列表、listener 归属表、
//! app_id 位图及保护它们的全局锁。存储所有权随本模块；state.zig 以
//! `pub const` 转发 `allocateAppId`/`releaseAppId` 保持调用点不变，直接
//! 引用变量的路径改为导入本模块。

const std = @import("std");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");
const route_mod = @import("../../io/shard_direct_route.zig");

const App = app_mod.App;

pub const MAX_APPS = limits.MAX_APPS;

pub const AppRegistryState = struct {
    global_apps: std.ArrayList(*App),
    global_apps_lock: app_mod.Mutex,
    global_listeners: std.AutoHashMap(u64, *App),
    app_id_bitmap: std.bit_set.IntegerBitSet(MAX_APPS),
};

/// 控制面 App/listener 注册表唯一实例（原 4 个模块级变量收敛为单一结构体）。
pub var registry: AppRegistryState = .{
    .global_apps = std.ArrayList(*App).empty,
    .global_apps_lock = app_mod.Mutex{},
    .global_listeners = std.AutoHashMap(u64, *App).init(std.heap.c_allocator),
    .app_id_bitmap = std.bit_set.IntegerBitSet(MAX_APPS).initEmpty(),
};

/// App 注册事务使用的 shard-direct 路由表。旧快照保留到读者释放，
/// lane 不会在代际切换前复用。
pub var shard_direct_routes: route_mod.RouteRegistry = .{};

/// 从位图中分配空闲的 app_id (1 .. MAX_APPS)；若超过 MAX_APPS 个活跃 App 则返回 null (fail-closed)
pub fn allocateAppId() ?u32 {
    var i: usize = 0;
    while (i < MAX_APPS) : (i += 1) {
        if (!registry.app_id_bitmap.isSet(i)) {
            registry.app_id_bitmap.set(i);
            return @intCast(i + 1);
        }
    }
    return null;
}

/// 释放 app_id 归还给位图
pub fn releaseAppId(app_id: u32) void {
    if (app_id >= 1 and app_id <= MAX_APPS) {
        registry.app_id_bitmap.unset(app_id - 1);
    }
}
