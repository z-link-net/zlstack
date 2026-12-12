//! UDS App / listener 注册表。
//!
//! 从 state.zig 拆出的控制面注册表：活跃 App 列表、listener 归属表、
//! app_id 位图及保护它们的全局锁。存储所有权随本模块；state.zig 以
//! `pub const` 转发 `allocateAppId`/`releaseAppId` 保持调用点不变，直接
//! 引用变量的路径改为导入本模块。

const std = @import("std");
const app_mod = @import("app.zig");
const limits = @import("limits.zig");

const App = app_mod.App;

pub const MAX_APPS = limits.MAX_APPS;

pub var global_apps = std.ArrayList(*App).empty;
pub var global_apps_lock = app_mod.Mutex{};
pub var global_listeners = std.AutoHashMap(u64, *App).init(std.heap.c_allocator);
pub var app_id_bitmap: std.bit_set.IntegerBitSet(MAX_APPS) = std.bit_set.IntegerBitSet(MAX_APPS).initEmpty();

/// 从位图中分配空闲的 app_id (1 .. MAX_APPS)；若超过 MAX_APPS 个活跃 App 则返回 null (fail-closed)
pub fn allocateAppId() ?u32 {
    var i: usize = 0;
    while (i < MAX_APPS) : (i += 1) {
        if (!app_id_bitmap.isSet(i)) {
            app_id_bitmap.set(i);
            return @intCast(i + 1);
        }
    }
    return null;
}

/// 释放 app_id 归还给位图
pub fn releaseAppId(app_id: u32) void {
    if (app_id >= 1 and app_id <= MAX_APPS) {
        app_id_bitmap.unset(app_id - 1);
    }
}
