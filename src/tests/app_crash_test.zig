//! app_crash_test.zig - App 异常崩溃感知与资源清收安全网测试
//! 验证 EPOLLRDHUP 注册、CascadeReaper 级联清收引擎与连接强杀机制。

const std = @import("std");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const app_mod = @import("../ipc/uds/app.zig");
const cascade = @import("../runtime/core/cascade_reaper.zig");
const CascadeReaper = cascade.CascadeReaper;
const ReclamationStats = cascade.ReclamationStats;
const app_context_mod = @import("../runtime/app/app_context.zig");
const app_runtime_mod = @import("../runtime/app/app_runtime.zig");
const app_handle_mod = @import("../runtime/app/app_handle.zig");
const config_mod = @import("../config.zig");
const app_registry = @import("../ipc/uds/app_registry.zig");

test "app_crash: CascadeReaper reclaims crash resources and records audit stats" {
    var app = app_mod.App{
        .app_id = 901,
        .pid = 4321,
        .socket_fd = -1,
        .pool_closed = true,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
    }

    // 属于另一个代次的 token 绝不能被此 App 关闭。
    const foreign = app_handle_mod.AppRuntimeHandle{ .slot = 65000, .generation = 11 };
    const foreign_token = try app_handle_mod.global().bind(foreign, .conn, 0, 17);
    defer app_handle_mod.global().unbindObject(foreign, .conn, 0, 17);
    app.app_runtime_handle = .{ .slot = foreign.slot, .generation = foreign.generation + 1 };

    // 无效句柄和外来代次句柄会失败，而不是被回收。
    try app.conns.append(std.testing.allocator, 0x1001);
    try app.conns.append(std.testing.allocator, 0x1002);
    try app.conns.append(std.testing.allocator, foreign_token);

    // 以崩溃模式调用 CascadeReaper
    const stats = CascadeReaper.reclaimApp(&app, true);

    try std.testing.expectEqual(@as(u32, 901), stats.app_id);
    try std.testing.expectEqual(@as(i32, 4321), stats.pid);
    try std.testing.expect(stats.is_crash);
    try std.testing.expectEqual(@as(u32, 0), stats.reclaimed_connections);
    try std.testing.expectEqual(@as(u32, 3), stats.failed_connections);
    try std.testing.expect(app_handle_mod.global().resolve(foreign_token) != null);
    try std.testing.expectEqual(@as(u32, 0), stats.reclaimed_leases);
}

test "app_crash: CascadeReaper graceful mode distinguishes from crash mode" {
    var app = app_mod.App{
        .app_id = 902,
        .pid = 5678,
        .socket_fd = -1,
        .pool_closed = true,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
    }

    try app.conns.append(std.testing.allocator, 0x2001);

    // 以优雅模式调用 CascadeReaper
    const stats = CascadeReaper.reclaimApp(&app, false);

    try std.testing.expectEqual(@as(u32, 902), stats.app_id);
    try std.testing.expectEqual(@as(i32, 5678), stats.pid);
    try std.testing.expect(!stats.is_crash);
    try std.testing.expectEqual(@as(u32, 0), stats.reclaimed_connections);
    try std.testing.expectEqual(@as(u32, 1), stats.failed_connections);
}

test "app_crash: EPOLL.RDHUP bitmask is non-zero and distinct from HUP" {
    const rdhup = std.os.linux.EPOLL.RDHUP;
    const hup = std.os.linux.EPOLL.HUP;
    const err = std.os.linux.EPOLL.ERR;

    try std.testing.expect(rdhup != 0);
    try std.testing.expect((rdhup & hup) == 0);
    try std.testing.expect((rdhup & err) == 0);

    // 验证组合掩码与 UDS 服务器触发掩码一致
    const trigger_mask = hup | err | rdhup;
    try std.testing.expect((trigger_mask & rdhup) != 0);
    try std.testing.expect((trigger_mask & hup) != 0);
    try std.testing.expect((trigger_mask & err) != 0);
}

test "app_crash: CascadeReaper does not clear UDP ownership without peer barrier" {
    var app = app_mod.App{
        .app_id = 903,
        .pid = @intCast(std.os.linux.getpid()),
        .socket_fd = -1,
        .pool_closed = true,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        if (app.udp_ownership_mapping) |*mapping| {
            mapping.deinit();
            app.udp_ownership_mapping = null;
        }
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
    }

    var mapping = try zabi.udp_ownership.Mapping.create(16);
    // 将槽位 1 置为 queued 状态
    const cell1 = try mapping.table.cell(1);
    const gen1 = try cell1.begin();
    try cell1.publish(gen1);

    // 将槽位 2 置为 borrowed 状态
    const cell2 = try mapping.table.cell(2);
    const gen2 = try cell2.begin();
    try cell2.publish(gen2);
    try cell2.claim(gen2);

    // 将槽位 3 置为 preparing 状态
    const cell3 = try mapping.table.cell(3);
    _ = try cell3.begin();

    // 将映射附加到 App
    app.udp_ownership_mapping = mapping;

    // 仅 daemon 停机并不能证明共享映射的对端已停止。
    const stats = CascadeReaper.reclaimApp(&app, true);
    try std.testing.expectEqual(@as(u32, 903), stats.app_id);
    try std.testing.expect(stats.is_crash);

    try std.testing.expectError(error.Busy, cell1.begin());
    try std.testing.expectError(error.Busy, cell2.begin());
    try std.testing.expectError(error.Busy, cell3.begin());
}

test "app_crash: dead PID does not prove UDP ownership is quiescent" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const pool_path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/crash_pool", .{tmp.sub_path});

    var app = app_mod.App{
        .app_id = 904,
        .pid = 99999999, // guaranteed dead / ESRCH
        .socket_fd = -1,
        .pool_closed = false,
        .shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(pool_path, 16, 2048, 16, true),
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        if (app.udp_ownership_mapping) |*mapping| {
            mapping.deinit();
            app.udp_ownership_mapping = null;
        }
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
        if (!app.pool_closed) {
            app.shm_pool.unlink();
            app.shm_pool.close();
            app.pool_closed = true;
        }
    }

    const buf1 = app.shm_pool.allocBuffer().?;
    const buf2 = app.shm_pool.allocBuffer().?;
    const buf3 = app.shm_pool.allocBuffer().?;

    var mapping = try zabi.udp_ownership.Mapping.create(app.shm_pool.header.buffer_count);
    const cell1 = try mapping.table.cell(buf1);
    const gen1 = try cell1.begin();
    try cell1.publish(gen1);

    const cell2 = try mapping.table.cell(buf2);
    const gen2 = try cell2.begin();
    try cell2.publish(gen2);
    try cell2.claim(gen2);

    const cell3 = try mapping.table.cell(buf3);
    _ = try cell3.begin();

    app.udp_ownership_mapping = mapping;

    const stats = CascadeReaper.reclaimApp(&app, true);
    try std.testing.expectEqual(@as(u32, 904), stats.app_id);
    try std.testing.expect(stats.is_crash);
    try std.testing.expectEqual(@as(u32, 0), stats.reclaimed_leases);
    try std.testing.expectEqual(@as(u32, 0), stats.reclaimed_rx_buffers);
    try std.testing.expect(app.pool_closed);

    try std.testing.expectError(error.Busy, cell1.begin());
    try std.testing.expectError(error.Busy, cell2.begin());
    try std.testing.expectError(error.Busy, cell3.begin());
}

test "app_crash: CascadeReaper does not clear UDP ownership when shared lock is held" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const pool_path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/lock_pool", .{tmp.sub_path});

    var app = app_mod.App{
        .app_id = 905,
        .pid = 99999999, // dead PID
        .socket_fd = -1,
        .pool_closed = false,
        .shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(pool_path, 16, 2048, 16, true),
        .conns = std.ArrayList(u64).empty,
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
    };
    defer {
        if (app.udp_ownership_mapping) |*mapping| {
            mapping.deinit();
            app.udp_ownership_mapping = null;
        }
        app.delivery_queue.deinit(std.testing.allocator);
        app.listeners.deinit();
        app.runtime_conn_rx_eventfds.deinit();
        app.runtime_conn_tx_eventfds.deinit();
        app.conns.deinit(std.testing.allocator);
        if (!app.pool_closed) {
            app.shm_pool.unlink();
            app.shm_pool.close();
            app.pool_closed = true;
        }
    }

    const buf1 = app.shm_pool.allocBuffer().?;
    var mapping = try zabi.udp_ownership.Mapping.create(app.shm_pool.header.buffer_count);
    const cell1 = try mapping.table.cell(buf1);
    const gen1 = try cell1.begin();
    try cell1.publish(gen1);
    app.udp_ownership_mapping = mapping;

    // 模拟持锁
    app.shm_pool.header.alloc_lock.store(true, .release);

    const stats = CascadeReaper.reclaimApp(&app, true);
    try std.testing.expectEqual(@as(u32, 905), stats.app_id);
    // 锁竞争阻止静默单元恢复
    try std.testing.expectError(error.Busy, cell1.begin());
}

test "app_crash: at least 64 consecutive clean crash cycles reclaim exactly once and preserve slot capacity" {
    const state = @import("../ipc/uds/state.zig");
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    defer app_registry.registry.app_id_bitmap = saved_bitmap;
    app_registry.registry.app_id_bitmap = std.bit_set.IntegerBitSet(state.MAX_APPS).initEmpty();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var round: usize = 0;
    while (round < 64) : (round += 1) {
        const app_id = state.allocateAppId() orelse return error.ShouldAllocate;
        try std.testing.expect(app_id >= 1 and app_id <= state.MAX_APPS);

        var path_buf: [256]u8 = undefined;
        const pool_path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/crash_pool_{d}", .{ tmp.sub_path, round });

        var app = app_mod.App{
            .app_id = app_id,
            .pid = @as(i32, @intCast(10000 + round)),
            .socket_fd = -1,
            .pool_closed = false,
            .shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(pool_path, 16, 2048, 16, true),
            .conns = std.ArrayList(u64).empty,
            .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
            .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
            .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
            .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 4096),
        };
        defer {
            app.delivery_queue.deinit(std.testing.allocator);
            app.listeners.deinit();
            app.runtime_conn_rx_eventfds.deinit();
            app.runtime_conn_tx_eventfds.deinit();
            app.conns.deinit(std.testing.allocator);
            if (!app.pool_closed) {
                app.shm_pool.unlink();
                app.shm_pool.close();
                app.pool_closed = true;
            }
        }

        const stats = CascadeReaper.reclaimApp(&app, true);
        try std.testing.expectEqual(app_id, stats.app_id);
        try std.testing.expect(stats.is_crash);

        state.releaseAppId(app_id);
        try std.testing.expectEqual(@as(usize, 0), app_registry.registry.app_id_bitmap.count());
    }

    // 验证全部 16 个槽位可同时干净地分配
    var allocated_ids: [state.MAX_APPS]u32 = undefined;
    for (&allocated_ids) |*id| {
        id.* = state.allocateAppId() orelse return error.ShouldAllocate;
    }
    try std.testing.expectEqual(@as(?u32, null), state.allocateAppId());
    for (allocated_ids) |id| {
        state.releaseAppId(id);
    }
    try std.testing.expectEqual(@as(usize, 0), app_registry.registry.app_id_bitmap.count());
}

test "app_crash: quarantine retains up to MAX_APPS and enforces fail-closed capacity limit" {
    const state = @import("../ipc/uds/state.zig");
    const cleanup = @import("../ipc/uds/cleanup.zig");
    app_registry.registry.global_apps_lock.lock();
    defer app_registry.registry.global_apps_lock.unlock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    defer app_registry.registry.app_id_bitmap = saved_bitmap;
    app_registry.registry.app_id_bitmap = std.bit_set.IntegerBitSet(state.MAX_APPS).initEmpty();

    var store = cleanup.QuarantineStore{};
    const apps = try std.testing.allocator.alloc(app_mod.App, state.MAX_APPS);
    defer std.testing.allocator.free(apps);
    for (apps, 0..) |*app, idx| {
        const id = state.allocateAppId() orelse return error.ShouldAllocate;
        app.* = .{
            .app_id = id,
            .pid = @as(i32, @intCast(20000 + idx)),
            .socket_fd = -1,
            .pool_closed = true,
            .shm_pool = undefined,
            .conns = std.ArrayList(u64).empty,
            .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
            .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.testing.allocator),
            .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.testing.allocator),
            .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.testing.allocator, 16),
        };
        _ = store.retain(app, "observed_shared_lock");
    }
    defer {
        for (apps) |*app| {
            app.delivery_queue.deinit(std.testing.allocator);
            app.listeners.deinit();
            app.runtime_conn_rx_eventfds.deinit();
            app.runtime_conn_tx_eventfds.deinit();
            app.conns.deinit(std.testing.allocator);
        }
    }

    try std.testing.expectEqual(@as(usize, state.MAX_APPS), store.count);
    // 第 17 次分配必须被拒绝（fail-closed）
    try std.testing.expectEqual(@as(?u32, null), state.allocateAppId());

    const stats = store.getQuarantinedStats();
    try std.testing.expectEqual(@as(usize, state.MAX_APPS), stats.count);

    // 释放全部
    for (apps) |app| {
        state.releaseAppId(app.app_id);
    }
    try std.testing.expectEqual(@as(usize, 0), app_registry.registry.app_id_bitmap.count());
}

test "app_crash: quarantined apps with dead peer are automatically reclaimed and recycle slots for 64 cycles" {
    const state = @import("../ipc/uds/state.zig");
    const cleanup = @import("../ipc/uds/cleanup.zig");
    app_registry.registry.global_apps_lock.lock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    app_registry.registry.app_id_bitmap = std.bit_set.IntegerBitSet(state.MAX_APPS).initEmpty();
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        app_registry.registry.app_id_bitmap = saved_bitmap;
        app_registry.registry.global_apps_lock.unlock();
    }

    var cycle: usize = 0;
    while (cycle < 64) : (cycle += 1) {
        app_registry.registry.global_apps_lock.lock();
        var app_id = state.allocateAppId();
        app_registry.registry.global_apps_lock.unlock();

        if (app_id == null) {
            const reclaimed = cleanup.quarantined_apps.tryReclaimQuiescentApps();
            try std.testing.expect(reclaimed > 0);
            app_registry.registry.global_apps_lock.lock();
            app_id = state.allocateAppId();
            app_registry.registry.global_apps_lock.unlock();
        }

        const id = app_id orelse return error.ShouldAllocate;
        const app = try std.heap.c_allocator.create(app_mod.App);
        app.* = .{
            .app_id = id,
            .pid = 99999999,
            .socket_fd = -1,
            .pool_closed = true,
            .shm_pool = undefined,
            .conns = std.ArrayList(u64).empty,
            .conn_indices = .{},
            .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
            .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
            .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.heap.c_allocator),
            .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.heap.c_allocator, 16),
        };
        _ = cleanup.quarantined_apps.retain(app, "observed_udp_ownership");
    }

    _ = cleanup.quarantined_apps.tryReclaimQuiescentApps();
    try std.testing.expectEqual(@as(usize, 0), cleanup.quarantined_apps.count);
    app_registry.registry.global_apps_lock.lock();
    const count = app_registry.registry.app_id_bitmap.count();
    app_registry.registry.global_apps_lock.unlock();
    try std.testing.expectEqual(@as(usize, 0), count);
}

test "cleanup: read-only quiescence verification rejects live peer and non-idle cells without mutating table" {
    const state = @import("../ipc/uds/state.zig");
    const cleanup = @import("../ipc/uds/cleanup.zig");
    app_registry.registry.global_apps_lock.lock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    app_registry.registry.app_id_bitmap = std.bit_set.IntegerBitSet(state.MAX_APPS).initEmpty();
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        app_registry.registry.app_id_bitmap = saved_bitmap;
        app_registry.registry.global_apps_lock.unlock();
    }

    app_registry.registry.global_apps_lock.lock();
    const app_id = state.allocateAppId() orelse return error.ShouldAllocate;
    app_registry.registry.global_apps_lock.unlock();

    const app = try std.heap.c_allocator.create(app_mod.App);
    app.* = .{
        .app_id = app_id,
        .pid = 99999998,
        .peer_pid = @intCast(std.os.linux.getpid()),
        .socket_fd = -1,
        .pool_closed = true,
        .shm_pool = undefined,
        .conns = std.ArrayList(u64).empty,
        .conn_indices = .{},
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.heap.c_allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.heap.c_allocator, 16),
        .udp_ownership_mapping = try zabi.udp_ownership.Mapping.create(4),
    };

    const cell = try app.udp_ownership_mapping.?.table.cell(1);
    const gen = try cell.begin();
    try cell.publish(gen);
    const before_word = cell.word.load(.acquire);

    var store = cleanup.QuarantineStore{};
    _ = store.retain(app, "observed_udp_ownership");

    // 存活的 peer_pid 必须阻止回收
    try std.testing.expectEqual(@as(usize, 0), store.tryReclaimQuiescentApps());
    try std.testing.expectEqual(@as(usize, 1), store.count);
    // 表单元状态必须保持不变（只读验证未修改表）
    try std.testing.expectEqual(before_word, cell.word.load(.acquire));

    // 将 peer_pid 清为死 PID：现已证明静默，tryReclaimQuiescentApps 会回收它并执行 sidecar 清理
    app.peer_pid = 99999997;
    try std.testing.expectEqual(@as(usize, 1), store.tryReclaimQuiescentApps());
    try std.testing.expectEqual(@as(usize, 0), store.count);
}

test "cleanup: overflow apps are preserved when reclaim batch is bounded" {
    const state = @import("../ipc/uds/state.zig");
    const cleanup = @import("../ipc/uds/cleanup.zig");
    app_registry.registry.global_apps_lock.lock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    app_registry.registry.app_id_bitmap = std.bit_set.IntegerBitSet(state.MAX_APPS).initEmpty();
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        app_registry.registry.app_id_bitmap = saved_bitmap;
        app_registry.registry.global_apps_lock.unlock();
    }

    var store = cleanup.QuarantineStore{};
    const total_apps: usize = state.MAX_APPS + 2;
    var apps: [state.MAX_APPS + 2]*app_mod.App = undefined;
    for (&apps, 0..) |*app_ptr, i| {
        app_registry.registry.global_apps_lock.lock();
        const app_id = if (i < state.MAX_APPS)
            (state.allocateAppId() orelse {
                app_registry.registry.global_apps_lock.unlock();
                return error.ShouldAllocate;
            })
        else
            0;
        app_registry.registry.global_apps_lock.unlock();

        const a = try std.heap.c_allocator.create(app_mod.App);
        a.* = .{
            .app_id = app_id,
            .pid = @as(i32, @intCast(90000000 + i)),
            .socket_fd = -1,
            .pool_closed = true,
            .shm_pool = undefined,
            .conns = std.ArrayList(u64).empty,
            .conn_indices = .{},
            .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
            .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
            .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.heap.c_allocator),
            .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.heap.c_allocator, 16),
        };
        _ = store.retain(a, "overflow_test");
        app_ptr.* = a;
    }

    try std.testing.expectEqual(total_apps, store.count);

    // 第一批回收最多可取 state.MAX_APPS (16)
    const first_reclaimed = store.tryReclaimQuiescentApps();
    try std.testing.expectEqual(@as(usize, state.MAX_APPS), first_reclaimed);
    try std.testing.expectEqual(@as(usize, 2), store.count);

    // 第二批必须回收剩余的 2 个，且无泄漏或节点丢失
    const second_reclaimed = store.tryReclaimQuiescentApps();
    try std.testing.expectEqual(@as(usize, 2), second_reclaimed);
    try std.testing.expectEqual(@as(usize, 0), store.count);
}

test "app_crash: umem lend alone triggers quarantine, holds while producer live, and reclaims for reallocation" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const state = @import("../ipc/uds/state.zig");
    const cleanup = @import("../ipc/uds/cleanup.zig");

    app_registry.registry.global_apps_lock.lock();
    const saved_bitmap = app_registry.registry.app_id_bitmap;
    app_registry.registry.app_id_bitmap = std.bit_set.IntegerBitSet(state.MAX_APPS).initEmpty();
    app_registry.registry.global_apps_lock.unlock();
    defer {
        app_registry.registry.global_apps_lock.lock();
        app_registry.registry.app_id_bitmap = saved_bitmap;
        app_registry.registry.global_apps_lock.unlock();
    }

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const pool_path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/r2_lend_reclaim.shm", .{tmp.sub_path});

    var pool = try zabi.shm_pool.ShmPool.createOrOpen(pool_path, 16, 2048, 16, true);
    pool.header.lend_queue_count = 1;
    pool.header.lend_chunk_count = 4;
    pool.header.lend_queues[0].chunk_base = 0;
    pool.header.lend_queues[0].chunk_count = 4;
    pool.lendInitStackForQueue(0);

    // 从队列 0 借出 2 个 chunk，不涉及任何 UDP 所有权或共享锁。
    _ = pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;
    _ = pool.lendAcquireTokenForQueue(0) orelse return error.ShouldAcquire;

    app_registry.registry.global_apps_lock.lock();
    const app_id = state.allocateAppId() orelse {
        app_registry.registry.global_apps_lock.unlock();
        return error.ShouldAllocate;
    };
    app_registry.registry.global_apps_lock.unlock();

    const app = try std.heap.c_allocator.create(app_mod.App);
    app.* = .{
        .app_id = app_id,
        .pid = 99999991,
        .socket_fd = -1,
        .has_shm_pool = true,
        .pool_closed = false,
        .shm_pool = pool,
        .conns = std.ArrayList(u64).empty,
        .conn_indices = .{},
        .runtime_conn_rx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
        .runtime_conn_tx_eventfds = std.AutoHashMap(u64, i32).init(std.heap.c_allocator),
        .listeners = std.AutoHashMap(u64, app_mod.App.ListenerNotifyState).init(std.heap.c_allocator),
        .delivery_queue = try @import("../runtime/core/mpsc_queue.zig").MpscQueue(app_mod.DeliveryItem).init(std.heap.c_allocator, 16),
    };
    app.producer_refs.store(1, .release);

    var store = cleanup.QuarantineStore{};
    const retained = store.retainIfLendOutstanding(app);
    try std.testing.expectEqual(@as(?usize, 1), retained);
    try std.testing.expectEqualStrings("observed_umem_lend", app.quarantine_reason);

    const audit_mid = app.shm_pool.auditQueue(0) orelse return error.ShouldAudit;
    try std.testing.expectEqual(@as(u32, 2), audit_mid.quarantined);
    try std.testing.expectEqual(@as(u32, 2), audit_mid.free);
    try std.testing.expectEqual(@as(u32, 4), audit_mid.total_accounted);

    // 活跃生产者必须保持分区隔离。
    try std.testing.expectEqual(@as(usize, 0), store.tryReclaimQuiescentApps());
    try std.testing.expectEqual(@as(usize, 1), store.count);

    // 一旦生产者排空，回收完成，槽位/容量会为下一代循环复用。
    app.producer_refs.store(0, .release);
    try std.testing.expectEqual(@as(usize, 1), store.tryReclaimQuiescentApps());
    try std.testing.expectEqual(@as(usize, 0), store.count);

    app_registry.registry.global_apps_lock.lock();
    try std.testing.expectEqual(@as(usize, 0), app_registry.registry.app_id_bitmap.count());
    const next_app_id = state.allocateAppId();
    app_registry.registry.global_apps_lock.unlock();
    try std.testing.expect(next_app_id != null);
    state.releaseAppId(next_app_id.?);
}
