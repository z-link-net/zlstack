//! 单元测试模块
//! 覆盖后端 trait、所有权、缓冲池、Worker 映射、Session 表、
//! AF_XDP 后端仿真模式、端口注册管理、BPF 状态迭代等核心功能。

const std = @import("std");
const types = @import("../common/types.zig");
const ownership = @import("../memory/ownership.zig");
const pool_mod = @import("../memory/buffer_pool.zig");
const worker = @import("../runtime/worker/worker.zig");
const runtime = @import("../runtime/core/init.zig");
const stats = @import("../observability/stats.zig");
const af_xdp_backend = @import("../backend/af_xdp.zig");
const session = @import("../core/session.zig");
const zig_api = @import("../abi/zig_api.zig");
const util = @import("../common/util.zig");
const shared_flow_cache_mod = @import("../shared/flow_cache.zig");
const shared_session_table_mod = @import("../shared/session_table.zig");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const config_mod = @import("../config.zig");
const af_xdp_probe = @import("support/af_xdp_probe.zig");
const app_runtime_probe = @import("support/app_runtime_probe.zig");
const app_handle = @import("../runtime/app/app_handle.zig");
extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;

// 验证 SocketState 枚举值稳定性
test "unit: socket state enum is stable" {
    try std.testing.expect(types.SocketState.init != types.SocketState.connected);
}

// 验证所有权状态转移（user -> engine -> released）
test "unit: ownership transitions" {
    var st = ownership.OwnerState{};
    try std.testing.expect(st.owner == .user);
    st.borrow(.engine);
    try std.testing.expect(st.owner == .engine);
    st.release();
    try std.testing.expect(st.owner == .released);
}

// 验证缓冲池的分配和释放功能
test "unit: buffer pool alloc free" {
    var pool = pool_mod.BufferPool.init(std.testing.allocator, 512);
    var b = try pool.alloc();
    try std.testing.expectEqual(@as(usize, 512), b.data.len);
    b.owner.borrow(.worker);
    pool.free(&b);
    try std.testing.expect(b.owner.owner == .released);
}

// 验证 Worker 映射的确定性（相同 hash 分配到相同 Worker）
test "unit: worker mapping stable" {
    var workers = [_]worker.WorkerShard{ .{ .id = 0 }, .{ .id = 1 }, .{ .id = 2 } };
    const a = worker.chooseWorker(42, workers[0..]);
    const b = worker.chooseWorker(42, workers[0..]);
    try std.testing.expectEqual(a, b);
}

test "unit: worker mapping honors affinity core_local hint" {
    var workers = [_]worker.WorkerShard{ .{ .id = 0 }, .{ .id = 1 }, .{ .id = 2 } };
    _ = setenv("ZLSTACK_WORKER_HINT", "2", 1);
    defer _ = unsetenv("ZLSTACK_WORKER_HINT");
    const w = worker.chooseWorkerWithAffinity(123, workers[0..], .core_local);
    try std.testing.expectEqual(@as(u16, 2), w);
}

test "unit: runtime backend selection stays explicit" {
    runtime.shutdown();
    _ = setenv("ZLSTACK_BACKEND", "tap", 1);
    defer {
        _ = unsetenv("ZLSTACK_BACKEND");
        runtime.shutdown();
    }

    const rt = runtime.getOrInit();
    try std.testing.expect(rt.requested_backend == .tap);
    try std.testing.expect(rt.active_backend == .tap);
}

test "unit: session table stores conn pending replay bits" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const conn_id = try table.createConn(77, 0);
    table.notePendingReplay(conn_id, .connected);
    table.notePendingReplay(conn_id, .recv_ready);
    table.notePendingReplay(conn_id, .send_ready);

    try std.testing.expect(table.getConn(conn_id).?.hasPendingReplay());

    const pending = table.takePendingReplay(conn_id) orelse return error.Unexpected;
    try std.testing.expect(pending.connected);
    try std.testing.expect(pending.recv_ready);
    try std.testing.expect(pending.send_ready);
    try std.testing.expect(!table.getConn(conn_id).?.hasPendingReplay());

    const drained = table.takePendingReplay(conn_id) orelse return error.Unexpected;
    try std.testing.expect(!drained.connected);
    try std.testing.expect(!drained.recv_ready);
    try std.testing.expect(!drained.send_ready);
}

test "unit: session table publishes queued accepts through pending backlog" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const listener_id = try table.createListener(8080, 0);
    const conn_id = try table.createAcceptedConn(123, 0, listener_id, 8080);
    try table.queueAccept(listener_id, conn_id);

    try std.testing.expectEqual(@as(usize, 0), table.completionDepth());
    try std.testing.expectEqual(@as(usize, 1), try table.publishPending(1));
    try std.testing.expectEqual(@as(usize, 1), table.completionDepth());

    const ev = table.popCompletion() orelse return error.Unexpected;
    try std.testing.expect(ev.typ == .accept_ready);
    try std.testing.expectEqual(listener_id, ev.listener_id.?);
    try std.testing.expect(ev.conn_id == null);

    try std.testing.expectEqual(conn_id, table.accept(listener_id).?);
    try std.testing.expect(table.accept(listener_id) == null);
}

test "unit: session accept preserves a pending listener edge after consuming one connection" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const listener_id = try table.createListener(18081, 0);
    _ = table.activateListener(listener_id);
    try table.queueAccept(listener_id, 11);
    try table.queueAccept(listener_id, 12);
    try std.testing.expectEqual(@as(usize, 1), table.dirty_listeners.items.len);
    _ = try table.publishPending(8);
    try std.testing.expect(!table.listeners[listener_id].is_dirty);

    try std.testing.expectEqual(@as(u64, 11), table.accept(listener_id).?);
    try std.testing.expect(table.listeners[listener_id].accept_notify_pending);
    try std.testing.expect(table.listeners[listener_id].is_dirty);
    try std.testing.expectEqual(@as(usize, 1), table.dirty_listeners.items.len);
    try std.testing.expectEqual(@as(usize, 1), try table.publishPending(8));
    try std.testing.expectEqual(@as(u64, 12), table.accept(listener_id).?);
    try std.testing.expect(table.accept(listener_id) == null);
}

// AppRuntime 协议状态测试：监听器和连接通过
// AppRuntime 句柄和 SessionTable 查找，绝不通过物理 shard。
test "unit: AppRuntime establishes listener and conn" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(200);
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    const app = registered.context.stack_runtime;
    const listener_id = try app.listen(8080);
    const listener_binding = app_handle.global().resolve(listener_id) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, listener_binding.runtime);
    try std.testing.expect(app.sessionTable().containsListener(listener_binding.local_id));

    const local_id = try app.sessionTable().createConn(321, @intCast(registered.handle.slot));
    const engine = app.protocolEngine() orelse return error.TestUnexpectedResult;
    const zconn = try engine.createAcceptedTcp(321);
    try app.sessionTable().bindZlinkConn(local_id, zconn);
    const conn_id = try app_handle.global().bind(registered.handle, .conn, 0, local_id);
    const conn_binding = app_handle.global().resolve(conn_id) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, conn_binding.runtime);
    try std.testing.expect(app.sessionTable().containsConn(conn_binding.local_id));
}

test "unit: session table stores zlink handle mappings" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const listener_id = try table.createListener(8080, 0);
    try table.bindZlinkListener(listener_id, .{ .slot = 11, .generation = 1 });
    try std.testing.expectEqual(listener_id, table.lookupListenerByZlink(.{ .slot = 11, .generation = 9 }).?);
    table.unbindZlinkListener(listener_id);
    try std.testing.expect(table.lookupListenerByZlink(.{ .slot = 11, .generation = 9 }) == null);

    const conn_id = try table.createConn(77, 0);
    try table.bindZlinkConn(conn_id, .{ .slot = 21, .generation = 1 });
    try std.testing.expect(table.lookupConnByZlink(.{ .slot = 21, .generation = 3 }) == null);
    table.unbindZlinkConn(conn_id);
    try std.testing.expect(table.lookupConnByZlink(.{ .slot = 21, .generation = 3 }) == null);
}

test "unit: session table stores high zlink udp handle mappings" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const conn_id = try table.createConn(8443, 0);
    try table.bindZlinkConn(conn_id, .{ .slot = 65537, .generation = 1 });
    try std.testing.expect(table.lookupConnByZlink(.{ .slot = 65537, .generation = 9 }) == null);
    table.unbindZlinkConn(conn_id);
    try std.testing.expect(table.lookupConnByZlink(.{ .slot = 65537, .generation = 9 }) == null);
}

// 物理 AppRuntimeIo 兼容契约：这检查全局
// QueueLocal 运行时骨架，而不是 AppRuntime 协议所有权。
test "unit: physical AppRuntimeIo runtime initializes zlink engine skeleton" {
    runtime.shutdown();
    defer runtime.shutdown();

    const rt = runtime.getOrInit();
    try std.testing.expect(rt.primaryShard().engine != null);
}

// 物理 AppRuntimeIo 兼容契约：共享查找存储仍
// 附加于物理 shard，且有意不作为 AppRuntime 测试。
test "unit: physical AppRuntimeIo runtime injects shared caches and lookup hooks" {
    runtime.shutdown();
    defer runtime.shutdown();

    const rt = runtime.getOrInit();
    const shard = rt.primaryShard();
    const engine = shard.engine orelse return error.Unexpected;

    try std.testing.expect(rt.shared_net_cache != null);
    try std.testing.expect(rt.shared_flow_cache != null);
    try std.testing.expect(rt.shared_session_table != null);

    try std.testing.expect(shard.shared_net_cache != null);
    try std.testing.expect(shard.shared_flow_cache != null);
    try std.testing.expect(shard.shared_session_table != null);

    try std.testing.expect(engine.shared_net_view != null);
    try std.testing.expect(engine.shared_flow_lookup_fn != null);
    try std.testing.expect(engine.shared_flow_lookup_ctx != null);
    try std.testing.expect(engine.shared_session_lookup_fn != null);
    try std.testing.expect(engine.shared_session_lookup_ctx != null);
}

// 物理 AppRuntimeIo 兼容契约：查找上下文指针身份
// 在此有意绑定到 shard 存储。
test "unit: physical AppRuntimeIo runtime keeps shared lookup contexts on shard storage" {
    runtime.shutdown();
    defer runtime.shutdown();

    const rt = runtime.getOrInit();
    const shard = rt.primaryShard();
    const engine = shard.engine orelse return error.Unexpected;

    try std.testing.expect(shard.flow_lookup_ctx != null);
    try std.testing.expect(shard.session_lookup_ctx != null);

    try std.testing.expectEqual(
        @intFromPtr(engine.shared_flow_lookup_ctx.?),
        @intFromPtr(&shard.flow_lookup_ctx.?),
    );
    try std.testing.expectEqual(
        @intFromPtr(engine.shared_session_lookup_ctx.?),
        @intFromPtr(&shard.session_lookup_ctx.?),
    );
}

// 物理 AppRuntimeIo 兼容契约：此回调解析
// 全局共享流缓存并报告其物理 shard 索引。
test "unit: physical AppRuntimeIo shared flow lookup callback resolves TCP entry" {
    runtime.shutdown();
    defer runtime.shutdown();

    const rt = runtime.getOrInit();
    const shard = rt.primaryShard();
    const engine = shard.engine orelse return error.Unexpected;
    const lookup_fn = engine.shared_flow_lookup_fn orelse return error.Unexpected;
    const lookup_ctx = engine.shared_flow_lookup_ctx orelse return error.Unexpected;
    const cache = rt.shared_flow_cache orelse return error.Unexpected;

    const conn = zlink.ConnHandle{ .slot = 77, .generation = 5 };
    cache.insertTcp(0x0A000001, 0x0A000002, 12345, 8080, conn, 2);

    const res = lookup_fn(lookup_ctx, 0x0A000001, 0x0A000002, 12345, 8080) orelse return error.Unexpected;
    try std.testing.expectEqual(conn.slot, res.conn.slot);
    try std.testing.expectEqual(conn.generation, res.conn.generation);
    try std.testing.expectEqual(@as(usize, 2), res.shard_idx);
}

test "unit: runtime test config loads many_to_many knobs from env" {
    _ = setenv("ZLSTACK_WORKER_MODE", "many_to_many", 1);
    _ = setenv("ZLSTACK_RX_WORKERS_PER_QUEUE", "2", 1);
    _ = setenv("ZLSTACK_PROCESSING_WORKERS", "3", 1);
    defer {
        _ = unsetenv("ZLSTACK_WORKER_MODE");
        _ = unsetenv("ZLSTACK_RX_WORKERS_PER_QUEUE");
        _ = unsetenv("ZLSTACK_PROCESSING_WORKERS");
    }

    const cfg = config_mod.load(std.testing.allocator);
    try std.testing.expect(cfg.worker_mode == .many_to_many);
    try std.testing.expectEqual(@as(u16, 2), cfg.rx_workers_per_queue);
    try std.testing.expectEqual(@as(u16, 3), cfg.processing_workers);
}

test "unit: shared session table finds conn and listener across shards" {
    var shard_a = try session.SessionTable.init(std.testing.allocator);
    defer shard_a.deinit();
    var shard_b = try session.SessionTable.init(std.testing.allocator);
    defer shard_b.deinit();

    const conn_id = try shard_a.createConn(0x1234, 0);
    try shard_a.bindZlinkConn(conn_id, .{ .slot = 42, .generation = 1 });

    const listener_id = try shard_b.createListener(8080, 1);
    try std.testing.expect(shard_b.activateListener(listener_id));
    try shard_b.bindZlinkListener(listener_id, .{ .slot = 9, .generation = 1 });

    var shard_tables = [_]*session.SessionTable{ &shard_a, &shard_b };
    const shared = try shared_session_table_mod.SharedSessionTable.init(std.testing.allocator, shard_tables[0..]);
    defer shared.deinit();

    try std.testing.expectEqual(@as(usize, 1), shared.totalActiveConns());
    try std.testing.expectEqual(@as(usize, 1), shared.totalActiveListeners());
    try std.testing.expect(shared.findConnAcrossShards(conn_id) == &shard_a);
    try std.testing.expect(shared.findListenerAcrossShards(listener_id) == &shard_b);
    try std.testing.expect(shared.findListenerByPortAcrossShards(8080) == &shard_b);

    // 验证基于复合键 (shard_idx, slot) 的跨 shard 查找
    try std.testing.expectEqual(@as(?u64, conn_id), shared.lookupConnByShardAndSlot(0, 42));
    try std.testing.expectEqual(@as(?u64, null), shared.lookupConnByShardAndSlot(1, 42));
    try std.testing.expectEqual(@as(?u64, null), shared.lookupConnByShardAndSlot(0, 999));
}

fn deinitAndDestroyTestWorker(source: *worker.AppRuntimeWorker) void {
    std.debug.assert(source.deinit());
    std.testing.allocator.destroy(source);
}

test "unit: queue local shard can push and pop from queue runtime ingress" {
    const source = try std.testing.allocator.create(worker.AppRuntimeWorker);
    _ = source.init(std.testing.allocator, 0, 0, &config_mod.global) catch |err| {
        std.testing.allocator.destroy(source);
        return err;
    };
    defer deinitAndDestroyTestWorker(source);

    const queue_runtime = source.queue_runtime orelse return error.Unexpected;
    const ingress = &queue_runtime.ingress;

    const item = @import("../dispatch/descriptor_dispatch.zig").PacketDescriptor{
        .queue_id = 0,
        .buffer_id = 42,
        .offset = 0,
        .length = 100,
        .flow_hash = 0x1234,
        .timestamp_ns = 123,
    };

    _ = ingress.push(item);
    try std.testing.expectEqual(@as(usize, 1), ingress.depth());

    const popped = ingress.pop() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 42), popped.buffer_id);
    try std.testing.expectEqual(@as(usize, 0), ingress.depth());
}

// 物理 AppRuntimeIo 契约：多对多拓扑保留队列身份；
// 这有意处于 AppRuntime 所有权验证之外。
test "unit: physical AppRuntimeIo many_to_many path retains queue-local runtime identity" {
    runtime.shutdown();
    _ = setenv("ZLSTACK_BACKEND", "tap", 1);
    _ = setenv("ZLSTACK_WORKERS", "2", 1);
    _ = setenv("ZLSTACK_WORKER_MODE", "many_to_many", 1);
    defer {
        _ = unsetenv("ZLSTACK_BACKEND");
        _ = unsetenv("ZLSTACK_WORKERS");
        _ = unsetenv("ZLSTACK_WORKER_MODE");
        runtime.shutdown();
    }

    const rt = runtime.getOrInit();
    try std.testing.expectEqual(@as(usize, 0), rt.rx_workers.len);
    try std.testing.expectEqual(@as(usize, 0), rt.processing_workers.len);
    try std.testing.expectEqual(rt.shards.len, rt.runtime_pool.contexts.len);
    try std.testing.expectEqual(rt.shards.len, rt.runtime_registry.count);
    for (rt.shards, 0..) |*shard, i| {
        try std.testing.expectEqual(@as(u16, @intCast(i)), shard.runtime_context.runtime_id);
        try std.testing.expectEqual(@as(u16, @intCast(i)), rt.runtime_registry.entries[i].entry.runtime_id);
    }
    const frame = [_]u8{
        0x02, 0x00, 0x00, 0x00, 0x00, 0x02,
        0x02, 0x00, 0x00, 0x00, 0x00, 0x01,
        0x08, 0x00, 0x45, 0x00, 0x00, 0x28,
        0x00, 0x01, 0x00, 0x00, 0x40, 0x06,
        0x00, 0x00, 0x0A, 0x00, 0x00, 0x01,
        0x0A, 0x00, 0x00, 0x02, 0x30, 0x39,
        0x1F, 0x90, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x50, 0x02,
        0x20, 0x00, 0x00, 0x00, 0x00, 0x00,
    };
    try rt.injectTestRx(frame[0..]);

    _ = try rt.driveCompletions(0);
    const dbg = rt.debugRuntime();

    try std.testing.expectEqual(rt.shards.len, dbg.shard_count);
    try std.testing.expect(dbg.shard_count >= 2);
    try std.testing.expect(rt.shards[0].engine != null);
    try std.testing.expect(rt.shards[1].engine != null);
}

test "unit: one-to-one RX owner backlog consumes one budget without blocking poll" {
    const PollProbe = struct {
        var calls: usize = 0;
        var nonzero_calls: usize = 0;

        fn poll(timeout_ms: i32) anyerror!usize {
            calls += 1;
            if (timeout_ms != 0) nonzero_calls += 1;
            return 0;
        }
    };
    runtime.shutdown();
    _ = setenv("ZLSTACK_BACKEND", "tap", 1);
    _ = setenv("ZLSTACK_WORKERS", "1", 1);
    _ = setenv("ZLSTACK_WORKER_MODE", "one_to_one", 1);
    defer {
        _ = unsetenv("ZLSTACK_BACKEND");
        _ = unsetenv("ZLSTACK_WORKERS");
        _ = unsetenv("ZLSTACK_WORKER_MODE");
        runtime.shutdown();
    }
    const rt = runtime.getOrInit();
    try std.testing.expectEqual(config_mod.WorkerMode.one_to_one, rt.worker_mode);
    const shard = &rt.shards[0];
    const lane = shard.queue_runtime orelse return error.TestUnexpectedResult;
    rt.config.rx_owner_command_budget = 1;
    shard.cfg_hot.rx_owner_command_budget = 1;
    shard.cfg_hot.completion_poll_interval = 1;
    const original_poll = rt.backend.poll;
    defer rt.backend.poll = original_poll;
    rt.backend.poll = PollProbe.poll;
    PollProbe.calls = 0;
    PollProbe.nonzero_calls = 0;

    for (1..4) |id| try lane.enqueueRxOwnerCommand(.{ .commit = .{ .ticket = .{
        .source_queue_id = shard.queue_id,
        .buffer_id = @intCast(id),
        .generation = 1,
        .lease_id = id,
        .completion_incarnation = 1,
        .target_runtime_id = 1,
        .target_generation = 1,
    } } });
    _ = try shard.driveCompletions(&rt.backend, 25);
    try std.testing.expectEqual(@as(usize, 2), lane.rxOwnerCommandDepth());
    try std.testing.expect(shard.runtime_context.hasRxOwnerCommandWork());
    for ([_]usize{ 1, 0 }) |depth| {
        _ = try rt.driveCompletions(25);
        try std.testing.expectEqual(depth, lane.rxOwnerCommandDepth());
        try std.testing.expect(shard.runtime_context.hasRxOwnerCommandWork());
    }
    _ = try rt.driveCompletions(25);
    try std.testing.expect(!shard.runtime_context.hasRxOwnerCommandWork());
    try std.testing.expect(PollProbe.calls >= 4);
    try std.testing.expectEqual(@as(usize, 0), PollProbe.nonzero_calls);
    _ = try rt.driveCompletions(25);
    try std.testing.expect(PollProbe.nonzero_calls > 0);
}

test "unit: af_xdp backend sim mode marks degraded simulated datapath" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;
    defer {
        config_mod.global.enable_af_xdp = false;
        config_mod.global.af_xdp_sim = false;
    }

    _ = af_xdp_backend.init() catch |err| {
        try std.testing.expect(err == error.BackendUnavailable);
        return;
    };
    defer af_xdp_backend.deinit();

    try std.testing.expect(std.mem.eql(u8, "sim_ready", af_xdp_backend.debugStageName()));

    var out_bufs: [16]*anyopaque = undefined;
    const recv_n = try af_xdp_backend.recvBatchPkt(out_bufs[0..]);
    try std.testing.expect(recv_n == 0);
}

test "unit: af_xdp sendBatchPkt updates global tx statistics" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;
    _ = setenv("ZLSTACK_ENABLE_AF_XDP", "1", 1);
    _ = setenv("ZLSTACK_AF_XDP_SIM", "1", 1);
    defer {
        _ = unsetenv("ZLSTACK_ENABLE_AF_XDP");
        _ = unsetenv("ZLSTACK_AF_XDP_SIM");
        config_mod.global.enable_af_xdp = false;
        config_mod.global.af_xdp_sim = false;
        af_xdp_backend.deinit();
    }

    stats.reset();
    try af_xdp_backend.init();

    const pb = &af_xdp_backend.getCurrentCtx().?.packet_bufs.?[0];
    const payload = "tx-stat";
    @memcpy(pb.buf_addr[pb.data_off..][0..payload.len], payload);
    pb.data_len = payload.len;

    var packets = [_]*anyopaque{@ptrCast(pb)};
    try std.testing.expectEqual(@as(usize, 1), try af_xdp_backend.sendBatchPkt(packets[0..]));

    const snapshot = af_xdp_backend.stats();
    try std.testing.expectEqual(@as(u64, 1), snapshot.tx_pkts);
    try std.testing.expectEqual(@as(u64, payload.len), snapshot.tx_bytes);
}

test "unit: af_xdp backend performance micro-bench" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    if (!util.envEnabled("ZLSTACK_AF_XDP_SIM")) return;

    config_mod.global.enable_af_xdp = true;
    config_mod.global.af_xdp_sim = true;
    defer {
        config_mod.global.enable_af_xdp = false;
        config_mod.global.af_xdp_sim = false;
    }

    try af_xdp_backend.init();
    defer af_xdp_backend.deinit();

    const iterations: usize = 100_000;
    const batch_size: usize = 32;
    var packets: [batch_size]*anyopaque = undefined;

    var ts_start: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &ts_start);
    const start = @as(i128, ts_start.sec) * std.time.ns_per_s + ts_start.nsec;

    var i: usize = 0;
    while (i < iterations) : (i += 1) {
        const n = af_xdp_backend.recvBatchPkt(packets[0..batch_size]) catch 0;
        if (n > 0) {
            _ = try af_xdp_backend.sendBatchPkt(packets[0..n]);
        } else {
            for (0..batch_size) |j| {
                const pb = &af_xdp_backend.getCurrentCtx().?.packet_bufs.?[j];
                _ = af_xdp_backend.getLoopback().write(pb.head());
                if (pb.free_cb) |cb| cb(pb);
            }
        }
    }

    var ts_end: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &ts_end);
    const end = @as(i128, ts_end.sec) * std.time.ns_per_s + ts_end.nsec;
    const duration_ns = end - start;
    const total_pkts = iterations * batch_size;
    const rps = @as(f64, @floatFromInt(total_pkts)) / (@as(f64, @floatFromInt(duration_ns)) / 1e9);

    std.debug.print("\nPerformance Micro-bench: {d:.2} M RPS (simulated)\n", .{rps / 1e6});
}

test "unit: port registry merges listen and explicit refs" {
    const registry = @import("../backend/af_xdp/port_registry.zig");

    var fake = registry.TestMapOps.init(std.testing.allocator);
    defer fake.deinit();

    var pr = registry.PortRegistry.init(std.testing.allocator, fake.ops());
    defer pr.deinit();

    try pr.beginOwner(.{ .pid = 101, .generation = 1 });
    try pr.acquire(8080, .listen);
    try pr.acquire(8080, .explicit);

    try std.testing.expectEqual(@as(u32, 1), try fake.redirectEntry(8080));
    try std.testing.expectEqual(@as(u32, 1), pr.debugRef(8080).?.listen_refs);
    try std.testing.expectEqual(@as(u32, 1), pr.debugRef(8080).?.explicit_refs);

    try pr.release(8080, .listen);
    try std.testing.expect(fake.hasRedirect(8080));

    try pr.release(8080, .explicit);
    try std.testing.expect(!fake.hasRedirect(8080));
}

test "unit: port registry keeps TCP and UDP protocol masks independently" {
    const registry = @import("../backend/af_xdp/port_registry.zig");

    var fake = registry.TestMapOps.init(std.testing.allocator);
    defer fake.deinit();
    var pr = registry.PortRegistry.init(std.testing.allocator, fake.ops());
    defer pr.deinit();

    try pr.beginOwner(.{ .pid = 202, .generation = 3 });
    try pr.acquireProtocol(5353, .listen, .tcp);
    try pr.acquireProtocol(5353, .listen, .udp);
    try std.testing.expectEqual(@as(u32, 3), try fake.redirectEntry(5353));
    try pr.ensureRedirectRegistered(5353);
    try std.testing.expectEqual(@as(u32, 3), try fake.redirectEntry(5353));

    try pr.releaseProtocol(5353, .listen, .tcp);
    try std.testing.expectEqual(@as(u32, 2), try fake.redirectEntry(5353));
    try pr.releaseProtocol(5353, .listen, .udp);
    try std.testing.expect(!fake.hasRedirect(5353));
}

test "unit: port registry cleanup removes stale owner ports" {
    const registry = @import("../backend/af_xdp/port_registry.zig");

    var fake = registry.TestMapOps.init(std.testing.allocator);
    defer fake.deinit();

    try fake.seedOwnerState(7001, .{ .pid = 444, .generation = 7, .listen_refs = 1, .explicit_refs = 0 });
    try fake.seedRedirect(7001, 1);

    var pr = registry.PortRegistry.init(std.testing.allocator, fake.ops());
    defer pr.deinit();

    try pr.beginOwner(.{ .pid = 555, .generation = 8 });
    try pr.cleanupStaleOwners();

    try std.testing.expect(!fake.hasRedirect(7001));
    try std.testing.expect(!fake.hasOwnerState(7001));
}

test "unit: port registry releaseAll removes all redirects and owner states" {
    const registry = @import("../backend/af_xdp/port_registry.zig");

    var fake = registry.TestMapOps.init(std.testing.allocator);
    defer fake.deinit();

    var pr = registry.PortRegistry.init(std.testing.allocator, fake.ops());
    defer pr.deinit();

    try pr.beginOwner(.{ .pid = 808, .generation = 2 });
    try pr.acquire(8080, .listen);
    try pr.acquire(18080, .explicit);

    try pr.releaseAll();

    try std.testing.expect(!fake.hasRedirect(8080));
    try std.testing.expect(!fake.hasRedirect(18080));
    try std.testing.expect(!fake.hasOwnerState(8080));
    try std.testing.expect(!fake.hasOwnerState(18080));
}

test "unit: port registry explicit refs keep redirect until explicit release" {
    const registry = @import("../backend/af_xdp/port_registry.zig");

    var fake = registry.TestMapOps.init(std.testing.allocator);
    defer fake.deinit();

    var pr = registry.PortRegistry.init(std.testing.allocator, fake.ops());
    defer pr.deinit();

    try pr.beginOwner(.{ .pid = 909, .generation = 3 });
    try pr.acquire(9000, .listen);
    try pr.acquire(9000, .explicit);
    try pr.release(9000, .listen);

    try std.testing.expect(fake.hasRedirect(9000));
    try std.testing.expectEqual(@as(u32, 1), pr.debugRef(9000).?.explicit_refs);

    try pr.release(9000, .explicit);
    try std.testing.expect(!fake.hasRedirect(9000));
}

test "unit: bpf owner-state iterator walks seeded entries in order" {
    const bpf = @import("../backend/af_xdp/bpf.zig");

    const FakeIter = struct {
        keys: [2]u32 = .{ 7001, 7002 },
        values: [2]bpf.PortOwnerState = .{
            .{ .pid = 11, .generation = 1, .listen_refs = 1, .explicit_refs = 0, .protocol_mask = 1 },
            .{ .pid = 12, .generation = 2, .listen_refs = 0, .explicit_refs = 1, .protocol_mask = 1 },
        },

        fn getNextKey(ctx: *anyopaque, current_key: ?u32, next_key: *u32) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (current_key == null) {
                next_key.* = self.keys[0];
                return true;
            }
            if (current_key.? == self.keys[0]) {
                next_key.* = self.keys[1];
                return true;
            }
            return false;
        }

        fn lookup(ctx: *anyopaque, key: u32, out_state: *bpf.PortOwnerState) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (key == self.keys[0]) {
                out_state.* = self.values[0];
                return;
            }
            if (key == self.keys[1]) {
                out_state.* = self.values[1];
                return;
            }
            return error.UnknownPort;
        }
    };

    var fake = FakeIter{};
    var token: usize = 0;
    var port: u16 = 0;
    var state: bpf.PortOwnerState = undefined;

    try std.testing.expect(try bpf.iteratePortOwnerStateWithOps(.{
        .ctx = &fake,
        .get_next_key = FakeIter.getNextKey,
        .lookup = FakeIter.lookup,
    }, &token, &port, &state));
    try std.testing.expectEqual(@as(u16, 7001), port);
    try std.testing.expectEqual(@as(i32, 11), state.pid);

    try std.testing.expect(try bpf.iteratePortOwnerStateWithOps(.{
        .ctx = &fake,
        .get_next_key = FakeIter.getNextKey,
        .lookup = FakeIter.lookup,
    }, &token, &port, &state));
    try std.testing.expectEqual(@as(u16, 7002), port);
    try std.testing.expectEqual(@as(u32, 1), state.explicit_refs);

    try std.testing.expect(!(try bpf.iteratePortOwnerStateWithOps(.{
        .ctx = &fake,
        .get_next_key = FakeIter.getNextKey,
        .lookup = FakeIter.lookup,
    }, &token, &port, &state)));
}

test "unit: shm_ring_test" {
    _ = @import("shm_ring_test.zig");
}

test "unit: backend_select_hardware_matrix" {
    _ = @import("../backend/select.zig");
}

test "unit: SessionTable init releases every partial allocation" {
    var fail_index: usize = 0;
    while (fail_index < 16) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        const allocator = failing.allocator();
        const table = session.SessionTable.init(allocator) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
            continue;
        };
        var owned = table;
        owned.deinit();
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    }
}

// 收集 mgmt_server.zig 的内联 test 块（FD 水位 getdents64 解析回归）。
test {
    _ = @import("../observability/mgmt_server.zig");
}

// 收集独立的 UDP 路由 ticket 原语及其故障测试。
test {
    _ = @import("../runtime/datapath/udp_route_ticket_registry.zig");
}
