//! app_runtime_worker 内联测试外迁（批次 1）
const std = @import("std");
const config_mod = @import("../config.zig");
const zlink = @import("zlink");
const zabi = @import("zlstack_abi");
const sched = @import("../runtime/worker/worker_sched.zig");
const runtime_context_mod = @import("../runtime/core/runtime_context.zig");
const rx_batch_mod = @import("../runtime/datapath/rx_batch.zig");
const execution_paths = @import("../observability/execution_path_counters.zig");
const app_runtime_worker = @import("../runtime/app/app_runtime_worker.zig");

const AppRuntimeWorker = app_runtime_worker.AppRuntimeWorker;
const consumeRxBudget = app_runtime_worker.consumeRxBudget;
const boundedRxBatchLimit = app_runtime_worker.boundedRxBatchLimit;

const parseIpv4 = sched.parseIpv4;
const parseMac = sched.parseMac;
const hasNoProgress = sched.hasNoProgress;

fn deinitAndDestroyTestWorker(shard: *AppRuntimeWorker) void {
    std.debug.assert(shard.deinit());
    std.testing.allocator.destroy(shard);
}
test "app_runtime_worker: worker init failure releases every initialized allocation" {
    // 覆盖 initWithContext 中的每个分配边界。RuntimeContext 单独
    // 初始化，因此此回归隔离 QueueOwner 回滚，而不涉及
    // SessionTable 构造函数自身的分配策略。
    var fail_index: usize = 0;
    while (fail_index < 16) : (fail_index += 1) {
        var context = try runtime_context_mod.RuntimeContext.init(std.testing.allocator, 0);
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        const allocator = failing.allocator();
        const shard = allocator.create(AppRuntimeWorker) catch |err| {
            context.deinit();
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
            continue;
        };

        shard.initWithContext(allocator, 0, 0, &context, &config_mod.global) catch |err| {
            allocator.destroy(shard);
            context.deinit();
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
            continue;
        };

        try std.testing.expect(shard.deinit());
        allocator.destroy(shard);
        context.deinit();
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    }
}

test "app_runtime_worker: ingest RX budget is bounded at every batch boundary" {
    try std.testing.expectEqual(@as(usize, 0), try consumeRxBudget(64, 64));
    try std.testing.expectEqual(@as(usize, 64), try consumeRxBudget(64, 0));
    try std.testing.expectEqual(@as(usize, 32), try consumeRxBudget(64, 32));
    try std.testing.expectError(error.BackendUnavailable, consumeRxBudget(64, 65));

    try std.testing.expectEqual(@as(usize, 64), boundedRxBatchLimit(256, 512, 1024, 64));
    try std.testing.expectEqual(@as(usize, 128), boundedRxBatchLimit(256, 512, 1024, 128));
    try std.testing.expectEqual(@as(usize, 0), boundedRxBatchLimit(256, 512, 1024, 0));
    // 独立阶段预算无法使 RX 批次超过当前
    // 阶段的剩余预算，即使配置的批次更大。
    try std.testing.expectEqual(@as(usize, 256), boundedRxBatchLimit(256, 512, 1024, 512));
}

test "app_runtime_worker: AppRuntime ingress parser rejects wrapped packet bounds" {
    var storage = [_]u8{0} ** 256;
    var packet = zlink.buffer.PacketBuf.init(storage[0..].ptr);
    packet.buf_len = @intCast(storage.len);
    packet.data_off = 202;
    packet.data_len = 158;

    try std.testing.expect(AppRuntimeWorker.packetData(&packet) == null);
    try std.testing.expect(AppRuntimeWorker.extractDestPort(&packet) == null);
    try std.testing.expect(AppRuntimeWorker.extractIngressFlowKey(&packet) == null);
    try std.testing.expect(!AppRuntimeWorker.isInitialTcpSyn(&packet));
}

test "app_runtime_worker: listener flow normalization maps detached recv_ready onto latest accepted conn" {
    const shard = try std.testing.allocator.create(AppRuntimeWorker);
    _ = shard.init(std.testing.allocator, 0, 0, &config_mod.global) catch |err| {
        std.testing.allocator.destroy(shard);
        return err;
    };
    defer deinitAndDestroyTestWorker(shard);

    const listener_id = try shard.sessionTable().createListener(18080, 0);
    _ = shard.sessionTable().activateListener(listener_id);
    try shard.sessionTable().bindZlinkListener(listener_id, .{ .slot = 7, .generation = 1 });

    const connected_comp = try shard.processSingleEvent(.{
        .typ = .connected,
        .conn = .{ .slot = 11, .generation = 2 },
        .listener = .{ .slot = 7, .generation = 1 },
        .l3_proto = .ipv4,
        .l4_proto = .tcp,
    });
    try std.testing.expect(connected_comp != null);
    try std.testing.expectEqual(zabi.EventType.connected, connected_comp.?.typ);
    try std.testing.expectEqual(listener_id, connected_comp.?.listener_id.?);
    const accepted_conn_id = connected_comp.?.conn_id.?;

    const recv_comp = try shard.processSingleEvent(.{
        .typ = .recv_ready,
        .conn = null,
        .listener = null,
        .l3_proto = .ipv4,
        .l4_proto = .tcp,
        .readable_bytes = 82,
    });
    try std.testing.expect(recv_comp != null);
    try std.testing.expectEqual(zabi.EventType.recv_ready, recv_comp.?.typ);
    try std.testing.expectEqual(accepted_conn_id, recv_comp.?.conn_id.?);
    try std.testing.expectEqual(listener_id, recv_comp.?.listener_id.?);
}

test "app_runtime_worker: worker preserves reset and err completion types" {
    const shard = try std.testing.allocator.create(AppRuntimeWorker);
    _ = shard.init(std.testing.allocator, 0, 0, &config_mod.global) catch |err| {
        std.testing.allocator.destroy(shard);
        return err;
    };
    defer deinitAndDestroyTestWorker(shard);

    const conn_id = try shard.sessionTable().createConn(1, 0);
    try shard.sessionTable().bindZlinkConn(conn_id, .{ .slot = 17, .generation = 1 });

    const reset = try shard.processSingleEvent(.{
        .typ = .reset,
        .conn = .{ .slot = 17, .generation = 1 },
    }) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(zabi.EventType.reset, reset.typ);

    const err_conn_id = try shard.sessionTable().createConn(2, 0);
    try shard.sessionTable().bindZlinkConn(err_conn_id, .{ .slot = 18, .generation = 1 });
    const err = try shard.processSingleEvent(.{
        .typ = .err,
        .conn = .{ .slot = 18, .generation = 1 },
    }) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(zabi.EventType.err, err.typ);
}

test "app_runtime_worker: P2 RX markers enforce typed ownership" {
    execution_paths.reset();
    defer execution_paths.reset();

    var typed: rx_batch_mod.Item = .{ .packet = undefined, .descriptor = undefined };
    AppRuntimeWorker.claimProtocolOwner(&typed, .typed_rx, .app_runtime);
    try std.testing.expectEqual(rx_batch_mod.IngressPath.typed_rx, typed.ingress_path);
    try std.testing.expectEqual(rx_batch_mod.ProtocolOwner.app_runtime, typed.protocol_owner);
    AppRuntimeWorker.recordIngressPath(&typed, false);
    AppRuntimeWorker.recordIngressPath(&typed, false);

    var mismatch: rx_batch_mod.Item = .{ .packet = undefined, .descriptor = undefined };
    AppRuntimeWorker.claimProtocolOwner(&mismatch, .typed_rx, .app_runtime);
    AppRuntimeWorker.claimProtocolOwner(&mismatch, .typed_rx, .queue_owner);

    var unaccounted: rx_batch_mod.Item = .{ .packet = undefined, .descriptor = undefined, .admitted = true };
    AppRuntimeWorker.accountTerminal(&unaccounted);

    const counters = execution_paths.snapshot();
    try std.testing.expectEqual(@as(u64, 1), counters.typed);
    try std.testing.expectEqual(@as(u64, 1), counters.duplicate_ingest);
    try std.testing.expectEqual(@as(u64, 1), counters.protocol_owner_mismatch);
    try std.testing.expectEqual(@as(u64, 1), counters.unaccounted_release);
}

test "app_runtime_worker: AppShard is the sole protocol owner (P5/P7 converged)" {
    execution_paths.reset();
    defer execution_paths.reset();
    execution_paths.recordAppShardProtocolDrive();
    const counters = execution_paths.snapshot();
    try std.testing.expectEqual(@as(u64, 1), counters.app_shard_protocol_drives);
    try std.testing.expectEqual(@as(u64, 0), counters.queue_owner_protocol_drives);
    try std.testing.expectEqual(@as(u64, 0), counters.protocol_owner_mismatch);
}

fn reclaimTestNoop(buf: *zlink.buffer.Buffer) void {
    _ = buf;
}

test "app_runtime_worker: deferPendingFree parks overflow when the owner queue is full (no self-deadlock)" {
    // P1-3 结构性死锁回归：QueueOwner 排空其
    // 单消费者 pending_frees 时，曾从内联释放回调
    // 重新进入同一队列，并在队列满时永久自旋，冻结
    // 数据路径。deferPendingFree 必须改为把缓冲停放于
    // 属主本地溢出环，并让下一次带预算的排空将其折回。
    const shard = try std.testing.allocator.create(AppRuntimeWorker);
    _ = shard.init(std.testing.allocator, 0, 0, &config_mod.global) catch |err| {
        std.testing.allocator.destroy(shard);
        return err;
    };
    defer deinitAndDestroyTestWorker(shard);

    // 用空占位符将单消费者空闲队列填满
    //（排空会把 null 条目视为空操作）。
    var filled: usize = 0;
    while (shard.pending_frees.push(null)) : (filled += 1) {}
    try std.testing.expect(filled > 0);
    try std.testing.expectEqual(shard.pending_frees.capacity(), shard.pending_frees.len());

    // 满队列上的真实延迟缓冲不得阻塞调用者。它
    // 在落入属主本地溢出环后返回。
    var storage = [_]u8{0} ** 256;
    var packet = zlink.buffer.PacketBuf.init(storage[0..].ptr);
    packet.free_cb = reclaimTestNoop;
    shard.deferPendingFree(&packet);
    try std.testing.expectEqual(@as(usize, 1), shard.pending_frees_overflow.len());

    // 折叠：一次带预算的排空清空 pending_frees 并合并
    // 溢出条目，证明重试循环逐轮取得进展。
    shard.processPendingFreePackets();
    try std.testing.expectEqual(@as(usize, 0), shard.pending_frees.len());
    try std.testing.expectEqual(@as(usize, 0), shard.pending_frees_overflow.len());
}
