//! app_runtime_lanes 内联测试外迁（批次 1）
const std = @import("std");
const app_handle = @import("../runtime/app/app_handle.zig");
const queue_runtime_mod = @import("../runtime/app/app_io_lane.zig");
const runtime_context_mod = @import("../runtime/core/runtime_context.zig");
const tx_envelope = @import("../io/tx_envelope.zig");
const rx_envelope = @import("../io/rx_envelope.zig");
const owner_mailbox = @import("../io/owner_mailbox.zig");
const app_runtime_lanes = @import("../runtime/app/app_runtime_lanes.zig");

const AppRuntimeBackendBindings = app_runtime_lanes.AppRuntimeBackendBindings;
const LaneError = app_runtime_lanes.LaneError;

fn testRxEnvelope(id: u32) rx_envelope.RxEnvelope {
    return .{
        .descriptor = .{
            .queue_id = id,
            .buffer_id = id,
            .offset = 0,
            .length = 64,
            .flow_hash = id,
            .timestamp_ns = id,
        },
        .packet = null,
        .source_queue_id = id,
        .target_runtime_id = 0x8005,
        .target_generation = 1,
    };
}
test "app_runtime_lanes: App runtime lane binding preserves backend adapter boundary" {
    var source: queue_runtime_mod.AppIoLane = undefined;
    try source.initInPlace(41, 410);
    var owner_context = try runtime_context_mod.RuntimeContext.init(std.testing.allocator, 41);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        41,
        410,
        2,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);

    var lanes = AppRuntimeBackendBindings.init(std.testing.allocator, try app_handle.AppRuntimeHandle.init(0x8001, 1));
    defer lanes.deinit();
    try lanes.bind(&source, &owner_context);
    try std.testing.expectEqual(@as(usize, 1), lanes.count());
    try std.testing.expect(lanes.isBound(&source));
    try std.testing.expectError(error.DuplicateLane, lanes.bind(&source, &owner_context));
    source.bumpGenerationForTest();
    try std.testing.expectError(error.RuntimeMismatch, lanes.sourceForBackendQueue(41));
}

test "app_runtime_lanes: App runtime lane binding rejects an unbound or closed owner" {
    var source: queue_runtime_mod.AppIoLane = undefined;
    try source.initInPlace(42, 420);
    var owner_context = try runtime_context_mod.RuntimeContext.init(std.testing.allocator, 42);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        42,
        420,
        2,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);
    var lanes = AppRuntimeBackendBindings.init(std.testing.allocator, try app_handle.AppRuntimeHandle.init(0x8002, 1));
    defer lanes.deinit();
    try std.testing.expectError(error.LaneNotBound, lanes.unbind(&source));
    try source.close(420);
    try std.testing.expectError(error.OwnerUnavailable, lanes.bind(&source, &owner_context));
}

test "app_runtime_lanes: App runtime RX SPSC reserves before commit" {
    var source: queue_runtime_mod.AppIoLane = undefined;
    try source.initInPlace(43, 430);
    var owner_context = try runtime_context_mod.RuntimeContext.init(std.testing.allocator, 43);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        43,
        430,
        2,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);

    var enabled = AppRuntimeBackendBindings.initWithRxSpscForShards(
        std.testing.allocator,
        try app_handle.AppRuntimeHandle.init(0x8004, 1),
        1,
        1,
    );
    defer enabled.deinit();
    try enabled.bind(&source, &owner_context);
    const first = (try enabled.reserveRx(&source)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 1), enabled.rxSpscReadyDepth());
    try std.testing.expectError(error.LaneBusy, enabled.unbind(&source));
    try std.testing.expect((try enabled.reserveRx(&source)) == null);
    try std.testing.expectEqual(@as(u64, 1), enabled.rxSpscAccounting().reserved);
    try std.testing.expectEqual(@as(u64, 1), enabled.rxSpscAccounting().pending);
    try enabled.commitRx(first, &.{
        .descriptor = .{
            .queue_id = 43,
            .buffer_id = 1,
            .offset = 0,
            .length = 64,
            .flow_hash = 0,
            .timestamp_ns = 0,
        },
        .packet = null,
        .source_queue_id = 43,
        .target_runtime_id = 0x8004,
        .target_generation = 1,
    });
    var cursor: usize = 0;
    const popped = enabled.popRxSpsc(&cursor) orelse return error.TestUnexpectedResult;
    try std.testing.expect(popped.source == &source);
    try std.testing.expectEqual(@as(u32, 1), popped.envelope.descriptor.buffer_id);
    try std.testing.expect(enabled.popRxSpsc(&cursor) == null);
    try std.testing.expectEqual(@as(usize, 0), enabled.rxSpscReadyDepth());
    var lane_diag: [2]AppRuntimeBackendBindings.SpscLaneDiagnostic = undefined;
    const schedule = enabled.copyRxSpscDiagnostics(lane_diag[0..]);
    try std.testing.expectEqual(@as(usize, 1), schedule.lane_count);
    try std.testing.expectEqual(@as(usize, 0), schedule.ready_lane_count);
    try std.testing.expectEqual(@as(usize, 0), schedule.total_depth);
    try std.testing.expectEqual(@as(u64, 1), schedule.total_pops);
    try std.testing.expectEqual(@as(u64, 2), schedule.schedule_rounds);
    try std.testing.expectEqual(@as(u64, 1), schedule.scheduled_picks);
    try std.testing.expectEqual(@as(u64, 0), schedule.rotated_picks);
    try std.testing.expectEqual(@as(u32, 43), lane_diag[0].queue_id);
    try std.testing.expectEqual(@as(u64, 1), lane_diag[0].pops);
    try std.testing.expectEqual(@as(usize, 1), lane_diag[0].max_depth);
    const settled = enabled.rxSpscAccounting();
    try std.testing.expectEqual(@as(u64, 0), settled.reserved);
    try std.testing.expectEqual(@as(u64, 0), settled.committed);
    try std.testing.expectEqual(@as(u64, 0), settled.canceled);
    try std.testing.expectEqual(@as(u64, 0), settled.pending);

    var source_b: queue_runtime_mod.AppIoLane = undefined;
    try source_b.initInPlace(44, 440);
    var owner_context_b = try runtime_context_mod.RuntimeContext.init(std.testing.allocator, 44);
    defer owner_context_b.deinit();
    var tx_lane_b = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        44,
        440,
        2,
    );
    defer tx_lane_b.deinit(std.testing.allocator);
    owner_context_b.bindIngressLane(&source_b.ingress);
    owner_context_b.bindTxLane(&tx_lane_b);
    try enabled.bind(&source_b, &owner_context_b);
    const source_a_ticket = (try enabled.reserveRx(&source)) orelse return error.TestUnexpectedResult;
    try std.testing.expect((try enabled.reserveRx(&source)) == null);
    const source_b_ticket = (try enabled.reserveRx(&source_b)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 2), enabled.rxSpscAccounting().reserved);
    try enabled.cancelRx(source_a_ticket);
    try enabled.cancelRx(source_b_ticket);
    var isolation_cursor: usize = 0;
    _ = enabled.popRxSpsc(&isolation_cursor);
    _ = enabled.popRxSpsc(&isolation_cursor);
    try std.testing.expectEqual(@as(u64, 0), enabled.rxSpscAccounting().pending);

    // 保持两个来源持续就绪。轮转服务必须在
    // 对活动绑定集的一次扫描内消费每个来源。
    var fairness_cursor: usize = 0;
    for (0..8) |iteration| {
        const ticket_a = (try enabled.reserveRx(&source)) orelse return error.TestUnexpectedResult;
        const ticket_b = (try enabled.reserveRx(&source_b)) orelse return error.TestUnexpectedResult;
        try enabled.commitRx(ticket_a, &.{
            .descriptor = .{
                .queue_id = 43,
                .buffer_id = @intCast(100 + iteration),
                .offset = 0,
                .length = 64,
                .flow_hash = 0,
                .timestamp_ns = 0,
            },
            .packet = null,
            .source_queue_id = 43,
            .target_runtime_id = 0x8004,
            .target_generation = 1,
        });
        try enabled.commitRx(ticket_b, &.{
            .descriptor = .{
                .queue_id = 44,
                .buffer_id = @intCast(200 + iteration),
                .offset = 0,
                .length = 64,
                .flow_hash = 0,
                .timestamp_ns = 0,
            },
            .packet = null,
            .source_queue_id = 44,
            .target_runtime_id = 0x8004,
            .target_generation = 1,
        });
        const first_fair = enabled.popRxSpsc(&fairness_cursor) orelse return error.TestUnexpectedResult;
        const second_fair = enabled.popRxSpsc(&fairness_cursor) orelse return error.TestUnexpectedResult;
        try std.testing.expect(first_fair.source != second_fair.source);
    }
    const fairness = enabled.copyRxSpscDiagnostics(lane_diag[0..]);
    try std.testing.expectEqual(@as(u64, 0), fairness.ready_wait_violations);
    try std.testing.expect(fairness.max_ready_wait_rounds <= fairness.lane_count);
    try std.testing.expectEqual(@as(u64, 17), fairness.scheduled_picks);
    try std.testing.expectEqual(@as(u64, 9), lane_diag[0].pops);
    try std.testing.expectEqual(@as(u64, 8), lane_diag[1].pops);

    try enabled.unbind(&source_b);
    try enabled.unbind(&source);
    try std.testing.expectEqual(@as(usize, 0), enabled.count());
}

test "app_runtime_lanes: App runtime RX SPSC isolates consumers by AppShard" {
    var source: queue_runtime_mod.AppIoLane = undefined;
    try source.initInPlace(45, 450);
    var owner_context = try runtime_context_mod.RuntimeContext.init(std.testing.allocator, 45);
    defer owner_context.deinit();
    var tx_lane = try @import("../io/owner_mailbox.zig").OwnerMailbox(tx_envelope.TxEnvelope).init(
        std.testing.allocator,
        45,
        450,
        4,
    );
    defer tx_lane.deinit(std.testing.allocator);
    owner_context.bindIngressLane(&source.ingress);
    owner_context.bindTxLane(&tx_lane);

    var lanes = AppRuntimeBackendBindings.initWithRxSpscForShards(
        std.testing.allocator,
        try app_handle.AppRuntimeHandle.init(0x8005, 1),
        2,
        2,
    );
    defer lanes.deinit();
    try lanes.bind(&source, &owner_context);

    const shard_zero = (try lanes.reserveRxForShard(0, &source)) orelse return error.TestUnexpectedResult;
    const shard_one = (try lanes.reserveRxForShard(1, &source)) orelse return error.TestUnexpectedResult;
    try lanes.commitRx(shard_zero, &testRxEnvelope(90));
    try lanes.commitRx(shard_one, &testRxEnvelope(91));
    try std.testing.expectEqual(@as(usize, 1), lanes.rxSpscReadyDepthForShard(0));
    try std.testing.expectEqual(@as(usize, 1), lanes.rxSpscReadyDepthForShard(1));
    try std.testing.expectEqual(@as(usize, 2), lanes.rxSpscReadyDepth());
    try std.testing.expect(lanes.hasReadyRxForShard(0));
    try std.testing.expect(lanes.hasReadyRxForShard(1));
    try std.testing.expectEqual(@as(usize, 1), lanes.rxSpscBacklogForShard(0));
    try std.testing.expectEqual(@as(usize, 1), lanes.rxSpscBacklogForShard(1));

    var cursor_zero: usize = 0;
    var cursor_one: usize = 0;
    const popped_zero = lanes.popRxSpscForShard(0, &cursor_zero) orelse return error.TestUnexpectedResult;
    const popped_one = lanes.popRxSpscForShard(1, &cursor_one) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u32, 90), popped_zero.envelope.descriptor.queue_id);
    try std.testing.expectEqual(@as(u32, 91), popped_one.envelope.descriptor.queue_id);
    try std.testing.expectEqual(@as(usize, 0), lanes.rxSpscReadyDepthForShard(0));
    try std.testing.expectEqual(@as(usize, 0), lanes.rxSpscReadyDepthForShard(1));
    try std.testing.expect(!lanes.hasReadyRxForShard(0));
    try std.testing.expect(!lanes.hasReadyRxForShard(1));
    try std.testing.expectEqual(@as(u64, 0), lanes.rxSpscAccounting().pending);
}
