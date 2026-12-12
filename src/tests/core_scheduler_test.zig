//! 调度器单元测试模块
//! 验证 scheduler.assign 在不同亲和性策略下
//! 的 Worker 分配一致性、分布性和边界情况。

const std = @import("std");
const scheduler = @import("../core/scheduler.zig");
const worker = @import("../runtime/worker/worker.zig");
const config = @import("../config.zig");

// 验证 flow_hash 方式下相同 flow 分配到相同 Worker
test "core_scheduler: scheduler assigns flow to consistent worker" {
    var workers_arr = [_]worker.WorkerShard{
        .{ .id = 0 },
        .{ .id = 1 },
        .{ .id = 2 },
        .{ .id = 3 },
    };

    const w1 = scheduler.assign(42, workers_arr[0..], .flow_hash);
    const w2 = scheduler.assign(42, workers_arr[0..], .flow_hash);
    const w3 = scheduler.assign(42, workers_arr[0..], .flow_hash);

    try std.testing.expectEqual(w1, w2);
    try std.testing.expectEqual(w2, w3);
}

test "core_scheduler: scheduler distributes flows across workers" {
    var workers_arr = [_]worker.WorkerShard{
        .{ .id = 0 },
        .{ .id = 1 },
        .{ .id = 2 },
        .{ .id = 3 },
    };

    var assigned = [_]bool{false} ** 4;

    for (0..100) |i| {
        const w = scheduler.assign(i, workers_arr[0..], .flow_hash);
        assigned[w] = true;
    }

    var count: usize = 0;
    for (assigned) |a| {
        if (a) count += 1;
    }

    try std.testing.expect(count >= 2);
}

test "core_scheduler: scheduler affinity none always returns worker 0" {
    var workers_arr = [_]worker.WorkerShard{
        .{ .id = 0 },
        .{ .id = 1 },
        .{ .id = 2 },
    };

    const w1 = scheduler.assign(42, workers_arr[0..], .none);
    const w2 = scheduler.assign(99, workers_arr[0..], .none);
    const w3 = scheduler.assign(123, workers_arr[0..], .none);

    try std.testing.expectEqual(@as(u16, 0), w1);
    try std.testing.expectEqual(@as(u16, 0), w2);
    try std.testing.expectEqual(@as(u16, 0), w3);
}

test "core_scheduler: scheduler handles empty workers array" {
    const workers_arr = [_]worker.WorkerShard{};

    const w = scheduler.assign(42, workers_arr[0..], .flow_hash);
    try std.testing.expectEqual(@as(u16, 0), w);
}

test "core_scheduler: scheduler handles single worker" {
    var workers_arr = [_]worker.WorkerShard{
        .{ .id = 0 },
    };

    const w1 = scheduler.assign(42, workers_arr[0..], .flow_hash);
    const w2 = scheduler.assign(99, workers_arr[0..], .flow_hash);

    try std.testing.expectEqual(@as(u16, 0), w1);
    try std.testing.expectEqual(@as(u16, 0), w2);
}
