//! 工作分片与队列绑定、选择、负载与无进展判定调度。
const std = @import("std");
const builtin = @import("builtin");
const types = @import("../../common/types.zig");
const config = @import("../../config.zig");
const stats_mod = @import("../../observability/stats.zig");
const zlink = @import("zlink");

pub const handoff_execution_mode = "count_only";

pub const MAX_QUEUES: usize = 64;

pub const WorkerShard = struct {
    id: types.WorkerId,
    queue_id: u32 = 0,
    load: usize = 0,
    handoff_in: usize = 0,
    handoff_out: usize = 0,
};

pub fn shouldMaterializeAcceptedConn(ev_typ: zlink.EventType, has_conn: bool) bool {
    return switch (ev_typ) {
        .connected => has_conn,
        else => false,
    };
}

pub const FlowLookupCtx = struct {
    cache: *const @import("../../shared/flow_cache.zig").SharedFlowCache,
};

pub const SessionLookupCtx = struct {
    engines: []*zlink.Engine,
    shard_idx: u16,
};

pub fn sharedFlowLookupCallback(ctx: *anyopaque, src_ip: u32, dst_ip: u32, src_port: u16, dst_port: u16) ?zlink.SharedFlowResult {
    const flow_ctx = @as(*const FlowLookupCtx, @ptrCast(@alignCast(ctx)));
    if (flow_ctx.cache.lookupTcp(src_ip, dst_ip, src_port, dst_port)) |res| return res;
    return flow_ctx.cache.lookupUdp(dst_ip, dst_port, src_ip, src_port);
}

pub fn sharedSessionLookupCallback(ctx: *anyopaque, dst_ip: u32, dst_port: u16, src_ip: u32, src_port: u16, proto: u8, flow_hash: u32) ?zlink.SharedFlowResult {
    _ = proto;
    const session_ctx = @as(*const SessionLookupCtx, @ptrCast(@alignCast(ctx)));
    for (session_ctx.engines) |engine| {
        if (engine.findSessionByTuple(dst_ip, dst_port, src_ip, src_port, flow_hash)) |res| {
            return res;
        }
    }
    return null;
}

pub const NoProgressSnapshot = struct {
    poll_calls: u64 = 0,
    backend_rx_calls: u64 = 0,
    zlink_ingest_calls: u64 = 0,
    app_send_calls: u64 = 0,

    fn fromStage(stage: stats_mod.StageStatsSnapshot) NoProgressSnapshot {
        return .{
            .poll_calls = stage.poll_calls,
            .backend_rx_calls = stage.backend_rx_calls,
            .zlink_ingest_calls = stage.zlink_ingest_calls,
            .app_send_calls = stage.app_send_calls,
        };
    }
};

pub fn hasNoProgress(prev: NoProgressSnapshot, curr: NoProgressSnapshot, has_conns: bool) bool {
    if (!has_conns) return false;
    return prev.poll_calls == curr.poll_calls and
        prev.backend_rx_calls == curr.backend_rx_calls and
        prev.zlink_ingest_calls == curr.zlink_ingest_calls and
        prev.app_send_calls == curr.app_send_calls;
}

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
pub const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

pub fn parseIpv4(text: []const u8, fallback: u32) u32 {
    var parts_it = std.mem.splitScalar(u8, text, '.');
    var parts: [4]u8 = undefined;
    var count: usize = 0;
    while (parts_it.next()) |part| {
        if (count >= parts.len) return fallback;
        parts[count] = std.fmt.parseUnsigned(u8, part, 10) catch return fallback;
        count += 1;
    }
    if (count != parts.len) return fallback;
    return (@as(u32, parts[0]) << 24) |
        (@as(u32, parts[1]) << 16) |
        (@as(u32, parts[2]) << 8) |
        @as(u32, parts[3]);
}

/// 将文本 IPv6 地址解析为 16 字节数组。
/// 若文本不是有效 IPv6 地址则返回 `null`。
/// 支持使用 `::` 零压缩的标准冒号分隔记法。
pub fn parseIpv6(text: []const u8) ?[16]u8 {
    var result: [16]u8 = [_]u8{0} ** 16;

    // 通过拆分为左右两半来处理 "::" 零压缩。
    const double_colon = std.mem.indexOf(u8, text, "::");
    if (double_colon) |idx| {
        const left = text[0..idx];
        const right = text[idx + 2 ..];

        var left_groups: usize = 0;
        if (left.len > 0) {
            var left_it = std.mem.splitScalar(u8, left, ':');
            while (left_it.next()) |part| {
                if (part.len == 0) return null;
                if (left_groups >= 8) return null;
                const group = std.fmt.parseUnsigned(u16, part, 16) catch return null;
                result[left_groups * 2] = @intCast(group >> 8);
                result[left_groups * 2 + 1] = @intCast(group & 0xFF);
                left_groups += 1;
            }
        }

        var right_groups: usize = 0;
        var right_buf: [8]u16 = undefined;
        if (right.len > 0) {
            var right_it = std.mem.splitScalar(u8, right, ':');
            while (right_it.next()) |part| {
                if (part.len == 0) return null;
                if (right_groups >= 8) return null;
                right_buf[right_groups] = std.fmt.parseUnsigned(u16, part, 16) catch return null;
                right_groups += 1;
            }
        }

        if (left_groups + right_groups > 7) return null; // "::" must compress at least one group
        // 从末尾开始填充右侧分组
        var i: usize = 0;
        while (i < right_groups) : (i += 1) {
            const pos = 8 - right_groups + i;
            result[pos * 2] = @intCast(right_buf[i] >> 8);
            result[pos * 2 + 1] = @intCast(right_buf[i] & 0xFF);
        }
        return result;
    }

    // 无 "::" —— 必须恰好为 8 个分组
    var groups: usize = 0;
    var it = std.mem.splitScalar(u8, text, ':');
    while (it.next()) |part| {
        if (part.len == 0) return null;
        if (groups >= 8) return null;
        const group = std.fmt.parseUnsigned(u16, part, 16) catch return null;
        result[groups * 2] = @intCast(group >> 8);
        result[groups * 2 + 1] = @intCast(group & 0xFF);
        groups += 1;
    }
    if (groups != 8) return null;
    return result;
}

pub fn parseMac(text: []const u8, fallback: [6]u8) [6]u8 {
    var parts_it = std.mem.splitScalar(u8, text, ':');
    var parts: [6]u8 = undefined;
    var count: usize = 0;
    while (parts_it.next()) |part| {
        if (count >= parts.len) return fallback;
        parts[count] = std.fmt.parseUnsigned(u8, part, 16) catch return fallback;
        count += 1;
    }
    if (count != parts.len) return fallback;
    return parts;
}

pub fn bindWorkerToQueue(workers: []WorkerShard) void {
    for (workers, 0..) |*w, i| {
        w.queue_id = @intCast(i);
    }
}

pub fn workerForQueue(queue_id: u32, workers: []WorkerShard) ?types.WorkerId {
    if (queue_id >= workers.len) return null;
    return workers[@intCast(queue_id)].id;
}

pub fn queueForWorker(worker_id: types.WorkerId, workers: []WorkerShard) ?u32 {
    if (worker_id >= workers.len) return null;
    return workers[@intCast(worker_id)].queue_id;
}

pub fn chooseWorker(flow: types.FlowId, workers: []WorkerShard) types.WorkerId {
    if (workers.len == 0) return 0;
    const idx = @as(usize, @intCast(flow % workers.len));
    return workers[idx].id;
}

pub fn chooseWorkerByQueue(queue_id: u32, workers: []WorkerShard) types.WorkerId {
    if (workers.len == 0) return 0;
    const idx = @min(queue_id, @as(u32, @intCast(workers.len - 1)));
    return workers[@intCast(idx)].id;
}

fn envValue(name: [:0]const u8) ?[]const u8 {
    const p = std.c.getenv(name) orelse return null;
    return std.mem.span(p);
}

pub fn currentWorkerHint(workers: []WorkerShard) ?types.WorkerId {
    const raw = envValue("ZLSTACK_WORKER_HINT") orelse return null;
    const v = std.fmt.parseUnsigned(u16, raw, 10) catch return null;
    if (workers.len == 0 or v >= workers.len) return null;
    return v;
}

pub fn chooseWorkerWithAffinity(flow: types.FlowId, workers: []WorkerShard, affinity: config.AffinityMode) types.WorkerId {
    if (workers.len == 0) return 0;
    return switch (affinity) {
        .none => workers[0].id,
        .flow_hash => chooseWorker(flow, workers),
        .core_local => currentWorkerHint(workers) orelse chooseWorker(flow, workers),
    };
}

pub fn incLoad(workers: []WorkerShard, id: types.WorkerId) void {
    if (id >= workers.len) return;
    workers[id].load += 1;
}

pub fn decLoad(workers: []WorkerShard, id: types.WorkerId) void {
    if (id >= workers.len) return;
    if (workers[id].load > 0) workers[id].load -= 1;
}

pub fn handoff(workers: []WorkerShard, from: types.WorkerId, to: types.WorkerId) void {
    if (from < workers.len) workers[from].handoff_out += 1;
    if (to < workers.len) workers[to].handoff_in += 1;
}

test "worker_sched: shouldMaterializeAcceptedConn only on connected with conn" {
    try std.testing.expect(!shouldMaterializeAcceptedConn(.accept_ready, false));
    try std.testing.expect(!shouldMaterializeAcceptedConn(.accept_ready, true));
    try std.testing.expect(shouldMaterializeAcceptedConn(.connected, true));
    try std.testing.expect(!shouldMaterializeAcceptedConn(.connected, false));
}

test "worker_sched: hasNoProgress returns true when key counters are unchanged with active conns" {
    const prev: NoProgressSnapshot = .{
        .poll_calls = 10,
        .backend_rx_calls = 20,
        .zlink_ingest_calls = 30,
        .app_send_calls = 40,
    };
    const curr: NoProgressSnapshot = .{
        .poll_calls = 10,
        .backend_rx_calls = 20,
        .zlink_ingest_calls = 30,
        .app_send_calls = 40,
    };
    try std.testing.expect(hasNoProgress(prev, curr, true));
}

test "worker_sched: hasNoProgress returns false when no active connections or counters changed" {
    const prev: NoProgressSnapshot = .{
        .poll_calls = 10,
        .backend_rx_calls = 20,
        .zlink_ingest_calls = 30,
        .app_send_calls = 40,
    };
    const curr_changed: NoProgressSnapshot = .{
        .poll_calls = 11,
        .backend_rx_calls = 20,
        .zlink_ingest_calls = 30,
        .app_send_calls = 40,
    };
    try std.testing.expect(!hasNoProgress(prev, curr_changed, true));
    try std.testing.expect(!hasNoProgress(prev, prev, false));
}
