//! zig_api_events.zig — 事件轮询与收割模块（从 zig_api.zig 拆分）
const std = @import("std");
const runtime = @import("../runtime/core/init.zig");
const completion = @import("../core/completion.zig");
const pipeline = @import("../observability/pipeline_counters.zig");
const zig_api_socket = @import("zig_api_socket.zig");

pub const Event = completion.Completion;

const encodeConnHandle = zig_api_socket.encodeConnHandle;
const encodeListenerHandle = zig_api_socket.encodeListenerHandle;

pub fn reap() ?Event {
    const rt = runtime.get();
    for (rt.shards, 0..) |*shard, shard_idx| {
        if (shard.sessionTable().popCompletion()) |ev| {
            var encoded_ev = ev;
            if (ev.conn_id) |c_id| {
                encoded_ev.conn_id = encodeConnHandle(@intCast(shard_idx), c_id);
            }
            if (ev.listener_id) |l_id| {
                encoded_ev.listener_id = encodeListenerHandle(@intCast(shard_idx), l_id);
            }
            return encoded_ev;
        }
    }
    return null;
}

/// 从指定 worker 上轮询取出一个已完成事件
pub noinline fn reapOn(worker_id: u16) ?Event {
    const rt = runtime.getOrNull() orelse return null;
    if (worker_id >= rt.shards.len) return null;
    const shard = &rt.shards[worker_id];
    const ev = shard.sessionTable().popCompletion();
    if (ev) |item| {
        var encoded_ev = item;
        if (item.conn_id) |c_id| {
            encoded_ev.conn_id = encodeConnHandle(worker_id, c_id);
        }
        if (item.listener_id) |l_id| {
            encoded_ev.listener_id = encodeListenerHandle(worker_id, l_id);
        }
        if (item.typ == .recv_ready or item.typ == .connected or item.typ == .accept_ready) {
            std.log.debug("zig_api.reapOn: worker={} typ={any} conn_id={any} listener_id={any} remaining_depth={}", .{
                worker_id,
                item.typ,
                encoded_ev.conn_id,
                encoded_ev.listener_id,
                shard.sessionTable().completionDepth(),
            });
        }
        // 流水线计数器：app 消费事件
        switch (item.typ) {
            .accept_ready => pipeline.incAcceptConsume(),
            .connected => pipeline.incConnectedConsumed(),
            .recv_ready => pipeline.incRecvReadyConsumed(),
            .closed => pipeline.incClosedConsumed(),
            else => {},
        }
        return encoded_ev;
    }
    return null;
}

/// 从指定 worker 批量轮询取出已完成事件，填充到 out 数组中
/// 单次调用减少 Mutex 竞争，显著提升高 QPS 场景下的事件消费吞吐
pub noinline fn reapOnBatch(worker_id: u16, out: []Event) usize {
    const rt = runtime.get();
    if (worker_id >= rt.shards.len) return 0;
    const shard = &rt.shards[worker_id];
    const n = shard.sessionTable().popCompletionBatch(out);
    for (out[0..n]) |*ev| {
        // 流水线计数器：app 批量消费事件
        switch (ev.typ) {
            .accept_ready => pipeline.incAcceptConsume(),
            .connected => pipeline.incConnectedConsumed(),
            .recv_ready => pipeline.incRecvReadyConsumed(),
            .closed => pipeline.incClosedConsumed(),
            else => {},
        }
        if (ev.conn_id) |c_id| {
            ev.conn_id = encodeConnHandle(worker_id, c_id);
        }
        if (ev.listener_id) |l_id| {
            ev.listener_id = encodeListenerHandle(worker_id, l_id);
        }
    }
    return n;
}

/// 批量轮询取出已完成事件，填充到 out 数组中
pub fn reapBatch(out: []Event) usize {
    const rt = runtime.get();
    var count: usize = 0;
    for (rt.shards, 0..) |*shard, shard_idx| {
        const start = count;
        const n = shard.sessionTable().popCompletionBatch(out[count..]);
        count += n;
        for (out[start..count]) |*ev| {
            if (ev.conn_id) |c_id| {
                ev.conn_id = encodeConnHandle(@intCast(shard_idx), c_id);
            }
            if (ev.listener_id) |l_id| {
                ev.listener_id = encodeListenerHandle(@intCast(shard_idx), l_id);
            }
        }
        if (count == out.len) break;
    }
    return count;
}
