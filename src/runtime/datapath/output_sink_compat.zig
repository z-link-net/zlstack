//! runtime 输出 sink 的兼容适配层。
const std = @import("std");
const config_mod = @import("../../config.zig");
const backend_trait = @import("../../backend/trait.zig");
const shm_forward = @import("../../ipc/uds/shm_forward.zig");
const output_sink = @import("output_sink.zig");

pub const DefaultContext = struct {
    backend: *const anyopaque,
    cfg: *const config_mod.Config,
};

pub const CompletionSink = struct {
    pub fn default(ctx: ?*DefaultContext) output_sink.CompletionSink {
        return .{ .ctx = if (ctx) |c| @ptrCast(c) else null, .flushShardFn = defaultFlushShard };
    }
};

fn defaultFlushShard(raw_ctx: ?*anyopaque, shard_idx: u16) void {
    const ctx_ptr = raw_ctx orelse return;
    const ctx: *const DefaultContext = @ptrCast(@alignCast(ctx_ptr));
    _ = shm_forward.forwardShmTraffic(shard_idx, ctx.cfg);
}

/// §12.78: 默认 CompletionSink 直调快路径——每轮经 flushShardFn 间接调用
/// defaultFlushShard 再转 forwardShmTraffic，间接调用返回 skid 占
/// driveQueueLocalShard 显著自采样；默认函数指针相等时直接内联转发，
/// 自定义 sink（测试/观测注入）仍走原间接路径。
pub inline fn flushShardFast(sink: output_sink.CompletionSink, shard_idx: u16) void {
    if (sink.flushShardFn == defaultFlushShard) {
        const ctx_ptr = sink.ctx orelse return;
        const ctx: *const DefaultContext = @ptrCast(@alignCast(ctx_ptr));
        _ = shm_forward.forwardShmTraffic(shard_idx, ctx.cfg);
        return;
    }
    sink.flushShard(shard_idx);
}

pub const TxOutputSink = struct {
    pub fn default(ctx: ?*DefaultContext) output_sink.TxOutputSink {
        return .{ .ctx = ctx, .sendFn = defaultSend, .kickFn = defaultKick };
    }
};

fn defaultSend(ctx: ?*anyopaque, _: u32, packets: []const *output_sink.PacketBuf) usize {
    const default_ctx: *DefaultContext = @ptrCast(@alignCast(ctx.?));
    const backend: *const backend_trait.BackendOps = @ptrCast(@alignCast(default_ctx.backend));
    if (backend.sendBatchPkt) |send_pkt| {
        var raw: [config_mod.GLOBAL_BATCH_SIZE]*anyopaque = undefined;
        for (packets, 0..) |packet, index| raw[index] = packet;
        return send_pkt(raw[0..packets.len]) catch |err| {
            std.log.err("output sink sendBatchPkt failed: {}", .{err});
            return 0;
        };
    }

    var slices: [config_mod.GLOBAL_BATCH_SIZE][]const u8 = undefined;
    for (packets, 0..) |packet, index| {
        slices[index] = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
    }
    return backend.sendBatch(slices[0..packets.len]) catch |err| {
        std.log.err("output sink sendBatch failed: {}", .{err});
        return 0;
    };
}

fn defaultKick(ctx: ?*anyopaque, _: u32) void {
    const default_ctx: *DefaultContext = @ptrCast(@alignCast(ctx.?));
    const backend: *const backend_trait.BackendOps = @ptrCast(@alignCast(default_ctx.backend));
    if (backend.flushTxKick) |flush_kick| flush_kick();
}
