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
