//! 从 app_runtime.zig 拆分（纯搬移，行为逐字节一致）：生命周期：create/createWithHandle/deinit/teardownIo。
const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");
const app_handle = @import("app_handle.zig");
const app_protocol = @import("app_protocol_runtime.zig");
const app_shard_mod = @import("app_shard.zig");
const queue_runtime = @import("app_io_lane.zig");
const runtime_lanes = @import("app_runtime_lanes.zig");
const runtime_context = @import("../core/runtime_context.zig");
const AppRuntime = @import("app_runtime.zig").AppRuntime;

pub fn create(allocator: std.mem.Allocator, app_id: u32, runtime_id: u16, cfg: config_mod.Config) !*AppRuntime {
    return createWithHandle(allocator, app_id, try app_handle.AppRuntimeHandle.init(runtime_id, 1), cfg);
}

pub fn createWithHandle(
    allocator: std.mem.Allocator,
    app_id: u32,
    handle: app_handle.AppRuntimeHandle,
    cfg: config_mod.Config,
) !*AppRuntime {
    const self = try allocator.create(AppRuntime);
    errdefer allocator.destroy(self);
    const shard_count = @max(@as(u16, 1), cfg.app_shard_count);
    const app_shards = try allocator.alloc(app_shard_mod.AppShardRuntime, shard_count);
    errdefer allocator.free(app_shards);
    const rx_spsc_cursors = try allocator.alloc(usize, shard_count);
    errdefer allocator.free(rx_spsc_cursors);
    @memset(rx_spsc_cursors, 0);
    var protocol: *app_protocol.AppProtocolRuntime = undefined;
    var shard_init_count: usize = 0;
    errdefer for (app_shards[0..shard_init_count]) |*s| s.deinit();
    for (app_shards, 0..) |*shard, i| {
        const shard_protocol = try app_protocol.AppProtocolRuntime.create(allocator, handle, @intCast(i), cfg);
        if (i == 0) protocol = shard_protocol;
        shard.* = .{
            .handle = .{ .app = handle, .shard_index = @intCast(i), .generation = 1 },
            .protocol = shard_protocol,
            .is_running = std.atomic.Value(bool).init(true),
            .shard_index = @intCast(i),
            .rx_consumer_token = runtime_context.RuntimeContext.RX_NO_CONSUMER,
        };
        shard_init_count += 1;
    }
    const io_lane = try allocator.create(queue_runtime.AppIoLane);
    errdefer allocator.destroy(io_lane);
    try io_lane.initWithRuntime(handle, std.math.maxInt(u32), 0);
    self.* = .{
        .app_id = app_id,
        .runtime_id = @intCast(handle.slot),
        .generation = handle.generation,
        .allocator = allocator,
        .cfg = cfg,
        .protocol = protocol,
        .app_shards = app_shards,
        .rx_spsc_cursors = rx_spsc_cursors,
        .io_lane = io_lane,
        .lanes = runtime_lanes.AppRuntimeBackendBindings.initWithRxSpscForShards(
            allocator,
            handle,
            cfg.rx_spsc,
            cfg.rx_spsc_capacity,
            shard_count,
        ),
        .shards = try app_shard_mod.Factory.init(
            allocator,
            handle,
            cfg.app_shard_count,
            .{
                .connections = cfg.max_tcp_conn,
                .rx = cfg.max_tcp_conn,
                .tx = cfg.max_tcp_conn,
            },
        ),
        .stable_packet_leases = std.AutoHashMap(usize, u64).init(allocator),
        .listener_shard_handles = std.AutoHashMap(u16, []u64).init(allocator),
        .udp_shard_handles = std.AutoHashMap(u16, []u64).init(allocator),
    };
    return self;
}

pub fn deinit(self: *AppRuntime) void {
    var wait_budget: usize = @max(@as(usize, self.cfg.shutdown_tx_drain_budget_ms), 1);
    while (self.tx_inflight.load(.acquire) != 0 and wait_budget > 0) : (wait_budget -= 1) {
        _ = std.os.linux.nanosleep(&.{ .sec = 0, .nsec = std.time.ns_per_ms }, null);
    }
    if (wait_budget == 0 and self.tx_inflight.load(.acquire) != 0) {
        std.log.err("AppRuntime.deinit timed out waiting for tx_inflight to drain (inflight={}), forcing teardown", .{self.tx_inflight.load(.acquire)});
        self.tx_inflight.store(0, .release);
    }
    // AppContext 在调用本方法前已 join App worker。先
    // 关闭 typed 生产者准入并等待在途 submit 完成，之后才把
    // mailbox 消费者交给 teardown。
    for (self.app_shards) |*shard| {
        shard.protocol.context.stopRxProducers();
    }
    if (self.lanes.rxSpscEnabled()) {
        const canceled = self.lanes.cancelPendingRxSpscReservations();
        if (canceled != 0) {
            std.log.warn("App Runtime canceled RX SPSC reservations during teardown app_id={} count={}", .{ self.app_id, canceled });
        }
        while (self.popReservedRxForShard(0, &self.rx_spsc_cursors[0])) |admitted| {
            if (!self.rollbackTypedRx(admitted.source, &admitted.envelope)) {
                std.log.warn("App Runtime RX SPSC teardown retained owner residual app_id={} queue={}", .{ self.app_id, admitted.envelope.source_queue_id });
            }
        }
        const spsc = self.lanes.rxSpscAccounting();
        if (spsc.pending != 0) {
            std.log.err("App Runtime RX SPSC teardown barrier incomplete app_id={} pending={} reserved={} committed={} canceled={}", .{ self.app_id, spsc.pending, spsc.reserved, spsc.committed, spsc.canceled });
        }
    }
    // 逐 shard 排空 RX mailbox
    for (self.app_shards) |*shard| {
        if (shard.shard_index == 0 and shard.rx_consumer_token == runtime_context.RuntimeContext.RX_NO_CONSUMER and self.rx_consumer_token != runtime_context.RuntimeContext.RX_NO_CONSUMER) {
            shard.rx_consumer_token = self.rx_consumer_token;
        }
        const consumer_id = shard.rxConsumerId();
        const consumer_token: ?u64 = if (shard.rx_consumer_token != runtime_context.RuntimeContext.RX_NO_CONSUMER)
            shard.rx_consumer_token
        else
            shard.protocol.context.claimRxConsumer(consumer_id) catch |err| blk: {
                std.log.err("App Runtime RX mailbox teardown owner mismatch app_id={} shard={} err={}", .{ self.app_id, shard.shard_index, err });
                break :blk null;
            };
        if (consumer_token) |token| {
            shard.rx_consumer_token = token;
            while (true) {
                const envelope = shard.protocol.context.popRxOwned(token) catch |err| {
                    std.log.err("App Runtime typed RX teardown pop failed app_id={} shard={} err={}", .{ self.app_id, shard.shard_index, err });
                    break;
                } orelse break;
                if (self.lanes.sourceForBackendQueueAny(envelope.source_queue_id)) |source| {
                    _ = self.rollbackTypedRx(source, &envelope);
                } else {
                    _ = self.retainRxResidual(&envelope);
                    std.log.warn("App Runtime typed RX teardown has no source app_id={} queue={} residuals={}", .{ self.app_id, envelope.source_queue_id, self.rx_residual_count });
                }
            }
            self.retryRxResiduals();
            if (self.rx_residual_count != 0 or self.rx_residual_overflow != 0) {
                std.log.warn("App Runtime typed RX teardown residual report app_id={} retained={} overflow={}", .{ self.app_id, self.rx_residual_count, self.rx_residual_overflow });
            }
            shard.protocol.context.releaseRxConsumer(token) catch |err| {
                std.log.warn("App Runtime RX mailbox owner release failed app_id={} shard={} err={}", .{ self.app_id, shard.shard_index, err });
            };
            shard.rx_consumer_token = runtime_context.RuntimeContext.RX_NO_CONSUMER;
        }
    }
    self.teardownIo(self.runtimeHandle()) catch |err| {
        std.log.warn("AppRuntime IO teardown failed app_id={} err={}", .{ self.app_id, err });
    };
    self.lanes.deinit();
    self.shards.deinit();
    if (self.stable_packet_leases.count() != 0) {
        std.log.warn("AppRuntime stable packet lease registry not empty during teardown app_id={} count={}", .{ self.app_id, self.stable_packet_leases.count() });
    }
    while (self.stable_packet_leases.count() != 0) {
        var iterator = self.stable_packet_leases.iterator();
        const entry = iterator.next() orelse break;
        const packet: *zlink.buffer.PacketBuf = @ptrFromInt(entry.key_ptr.*);
        _ = self.stable_packet_leases.remove(entry.key_ptr.*);
        self.protocol.freeOwnedPacket(packet);
    }
    self.stable_packet_leases.deinit();
    var listener_it = self.listener_shard_handles.valueIterator();
    while (listener_it.next()) |per_shard| {
        self.allocator.free(per_shard.*);
    }
    self.listener_shard_handles.deinit();
    var udp_it = self.udp_shard_handles.valueIterator();
    while (udp_it.next()) |per_shard| {
        self.allocator.free(per_shard.*);
    }
    self.udp_shard_handles.deinit();
    if (self.rx_spsc_cursors.len != 0) self.allocator.free(self.rx_spsc_cursors);
    self.io_lane.deinitDistributor(self.allocator);
    self.allocator.destroy(self.io_lane);
    // 在首次 AppProtocolRuntime.deinit 调用 unbindRuntime() 之前回收所有
    // shard，unbindRuntime() 会一次性吊销每个 shard 的不透明句柄。
    for (self.app_shards) |*shard| {
        _ = shard.protocol.reclaimAllConnsForTeardown();
    }
    // 反初始化所有 shard（包括由 self.protocol 别名的 shard 0）
    for (self.app_shards) |*shard| {
        shard.deinit();
    }
    self.allocator.free(self.app_shards);
    self.allocator.destroy(self);
}

/// 在 lane 被销毁前停止 AppRuntime 持有的准入
/// 并回收残留 lease。本方法有意做句柄校验且可幂等调用。
pub fn teardownIo(self: *AppRuntime, handle: app_handle.AppRuntimeHandle) !void {
    try self.assertHandle(handle);
    // AppRuntime 从不持有物理 lease 账本。物理 QueueOwner
    // 的 teardown 由绑定的后端 lane 及其 owner
    // worker 协调；未绑定的逻辑 lane 在此无需回收任何东西。
    if (self.io_lane.isBound()) return error.PhysicalLaneOwnedByQueueOwner;
}
