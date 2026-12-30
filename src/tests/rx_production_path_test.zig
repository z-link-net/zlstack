//! RX 生产路径集成测试模块
const std = @import("std");
const rx_batch = @import("../runtime/datapath/rx_batch.zig");
const descriptor = @import("../dispatch/descriptor_dispatch.zig");
const worker_mod = @import("../runtime/app/app_runtime_worker.zig");
const config_mod = @import("../config.zig");
const backend_trait = @import("../backend/trait.zig");
const app_context_mod = @import("../runtime/app/app_context.zig");
const app_runtime_mod = @import("../runtime/app/app_runtime.zig");
const app_handle = @import("../runtime/app/app_handle.zig");
const queue_runtime_mod = @import("../runtime/app/app_io_lane.zig");
const ingress_router = @import("../runtime/datapath/ingress_router.zig");
const runtime_context = @import("../runtime/core/runtime_context.zig");
const execution_paths = @import("../observability/execution_path_counters.zig");
const rx_owner_command = @import("../runtime/datapath/rx_owner_command.zig");
const zlink = @import("zlink");

fn expectTypedItemAt(position: usize) !void {
    var batch = try rx_batch.RxBatch.init(std.testing.allocator, 3);
    defer batch.deinit();

    for (0..3) |index| {
        const buffer_id: u32 = 0x1000 + @as(u32, @intCast(index)) * 0x1000;
        const packet: *zlink.buffer.PacketBuf = @ptrFromInt(@as(usize, buffer_id));
        try batch.append(.{
            .packet = packet,
            .descriptor = .{
                .queue_id = 3,
                .buffer_id = buffer_id,
                .offset = @as(u32, @intCast(index * 2)),
                .length = 60 + @as(u32, @intCast(index)),
                .flow_hash = 11 + @as(u64, @intCast(index)),
                .timestamp_ns = 101 + @as(u64, @intCast(index)),
            },
            .admitted = index == position,
            .disposition = if (index == position) .typed_app else if (index == 1) .local else .rejected,
            .reason = if (index == position) .stale_generation else .none,
        });
    }

    batch.compactFor(.typed_app);
    try std.testing.expectEqual(@as(usize, 1), batch.len());

    const item = batch.items()[0];
    const expected_buffer_id: u32 = 0x1000 + @as(u32, @intCast(position)) * 0x1000;
    try std.testing.expectEqual(@as(*zlink.buffer.PacketBuf, @ptrFromInt(@as(usize, expected_buffer_id))), item.packet);
    try std.testing.expectEqual(expected_buffer_id, item.descriptor.buffer_id);
    try std.testing.expectEqual(@as(u32, @intCast(position * 2)), item.descriptor.offset);
    try std.testing.expectEqual(60 + @as(u32, @intCast(position)), item.descriptor.length);
    try std.testing.expectEqual(11 + @as(u64, @intCast(position)), item.descriptor.flow_hash);
    try std.testing.expectEqual(101 + @as(u64, @intCast(position)), item.descriptor.timestamp_ns);
    try std.testing.expectEqual(rx_batch.Disposition.typed_app, item.disposition);
    try std.testing.expect(item.admitted);
    try std.testing.expectEqual(rx_batch.Reason.stale_generation, item.reason);
}

const LIVE_PACKET_CAPACITY: usize = 8192;

const LiveRx = struct {
    packets: [LIVE_PACKET_CAPACITY]?*anyopaque = [_]?*anyopaque{null} ** LIVE_PACKET_CAPACITY,
    packet_count: usize = 0,
    next_packet: usize = 0,
    engine: ?*zlink.Engine = null,
    freed: usize = 0,
};

var live_rx: LiveRx = .{};

const ScratchRx = struct {
    frame: [2048]u8 = undefined,
    len: usize = 0,
    ready: bool = false,
};

var scratch_rx: ScratchRx = .{};

fn scratchRecvBatch(out: [][]u8, lens: []usize) anyerror!usize {
    if (!scratch_rx.ready or out.len == 0 or lens.len == 0) return 0;
    const length = @min(scratch_rx.len, out[0].len);
    @memcpy(out[0][0..length], scratch_rx.frame[0..length]);
    lens[0] = length;
    scratch_rx.ready = false;
    return 1;
}

const scratch_backend_ops: backend_trait.BackendOps = .{
    .init = liveInit,
    .deinit = liveDeinit,
    .send = liveSend,
    .recv = liveRecv,
    .sendBatch = liveSendBatch,
    .recvBatch = scratchRecvBatch,
    .recvBatchPkt = null,
    .poll = livePoll,
    .stats = liveStats,
};

fn scratchBackend() *const backend_trait.BackendOps {
    return &scratch_backend_ops;
}

fn queueScratchFrame(engine: *zlink.Engine, queue_id: u32, dst_port: u16) !void {
    const seed = try makeTcpPacket(engine, queue_id, dst_port);
    defer {
        seed.free_cb = null;
        seed.free_ctx = null;
        engine.pool.free(seed);
    }
    scratch_rx.len = seed.data_len;
    @memcpy(scratch_rx.frame[0..scratch_rx.len], seed.buf_addr[seed.data_off .. seed.data_off + seed.data_len]);
    scratch_rx.ready = true;
}

fn queueLivePacket(packet: *zlink.buffer.PacketBuf) void {
    live_rx.packets[live_rx.packet_count] = packet;
    live_rx.packet_count += 1;
}

fn liveRecvBatchPkt(out: []*anyopaque) anyerror!usize {
    var count: usize = 0;
    while (count < out.len and live_rx.next_packet < live_rx.packet_count) : (count += 1) {
        out[count] = live_rx.packets[live_rx.next_packet].?;
        live_rx.packets[live_rx.next_packet] = null;
        live_rx.next_packet += 1;
    }
    return count;
}

fn liveInit() anyerror!void {}
fn liveDeinit() void {}
fn liveSend(_: []const u8) anyerror!usize {
    return 0;
}
fn liveRecv(_: []u8) anyerror!usize {
    return 0;
}
fn liveSendBatch(_: [][]const u8) anyerror!usize {
    return 0;
}
fn liveRecvBatch(_: [][]u8, _: []usize) anyerror!usize {
    return 0;
}
fn livePoll(_: i32) anyerror!usize {
    return 0;
}
fn liveStats() backend_trait.BackendStats {
    return .{};
}

fn liveFreePacket(buffer: *zlink.buffer.Buffer) void {
    live_rx.freed += 1;
    if (live_rx.engine) |engine| {
        buffer.free_cb = null;
        buffer.completion_cb = null;
        engine.pool.free(@ptrCast(buffer));
    }
}

const live_backend_ops: backend_trait.BackendOps = .{
    .init = liveInit,
    .deinit = liveDeinit,
    .send = liveSend,
    .recv = liveRecv,
    .sendBatch = liveSendBatch,
    .recvBatch = liveRecvBatch,
    .recvBatchPkt = liveRecvBatchPkt,
    .poll = livePoll,
    .stats = liveStats,
};

fn liveBackend() *const backend_trait.BackendOps {
    return &live_backend_ops;
}

fn makeTcpPacket(engine: *zlink.Engine, queue_id: u32, dst_port: u16) !*zlink.buffer.PacketBuf {
    const packet = try engine.pool.alloc(@intCast(queue_id), 54);
    packet.data_off = engine.pool.packet_headroom;
    packet.data_len = 54;
    packet.owner_core = @intCast(queue_id);
    packet.lease_queue = @intCast(queue_id);
    packet.free_cb = liveFreePacket;
    packet.free_ctx = null;
    const data = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
    @memset(data, 0);
    data[0] = 0x02;
    data[5] = 0x01;
    data[6] = 0x02;
    data[11] = 0x02;
    data[12] = 0x08;
    data[13] = 0x00;
    data[14] = 0x45;
    data[16] = 0;
    data[17] = 40;
    data[23] = 6;
    data[26] = 10;
    data[29] = 1;
    data[30] = 10;
    data[33] = 2;
    data[34] = 0x04;
    data[35] = 0xd2;
    data[36] = @intCast(dst_port >> 8);
    data[37] = @intCast(dst_port & 0xff);
    data[46] = 0x50;
    return packet;
}

fn makeArpRequest(engine: *zlink.Engine, queue_id: u32) !*zlink.buffer.PacketBuf {
    const packet = try engine.pool.alloc(@intCast(queue_id), 42);
    packet.data_off = engine.pool.packet_headroom;
    packet.data_len = 42;
    packet.owner_core = @intCast(queue_id);
    packet.lease_queue = @intCast(queue_id);
    packet.free_cb = liveFreePacket;
    const data = packet.buf_addr[packet.data_off .. packet.data_off + packet.data_len];
    @memset(data, 0);
    data[0] = 0xff;
    data[1] = 0xff;
    data[2] = 0xff;
    data[3] = 0xff;
    data[4] = 0xff;
    data[5] = 0xff;
    data[6] = 0x02;
    data[11] = 0x02;
    data[12] = 0x08;
    data[13] = 0x06;
    data[14] = 0;
    data[15] = 1;
    data[16] = 0x08;
    data[17] = 0;
    data[18] = 6;
    data[19] = 4;
    data[20] = 0;
    data[21] = 1;
    data[22] = 0x02;
    data[27] = 0x02;
    data[28] = 10;
    data[31] = 2;
    data[38] = 10;
    data[41] = 1;
    return packet;
}

fn deinitAndDestroyTestWorker(allocator: std.mem.Allocator, shard: *worker_mod.AppRuntimeWorker) void {
    std.debug.assert(shard.deinit());
    allocator.destroy(shard);
}

const LiveFixture = struct {
    allocator: std.mem.Allocator,
    shard: *worker_mod.AppRuntimeWorker,
    router: *ingress_router.IngressRouter,
    app_ctx: *app_context_mod.AppContext,
    manager: *app_context_mod.AppStackManager,
    router_live: bool = true,
    app_stack_registered: bool = true,
    app_ctx_live: bool = true,
    worker_live: bool = true,
    worker_teardown_attempted: bool = false,

    fn init(allocator: std.mem.Allocator, app_id: u32, runtime_slot: u16, port: u16) !LiveFixture {
        return LiveFixture.initWithOptions(allocator, app_id, runtime_slot, port, false);
    }

    fn initWithOptions(
        allocator: std.mem.Allocator,
        app_id: u32,
        runtime_slot: u16,
        port: u16,
        typed_rx_zero_copy: bool,
    ) !LiveFixture {
        return initWithRxOptions(allocator, app_id, runtime_slot, port, typed_rx_zero_copy, false);
    }

    fn initWithRxOptions(
        allocator: std.mem.Allocator,
        app_id: u32,
        runtime_slot: u16,
        port: u16,
        typed_rx_zero_copy: bool,
        rx_spsc: bool,
    ) !LiveFixture {
        var cfg = config_mod.global;
        cfg.backend = .tap;
        cfg.rx_spsc = rx_spsc;
        cfg.typed_rx_zero_copy = typed_rx_zero_copy;
        const shard = try allocator.create(worker_mod.AppRuntimeWorker);
        _ = shard.init(allocator, 7, 7, &cfg) catch |err| {
            // AppRuntimeWorker.init 在外层存储创建后拥有所有内部分配；
            // 初始化失败时这些分配已被回滚，
            // 因此这里只剩稳定的 worker 存储。
            allocator.destroy(shard);
            return err;
        };
        shard.is_io_worker = true;
        // 此项在每个后续资源之前注册，使错误按
        // 完全相反的顺序展开。失败的 worker teardown 有意
        // 不被销毁；AppRuntimeWorker.deinit 是 fail-closed，并保留
        // 地址供调用者的恢复/teardown 路径使用。
        errdefer deinitAndDestroyTestWorker(allocator, shard);
        _ = shard.initEngine(allocator, cfg) orelse return error.OutOfMemory;

        const manager = app_context_mod.getAppStackManager();
        _ = runtime_slot;
        const runtime_handle = try manager.allocateRuntimeHandle(1);
        errdefer manager.releaseRuntimeHandle(runtime_handle);
        const app_runtime = try app_runtime_mod.AppRuntime.createWithHandle(allocator, app_id, runtime_handle, cfg);
        var app_runtime_owned = true;
        errdefer if (app_runtime_owned) app_runtime.deinit();
        const app_ctx = try app_context_mod.AppContext.init(allocator, app_id, app_runtime);
        app_runtime_owned = false;
        errdefer app_ctx.deinit();
        try manager.registerAppStack(app_id, app_ctx);
        errdefer _ = manager.unregisterAppStack(app_id);

        const router = try ingress_router.IngressRouter.init(allocator, 32);
        errdefer router.deinit();
        try router.registerRuntime(runtime_handle, 0);
        try router.bindListener(.tcp(port), runtime_handle);
        // 镜像生产 bind_port 生命周期：在任何数据包被驱动之前
        // 发布强类型物理 lane。数据包路径不得
        // 为了方便测试而创建此绑定。
        try app_runtime.bindBackendLane(shard.queue_runtime.?, shard.runtime_context);
        shard.route_router = router;
        return .{
            .allocator = allocator,
            .shard = shard,
            .router = router,
            .app_ctx = app_ctx,
            .manager = manager,
        };
    }

    fn detachRouter(self: *LiveFixture) void {
        if (self.worker_live) self.shard.route_router = null;
    }

    fn teardownRouter(self: *LiveFixture) void {
        // worker 存储一个非拥有的 Router seam。在销毁 Router 之前
        // 清除它，包括特殊的手动 teardown 测试。
        self.detachRouter();
        if (self.router_live) {
            self.router.deinit();
            self.router_live = false;
        }
    }

    fn teardownAppContext(self: *LiveFixture) void {
        if (!self.app_stack_registered and !self.app_ctx_live) return;
        if (self.app_stack_registered) {
            self.app_stack_registered = false;
            if (self.manager.unregisterAppStack(self.app_ctx.app_id)) |ctx| {
                if (ctx == self.app_ctx) {
                    ctx.deinit();
                    self.app_ctx_live = false;
                } else {
                    // manager 只应返回此夹具的上下文；
                    // 仍应释放不匹配的返回上下文，而不是
                    // 静默泄漏 manager 拥有的存储。
                    ctx.deinit();
                }
            }
        }
        if (self.app_ctx_live) {
            self.app_ctx.deinit();
            self.app_ctx_live = false;
        }
    }

    fn teardownWorker(self: *LiveFixture) void {
        if (!self.worker_live or self.worker_teardown_attempted) return;
        self.worker_teardown_attempted = true;
        if (self.shard.deinit()) {
            self.allocator.destroy(self.shard);
            self.worker_live = false;
        } else {
            // 保留稳定地址以供显式恢复/重试；
            // 延迟的夹具清理不得第二次调用 deinit。
            std.debug.assert(false); // test invariant: teardown must complete before destroy
        }
    }

    fn retryWorkerTeardown(self: *LiveFixture) void {
        if (!self.worker_live) return;
        self.worker_teardown_attempted = false;
        self.teardownWorker();
    }

    fn deinit(self: *LiveFixture) void {
        self.teardownRouter();
        self.teardownAppContext();
        self.teardownWorker();
    }
};

test "rx_production_path: P3 production RX scratch recvBatch uses QueueOwner sidecar reclaim" {
    var fixture = try LiveFixture.init(std.testing.allocator, 969, 0x7fff, 18079);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    try queueScratchFrame(engine, fixture.shard.queue_id, 18079);
    live_rx = .{};

    // 此后端有意不设置 recvBatchPkt，强制走
    // 生产临时分配路径，而不是其他活动夹具使用的
    // PacketBuf 注入 seam。
    _ = try fixture.shard.driveAt(scratchBackend(), 90);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.physical_rx_refs.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.pending_physical_rx.len());

    // 用无害的空条目填充有界属主队列。真实的
    // sidecar 回调必须走属主本地溢出路径，而不是
    // 自旋或从兼容调用者的线程回收。
    const physical_queue_capacity = fixture.shard.pending_physical_rx.capacity();
    for (0..physical_queue_capacity) |_| {
        try std.testing.expect(fixture.shard.pending_physical_rx.push(null));
    }

    // AppRuntime 执行逻辑克隆，并从非属主兼容调用中
    // 释放源租约。属主命令回调只
    // 发布 sidecar；它不能内联修改物理池。
    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(91, 1));
    _ = try fixture.shard.queue_runtime.?.drainRxOwnerCommands(fixture.shard.worker_id, 1);
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.physical_rx_refs.load(.acquire));
    try std.testing.expectEqual(physical_queue_capacity, fixture.shard.pending_physical_rx.len());

    // 随后的属主迭代观察到兼容调用者的
    // free_ctx 清理，回收确切的源池代次，并
    // 恰好一次地丢弃 sidecar 生命周期钉。
    _ = try fixture.shard.driveAt(scratchBackend(), 93);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.pending_physical_rx.len());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.physical_rx_refs.load(.acquire));
    try std.testing.expect(fixture.shard.teardownReady());
    scratch_rx = .{};
}

test "rx_production_path: P7 typed-RX zero-copy adoption hands the physical buffer to the App Engine" {
    var fixture = try LiveFixture.initWithOptions(std.testing.allocator, 907, 0x7ffb, 18075, true);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    try queueScratchFrame(engine, fixture.shard.queue_id, 18075);
    live_rx = .{};

    _ = try fixture.shard.driveAt(scratchBackend(), 70);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.physical_rx_refs.load(.acquire));

    // 排空会收养物理缓冲而不是克隆：rxAdoptions
    // 计数为一，commit 关闭源账本而不回收。
    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(71, 1));
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.rxAdoptions());
    _ = try fixture.shard.queue_runtime.?.drainRxOwnerCommands(fixture.shard.worker_id, 16);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    // 源 commit 绝不能回收：物理缓冲现在归
    // App Engine 所有，并通过其回收回调返回。
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.physical_rx_refs.load(.acquire));

    // App Engine 在 ingest 期间处置了收养的帧；物理
    // 回调将 sidecar 发布回 QueueOwner 回收队列。
    _ = try fixture.shard.driveAt(scratchBackend(), 72);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.pending_physical_rx.len());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.physical_rx_refs.load(.acquire));
    try std.testing.expect(fixture.shard.teardownReady());
    live_rx = .{};
}

test "rx_production_path: P7 typed-RX recvBatchPkt restores the direct backend callback once" {
    var fixture = try LiveFixture.initWithOptions(std.testing.allocator, 908, 0x7ffa, 18076, true);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;

    const DirectState = struct {
        calls: usize = 0,
        ctx_seen: ?*anyopaque = null,
    };
    const DirectBackend = struct {
        fn free(buf: *zlink.buffer.Buffer) void {
            const state = @as(*DirectState, @ptrCast(@alignCast(buf.free_ctx.?)));
            state.calls += 1;
            state.ctx_seen = buf.free_ctx;
        }
    };

    // 使用外部存储模拟 AF_XDP UMEM PacketBuf。Engine 池
    // 所有权检查必须拒绝此存储用于 pool.free，而
    // recvBatchPkt 路径必须保留并恢复下方回调。
    const seed = try makeTcpPacket(engine, fixture.shard.queue_id, 18076);
    defer {
        seed.free_cb = null;
        seed.free_ctx = null;
        engine.pool.free(seed);
    }
    var bytes: [2048]u8 = undefined;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.buf_len = @intCast(bytes.len);
    packet.data_off = 128;
    packet.data_len = seed.data_len;
    packet.l2_len = seed.l2_len;
    packet.l3_len = seed.l3_len;
    packet.l4_len = seed.l4_len;
    packet.ol_flags = seed.ol_flags;
    packet.owner_core = @intCast(fixture.shard.queue_id);
    packet.lease_queue = @intCast(fixture.shard.queue_id);
    @memcpy(bytes[packet.data_off .. packet.data_off + packet.data_len], seed.buf_addr[seed.data_off .. seed.data_off + seed.data_len]);

    var state = DirectState{};
    packet.free_cb = DirectBackend.free;
    packet.free_ctx = @ptrCast(&state);
    live_rx = .{};
    queueLivePacket(&packet);

    _ = try fixture.shard.driveAt(liveBackend(), 74);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.physical_rx_refs.load(.acquire));

    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(75, 1));
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.rxAdoptions());
    _ = try fixture.shard.queue_runtime.?.drainRxOwnerCommands(fixture.shard.worker_id, 16);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.physical_rx_refs.load(.acquire));

    // 引擎回调可能已发布 sidecar。在 QueueOwner 处理之前
    // 再次释放同一数据包必须保持一次性。
    fixture.app_ctx.stack_runtime.releaseSourcePacket(&packet);
    fixture.app_ctx.stack_runtime.releaseSourcePacket(&packet);
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.pending_physical_rx.len());

    _ = try fixture.shard.driveAt(liveBackend(), 76);
    try std.testing.expectEqual(@as(usize, 1), state.calls);
    try std.testing.expectEqual(@as(?*anyopaque, @ptrCast(&state)), state.ctx_seen);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.pending_physical_rx.len());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.physical_rx_refs.load(.acquire));
    try std.testing.expect(fixture.shard.teardownReady());
    live_rx = .{};
}

test "rx_production_path: P3 production RX typed App packet stays out of source Engine and raw queue" {
    var fixture = try LiveFixture.init(std.testing.allocator, 970, 0x8000, 18080);
    defer fixture.deinit();
    execution_paths.reset();
    defer execution_paths.reset();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18080);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);

    _ = try fixture.shard.driveAt(liveBackend(), 100);

    const path_pc = execution_paths.snapshot();
    try std.testing.expectEqual(@as(u64, 1), path_pc.typed);
    try std.testing.expectEqual(@as(u64, 1), path_pc.app_runtime);
    try std.testing.expectEqual(@as(u64, 0), path_pc.protocol_owner_mismatch);
    try std.testing.expectEqual(@as(u64, 0), path_pc.duplicate_ingest);
    try std.testing.expectEqual(@as(u64, 0), path_pc.unaccounted_release);

    try std.testing.expectEqual(@as(u64, 0), fixture.shard.shard_stage_stats.zlink_ingest_calls);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expect(fixture.app_ctx.ingress_queue.pop() == null);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.ingress.depth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 0), live_rx.freed);

    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(101, 1));
    _ = try fixture.shard.driveAt(liveBackend(), 102);
    try std.testing.expectEqual(@as(usize, 0), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: shard-direct RX defers colocated ingress and returns the physical lease" {
    for ([_]bool{ false, true }) |rx_spsc| {
        const port: u16 = 18106;
        var fixture = try LiveFixture.initWithRxOptions(std.testing.allocator, 996, 0x8016, port, false, rx_spsc);
        defer fixture.deinit();
        const source = fixture.shard.queue_runtime.?;
        try source.bindBackendQueueWithAffinity(fixture.shard.queue_id, fixture.shard.worker_id, .{
            .owner_cpu = 2,
            .runtime_cpu = 2,
            .co_located = true,
        });
        try std.testing.expect(source.bindingSnapshot().?.affinity.direct());
        fixture.app_ctx.activateShardDirect();
        const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
        const packet = try makeTcpPacket(engine, fixture.shard.queue_id, port);
        live_rx = .{ .engine = engine };
        defer live_rx = .{};
        queueLivePacket(packet);

        _ = try fixture.shard.driveAt(liveBackend(), 100);
        const runtime = fixture.app_ctx.stack_runtime;
        const depth = if (rx_spsc) runtime.lanes.rxSpscReadyDepthForShard(0) else runtime.protocol.context.rxDepth();
        try std.testing.expectEqual(@as(usize, 1), depth);
        try std.testing.expectEqual(@as(usize, 1), source.pending_rx_count());
        try std.testing.expectEqual(@as(usize, 0), live_rx.freed);
        try std.testing.expect(fixture.app_ctx.ingress_queue.pop() == null);

        try std.testing.expectEqual(@as(usize, 1), try runtime.shardDrainTypedRx(0, 101, 1));
        _ = try fixture.shard.driveAt(liveBackend(), 102);
        try std.testing.expectEqual(@as(usize, 0), runtime.protocol.context.rxDepth());
        try std.testing.expectEqual(@as(usize, 0), runtime.lanes.rxSpscReadyDepthForShard(0));
        try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
        try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    }
}

test "rx_production_path: P3 production RX mixed local typed and rejected items ingest once" {
    var fixture = try LiveFixture.init(std.testing.allocator, 971, 0x8001, 18081);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    // 播种强类型流，然后让监听器对另一条流不可用。
    // 现有流保持强类型，而新流必须被拒绝，
    // 证明 Router 失败不会落入原始兼容路径。
    _ = try fixture.router.chooseNew(
        ingress_router.FlowKey.ipv4(0x0a000001, 1234, 0x0a000002, 18081, 6),
        .tcp(18081),
    );
    try fixture.router.unbindListener(.tcp(18081), fixture.app_ctx.stack_runtime.runtimeHandle());
    const typed_packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18081);
    const local_packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18082);
    const rejected_packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18081);
    rejected_packet.buf_addr[rejected_packet.data_off + 29] = 2;
    live_rx = .{ .engine = engine };
    queueLivePacket(typed_packet);
    queueLivePacket(local_packet);
    queueLivePacket(rejected_packet);

    _ = try fixture.shard.driveAt(liveBackend(), 200);

    try std.testing.expectEqual(@as(u64, 1), fixture.shard.shard_stage_stats.zlink_ingest_calls);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.ingress.depth());
    try std.testing.expectEqual(@as(usize, 2), live_rx.freed);

    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(201, 1));
    _ = try fixture.shard.driveAt(liveBackend(), 202);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 3), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: P3 production RX typed mailbox full requeues without raw fallback" {
    var fixture = try LiveFixture.init(std.testing.allocator, 972, 0x8002, 18082);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const mailbox_capacity = runtime_context.RuntimeContext.RX_MAILBOX_CAPACITY;
    const count = mailbox_capacity + 1;
    const packets = try std.testing.allocator.alloc(*zlink.buffer.PacketBuf, count);
    defer std.testing.allocator.free(packets);
    live_rx = .{ .engine = engine };
    for (packets) |*packet| {
        packet.* = try makeTcpPacket(engine, fixture.shard.queue_id, 18082);
        queueLivePacket(packet.*);
    }

    const drive_iterations = ((count + 511) / 512) + 2;
    for (0..drive_iterations) |_| _ = try fixture.shard.driveAt(liveBackend(), 300);

    try std.testing.expectEqual(mailbox_capacity, fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(mailbox_capacity, fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.ingress.depth());
    try std.testing.expectEqual(@as(usize, 0), live_rx.freed);
    try std.testing.expect(fixture.app_ctx.ingress_queue.pop() == null);

    try std.testing.expectEqual(mailbox_capacity, try fixture.app_ctx.stack_runtime.drainTypedRx(301, mailbox_capacity));
    const rx_owner_budget: usize = @max(1, fixture.shard.cfg_hot.rx_owner_command_budget);
    const drain_cmd_iterations = ((mailbox_capacity + rx_owner_budget - 1) / rx_owner_budget) + 4;
    for (0..drain_cmd_iterations) |_| _ = try fixture.shard.driveAt(liveBackend(), 302);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());

    const requeued = (try fixture.shard.queue_runtime.?.pop(fixture.shard.worker_id)) orelse return error.TestUnexpectedResult;
    try fixture.shard.queue_runtime.?.releaseBuffer(fixture.shard.worker_id, requeued.buffer_id);
    liveFreePacket(@ptrCast(packets[mailbox_capacity]));
    try std.testing.expectEqual(count, live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: P3 production RX ARP removal preserves following typed descriptor identity" {
    var fixture = try LiveFixture.init(std.testing.allocator, 973, 0x8003, 18083);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const arp_packet = try makeArpRequest(engine, fixture.shard.queue_id);
    const tcp_packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18083);
    const expected_offset = tcp_packet.data_off;
    const expected_length = tcp_packet.data_len;
    live_rx = .{ .engine = engine };
    queueLivePacket(arp_packet);
    queueLivePacket(tcp_packet);

    _ = try fixture.shard.driveAt(liveBackend(), 400);

    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(expected_offset, tcp_packet.data_off);
    try std.testing.expectEqual(expected_length, tcp_packet.data_len);
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(401, 1));
    _ = try fixture.shard.driveAt(liveBackend(), 402);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 2), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: P3 production RX nonzero COPY metadata reaches typed envelope" {
    var fixture = try LiveFixture.init(std.testing.allocator, 974, 0x8004, 18084);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18084);
    const expected_offset = packet.data_off;
    const expected_length = packet.data_len;
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);

    _ = try fixture.shard.driveAt(liveBackend(), 500);
    try fixture.app_ctx.stack_runtime.claimTypedRxConsumer();
    const envelope = (try fixture.app_ctx.stack_runtime.protocol.context.popRxOwned(fixture.app_ctx.stack_runtime.rx_consumer_token)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(fixture.shard.queue_id, envelope.descriptor.queue_id);
    try std.testing.expectEqual(packet.lease_queue, envelope.descriptor.queue_id);
    try std.testing.expectEqual(packet.owner_core, @as(u16, @intCast(fixture.shard.queue_id)));
    try std.testing.expectEqual(packet.lease_generation, envelope.descriptor.generation);
    try std.testing.expectEqual(packet.lease_id, envelope.descriptor.lease_id);
    try std.testing.expectEqual(expected_offset, envelope.descriptor.offset);
    try std.testing.expectEqual(expected_length, envelope.descriptor.length);
    try std.testing.expectEqual(packet.data_off, envelope.packet.?.data_off);
    try std.testing.expectEqual(packet.data_len, envelope.packet.?.data_len);
    try fixture.shard.queue_runtime.?.enqueueRxOwnerCommand(.{ .abort_and_requeue = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope), .descriptor = envelope.descriptor } });
    _ = try fixture.shard.driveAt(liveBackend(), 501);
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.ingress.depth());
    const requeued = (try fixture.shard.queue_runtime.?.pop(fixture.shard.worker_id)) orelse return error.TestUnexpectedResult;
    try fixture.shard.queue_runtime.?.releaseBuffer(fixture.shard.worker_id, requeued.buffer_id);
    liveFreePacket(@ptrCast(packet));
    live_rx = .{};
}

test "rx_production_path: P3 typed RX owner-command full retains real packet residual" {
    var fixture = try LiveFixture.init(std.testing.allocator, 975, 0x8005, 18085);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18085);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);
    _ = try fixture.shard.driveAt(liveBackend(), 600);

    const context = fixture.app_ctx.stack_runtime.protocol.context;
    const token = try context.claimRxConsumer(9751);
    const envelope = (try context.popRxOwned(token)) orelse return error.TestUnexpectedResult;
    try context.releaseRxConsumer(token);

    var stale = envelope;
    stale.target_generation +%= 1;
    const stale_command = @import("../runtime/datapath/rx_owner_command.zig").RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&stale),
        .descriptor = stale.descriptor,
    } };
    for (0..queue_runtime_mod.AppIoLane.RxOwnerCommandCapacity) |_| {
        try fixture.shard.queue_runtime.?.enqueueRxOwnerCommand(stale_command);
    }
    try context.submitRxValidated(fixture.shard.queue_runtime.?, &envelope);

    try std.testing.expectEqual(@as(usize, 0), try fixture.app_ctx.stack_runtime.drainTypedRx(601, 1));
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.rxResidualCount());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expect(fixture.app_ctx.ingress_queue.pop() == null);
    try std.testing.expectEqual(@as(usize, 0), live_rx.freed);

    var first_batch = true;
    while (true) {
        const queue_runtime = fixture.shard.queue_runtime.?;
        if (queue_runtime.rxOwnerCommandDepth() == 0 and queue_runtime.pending_reclaims.load(.acquire) == 0) break;
        const count = try queue_runtime.drainRxOwnerCommands(fixture.shard.worker_id, 64);
        try std.testing.expect(count <= 64 and count > 0);
        if (first_batch) {
            try std.testing.expectEqual(@as(usize, 64), count);
            try std.testing.expectEqual(@as(usize, 0), queue_runtime.pending_rx_count());
            try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
        }
        first_batch = false;
    }
    _ = try fixture.app_ctx.stack_runtime.drainTypedRx(602, 1);
    _ = try fixture.shard.driveAt(liveBackend(), 603);
    try std.testing.expectEqual(@as(usize, 0), fixture.app_ctx.stack_runtime.rxResidualCount());
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expect((try fixture.shard.queue_runtime.?.pop(fixture.shard.worker_id)) == null);
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: P3 typed failure never enters raw compatibility queue" {
    var fixture = try LiveFixture.init(std.testing.allocator, 976, 0x8006, 18086);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18086);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);
    _ = try fixture.shard.driveAt(liveBackend(), 610);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expect(fixture.app_ctx.ingress_queue.pop() == null);
    try std.testing.expectEqual(@as(u64, 0), fixture.shard.shard_stage_stats.zlink_ingest_calls);
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());

    try std.testing.expectEqual(@as(usize, 1), try fixture.app_ctx.stack_runtime.drainTypedRx(611, 1));
    _ = try fixture.shard.driveAt(liveBackend(), 612);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: P4 route authority rejects stale target without global Engine ingest" {
    var fixture = try LiveFixture.init(std.testing.allocator, 981, 0x800b, 18091);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const current = fixture.app_ctx.stack_runtime.runtimeHandle();
    const stale_target = try app_handle.AppRuntimeHandle.init(current.slot + 1, 7);
    try fixture.router.unbindListener(.tcp(18091), current);
    try fixture.router.registerRuntime(stale_target, 0);
    try fixture.router.bindListener(.tcp(18091), stale_target);

    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18091);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);
    _ = try fixture.shard.driveAt(liveBackend(), 660);

    try std.testing.expectEqual(@as(u64, 0), fixture.shard.shard_stage_stats.zlink_ingest_calls);
    try std.testing.expectEqual(@as(usize, 0), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expect(fixture.app_ctx.ingress_queue.pop() == null);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 0), fixture.router.flowCount());
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: P3 typed RX requeue-full reclaims source PacketBuf exactly once" {
    var fixture = try LiveFixture.init(std.testing.allocator, 979, 0x8009, 18089);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18089);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);
    _ = try fixture.shard.driveAt(liveBackend(), 640);

    const context = fixture.app_ctx.stack_runtime.protocol.context;
    const token = try context.claimRxConsumer(9791);
    const envelope = (try context.popRxOwned(token)) orelse return error.TestUnexpectedResult;
    try context.releaseRxConsumer(token);
    const command = @import("../runtime/datapath/rx_owner_command.zig").RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope),
        .descriptor = envelope.descriptor,
    } };
    const filler = @import("../dispatch/descriptor_dispatch.zig").PacketDescriptor{ .queue_id = fixture.shard.queue_id, .buffer_id = 0xdead, .offset = 0, .length = 1, .flow_hash = 0, .timestamp_ns = 0 };
    for (0..queue_runtime_mod.AppIoLane.LaneCapacity) |_| try std.testing.expect(fixture.shard.queue_runtime.?.ingress.push(filler));
    try fixture.shard.queue_runtime.?.enqueueRxOwnerCommand(command);

    _ = try fixture.shard.driveAt(liveBackend(), 641);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    try fixture.shard.queue_runtime.?.enqueueRxOwnerCommand(command);
    _ = try fixture.shard.driveAt(liveBackend(), 642);
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    while (try fixture.shard.queue_runtime.?.pop(fixture.shard.worker_id)) |_| {}
    live_rx = .{};
}

test "rx_production_path: P3 AppRuntime teardown owner-reclaims queued typed PacketBuf" {
    var fixture = try LiveFixture.init(std.testing.allocator, 978, 0x8008, 18088);
    defer fixture.deinit();
    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18088);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);
    _ = try fixture.shard.driveAt(liveBackend(), 630);
    try std.testing.expectEqual(@as(usize, 1), fixture.app_ctx.stack_runtime.protocol.context.rxDepth());
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());

    // shard 存储一个非拥有的 Router seam。在销毁
    // Router 之前清除它，使 teardown 驱动演练无 Router 路径，
    // 而不是解引用悬空的投影权威指针。
    fixture.teardownRouter();
    fixture.teardownAppContext();
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());

    _ = try fixture.shard.driveAt(liveBackend(), 631);
    try std.testing.expectEqual(@as(usize, 0), fixture.shard.queue_runtime.?.pending_rx_count());
    const restored = (try fixture.shard.queue_runtime.?.pop(fixture.shard.worker_id)) orelse return error.TestUnexpectedResult;
    try fixture.shard.queue_runtime.?.releaseBuffer(fixture.shard.worker_id, restored.buffer_id);
    liveFreePacket(@ptrCast(packet));
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    live_rx = .{};

    // 给 QueueOwner 一个有界重试窗口，以回收任何回调或
    // 属主命令残留，然后再走夹具的 fail-closed 销毁路径。
    var teardown_ready = fixture.shard.teardownReady();
    var retry_tick: u64 = 632;
    while (!teardown_ready and retry_tick < 640) : (retry_tick += 1) {
        _ = try fixture.shard.driveAt(liveBackend(), retry_tick);
        teardown_ready = fixture.shard.teardownReady();
    }
    try std.testing.expect(teardown_ready);
}

test "rx_production_path: P3 AppRuntimeWorker teardown drains stale RX owner commands after runtime teardown" {
    var fixture = try LiveFixture.init(std.testing.allocator, 982, 0x800c, 18092);
    defer fixture.deinit();
    fixture.shard.cfg.worker_budget = 64;

    const engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try makeTcpPacket(engine, fixture.shard.queue_id, 18092);
    live_rx = .{ .engine = engine };
    queueLivePacket(packet);
    _ = try fixture.shard.driveAt(liveBackend(), 670);

    const context = fixture.app_ctx.stack_runtime.protocol.context;
    const token = try context.claimRxConsumer(9821);
    const envelope = (try context.popRxOwned(token)) orelse return error.TestUnexpectedResult;
    try context.releaseRxConsumer(token);

    var stale = envelope;
    stale.target_generation +%= 1;
    const stale_command = @import("../runtime/datapath/rx_owner_command.zig").RxOwnerCommand{ .abort_and_requeue = .{
        .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&stale),
        .descriptor = stale.descriptor,
    } };
    for (0..queue_runtime_mod.AppIoLane.RxOwnerCommandCapacity) |_| {
        try fixture.shard.queue_runtime.?.enqueueRxOwnerCommand(stale_command);
    }
    try context.submitRxValidated(fixture.shard.queue_runtime.?, &envelope);

    // 当属主邮箱已满时，AppRuntime teardown 无法入队其回滚，
    // 因此源账本保留给 QueueOwner 崩溃恢复。
    fixture.detachRouter();
    fixture.teardownAppContext();
    try std.testing.expectEqual(@as(usize, 1), fixture.shard.queue_runtime.?.pending_rx_count());
    try std.testing.expectEqual(queue_runtime_mod.AppIoLane.RxOwnerCommandCapacity, fixture.shard.queue_runtime.?.rxOwnerCommandDepth());

    // Worker teardown 必须恢复源租约、消费陈旧值
    // 命令，然后才能通过现有的 fail-closed 销毁守卫。
    // 在调用 deinit 之前标记手动属主尝试，使延迟的
    // 夹具清理无法重复一次已失败的 fail-closed teardown。
    fixture.worker_teardown_attempted = true;
    const worker_teardown_ok = fixture.shard.deinit();
    try std.testing.expect(worker_teardown_ok);
    if (worker_teardown_ok) {
        fixture.allocator.destroy(fixture.shard);
        fixture.worker_live = false;
    }
    // 保持此特殊测试的顺序：worker 在前，Router 在后。
    // 夹具标志使延迟清理在断言失败时保持幂等。
    fixture.teardownRouter();
    try std.testing.expectEqual(@as(usize, 1), live_rx.freed);
    live_rx = .{};
}

test "rx_production_path: RX batch compacts packet and descriptor together for every typed position" {
    for (0..3) |position| {
        try expectTypedItemAt(position);
    }
}

const BatchCargoFailure = struct {
    var calls: usize = 0;

    fn materialize(runtime: *app_runtime_mod.AppRuntime, engine: *zlink.Engine, packet: *zlink.buffer.PacketBuf) !struct { cargo: *zlink.buffer.PacketBuf, adopted: bool } {
        calls += 1;
        if (calls == 2) return error.OutOfMemory;
        const result = try runtime.rxCargo(engine, packet);
        return .{ .cargo = result.cargo, .adopted = result.adopted };
    }
};

fn expectSpscBatchFailureConservation(owner_full: bool, exhaust_pool: bool) !void {
    var fixture = try LiveFixture.initWithRxOptions(std.testing.allocator, 995, 0x8015, 18105, false, true);
    defer fixture.deinit();
    const runtime = fixture.app_ctx.stack_runtime;
    const source_engine = fixture.shard.protocolEngine() orelse return error.TestUnexpectedResult;
    const app_engine = runtime.protocolEngine() orelse return error.TestUnexpectedResult;
    const source = fixture.shard.queue_runtime.?;
    live_rx = .{ .engine = source_engine };
    defer live_rx = .{};
    const source_warm = try source_engine.pool.alloc(@intCast(fixture.shard.queue_id), 54);
    source_engine.pool.free(source_warm);
    const source_available = source_engine.pool.available512() + source_engine.pool.available2048();
    var packets: [3]*zlink.buffer.PacketBuf = undefined;
    for (&packets) |*packet| {
        packet.* = try makeTcpPacket(source_engine, fixture.shard.queue_id, 18105);
        queueLivePacket(packet.*);
    }
    _ = try fixture.shard.driveAt(liveBackend(), 800);
    try std.testing.expectEqual(@as(usize, 3), source.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 3), runtime.lanes.rxSpscReadyDepthForShard(0));

    if (owner_full) {
        var stale: ?@import("../io/rx_envelope.zig").RxEnvelope = null;
        for (source.pending_rx) |pending| {
            if (pending.used) {
                stale = pending.envelope;
                break;
            }
        }
        var envelope = stale orelse return error.TestUnexpectedResult;
        envelope.target_generation +%= 1;
        for (0..queue_runtime_mod.AppIoLane.RxOwnerCommandCapacity) |_| {
            try source.enqueueRxOwnerCommand(.{ .abort_and_requeue = .{ .ticket = rx_owner_command.RxHandoffTicket.fromEnvelope(&envelope), .descriptor = envelope.descriptor } });
        }
    }

    var held: std.ArrayList(*zlink.buffer.PacketBuf) = .empty;
    defer {
        for (held.items) |packet| app_engine.pool.free(packet);
        held.deinit(std.testing.allocator);
    }
    const warm = try app_engine.pool.alloc(@intCast(runtime.runtime_id), 54);
    app_engine.pool.free(warm);
    const app_available = app_engine.pool.available512() + app_engine.pool.available2048();
    if (exhaust_pool) {
        while (true) {
            const packet = app_engine.pool.alloc(@intCast(runtime.runtime_id), 54) catch |err| {
                try std.testing.expectEqual(error.NoMem, err);
                break;
            };
            held.append(std.testing.allocator, packet) catch |err| {
                app_engine.pool.free(packet);
                return err;
            };
        }
        // 真实的池 NoMem 保持现有的继续并回滚行为。
        try std.testing.expectEqual(@as(usize, 0), try runtime.shardDrainTypedRx(0, 801, 3));
        try std.testing.expectEqual(app_available, held.items.len);
    } else {
        BatchCargoFailure.calls = 0;
        try std.testing.expectError(error.OutOfMemory, @import("../runtime/app/app_runtime_rx_drain.zig").shardDrainTypedRxSpscWithCargo(runtime, 0, 801, 3, BatchCargoFailure.materialize));
        try std.testing.expectEqual(@as(usize, 2), BatchCargoFailure.calls);
    }
    try std.testing.expectEqual(@as(usize, 0), runtime.lanes.rxSpscReadyDepthForShard(0));
    try std.testing.expectEqual(@as(u64, 0), runtime.rxSpscAccounting().pending);
    if (owner_full) try std.testing.expectEqual(@as(usize, 3), runtime.rxResidualCount());

    _ = try source.drainRxOwnerCommands(fixture.shard.worker_id, queue_runtime_mod.AppIoLane.RxOwnerCommandCapacity + 3);
    runtime.retryRxResiduals();
    _ = try source.drainRxOwnerCommands(fixture.shard.worker_id, 3);
    try std.testing.expectEqual(@as(usize, 0), source.pending_rx_count());
    try std.testing.expectEqual(@as(usize, 0), runtime.rxResidualCount());
    while (try source.pop(fixture.shard.worker_id)) |restored| {
        const packet = for (packets) |candidate| {
            if (@as(u32, @truncate(@intFromPtr(candidate))) == restored.buffer_id) break candidate;
        } else return error.TestUnexpectedResult;
        try source.releaseBuffer(fixture.shard.worker_id, restored.buffer_id);
        liveFreePacket(@ptrCast(packet));
    }
    try std.testing.expectEqual(@as(usize, 0), source.ingress.depth());
    try std.testing.expectEqual(@as(usize, 3), live_rx.freed);
    try std.testing.expectEqual(source_available, source_engine.pool.available512() + source_engine.pool.available2048());
    for (held.items) |packet| app_engine.pool.free(packet);
    held.clearRetainingCapacity();
    try std.testing.expectEqual(app_available, app_engine.pool.available512() + app_engine.pool.available2048());
}

test "rx_production_path: SPSC batch OutOfMemory preserves every admission" {
    try expectSpscBatchFailureConservation(false, false);
    try expectSpscBatchFailureConservation(true, false);
}

test "rx_production_path: SPSC batch real NoMem preserves every admission" {
    try expectSpscBatchFailureConservation(false, true);
    try expectSpscBatchFailureConservation(true, true);
}
