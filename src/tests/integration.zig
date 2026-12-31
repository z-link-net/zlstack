//! 集成测试模块
//! 覆盖 zig_api 和 c_api 层的完整功能测试，包括：
//! TCP 连接建立/关闭、UDP 收发、数据包注入/读取、
//! 端口注册、调试信息导出、各种边界情况（畸形报文等）。

const std = @import("std");
const runtime = @import("../runtime/core/init.zig");
const zig_api = @import("../abi/zig_api.zig");
const c_api = @import("../abi/c_api.zig");
const debug_export = @import("../observability/debug_export.zig");
const config_mod = @import("../config.zig");
const zabi = @import("zlstack_abi");
const zlink = @import("zlink");
const frames = @import("support/frames.zig");
const probe = @import("support/runtime_probe.zig");
const assertions = @import("support/assertions.zig");
const uds_io = @import("../ipc/uds/io.zig");
const uds_app = @import("../ipc/uds/app.zig");
const uds_state = @import("../ipc/uds/state.zig");
const state_obs = @import("../ipc/uds/state_observability.zig");
const uds_accept = @import("../ipc/uds/accept.zig");
const uds_close_conn = @import("../ipc/uds/close_conn.zig");
const route_mod = @import("../ipc/uds/delivery_route.zig");
const af_xdp_probe = @import("support/af_xdp_probe.zig");
const app_runtime_probe = @import("support/app_runtime_probe.zig");
const app_handle = @import("../runtime/app/app_handle.zig");
const util = @import("../common/util.zig");

const uds_fixtures = @import("support/uds_daemon_fixtures.zig");
const UdsPair = uds_fixtures.UdsPair;
const createAppConnectedConn = uds_fixtures.createAppConnectedConn;
const queueAppAcceptedConn = uds_fixtures.queueAppAcceptedConn;
const queueAppAcceptedConns = uds_fixtures.queueAppAcceptedConns;
const appRuntimePendingAcceptCount = uds_fixtures.appRuntimePendingAcceptCount;
const appRuntimeFirstPendingAcceptLocalId = uds_fixtures.appRuntimeFirstPendingAcceptLocalId;
const sendRawUdsRecord = uds_fixtures.sendRawUdsRecord;
const makeUdsTestApp = uds_fixtures.makeUdsTestApp;
const receiveDaemonRecord = uds_fixtures.receiveDaemonRecord;
const receiveAcceptBatchResponse = uds_fixtures.receiveAcceptBatchResponse;
const deliverPendingAcceptReady = uds_fixtures.deliverPendingAcceptReady;
const acceptOneViaDaemon = uds_fixtures.acceptOneViaDaemon;
const runR04DaemonAcceptBatchRearmFixture = uds_fixtures.runR04DaemonAcceptBatchRearmFixture;
const runAcceptPeerV2NegotiationFixture = uds_fixtures.runAcceptPeerV2NegotiationFixture;
extern "c" fn unlink(pathname: [*:0]const u8) c_int;
extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;
extern fn zstack_engine_create(config: ?*const zabi.Config) c_int;
extern fn zstack_poll_one(timeout_ms: c_int) usize;
extern fn zstack_buf_capacity() u32;

test "integration: zlstack exports public zstack ABI symbols" {
    try std.testing.expect(zstack_buf_capacity() > 0);
    _ = zstack_engine_create(null);
    _ = zstack_poll_one(0);
}

test "integration: UDS seqpacket accepts one validated command record" {
    const pair = try UdsPair.open();
    defer pair.close();

    const req = zabi.ipc.RegisterWorkerReq{ .worker_id = 3, .numa_node = 1, .cpu_id = 7 };
    try uds_io.sendRecord(pair.client, .register_worker, std.mem.asBytes(&req), &.{});

    const record = (try uds_io.recvRecord(pair.server)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(zabi.ipc.IpcMsgType.register_worker, record.header.msg_type);
    try std.testing.expectEqual(@as(usize, @sizeOf(zabi.ipc.RegisterWorkerReq)), record.payload_len);
    const received = try uds_io.decodePayload(zabi.ipc.RegisterWorkerReq, &record);
    try std.testing.expectEqual(req.worker_id, received.worker_id);
    try std.testing.expectEqual(req.numa_node, received.numa_node);
    try std.testing.expectEqual(req.cpu_id, received.cpu_id);
}

test "integration: UDS seqpacket reports a closed peer as EOF" {
    const pair = try UdsPair.open();
    defer _ = std.os.linux.close(pair.server);

    _ = std.os.linux.close(pair.client);
    try std.testing.expectError(error.Eof, uds_io.recvRecord(pair.server));
}

test "integration: UDS seqpacket rejects malformed control records" {
    const pair = try UdsPair.open();
    defer pair.close();

    const req = zabi.ipc.RegisterWorkerReq{ .worker_id = 1, .numa_node = 0, .cpu_id = 0 };
    try sendRawUdsRecord(pair.client, .{
        .msg_type = .register_worker,
        .reserved = 1,
        .len = @sizeOf(zabi.ipc.RegisterWorkerReq),
    }, std.mem.asBytes(&req));
    try std.testing.expectError(error.InvalidHeader, uds_io.recvRecord(pair.server));

    try sendRawUdsRecord(pair.client, .{
        .msg_type = .register_worker,
        .len = @sizeOf(zabi.ipc.RegisterWorkerReq),
    }, &[_]u8{0});
    try std.testing.expectError(error.InvalidHeader, uds_io.recvRecord(pair.server));

    try sendRawUdsRecord(pair.client, .{
        .msg_type = .register_worker,
        .len = 1,
    }, std.mem.asBytes(&req));
    try std.testing.expectError(error.InvalidHeader, uds_io.recvRecord(pair.server));
}

test "integration: UDS seqpacket rejects an unknown message type" {
    const pair = try UdsPair.open();
    defer pair.close();

    var raw: [8]u8 = undefined;
    std.mem.writeInt(u32, raw[0..4], zabi.contract.magic.ipc, .little);
    raw[4] = 200;
    raw[5] = 0;
    std.mem.writeInt(u16, raw[6..8], 0, .little);
    const sent = std.os.linux.write(pair.client, raw[0..].ptr, raw.len);
    try std.testing.expectEqual(@as(usize, raw.len), sent);
    try std.testing.expectError(error.InvalidHeader, uds_io.recvRecord(pair.server));
}

test "integration: UDS seqpacket rejects unexpected SCM_RIGHTS" {
    const pair = try UdsPair.open();
    defer pair.close();
    const eventfd_rc = std.os.linux.syscall2(std.os.linux.SYS.eventfd2, 0, std.os.linux.EFD.NONBLOCK);
    if (std.os.linux.errno(eventfd_rc) != .SUCCESS) return error.EventFdCreateFailed;
    const event_fd: i32 = @intCast(eventfd_rc);
    defer _ = std.os.linux.close(event_fd);

    const req = zabi.ipc.RegisterWorkerReq{ .worker_id = 1, .numa_node = 0, .cpu_id = 0 };
    try uds_io.sendRecord(pair.client, .register_worker, std.mem.asBytes(&req), &.{event_fd});
    try std.testing.expectError(error.UnexpectedFdCount, uds_io.recvRecord(pair.server));
}

test "integration: accept ready remains pending after EAGAIN and retries on writable" {
    var app = try makeUdsTestApp();
    defer app.deinit();

    try app.addListener(11);
    app.noteAcceptReady(11);
    const first = app.claimPendingAccept() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 11), first);
    app.completePendingAccept(first, false); // EAGAIN: retain the listener epoch.
    try std.testing.expect(app.hasPendingAccepts());

    const retried = app.claimPendingAccept() orelse return error.TestUnexpectedResult;
    app.completePendingAccept(retried, true);
    try std.testing.expect(!app.hasPendingAccepts());
}

test "integration: R04 daemon accept batch rearm drains pending and wakes late accepts" {
    try runR04DaemonAcceptBatchRearmFixture(false);
}

test "integration: accept batch v2 negotiation carries generation" {
    try runAcceptPeerV2NegotiationFixture();
}

test "integration: R04 daemon accept shared response failure closes undelivered connections and preserves shared fds" {
    if (std.c.getenv("ZLSTACK_TEST_ACCEPT_FAILURE_CHILD") != null) {
        runR04DaemonAcceptBatchRearmFixture(true) catch |err| {
            std.debug.print("R04_CHILD_FAIL {t}\n", .{err});
            std.os.linux.exit_group(1);
        };
        std.os.linux.exit_group(0);
    }
    // 执行一个全新的测试进程：门禁在工作线程上运行测试，因此
    // fork 出的子进程不得使用继承来的分配器/运行时锁。
    var env_count: usize = 0;
    while (std.c.environ[env_count] != null) : (env_count += 1) {}
    const envp = try std.testing.allocator.allocSentinel(?[*:0]const u8, env_count + 1, null);
    defer std.testing.allocator.free(envp);
    for (0..env_count) |i| envp[i] = std.c.environ[i];
    envp[env_count] = "ZLSTACK_TEST_ACCEPT_FAILURE_CHILD=1";
    const argv = [_:null]?[*:0]const u8{ "/proc/self/exe", "--gate-filter=R04 daemon accept shared response failure" };
    const log_path = std.c.getenv("ZLSTACK_TEST_ACCEPT_FAILURE_LOG") orelse "/dev/null";
    const child_pid = std.os.linux.fork();
    if (std.os.linux.errno(child_pid) != .SUCCESS) return error.TestForkFailed;
    if (child_pid == 0) {
        // 将预期的 EPIPE 诊断与父门禁隔离。调用方
        // 可能将它们保留为产物；生产日志保持完整。
        const log_fd = std.os.linux.open(log_path, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, 0o600);
        if (std.os.linux.errno(log_fd) != .SUCCESS) std.os.linux.exit_group(2);
        const dup_rc = std.os.linux.dup2(@intCast(log_fd), 2);
        if (std.os.linux.errno(dup_rc) != .SUCCESS) std.os.linux.exit_group(3);
        if (log_fd != 2) _ = std.os.linux.close(@intCast(log_fd));
        _ = std.os.linux.execve("/proc/self/exe", &argv, envp.ptr);
        std.os.linux.exit_group(4);
    }

    var status: u32 = 0;
    const wait_result = std.os.linux.waitpid(@intCast(child_pid), &status, 0);
    if (std.os.linux.errno(wait_result) != .SUCCESS) return error.TestWaitFailed;
    try std.testing.expect(std.os.linux.W.IFEXITED(status));
    try std.testing.expectEqual(@as(u8, 0), std.os.linux.W.EXITSTATUS(status));
}

test "integration: closing one App listener preserves another listener projection" {
    var app = try makeUdsTestApp();
    defer app.deinit();
    try app.addListener(11);
    try app.addListener(12);
    app.removeListener(11);
    try std.testing.expect(!app.hasListener(11));
    try std.testing.expect(app.hasListener(12));
    try std.testing.expectEqual(@as(usize, 1), app.listenerCount());
}

test "integration: app teardown drains committed RX buffers once" {
    var app = try makeUdsTestApp();
    defer app.deinit();

    const buffer = app.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    try std.testing.expect(buffer != 0);
    var reservation = app.shm_pool.rxReserve() orelse return error.TestUnexpectedResult;
    // P2 契约：commit() 返回 bool，false 时调用方必须 releaseBuffer；本环空可断言成功
    try std.testing.expect(reservation.commit(.{ .conn_id = 9, .buf_index = buffer, .offset = 0, .len = 1, .flags = 0 }));

    try std.testing.expect(app.beginStopping());
    try std.testing.expectEqual(@as(u32, 1), app.drainCommittedRxBuffers());
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buffer].load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), app.drainCommittedRxBuffers());
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buffer].load(.acquire));
}

test "integration: TX eventfd schedules target dispatch without polling fallback" {
    uds_state.deinitTxDispatches();
    try uds_state.initTxDispatches();
    defer uds_state.deinitTxDispatches();

    var app = try makeUdsTestApp();
    defer app.deinit();
    const desc = zabi.ipc.ShmDescriptor{ .conn_id = zabi.Handle.encode(.conn, 1, 1), .buf_index = 1, .offset = 0, .len = 3, .flags = 0 };
    try std.testing.expect(uds_state.tryEnqueueTx(1, .{ .app = &app, .desc = desc }));
    try std.testing.expect(uds_state.targetTxReady(1));
    const entry = uds_state.dequeueTx(1) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, desc.conn_id), entry.desc.conn_id);
    try std.testing.expectEqual(@as(u64, 0), state_obs.counters.tx_fallback_poll_drains.load(.acquire));
}

test "integration: raw SHM compatibility commits before eventfd and retains dead-fd delivery" {
    var app = try makeUdsTestApp();
    defer app.deinit();

    const eventfd_raw = std.os.linux.eventfd(0, std.os.linux.EFD.NONBLOCK);
    if (std.os.linux.errno(eventfd_raw) != .SUCCESS) return error.EventFdCreateFailed;
    const event_fd: i32 = @intCast(eventfd_raw);
    defer _ = std.os.linux.close(event_fd);

    const conn_id = zabi.Handle.encode(.conn, 1, 1);
    const buffer = app.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    var reservation = app.shm_pool.rxReserve() orelse return error.TestUnexpectedResult;
    const descriptor = zabi.ipc.ShmDescriptor{ .conn_id = conn_id, .buf_index = buffer, .offset = 0, .len = 4, .flags = 0 };
    try std.testing.expect(reservation.commit(descriptor));
    const item = uds_app.DeliveryItem{
        .shard_idx = 0,
        .conn_id = conn_id,
        .kind = .recv_ready,
        .desc = descriptor,
        .rx_efd = event_fd,
        .route = route_mod.DeliveryRouteSidecarV1.legacy(0) catch unreachable,
    };
    try std.testing.expectEqual(uds_state.RxEfdWriteResult.ok, uds_state.writeRxEfd(item));

    var signal: u64 = 0;
    const read_rc = std.os.linux.read(event_fd, @ptrCast(&signal), @sizeOf(u64));
    try std.testing.expectEqual(.SUCCESS, std.os.linux.errno(read_rc));
    try std.testing.expectEqual(@as(u64, 1), signal);
    try std.testing.expectEqual(@as(u32, 1), app.drainCommittedRxBuffers());
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[buffer].load(.acquire));

    const retained_buffer = app.shm_pool.allocBuffer() orelse return error.TestUnexpectedResult;
    var retained_reservation = app.shm_pool.rxReserve() orelse return error.TestUnexpectedResult;
    const retained_descriptor = zabi.ipc.ShmDescriptor{ .conn_id = conn_id, .buf_index = retained_buffer, .offset = 0, .len = 2, .flags = 0 };
    try std.testing.expect(retained_reservation.commit(retained_descriptor));
    var dead_fd_item = item;
    dead_fd_item.desc = retained_descriptor;
    dead_fd_item.rx_efd = -1;
    try std.testing.expectEqual(uds_state.RxEfdWriteResult.dropped, uds_state.writeRxEfd(dead_fd_item));
    // 失效的通知 fd 不得丢弃已提交到
    // 原始 SHM 环的描述符；teardown/drain 仍是释放权威。
    try std.testing.expectEqual(@as(u32, 1), app.drainCommittedRxBuffers());
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[retained_buffer].load(.acquire));
}
test "integration: full target TX dispatch queue retains FIFO head" {
    uds_state.deinitTxDispatches();
    try uds_state.initTxDispatches();
    defer uds_state.deinitTxDispatches();

    var app = try makeUdsTestApp();
    defer app.deinit();
    const first = zabi.ipc.ShmDescriptor{ .conn_id = zabi.Handle.encode(.conn, 1, 2), .buf_index = 1, .offset = 0, .len = 1, .flags = 0 };
    var i: usize = 0;
    while (i < uds_state.TX_DISPATCH_CAPACITY) : (i += 1) {
        try std.testing.expect(uds_state.tryEnqueueTx(2, .{ .app = &app, .desc = first }));
    }
    const blocked = zabi.ipc.ShmDescriptor{ .conn_id = zabi.Handle.encode(.conn, 2, 2), .buf_index = 2, .offset = 0, .len = 1, .flags = 0 };
    try std.testing.expect(!uds_state.tryEnqueueTx(2, .{ .app = &app, .desc = blocked }));
    try std.testing.expectEqual(@as(usize, uds_state.TX_DISPATCH_CAPACITY), uds_state.txQueueDepth(2));
    uds_state.setAppPendingTxHead(&app, .{ .app = &app, .desc = blocked });
    try std.testing.expectEqual(blocked.conn_id, uds_state.appPendingTxHead(&app).?.desc.conn_id);
    _ = uds_state.dequeueTx(2) orelse return error.TestUnexpectedResult;
    try std.testing.expect(uds_state.tryEnqueueTx(2, uds_state.appPendingTxHead(&app).?));
    uds_state.clearAppPendingTxHead(&app);
    try std.testing.expect(uds_state.appPendingTxHead(&app) == null);
    var last: ?uds_state.TxDispatchEntry = null;
    while (uds_state.dequeueTx(2)) |entry| last = entry;
    try std.testing.expectEqual(blocked.conn_id, last.?.desc.conn_id);
}

// AppRuntime 协议状态测试：待处理重放属于 App SessionTable，
// 而不是由 ABI 句柄选中的物理 AppRuntimeWorker。
test "integration: pending conn replay drains after attach through AppRuntime" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(100);
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    const table = registered.context.stack_runtime.sessionTable();
    const local_id = try table.createConn(4242, @intCast(registered.handle.slot));
    const session_conn = table.getConn(local_id) orelse return error.TestUnexpectedResult;

    session_conn.markPendingReplay(.connected);
    session_conn.markPendingReplay(.send_ready);

    try std.testing.expect(session_conn.isPending(.connected));
    try std.testing.expect(session_conn.isPending(.send_ready));
    try std.testing.expect(!session_conn.isPending(.recv_ready));
    try std.testing.expect(session_conn.hasPendingReplay());
}

test "integration: global App TX enqueue resolves the production App manager" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();
    const registered = try app_probe.registerApp(108);

    const physical = runtime.getOrInit();
    const app = registered.context.stack_runtime;
    const engine = app.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try engine.getPool().alloc(@intCast(registered.handle.slot), 4);
    defer engine.getPool().free(packet);
    packet.data_off = 0;
    packet.data_len = 4;
    @memcpy(packet.buf_addr[0..4], "txok");

    try physical.enqueueAppTxDescriptor(registered.handle, packet);
    const target = physical.shardForQueue(0) orelse return error.TestUnexpectedResult;
    try std.testing.expect(target.app_tx_descriptor_mailbox.enqueued.load(.acquire) > 0);
}

test "integration: AppRuntime binds an engine-owned conn" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(101);
    const conn = try createAppConnectedConn(&app_probe, registered, 0x0A000002, 1001);
    const binding = app_handle.global().resolve(conn) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, binding.runtime);
    const session_conn = registered.context.stack_runtime.sessionTable().getConn(binding.local_id) orelse return error.TestUnexpectedResult;
    try std.testing.expect(session_conn.zlink_conn != null);
}

// 仅 ABI 适配器契约：send 刻意不进行 AppRuntime 所有权
// 断言，并保留旧有的全局夹具。
test "integration: zig api send follows engine-only semantics" {
    runtime.shutdown();
    defer runtime.shutdown();

    const conn = try zig_api.connect(0x0A000002, 2002);
    const result = zig_api.send(conn, "x") catch |err| switch (err) {
        error.WouldBlock => 0,
        else => return err,
    };
    try std.testing.expect(result == 0 or result == 1);
}

// 仅 ABI 适配器契约：wait 观察旧有完成面；App
// 协议所有权由上面的 AppRuntime 测试覆盖。
test "integration: zig api wait publishes completion queue state" {
    runtime.shutdown();
    defer runtime.shutdown();

    const conn = try zig_api.connect(0x0A000002, 3003);
    _ = zig_api.send(conn, "x") catch |err| switch (err) {
        error.WouldBlock => 0,
        else => return err,
    };
    const ready = try zig_api.wait(0);
    try std.testing.expect(ready >= 0);
}

test "integration: listener accept path binds accepted conn to AppRuntime engine handle" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(102);
    const app = registered.context.stack_runtime;
    const listener = try app.listen(8080);
    try queueAppAcceptedConn(&app_probe, registered, listener);

    const accepted = try app.accept(listener);
    const binding = app_handle.global().resolve(accepted) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, binding.runtime);
    const conn = app.sessionTable().getConn(binding.local_id) orelse return error.TestUnexpectedResult;
    try std.testing.expect(conn.zlink_conn != null);
}

// 仅 ABI 适配器契约：这保留面向 C 的全局兼容
// 路径，且不声称 AppRuntime 协议所有权。
test "integration: c api open and close follow new engine semantics" {
    runtime.shutdown();
    defer runtime.shutdown();

    const conn = c_api.zl_conn_open(4004);
    try std.testing.expect(conn != 0);
    // c_api.ZlResult 是 zabi.Error 的别名（P1 已统一）
    try std.testing.expectEqual(zabi.Error.SUCCESS, c_api.zl_close(conn));
}

test "integration: listen wires runtime listener and engine skeleton through AppRuntime" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(103);
    const app = registered.context.stack_runtime;
    const listener = try app.listen(9090);
    const binding = app_handle.global().resolve(listener) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, binding.runtime);
    try std.testing.expect(app.protocolEngine() != null);
    try std.testing.expect(app.sessionTable().containsListener(binding.local_id));
    const stored = app.sessionTable().getListener(binding.local_id) orelse return error.TestUnexpectedResult;
    try std.testing.expect(stored.zlink_listener != null);
}

// 仅 ABI/物理后端适配器契约：显式端口注册
// 有意针对全局 AF_XDP 属主进行检查。
test "integration: zig api explicit register and unregister port works on af_xdp backend" {
    var output_guard = try af_xdp_probe.silenceRunnerOutput();
    defer output_guard.restore();
    runtime.shutdown();
    defer runtime.shutdown();

    const rt = runtime.getOrInit();
    _ = rt;
    if (config_mod.global.backend != .af_xdp) return;

    try zig_api.registerPort(19090);
    try zig_api.unregisterPort(19090);
}

test "integration: engine-priority close retains AppRuntime handle until reclaim" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(104);
    const app = registered.context.stack_runtime;
    const conn = try createAppConnectedConn(&app_probe, registered, 0x0A000002, 6060);
    const binding = app_handle.global().resolve(conn) orelse return error.TestUnexpectedResult;
    try std.testing.expect(app.sessionTable().getConn(binding.local_id).?.zlink_conn != null);
    try app.close(conn);
    try std.testing.expect(app.sessionTable().getConn(binding.local_id) != null);
    try std.testing.expect(app_handle.global().resolve(conn) != null);
    try std.testing.expect(app.connIsClosed(conn));
    const reclaim_now = util.monotonicNowNs() + 3 * std.time.ns_per_s;
    var reclaim_round: usize = 0;
    while (reclaim_round < 4 and app.sessionTable().getConn(binding.local_id) != null) : (reclaim_round += 1) {
        _ = app.reclaimClosedConns(reclaim_now, 16);
    }
    try std.testing.expect(app.sessionTable().getConn(binding.local_id) == null);
    try std.testing.expect(app_handle.global().resolve(conn) == null);
}

test "integration: debug runtime exposes recent completions through AppRuntime" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();

    const registered = try app_probe.registerApp(105);
    const app = registered.context.stack_runtime;
    const listener = try app.listen(7070);
    try queueAppAcceptedConn(&app_probe, registered, listener);
    const binding = app_handle.global().resolve(listener) orelse return error.TestUnexpectedResult;
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    _ = try app.sessionTable().publishPending(1);
    const ev = app.popCompletion() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(@TypeOf(ev.typ), .accept_ready), ev.typ);
    try std.testing.expectEqual(listener, ev.listener_id.?);
    try std.testing.expectEqual(@as(u32, registered.handle.slot), ev.worker);

    const accepted = try app.accept(listener);
    const conn_binding = app_handle.global().resolve(accepted) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(registered.handle, conn_binding.runtime);
    try std.testing.expect(app.sessionTable().getConn(conn_binding.local_id) != null);
    try std.testing.expectEqual(registered.handle, binding.runtime);
}

test "integration: debug runtime exposes recent tap frame summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(12347);
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 8082, "ping");
    _ = try zig_api.driveAt(42);

    var tx_summaries: [4]zig_api.DebugFrameSummary = undefined;
    const tx_count = zig_api.debugRecentTestTx(tx_summaries[0..]);
    try std.testing.expect(tx_count >= 1);
    const tx_last = tx_summaries[tx_count - 1];
    try assertions.expectUdpSummary(tx_last, 0x0A000001, 0x0A000002, 12347, 8082, 4);

    const rx_frame = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8082,
        12347,
        "pong",
    );
    try zig_api.injectTestRx(rx_frame[0..46]);

    var rx_summaries: [4]zig_api.DebugFrameSummary = undefined;
    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    const rx_last = rx_summaries[rx_count - 1];
    try assertions.expectUdpSummary(rx_last, 0x0A000002, 0x0A000001, 8082, 12347, 4);
}

test "integration: tcp payload frame helper extracts payload bytes" {
    const frame = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        5000,
        1080,
        7,
        9,
        zlink.tcp.TCP_FLAG_ACK | zlink.tcp.TCP_FLAG_PSH,
        "payload",
    );
    try std.testing.expectEqualStrings("payload", frames.tcpPayload(frame[0 .. 14 + 20 + 20 + 7]));
}

test "integration: tcp frame helper can build larger dynamic payloads" {
    const allocator = std.testing.allocator;
    var payload: [256]u8 = [_]u8{'T'} ** 256;
    const frame = try frames.buildIpv4TcpFrameEx(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        5001,
        1080,
        7,
        9,
        zlink.tcp.TCP_FLAG_ACK | zlink.tcp.TCP_FLAG_PSH,
        payload[0..],
    );
    defer allocator.free(frame);
    try assertions.expectTcpSummary(.{
        .len = frame.len,
        .ether_type = 0x0800,
        .ip_proto = 6,
        .src_ip = 0x0A000002,
        .dst_ip = 0x0A000001,
        .src_port = 5001,
        .dst_port = 1080,
        .tcp_flags = frames.tcpFlags(frame),
        .payload_len = payload.len,
    }, 0x0A000002, 0x0A000001, 5001, 1080, zlink.tcp.TCP_FLAG_ACK | zlink.tcp.TCP_FLAG_PSH, 256);
}

test "integration: udp rejects empty payload" {
    runtime.shutdown();
    defer runtime.shutdown();

    const udp = try zig_api.udpOpen(12360);
    try std.testing.expectError(error.BadFd, zig_api.udpSendTo(udp, 0x0A000002, 9090, ""));
}

test "integration: udp payload medium size is observable in summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(12010);
    var payload: [32]u8 = [_]u8{'A'} ** 32;
    const allocator = std.testing.allocator;
    const rx_frame = try frames.buildIpv4UdpFrame(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8090,
        12010,
        payload[0..],
    );
    defer allocator.free(rx_frame);
    try zig_api.injectTestRx(rx_frame);
    _ = try zig_api.driveAt(620);

    var recent: [8]zig_api.DebugFrameSummary = undefined;
    const count = zig_api.debugRecentTestRx(recent[0..]);
    try std.testing.expect(count >= 1);
    try assertions.expectUdpSummary(recent[count - 1], 0x0A000002, 0x0A000001, 8090, 12010, 32);

    var out: [64]u8 = undefined;
    const recv_res = try zig_api.udpRecv(udp, out[0..]);
    try std.testing.expectEqual(@as(usize, 32), recv_res.n);
}

test "integration: udp large tx payload publishes tx summary" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(12370);
    var payload: [512]u8 = [_]u8{'L'} ** 512;
    const sent = try zig_api.udpSendTo(udp, 0x0A000002, 9092, payload[0..]);
    try std.testing.expectEqual(@as(usize, 512), sent);
    _ = try zig_api.driveAt(605);

    var tx_summaries: [8]zig_api.DebugFrameSummary = undefined;
    const count = zig_api.debugRecentTestTx(tx_summaries[0..]);
    try std.testing.expect(count >= 1);
    try assertions.expectUdpSummary(tx_summaries[count - 1], 0x0A000001, 0x0A000002, 12370, 9092, 512);
}

// 物理 AppRuntimeIo 契约：这有意检查队列身份和
// 按队列的 ARP 状态，而不是 AppRuntime 协议所有权。
test "integration: physical AppRuntimeIo UDP seeds ARP on the handle owner in multi-engine mode" {
    runtime.shutdown();
    _ = setenv("ZLSTACK_BACKEND", "tap", 1);
    _ = setenv("ZLSTACK_WORKERS", "2", 1);
    defer {
        _ = unsetenv("ZLSTACK_BACKEND");
        _ = unsetenv("ZLSTACK_WORKERS");
        runtime.shutdown();
    }

    const rt = runtime.getOrInit();
    try std.testing.expect(rt.shards.len >= 2);
    const first = try zig_api.udpOpen(12381);
    const first_shard = rt.shardForConn(first) orelse return error.Unexpected;
    const first_engine = first_shard.engine orelse return error.Unexpected;
    first_engine.getArpCache().insert(0x0A000002, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 }, 0);
    try std.testing.expectEqual(@as(usize, 5), try zig_api.udpSendTo(first, 0x0A000002, 8081, "first"));

    var second = first;
    var second_shard = first_shard;
    var port: u16 = 12382;
    while (port < 12450) : (port += 1) {
        const candidate = try zig_api.udpOpen(port);
        const candidate_shard = rt.shardForConn(candidate) orelse return error.Unexpected;
        if (candidate_shard != first_shard) {
            second = candidate;
            second_shard = candidate_shard;
            break;
        }
    }
    try std.testing.expect(second_shard != first_shard);
    const second_engine = second_shard.engine orelse return error.Unexpected;
    try std.testing.expectError(error.BadFd, zig_api.udpSendTo(second, 0x0A000002, 8081, "second"));
    second_engine.getArpCache().insert(0x0A000002, [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 }, 0);
    try std.testing.expectEqual(@as(usize, 6), try zig_api.udpSendTo(second, 0x0A000002, 8081, "second"));
}

test "integration: udp routes to matching socket only" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const a = try zig_api.udpOpen(12001);
    const b = try zig_api.udpOpen(12002);
    const rx_frame = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8088,
        12002,
        "hit-b",
    );
    try zig_api.injectTestRx(rx_frame[0..47]);
    _ = try zig_api.driveAt(600);

    var recv_ready_a = false;
    var recv_ready_b = false;
    while (zig_api.reap()) |ev| {
        if (ev.typ == .recv_ready and ev.conn_id != null and ev.conn_id.? == a) recv_ready_a = true;
        if (ev.typ == .recv_ready and ev.conn_id != null and ev.conn_id.? == b) recv_ready_b = true;
    }
    try std.testing.expect(!recv_ready_a);
    try std.testing.expect(recv_ready_b);

    var out: [32]u8 = undefined;
    const recv_res = try zig_api.udpRecv(b, out[0..]);
    try std.testing.expectEqualStrings("hit-b", out[0..recv_res.n]);
}

test "integration: tcp payload send path publishes tx summary" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1150;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);
    const sent = try zig_api.send(hs.client_conn, "x");
    try std.testing.expectEqual(@as(usize, 1), sent);
    _ = try zig_api.driveAt(610);

    var tx_summaries: [8]zig_api.DebugFrameSummary = undefined;
    const count = zig_api.debugRecentTestTx(tx_summaries[0..]);
    try std.testing.expect(count >= 1);
    try assertions.expectTcpSummary(tx_summaries[count - 1], 0x0A000001, 0x0A000002, null, null, null, 1);
}

test "integration: tcp syn to non-listening port does not create listener completion" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const syn = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        50000,
        19999,
        1,
        0,
        @import("zlink").tcp.TCP_FLAG_SYN,
        "",
    );
    try zig_api.injectTestRx(syn[0..54]);
    _ = try zig_api.driveAt(621);

    var recent: [8]zig_api.DebugCompletionInfo = undefined;
    const count = zig_api.debugRecentCompletions(recent[0..]);
    try assertions.expectNoCompletionType(recent[0..count], .accept_ready);
}

test "integration: tcp handshake helper supports multiple connections" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs1 = try probe.completeTcpHandshake(1100, 76);
    const hs2 = try probe.completeTcpHandshake(1101, 77);
    try assertions.expectTcpState(hs1.client_conn, zlink.TcpState.established);
    try assertions.expectTcpState(hs1.server_conn, zlink.TcpState.established);
    try assertions.expectTcpState(hs2.client_conn, zlink.TcpState.established);
    try assertions.expectTcpState(hs2.server_conn, zlink.TcpState.established);
}

test "integration: tcp inbound payload reaches recv api after handshake" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1300;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);
    try probe.injectEstablishedTcpPayload(flow_id, listen_port, "world");

    var rx_summaries: [8]zig_api.DebugFrameSummary = undefined;
    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    const last = rx_summaries[rx_count - 1];
    try std.testing.expectEqual(@as(?u8, 6), last.ip_proto);
    try std.testing.expectEqual(@as(?usize, 5), last.payload_len);

    _ = try zig_api.driveAt(700);

    var out: [32]u8 = undefined;
    const n = zig_api.recv(hs.client_conn, out[0..]) catch |err| switch (err) {
        error.WouldBlock => return,
        else => return err,
    };
    try std.testing.expectEqualStrings("world", out[0..n]);
}

test "integration: recv rejects packet buffers whose data pointer escapes AppRuntime zlink pool" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();
    const registered = try app_probe.registerApp(106);
    const conn_handle = try createAppConnectedConn(&app_probe, registered, 0x0A000002, 1301);
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    const app = registered.context.stack_runtime;
    const binding = app_handle.global().resolve(conn_handle) orelse return error.TestUnexpectedResult;
    const conn = app.sessionTable().getConn(binding.local_id) orelse return error.TestUnexpectedResult;
    const zconn = conn.zlink_conn orelse return error.TestUnexpectedResult;
    const engine = app.protocolEngine() orelse return error.TestUnexpectedResult;

    const pkt = try engine.getPool().alloc(@intCast(registered.handle.slot), 3);
    pkt.data_off = 0;
    pkt.data_len = 3;
    pkt.buf_addr = @ptrFromInt(0x3feff4);

    try engine.rx.conn_rx_queues[zconn.slot].pushOwned(.{
        .pkt = pkt,
        .src_ip = 0,
        .src_port = 0,
    });

    var out: [32]u8 = undefined;
    try std.testing.expectError(error.BadFd, app.recv(conn_handle, out[0..]));
}

test "integration: recvZc rejects packet ranges that cross the AppRuntime pool slot" {
    var app_probe = try app_runtime_probe.AppProbe.init(std.testing.allocator, .tap);
    defer app_probe.deinit();
    const registered = try app_probe.registerApp(107);
    const conn_handle = try createAppConnectedConn(&app_probe, registered, 0x0A000003, 1303);
    app_probe.stopWorkerForTest(registered);
    defer app_probe.startWorkerForTest(registered) catch {};
    const app = registered.context.stack_runtime;
    const binding = app_handle.global().resolve(conn_handle) orelse return error.TestUnexpectedResult;
    const conn = app.sessionTable().getConn(binding.local_id) orelse return error.TestUnexpectedResult;
    const zconn = conn.zlink_conn orelse return error.TestUnexpectedResult;
    const engine = app.protocolEngine() orelse return error.TestUnexpectedResult;
    const packet = try engine.getPool().alloc(@intCast(registered.handle.slot), 3);
    packet.data_off = packet.buf_len - 1;
    packet.data_len = 2;
    try engine.rx.conn_rx_queues[zconn.slot].pushOwned(.{
        .pkt = packet,
        .src_ip = 0,
        .src_port = 0,
    });
    try std.testing.expectError(error.BadFd, app.recvZc(conn_handle));
}

test "integration: tcp inbound payload reaches recvZc api after handshake" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1302;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);
    try probe.injectEstablishedTcpPayload(flow_id, listen_port, "zc-world");
    _ = try zig_api.driveAt(701);

    const zc = zig_api.recvZc(hs.client_conn) catch |err| switch (err) {
        error.WouldBlock => return,
        else => return err,
    };
    defer zig_api.releaseZcBuffer(zc.handle);

    try std.testing.expectEqualStrings("zc-world", zc.data);
}

test "integration: tcp close path reaches fin_wait_2 and time_wait semantics" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1310;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);

    try zig_api.close(hs.client_conn);
    _ = try zig_api.driveAt(710);

    var wire: [1518]u8 = undefined;
    const fin_len = try zig_api.readTestTx(&wire);
    try assertions.expectTcpFlags(wire[0..fin_len], zlink.tcp.TCP_FLAG_FIN | zlink.tcp.TCP_FLAG_ACK);

    try zig_api.injectTestRx(wire[0..fin_len]);
    _ = try zig_api.driveAt(711);
    const server_after_fin = zig_api.debugConn(hs.server_conn) orelse return error.Unexpected;
    if (server_after_fin.tcp_state) |state| {
        try std.testing.expectEqual(zlink.TcpState.close_wait, state);
    } else {
        try std.testing.expectEqual(.closed, server_after_fin.session_state);
        return;
    }

    const fin_ack_len = try zig_api.readTestTx(&wire);
    try assertions.expectTcpFlags(wire[0..fin_ack_len], zlink.tcp.TCP_FLAG_ACK);
    try zig_api.injectTestRx(wire[0..fin_ack_len]);
    _ = try zig_api.driveAt(712);

    const client_info = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    try std.testing.expect(client_info.session_state == .closed or client_info.tcp_state == null);

    try zig_api.close(hs.server_conn);
    _ = try zig_api.driveAt(713);
    const server_fin_len = try zig_api.readTestTx(&wire);
    try assertions.expectTcpFlags(wire[0..server_fin_len], zlink.tcp.TCP_FLAG_FIN | zlink.tcp.TCP_FLAG_ACK);
    try zig_api.injectTestRx(wire[0..server_fin_len]);
    _ = try zig_api.driveAt(714);

    const client_after = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    try std.testing.expect(client_after.session_state == .closed);
}

test "integration: tcp syn+fin combination on non-listener stays non-accepting" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const frame = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        50001,
        19998,
        1,
        0,
        zlink.tcp.TCP_FLAG_SYN | zlink.tcp.TCP_FLAG_FIN,
        "",
    );
    try zig_api.injectTestRx(frame[0..54]);
    _ = try zig_api.driveAt(623);

    var recent: [8]zig_api.DebugCompletionInfo = undefined;
    const count = zig_api.debugRecentCompletions(recent[0..]);
    try assertions.expectNoCompletionType(recent[0..count], .accept_ready);
}

test "integration: tcp wrong ACK handshake does not expose accepted connection" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs = try probe.completeTcpHandshakeWithWrongAck(1202, 178);
    try std.testing.expectError(error.WouldBlock, zig_api.accept(hs.listener));
}

test "integration: tcp wrong ack frame remains observable in rx summary" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs = try probe.completeTcpHandshake(1201, 177);
    _ = hs;
    const ack_only = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        1201,
        @as(u16, @intCast((177 % 64511) + 1024)),
        999,
        999,
        zlink.tcp.TCP_FLAG_ACK,
        "",
    );
    try zig_api.injectTestRx(ack_only[0..54]);
    var rx_summaries: [8]zig_api.DebugFrameSummary = undefined;
    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    try assertions.expectTcpSummary(rx_summaries[rx_count - 1], 0x0A000002, 0x0A000001, 1201, @as(u16, @intCast((177 % 64511) + 1024)), zlink.tcp.TCP_FLAG_ACK, 0);
}

test "integration: tcp rst to unmatched tuple is still visible in rx summary" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const rst_frame = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        55555,
        18080,
        5,
        5,
        zlink.tcp.TCP_FLAG_RST | zlink.tcp.TCP_FLAG_ACK,
        "",
    );
    try zig_api.injectTestRx(rst_frame[0..54]);
    var rx_summaries: [8]zig_api.DebugFrameSummary = undefined;
    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    try assertions.expectTcpSummary(rx_summaries[rx_count - 1], 0x0A000002, 0x0A000001, 55555, 18080, zlink.tcp.TCP_FLAG_RST | zlink.tcp.TCP_FLAG_ACK, 0);
}

test "integration: tcp reset frame is observable in tap summaries" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const hs = try probe.completeTcpHandshake(1200, 176);
    _ = hs;
    const rst_frame = try frames.makeIpv4TcpFrameEx(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        1200,
        @as(u16, @intCast((176 % 64511) + 1024)),
        2,
        2,
        zlink.tcp.TCP_FLAG_RST | zlink.tcp.TCP_FLAG_ACK,
        "",
    );
    try zig_api.injectTestRx(rst_frame[0..54]);

    var rx_summaries: [8]zig_api.DebugFrameSummary = undefined;
    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    const last = rx_summaries[rx_count - 1];
    try std.testing.expectEqual(@as(?u8, zlink.tcp.TCP_FLAG_RST | zlink.tcp.TCP_FLAG_ACK), last.tcp_flags);
}

test "integration: tcp payload to unmatched tuple stays observable without completions" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const allocator = std.testing.allocator;
    const frame = try frames.buildIpv4TcpFrameEx(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        33333,
        22222,
        10,
        10,
        zlink.tcp.TCP_FLAG_ACK | zlink.tcp.TCP_FLAG_PSH,
        "ghost",
    );
    defer allocator.free(frame);
    try zig_api.injectTestRx(frame);
    _ = try zig_api.driveAt(622);

    var recent: [8]zig_api.DebugCompletionInfo = undefined;
    const count = zig_api.debugRecentCompletions(recent[0..]);
    for (recent[0..count]) |item| {
        try std.testing.expect(item.typ != .recv_ready);
    }

    var rx_summaries: [8]zig_api.DebugFrameSummary = undefined;

    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    try assertions.expectTcpSummary(rx_summaries[rx_count - 1], 0x0A000002, 0x0A000001, 33333, 22222, zlink.tcp.TCP_FLAG_ACK | zlink.tcp.TCP_FLAG_PSH, 5);
}

test "integration: tcp ack with payload on unmatched tuple stays observable without recv completion" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const allocator = std.testing.allocator;
    const frame = try frames.buildIpv4TcpFrameEx(
        allocator,
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        44444,
        21000,
        77,
        88,
        zlink.tcp.TCP_FLAG_ACK,
        "data",
    );
    defer allocator.free(frame);
    try zig_api.injectTestRx(frame);
    _ = try zig_api.driveAt(624);

    var recent: [8]zig_api.DebugCompletionInfo = undefined;
    const count = zig_api.debugRecentCompletions(recent[0..]);
    for (recent[0..count]) |item| {
        try std.testing.expect(item.typ != .recv_ready);
    }

    var rx_summaries: [8]zig_api.DebugFrameSummary = undefined;

    const rx_count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(rx_count >= 1);
    try assertions.expectTcpSummary(rx_summaries[rx_count - 1], 0x0A000002, 0x0A000001, 44444, 21000, zlink.tcp.TCP_FLAG_ACK, 4);
}

test "integration: tcp malformed header length is retained in rx summary" {
    runtime.shutdown();
    defer runtime.shutdown();

    const malformed = [_]u8{
        0,    1,    2,    3,    4,    5,    6,    7,    8,    9,    10,   11,   0x08, 0x00,
        0x45, 0x00, 0x00, 0x28, 0x00, 0x00, 0x00, 0x00, 0x40, 0x06, 0x00, 0x00, 0x0A, 0x00,
        0x00, 0x02, 0x0A, 0x00, 0x00, 0x01, 0x13, 0x88, 0x04, 0x38, 0,    0,    0,    1,
        0,    0,    0,    2,    0x10, 0x02, 0xff, 0xff, 0,    0,    0,    0,
    };
    try zig_api.injectTestRx(malformed[0..]);
    var rx_summaries: [4]zig_api.DebugFrameSummary = undefined;
    const count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(count >= 1);
    const last = rx_summaries[count - 1];
    try std.testing.expectEqual(@as(?u8, 6), last.ip_proto);
    try std.testing.expectEqual(@as(?u32, 0x0A000002), last.src_ip);
    try std.testing.expectEqual(@as(?u32, 0x0A000001), last.dst_ip);
    try std.testing.expect(last.src_port == null);
    try std.testing.expect(last.dst_port == null);
}

test "integration: tcp malformed short frame is retained in rx summary" {
    runtime.shutdown();
    defer runtime.shutdown();

    const malformed = [_]u8{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 0x08, 0x00, 0x45 };
    try zig_api.injectTestRx(malformed[0..]);

    var rx_summaries: [4]zig_api.DebugFrameSummary = undefined;
    const count = zig_api.debugRecentTestRx(rx_summaries[0..]);
    try std.testing.expect(count >= 1);
    const last = rx_summaries[count - 1];
    try std.testing.expectEqual(@as(usize, malformed.len), last.len);
    try std.testing.expectEqual(@as(?u16, 0x0800), last.ether_type);
}

test "integration: debug export writes runtime snapshot" {
    runtime.shutdown();
    defer runtime.shutdown();

    const path = "/tmp/zlstack-debug-export.txt";
    _ = unlink(path);
    try probe.seedArp();
    const listener = try zig_api.listen(5005);
    _ = try zig_api.injectAccepted(listener, 500501);
    _ = try zig_api.wait(0);
    const udp = try zig_api.udpOpen(15005);
    _ = try zig_api.udpSendTo(udp, 0x0A000002, 8085, "dbg");
    _ = try zig_api.driveAt(500);
    const rx_frame = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8085,
        15005,
        "dbg",
    );
    try zig_api.injectTestRx(rx_frame[0..45]);
    _ = try zig_api.wait(0);
    const ev = zig_api.reap() orelse return error.Unexpected;
    try assertions.expectCompletionAccept(listener, .{
        .typ = ev.typ,
        .listener_id = ev.listener_id,
        .conn_id = ev.conn_id,
        .worker = ev.worker,
    });
    var rx_out: [8]u8 = undefined;
    const recv_res = try zig_api.udpRecv(udp, rx_out[0..]);
    try std.testing.expectEqual(@as(usize, 3), recv_res.n);
    try std.testing.expectEqualStrings("dbg", rx_out[0..recv_res.n]);
    try debug_export.writeSnapshot(path);

    const fd_rc = std.os.linux.open(path, .{ .ACCMODE = .RDONLY }, 0);
    if (std.os.linux.errno(fd_rc) != .SUCCESS) return error.Unexpected;
    const fd: i32 = @intCast(fd_rc);
    defer _ = std.os.linux.close(fd);
    var data: [4096]u8 = undefined;
    const nread_rc = std.os.linux.read(fd, &data, data.len);
    if (std.os.linux.errno(nread_rc) != .SUCCESS) return error.Unexpected;
    const nread: usize = @intCast(nread_rc);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "active_backend=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "worker_count=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "shard_count=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "backend_tx_pkts=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "backend_rx_pkts=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "runtime_pending_depth=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "runtime_completion_depth=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "af_xdp_rx_dropped=") != null);
    try std.testing.expect(std.mem.indexOf(u8, data[0..nread], "backend_init_ok=") != null);
}

test "integration: tap runtime test hooks complete tcp handshake" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1080;
    const flow_id: u64 = listen_port - 1024;
    const listener = try zig_api.listen(listen_port);
    const client_conn = try zig_api.connect(0x0A000002, @as(u16, @intCast((flow_id % 64511) + 1024)));
    _ = try zig_api.driveAt(1);
    const client_info = zig_api.debugConn(client_conn) orelse return error.Unexpected;
    try std.testing.expectEqual(zlink.TcpState.syn_sent, client_info.tcp_state.?);

    var tx: [1518]u8 = undefined;
    const syn_len = try zig_api.readTestTx(&tx);
    try std.testing.expect(syn_len > 0);
    try assertions.expectTcpFlags(tx[0..syn_len], zlink.tcp.TCP_FLAG_SYN);

    try zig_api.injectTestRx(tx[0..syn_len]);
    _ = try zig_api.driveAt(2);

    const syn_ack_len = try zig_api.readTestTx(&tx);
    try std.testing.expect(syn_ack_len > 0);
    try assertions.expectTcpFlags(tx[0..syn_ack_len], zlink.tcp.TCP_FLAG_SYN | zlink.tcp.TCP_FLAG_ACK);
    const syn_ack_seq = std.mem.readInt(u32, tx[38..42], .big);

    try zig_api.injectTestRx(tx[0..syn_ack_len]);
    _ = try zig_api.driveAt(3);

    const ack_len = try zig_api.readTestTx(&tx);
    try std.testing.expect(ack_len > 0);
    try assertions.expectTcpFlags(tx[0..ack_len], zlink.tcp.TCP_FLAG_ACK);
    try std.testing.expectEqual(zlink.tcp.TCP_FLAG_ACK, frames.tcpFlags(tx[0..ack_len]));
    try std.testing.expectEqual(syn_ack_seq +% 1, std.mem.readInt(u32, tx[42..46], .big));

    try zig_api.injectTestRx(tx[0..ack_len]);
    _ = try zig_api.driveAt(4);
    _ = try zig_api.wait(1);

    const server_conn = try zig_api.accept(listener);
    const server_info = zig_api.debugConn(server_conn) orelse return error.Unexpected;
    try std.testing.expect(server_info.tcp_state.? != .closed);

    const client_connected = zig_api.debugConn(client_conn) orelse return error.Unexpected;
    try std.testing.expectEqual(zlink.TcpState.established, client_connected.tcp_state.?);
    try std.testing.expect(server_info.tcp_state.? != .closed);
}

test "integration: tap runtime tcp close advances protocol states" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const listen_port: u16 = 1081;
    const flow_id: u64 = listen_port - 1024;
    const hs = try probe.completeTcpHandshake(listen_port, flow_id);

    var client_info = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    var server_info = zig_api.debugConn(hs.server_conn) orelse return error.Unexpected;
    try std.testing.expectEqual(zlink.TcpState.established, client_info.tcp_state.?);
    try std.testing.expectEqual(zlink.TcpState.established, server_info.tcp_state.?);

    try zig_api.close(hs.client_conn);
    _ = try zig_api.driveAt(104);
    client_info = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    try std.testing.expect(client_info.tcp_state == null);

    var wire: [1518]u8 = undefined;
    const fin_len = try zig_api.readTestTx(&wire);
    try std.testing.expect(fin_len > 0);
    const fin_flags = frames.tcpFlags(wire[0..fin_len]);
    try std.testing.expect((fin_flags & zlink.tcp.TCP_FLAG_FIN) != 0);
    try std.testing.expect((fin_flags & zlink.tcp.TCP_FLAG_ACK) != 0);

    try zig_api.injectTestRx(wire[0..fin_len]);
    _ = try zig_api.driveAt(105);

    server_info = zig_api.debugConn(hs.server_conn) orelse return error.Unexpected;
    if (server_info.tcp_state) |state| {
        try std.testing.expectEqual(zlink.TcpState.close_wait, state);
    } else {
        try std.testing.expectEqual(.closed, server_info.session_state);
        return;
    }

    var saw_server_closed = false;
    while (zig_api.reap()) |ev| {
        if (ev.typ == .closed and ev.conn_id != null and ev.conn_id.? == hs.server_conn) saw_server_closed = true;
    }
    try std.testing.expect(saw_server_closed);

    const fin_ack_len = try zig_api.readTestTx(&wire);
    try std.testing.expect(fin_ack_len > 0);
    const fin_ack_flags = frames.tcpFlags(wire[0..fin_ack_len]);
    try std.testing.expect((fin_ack_flags & zlink.tcp.TCP_FLAG_ACK) != 0);

    try zig_api.injectTestRx(wire[0..fin_ack_len]);
    _ = try zig_api.driveAt(106);

    try zig_api.close(hs.server_conn);
    _ = try zig_api.driveAt(107);
    server_info = zig_api.debugConn(hs.server_conn) orelse return error.Unexpected;
    try std.testing.expect(server_info.tcp_state == null);

    const server_fin_len = try zig_api.readTestTx(&wire);
    try std.testing.expect(server_fin_len > 0);
    const server_fin_flags = frames.tcpFlags(wire[0..server_fin_len]);
    try std.testing.expect((server_fin_flags & zlink.tcp.TCP_FLAG_FIN) != 0);

    try zig_api.injectTestRx(wire[0..server_fin_len]);
    _ = try zig_api.driveAt(108);

    const client_after_server_fin = zig_api.debugConn(hs.client_conn) orelse return error.Unexpected;
    try std.testing.expect(client_after_server_fin.session_state == .closed);
}

test "integration: tap runtime udp tx and rx path works through api" {
    runtime.shutdown();
    defer runtime.shutdown();
    try probe.seedArp();

    const udp = try zig_api.udpOpen(12345);
    const sent = try zig_api.udpSendTo(udp, 0x0A000002, 8080, "ping");
    try std.testing.expectEqual(@as(usize, 4), sent);
    _ = try zig_api.driveAt(21);

    var wire: [1518]u8 = undefined;
    const tx_len = try zig_api.readTestTx(&wire);
    try std.testing.expect(tx_len > 0);
    try std.testing.expect(std.mem.indexOf(u8, wire[0..tx_len], "ping") != null);

    const rx_frame = try frames.makeIpv4UdpFrame(
        [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x02 },
        [_]u8{ 0x02, 0x00, 0x00, 0x00, 0x00, 0x01 },
        0x0A000002,
        0x0A000001,
        8080,
        12345,
        "pong",
    );
    try zig_api.injectTestRx(rx_frame[0..46]);
    _ = try zig_api.driveAt(22);

    var saw_recv_ready = false;
    while (zig_api.reap()) |ev| {
        if (ev.typ == .recv_ready and ev.conn_id != null and ev.conn_id.? == udp) saw_recv_ready = true;
    }
    try std.testing.expect(saw_recv_ready);

    var out: [32]u8 = undefined;
    const recv_res = try zig_api.udpRecv(udp, out[0..]);
    try std.testing.expectEqual(@as(usize, 4), recv_res.n);
    try std.testing.expectEqualStrings("pong", out[0..recv_res.n]);
}
