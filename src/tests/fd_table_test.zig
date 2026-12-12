//! Session 表（文件描述符表）单元测试模块
//! 验证 SessionTable 的创建连接/监听器、唯一性检查、
//! 查询无效 ID、销毁连接等核心功能。

const std = @import("std");
const session = @import("../core/session.zig");
const runtime = @import("../runtime/core/init.zig");
const conn_mod = @import("../core/conn.zig");
const zabi = @import("zlstack_abi");
const ShmDescriptor = zabi.ipc.ShmDescriptor;
const route_mod = @import("../ipc/uds/delivery_route.zig");

// 验证初始化后表为空
test "fd_table: SessionTable init creates empty table" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    try std.testing.expectEqual(@as(usize, 0), table.countConns());
    try std.testing.expectEqual(@as(usize, 0), table.countListeners());
}

test "fd_table: SessionTable createConn returns unique ids" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn1 = try table.createConn(100, 0);
    const conn2 = try table.createConn(200, 1);
    const conn3 = try table.createConn(300, 2);

    try std.testing.expect(conn1 != conn2);
    try std.testing.expect(conn2 != conn3);
    try std.testing.expect(conn1 != conn3);

    try std.testing.expect(table.containsConn(conn1));
    try std.testing.expect(table.containsConn(conn2));
    try std.testing.expect(table.containsConn(conn3));
}

test "fd_table: SessionTable createListener returns unique ids" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const listener1 = try table.createListener(8080, 0);
    const listener2 = try table.createListener(8081, 1);
    const listener3 = try table.createListener(8082, 2);

    try std.testing.expect(listener1 != listener2);
    try std.testing.expect(listener2 != listener3);
    try std.testing.expect(listener1 != listener3);

    try std.testing.expect(table.containsListener(listener1));
    try std.testing.expect(table.containsListener(listener2));
    try std.testing.expect(table.containsListener(listener3));
}

test "fd_table: SessionTable getConn returns null for invalid id" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn = table.getConn(99999);
    try std.testing.expect(conn == null);
}

test "fd_table: SessionTable getListener returns null for invalid id" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const listener = table.getListener(99999);
    try std.testing.expect(listener == null);
}

test "fd_table: SessionTable destroyConn removes connection" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn_id = try table.createConn(100, 0);
    try std.testing.expect(table.containsConn(conn_id));

    table.notePendingReplay(conn_id, .send_ready);
    try std.testing.expect(table.getConn(conn_id).?.hasPendingReplay());

    table.destroyConn(conn_id);
    try std.testing.expect(!table.containsConn(conn_id));
}

test "fd_table: control replay remains pending until stage and wake both succeed" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn_id = try table.createConn(101, 0);
    table.notePendingReplay(conn_id, .connected);
    const conn = table.getConn(conn_id) orelse return error.Unexpected;
    try std.testing.expect(conn.isPending(.connected));

    const desc = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = 0,
        .offset = 0,
        .len = 0,
        .flags = ShmDescriptor.FLAG_CONNECTED,
    };
    conn.markDescriptorStaged(.connected, desc);
    try std.testing.expect(conn.isWakePending(.connected));
    try std.testing.expect(conn.hasPendingReplay());

    conn.markWakeDelivered(.connected);
    try std.testing.expect(!conn.isPending(.connected));
    try std.testing.expect(!conn.hasPendingReplay());
}

test "fd_table: App MPSC delivery keeps a materialized descriptor until shard acknowledgement" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn_id = try table.createConn(111, 0);
    const conn = table.getConn(conn_id) orelse return error.Unexpected;
    const desc = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = 3,
        .offset = 0,
        .len = 32,
        .flags = 0,
    };

    conn.noteDelivery(.recv_ready);
    conn.markDescriptorMaterialized(.recv_ready, desc);
    try std.testing.expect(conn.hasMaterializedDescriptor());
    try std.testing.expect(conn.hasPendingReplay());

    conn.markDescriptorQueued(.recv_ready, desc);
    try std.testing.expect(!conn.hasMaterializedDescriptor());
    try std.testing.expect(conn.hasPendingReplay());

    conn.markQueuedWakeDelivered();
    try std.testing.expect(!conn.hasPendingReplay());
    try std.testing.expect(conn.staged_desc == null);
}

test "fd_table: descriptor-only delivery retry preserves the staged ABI descriptor" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn_id = try table.createConn(112, 0);
    const conn = table.getConn(conn_id) orelse return error.Unexpected;
    const descriptor = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = 7,
        .offset = 13,
        .len = 29,
        .flags = 0,
    };

    // 投递入队失败时必须重试同一已物化描述符；
    // 不得再次调用 recvZc 或制造新的 SHM 分配。
    conn.noteDelivery(.recv_ready);
    conn.markDescriptorMaterialized(.recv_ready, descriptor);
    try std.testing.expectEqual(descriptor, conn.staged_desc.?);
    try std.testing.expect(conn.hasMaterializedDescriptor());

    conn.markDescriptorQueued(.recv_ready, descriptor);
    try std.testing.expectEqual(descriptor, conn.staged_desc.?);
    try std.testing.expect(!conn.hasMaterializedDescriptor());

    conn.markQueuedWakeDelivered();
    try std.testing.expect(conn.staged_desc == null);
    try std.testing.expect(!conn.hasPendingReplay());
}

test "fd_table: AppRuntime staged delivery retains route identity through retry and wake" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const conn_id = try table.createConn(113, 0);
    const conn = table.getConn(conn_id) orelse return error.Unexpected;
    const handle = try @import("../runtime/core/object_identity.zig").AppRuntimeHandle.init(9, 41);
    const route = try route_mod.DeliveryRouteSidecarV1.appRuntime(handle, 3);
    const descriptor = ShmDescriptor{
        .conn_id = conn_id,
        .buf_index = 8,
        .offset = 0,
        .len = 17,
        .flags = 0,
    };

    conn.noteDelivery(.recv_ready);
    conn.markDescriptorMaterializedWithRoute(.recv_ready, descriptor, route);
    try std.testing.expect(conn.stagedDeliveryRoute().?.sameIdentity(route));

    // 队列/重试重建不得将路由收窄到 drain_shard。
    conn.markDescriptorQueuedWithRoute(.recv_ready, descriptor, route);
    try std.testing.expect(conn.stagedDeliveryRoute().?.sameIdentity(route));
    try std.testing.expectEqual(handle.generation, conn.stagedDeliveryRoute().?.app_handle.generation);

    conn.markQueuedWakeDelivered();
    try std.testing.expect(conn.stagedDeliveryRoute() == null);
    try std.testing.expect(conn.staged_desc == null);
}

test "fd_table: terminal queues behind a staged readiness descriptor" {
    const allocator = std.testing.allocator;
    var table = try session.SessionTable.init(allocator);
    defer table.deinit();

    const conn_id = try table.createConn(102, 0);
    const conn = table.getConn(conn_id) orelse return error.Unexpected;
    conn.noteDelivery(.send_ready);
    conn.markDescriptorStaged(.send_ready, .{
        .conn_id = conn_id,
        .buf_index = 0,
        .offset = 0,
        .len = 0,
        .flags = ShmDescriptor.FLAG_SEND_READY,
    });
    conn.noteTerminal(.reset);

    try std.testing.expectEqual(conn_mod.TerminalKind.reset, conn.terminal);
    try std.testing.expect(conn.terminal_pending_behind_staged);
    try std.testing.expect(conn.isWakePending(.send_ready));
    try std.testing.expect(conn.terminalIsPending());

    conn.markWakeDelivered(.send_ready);
    try std.testing.expect(conn.terminalIsPending());
    try std.testing.expect(!conn.terminal_pending_behind_staged);
}

test "fd_table: SessionTable replay lookup uses full encoded connection id" {
    var table = try session.SessionTable.init(std.testing.allocator);
    defer table.deinit();

    const local_id = try table.createConn(103, 7);
    const conn_id = zabi.Handle.encode(.conn, local_id, 3);
    table.notePendingReplayForHandle(conn_id, .recv_ready);

    const conn = table.getConnByHandle(conn_id) orelse return error.Unexpected;
    try std.testing.expect(conn.isPending(.recv_ready));
    try std.testing.expect(table.getConn(local_id) == conn);
}
