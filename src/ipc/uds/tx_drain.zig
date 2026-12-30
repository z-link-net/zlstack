//! UDS App TX 排空（tx_drain）
//! 从 shm_forward.zig 拆分：SHM TX 派发、App TX 批量冲刷、
//! 入口为 drainTxTrafficForApp/drainTxTraffic。
const std = @import("std");
const cfg_injection = @import("cfg_injection.zig");
const zig_api = @import("../../abi/zig_api.zig");
const state = @import("state.zig");
const app_registry = @import("app_registry.zig");
const sched = @import("state_schedule.zig");
const state_obs = @import("state_observability.zig");
const trace = @import("../../observability/trace.zig");
const Handle = zabi.Handle;
const app_mod = @import("app.zig");

const zabi = @import("zlstack_abi");
const App = app_mod.App;
const AppSendBatchItem = @import("../../runtime/app/app_protocol_runtime.zig").SendBatchItem;
const AppSendToBatchItem = @import("../../runtime/app/app_protocol_runtime.zig").SendToBatchItem;
const ShmDescriptor = zabi.ipc.ShmDescriptor;
const config = @import("../../config.zig");
inline fn txDispatchBudget(cfg: *const config.Config) usize {
    return @max(@as(usize, cfg.tx_submit_budget), 1);
}
const shm_forward_mod = @import("shm_forward.zig");
const drainRetainedApps = shm_forward_mod.drainRetainedApps;
const lent_mod = @import("tx_drain_lent.zig");
const APP_TX_BATCH_CAPACITY = lent_mod.APP_TX_BATCH_CAPACITY;
const isRetryableAppSendError = lent_mod.isRetryableAppSendError;
const AppSendLentBatchItem = lent_mod.AppSendLentBatchItem;
const prepareLentItem = lent_mod.prepareLentItem;
// Stage1:入口按 cfg 决定同步 LENT 批或"异步提交+done 收割"派发。
const batch_async = @import("tx_drain_batch_async.zig");
// Stage1:LENT 与拷贝 TX 统一异步派发(先收割、提交即返回、被拒退 retry)。
const flushAppLentBatch = batch_async.flushLentBatchDispatched;

pub fn appStillOwnsTxEntry(entry: state.TxDispatchEntry, target_shard: u16) bool {
    if (target_shard >= state.MAX_SHARDS) return false;
    // P1-fix: 不再检查 conn_apps[target_shard][local_id] == entry.app。
    // conn_apps 在 accept_conn IPC 完成后才设置，但 TX 数据可能在 accept_conn
    // 完成前到达（TCP 握手完成后 zlwebserver 立即发送 HTTP 响应）。
    // 原检查导致 2597 个 TX entry 被误判为 stale 并丢弃，造成 resp->tx gap=2597。
    // 真正的 stale 判断由后续 getConnByHandle 查找完成：连接不存在或已关闭时 drop。
    // 保留 stopping 检查防止 use-after-free：app 被销毁时 entry 必须丢弃。
    const app = entry.app orelse return false;
    return !app.stopping.load(.acquire);
}

fn appIsLiveLocked(app: *App) bool {
    for (app_registry.registry.global_apps.items) |live_app| {
        if (live_app == app) return true;
    }
    return false;
}

fn dispatchTxEntry(entry: state.TxDispatchEntry, wake_mask: *u64) bool {
    const app = entry.app orelse return true;
    if (entry.desc.flags & ShmDescriptor.FLAG_UDP != 0) {
        // B5 入口计数：每个进入 AF_XDP TX dispatch 的 FLAG_UDP 描述符计一次。
        _ = state_obs.counters.tx_udp_dispatched.fetchAdd(1, .monotonic);
        const dst_ip: u32 = @truncate(entry.desc.conn_id >> 32);
        const dst_port: u16 = @truncate((entry.desc.conn_id >> 16) & 0xFFFF);
        const handle_or_port: u16 = @truncate(entry.desc.conn_id & 0xFFFF);
        std.log.debug("[TX_DRAIN_UDP] entry conn_id=0x{x} dst_ip={x} dst_port={} handle_or_port={}", .{ entry.desc.conn_id, dst_ip, dst_port, handle_or_port });
        const buffer = app.shm_pool.getBufferSlice(entry.desc.buf_index) orelse {
            if (entry.desc.buf_index != 0) app.shm_pool.releaseBuffer(entry.desc.buf_index);
            return true;
        };
        const offset: usize = entry.desc.offset;
        const len: usize = entry.desc.len;
        if (offset <= buffer.len and len <= buffer.len - offset) {
            const payload = buffer[offset .. offset + len];
            if (app.app_context) |ctx| {
                _ = ctx.stack_runtime.sendTo(handle_or_port, dst_ip, dst_port, payload) catch |err| {
                    std.log.warn("AppRuntime UDP TX sendTo failed handle={} dst_ip={x} dst_port={} err={any}", .{ handle_or_port, dst_ip, dst_port, err });
                };
            }
        }
        if (entry.desc.buf_index != 0) app.shm_pool.releaseBuffer(entry.desc.buf_index);
        return true;
    }
    const handle_class = zig_api.classifyHandle(entry.desc.conn_id);
    if (handle_class != .legacy_physical) {
        if (handle_class == .active_app or handle_class == .legacy_app or (entry.desc.conn_id & 0xFFFF_0000_0000_0000) == 0xFFFF_0000_0000_0000) {
            const buffer = app.shm_pool.getBufferSlice(entry.desc.buf_index) orelse {
                if (entry.desc.buf_index != 0) app.shm_pool.releaseBuffer(entry.desc.buf_index);
                return true;
            };
            const offset: usize = entry.desc.offset;
            const len: usize = entry.desc.len;
            if (offset <= buffer.len and len <= buffer.len - offset) {
                const payload = buffer[offset .. offset + len];
                _ = zig_api.send(entry.desc.conn_id, payload) catch |err| {
                    std.log.warn("AppRuntime TX send failed conn_id={} err={any}", .{ entry.desc.conn_id, err });
                };
            }
            if (entry.desc.buf_index != 0) app.shm_pool.releaseBuffer(entry.desc.buf_index);
            return true;
        }
        std.log.err("rejecting invalid non-legacy handle from physical TX dispatch conn_id={}", .{entry.desc.conn_id});
        if (entry.desc.buf_index != 0) app.shm_pool.releaseBuffer(entry.desc.buf_index);
        return true;
    }
    const target_shard = Handle.decodeShard(entry.desc.conn_id);
    if (target_shard >= state.MAX_SHARDS) return false;
    if (state.tryEnqueueTxNoWake(target_shard, entry)) {
        wake_mask.* |= (@as(u64, 1) << @intCast(target_shard));
        return true;
    }
    return false;
}

const UDP_TX_BATCH_CAPACITY: usize = 64;

inline fn udpArpRetryIntervalNs() u64 {
    return @as(u64, cfg_injection.get().udp_arp_retry_interval_ms) * std.time.ns_per_ms;
}

inline fn udpArpRetryTimeoutNs() u64 {
    return @as(u64, cfg_injection.get().udp_arp_retry_timeout_ms) * std.time.ns_per_ms;
}

fn enqueueUdpArpRetry(app: *App, item: app_mod.UdpArpRetry) bool {
    const ctx = app.app_context orelse return false;
    ctx.udp_control_lock.lock();
    defer ctx.udp_control_lock.unlock();
    if (app.stopping.load(.acquire) or !ctx.is_running.load(.acquire)) return false;
    const binding = @import("../../runtime/app/app_handle.zig").global().resolve(item.handle) orelse return false;
    if (!binding.runtime.same(ctx.stack_runtime.runtimeHandle()) or binding.object_type != .conn or binding.shard_index >= ctx.stack_runtime.app_shards.len) return false;
    if (ctx.stack_runtime.app_shards[binding.shard_index].protocol.connIsClosed(item.handle)) return false;
    if (!app.enqueueUdpArpRetry(item)) return false;
    state.publishUdpArpDeadline(app.drain_shard, item.next_ns);
    state.noteAppTxReady(app);
    return true;
}

fn drainUdpArpRetries(app: *App, now_ns: u64) void {
    var count: usize = 0;
    while (count < app_mod.UDP_ARP_RETRY_CAPACITY) : (count += 1) {
        const item = app.popDueUdpArpRetry(now_ns) orelse break;
        if (now_ns >= item.deadline_ns) {
            if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
            continue;
        }
        const buffer = app.shm_pool.getBufferSlice(item.desc.buf_index) orelse {
            if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
            continue;
        };
        const offset: usize = item.desc.offset;
        const len: usize = item.desc.len;
        if (offset > buffer.len or len > buffer.len - offset) {
            if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
            continue;
        }
        var send = AppSendToBatchItem{
            .handle_or_port = item.handle,
            .dst_ip = @truncate(item.desc.conn_id >> 32),
            .dst_port = @truncate(item.desc.conn_id >> 16),
            .data = buffer[offset .. offset + len],
        };
        _ = sendToBatchProduction(app, (&send)[0..1]);
        const again = if (!send.result_done) true else if (send.result_error) |err|
            err == error.ArpIncomplete or isRetryableAppSendError(err)
        else
            false;
        if (again and enqueueUdpArpRetry(app, .{
            .desc = item.desc,
            .handle = item.handle,
            .next_ns = now_ns +| udpArpRetryIntervalNs(),
            .deadline_ns = item.deadline_ns,
        })) continue;
        if (item.desc.buf_index != 0) app.shm_pool.releaseBuffer(item.desc.buf_index);
    }
    state.publishUdpArpDeadline(app.drain_shard, app.earliestUdpArpRetry());
}

/// 把已从生产者 ring 移除的描述符所有权归还
/// daemon 重试 FIFO，并保持其顺序。现有重试条目
/// 留在前面，因为这里追加到 FIFO。容量失败时显式丢弃
/// 并归还对应 buffer/chunk，而不是使其孤立。
fn preservePoppedSuffix(app: *App, suffix: []const ShmDescriptor) void {
    if (suffix.len == 0) return;
    if (app.enqueueTxRetryBatch(suffix)) return;
    for (suffix) |desc| {
        if (desc.flags & ShmDescriptor.FLAG_LENT != 0) {
            app.recordUnreclaimedLent(1);
        } else if (desc.buf_index != 0) {
            app.shm_pool.releaseBuffer(desc.buf_index);
        }
        _ = app.tx_retry_exhausted.fetchAdd(1, .monotonic);
    }
}

test "tx_drain: full retry FIFO does not return unowned lent chunks" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}/pool", .{tmp.sub_path});
    var app: App = undefined;
    app.app_id = 102;
    app.shm_pool = try zabi.shm_pool.ShmPool.createOrOpen(path, 16, 2048, 16, true);
    app.has_shm_pool = true;
    defer {
        app.shm_pool.unlink();
        app.shm_pool.close();
    }
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);
    app.tx_retry_lent_unreclaimed = .init(0);
    const alias = app.shm_pool.allocBuffer().?;
    const ordinary = app.shm_pool.allocBuffer().?;
    const filler = ShmDescriptor{ .conn_id = 0, .buf_index = 0, .offset = 0, .len = 0, .flags = 0 };
    for (0..app_mod.TX_RETRY_CAPACITY) |_| try std.testing.expect(app.enqueueTxRetry(filler));
    preservePoppedSuffix(&app, &.{
        .{ .conn_id = 0, .buf_index = alias, .offset = 0, .len = 1, .flags = ShmDescriptor.FLAG_LENT },
        .{ .conn_id = 0, .buf_index = 0, .offset = 0, .len = 1, .flags = ShmDescriptor.FLAG_LENT },
        .{ .conn_id = 0, .buf_index = ordinary, .offset = 0, .len = 1, .flags = 0 },
    });
    try std.testing.expectEqual(@as(u64, 2), app.tx_retry_lent_unreclaimed.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 3), app.tx_retry_exhausted.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 1), app.shm_pool.ref_counts[alias].load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), app.shm_pool.ref_counts[ordinary].load(.acquire));
    app.shm_pool.releaseBuffer(alias);
}

test "tx_drain: preservePoppedSuffix queues mixed descriptors after existing retries without touching shm" {
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = app_mod.TX_RETRY_CAPACITY - 1;
    app.tx_retry_tail = app_mod.TX_RETRY_CAPACITY - 1;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);

    const older = ShmDescriptor{ .conn_id = 700, .buf_index = 0, .offset = 9, .len = 3, .flags = 0x20 };
    try std.testing.expect(app.enqueueTxRetry(older));
    const popped = [_]ShmDescriptor{
        .{ .conn_id = 10, .buf_index = 0, .offset = 1, .len = 5, .flags = 0 },
        .{ .conn_id = 20, .buf_index = 0, .offset = 2, .len = 6, .flags = ShmDescriptor.FLAG_UDP },
        .{ .conn_id = 30, .buf_index = 0, .offset = 3, .len = 7, .flags = ShmDescriptor.FLAG_LENT },
        .{ .conn_id = 40, .buf_index = 0, .offset = 4, .len = 8, .flags = ShmDescriptor.FLAG_UDP | ShmDescriptor.FLAG_LENT },
    };

    // 成功入队不得检查 shm_pool；App 有意
    // 未定义，使意外的 SHM 访问在该测试中触发故障。
    preservePoppedSuffix(&app, &popped);

    const expected = [_]ShmDescriptor{ older, popped[0], popped[1], popped[2], popped[3] };
    var actual: ShmDescriptor = undefined;
    for (expected) |want| {
        try std.testing.expect(app.dequeueTxRetry(&actual));
        try std.testing.expectEqual(want.conn_id, actual.conn_id);
        try std.testing.expectEqual(want.buf_index, actual.buf_index);
        try std.testing.expectEqual(want.offset, actual.offset);
        try std.testing.expectEqual(want.len, actual.len);
        try std.testing.expectEqual(want.flags, actual.flags);
    }
    try std.testing.expect(!app.dequeueTxRetry(&actual));
    try std.testing.expectEqual(@as(u64, 0), app.tx_retry_exhausted.load(.monotonic));
}

/// 在冲刷较早的重试批次时临时恢复当前条目。
/// 若该批次阻塞，其重试会插入到该描述符之前；
/// 若完成，则移除暂存描述符并继续处理它。
fn holdRetryDescriptor(app: *App, desc: ShmDescriptor) void {
    if (!app.enqueueTxRetryFrontBatch(&.{desc})) {
        // 本次调用前刚出队一个重试，因此除非队列不变量
        // 已被违反，必须有一个空槽可用。
        std.log.err("TX retry FIFO could not hold dequeued descriptor conn_id={}", .{desc.conn_id});
    }
}

fn discardHeldRetryDescriptor(app: *App, desc: ShmDescriptor) void {
    var held: ShmDescriptor = undefined;
    if (!app.dequeueTxRetry(&held) or held.conn_id != desc.conn_id or held.buf_index != desc.buf_index or held.offset != desc.offset or held.len != desc.len) {
        std.log.err("TX retry held-head mismatch conn_id={}", .{desc.conn_id});
    }
}

/// Stuck-retry 守卫阈值（drainTxTrafficForApp 末尾）。
/// ALERT：连续零进展轮数达到此值时 warn 采样（不丢数据，仅可观测）。
/// DROP：达到此值时强制 drainTxRetryBuffers（兜底防 livelock）。
const TX_RETRY_STALL_ALERT: u32 = 8192;
const TX_RETRY_STALL_DROP: u32 = 65536;

/// 跟踪 UDP 批次条目的 SHM buffer 索引，以便在
/// 批次 sendTo 完成后释放它们。批次 sendTo 函数不拥有
/// buffer —— 调用方必须释放它们。
const UdpBatchBufRef = struct {
    buf_index: u32,
    desc: ShmDescriptor,
    from_retry: bool,
};

/// 冲刷累积的 UDP sendTo 批次。整个批次只获取
/// 一次协议锁，然后在该单一锁下处理所有条目。
/// 把瞬时阻塞条目转回重试 FIFO，并保留其
/// 原始 buffer。完成或终态失败的条目释放其 buffer。
const SendToBatchFn = *const fn (*App, []AppSendToBatchItem) bool;

fn sendToBatchProduction(app: *App, items: []AppSendToBatchItem) bool {
    return zig_api.sendToBatchMultiForApp(app, items);
}

fn flushUdpBatchWith(app: *App, udp_items: []AppSendToBatchItem, udp_buf_refs: []UdpBatchBufRef, udp_count: *usize, send_to_batch: SendToBatchFn, did_dispatch: ?*bool) bool {
    if (udp_count.* == 0) return false;
    // B5 入口计数（批量路径）：h3 QUIC 批量 TX 经此 flush→sendToBatchProduction
    // →AF_XDP，绕过单条 dispatchTxEntry。与 dispatchTxEntry 计数合计覆盖全 UDP TX。
    _ = state_obs.counters.tx_udp_dispatched.fetchAdd(@intCast(udp_count.*), .monotonic);
    const retry_pending = send_to_batch(app, udp_items[0..udp_count.*]);
    var release_indices: [UDP_TX_BATCH_CAPACITY]u32 = undefined;
    var release_count: usize = 0;
    var retry_descs: [UDP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
    var retry_count: usize = 0;
    var has_retry = false;
    for (udp_items[0..udp_count.*], udp_buf_refs[0..udp_count.*]) |item, ref| {
        if (item.result_done and item.result_error == null and item.result_bytes > 0) {
            if (did_dispatch) |dd| dd.* = true;
        }
        const retry_desc = ref.desc;
        var retry = !item.result_done;
        if (item.result_done) {
            if (item.result_error) |err| {
                retry = isRetryableAppSendError(err);
                if (err == error.ArpIncomplete and item.arp_retry_handle != 0) {
                    const now_ns = @import("../../runtime/core/runtime_tx.zig").monotonicNowNs();
                    if (enqueueUdpArpRetry(app, .{ .desc = retry_desc, .handle = item.arp_retry_handle, .next_ns = now_ns +| udpArpRetryIntervalNs(), .deadline_ns = now_ns +| udpArpRetryTimeoutNs() })) continue;
                }
            } else if (item.result_bytes < item.data.len) {
                // UDP 是面向数据报的：部分结果不能
                // 作为第二个数据报继续。计一次并丢弃。
                _ = state_obs.counters.tx_dispatch_partial_send.fetchAdd(1, .monotonic);
            }
        }
        if (retry) {
            retry_descs[retry_count] = retry_desc;
            retry_count += 1;
            has_retry = true;
        } else if (ref.buf_index != 0) {
            release_indices[release_count] = ref.buf_index;
            release_count += 1;
        }
    }
    if (retry_count > 0) {
        const retry_queued = if (udp_buf_refs[0].from_retry)
            app.enqueueTxRetryFrontBatch(retry_descs[0..retry_count])
        else
            app.enqueueTxRetryBatch(retry_descs[0..retry_count]);
        if (!retry_queued) {
            for (retry_descs[0..retry_count]) |retry_desc| {
                _ = app.tx_retry_exhausted.fetchAdd(1, .monotonic);
                if (retry_desc.buf_index != 0) {
                    release_indices[release_count] = retry_desc.buf_index;
                    release_count += 1;
                }
            }
        }
    }
    if (release_count > 0) {
        app.shm_pool.releaseBufferBatch(release_indices[0..release_count]);
    }
    udp_count.* = 0;
    return retry_pending or has_retry;
}

fn flushUdpBatch(app: *App, udp_items: []AppSendToBatchItem, udp_buf_refs: []UdpBatchBufRef, udp_count: *usize, did_dispatch: ?*bool) bool {
    return flushUdpBatchWith(app, udp_items, udp_buf_refs, udp_count, sendToBatchProduction, did_dispatch);
}

/// 完成一个连续的 AppRuntime TX 批次。调用方已
/// 校验每个 SHM 切片，并在进入时保留 App 生产者引用；
/// 批次命令只改变拥有者调用的摊销方式。
const SendAppBatchFn = *const fn ([]AppSendBatchItem) anyerror!void;

fn sendAppBatchProduction(items: []AppSendBatchItem) anyerror!void {
    return zig_api.sendBatchMultiForApp(items);
}

fn flushAppTxBatchWith(app: *App, entries: []const state.TxDispatchEntry, items: []AppSendBatchItem, retry_prefix: bool, send_batch: SendAppBatchFn, did_dispatch: ?*bool) bool {
    if (items.len == 0) return false;
    var batch_error: ?anyerror = null;
    send_batch(items) catch |err| {
        batch_error = err;
    };
    var descs: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
    for (entries, 0..) |entry, i| descs[i] = entry.desc;
    // Stage1 抽取:同步与异步收割共用同一 finalize(tx_drain_batch_async)。
    return batch_async.finalizeTxBatchResults(app, descs[0..items.len], items, batch_error, retry_prefix, did_dispatch);
}

fn flushAppTxBatch(app: *App, entries: []const state.TxDispatchEntry, items: []AppSendBatchItem, retry_prefix: bool, did_dispatch: ?*bool) bool {
    if (batch_async.copyAsyncEnabled(app)) {
        if (batch_async.flushCopyBatchDispatched(app, entries, items, retry_prefix, did_dispatch)) |retry| return retry;
    }
    return flushAppTxBatchWith(app, entries, items, retry_prefix, sendAppBatchProduction, did_dispatch);
}

fn fakePartialAndWouldBlockBatch(items: []AppSendBatchItem) anyerror!void {
    if (items.len > 0) {
        items[0].result_done = true;
        items[0].result_bytes = items[0].data.len;
    }
    if (items.len > 1) {
        items[1].result_done = true;
        items[1].result_bytes = 2;
    }
    if (items.len > 2) {
        items[2].result_done = true;
        items[2].result_error = error.WouldBlock;
    }
    // 任何后续条目都有意保持未触碰，与在
    // 首个瞬时错误处停止的批次一致。
}

test "tx_drain: App TX failed retry batch stays before unconsumed retries after partial and WouldBlock" {
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = app_mod.TX_RETRY_CAPACITY - 2;
    app.tx_retry_tail = app_mod.TX_RETRY_CAPACITY - 2;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 44, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }));
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 55, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }));

    const payload = [_]u8{ 1, 2, 3, 4, 5 };
    var entries: [4]state.TxDispatchEntry = undefined;
    var items: [4]AppSendBatchItem = undefined;
    for (&entries, &items, 0..) |*entry, *item, i| {
        const conn_id: u64 = 11 + @as(u64, @intCast(i)) * 11;
        entry.* = .{ .app = &app, .desc = .{ .conn_id = conn_id, .buf_index = 0, .offset = 0, .len = 5, .flags = 0 } };
        item.* = .{ .handle = conn_id, .data = payload[0..] };
    }
    try std.testing.expect(flushAppTxBatchWith(&app, &entries, &items, true, fakePartialAndWouldBlockBatch, null));

    const expected = [_]ShmDescriptor{
        .{ .conn_id = 22, .buf_index = 0, .offset = 2, .len = 3, .flags = 0 }, // 部分写后剩余
        .{ .conn_id = 33, .buf_index = 0, .offset = 0, .len = 5, .flags = 0 }, // WouldBlock
        .{ .conn_id = 44, .buf_index = 0, .offset = 0, .len = 5, .flags = 0 }, // 未触碰的批次后缀
        .{ .conn_id = 44, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }, // 尚未出队
        .{ .conn_id = 55, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 },
    };
    var actual: ShmDescriptor = undefined;
    for (expected) |want| {
        try std.testing.expect(app.dequeueTxRetry(&actual));
        try std.testing.expectEqual(want.conn_id, actual.conn_id);
        try std.testing.expectEqual(want.offset, actual.offset);
        try std.testing.expectEqual(want.len, actual.len);
    }
    try std.testing.expect(!app.dequeueTxRetry(&actual));
    try std.testing.expectEqual(@as(u64, 0), app.tx_retry_exhausted.load(.monotonic));
}

fn fakePartialAndWouldBlockUdpBatch(_: *App, items: []AppSendToBatchItem) bool {
    if (items.len > 0) {
        items[0].result_done = true;
        items[0].result_bytes = items[0].data.len;
    }
    if (items.len > 1) {
        items[1].result_done = true;
        items[1].result_bytes = 1;
    }
    if (items.len > 2) {
        items[2].result_done = true;
        items[2].result_error = error.WouldBlock;
    }
    return true;
}

test "tx_drain: UDP TX retry retains buffers and is restored before an unconsumed retry suffix" {
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = app_mod.TX_RETRY_CAPACITY - 2;
    app.tx_retry_tail = app_mod.TX_RETRY_CAPACITY - 2;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);
    try std.testing.expect(app.enqueueTxRetry(.{ .conn_id = 44, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }));

    const payload = [_]u8{ 1, 2, 3, 4 };
    var items = [_]AppSendToBatchItem{
        .{ .handle_or_port = 1, .dst_ip = 1, .dst_port = 1, .data = payload[0..] },
        .{ .handle_or_port = 2, .dst_ip = 1, .dst_port = 1, .data = payload[0..] },
        .{ .handle_or_port = 3, .dst_ip = 1, .dst_port = 1, .data = payload[0..] },
    };
    var refs = [_]UdpBatchBufRef{
        .{ .buf_index = 0, .desc = .{ .conn_id = 11, .buf_index = 0, .offset = 0, .len = 4, .flags = ShmDescriptor.FLAG_UDP }, .from_retry = true },
        .{ .buf_index = 0, .desc = .{ .conn_id = 22, .buf_index = 0, .offset = 0, .len = 4, .flags = ShmDescriptor.FLAG_UDP }, .from_retry = true },
        .{ .buf_index = 0, .desc = .{ .conn_id = 33, .buf_index = 0, .offset = 0, .len = 4, .flags = ShmDescriptor.FLAG_UDP }, .from_retry = true },
    };
    var count: usize = items.len;
    const partial_before = state_obs.counters.tx_dispatch_partial_send.load(.monotonic);
    try std.testing.expect(flushUdpBatchWith(&app, &items, &refs, &count, fakePartialAndWouldBlockUdpBatch, null));
    try std.testing.expectEqual(@as(usize, 0), count);

    const expected = [_]ShmDescriptor{
        .{ .conn_id = 33, .buf_index = 0, .offset = 0, .len = 4, .flags = ShmDescriptor.FLAG_UDP },
        .{ .conn_id = 44, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 },
    };
    var actual: ShmDescriptor = undefined;
    for (expected) |want| {
        try std.testing.expect(app.dequeueTxRetry(&actual));
        try std.testing.expectEqual(want.conn_id, actual.conn_id);
        try std.testing.expectEqual(want.offset, actual.offset);
        try std.testing.expectEqual(want.len, actual.len);
    }
    try std.testing.expect(!app.dequeueTxRetry(&actual));
    try std.testing.expectEqual(partial_before + 1, state_obs.counters.tx_dispatch_partial_send.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), app.tx_retry_exhausted.load(.monotonic));
}

/// 旧客户端未携带连接级序号。在 App 的旧 TX 通道排空后再消费 SHM close。
pub fn legacyTxDrainedForClose(app: *App) bool {
    if (app.shard_direct_fd >= 0 or !app.has_shm_pool or app.pool_closed) return true;
    if (!app.tx_drain_lock.tryLock()) return false;
    defer app.tx_drain_lock.unlock();
    const header = app.shm_pool.header;
    if (header.tx_read_index.load(.acquire) != header.tx_write_index.load(.acquire)) return false;
    if (state.appPendingTxHead(app) != null or app.hasTxRetry()) return false;
    if (app.lent_async) |async_state| return async_state.pending == 0;
    return true;
}

/// 已弹出的描述符留在本轮或 retry FIFO。force=true 时直接检查 SHM TX 环。
pub fn drainTxTrafficForApp(app: *App, force: bool, cfg: *const config.Config) void {
    // P3 D3.1: Shard-Direct App 由 AppShard 直接消费新 region lane，
    // 旧业务 TX 提交环不再由 IO/UDS drain 路径读取。
    if (app.shard_direct_fd >= 0) return;
    if (!app.has_shm_pool or app.pool_closed) return;
    if (!app.tx_drain_lock.tryLock()) {
        state.noteAppTxReady(app);
        return;
    }
    defer app.tx_drain_lock.unlock();
    _ = state_obs.counters.tx_flush_calls.fetchAdd(1, .monotonic);
    // 先收割并恢复前序批次的部分写后缀，再继续出队。
    const take = state.takeTxSchedule(app, force) orelse return;
    _ = batch_async.reapAppAsyncCompletions(app);
    if (app.lent_async) |async_state| {
        if (async_state.pending != 0) {
            state.restoreTxSchedule(app, take.pending_head);
            state.noteAppTxReady(app);
            return;
        }
    }
    var did_dispatch = false;
    var popped: usize = 0;
    // 批量唤醒：在本轮冲刷中把需要 eventfd_write 的目标 shard
    // 累积到位掩码。作用域退出时，每个 shard 最多被唤醒
    // 一次 —— 取代此前逐描述符的 writeEventFd 调用。
    var wake_mask: u64 = 0;
    defer {
        handleRetryStallGuard(app, popped, did_dispatch);
        if (did_dispatch) _ = state_obs.counters.tx_flush_dispatched.fetchAdd(1, .monotonic);
        state.flushTxWakes(wake_mask);
    }

    if (take.pending_head) |head| {
        if (!dispatchTxEntry(head, &wake_mask)) {
            // P1-opt: 合并恢复 —— 在一次锁内设置 scheduled + pending_head（此前为 2 次锁）。
            state.restoreTxSchedule(app, head);
            return;
        }
        did_dispatch = true;
    }

    var desc: ShmDescriptor = undefined;
    var app_batch_entries: [APP_TX_BATCH_CAPACITY]state.TxDispatchEntry = undefined;
    var app_batch_items: [APP_TX_BATCH_CAPACITY]AppSendBatchItem = undefined;
    var app_batch_count: usize = 0;
    // UDP 批量累积：收集 UDP 描述符并在
    // 一次协议锁获取下冲刷，取代此前每个描述符
    // 各自获取/释放锁的 sendTo() 调用。
    var udp_batch_items: [UDP_TX_BATCH_CAPACITY]AppSendToBatchItem = undefined;
    var udp_batch_buf_refs: [UDP_TX_BATCH_CAPACITY]UdpBatchBufRef = undefined;
    var udp_batch_count: usize = 0;
    var app_lent_batch_entries: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
    var app_lent_batch_items: [APP_TX_BATCH_CAPACITY]AppSendLentBatchItem = undefined;
    var app_lent_batch_count: usize = 0;

    // 辅助函数：在返回或切换模式前冲刷 TCP 与 UDP 批次。
    // 若有重试待处理则返回 true（调用方应调度并返回）。
    // 重试描述符先于共享生产者 ring 排空，使
    // 瞬时阻塞条目保持在新 App 发送之前。
    // P0-FIX 2026-08-31: retry FIFO 容量（256）> APP_TX_BATCH_CAPACITY（32），
    // 一次性把所有 retry 描述符塞进 32 项的 app_batch_entries 会越界写崩溃
    // （index 32, len 32，10k 并发实测）。改为按 APP_TX_BATCH_CAPACITY 分块
    // flush：批满即调用 flushAppTxBatch；若有 pending 立即调度并返回，剩余
    // retry 项留待下一轮排空。
    var retry_desc: ShmDescriptor = undefined;
    while (app.dequeueTxRetry(&retry_desc)) {
        if (retry_desc.flags & ShmDescriptor.FLAG_LENT != 0 and cfg.backend == .af_xdp) {
            if (app_batch_count != 0) {
                holdRetryDescriptor(app, retry_desc);
                const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], true, &did_dispatch);
                app_batch_count = 0;
                if (retry_pending) {
                    if (udp_batch_count != 0) _ = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                    if (app_lent_batch_count != 0) _ = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], true, &did_dispatch);
                    state.setAppTxScheduled(app, true);
                    return;
                }
                discardHeldRetryDescriptor(app, retry_desc);
            }
            if (udp_batch_count != 0) {
                holdRetryDescriptor(app, retry_desc);
                const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                if (udp_retry) {
                    if (app_lent_batch_count != 0) _ = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], true, &did_dispatch);
                    state.setAppTxScheduled(app, true);
                    return;
                }
                discardHeldRetryDescriptor(app, retry_desc);
            }
            if (prepareLentItem(app, retry_desc)) |item| {
                const shard_idx = if (@import("../../runtime/app/app_handle.zig").resolve(retry_desc.conn_id)) |b| b.shard_index else 0;
                const lend_q = @as(u32, shard_idx) % @max(cfg.af_xdp_queue_count, 1);
                const r_gen = zabi.ipc.ShmDescriptor.unpackLendGeneration(retry_desc.flags);
                _ = app.shm_pool.transitionChunkState(lend_q, retry_desc.buf_index, r_gen, .retry_queued, .app_borrowed, @truncate(app.app_id), app.appGeneration());
                if (app_lent_batch_count == APP_TX_BATCH_CAPACITY) {
                    holdRetryDescriptor(app, retry_desc);
                    const lent_retry = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], true, &did_dispatch);
                    app_lent_batch_count = 0;
                    if (lent_retry) {
                        state.setAppTxScheduled(app, true);
                        return;
                    }
                    discardHeldRetryDescriptor(app, retry_desc);
                }
                app_lent_batch_entries[app_lent_batch_count] = retry_desc;
                app_lent_batch_items[app_lent_batch_count] = item;
                app_lent_batch_count += 1;
            }
            continue;
        }
        if (app_lent_batch_count != 0) {
            holdRetryDescriptor(app, retry_desc);
            const lent_retry = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], true, &did_dispatch);
            app_lent_batch_count = 0;
            if (lent_retry) {
                state.setAppTxScheduled(app, true);
                return;
            }
            discardHeldRetryDescriptor(app, retry_desc);
        }
        if (retry_desc.flags & ShmDescriptor.FLAG_UDP != 0) {
            // 在累积 UDP 条目前冲刷 TCP 批次
            if (app_batch_count != 0) {
                holdRetryDescriptor(app, retry_desc);
                const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], true, &did_dispatch);
                app_batch_count = 0;
                if (retry_pending) {
                    if (udp_batch_count != 0) _ = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                    state.setAppTxScheduled(app, true);
                    return;
                }
                discardHeldRetryDescriptor(app, retry_desc);
            }
            const dst_ip: u32 = @truncate(retry_desc.conn_id >> 32);
            const dst_port: u16 = @truncate((retry_desc.conn_id >> 16) & 0xFFFF);
            const handle_or_port: u16 = @truncate(retry_desc.conn_id & 0xFFFF);
            const buffer = app.shm_pool.getBufferSlice(retry_desc.buf_index) orelse {
                if (retry_desc.buf_index != 0) app.shm_pool.releaseBuffer(retry_desc.buf_index);
                continue;
            };
            const offset: usize = retry_desc.offset;
            const len: usize = retry_desc.len;
            if (offset <= buffer.len and len <= buffer.len - offset) {
                if (udp_batch_count == UDP_TX_BATCH_CAPACITY) {
                    holdRetryDescriptor(app, retry_desc);
                    const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                    if (udp_retry) {
                        state.setAppTxScheduled(app, true);
                        return;
                    }
                    discardHeldRetryDescriptor(app, retry_desc);
                }
                udp_batch_items[udp_batch_count] = .{
                    .handle_or_port = handle_or_port,
                    .dst_ip = dst_ip,
                    .dst_port = dst_port,
                    .data = buffer[offset .. offset + len],
                };
                udp_batch_buf_refs[udp_batch_count] = .{ .buf_index = retry_desc.buf_index, .desc = retry_desc, .from_retry = true };
                udp_batch_count += 1;
            } else {
                if (retry_desc.buf_index != 0) app.shm_pool.releaseBuffer(retry_desc.buf_index);
            }
            continue;
        }
        // TCP 重试：如有则先冲刷 UDP 批次
        if (udp_batch_count != 0) {
            holdRetryDescriptor(app, retry_desc);
            const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
            if (udp_retry) {
                state.setAppTxScheduled(app, true);
                return;
            }
            discardHeldRetryDescriptor(app, retry_desc);
        }
        const entry = state.TxDispatchEntry{ .app = app, .desc = retry_desc };
        const buffer = app.shm_pool.getBufferSlice(retry_desc.buf_index) orelse {
            if (retry_desc.buf_index != 0) app.shm_pool.releaseBuffer(retry_desc.buf_index);
            continue;
        };
        if (retry_desc.offset > buffer.len or retry_desc.len > buffer.len - retry_desc.offset) {
            if (retry_desc.buf_index != 0) app.shm_pool.releaseBuffer(retry_desc.buf_index);
            continue;
        }
        app_batch_entries[app_batch_count] = entry;
        app_batch_items[app_batch_count] = .{ .handle = retry_desc.conn_id, .data = buffer[retry_desc.offset .. retry_desc.offset + retry_desc.len] };
        app_batch_count += 1;
        if (app_batch_count == APP_TX_BATCH_CAPACITY) {
            const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], true, &did_dispatch);
            app_batch_count = 0;
            if (retry_pending) {
                if (udp_batch_count != 0) _ = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                state.setAppTxScheduled(app, true);
                return;
            }
        }
    }
    // 在继续到 SHM TX ring 前冲刷剩余 UDP 批次
    if (udp_batch_count != 0) {
        const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
        if (udp_retry) state.setAppTxScheduled(app, true);
    }
    if (app_batch_count != 0) {
        const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], true, &did_dispatch);
        app_batch_count = 0;
        if (retry_pending) {
            state.setAppTxScheduled(app, true);
            return;
        }
    }
    if (app_lent_batch_count != 0) {
        const lent_retry = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], true, &did_dispatch);
        app_lent_batch_count = 0;
        if (lent_retry) {
            state.setAppTxScheduled(app, true);
            return;
        }
    }
    const budget = txDispatchBudget(cfg);
    while (popped < budget) {
        var pop_buf: [APP_TX_BATCH_CAPACITY]ShmDescriptor = undefined;
        const to_pop = @min(pop_buf.len, budget - popped);
        const batch_popped = app.shm_pool.txPopBatch(pop_buf[0..to_pop]);
        if (batch_popped == 0) break;
        popped += batch_popped;

        for (pop_buf[0..batch_popped], 0..) |batch_desc, batch_i| {
            desc = batch_desc;
            // FLAG_LENT 描述符直接走 UMEM 借出零拷贝路径，
            // 批量聚合并通过 sendLentBatchMultiForApp 提交，
            // 在 AppShard 上单次 lockProtocol() 内完成多条发送。
            if (desc.flags & ShmDescriptor.FLAG_LENT != 0 and cfg.backend == .af_xdp) {
                did_dispatch = true;
                if (app_batch_count != 0) {
                    const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], false, &did_dispatch);
                    app_batch_count = 0;
                    if (retry_pending) {
                        if (udp_batch_count != 0) _ = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                        if (app_lent_batch_count != 0) _ = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], false, &did_dispatch);
                        state.setAppTxScheduled(app, true);
                        preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                        return;
                    }
                }
                if (udp_batch_count != 0) {
                    const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                    if (udp_retry) {
                        if (app_lent_batch_count != 0) _ = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], false, &did_dispatch);
                        state.setAppTxScheduled(app, true);
                        preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                        return;
                    }
                }
                if (prepareLentItem(app, desc)) |item| {
                    if (app_lent_batch_count == APP_TX_BATCH_CAPACITY) {
                        const lent_retry = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], false, &did_dispatch);
                        app_lent_batch_count = 0;
                        if (lent_retry) {
                            state.setAppTxScheduled(app, true);
                            preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                            return;
                        }
                    }
                    app_lent_batch_entries[app_lent_batch_count] = desc;
                    app_lent_batch_items[app_lent_batch_count] = item;
                    app_lent_batch_count += 1;
                }
                continue;
            }
            if (app_lent_batch_count != 0) {
                const lent_retry = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], false, &did_dispatch);
                app_lent_batch_count = 0;
                if (lent_retry) {
                    state.setAppTxScheduled(app, true);
                    preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                    return;
                }
            }
            if (desc.flags & ShmDescriptor.FLAG_UDP != 0) {
                did_dispatch = true;
                // 在累积 UDP 条目前冲刷 TCP 批次
                if (app_batch_count != 0) {
                    const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], false, &did_dispatch);
                    app_batch_count = 0;
                    if (retry_pending) {
                        if (udp_batch_count != 0) _ = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                        state.setAppTxScheduled(app, true);
                        preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                        return;
                    }
                }
                const dst_ip: u32 = @truncate(desc.conn_id >> 32);
                const dst_port: u16 = @truncate((desc.conn_id >> 16) & 0xFFFF);
                const handle_or_port: u16 = @truncate(desc.conn_id & 0xFFFF);
                const buffer = app.shm_pool.getBufferSlice(desc.buf_index) orelse {
                    if (desc.buf_index != 0) app.shm_pool.releaseBuffer(desc.buf_index);
                    continue;
                };
                const offset: usize = desc.offset;
                const len: usize = desc.len;
                if (offset <= buffer.len and len <= buffer.len - offset) {
                    if (udp_batch_count == UDP_TX_BATCH_CAPACITY) {
                        const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                        if (udp_retry) {
                            state.setAppTxScheduled(app, true);
                            preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                            return;
                        }
                    }
                    udp_batch_items[udp_batch_count] = .{
                        .handle_or_port = handle_or_port,
                        .dst_ip = dst_ip,
                        .dst_port = dst_port,
                        .data = buffer[offset .. offset + len],
                    };
                    udp_batch_buf_refs[udp_batch_count] = .{ .buf_index = desc.buf_index, .desc = desc, .from_retry = false };
                    udp_batch_count += 1;
                } else {
                    if (desc.buf_index != 0) app.shm_pool.releaseBuffer(desc.buf_index);
                }
                continue;
            }
            // TCP app 句柄：如有则先冲刷 UDP 批次
            if (udp_batch_count != 0) {
                const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                if (udp_retry) {
                    state.setAppTxScheduled(app, true);
                    preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                    return;
                }
            }
            const entry = state.TxDispatchEntry{ .app = app, .desc = desc };
            const handle_class = zig_api.classifyHandle(desc.conn_id);
            // 即使另一控制面阶段正在观察代际表，
            // AppRuntime 不透明句柄仍携带保留前缀。
            // 保持该谓词与 dispatchTxEntry 完全一致，使此类
            // App 描述符不会落到旧式逐条路由。
            const is_app_handle = handle_class == .active_app or handle_class == .legacy_app or
                (desc.conn_id & 0xFFFF_0000_0000_0000) == 0xFFFF_0000_0000_0000;
            if (is_app_handle) {
                did_dispatch = true;
                const buffer = app.shm_pool.getBufferSlice(desc.buf_index) orelse {
                    if (desc.buf_index != 0) app.shm_pool.releaseBuffer(desc.buf_index);
                    continue;
                };
                const offset: usize = desc.offset;
                const len: usize = desc.len;
                if (offset > buffer.len or len > buffer.len - offset) {
                    if (desc.buf_index != 0) app.shm_pool.releaseBuffer(desc.buf_index);
                    continue;
                }
                if (app_batch_count == app_batch_items.len) {
                    const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], false, &did_dispatch);
                    app_batch_count = 0;
                    if (retry_pending) {
                        state.setAppTxScheduled(app, true);
                        preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                        return;
                    }
                }
                app_batch_entries[app_batch_count] = entry;
                app_batch_items[app_batch_count] = .{ .handle = desc.conn_id, .data = buffer[offset .. offset + len] };
                app_batch_count += 1;
                continue;
            }
            if (app_batch_count != 0) {
                const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], false, &did_dispatch);
                app_batch_count = 0;
                if (retry_pending) {
                    if (udp_batch_count != 0) _ = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
                    state.setAppTxScheduled(app, true);
                    preservePoppedSuffix(app, pop_buf[batch_i..batch_popped]);
                    return;
                }
            }
            if (!dispatchTxEntry(entry, &wake_mask)) {
                // P1-opt: 合并恢复 —— 在一次锁内设置 scheduled + pending_head（此前为 2 次锁）。
                state.restoreTxSchedule(app, entry);
                preservePoppedSuffix(app, pop_buf[batch_i + 1 .. batch_popped]);
                return;
            }
            did_dispatch = true;
        }
    }
    // 冲刷剩余 UDP 批次
    if (udp_batch_count != 0) {
        const udp_retry = flushUdpBatch(app, &udp_batch_items, &udp_batch_buf_refs, &udp_batch_count, &did_dispatch);
        if (udp_retry) state.setAppTxScheduled(app, true);
    }
    if (app_batch_count != 0) {
        const retry_pending = flushAppTxBatch(app, app_batch_entries[0..app_batch_count], app_batch_items[0..app_batch_count], false, &did_dispatch);
        app_batch_count = 0;
        if (retry_pending) state.setAppTxScheduled(app, true);
    }
    if (app_lent_batch_count != 0) {
        const lent_retry = flushAppLentBatch(app, app_lent_batch_entries[0..app_lent_batch_count], app_lent_batch_items[0..app_lent_batch_count], false, &did_dispatch);
        app_lent_batch_count = 0;
        if (lent_retry) state.setAppTxScheduled(app, true);
    }
    // 如果用尽了 budget，或者 ring 中仍有数据未消费/重试，立即重新调度
    const header = app.shm_pool.header;
    const ring_has_pending = header.tx_read_index.load(.monotonic) != header.tx_write_index.load(.monotonic);
    // 冷段（非 per-descriptor，每次 flush 一次）外提，主流程只剩调度裁决：
    if (popped >= budget or ring_has_pending or app.hasTxRetry()) {
        state.setAppTxScheduled(app, true);
        const drain_shard = app.drain_shard;
        if (drain_shard < state.MAX_SHARDS) {
            sched.flags.hot[drain_shard].tx_work_pending.store(true, .release);
        }
    }
    if (!ring_has_pending) {
        // §12.86 (T3.1): 先 load 检查 APP_TX_PENDING，已清零时跳过跨进程
        // header.flags 的 seq_cst locked fetchAnd RMW（每轮 flush 一次，多数
        // 轮标志已为 0；app 若在 load 后置位则由下方 index 复查/下轮保留）。
        if ((header.flags.load(.seq_cst) & zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING) != 0) {
            _ = header.flags.fetchAnd(~zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING, .seq_cst);
        }
        if (header.tx_read_index.load(.acquire) != header.tx_write_index.load(.acquire)) {
            _ = header.flags.fetchOr(zabi.shm_pool.ShmWakeFlags.APP_TX_PENDING, .seq_cst);
            state.setAppTxScheduled(app, true);
            const drain_shard = app.drain_shard;
            if (drain_shard < state.MAX_SHARDS) {
                sched.flags.hot[drain_shard].tx_work_pending.store(true, .release);
            }
        }
    }
    // 记录本次 flush 的 dispatch 有效批量
    _ = state_obs.counters.tx_flush_items.fetchAdd(popped, .monotonic);
    sampleDeliveryQueueDepth(app);
} // drainTxTrafficForApp 结束

/// Stuck-retry 守卫（回归修复 2026-10-18，冷路径，每次 flush 末尾一次）：
/// 本轮 hasTxRetry 但零进展（popped==0 且 !did_dispatch）时累计 stall_rounds；
/// 超阈值强制清空 retry FIFO 并释放 buffer，防止单条持久失败 retry 在 FIFO 中
/// 既不成功也不耗尽（exhaustion 仅 FIFO 满 256 触发）而 busy-loop。
/// 阈值：ALERT=8192 仅 warn 采样（不丢数据，可观测）；DROP=65536 强制
/// drainTxRetryBuffers（兜底防 livelock，视为 err）。有进展则复位计数。
fn handleRetryStallGuard(app: *App, popped: usize, did_dispatch: bool) void {
    if (app.hasTxRetry() and popped == 0 and !did_dispatch) {
        const stall_rounds = app.tx_retry_stall_rounds.fetchAdd(1, .monotonic) +% 1;
        if (stall_rounds == TX_RETRY_STALL_ALERT or (stall_rounds % TX_RETRY_STALL_ALERT == 0 and stall_rounds < TX_RETRY_STALL_DROP)) {
            std.log.warn("TX retry stall detected app_id={} stall_rounds={} retry_count={} (transient backpressure, not dropping)", .{ app.app_id, stall_rounds, app.txRetryCount() });
        }
        if (stall_rounds == TX_RETRY_STALL_DROP) {
            const dropped = app.drainTxRetryBuffers();
            _ = app.tx_retry_exhausted.fetchAdd(dropped, .monotonic);
            app.tx_retry_stall_rounds.store(0, .monotonic);
            std.log.err("TX retry stuck for {} rounds, force-dropped {} retries app_id={} (livelock guard)", .{ TX_RETRY_STALL_DROP, dropped, app.app_id });
        }
    } else {
        app.tx_retry_stall_rounds.store(0, .monotonic);
    }
}

/// delivery queue 深度采样（冷路径）：每 64 次 flush 采样一次，避免高频 atomic
/// 开销。thread-local 计数器使每个 CPU 独立，规避跨 CPU cache line 竞争。
fn sampleDeliveryQueueDepth(app: *App) void {
    const tlr = struct {
        threadlocal var tick: u32 = 0;
    };
    tlr.tick +%= 1;
    if (tlr.tick & 63 == 0) {
        const dq_depth = app.delivery_queue.len();
        _ = state_obs.counters.delivery_queue_depth_sum.fetchAdd(dq_depth, .monotonic);
        _ = state_obs.counters.delivery_queue_depth_samples.fetchAdd(1, .monotonic);
        var prev = state_obs.counters.delivery_queue_depth_max.load(.monotonic);
        while (dq_depth > prev) {
            if (state_obs.counters.delivery_queue_depth_max.cmpxchgWeak(prev, dq_depth, .monotonic, .monotonic)) |cur| {
                prev = cur;
            } else {
                break;
            }
        }
    }
}

fn takeTxWork(work_flag: anytype, force_scan: bool) bool {
    // 在扫描前消费当前通知。扫描运行期间
    // 发布的生产者会为下一轮扫描留下新的 true 位；
    // 之后用 CAS 清除 true 可能抹掉并发的 true。
    // 先 load 快速判空，避免空轮每次都做 xchg；load(false) 后新置的 true
    // 会保留到下一轮（本轮无需扫描，因消费发生在 load 之前）。
    if (force_scan) return true;
    if (!work_flag.load(.acquire)) return false;
    return work_flag.swap(false, .acq_rel);
}

test "tx_drain: TX work published during a drain remains pending for the next scan" {
    var work_flag = std.atomic.Value(bool).init(true);
    try std.testing.expect(takeTxWork(&work_flag, false));
    // 生产者在前一通知于消费者取走后发布。
    work_flag.store(true, .release);
    try std.testing.expect(takeTxWork(&work_flag, false));
    try std.testing.expect(!takeTxWork(&work_flag, false));
    try std.testing.expect(takeTxWork(&work_flag, true));
}

/// 内联快路径：无本 shard TX 工作/ARP 到期时直接返回 false，避免每次空轮
/// 承担 drainTxTrafficSlow 的大栈帧（[MAX_DRAIN_APPS]*App）与寄存器保存序言。
pub inline fn drainTxTraffic(shard_idx: u16, cfg: *const config.Config) bool {
    if (shard_idx >= state.MAX_SHARDS) return false;
    const work_flag = &sched.flags.hot[shard_idx].tx_work_pending;
    const tick_slot = &sched.flags.drain_tick[shard_idx].value;
    tick_slot.* +%= 1;
    const tick = tick_slot.*;
    const force_scan = (tick & 32767) == 0;
    const deadline = sched.flags.hot[shard_idx].udp_arp_retry_deadline.load(.acquire);
    const now_ns = if (deadline != std.math.maxInt(u64)) @import("../../runtime/core/runtime_tx.zig").monotonicNowNs() else 0;
    const due = deadline != std.math.maxInt(u64) and now_ns >= deadline;
    const has_work = takeTxWork(work_flag, force_scan);
    const poll_pending = !has_work and !due and (tick & 15) == 0 and state.drainShardHasPendingTx(shard_idx);
    if (!has_work and !due and !poll_pending) return false;
    return drainTxTrafficSlow(shard_idx, cfg, tick, due, now_ns, force_scan);
}

fn drainTxTrafficSlow(shard_idx: u16, cfg: *const config.Config, tick: u32, due: bool, now_ns: u64, force_scan: bool) bool {
    if (due) _ = sched.flags.hot[shard_idx].udp_arp_retry_deadline.swap(std.math.maxInt(u64), .acq_rel);
    const do_sample = (tick & 1023) == 0;

    // ── 批量锁获取：只在本 drain shard 的固定槽位表上做快照 ──
    // P10.5: TX drain 不再扫描全局 App 注册表。固定槽位由 App 发布/摘除
    // 路径维护，快照时 retainProducer，保证锁外 drain 期间 teardown 不能释放 App。
    var local_apps: [state.MAX_DRAIN_APPS]*App = undefined;
    if (do_sample) {
        _ = state_obs.counters.drain_tx_total.fetchAdd(1, .monotonic);
        _ = state_obs.counters.drain_tx_per_shard[shard_idx].fetchAdd(1, .monotonic);
        const t0 = trace.monotonicNowNs();
        const copy_count = state.retainDrainApps(shard_idx, &local_apps);
        if (due) for (local_apps[0..copy_count]) |app| drainUdpArpRetries(app, now_ns);
        const t1 = trace.monotonicNowNs();
        _ = state_obs.counters.drain_apps_lock_calls.fetchAdd(1, .monotonic);
        _ = state_obs.counters.drain_apps_lock_wait_ns.fetchAdd(t1 - t0, .monotonic);
        return drainRetainedApps(shard_idx, force_scan, &local_apps, copy_count, do_sample, cfg);
    }

    const copy_count = state.retainDrainApps(shard_idx, &local_apps);
    if (due) for (local_apps[0..copy_count]) |app| drainUdpArpRetries(app, now_ns);
    return drainRetainedApps(shard_idx, force_scan, &local_apps, copy_count, do_sample, cfg);
}

test "tx_drain: retry oldest-age stamp tracks empty to non-empty and clears on drain" {
    const testing = std.testing;
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);

    const probe_ns = @import("../../common/util.zig").monotonicNowNs() + 5 * std.time.ns_per_ms;
    try testing.expectEqual(@as(u64, 0), app.txRetryOldestAgeNs(probe_ns));
    try testing.expect(app.enqueueTxRetry(.{ .conn_id = 501, .buf_index = 0, .offset = 0, .len = 1, .flags = 0 }));
    const after_enqueue_ns = @import("../../common/util.zig").monotonicNowNs() + 5 * std.time.ns_per_ms;
    try testing.expect(app.txRetryOldestAgeNs(after_enqueue_ns) >= 5 * std.time.ns_per_ms);
    var desc: ShmDescriptor = undefined;
    try testing.expect(app.dequeueTxRetry(&desc));
    try testing.expectEqual(@as(u64, 0), app.txRetryOldestAgeNs(after_enqueue_ns));
    try testing.expectEqual(@as(u64, 0), app.tx_retry_first_ns.load(.acquire));
}

test "tx_drain: concurrent close and IO drain retry access preserves FIFO accounting" {
    const testing = std.testing;
    var app: App = undefined;
    app.tx_retry_lock = .{};
    app.tx_retry_head = 0;
    app.tx_retry_tail = 0;
    app.tx_retry_count = 0;
    app.tx_retry_first_ns = .init(0);
    app.tx_retry_exhausted = .init(0);

    const Shared = struct {
        app: *App,
        consumed: std.atomic.Value(u64) = .init(0),
        consumed_sum: std.atomic.Value(u64) = .init(0),
        duplicate_or_invalid: std.atomic.Value(bool) = .init(false),
        producers_done: std.atomic.Value(bool) = .init(false),
        seen: [64]std.atomic.Value(u64) = [_]std.atomic.Value(u64){.init(0)} ** 64,

        fn markSeen(self: *@This(), conn_id: u64) void {
            const producer = conn_id / 1_000_000;
            const seq = conn_id % 1_000_000;
            if ((producer != 1 and producer != 2) or seq >= 2000) {
                self.duplicate_or_invalid.store(true, .release);
                return;
            }
            const index: usize = @intCast((producer - 1) * 2000 + seq);
            const word = index / 64;
            const bit: u6 = @intCast(index % 64);
            const mask = @as(u64, 1) << bit;
            if ((self.seen[word].fetchOr(mask, .acq_rel) & mask) != 0)
                self.duplicate_or_invalid.store(true, .release);
        }

        fn produce(self: *@This(), producer_id: u64) void {
            var seq: u64 = 0;
            while (seq < 2000) {
                const desc = ShmDescriptor{
                    .conn_id = producer_id * 1_000_000 + seq,
                    .buf_index = 0,
                    .offset = 0,
                    .len = 1,
                    .flags = 0,
                };
                if (self.app.enqueueTxRetry(desc)) {
                    seq += 1;
                    continue;
                }
                std.Thread.yield() catch std.atomic.spinLoopHint();
            }
        }

        fn consume(self: *@This()) void {
            var desc: ShmDescriptor = undefined;
            while (true) {
                if (self.app.dequeueTxRetry(&desc)) {
                    _ = self.consumed.fetchAdd(1, .monotonic);
                    _ = self.consumed_sum.fetchAdd(desc.conn_id, .monotonic);
                    self.markSeen(desc.conn_id);
                } else if (self.producers_done.load(.acquire) and self.app.txRetryCount() == 0) {
                    return;
                } else {
                    std.Thread.yield() catch std.atomic.spinLoopHint();
                }
            }
        }
    };
    var shared = Shared{ .app = &app };
    const producer_one = try std.Thread.spawn(.{}, Shared.produce, .{ &shared, 1 });
    const producer_two = try std.Thread.spawn(.{}, Shared.produce, .{ &shared, 2 });
    const consumer_one = try std.Thread.spawn(.{}, Shared.consume, .{&shared});
    const consumer_two = try std.Thread.spawn(.{}, Shared.consume, .{&shared});
    producer_one.join();
    producer_two.join();
    shared.producers_done.store(true, .release);
    consumer_one.join();
    consumer_two.join();

    var expected_sum: u64 = 0;
    var producer_id: u64 = 1;
    while (producer_id <= 2) : (producer_id += 1) {
        var seq: u64 = 0;
        while (seq < 2000) : (seq += 1) expected_sum += producer_id * 1_000_000 + seq;
    }
    try testing.expectEqual(@as(u64, 4000), shared.consumed.load(.monotonic));
    try testing.expectEqual(expected_sum, shared.consumed_sum.load(.monotonic));
    try testing.expect(!shared.duplicate_or_invalid.load(.acquire));
    try testing.expectEqual(@as(usize, 0), app.txRetryCount());
    try testing.expectEqual(@as(u64, 0), app.tx_retry_first_ns.load(.acquire));
}
