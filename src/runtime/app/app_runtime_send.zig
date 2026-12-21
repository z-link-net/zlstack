//! 从 app_runtime.zig 拆分（纯搬移，行为逐字节一致）：App 发送族（send/sendTo/sendLent/批量 dispatch）及其 handle→shard 解析辅助。
const std = @import("std");
const config_access = @import("../../config_access.zig");
const app_handle = @import("app_handle.zig");
const app_protocol = @import("app_protocol_runtime.zig");
const FlowKey = @import("../datapath/ingress_router.zig").FlowKey;
const AppRuntime = @import("app_runtime.zig").AppRuntime;

const SEND_BATCH_TICKET_CAPACITY: usize = 32;
const SEND_BATCH_GROUP_CAPACITY: usize = 16;

/// 解析拥有不透明 conn 句柄的 AppShard 协议运行时。
pub fn protocolForHandle(self: *AppRuntime, conn_handle: u64) ?*app_protocol.AppProtocolRuntime {
    const binding = app_handle.global().resolve(conn_handle) orelse return null;
    if (binding.shard_index < self.app_shards.len) return self.app_shards[binding.shard_index].protocol;
    return null;
}

pub fn send(self: *AppRuntime, conn_handle: u64, data: []const u8) !usize {
    const protocol = protocolForHandle(self, conn_handle) orelse self.protocol;
    const bytes = if (self.protocol_command_lane_enabled.load(.acquire))
        try protocol.submitSend(conn_handle, data)
    else
        try protocol.send(conn_handle, data);
    _ = self.shardFlushTxToIoBounded(protocol.shard_index, 256);
    return bytes;
}

pub fn sendTo(self: *AppRuntime, conn_handle: u64, dst_ip: u32, dst_port: u16, data: []const u8) !usize {
    const protocol = resolveUdpProtocolForFlow(self, conn_handle, dst_ip, dst_port);
    const bytes = try protocol.sendTo(conn_handle, dst_ip, dst_port, data);
    _ = self.shardFlushTxToIoBounded(protocol.shard_index, 256);
    return bytes;
}

pub fn resolveUdpProtocolForFlow(self: *AppRuntime, handle_or_port: u64, dst_ip: u32, dst_port: u16) *app_protocol.AppProtocolRuntime {
    if (protocolForHandle(self, handle_or_port)) |p| return p;
    if (handle_or_port <= 65535) {
        const port = @as(u16, @intCast(handle_or_port));
        self.udp_handles_lock.lock();
        defer self.udp_handles_lock.unlock();
        if (self.udp_shard_handles.get(port)) |handles| {
            if (handles.len > 0) {
                // 使用与 ingress 相同的规范化元组，使回复能利用
                // 接收 shard 已学到的邻居。
                if (self.protocol.context.protocolEngine()) |engine| {
                    const key = FlowKey.ipv4(engine.cfg.iface.ip, port, dst_ip, dst_port, 17);
                    const idx = self.shardForFlowKey(&key);
                    if (idx < handles.len) if (protocolForHandle(self, handles[idx])) |p| return p;
                }
                if (protocolForHandle(self, handles[0])) |p| return p;
            }
        }
    }
    return self.protocol;
}

test "app_runtime_send: IPv4 UDP reply uses the ingress shard" {
    var cfg = config_access.get().*;
    cfg.backend = .tap;
    cfg.app_shard_count = 4;
    const runtime = try AppRuntime.create(std.testing.allocator, 804, 1003, cfg);
    defer runtime.deinit();
    const port: u16 = 18764;
    const primary = try runtime.openUdp(port);
    const local_ip = runtime.protocol.context.protocolEngine().?.cfg.iface.ip;
    const peer_ip: u32 = 0xc0000202;
    for (40000..40032) |raw_port| {
        const peer_port: u16 = @intCast(raw_port);
        const key = FlowKey.ipv4(peer_ip, peer_port, local_ip, port, 17);
        const owner = runtime.app_shards[runtime.shardForFlowKey(&key)].protocol;
        try std.testing.expectEqual(owner, resolveUdpProtocolForFlow(runtime, port, peer_ip, peer_port));
        try std.testing.expectEqual(runtime.protocol, resolveUdpProtocolForFlow(runtime, primary, peer_ip, peer_port));
    }
}

fn resolveUdpProtocolForHandle(self: *AppRuntime, handle_or_port: u64) *app_protocol.AppProtocolRuntime {
    return resolveUdpProtocolForFlow(self, handle_or_port, 0, 0);
}

/// daemon 的 App TX drain 使用的批量 UDP sendTo。所有条目共享
/// 一次协议锁获取，摊薄了在 PPS 高负载下主导 UDP TX 性能的
/// 逐包加锁/解锁开销。
/// 若有条目需要重试（瞬时背压）则返回 true。
pub fn sendToBatchForDispatch(self: *AppRuntime, items: []app_protocol.SendToBatchItem) bool {
    if (items.len == 0) return false;
    if (self.app_shards.len <= 1) {
        const protocol = resolveUdpProtocolForFlow(self, items[0].handle_or_port, items[0].dst_ip, items[0].dst_port);
        protocol.lockProtocol();
        defer {
            protocol.unlockProtocol();
            _ = self.shardFlushTxToIoBounded(protocol.shard_index, 256);
        }
        return protocol.sendToBatchLocked(items);
    }

    const Group = struct {
        protocol: *app_protocol.AppProtocolRuntime,
        items: [256]app_protocol.SendToBatchItem = undefined,
        original_indices: [256]usize = undefined,
        count: usize = 0,
    };
    var groups: [16]Group = undefined;
    var group_count: usize = 0;

    for (items, 0..) |item, idx| {
        const protocol = resolveUdpProtocolForFlow(self, item.handle_or_port, item.dst_ip, item.dst_port);
        var g_idx: usize = 0;
        while (g_idx < group_count and groups[g_idx].protocol != protocol) : (g_idx += 1) {}
        if (g_idx == group_count) {
            if (group_count < groups.len) {
                groups[group_count] = .{ .protocol = protocol };
                group_count += 1;
            } else {
                g_idx = 0;
            }
        }
        const g = &groups[g_idx];
        if (g.count < g.items.len) {
            g.items[g.count] = item;
            g.original_indices[g.count] = idx;
            g.count += 1;
        }
    }

    var retry_pending = false;
    for (groups[0..group_count]) |*g| {
        if (g.count == 0) continue;
        g.protocol.lockProtocol();
        const group_retry = g.protocol.sendToBatchLocked(g.items[0..g.count]);
        g.protocol.unlockProtocol();
        _ = self.shardFlushTxToIoBounded(g.protocol.shard_index, 256);
        if (group_retry) retry_pending = true;
        for (g.items[0..g.count], 0..) |res_item, k| {
            items[g.original_indices[k]] = res_item;
        }
    }
    return retry_pending;
}

/// 直接 UMEM 借出零拷贝发送（AppShard worker 执行帧构建 +
/// LentTxItem 投递到 queue-0 owner）。仅命令通道模式支持。
pub fn sendLentWithGen(self: *AppRuntime, app: *@import("../../ipc/uds/app.zig").App, conn_handle: u64, chunk_idx: u32, generation: u32, data: []const u8) !app_protocol.SendLentResult {
    if (!self.protocol_command_lane_enabled.load(.acquire)) return error.NotSupported;
    const protocol = protocolForHandle(self, conn_handle) orelse self.protocol;
    return protocol.submitSendLentWithGen(app, conn_handle, chunk_idx, generation, data);
}

pub fn sendLent(self: *AppRuntime, app: *@import("../../ipc/uds/app.zig").App, conn_handle: u64, chunk_idx: u32, data: []const u8) !app_protocol.SendLentResult {
    return self.sendLentWithGen(app, conn_handle, chunk_idx, 0, data);
}

/// daemon 的 App TX drain 使用的 owner 命令批处理。在每个有界窗口内
/// 按 AppShard 对条目分组，避免交错的连接
/// 把每条命令退化成单项批次。各连接的条目顺序
/// 保持不变；TCP 连接彼此独立，
/// 因此跨连接重排对 App 不可观测。
pub fn sendBatchForDispatch(self: *AppRuntime, items: []app_protocol.SendBatchItem) !void {
    var start: usize = 0;
    while (start < items.len) {
        const window_end = @min(start + SEND_BATCH_TICKET_CAPACITY, items.len);
        if (!self.protocol_command_lane_enabled.load(.acquire)) {
            // 兼容模式没有 owner lane。保持环顺序，
            // 并在遇到首个瞬时结果时停止。
            for (items[start..window_end]) |*item| {
                const protocol = protocolForHandle(self, item.handle) orelse self.protocol;
                const result = protocol.send(item.handle, item.data);
                if (result) |bytes| {
                    item.result_bytes = bytes;
                    item.result_done = true;
                    if (bytes < item.data.len) break;
                } else |err| {
                    item.result_error = err;
                    item.result_done = true;
                    if (err == error.WouldBlock or err == error.NoMem) break;
                }
            }
            start = window_end;
            continue;
        }

        const BatchGroup = struct {
            protocol: *app_protocol.AppProtocolRuntime,
            items: [SEND_BATCH_TICKET_CAPACITY]app_protocol.SendBatchItem = undefined,
            original_indices: [SEND_BATCH_TICKET_CAPACITY]usize = undefined,
            count: usize = 0,
        };
        var groups: [SEND_BATCH_GROUP_CAPACITY]BatchGroup = undefined;
        var group_count: usize = 0;
        var last_handle: ?u64 = null;
        var last_proto: ?*app_protocol.AppProtocolRuntime = null;
        for (items[start..window_end], 0..) |item, relative_index| {
            const protocol = if (last_handle != null and last_handle.? == item.handle)
                last_proto.?
            else blk: {
                const p = protocolForHandle(self, item.handle) orelse self.protocol;
                last_handle = item.handle;
                last_proto = p;
                break :blk p;
            };
            var group_index: usize = 0;
            while (group_index < group_count and groups[group_index].protocol != protocol) : (group_index += 1) {}
            if (group_index == group_count) {
                if (group_count < groups.len) {
                    groups[group_count] = .{ .protocol = protocol };
                    group_count += 1;
                } else {
                    group_index = 0;
                }
            }
            const group = &groups[group_index];
            group.items[group.count] = item;
            group.original_indices[group.count] = start + relative_index;
            group.count += 1;
        }

        // 在等待任一 shard 之前先发布所有独立的 shard 命令。旧的
        // begin/finish 配对在 IO drain 中把 shard A 与 shard B 串行化，
        // 尽管它们的 Engine 与 worker 彼此独立。
        // ticket 与条目存储一直存活到
        // 对应 owner 完成。
        var tickets: [SEND_BATCH_GROUP_CAPACITY]app_protocol.SendBatchTicket = undefined;
        var begun: [SEND_BATCH_GROUP_CAPACITY]bool = [_]bool{false} ** SEND_BATCH_GROUP_CAPACITY;
        for (groups[0..group_count], 0..) |*group, group_index| {
            group.protocol.beginSendBatch(group.items[0..group.count], &tickets[group_index]) catch |err| {
                if (err != error.WouldBlock and err != error.NoMem) {
                    for (group.items[0..group.count]) |*item| {
                        item.result_error = err;
                        item.result_done = true;
                    }
                }
                // 命令 lane 已满时，本组保持原样留给
                // 重试 FIFO。其他 shard 组仍彼此独立，
                // 应在本窗口照常发布。
                continue;
            };
            begun[group_index] = true;
        }
        for (groups[0..group_count], 0..) |*group, group_index| {
            if (!begun[group_index]) continue;
            group.protocol.finishSendBatch(&tickets[group_index]) catch |err| {
                for (group.items[0..group.count]) |*item| {
                    if (!item.result_done) {
                        item.result_error = err;
                        item.result_done = true;
                    }
                }
                continue;
            };
            _ = self.shardFlushTxToIoBounded(group.protocol.shard_index, 256);
        }

        // 即使后续组无法入队，也要把已完成的组拷回。
        // 重试路径用 result_done 区分这些
        // 条目与未触碰的后缀。
        for (groups[0..group_count]) |*group| {
            for (group.items[0..group.count], 0..) |item, item_index| {
                items[group.original_indices[item_index]] = item;
            }
        }
        start = window_end;
    }
}

/// daemon TX drain 使用的批量 UMEM 出借零拷贝分发。
/// 按目标 AppShard 对条目分组，并把每组作为单条命令提交，
/// 摊薄协议锁与 IPC 开销。
pub fn sendLentBatchForDispatch(self: *AppRuntime, app: *@import("../../ipc/uds/app.zig").App, items: []app_protocol.SendLentBatchItem) !void {
    var start: usize = 0;
    while (start < items.len) {
        const window_end = @min(start + SEND_BATCH_TICKET_CAPACITY, items.len);
        if (!self.protocol_command_lane_enabled.load(.acquire)) {
            for (items[start..window_end]) |*item| {
                const protocol = protocolForHandle(self, item.handle) orelse self.protocol;
                const result = protocol.sendLentLocked(app, item.handle, item.chunk_idx, item.generation, item.data);
                if (result) |res| {
                    item.result_bytes = res.bytes;
                    item.transferred_ownership = res.transferred_ownership;
                    item.result_done = true;
                    if (res.bytes < item.data.len) break;
                } else |err| {
                    item.result_error = err;
                    item.result_done = true;
                    if (err == error.WouldBlock or err == error.NoMem) break;
                }
            }
            start = window_end;
            continue;
        }

        const LentBatchGroup = struct {
            protocol: *app_protocol.AppProtocolRuntime,
            items: [SEND_BATCH_TICKET_CAPACITY]app_protocol.SendLentBatchItem = undefined,
            original_indices: [SEND_BATCH_TICKET_CAPACITY]usize = undefined,
            count: usize = 0,
        };
        var groups: [SEND_BATCH_GROUP_CAPACITY]LentBatchGroup = undefined;
        var group_count: usize = 0;
        var last_handle: ?u64 = null;
        var last_proto: ?*app_protocol.AppProtocolRuntime = null;
        for (items[start..window_end], 0..) |item, relative_index| {
            const protocol = if (last_handle != null and last_handle.? == item.handle)
                last_proto.?
            else blk: {
                const p = protocolForHandle(self, item.handle) orelse self.protocol;
                last_handle = item.handle;
                last_proto = p;
                break :blk p;
            };
            var group_index: usize = 0;
            while (group_index < group_count and groups[group_index].protocol != protocol) : (group_index += 1) {}
            if (group_index == group_count) {
                if (group_count < groups.len) {
                    groups[group_count] = .{ .protocol = protocol };
                    group_count += 1;
                } else {
                    group_index = 0;
                }
            }
            const group = &groups[group_index];
            group.items[group.count] = item;
            group.original_indices[group.count] = start + relative_index;
            group.count += 1;
        }

        var tickets: [SEND_BATCH_GROUP_CAPACITY]app_protocol.SendLentBatchTicket = undefined;
        var begun: [SEND_BATCH_GROUP_CAPACITY]bool = [_]bool{false} ** SEND_BATCH_GROUP_CAPACITY;
        for (groups[0..group_count], 0..) |*group, group_index| {
            group.protocol.beginSendLentBatch(app, group.items[0..group.count], &tickets[group_index]) catch |err| {
                if (err != error.WouldBlock and err != error.NoMem) {
                    for (group.items[0..group.count]) |*item| {
                        item.result_error = err;
                        item.result_done = true;
                    }
                }
                continue;
            };
            begun[group_index] = true;
        }
        for (groups[0..group_count], 0..) |*group, group_index| {
            if (!begun[group_index]) continue;
            group.protocol.finishSendLentBatch(&tickets[group_index]) catch |err| {
                for (group.items[0..group.count]) |*item| {
                    if (!item.result_done) {
                        item.result_error = err;
                        item.result_done = true;
                    }
                }
                continue;
            };
            _ = self.shardFlushTxToIoBounded(group.protocol.shard_index, 256);
        }

        for (groups[0..group_count]) |*group| {
            for (group.items[0..group.count], 0..) |item, item_index| {
                items[group.original_indices[item_index]] = item;
            }
        }
        start = window_end;
    }
}
