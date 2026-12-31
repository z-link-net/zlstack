//! runtime_tx.zig - TX 路径辅助函数
//
//! 从 runtime.zig 提取的 TX 相关逻辑：
//! - isArpPacket: ARP 包检测
//! - txQueueIdForPacket: 根据五元组查找 TX 队列
//! - monotonicNowNs: 单调时钟时间戳
//
//! 这些函数不依赖 StackRuntime，可独立测试
const std = @import("std");
const zlink = @import("zlink");

/// 检查数据包是否为 ARP 协议
/// 优先检查 OL_RX_ARP 元数据标志，避免重复解析以太网头部
pub inline fn isArpPacket(pkt: *zlink.buffer.PacketBuf) bool {
    if ((pkt.ol_flags & zlink.buffer.OL_RX_ARP) != 0) return true;
    if (pkt.data_len < 14) return false;
    const off = pkt.data_off;
    return (@as(u16, pkt.buf_addr[off + 12]) << 8 | pkt.buf_addr[off + 13]) == 0x0806;
}

/// 根据数据包五元组查找目标 TX 队列 ID
/// 解析 IPv4/TCP 头部，计算流哈希，查找会话获取 RX 队列 ID
pub fn txQueueIdForPacket(engine: *zlink.Engine, pkt: *zlink.buffer.PacketBuf) ?u16 {
    const data = zlink.buffer.slice(pkt);
    if (data.len < 34) return null;
    const eth_type = std.mem.readInt(u16, data[12..14], .big);
    if (eth_type != 0x0800) return null;
    const iph = data[14..];
    const version = iph[0] >> 4;
    if (version != 4) return null;
    const protocol = iph[9];
    if (protocol != 6) return null;
    // 合并读取：src_ip(4) + dst_ip(4) = 8 字节
    const ip_pair = std.mem.readInt(u64, iph[12..20], .big);
    const src_ip: u32 = @truncate(ip_pair >> 32);
    const dst_ip: u32 = @truncate(ip_pair);
    const ihl: usize = @as(usize, iph[0] & 0x0F) * 4;
    const transport = data[14 + ihl ..];
    if (transport.len < 4) return null;
    // 合并读取：src_port(2) + dst_port(2) = 4 字节
    const port_pair = std.mem.readInt(u32, transport[0..4], .big);
    const src_port: u16 = @truncate(port_pair >> 16);
    const dst_port: u16 = @truncate(port_pair);
    // 直接使用已解析的五元组计算哈希，避免重新解析包
    const hash: u32 = @as(u32, src_ip) ^ @as(u32, dst_ip) ^ port_pair;
    const res = engine.findSessionByTuple(src_ip, src_port, dst_ip, dst_port, hash);
    if (res) |r| {
        return engine.getTcpRxQueueId(r.conn);
    }
    return null;
}

/// 当 AppRuntime 没有物理队列 ID 时使用的稳定五元组哈希。
/// 刻意不使用报文序号，因为它对每个 TCP 段都会变化，
/// 会破坏 TX 侧的流亲和。
pub fn flowHashForPacket(pkt: *zlink.buffer.PacketBuf) ?u32 {
    const data = zlink.buffer.slice(pkt);
    if (data.len < 34) return null;
    if (std.mem.readInt(u16, data[12..14], .big) != 0x0800) return null;
    const iph = data[14..];
    if (iph[0] >> 4 != 4) return null;
    const ihl = @as(usize, iph[0] & 0x0f) * 4;
    if (ihl < 20 or iph.len < ihl + 4) return null;
    const ip_pair = std.mem.readInt(u64, iph[12..20], .big);
    const port_data = iph[ihl..];
    if (port_data.len < 4) return null;
    const ports = std.mem.readInt(u32, port_data[0..4], .big);
    const raw = @as(u32, @truncate(ip_pair >> 32)) ^ @as(u32, @truncate(ip_pair)) ^ ports ^ @as(u32, iph[9]);
    // 源端口位于 `ports` 的高 16 位，裸 XOR 会让低 16 位完全不含源端口。
    // FlowScheduler 的桶索引取决于这些低位，结果就是“同一个 App、不同连接”
    // 全部挤进同一个 4-way 桶，桶满后伪 LRU 互相覆盖，flow affinity 被打断。
    // 这里把高位折下来做一次 finalizer，让并发连接到同一端口也能散开。
    var h = raw;
    h ^= h >> 16;
    h *%= 0x7feb352d;
    h ^= h >> 15;
    return h;
}

test "runtime_tx: flow hash remains stable when TCP sequence changes" {
    var bytes: [64]u8 = [_]u8{0} ** 64;
    bytes[12] = 0x08;
    bytes[13] = 0x00;
    bytes[14] = 0x45;
    bytes[23] = 6;
    bytes[26] = 10;
    bytes[27] = 0;
    bytes[28] = 0;
    bytes[29] = 1;
    bytes[30] = 10;
    bytes[31] = 0;
    bytes[32] = 0;
    bytes[33] = 2;
    bytes[34] = 0x1F;
    bytes[35] = 0x90;
    bytes[36] = 0x00;
    bytes[37] = 0x50;
    var packet = zlink.buffer.PacketBuf.init(&bytes);
    packet.data_len = bytes.len;
    const first = flowHashForPacket(&packet) orelse return error.TestUnexpectedResult;
    bytes[38] = 0xAA;
    bytes[39] = 0xBB;
    try std.testing.expectEqual(first, flowHashForPacket(&packet).?);
}

/// 获取单调时钟时间戳（纳秒）
/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
pub const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

// ============================================================================
// TX 排队辅助（从 runtime.zig 迁移，Step 1）
//
// 这些函数接收 *StackRuntime 参数，通过懒加载 @import 避免循环依赖。
// runtime.zig 的同名 pub fn 变为薄委托，保持调用方不感知迁移。
// ============================================================================

const AppTxAccounting = @import("runtime.zig").AppTxAccounting;
const StackRuntime = @import("runtime.zig").StackRuntime;
const object_identity = @import("object_identity.zig");
const typed_tx_descriptor = @import("../../io/typed_tx_descriptor.zig");
const app_context_mod = @import("../app/app_context.zig");

/// 汇总所有 Shard 的 Typed TX 排队统计（从 StackRuntime 方法迁出）
pub fn appTxAccounting(self: *StackRuntime) AppTxAccounting {
    var result = AppTxAccounting{};
    for (self.shards) |*shard| {
        result.typed_enqueued += shard.app_tx_descriptor_mailbox.enqueued.load(.monotonic);
        result.typed_dequeued += shard.app_tx_descriptor_mailbox.dequeued.load(.monotonic);
        result.typed_pending += shard.app_tx_descriptor_mailbox.depth() + shard.app_tx_fair_scheduler.len();
        result.typed_mailbox_drops += shard.app_tx_descriptor_mailbox.dropped_full.load(.monotonic);
        result.typed_validation_drops += shard.app_tx_descriptor_drops.load(.monotonic);
        result.typed_drained += shard.app_tx_descriptor_drained.load(.monotonic);
        result.typed_bytes += shard.app_tx_descriptor_bytes.load(.monotonic);
        result.typed_fair_served_descriptors += shard.app_tx_fair_scheduler.served_descriptors.load(.monotonic);
        result.typed_fair_served_bytes += shard.app_tx_fair_scheduler.served_bytes.load(.monotonic);
        result.typed_fair_budget_yields += shard.app_tx_fair_scheduler.budget_yields.load(.monotonic);
    }
    return result;
}

/// P7 仅含值的类型化 TX 准入（从 StackRuntime 方法迁出）
/// App PacketBuf 快照为描述符，QueueOwner 在验证 generation 后再分配物理缓冲。
pub fn enqueueAppTxDescriptor(
    self: *StackRuntime,
    handle: object_identity.AppRuntimeHandle,
    packet: *const zlink.buffer.PacketBuf,
) !void {
    const manager = app_context_mod.getAppStackManager();
    const context = manager.getAppContextForRuntimeHandleRetained(handle) orelse {
        _ = self.app_tx_stale_drops.fetchAdd(1, .monotonic);
        return error.StaleAppRuntime;
    };
    defer context.releaseIngress();
    if (!context.is_running.load(.acquire) or !context.stack_runtime.runtimeHandle().same(handle)) {
        _ = self.app_tx_stale_drops.fetchAdd(1, .monotonic);
        return error.StaleAppRuntime;
    }
    _ = try enqueueAppTxDescriptorInner(self, handle, packet, true);
}

/// Owner 侧类型化 TX 快速路径（从 StackRuntime 方法迁出）
/// 调用者已在 App 自身的执行上下文中，跳过 per-frame 保留查找。
pub fn enqueueAppTxDescriptorForOwner(
    self: *StackRuntime,
    context: *app_context_mod.AppContext,
    handle: object_identity.AppRuntimeHandle,
    packet: *const zlink.buffer.PacketBuf,
) !void {
    if (!context.is_running.load(.acquire) or !context.stack_runtime.runtimeHandle().same(handle)) {
        _ = self.app_tx_stale_drops.fetchAdd(1, .monotonic);
        return error.StaleAppRuntime;
    }
    _ = try enqueueAppTxDescriptorInner(self, handle, packet, true);
}

/// Owner 侧无唤醒版本：返回目标物理 shard index，由调用方批量 flushTxWakes。
pub fn enqueueAppTxDescriptorForOwnerNoWake(
    self: *StackRuntime,
    context: *app_context_mod.AppContext,
    handle: object_identity.AppRuntimeHandle,
    packet: *const zlink.buffer.PacketBuf,
) !u16 {
    if (!context.is_running.load(.acquire) or !context.stack_runtime.runtimeHandle().same(handle)) {
        _ = self.app_tx_stale_drops.fetchAdd(1, .monotonic);
        return error.StaleAppRuntime;
    }
    return @intCast(try enqueueAppTxDescriptorInner(self, handle, packet, false));
}

/// 内部：按 flow hash 选择目标 Shard 并推入 TypedTxDescriptor Mailbox
fn enqueueAppTxDescriptorInner(
    self: *StackRuntime,
    handle: object_identity.AppRuntimeHandle,
    packet: *const zlink.buffer.PacketBuf,
    do_wake: bool,
) !usize {
    const queue_count: usize = if (self.topology) |topology|
        @min(@as(usize, @intCast(topology.queue_count)), self.shards.len)
    else
        self.activeProtocolShardCount();
    if (queue_count == 0) {
        _ = self.app_tx_target_drops.fetchAdd(1, .monotonic);
        return error.NoPhysicalQueue;
    }
    const flow_hash = flowHashForPacket(@constCast(packet)) orelse 0;
    var item = if (packet.free_cb != null)
        typed_tx_descriptor.TypedTxDescriptor.fromPacketRef(handle, @constCast(packet), flow_hash)
    else
        try typed_tx_descriptor.TypedTxDescriptor.fromPacket(handle, packet, flow_hash);
    const target_shard_idx: usize = if (queue_count == 1) 0 else @as(usize, flow_hash) % queue_count;
    if (target_shard_idx >= self.shards.len) {
        _ = self.app_tx_target_drops.fetchAdd(1, .monotonic);
        return error.NoPhysicalQueue;
    }
    const target = &self.shards[target_shard_idx];
    item.target_queue_id = target.queue_id;
    if (!target.app_tx_descriptor_mailbox.push(item)) {
        return error.AppTxDescriptorMailboxFull;
    }
    if (do_wake) {
        @import("../../ipc/uds/state.zig").wakeShard(@intCast(target_shard_idx));
    }
    return target_shard_idx;
}
