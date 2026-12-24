//! Lease 分配、验证与回收（lane_lease_manager）。
//
// 从 app_io_lane.zig 提取的 Lease 管理状态机：
// - CompletionToken 绑定/验证（bindCompletionToken / validateCompletionToken / issueLeaseToken）
// - Lease slot 分配与回收（markLease* / findFreeLeaseSlot / leaseSlot / leaseSlotById）
// - 哈希探测（leaseHash / leaseSlotOffset / lease_hot 镜像）
//
// 这些函数接收 *AppIoLane 参数（与 physical_rx_reclaim.zig / tx_egress.zig / rx_ingress.zig
// 相同模式），app_io_lane.zig 的同名方法变为薄委托。
const std = @import("std");
const zlink = @import("zlink");
const lease_mod = @import("../../io/buffer_lease.zig");
const typed_lease = @import("../../io/lease_state.zig");
const binding = @import("../core/binding_snapshot.zig");
const lane_mod = @import("../app/app_io_lane.zig");
const AppIoLane = lane_mod.AppIoLane;
const LeaseToken = lane_mod.AppIoLane.LeaseToken;
const LeaseSlot = lane_mod.AppIoLane.LeaseSlot;
const LeaseHot = lane_mod.AppIoLane.LeaseHot;
const LaneError = lane_mod.LaneError;
const LeaseTableSize = lane_mod.AppIoLane.LeaseTableSize;

pub fn authority(self: *const AppIoLane) *const typed_lease.OwnerAuthority {
    return @ptrCast(&self.authority_cookie);
}

pub fn bindCompletionToken(self: *const AppIoLane, token: *typed_lease.CompletionToken, buffer_id: u32, generation: u32) LaneError!void {
    if (!self.isLive()) return error.InvalidLeaseToken;
    token.bind(
        authority(
            self,
        ),
        @as(*const anyopaque, @ptrCast(self)),
        self.backend_queue_id,
        buffer_id,
        generation,
    ) catch return error.InvalidLeaseToken;
    const snapshot = self.binding_snapshot orelse return error.InvalidLeaseToken;
    token.attachBinding(snapshot.capability) catch return error.InvalidLeaseToken;
}

pub fn validateCompletionToken(self: *const AppIoLane, token: *const typed_lease.CompletionToken, buffer_id: u32, generation: u32) LaneError!void {
    if (!self.isLive()) return error.InvalidLeaseToken;
    token.validateBinding(
        authority(
            self,
        ),
        @as(*const anyopaque, @ptrCast(self)),
        self.backend_queue_id,
        buffer_id,
        generation,
    ) catch return error.InvalidLeaseToken;
    const snapshot = self.binding_snapshot orelse return error.InvalidLeaseToken;
    token.validateCapability(snapshot.capability) catch return error.InvalidLeaseToken;
}

pub fn issueLeaseToken(self: *const AppIoLane, buffer_id: u32, generation: u32, token: *typed_lease.CompletionToken) LaneError!LeaseToken {
    if (!self.isLive() or generation == 0) return error.InvalidLeaseToken;
    validateCompletionToken(self, token, buffer_id, generation) catch return error.InvalidLeaseToken;
    return .{ .data = .{
        .owner_cookie = @as(*const anyopaque, @ptrCast(self)),
        .queue_id = self.backend_queue_id,
        .buffer_id = buffer_id,
        .generation = generation,
        .completion_token = token,
    } };
}

pub fn prepareLease(self: *AppIoLane, slot: *LeaseSlot, buffer_id: u32, physical_owner_core: u16) !void {

    // 复用的账本槽位会获得新的 token 对象。重用旧 token
    // 会让陈旧副本继承新租约纪元的权威。
    slot.completion_token = typed_lease.CompletionToken.init();
    try bindCompletionToken(self, &slot.completion_token, buffer_id, slot.lease.generation);
    slot.binding_capability = self.bindingCapability();
    slot.lease.completion_token = &slot.completion_token;
    slot.lease.completion_incarnation = slot.completion_token.incarnationId();
    slot.lease.physical_owner_core = physical_owner_core;
}

/// 基于哈希的租约槽查找。返回匹配 buffer_id 的槽或
/// 新准入的第一个空闲槽。最坏探测次数 = table_size，但
/// 哈希起始下标使平均探测数在 75% 负载下仍接近 1–2。
/// 标记租约槽已占用：清除空闲位图位。
pub fn markLeaseAllocated(self: *AppIoLane, idx: usize) void {
    const word = idx >> 6;
    const bit = idx & 63;
    if (word < self.lease_free_bitmap.len) {
        self.lease_free_bitmap[word] &= ~(@as(u64, 1) << @intCast(bit));
    }
}

/// 标记租约槽空闲：设置空闲位图位。
pub fn markLeaseFree(self: *AppIoLane, idx: usize) void {
    const word = idx >> 6;
    const bit = idx & 63;
    if (word < self.lease_free_bitmap.len) {
        self.lease_free_bitmap[word] |= @as(u64, 1) << @intCast(bit);
    }
}

/// 属于 self.leases 的指针的槽下标。调用方必须
/// 传入 leases 数组内的指针；否则该值
/// 无意义（越界偏移会被位图路径拒绝）。
pub inline fn leaseSlotOffset(self: *AppIoLane, slot: *LeaseSlot) usize {
    const base = @intFromPtr(&self.leases);
    return (@intFromPtr(slot) -% base) / @sizeOf(LeaseSlot);
}

/// 统一的租约状态写入：slot.used=true 并清除位图。依赖
/// self.leases 拥有 *slot —— 所有调用方均通过 leaseSlot /
/// leaseSlotById / 直接 leases 数组获取指针，因此普遍成立。
pub fn markLeaseBusy(self: *AppIoLane, slot: *LeaseSlot) void {
    slot.used = true;
    const idx = leaseSlotOffset(self, slot);
    // 同时刷新热镜像：used 与规范 id 字段。
    self.lease_hot[idx].used = 1;
    self.lease_hot[idx].buffer_id = slot.lease.buffer_id;
    self.lease_hot[idx].lease_id = slot.lease.lease_id;
    self.lease_hot[idx].generation = slot.lease.generation;
    markLeaseAllocated(self, idx);
    self.active_leases += 1;
    const home_idx = leaseHash(slot.lease.buffer_id);
    const probe_dist = (idx -% home_idx) & (LeaseTableSize - 1);
    if (probe_dist > self.max_probe_depth) {
        self.max_probe_depth = @intCast(probe_dist);
    }
}

/// 统一的租约状态写入：slot.used=false 并设置位图。
pub fn markLeaseFreeSlot(self: *AppIoLane, slot: *LeaseSlot) void {
    slot.used = false;
    const idx = leaseSlotOffset(self, slot);
    self.lease_hot[idx].used = 0;
    markLeaseFree(self, idx);
    self.active_leases -|= 1;
    if (self.active_leases == 0) {
        self.max_probe_depth = 0;
    }
}

/// 先通过空闲位图查找空闲租约槽，再回退到
/// 权威线性扫描。slot.used 仍是唯一事实来源。
/// 返回槽下标，便于调用方索引 self.leases。
pub fn findFreeLeaseSlot(self: *AppIoLane, start: usize) ?usize {
    const mask = LeaseTableSize - 1;
    var idx = start & mask;
    // 快路径：位图字探测。置位几乎肯定空闲；
    // 若已陈旧（used=true）仍会校验并继续下一位。
    const word_start = idx >> 6;
    var word = idx & 63;
    var w = word_start;
    var word_probes: usize = 0;
    while (word_probes < self.lease_free_bitmap.len) : (word_probes += 1) {
        const remaining = self.lease_free_bitmap[w] & (@as(u64, std.math.maxInt(u64)) << @intCast(word));
        if (remaining != 0) {
            const bit = @ctz(remaining);
            const candidate = (w << 6) | bit;
            // 24B 热镜像（768KB）替代 288B LeaseSlot（9MB）的 used 探测，
            // 避免随机 candidate 首次触碰大数组导致的缓存缺失；镜像由
            // markLeaseBusy/markLeaseFreeSlot 唯一维护，与槽位严格同步。
            if (self.lease_hot[candidate].used == 0) {
                return candidate;
            }
            // 陈旧的 1 位：清除后继续扫描各位。
            self.lease_free_bitmap[w] &= ~(@as(u64, 1) << @intCast(bit));
        }
        word = 0;
        w = (w + 1) % self.lease_free_bitmap.len;
    }
    // 回退：从头执行权威线性扫描（同样先查热镜像）。
    var probes: usize = 0;
    while (probes < LeaseTableSize) : (probes += 1) {
        if (self.lease_hot[idx].used == 0) return idx;
        idx = (idx + 1) & mask;
    }
    return null;
}

/// 将指针派生的 buffer_id 散布到整张租约表。来自同一 slab 的
/// 裸指针共享低位（所有槽 128B 对齐），否则表哈希
/// 在并发 RX 下会坍缩到约 128 个桶。乘法
/// 雪崩散布输入，使每个 buffer_id 落到不同区域。
pub inline fn leaseHash(buffer_id: u32) usize {
    var h = @as(u32, @intCast(buffer_id));
    h *%= 0x9E3779B1;
    h ^= h >> 16;
    h *%= 0x85EBCA6B;
    h ^= h >> 13;
    h *%= 0xC2B2AE35;
    h ^= h >> 16;
    return @as(usize, h & (LeaseTableSize - 1));
}

pub fn leaseSlot(self: *AppIoLane, buffer_id: u32) ?*LeaseSlot {

    // Idx 是指针派生 id 的散布哈希；buffer_id 本身
    // 从不改动，因此所有跨路径比较保持一致。
    var idx: usize = leaseHash(buffer_id);
    var probes: usize = 0;
    var free_idx: ?usize = null;
    const mask = LeaseTableSize - 1;
    const probe_limit = if (self.active_leases == 0) 1 else @min(@as(usize, self.max_probe_depth) + 1, LeaseTableSize);
    while (probes < probe_limit) : (probes += 1) {
        // lease_hot 为 1.5MB，且探测位置在频繁变动下
        // 伪随机；预取后续两个槽以隐藏 L2/L3 缺失延迟。
        const next_idx = (idx + 1) & mask;
        const next2_idx = (idx + 2) & mask;
        @prefetch(&self.lease_hot[next_idx], .{ .cache = .data, .rw = .read, .locality = 2 });
        @prefetch(&self.lease_hot[next2_idx], .{ .cache = .data, .rw = .read, .locality = 2 });
        const hot = &self.lease_hot[idx];
        if (hot.used != 0) {
            if (hot.buffer_id == buffer_id) {
                const slot = &self.leases[idx];
                if (slot.used and slot.lease.buffer_id == buffer_id) return slot;
            }
        } else if (free_idx == null) {
            free_idx = idx;
        }
        idx = next_idx;
    }
    if (free_idx == null) free_idx = findFreeLeaseSlot(self, idx);
    if (free_idx) |fidx| return &self.leases[fidx];
    // 有界账本已满属于背压，绝不意味着可以驱逐
    // 活动归属记录。调用方必须失败关闭，并保留
    // 源 envelope/PacketBuf 以显式回滚或回收。
    return null;
}

/// 严格基于哈希的租约查找：从哈希下标起，最多扫描
/// max_probe_depth + 1 次。若 active_leases == 0，立即返回 null，探测 0 次。
pub fn leaseSlotById(self: *AppIoLane, buffer_id: u32) ?*LeaseSlot {
    if (self.active_leases == 0) return null;
    var idx: usize = leaseHash(buffer_id);
    var probes: usize = 0;
    const mask = LeaseTableSize - 1;
    const probe_limit = @min(@as(usize, self.max_probe_depth) + 1, LeaseTableSize);
    while (probes < probe_limit) : (probes += 1) {
        const next_idx = (idx + 1) & mask;
        const next2_idx = (idx + 2) & mask;
        @prefetch(&self.lease_hot[next_idx], .{ .cache = .data, .rw = .read, .locality = 2 });
        @prefetch(&self.lease_hot[next2_idx], .{ .cache = .data, .rw = .read, .locality = 2 });
        const hot = &self.lease_hot[idx];
        if (hot.used != 0 and hot.buffer_id == buffer_id) {
            const slot = &self.leases[idx];
            // 镜像只是缓存，绝非权威：返回前校验完整
            // 槽位，以防在回滚/回收过渡期间
            // 观察到陈旧的发布。
            if (slot.used and slot.lease.buffer_id == buffer_id) return slot;
        }
        idx = next_idx;
    }
    return null;
}
