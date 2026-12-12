//! Runtime 注册表与健康世代：注册/注销/查找与 O(1) 快路径。
//!
//! 从 ingress_router.zig 拆出（runtime 生命周期）。以 `anytype` 接收路由器，
//! 锁、监听表与 flow/cid 表的清扫仍由路由器类型提供。

const std = @import("std");
const ingress_cid = @import("ingress_cid.zig");
const RUNTIME_ID_BASE = ingress_cid.RUNTIME_ID_BASE;
const RUNTIME_SLOT_LOOKUP_SIZE = ingress_cid.RUNTIME_SLOT_LOOKUP_SIZE;
const RUNTIME_SLOT_INVALID = ingress_cid.RUNTIME_SLOT_INVALID;
const flow_table = @import("ingress_flow_table.zig");
const RuntimeRecord = flow_table.RuntimeRecord;
const route_types = @import("ingress_route_types.zig");
const AppRuntimeHandle = route_types.AppRuntimeHandle;
const RouteRejectReason = route_types.RouteRejectReason;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;

pub fn registerRuntime(self: anytype, handle: AppRuntimeHandle, pressure: u32) !void {
    self.control_lock.lock();
    defer self.control_lock.unlock();
    for (self.runtimes, 0..) |*record, i| {
        if (record.used and record.handle.slot == handle.slot) {
            if (record.handle.generation != handle.generation) return error.StaleGeneration;
            record.pressure = pressure;
            updateSlotLookup(self, handle.slot, @intCast(i));
            return;
        }
    }
    for (self.runtimes, 0..) |*record, i| {
        if (!record.used) {
            record.* = .{ .used = true, .handle = handle, .healthy = true, .pressure = pressure };
            record.fast_healthy.store(true, .release);
            record.health_epoch.store(1, .release);
            updateSlotLookup(self, handle.slot, @intCast(i));
            return;
        }
    }
    return error.ListenerTableFull;
}

/// 更新直接 slot→index 查找表。必须在（P1-PERF）
/// control_lock 下调用。使用 .release，使 findRuntimeFast 的 .acquire 可见。
pub fn updateSlotLookup(self: anytype, slot: u32, runtimes_index: u16) void {
    if (slot >= RUNTIME_ID_BASE) {
        const offset = slot - RUNTIME_ID_BASE;
        if (offset < RUNTIME_SLOT_LOOKUP_SIZE) {
            self.runtime_slot_lookup[offset].store(runtimes_index, .release);
        }
    }
}

/// 清除直接 slot→index 查找表条目。（P1-PERF）
pub fn clearSlotLookup(self: anytype, slot: u32) void {
    if (slot >= RUNTIME_ID_BASE) {
        const offset = slot - RUNTIME_ID_BASE;
        if (offset < RUNTIME_SLOT_LOOKUP_SIZE) {
            self.runtime_slot_lookup[offset].store(RUNTIME_SLOT_INVALID, .release);
        }
    }
}

pub fn hasRuntime(self: anytype, handle: AppRuntimeHandle) bool {
    const mutable_self = @constCast(self);
    mutable_self.control_lock.lock();
    defer mutable_self.control_lock.unlock();
    return findRuntimeLocked(mutable_self, handle) != null;
}

pub fn setRuntimeHealth(self: anytype, handle: AppRuntimeHandle, healthy: bool, pressure: u32) !void {
    self.control_lock.lock();
    defer self.control_lock.unlock();
    const record = try runtimeRecordLocked(self, handle);
    if (record.healthy != healthy) _ = record.health_epoch.fetchAdd(1, .acq_rel);
    record.healthy = healthy;
    record.fast_healthy.store(healthy, .release);
    record.pressure = pressure;
}

pub fn unregisterRuntime(self: anytype, handle: AppRuntimeHandle) !void {
    self.control_lock.lock();
    defer self.control_lock.unlock();
    const record = try runtimeRecordLocked(self, handle);
    // P1-PERF：在使记录失效前清除直接 slot→index 查找。
    clearSlotLookup(self, handle.slot);
    record.* = .{};
    for (self.listener_entries) |*entry| {
        if (entry.state.load(.monotonic) == SLOT_USED) {
            var write_idx: usize = 0;
            var i: usize = 0;
            while (i < entry.targets_count) : (i += 1) {
                if (!entry.targets[i].same(handle)) {
                    entry.targets[write_idx] = entry.targets[i];
                    write_idx += 1;
                }
            }
            _ = entry.seq.fetchAdd(1, .acq_rel);
            entry.targets_count = @intCast(write_idx);
            if (entry.targets_count == 0) {
                entry.state.store(SLOT_TOMBSTONE, .release);
                entry.key = .{ .port = 0, .protocol = 0 };
                entry.exclusive = false;
            }
            _ = entry.seq.fetchAdd(1, .acq_rel);
        }
    }
    for (self.shards) |*shard| {
        shard.lock.lock();
        defer shard.lock.unlock();
        for (shard.flow_entries) |*entry| {
            if (entry.state.load(.monotonic) == SLOT_USED and entry.target.same(handle))
                shard.markFlowTombstoneLocked(entry);
        }
    }
    // CID 路由表同样按 runtime 归属清扫：App 退出后残留条目会让 RX 侧
    // 命中一个已失效的 shard，虽然 health_epoch 校验会兜住，但显式删除
    // 才能让新连接立刻复用同一 CID 而不用等 idle 过期。
    for (self.cid_shards) |*shard| {
        shard.lock.lock();
        defer shard.lock.unlock();
        for (shard.entries) |*entry| {
            if (entry.state.load(.monotonic) == SLOT_USED and entry.target.same(handle))
                shard.markTombstoneLocked(self, entry);
        }
    }
}

pub fn runtimeCount(self: anytype) usize {
    const mutable_self = @constCast(self);
    mutable_self.control_lock.lock();
    defer mutable_self.control_lock.unlock();
    var count: usize = 0;
    for (mutable_self.runtimes) |record| {
        if (record.used) count += 1;
    }
    return count;
}

pub fn validateTargetLocked(self: anytype, target: AppRuntimeHandle) RouteRejectReason!void {
    const record = try runtimeRecordLocked(self, target);
    if (!record.healthy) return error.RuntimeUnavailable;
}

pub fn findRuntimeFast(self: anytype, handle: AppRuntimeHandle) ?*const RuntimeRecord {
    // P1-PERF：O(1) 直接索引查找取代 O(n) 线性扫描。
    // 查找表在 control_lock 下以 .release 写入；
    // 已建立流快路径以 .acquire 读取。
    if (handle.slot >= RUNTIME_ID_BASE) {
        const offset = handle.slot - RUNTIME_ID_BASE;
        if (offset < RUNTIME_SLOT_LOOKUP_SIZE) {
            const idx = self.runtime_slot_lookup[offset].load(.acquire);
            if (idx != RUNTIME_SLOT_INVALID and idx < self.runtimes.len) {
                const record = &self.runtimes[idx];
                if (record.used and record.handle.same(handle)) return record;
            }
        }
    }
    // 回退：对超出预期范围的句柄做线性扫描
    // （例如使用非标准 slot 值的测试上下文）。
    for (self.runtimes) |*record| {
        if (record.used and record.handle.same(handle)) return record;
    }
    return null;
}

pub fn runtimeHealthEpochLocked(self: anytype, handle: AppRuntimeHandle) u64 {
    for (self.runtimes) |record| {
        if (record.used and record.handle.same(handle)) return record.health_epoch.load(.acquire);
    }
    return 0;
}

/// CID 表登记专用的无锁健康世代读取：登记发生在 RX 热路径（不持 control_lock），
/// 而本表 miss 是安全的（回退五元组路由），所以宁可用可能陈旧的 epoch 也不能
/// 在数据面抢控制锁。epoch 不符时 lookupCidRoute 会当 miss 处理并重新登记。
pub fn runtimeHealthEpochFast(self: anytype, handle: AppRuntimeHandle) u64 {
    const record = findRuntimeFast(self, handle) orelse return 0;
    return record.health_epoch.load(.acquire);
}

pub fn runtimeRecordLocked(self: anytype, handle: AppRuntimeHandle) RouteRejectReason!*RuntimeRecord {
    return findRuntimeLocked(self, handle) orelse {
        if (hasRuntimeSlotLocked(self, handle.slot)) return error.StaleGeneration;
        return error.RuntimeUnavailable;
    };
}

pub fn findRuntimeLocked(self: anytype, handle: AppRuntimeHandle) ?*RuntimeRecord {
    for (@constCast(self).runtimes) |*record| {
        if (record.used and record.handle.same(handle)) return record;
    }
    return null;
}

pub fn hasRuntimeSlotLocked(self: anytype, slot: u32) bool {
    for (self.runtimes) |record| {
        if (record.used and record.handle.slot == slot) return true;
    }
    return false;
}
