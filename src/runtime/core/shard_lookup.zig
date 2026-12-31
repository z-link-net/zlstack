//! Shard/Runtime 定位（shard_lookup）
//! 从 runtime.zig 拆分：conn/listener/queue → shard 定位、压力感知新流
//! Runtime 选择。以 *StackRuntime 为接收者，经 runtime.zig 重导出为方法。
const std = @import("std");
const zabi = @import("zlstack_abi");
const worker_mod = @import("../worker/worker.zig");
const runtime_registry_mod = @import("runtime_registry.zig");
const StackRuntime = @import("runtime.zig").StackRuntime;

/// 根据 conn_id 快速定位 shard（O(1) 查找，无线性扫描回退）
pub fn shardForConn(self: *StackRuntime, conn_id: u64) ?*worker_mod.AppRuntimeWorker {
    const shard_idx = zabi.Handle.decodeShard(conn_id);
    if (shard_idx >= self.shards.len) return null;
    return &self.shards[shard_idx];
}

/// 根据 listener_id 快速定位 shard（O(1) 查找，无线性扫描回退）
pub fn shardForListener(self: *StackRuntime, listener_id: u64) ?*worker_mod.AppRuntimeWorker {
    const shard_idx = zabi.Handle.decodeShard(listener_id);
    if (shard_idx >= self.shards.len) return null;
    return &self.shards[shard_idx];
}

pub fn shardForQueue(self: *StackRuntime, queue_id: u32) ?*worker_mod.AppRuntimeWorker {
    if (queue_id < self.shards.len and self.shards[queue_id].queue_id == queue_id) {
        return &self.shards[queue_id];
    }
    for (self.shards) |*shard| {
        if (shard.queue_id == queue_id) return shard;
    }
    return null;
}

/// 仅当运维显式启用压力门闸时才选择 Runtime。
/// 在描述符与租约交接端到端启用之前，正常的 Queue 本地数据面
/// 保持不变。
pub fn chooseRuntimeForNewFlow(self: *StackRuntime, flow_hash: u64) runtime_registry_mod.RuntimeError!u16 {
    if (!self.pressureAwareCapability().enabled()) return error.PressureAwareDisabled;
    return self.runtime_registry.chooseNewFlow(flow_hash);
}

/// 查找拥有物理 Queue 的 Registry 条目。Queue ID 不是
/// Runtime ID，因此交接校验必须使用 Registry 映射，
/// 而不是用任意 ID 索引分片或 Runtime 池。
pub fn runtimeForQueue(self: *StackRuntime, queue_id: u32) ?*runtime_registry_mod.RuntimeEntry {
    for (self.runtime_registry.entries[0..self.runtime_registry.count]) |*slot| {
        if (slot.entry.queue_id == queue_id) return &slot.entry;
    }
    return null;
}

pub fn primaryShard(self: *StackRuntime) *worker_mod.AppRuntimeWorker {
    return &self.shards[0];
}
