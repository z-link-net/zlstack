//! AppRuntime 的 listener/conn 状态查询。
//! 从 app_runtime.zig 拆分：listener/conn 状态查询（listenerPort、pendingAccept、udpPort 等）。
const AppRuntime = @import("app_runtime.zig").AppRuntime;

pub fn listenerPort(self: *AppRuntime, handle: u64) ?u16 {
    if (self.protocol.listenerPort(handle)) |p| return p;
    for (self.app_shards) |*shard| {
        if (shard.protocol.listenerPort(handle)) |p| return p;
    }
    return null;
}

pub fn listenerHasPendingAccept(self: *AppRuntime, handle: u64) bool {
    const port = self.listenerPort(handle) orelse return false;
    if (self.app_shards.len <= 1) return self.protocol.listenerHasPendingAccept(handle);
    const per_shard = self.listener_shard_handles.get(port) orelse return self.protocol.listenerHasPendingAccept(handle);
    for (per_shard, 0..) |shard_handle, i| {
        if (i >= self.app_shards.len) break;
        if (self.app_shards[i].protocol.listenerHasPendingAccept(shard_handle)) return true;
    }
    return false;
}

pub fn udpPort(self: *AppRuntime, handle: u64) ?u16 {
    if (self.protocol.udpPort(handle)) |p| return p;
    for (self.app_shards) |shard| {
        if (shard.protocol.udpPort(handle)) |p| return p;
    }
    return null;
}

/// shard 本地 UDP 归属查询。App worker 只物化自身 Engine 产生的事件，
/// 因此所属 shard 具有权威性；
/// 仅当 App 不存在该下标的 shard 时，
/// 才回退查询 primary runtime。
pub fn udpPortForShard(self: *AppRuntime, shard_index: usize, handle: u64) ?u16 {
    if (shard_index < self.app_shards.len) {
        return self.app_shards[shard_index].protocol.udpPort(handle);
    }
    return self.protocol.udpPort(handle);
}

/// RX 物化快路径的无锁守卫：返回 false 表示该 shard
/// 与 primary runtime 都从未打开过 UDP socket，
/// 因而可以完全跳过逐事件的归属查询。
pub fn shardMayHaveUdpConns(self: *const AppRuntime, shard_index: usize) bool {
    if (shard_index < self.app_shards.len and
        self.app_shards[shard_index].protocol.udp_ports.isRegistered())
    {
        return true;
    }
    return self.protocol.udp_ports.isRegistered();
}

/// shard 本地可读性探测。recv 物化器用它来消除重复的
/// recv_ready 完成事件，而不是无限重排入队。
pub fn shardHasPendingRecv(self: *AppRuntime, shard_index: usize, handle: u64) bool {
    if (shard_index < self.app_shards.len) {
        return self.app_shards[shard_index].protocol.hasPendingRecv(handle);
    }
    return self.protocol.hasPendingRecv(handle);
}

pub fn connPeerInfo(self: *AppRuntime, handle: u64) @import("../../core/conn.zig").PeerInfo {
    const primary = self.protocol.connPeerInfo(handle);
    if (primary.family != 0) return primary;
    var fallback = primary;
    for (self.app_shards) |*shard| {
        const info = shard.protocol.connPeerInfo(handle);
        if (info.family != 0) return info;
        if (info.generation != 0 and fallback.generation == 0) fallback = info;
    }
    return fallback;
}

pub fn connConnectedAt(self: *AppRuntime, handle: u64) ?u64 {
    return self.protocol.connConnectedAt(handle);
}

pub fn connIsClosed(self: *AppRuntime, handle: u64) bool {
    return self.protocol.connIsClosed(handle);
}
