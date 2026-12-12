//! 共享会话表（Phase 3）：跨分片只读查找。
const std = @import("std");
const cache_line = @import("cache_line.zig");
const session_mod = @import("../core/session.zig");

/// SharedSessionTable — 共享会话表 (Phase 3)
///
/// 设计要点：
/// - 持有所有 shard 的 zlstack SessionTable 指针
/// - 每个 Processing 线程独占写入自己的分片
/// - 任意线程可只读读取任意分片 (跨 shard 查找)
/// - 解决 RSS 错位导致连接丢包问题
///
/// 使用方式：
/// const st = runtime.shared_session_table.?;
/// // 写入自己的分片 (独占)
/// const my_shard = st.getShard(my_shard_idx);
/// my_shard.createConn(...);
/// // 读取其他线程的分片 (只读)
/// const other_shard = st.getShard(other_shard_idx);
/// other_shard.containsConn(conn_id);
pub const SharedSessionTable = struct {
    allocator: std.mem.Allocator,
    /// shard 数量
    shard_count: usize,
    /// 所有 shard 的 SessionTable 指针
    shards: []*session_mod.SessionTable,

    // ============================================================================
    // 构造/析构
    // ============================================================================

    /// 从所有 shard 的 SessionTable 引用创建共享实例
    pub fn init(allocator: std.mem.Allocator, shard_tables: []*session_mod.SessionTable) !*SharedSessionTable {
        const shard_count = shard_tables.len;
        const shards = try allocator.alloc(*session_mod.SessionTable, shard_count);
        for (0..shard_count) |i| {
            shards[i] = shard_tables[i];
        }

        const self = try allocator.create(SharedSessionTable);
        self.* = SharedSessionTable{
            .allocator = allocator,
            .shard_count = shard_count,
            .shards = shards,
        };
        return self;
    }

    /// 释放资源 (不释放下属 SessionTable)
    pub fn deinit(self: *SharedSessionTable) void {
        self.allocator.free(self.shards);
        self.allocator.destroy(self);
    }

    // ============================================================================
    // 分片访问
    // ============================================================================

    /// 获取指定 shard 的 SessionTable (只读或独占写)
    /// 调用者必须遵守：仅 shard_idx 线程写入
    pub fn getShard(self: *const SharedSessionTable, shard_idx: usize) *session_mod.SessionTable {
        std.debug.assert(shard_idx < self.shard_count);
        return self.shards[shard_idx];
    }

    // ============================================================================
    // 跨 shard 查找
    // ============================================================================

    /// 跨所有 shard 查找连接 (只读)
    /// 用于 RX 线程收到其他 shard 的数据包时定位连接
    pub fn findConnAcrossShards(self: *const SharedSessionTable, conn_id: u64) ?*session_mod.SessionTable {
        for (self.shards) |shard| {
            if (shard.containsConn(conn_id)) {
                return shard;
            }
        }
        return null;
    }

    /// 通过 (shard_idx, zlink_slot) 跨 shard 定位连接 ID
    /// 消除全局锁竞争与单 slot 跨 shard 哈希碰撞
    pub fn lookupConnByShardAndSlot(self: *const SharedSessionTable, shard_idx: usize, zlink_slot: u32) ?u64 {
        if (shard_idx >= self.shard_count) return null;
        return self.shards[shard_idx].lookupConnByZlinkSlotOnly(zlink_slot);
    }

    /// 跨所有 shard 查找监听器 (只读)
    pub fn findListenerAcrossShards(self: *const SharedSessionTable, listener_id: u64) ?*session_mod.SessionTable {
        for (self.shards) |shard| {
            if (shard.containsListener(listener_id)) {
                return shard;
            }
        }
        return null;
    }

    /// 跨所有 shard 按端口查找监听器
    pub fn findListenerByPortAcrossShards(self: *const SharedSessionTable, port: u16) ?*session_mod.SessionTable {
        for (self.shards) |shard| {
            if (shard.findListenerByPort(port) != null) {
                return shard;
            }
        }
        return null;
    }

    // ============================================================================
    // 统计
    // ============================================================================

    /// 获取所有 shard 的活跃连接数
    pub fn totalActiveConns(self: *const SharedSessionTable) usize {
        var total: usize = 0;
        for (self.shards) |shard| {
            total += shard.countConns();
        }
        return total;
    }

    /// 获取所有 shard 的活跃监听器数
    pub fn totalActiveListeners(self: *const SharedSessionTable) usize {
        var total: usize = 0;
        for (self.shards) |shard| {
            total += shard.countListeners();
        }
        return total;
    }

    // ============================================================================
    // 分片策略
    // ============================================================================

    /// 基于 conn_id 提取 shard 索引 (高 8 位)
    /// 与现有 shardForConn 策略保持一致
    pub fn shardFromConnId(conn_id: u64) usize {
        return @as(usize, @intCast(conn_id >> @import("../common/types.zig").SHARD_SHIFT));
    }

    /// 基于五元组哈希分配连接到 shard
    pub fn shardForTuple(
        local_ip: u32,
        local_port: u16,
        remote_ip: u32,
        remote_port: u16,
        shard_count: usize,
    ) usize {
        var h: u64 = local_ip;
        h = h *% 0x9E3779B97F4A7C15;
        h ^= remote_ip;
        h = h *% 0x9E3779B97F4A7C15;
        h ^= @as(u64, local_port) << 16 | remote_port;
        h = h *% 0x9E3779B97F4A7C15;
        return @as(usize, @intCast(h >> 32)) % shard_count;
    }
};
