//! 共享网络状态快照（Phase 1）：ARP/NDP/路由。
const std = @import("std");
const zlink = @import("../adapter/zlink_types.zig");

/// SharedNetCache — 共享网络状态 (Phase 1)
///
/// 包含 ARP 缓存、NDP 邻居缓存、路由表的只读快照
/// 现阶段从主分片 engine 初始化时提取，后续阶段将演进为 RCU 模式
pub const SharedNetCache = struct {
    allocator: std.mem.Allocator,
    /// 当前缓存快照 (原子指针，支持 RCU 无锁读)
    current: std.atomic.Value(*const NetCacheInner),

    /// 内部缓存快照
    pub const NetCacheInner = struct {
        arp_cache: zlink.arp.ArpCache,
        ndp_cache: zlink.icmpv6.NeighborCache,
        routes: zlink.route.RouteTable,
        generation: u64,
    };

    /// 获取当前缓存快照 (无锁读取)
    pub fn get(self: *const SharedNetCache) *const NetCacheInner {
        return self.current.load(.acquire);
    }

    /// 初始化 SharedNetCache
    /// 从主分片 engine 的原始缓存复制一份快照
    pub fn init(
        allocator: std.mem.Allocator,
        arp: zlink.arp.ArpCache,
        ndp: zlink.icmpv6.NeighborCache,
        routes: zlink.route.RouteTable,
    ) !*SharedNetCache {
        const inner = try allocator.create(NetCacheInner);
        inner.* = NetCacheInner{
            .arp_cache = arp,
            .ndp_cache = ndp,
            .routes = routes,
            .generation = 0,
        };

        const self = try allocator.create(SharedNetCache);
        self.* = SharedNetCache{
            .allocator = allocator,
            .current = std.atomic.Value(*const NetCacheInner).init(inner),
        };
        return self;
    }

    /// 释放所有资源
    pub fn deinit(self: *SharedNetCache) void {
        const inner = self.current.load(.acquire);
        self.allocator.destroy(@constCast(inner));
        self.allocator.destroy(self);
    }
};
