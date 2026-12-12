//! Listener 表探测：合法性、哈希与开放寻址查找/分配。
//!
//! 从 ingress_router.zig 拆出（数据面热路径的纯表操作）。不持有路由器状态。

const std = @import("std");
const route_types = @import("ingress_route_types.zig");
const ListenerKey = route_types.ListenerKey;
const SLOT_EMPTY = route_types.SLOT_EMPTY;
const SLOT_USED = route_types.SLOT_USED;
const SLOT_TOMBSTONE = route_types.SLOT_TOMBSTONE;
const flow_table = @import("ingress_flow_table.zig");
const ListenerEntry = flow_table.ListenerEntry;

pub fn listenerValidProtocol(protocol: u8) bool {
    return protocol == 6 or protocol == 17;
}

pub fn listenerHash(key: ListenerKey) usize {
    const val: u32 = @as(u32, key.port) | (@as(u32, key.protocol) << 16);
    return @intCast(std.hash.Wyhash.hash(0, std.mem.asBytes(&val)));
}

pub fn findListenerSlot(entries: []const ListenerEntry, key: ListenerKey) ?*const ListenerEntry {
    if (entries.len == 0 or !listenerValidProtocol(key.protocol)) return null;
    const mask = entries.len - 1;
    const start = listenerHash(key) & mask;
    var probes: usize = 0;
    while (probes < entries.len) : (probes += 1) {
        const entry = &entries[(start + probes) & mask];
        const s0 = entry.seq.load(.acquire);
        if (s0 & 1 != 0) continue;
        const state = entry.state.load(.acquire);
        switch (state) {
            SLOT_EMPTY => return null,
            SLOT_TOMBSTONE => {},
            SLOT_USED => {
                if (entry.key.eql(key)) {
                    const s1 = entry.seq.load(.acquire);
                    if (s1 == s0 and s1 & 1 == 0) return entry;
                }
            },
            else => {},
        }
    }
    return null;
}

pub fn findListenerEntryLocked(entries: []ListenerEntry, key: ListenerKey) ?*ListenerEntry {
    if (entries.len == 0 or !listenerValidProtocol(key.protocol)) return null;
    const mask = entries.len - 1;
    const start = listenerHash(key) & mask;
    var probes: usize = 0;
    while (probes < entries.len) : (probes += 1) {
        const entry = &entries[(start + probes) & mask];
        switch (entry.state.load(.monotonic)) {
            SLOT_EMPTY => return null,
            SLOT_TOMBSTONE => {},
            SLOT_USED => {
                if (entry.key.eql(key)) {
                    return entry;
                }
            },
            else => {
                std.log.warn("ingress_router: corrupt listener slot state in findListenerSlotLocked", .{});
                return null;
            },
        }
    }
    return null;
}

pub fn findOrAllocListenerSlotLocked(entries: []ListenerEntry, key: ListenerKey) ?*ListenerEntry {
    if (entries.len == 0 or !listenerValidProtocol(key.protocol)) return null;
    const mask = entries.len - 1;
    const start = listenerHash(key) & mask;
    var probes: usize = 0;
    var first_tombstone: ?*ListenerEntry = null;
    while (probes < entries.len) : (probes += 1) {
        const entry = &entries[(start + probes) & mask];
        switch (entry.state.load(.monotonic)) {
            SLOT_EMPTY => {
                return first_tombstone orelse entry;
            },
            SLOT_TOMBSTONE => {
                if (first_tombstone == null) first_tombstone = entry;
            },
            SLOT_USED => {
                if (entry.key.eql(key)) {
                    return entry;
                }
            },
            else => {
                std.log.warn("ingress_router: corrupt listener slot state in findOrAllocListenerSlotLocked", .{});
                return first_tombstone;
            },
        }
    }
    return first_tombstone;
}
