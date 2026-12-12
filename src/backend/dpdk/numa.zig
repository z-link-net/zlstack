//! NUMA 节点查询与绑定模块。
//! 提供获取端口 NUMA 节点、当前核心 ID 以及检查核心 NUMA 亲和性的功能。

const std = @import("std");
const c = @import("c.zig");

// 获取指定端口所在的 NUMA 节点 ID
pub fn getPortNumaNode(port_id: u16) u16 {
    const socket_id = c.rte_eth_dev_socket_id(port_id);
    return if (socket_id >= 0) @intCast(socket_id) else 0;
}

// 获取当前运行的逻辑核心 ID
pub fn getCurrentLcore() u16 {
    return @intCast(c.rte_lcore_id());
}

// 获取指定逻辑核心所在的 NUMA 节点 ID
pub fn getNumaNodeOfLcore(lcore_id: u16) u16 {
    const socket_id = c.rte_lcore_to_socket_id(@intCast(lcore_id));
    return @intCast(socket_id);
}

// 检查当前核心是否在目标 NUMA 节点上，不在则返回 false
pub fn bindToNumaNode(numa_node: u16) bool {
    const lcore_id = getCurrentLcore();
    const current_numa = getNumaNodeOfLcore(lcore_id);

    if (current_numa == numa_node) {
        return true;
    }

    std.log.info("DPDK: lcore {} on NUMA {}, target NUMA {}", .{ lcore_id, current_numa, numa_node });
    return false;
}
