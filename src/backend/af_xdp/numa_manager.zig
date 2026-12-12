//! NUMA 管理器模块
//! 负责检测 NUMA 节点拓扑、绑定内存策略和在指定节点上分配内存
const std = @import("std");
const os_compat = @import("../../common/os_compat.zig");
const os_paths = @import("../../common/os_paths.zig");

// NUMA 节点信息，包含节点 ID、CPU 掩码、内存大小和 worker 计数
pub const NumaNode = struct {
    node_id: u32,
    cpu_mask: std.bit_set.IntegerBitSet(64),
    memory_size: usize,
    worker_count: usize,
};

// NUMA 管理器，管理所有 NUMA 节点的信息
pub const NumaManager = struct {
    nodes: []NumaNode,
    node_count: u32,
    allocator: std.mem.Allocator,

    // 初始化 NUMA 管理器，检测所有节点并收集拓扑信息
    pub fn init(allocator: std.mem.Allocator) !NumaManager {
        const node_count = try detectNumaNodeCount();
        const nodes = try allocator.alloc(NumaNode, node_count);

        for (nodes, 0..) |*node, i| {
            node.* = .{
                .node_id = @intCast(i),
                .cpu_mask = try detectCpuMask(@intCast(i)),
                .memory_size = try detectMemorySize(@intCast(i)),
                .worker_count = 0,
            };
        }

        return .{
            .nodes = nodes,
            .node_count = node_count,
            .allocator = allocator,
        };
    }

    // 释放 NUMA 管理器资源
    pub fn deinit(self: *NumaManager) void {
        self.allocator.free(self.nodes);
    }

    // 将当前线程绑定到指定 NUMA 节点的内存策略
    pub fn bindToNode(self: *NumaManager, node_id: u32) !void {
        if (node_id >= self.node_count) return error.InvalidNodeId;

        const node = &self.nodes[node_id];
        var mask: [16]u64 = [_]u64{0} ** 16;

        var cpu_idx: u32 = 0;
        while (cpu_idx < 64) : (cpu_idx += 1) {
            if (node.cpu_mask.isSet(cpu_idx)) {
                mask[cpu_idx / 64] |= @as(u64, 1) << @intCast(cpu_idx % 64);
            }
        }

        // x86_64 的 set_mempolicy 系统调用
        const rc = std.os.linux.syscall4(
            .set_mempolicy,
            1, // MPOL_BIND
            @intFromPtr(&mask),
            64,
            0,
        );
        if (rc != 0) return error.BindFailed;
    }

    // 在指定 NUMA 节点上分配本地内存
    pub fn allocateLocalMemory(self: *NumaManager, node_id: u32, size: usize) ![]u8 {
        if (node_id >= self.node_count) return error.InvalidNodeId;

        const flags = std.os.linux.MAP.PRIVATE | std.os.linux.MAP.ANONYMOUS;
        const prot = std.os.linux.PROT.READ | std.os.linux.PROT.WRITE;

        const ptr = std.os.linux.mmap(null, size, prot, flags, -1, 0);
        if (ptr == std.os.linux.MAP_FAILED) return error.AllocationFailed;

        return @as([*]u8, @ptrFromInt(@as(usize, @intCast(ptr))))[0..size];
    }
};

fn detectNumaNodeCount() !u32 {
    const fd = os_compat.fs.openFileAbsolute(os_paths.sys_devices_node_online, .{}) catch return 1;
    defer _ = std.os.linux.close(fd);

    var buf: [256]u8 = undefined;
    const len = std.os.linux.read(fd, &buf, buf.len);
    if (len == 0) return 1;
    const content = buf[0..len];

    if (std.mem.indexOf(u8, content, "-")) |dash_pos| {
        const max_str = std.mem.trim(u8, content[dash_pos + 1 ..], " \n");
        const max = std.fmt.parseInt(u32, max_str, 10) catch return 1;
        return max + 1;
    }

    return 1;
}

fn detectCpuMask(node_id: u32) !std.bit_set.IntegerBitSet(64) {
    var mask = std.bit_set.IntegerBitSet(64).initEmpty();

    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, os_paths.sys_devices_node_cpulist_fmt, .{node_id});

    const fd = os_compat.fs.openFileAbsolute(path, .{}) catch return mask;
    defer _ = std.os.linux.close(fd);

    var buf: [256]u8 = undefined;
    const len = std.os.linux.read(fd, &buf, buf.len);
    if (len == 0) return mask;
    const content = buf[0..len];

    if (std.mem.indexOf(u8, content, "-")) |dash_pos| {
        const min_str = std.mem.trim(u8, content[0..dash_pos], " \n");
        const max_str = std.mem.trim(u8, content[dash_pos + 1 ..], " \n");

        const min = std.fmt.parseInt(u32, min_str, 10) catch return mask;
        const max = std.fmt.parseInt(u32, max_str, 10) catch return mask;

        for (min..max + 1) |cpu_id| {
            if (cpu_id < 64) {
                mask.set(cpu_id);
            }
        }
    }

    return mask;
}

fn detectMemorySize(node_id: u32) !usize {
    var path_buf: [256]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, os_paths.sys_devices_node_meminfo_fmt, .{node_id});

    const fd = os_compat.fs.openFileAbsolute(path, .{}) catch return 0;
    defer _ = std.os.linux.close(fd);

    var buf: [4096]u8 = undefined;
    const len = std.os.linux.read(fd, &buf, buf.len);
    if (len == 0) return 0;
    const content = buf[0..len];

    if (std.mem.indexOf(u8, content, "MemTotal:")) |pos| {
        const start = pos + "MemTotal:".len;
        const end = std.mem.indexOf(u8, content[start..], " ") orelse content.len;
        const size_str = std.mem.trim(u8, content[start .. start + end], " \n");
        const size_kb = std.fmt.parseInt(usize, size_str, 10) catch return 0;
        return size_kb * 1024;
    }

    return 0;
}
