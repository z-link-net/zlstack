//! DPDK 配置解析模块。
//! 从全局配置表中读取 DPDK 相关配置项，提供默认值并返回 DpdkConfig 结构体。

const std = @import("std");
const types = @import("types.zig");

// 默认内存池大小
pub const DEFAULT_MEMPOOL_SIZE: u32 = 8192;
// 默认队列数量
pub const DEFAULT_QUEUE_COUNT: u32 = 1;

// 从配置表中解析 DPDK 配置，返回 DpdkConfig 实例
pub fn parseConfig(allocator: std.mem.Allocator, table: anytype) types.DpdkConfig {
    _ = allocator;
    var cfg = types.DpdkConfig{
        .port_name = "eth0",
        .interface = "",
        .queue_count = DEFAULT_QUEUE_COUNT,
        .mempool_size = DEFAULT_MEMPOOL_SIZE,
        .use_hugepages = true,
        .auto_detect = true,
        .use_vdev = true,
        .vdev_type = .af_packet,
    };

    const T = @TypeOf(table);
    if (@hasField(T, "interface")) {
        cfg.interface = table.interface;
    }
    if (@hasField(T, "dpdk_port")) {
        cfg.port_name = table.dpdk_port;
    }
    if (@hasField(T, "dpdk_interface")) {
        if (@TypeOf(table.dpdk_interface) == ?[]const u8) {
            cfg.interface = table.dpdk_interface orelse "";
        } else {
            cfg.interface = table.dpdk_interface;
        }
    }
    if (std.c.getenv("DPDK_INTERFACE")) |p| {
        const iface = std.mem.trim(u8, std.mem.span(p), " \t\r\n");
        if (iface.len != 0) cfg.interface = iface;
    }
    if (std.c.getenv("DPDK_PORT")) |p| {
        cfg.port_name = std.mem.span(p);
    }
    if (@hasField(T, "dpdk_queue_count")) {
        cfg.queue_count = table.dpdk_queue_count;
    }
    if (std.c.getenv("DPDK_QUEUES")) |q| {
        cfg.queue_count = std.fmt.parseInt(u32, std.mem.span(q), 10) catch cfg.queue_count;
    }
    if (@hasField(T, "dpdk_mempool_size")) {
        cfg.mempool_size = table.dpdk_mempool_size;
    }
    if (@hasField(T, "dpdk_use_hugepages")) {
        cfg.use_hugepages = table.dpdk_use_hugepages;
    }
    if (@hasField(T, "dpdk_auto_detect")) {
        cfg.auto_detect = table.dpdk_auto_detect;
    }
    if (@hasField(T, "dpdk_use_vdev")) {
        cfg.use_vdev = table.dpdk_use_vdev;
    }
    if (std.c.getenv("DPDK_USE_VDEV")) |v| {
        const s = std.mem.span(v);
        cfg.use_vdev = std.mem.eql(u8, s, "1") or std.ascii.eqlIgnoreCase(s, "true");
    }
    if (@hasField(T, "dpdk_vdev_type")) {
        const vtype = table.dpdk_vdev_type;
        if (std.mem.eql(u8, vtype, "virtio_user")) {
            cfg.vdev_type = .virtio_user;
        } else if (std.mem.eql(u8, vtype, "af_packet")) {
            cfg.vdev_type = .af_packet;
        }
    }

    return cfg;
}
