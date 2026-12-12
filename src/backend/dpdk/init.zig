//! DPDK EAL 初始化与端口发现模块。
//! 负责初始化 DPDK 环境抽象层（EAL）、发现可用端口、按名称查找端口及清理工作。

const std = @import("std");
const os_paths = @import("../../common/os_paths.zig");
const c = @import("c.zig");
const types = @import("types.zig");
const os_compat = @import("../../common/os_compat.zig");

// EAL 是否已初始化
var eal_initialized: bool = false;
// 可用端口信息数组
var available_ports: [types.MAX_PORT_ID]types.PortInfo = undefined;
// 已发现的端口数量
var port_count: u16 = 0;

// 初始化 DPDK EAL，配置参数（大页、vdev、日志级别等），然后发现可用端口
pub fn initEal(allocator: std.mem.Allocator, cfg: *const types.DpdkConfig) !void {
    if (eal_initialized) return;

    var args = std.ArrayList(?[*:0]const u8).initCapacity(allocator, 16) catch return error.OutOfMemory;
    defer args.deinit(allocator);

    var vdev_buf: [256:0]u8 = undefined;
    var vdev_buf_set = false;

    try args.append(allocator, "zlstack");

    if (!cfg.use_hugepages or cfg.auto_detect) {
        if (!checkHugepagesAvailable()) {
            try args.append(allocator, "--no-huge");
            std.log.info("DPDK: hugepages not available, using --no-huge", .{});
        }
    }

    try args.append(allocator, "-m");
    try args.append(allocator, "512");

    if (cfg.use_vdev) {
        try args.append(allocator, "--no-pci");
        switch (cfg.vdev_type) {
            .virtio_user => {
                _ = std.fmt.bufPrintZ(&vdev_buf, "net_virtio_user0,path=/dev/vhost-net,queues=1", .{}) catch return error.VdevBufTooSmall;
                std.log.info("DPDK: using virtio-user vdev with vhost-net", .{});
            },
            .af_packet => {
                if (cfg.interface.len == 0) return error.MissingDpdkInterface;
                // af_packet PMD 多队列：qpairs 必须与配置的 queue_count 一致。
                // framecnt=16384 扩大 tpacket 环，避免高并发建连突发时 ring 满丢包。
                // qdisc_bypass=1 旁路内核 qdisc 调度层，避免内核锁竞争。
                _ = std.fmt.bufPrintZ(&vdev_buf, "net_af_packet0,iface={s},qpairs={d},framesz=2048,framecnt=16384,blocksz=262144,qdisc_bypass=1", .{ cfg.interface, @max(cfg.queue_count, 1) }) catch return error.VdevBufTooSmall;
                std.log.info("DPDK: using vdev net_af_packet0 with interface {s} qpairs={d} framecnt=16384 qdisc_bypass=1", .{ cfg.interface, @max(cfg.queue_count, 1) });
            },
        }
        vdev_buf_set = true;
        try args.append(allocator, "--vdev");
        try args.append(allocator, &vdev_buf);
    } else {
        std.log.info("DPDK: using native hardware PMD mode (PCI)", .{});
        if (std.mem.indexOf(u8, cfg.port_name, ":") != null) {
            _ = std.fmt.bufPrintZ(&vdev_buf, "{s}", .{cfg.port_name}) catch return error.VdevBufTooSmall;
            vdev_buf_set = true;
            try args.append(allocator, "-a");
            try args.append(allocator, &vdev_buf);
            std.log.info("DPDK: allowing PCI device {s}", .{cfg.port_name});
        }
    }

    try args.append(allocator, "--log-level");
    try args.append(allocator, "notice");
    try args.append(allocator, null);

    const argv: [*]?[*:0]const u8 = args.items.ptr;
    const argc: i32 = @intCast(args.items.len - 1);

    const rc = c.rte_eal_init(argc, argv);
    if (rc < 0) {
        std.log.err("DPDK: rte_eal_init failed: {}", .{rc});
        return error.EalInitFailed;
    }

    eal_initialized = true;
    std.log.info("DPDK: EAL initialized successfully", .{});

    try discoverPorts();
}

// 检查系统是否配置了大页内存
fn checkHugepagesAvailable() bool {
    const fd = os_compat.fs.openFileAbsolute(os_paths.proc_meminfo, .{}) catch return false;
    defer os_compat.fs.close(fd);

    var buf: [4096]u8 = undefined;
    const rc = std.os.linux.read(fd, &buf, buf.len);
    if (rc < 0) return false;
    const content = buf[0..@intCast(rc)];

    const total_idx = std.mem.indexOf(u8, content, "HugePages_Total:") orelse return false;
    const rest = content[total_idx + "HugePages_Total:".len ..];
    var val: u64 = 0;
    for (rest) |ch| {
        if (ch >= '0' and ch <= '9') {
            val = val * 10 + (ch - '0');
        } else if (ch == ' ' or ch == '\t') {
            continue;
        } else {
            break;
        }
    }
    return val > 0;
}

// 发现并记录所有可用的 DPDK 端口
fn discoverPorts() !void {
    port_count = 0;
    const nb_ports = c.rte_eth_dev_count_avail();

    var i: u16 = 0;
    while (i < nb_ports and port_count < types.MAX_PORT_ID) : (i += 1) {
        const socket_id = c.rte_eth_dev_socket_id(i);
        available_ports[port_count] = .{
            .port_id = i,
            .numa_node = if (socket_id >= 0) @intCast(socket_id) else 0,
            .mac_addr = undefined,
            .mtu = 1500,
            .link_up = false,
        };

        _ = c.rte_eth_macaddr_get(i, @ptrCast(@alignCast(&available_ports[port_count].mac_addr)));

        available_ports[port_count].link_up = c.rte_eth_link_get_status(i) == 1;

        port_count += 1;
    }

    std.log.info("DPDK: discovered {} ports", .{port_count});
}

// 通过端口名称查找端口 ID
pub fn findPortByName(name: []const u8) ?u16 {
    for (available_ports[0..port_count]) |port| {
        var port_name: [32]u8 = undefined;
        const rc = c.rte_eth_dev_get_name_by_port(port.port_id, &port_name);
        if (rc == 0) {
            const actual_name = std.mem.sliceTo(&port_name, 0);
            if (std.mem.eql(u8, actual_name, name)) {
                return port.port_id;
            }
        }
    }
    if (port_count > 0) {
        std.log.warn("DPDK: port '{s}' not matched exactly, falling back to port {}", .{ name, available_ports[0].port_id });
        return available_ports[0].port_id;
    }
    return null;
}

// 通过端口 ID 获取端口信息
pub fn getPortInfo(port_id: u16) ?types.PortInfo {
    for (available_ports[0..port_count]) |port| {
        if (port.port_id == port_id) return port;
    }
    return null;
}

// 清理 EAL 资源
pub fn deinitEal() void {
    if (!eal_initialized) return;
    _ = c.rte_eal_cleanup();
    eal_initialized = false;
    std.log.info("DPDK: EAL cleaned up", .{});
}
