//! AF_XDP UMEM 内存管理模块
//! 负责 UMEM 的分配、注册以及与内核的交互
const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const os_paths = @import("../../common/os_paths.zig");

// 全局序列化自旋锁，用于保护 XDP_UMEM_REG setsockopt 调用
// 多个线程同时调用 setsockopt(XDP_UMEM_REG) 会导致内核侧资源竞争，
// 表现为某些线程在 setsockopt 调用中永久阻塞
const SpinLock = struct {
    flag: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    fn acquire(self: *SpinLock) void {
        while (self.flag.cmpxchgWeak(0, 1, .acquire, .monotonic) != null) {
            while (self.flag.load(.monotonic) != 0) {
                std.atomic.spinLoopHint();
            }
        }
    }

    fn release(self: *SpinLock) void {
        self.flag.store(0, .release);
    }
};

var g_umem_reg_lock: SpinLock = .{};

/// 委托全仓唯一规范时钟源（common/util.vDSO + 错误安全）。
const monotonicNowNs = @import("../../common/util.zig").monotonicNowNs;

pub const UMEM_CHUNK_SIZE: u64 = 4096; // UMEM 数据块大小 (通常为 4KB)
pub const UMEM_CHUNK_SHIFT: u6 = 12; // 用于计算 chunk 索引的偏移量
pub const UMEM_CHUNK_MASK: u64 = UMEM_CHUNK_SIZE - 1;
pub const TX_BATCH_SIZE: u32 = 32768; // 发送批处理专用缓冲区大小
pub const RX_MAX_CHUNKS: u32 = 65536; // 接收专用 (Fill Ring) 最大块数

// 内存映射和巨页相关常量
pub const MFD_HUGETLB: u32 = 0x0004;
pub const MFD_HUGE_SHIFT: u32 = 26;
pub const MFD_HUGE_2MB: u32 = (21 << MFD_HUGE_SHIFT);
pub const MFD_HUGE_1GB: u32 = (30 << MFD_HUGE_SHIFT);

// 2026-09-09: NUMA 亲和。通过 /sys/class/net/{iface}/device/numa_node
// 探测网卡直连 NUMA 节点；有效（>=0）时对 UMEM 执行 mbind() 绑定到该节点。
// 探测失败（na，虚拟化/直通无暴露）时回退 first-touch（IO worker 同节点）。
pub const INVALID_NUMA_NODE: i32 = -1;

/// B5 NUMA 观测：probe 降级原因分类（暴露此前静默的 first-touch 回退根因）。
/// not_probed=初始；nic_node_ok=探到有效节点待绑定；bound=mbind 成功；
/// nic_node_unknown=sysfs numa_node=-1（虚拟化/直通不暴露）；no_iface=未配置网卡；
/// sysfs_*_fail=读取/解析降级；mbind_fail=绑定失败回退 first-touch。
pub const NumaProbeStatus = enum(u8) {
    not_probed = 0,
    nic_node_ok = 1,
    bound = 2,
    nic_node_unknown = 3,
    no_iface = 4,
    sysfs_open_fail = 5,
    sysfs_read_fail = 6,
    sysfs_parse_fail = 7,
    mbind_fail = 8,
};

/// B5 NUMA 观测：UMEM 物理页位置查询结果（move_pages 采样统计）。
/// 守恒不变式：sampled == node0 + node1 + other + errors（fail 时 sampled=0）。
pub const NumaPageQuery = struct {
    status: enum(u8) { not_queried = 0, ok = 1, partial = 2, fail = 3 } = .not_queried,
    sampled: u32 = 0,
    node0: u32 = 0,
    node1: u32 = 0,
    other: u32 = 0,
    errors: u32 = 0,
};

/// B5 NUMA 观测：全局拓扑记录（boot 填充，observability/mgmt 周期导出）。
pub const NumaTopology = struct {
    nic_node: i32 = INVALID_NUMA_NODE,
    probe: NumaProbeStatus = .not_probed,
    bound_node: i32 = INVALID_NUMA_NODE,
    pages: NumaPageQuery = .{},
};
pub var g_numa_topology: NumaTopology = .{};

/// 网卡直连 NUMA 节点号。返回 INVALID_NUMA_NODE 表示未知/不可用。
/// 使用 POSIX open/read 直接读取 sysfs，避免依赖 Zig 0.16 的文件 API 重构。
/// B5：同时把降级原因记入 g_numa_topology.probe/nic_node（此前静默回退）。
pub fn probeNicNumaNode(iface: []const u8) i32 {
    var full: [256:0]u8 = undefined;
    const fmt_path = std.fmt.bufPrintZ(&full, os_paths.sys_class_net_numa_node_fmt, .{iface}) catch {
        g_numa_topology.probe = .sysfs_parse_fail;
        g_numa_topology.nic_node = INVALID_NUMA_NODE;
        return INVALID_NUMA_NODE;
    };
    const fd_rc = std.os.linux.open(fmt_path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
    if (std.os.linux.errno(fd_rc) != .SUCCESS) {
        g_numa_topology.probe = .sysfs_open_fail;
        g_numa_topology.nic_node = INVALID_NUMA_NODE;
        return INVALID_NUMA_NODE;
    }
    const fd: i32 = @intCast(fd_rc);
    defer _ = std.os.linux.close(fd);
    var buf: [64]u8 = undefined;
    const nread_rc = std.os.linux.read(fd, &buf, buf.len);
    if (std.os.linux.errno(nread_rc) != .SUCCESS) {
        g_numa_topology.probe = .sysfs_read_fail;
        g_numa_topology.nic_node = INVALID_NUMA_NODE;
        return INVALID_NUMA_NODE;
    }
    const nusize: usize = @intCast(nread_rc);
    const trimmed = std.mem.trim(u8, buf[0..nusize], " \t\r\n");
    if (std.fmt.parseInt(i32, trimmed, 10)) |node| {
        g_numa_topology.nic_node = node;
        g_numa_topology.probe = if (node < 0) .nic_node_unknown else .nic_node_ok;
        return node;
    } else |_| {
        g_numa_topology.probe = .sysfs_parse_fail;
        g_numa_topology.nic_node = INVALID_NUMA_NODE;
        return INVALID_NUMA_NODE;
    }
}

/// 将 [start, start+len) 物理页 mbind 到 node（见 mbind(2)）。
/// 仅在 node >= 0 且 mbind 可用时执行；失败不致命（回退 first-touch）。
/// 使用原始 syscall（Zig std 未封装 mbind）。语义：
/// mbind(addr, len, MPOL_PREFERRED=1, &mask, maxnode, flags=0)
/// mask 的第 node 位置 1；maxnode = node+1（内核要求 >= 最高节点位）。
pub fn bindUmemToNuma(mem: []const u8, node: i32) bool {
    if (node < 0) return false;
    const addr = @intFromPtr(mem.ptr);
    const mask: usize = @as(usize, 1) << @as(u6, @intCast(@min(node, 63)));
    const maxnode: u64 = @as(u64, @intCast(@min(node, 63))) + 1;
    // mbind(2) 六个参数：mbind(start, len, mode, nodemask, maxnode, flags)
    // mode = MPOL_PREFERRED(1)；flags = 0（非强制）。
    const rc = std.os.linux.syscall6(
        std.os.linux.SYS.mbind,
        addr,
        mem.len,
        1, // MPOL_PREFERRED
        @intFromPtr(&mask),
        maxnode,
        0, // flags
    );
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.warn("bindUmemToNuma: mbind node={} failed errno={}", .{ node, @intFromEnum(std.os.linux.errno(rc)) });
        return false;
    }
    return true;
}

/// B5 NUMA 观测：用 move_pages(2) 查询 UMEM 物理页实际所在节点（nodes=NULL 查询模式）。
/// 按固定步长采样（最多 1024 页）统计各节点页数；boot 后页已 prefault 时调用一次。
/// 失败不致命（记 status=fail/sampled=0），与 /proc/self/numa_maps 交叉对账。
pub fn queryUmemPageNodes(mem: []const u8) void {
    const page_size: usize = 4096;
    const total_pages = mem.len / page_size;
    if (total_pages == 0) {
        g_numa_topology.pages = .{ .status = .fail, .sampled = 0 };
        return;
    }
    const max_samples: usize = 1024;
    const stride = @max(total_pages / max_samples, 1);
    var pages: [max_samples]usize = undefined;
    var status: [max_samples]i32 = undefined;
    var count: usize = 0;
    var off: usize = 0;
    while (off < mem.len and count < max_samples) : (off += stride * page_size) {
        pages[count] = @intFromPtr(mem.ptr + off);
        count += 1;
    }
    // move_pages(pid=0 self, count, pages, nodes=NULL 查询, status, flags=0)
    const rc = std.os.linux.syscall6(
        std.os.linux.SYS.move_pages,
        0,
        count,
        @intFromPtr(&pages),
        0,
        @intFromPtr(&status),
        0,
    );
    const signed_rc: isize = @bitCast(rc);
    if (signed_rc < 0) {
        g_numa_topology.pages = .{ .status = .fail, .sampled = 0 };
        return;
    }
    var q = NumaPageQuery{ .sampled = @intCast(count) };
    for (status[0..count]) |s| {
        if (s < 0) {
            q.errors += 1;
        } else if (s == 0) {
            q.node0 += 1;
        } else if (s == 1) {
            q.node1 += 1;
        } else {
            q.other += 1;
        }
    }
    q.status = if (q.errors == 0) .ok else .partial;
    g_numa_topology.pages = q;
}

pub inline fn getUmemHeadroom() u32 {
    return bootstrap.config().af_xdp_umem_headroom;
}

// UMEM 上下文，保存 UMEM 的文件描述符和内存区域
pub const UmemContext = struct {
    umem_fd: ?i32 = null,
    umem_mem: ?[]align(4096) u8 = null,
};

// 基础 UMEM 内存分配，使用私有匿名映射
// NUMA 策略（2026-07-30）：
// UMEM 使用 first-touch 策略，由 IO worker 线程（CPU 0-7, NUMA 0）分配。
// 测试表明：IO worker 是 UMEM 的主要访问者（TX 写 + RX 读 + refcnt），
// 将 UMEM 放在 IO worker 同节点（NUMA 0）比放在 NIC IRQ 同节点（NUMA 1）更优。
// 虽然 NIC DMA 跨 NUMA 访问 UMEM 增加 completion latency（~4ms），
// 但 IO worker 本地访问 UMEM 的收益（每包 3+ 次访问）远大于 DMA 延迟开销。
pub fn allocUmemPlain(umem_bytes: usize) ![]align(4096) u8 {
    const rc = std.os.linux.mmap(null, umem_bytes, .{ .READ = true, .WRITE = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
    const signed_rc: isize = @bitCast(rc);
    if (signed_rc < 0) {
        const err = std.os.linux.errno(rc);
        std.log.warn("allocUmemPlain: mmap failed size={} errno={} ({any})", .{ umem_bytes, @intFromEnum(err), err });
        return error.BackendUnavailable;
    }
    const ptr: [*]align(4096) u8 = @ptrFromInt(@as(usize, @bitCast(rc)));
    const mem = ptr[0..umem_bytes];

    // 预缺页：触发页分配。IO worker 在 NUMA 0，first-touch 策略将页分配在 NUMA 0。
    // 这确保 IO worker 本地访问 UMEM，而 NIC DMA 跨 NUMA 访问（开销可接受）。
    var off: usize = 0;
    while (off < umem_bytes) : (off += UMEM_CHUNK_SIZE) {
        mem[off] = 0;
    }

    return mem;
}

// 尝试向内核注册 UMEM 区域
// fill_entries/comp_entries: 内核 6.x+ 要求在 UMEM_REG 中指定 fill/completion 环大小
// 如果内核版本较旧不支持扩展字段，setsockopt optlen 会截断，内核忽略 extra 字段
pub fn tryRegisterUmem(fd: i32, ptr: [*]u8, len: usize, fill_entries: u32, comp_entries: u32) bool {
    const XdpUmemReg = extern struct {
        addr: u64,
        len: u64,
        chunk_size: u32,
        headroom: u32,
        flags: u32,
        tx_metadata_len: u32,
        fill_size: u32,
        comp_size: u32,
    };
    var umem_reg = XdpUmemReg{
        .addr = @intFromPtr(ptr),
        .len = len,
        .chunk_size = UMEM_CHUNK_SIZE,
        .headroom = getUmemHeadroom(),
        .flags = 0,
        .tx_metadata_len = 0,
        .fill_size = fill_entries,
        .comp_size = comp_entries,
    };
    std.log.info("tryRegisterUmem: fd={} addr=0x{x} len={} chunk_size={} headroom={} flags={} tx_meta_len={} fill={} comp={} struct_size={}", .{
        fd, umem_reg.addr, umem_reg.len, umem_reg.chunk_size, umem_reg.headroom, umem_reg.flags, umem_reg.tx_metadata_len, umem_reg.fill_size, umem_reg.comp_size, @sizeOf(XdpUmemReg),
    });
    const start_ns = monotonicNowNs();
    std.log.info("tryRegisterUmem: entering setsockopt fd={} at_ns={} acquiring_lock...", .{ fd, start_ns });
    // 序列化 XDP_UMEM_REG 调用，防止多线程并发竞争导致内核侧阻塞
    g_umem_reg_lock.acquire();
    std.log.info("tryRegisterUmem: lock acquired fd={}", .{fd});
    // 使用 setsockopt 调用 XDP_UMEM_REG 注册 UMEM
    const rc = std.os.linux.setsockopt(fd, std.os.linux.SOL.XDP, std.os.linux.XDP.UMEM_REG, @ptrCast(&umem_reg), @sizeOf(XdpUmemReg));
    const end_ns = monotonicNowNs();
    const raw_rc: isize = @bitCast(rc);
    std.log.info("tryRegisterUmem: setsockopt raw_rc={} errno_val={} elapsed_ms={}", .{ raw_rc, @intFromEnum(std.os.linux.errno(rc)), @divTrunc(end_ns - start_ns, 1_000_000) });
    g_umem_reg_lock.release();
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.warn("tryRegisterUmem: failed errno={}", .{@intFromEnum(std.os.linux.errno(rc))});
        return false;
    }
    return true;
}

// 备用 UMEM 分配方案，使用 memfd_create 创建共享内存
// 这种方式允许在多进程间共享 UMEM (如果需要)
pub fn allocUmemFallback(fd: i32, umem_bytes: usize, ctx: *UmemContext, fill_entries: u32, comp_entries: u32) ![]align(4096) u8 {
    const umem_name: [:0]const u8 = "zlstack_umem";
    const mfd = std.os.linux.syscall2(std.os.linux.SYS.memfd_create, @intFromPtr(umem_name.ptr), @as(u32, 0));
    if (std.os.linux.errno(mfd) == .SUCCESS) {
        const ufd: i32 = @intCast(mfd);
        ctx.umem_fd = ufd;
        const ft_rc = std.os.linux.syscall2(std.os.linux.SYS.ftruncate, @intCast(ufd), umem_bytes);
        const signed_ft_rc: isize = @bitCast(ft_rc);
        if (signed_ft_rc >= 0) {
            const m_rc = std.os.linux.mmap(null, umem_bytes, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, ufd, 0);
            if (std.os.linux.errno(m_rc) == .SUCCESS) {
                const m_ptr: [*]align(4096) u8 = @ptrFromInt(@as(usize, @bitCast(m_rc)));
                const m = m_ptr[0..umem_bytes];
                if (tryRegisterUmem(fd, m.ptr, m.len, fill_entries, comp_entries)) {
                    ctx.umem_mem = m;
                    return m;
                }
                std.posix.munmap(m);
            }
        }
    }

    return allocUmemPlain(umem_bytes);
}

// 2026-09-09: 1GB 巨页优先分配链。
// 尝试 (1) memfd + MFD_HUGETLB|MFD_HUGE_1GB → (2) 2MB 巨页 → (3) plain。
// 探测 1GB 巨页可用性并优雅退化，避免老内核/无 1GB 池时分配失败。
pub fn allocUmemHuge(fd: i32, umem_bytes: usize, ctx: *UmemContext, fill_entries: u32, comp_entries: u32) ![]align(4096) u8 {
    // 1) 1GB 巨页（如果系统可用）
    if (umem_bytes % (1024 * 1024 * 1024) == 0) {
        if (allocUmemMemfdHugeSize(fd, umem_bytes, ctx, fill_entries, comp_entries, true)) |m| {
            return m;
        }
    }
    // 2) 2MB 巨页
    if (umem_bytes % (2 * 1024 * 1024) == 0) {
        if (allocUmemMemfdHugeSize(fd, umem_bytes, ctx, fill_entries, comp_entries, false)) |m| {
            return m;
        }
    }
    // 3) plain anonymous mmap + first-touch（既有行为）
    return allocUmem(fd, umem_bytes, ctx, fill_entries, comp_entries);
}

fn allocUmemMemfdHugeSize(
    fd: i32,
    umem_bytes: usize,
    ctx: *UmemContext,
    fill_entries: u32,
    comp_entries: u32,
    is_1gb: bool,
) ?[]align(4096) u8 {
    const hugetlb_flag: u32 = MFD_HUGETLB | if (is_1gb) MFD_HUGE_1GB else MFD_HUGE_2MB;
    const allowedFlags = hugetlb_flag;
    const mfd = std.os.linux.syscall2(std.os.linux.SYS.memfd_create, @intFromPtr("zlstack_umem_hp".ptr), allowedFlags);
    if (std.os.linux.errno(mfd) != .SUCCESS) {
        std.log.warn("allocUmemHuge: memfd_create({s}) failed errno={}", .{ if (is_1gb) "1GB" else "2MB", @intFromEnum(std.os.linux.errno(mfd)) });
        return null;
    }
    const ufd: i32 = @intCast(mfd);
    const ft_rc = std.os.linux.syscall2(std.os.linux.SYS.ftruncate, @intCast(ufd), umem_bytes);
    if (std.os.linux.errno(ft_rc) != .SUCCESS) {
        _ = std.os.linux.close(ufd);
        return null;
    }
    const m_rc = std.os.linux.mmap(null, umem_bytes, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, ufd, 0);
    if (std.os.linux.errno(m_rc) != .SUCCESS) {
        _ = std.os.linux.close(ufd);
        return null;
    }
    const m_ptr: [*]align(4096) u8 = @ptrFromInt(@as(usize, @bitCast(m_rc)));
    const m = m_ptr[0..umem_bytes];
    ctx.umem_fd = ufd;
    if (tryRegisterUmem(fd, m.ptr, m.len, fill_entries, comp_entries)) {
        ctx.umem_mem = m;
        std.log.info("allocUmemHuge: {s} hugepage UMEM registered size={}", .{ if (is_1gb) "1GB" else "2MB", umem_bytes });
        return m;
    }
    std.posix.munmap(m);
    _ = std.os.linux.close(ufd);
    return null;
}

// 主 UMEM 分配函数：默认优先使用 memfd 共享内存分配以支持跨进程零拷贝直接借出，
// 失败时回退私有匿名映射。
pub fn allocUmem(fd: i32, umem_bytes: usize, ctx: *UmemContext, fill_entries: u32, comp_entries: u32) ![]align(4096) u8 {
    return allocUmemFallback(fd, umem_bytes, ctx, fill_entries, comp_entries);
}

test "umem: NumaTopology defaults are not_probed and not_queried" {
    const t = NumaTopology{};
    try std.testing.expectEqual(NumaProbeStatus.not_probed, t.probe);
    try std.testing.expectEqual(INVALID_NUMA_NODE, t.nic_node);
    try std.testing.expectEqual(INVALID_NUMA_NODE, t.bound_node);
    try std.testing.expectEqual(@as(u32, 0), t.pages.sampled);
    try std.testing.expectEqual(@as(u8, 0), @intFromEnum(t.pages.status));
}

test "umem: probeNicNumaNode records sysfs_open_fail for nonexistent iface" {
    const saved = g_numa_topology;
    defer g_numa_topology = saved;
    g_numa_topology = .{};
    const node = probeNicNumaNode("zlstack_bogus_iface_xyz");
    try std.testing.expectEqual(INVALID_NUMA_NODE, node);
    try std.testing.expectEqual(NumaProbeStatus.sysfs_open_fail, g_numa_topology.probe);
    try std.testing.expectEqual(INVALID_NUMA_NODE, g_numa_topology.nic_node);
}

test "umem: queryUmemPageNodes conserves sampled count across node buckets" {
    const saved = g_numa_topology;
    defer g_numa_topology = saved;
    const mem = try std.heap.page_allocator.alloc(u8, 64 * 1024);
    defer std.heap.page_allocator.free(mem);
    var off: usize = 0;
    while (off < mem.len) : (off += 4096) mem[off] = 0;
    g_numa_topology.pages = .{};
    queryUmemPageNodes(mem);
    const q = g_numa_topology.pages;
    // 守恒不变式无论 move_pages 成败均成立（fail 时 sampled=0、各桶=0）。
    try std.testing.expectEqual(q.sampled, q.node0 + q.node1 + q.other + q.errors);
    try std.testing.expect(@intFromEnum(q.status) != 0);
}
