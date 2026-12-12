//! AF_XDP 环初始化模块
//! 负责配置环大小、获取 mmap 偏移量、mmap 各环、初始化环结构体和预填充 Fill Ring
const std = @import("std");
const zlink = @import("zlink");
const config_mod = @import("../../config.zig");
const types_mod = @import("types.zig");
const umem = @import("umem.zig");
const ring = @import("ring.zig");

const zero_wakeup_buf = [_]u8{0};

// 配置 UMEM 环大小 (FILL_RING + COMPLETION_RING)
// 必须在 XDP_UMEM_REG 之前调用 (内核 5.11+ 要求)
pub fn configureUmemRingSizes(fd: i32, fill_entries: u32, comp_entries: u32) !void {
    var rc = std.os.linux.setsockopt(fd, std.os.linux.SOL.XDP, std.os.linux.XDP.UMEM_FILL_RING, @ptrCast(&fill_entries), @sizeOf(u32));
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.err("configureUmemRingSizes: XDP_UMEM_FILL_RING (entries={}) failed errno={}", .{ fill_entries, @intFromEnum(std.os.linux.errno(rc)) });
        return error.BackendUnavailable;
    }

    rc = std.os.linux.setsockopt(fd, std.os.linux.SOL.XDP, std.os.linux.XDP.UMEM_COMPLETION_RING, @ptrCast(&comp_entries), @sizeOf(u32));
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.err("configureUmemRingSizes: XDP_UMEM_COMPLETION_RING (entries={}) failed errno={}", .{ comp_entries, @intFromEnum(std.os.linux.errno(rc)) });
        return error.BackendUnavailable;
    }
}

// 配置数据环大小 (RX_RING + TX_RING)
// 必须在 XDP_UMEM_REG 之后、mmap 之前调用 (内核 5.11+ 要求)
pub fn configureDataRingSizes(fd: i32, rx_entries: u32, tx_entries: u32) !void {
    var rc = std.os.linux.setsockopt(fd, std.os.linux.SOL.XDP, std.os.linux.XDP.RX_RING, @ptrCast(&rx_entries), @sizeOf(u32));
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.err("configureDataRingSizes: XDP_RX_RING (entries={}) failed errno={}", .{ rx_entries, @intFromEnum(std.os.linux.errno(rc)) });
        return error.BackendUnavailable;
    }

    rc = std.os.linux.setsockopt(fd, std.os.linux.SOL.XDP, std.os.linux.XDP.TX_RING, @ptrCast(&tx_entries), @sizeOf(u32));
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.err("configureDataRingSizes: XDP_TX_RING (entries={}) failed errno={}", .{ tx_entries, @intFromEnum(std.os.linux.errno(rc)) });
        return error.BackendUnavailable;
    }
}

// 获取 mmap 偏移量，用于后续将各环映射到用户地址空间
pub fn getMmapOffsets(fd: i32) !std.os.linux.xdp_mmap_offsets {
    var offsets: std.os.linux.xdp_mmap_offsets = undefined;
    var optlen: u32 = @sizeOf(std.os.linux.xdp_mmap_offsets);
    const rc = std.os.linux.getsockopt(fd, std.os.linux.SOL.XDP, std.os.linux.XDP.MMAP_OFFSETS, @ptrCast(&offsets), &optlen);
    if (std.os.linux.errno(rc) != .SUCCESS) {
        std.log.err("getMmapOffsets: getsockopt MMAP_OFFSETS failed errno={}", .{@intFromEnum(std.os.linux.errno(rc))});
        return error.BackendUnavailable;
    }
    std.log.info("getMmapOffsets: getsockopt MMAP_OFFSETS success", .{});
    return offsets;
}

// mmap Fill Ring，将内核侧的 Fill Ring 映射到用户空间
pub fn mmapFillRing(fd: i32, offsets: std.os.linux.xdp_mmap_offsets, fill_entries: u32) ![]align(std.heap.page_size_min) u8 {
    const fill_map_sz = offsets.fr.desc + fill_entries * @sizeOf(u64);
    return std.posix.mmap(null, fill_map_sz, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, fd, std.os.linux.XDP.UMEM_PGOFF_FILL_RING) catch {
        std.log.err("mmapFillRing: mmap FILL_RING failed size={}", .{fill_map_sz});
        return error.BackendUnavailable;
    };
}

// mmap Completion Ring，将内核侧的 Completion Ring 映射到用户空间
pub fn mmapCompletionRing(fd: i32, offsets: std.os.linux.xdp_mmap_offsets, comp_entries: u32) ![]align(std.heap.page_size_min) u8 {
    const comp_map_sz = offsets.cr.desc + comp_entries * @sizeOf(u64);
    return std.posix.mmap(null, comp_map_sz, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, fd, std.os.linux.XDP.UMEM_PGOFF_COMPLETION_RING) catch {
        std.log.err("mmapCompletionRing: mmap COMPLETION_RING failed size={}", .{comp_map_sz});
        return error.BackendUnavailable;
    };
}

// mmap RX Ring，将内核侧的 RX Ring 映射到用户空间
pub fn mmapRxRing(fd: i32, offsets: std.os.linux.xdp_mmap_offsets, rx_entries: u32, ctx: *types_mod.RealCtx) !void {
    const rx_map_sz = offsets.rx.desc + rx_entries * @sizeOf(std.os.linux.xdp_desc);
    errdefer {
        if (ctx.rx_map_ptr) |ptr| {
            const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
            std.posix.munmap(mem[0..ctx.rx_map_size]);
            ctx.rx_map_ptr = null;
            ctx.rx_map_size = 0;
        }
    }

    const rx_map = std.posix.mmap(null, rx_map_sz, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, fd, std.os.linux.XDP.PGOFF_RX_RING) catch {
        std.log.err("mmapRxRing: mmap RX_RING failed size={}", .{rx_map_sz});
        return error.BackendUnavailable;
    };

    ctx.rx_map_ptr = rx_map.ptr;
    ctx.rx_map_size = rx_map.len;
}

// mmap TX Ring，将内核侧的 TX Ring 映射到用户空间
pub fn mmapTxRing(fd: i32, offsets: std.os.linux.xdp_mmap_offsets, tx_entries: u32, ctx: *types_mod.RealCtx) !void {
    const tx_map_sz = offsets.tx.desc + tx_entries * @sizeOf(std.os.linux.xdp_desc);
    errdefer {
        if (ctx.tx_map_ptr) |ptr| {
            const mem: [*]align(4096) u8 = @ptrCast(@alignCast(ptr));
            std.posix.munmap(mem[0..ctx.tx_map_size]);
            ctx.tx_map_ptr = null;
            ctx.tx_map_size = 0;
        }
    }

    const tx_map = std.posix.mmap(null, tx_map_sz, .{ .READ = true, .WRITE = true }, .{ .TYPE = .SHARED }, fd, std.os.linux.XDP.PGOFF_TX_RING) catch {
        std.log.err("mmapTxRing: mmap TX_RING failed size={}", .{tx_map_sz});
        return error.BackendUnavailable;
    };

    ctx.tx_map_ptr = tx_map.ptr;
    ctx.tx_map_size = tx_map.len;
}

// 初始化各环结构体，将 mmap 后的内存区域映射为 XdpRing / XdpUmemRing 结构
pub fn initializeRingStructures(
    ctx: *types_mod.RealCtx,
    fill_map: []align(std.heap.page_size_min) u8,
    comp_map: []align(std.heap.page_size_min) u8,
    offsets: std.os.linux.xdp_mmap_offsets,
    fill_entries: u32,
    comp_entries: u32,
    rx_entries: u32,
    tx_entries: u32,
) void {
    ctx.fill_ring = .{
        .producer = @ptrCast(@alignCast(&fill_map[offsets.fr.producer])),
        .consumer = @ptrCast(@alignCast(&fill_map[offsets.fr.consumer])),
        .desc = @ptrCast(@alignCast(&fill_map[offsets.fr.desc])),
        .flags = @ptrCast(@alignCast(&fill_map[offsets.fr.flags])),
        .mask = fill_entries - 1,
    };

    ctx.comp_ring = .{
        .producer = @ptrCast(@alignCast(&comp_map[offsets.cr.producer])),
        .consumer = @ptrCast(@alignCast(&comp_map[offsets.cr.consumer])),
        .desc = @ptrCast(@alignCast(&comp_map[offsets.cr.desc])),
        .flags = @ptrCast(@alignCast(&comp_map[offsets.cr.flags])),
        .mask = comp_entries - 1,
    };

    if (ctx.rx_map_ptr) |rx_ptr| {
        const rx_map: []u8 = @as([*]u8, @ptrCast(rx_ptr))[0..ctx.rx_map_size];
        ctx.rx_ring = .{
            .producer = @ptrCast(@alignCast(&rx_map[offsets.rx.producer])),
            .consumer = @ptrCast(@alignCast(&rx_map[offsets.rx.consumer])),
            .desc = @ptrCast(@alignCast(&rx_map[offsets.rx.desc])),
            .flags = @ptrCast(@alignCast(&rx_map[offsets.rx.flags])),
            .mask = rx_entries - 1,
        };
    }

    if (ctx.tx_map_ptr) |tx_ptr| {
        const tx_map: []u8 = @as([*]u8, @ptrCast(tx_ptr))[0..ctx.tx_map_size];
        ctx.tx_ring = .{
            .producer = @ptrCast(@alignCast(&tx_map[offsets.tx.producer])),
            .consumer = @ptrCast(@alignCast(&tx_map[offsets.tx.consumer])),
            .desc = @ptrCast(@alignCast(&tx_map[offsets.tx.desc])),
            .flags = @ptrCast(@alignCast(&tx_map[offsets.tx.flags])),
            .mask = tx_entries - 1,
        };
    }
}

// 预填充 Fill Ring，将 RX 区域的 UMEM chunk 地址放入 Fill Ring
pub fn prefillFillRing(ctx: *types_mod.RealCtx, fill_entries: u32, num_chunks: usize) void {
    const fill = &ctx.fill_ring.?;
    var f_prod = fill.producer.*;
    var i: u32 = 0;
    var added: u32 = 0;

    while (i < num_chunks and added < fill_entries) : (i += 1) {
        if (i >= ctx.tx_region_base_chunk) break;
        // Fill ring 地址应包含 headroom 偏移，确保内核将帧数据放在正确的位置
        // AF_XDP 有固定的 256 字节 XDP HR（内核默认），所以我们需要在 Fill ring 中加上 headroom
        const fill_addr = (@as(u64, i) * umem.UMEM_CHUNK_SIZE) + umem.getUmemHeadroom();
        if (added < 5) {
            std.log.warn("prefillFillRing: chunk={} base_addr=0x{x} headroom={} fill_addr=0x{x}", .{
                i, i * umem.UMEM_CHUNK_SIZE, umem.getUmemHeadroom(), fill_addr,
            });
        }
        fill.desc[f_prod & fill.mask] = fill_addr;
        f_prod +%= 1;
        added += 1;
    }

    @atomicStore(u32, fill.producer, f_prod, .release);

    // 初始化 Fill Ring 主动补充指针：指向第一个未被 prefill 的 RX region chunk
    // 当 Fill Ring 水位极低时，poll() 会从此位置取未使用的 chunk 补充 Fill Ring
    ctx.fill_reserve_next = added;
    std.log.info("prefillFillRing: filled {} entries, fill_reserve_next={}, tx_region_base={}", .{
        added, ctx.fill_reserve_next, ctx.tx_region_base_chunk,
    });
}

// 发送空数据包唤醒内核，触发内核处理 XSK 上的待处理操作
pub fn wakeupKernel(fd: i32) void {
    _ = std.os.linux.sendto(fd, zero_wakeup_buf[0..].ptr, 0, std.os.linux.MSG.DONTWAIT, null, 0);
}
