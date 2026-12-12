//! zlstack: AF_XDP 原生零拷贝驱动引擎实现 (P2)
//!
//! 实现 NicQueueEngine 规范契约：
//! - rxBurst: 直接将 XSK RX Ring 描述符映射为 PacketDesc，0 内存拷贝
//! - txBurst: 直接将 PacketDesc.slot_id 写入 XSK TX Ring，0 内存拷贝
//! - refillSlots: 将回收槽位批量注入 XSK Fill Ring
//! - reapTxCompletions: 从 XSK Completion Ring 回收已发送槽位
//! - flushTx: 唤醒内核驱动发送
//! - getSlice: 大页内存绝对切片访问

const std = @import("std");
const zabi = @import("zlstack_abi");
const PacketDesc = zabi.backend_desc.PacketDesc;
const PacketFlags = zabi.backend_desc.PacketFlags;
const types = @import("types.zig");
const umem = @import("umem.zig");
const counters = @import("counters.zig");
const config_mod = @import("../../config.zig");

pub const AfXdpEngineDriver = struct {
    ctx: *types.RealCtx,
    queue_id: u16,

    pub fn init(ctx: *types.RealCtx, queue_id: u16) AfXdpEngineDriver {
        return .{
            .ctx = ctx,
            .queue_id = queue_id,
        };
    }

    pub inline fn rxBurst(self: *AfXdpEngineDriver, out_descs: []PacketDesc) usize {
        const rx = &(self.ctx.rx_ring orelse return 0);
        const r_cons = rx.consumer.*;
        const r_prod = @atomicLoad(u32, rx.producer, .acquire);
        const avail = r_prod -% r_cons;
        if (avail == 0) return 0;

        const count = @min(avail, out_descs.len);
        const rx_mask = rx.mask;
        const umem_ptr = self.ctx.umem_map_ptr orelse return 0;
        const max_umem_size = self.ctx.umem_map_size;

        var valid: usize = 0;
        for (0..count) |i| {
            const idx = (r_cons +% @as(u32, @intCast(i))) & rx_mask;
            const desc = rx.desc[idx];
            if (desc.addr + desc.len > max_umem_size) continue;

            const slot_id: u32 = @intCast(desc.addr >> umem.UMEM_CHUNK_SHIFT);
            var flags = PacketFlags{};

            // 快速解析 L3/L4 头部元数据
            const frame = umem_ptr[desc.addr .. desc.addr + desc.len];
            if (frame.len >= 14) {
                const eth_proto = std.mem.readInt(u16, frame[12..14], .big);
                if (eth_proto == 0x0800 and frame.len >= 34) {
                    flags.is_ipv4 = true;
                    const ip_proto = frame[23];
                    if (ip_proto == 6) {
                        flags.is_tcp = true;
                    } else if (ip_proto == 17) {
                        flags.is_udp = true;
                    }
                    flags.csum_calculated = true;
                    flags.csum_valid = true;
                } else if (eth_proto == 0x86DD and frame.len >= 54) {
                    flags.is_ipv6 = true;
                    const next_hdr = frame[20];
                    if (next_hdr == 6) {
                        flags.is_tcp = true;
                    } else if (next_hdr == 17) {
                        flags.is_udp = true;
                    }
                    flags.csum_calculated = true;
                    flags.csum_valid = true;
                }
            }

            out_descs[valid] = .{
                .slot_id = slot_id,
                .len = @intCast(desc.len),
                .flags = flags,
            };
            valid += 1;
        }

        if (count > 0) {
            @atomicStore(u32, rx.consumer, r_cons +% @as(u32, @intCast(count)), .release);
            counters.addRxPackets(valid);
        }

        return valid;
    }

    pub inline fn txBurst(self: *AfXdpEngineDriver, in_descs: []const PacketDesc) usize {
        const tx = &(self.ctx.tx_ring orelse return 0);
        const tx_cap = self.ctx.tx_entries;
        const prod = tx.producer.*;
        const cons = @atomicLoad(u32, tx.consumer, .acquire);
        const avail = tx_cap -% (prod -% cons);
        if (avail == 0) return 0;

        const count = @min(in_descs.len, avail);
        const tx_mask = tx.mask;

        for (0..count) |i| {
            const idx = (prod +% @as(u32, @intCast(i))) & tx_mask;
            const desc = in_descs[i];
            tx.desc[idx].addr = @as(u64, desc.slot_id) << umem.UMEM_CHUNK_SHIFT;
            tx.desc[idx].len = desc.len;
        }

        @atomicStore(u32, tx.producer, prod +% @as(u32, @intCast(count)), .release);
        counters.incTxBatchPkts(count);
        return count;
    }

    pub inline fn refillSlots(self: *AfXdpEngineDriver, slots: []const u32) usize {
        const fill = &(self.ctx.fill_ring orelse return 0);
        const fill_cap = self.ctx.fill_entries;
        const prod = fill.producer.*;
        const cons = @atomicLoad(u32, fill.consumer, .acquire);
        const avail = fill_cap -% (prod -% cons);
        if (avail == 0) return 0;

        const count = @min(slots.len, avail);
        const fill_mask = fill.mask;

        for (0..count) |i| {
            const idx = (prod +% @as(u32, @intCast(i))) & fill_mask;
            fill.desc[idx] = @as(u64, slots[i]) << umem.UMEM_CHUNK_SHIFT;
        }

        @atomicStore(u32, fill.producer, prod +% @as(u32, @intCast(count)), .release);
        return count;
    }

    pub inline fn reapTxCompletions(self: *AfXdpEngineDriver, out_slots: []u32) usize {
        const comp = &(self.ctx.comp_ring orelse return 0);
        const c_cons = comp.consumer.*;
        const c_prod = @atomicLoad(u32, comp.producer, .acquire);
        const avail = c_prod -% c_cons;
        if (avail == 0) return 0;

        const count = @min(out_slots.len, avail);
        const comp_mask = comp.mask;

        for (0..count) |i| {
            const idx = (c_cons +% @as(u32, @intCast(i))) & comp_mask;
            const addr = comp.desc[idx];
            out_slots[i] = @intCast(addr >> umem.UMEM_CHUNK_SHIFT);
        }

        @atomicStore(u32, comp.consumer, c_cons +% @as(u32, @intCast(count)), .release);
        return count;
    }

    pub inline fn flushTx(self: *AfXdpEngineDriver) void {
        const fd = self.ctx.xsk_fd orelse return;
        const zero_buf = [_]u8{0};
        _ = std.os.linux.sendto(fd, @ptrCast(&zero_buf), 0, std.os.linux.MSG.DONTWAIT, null, 0);
    }

    pub inline fn getSlice(self: *const AfXdpEngineDriver, slot_id: u32, offset: u16, len: u16) []u8 {
        const addr = (@as(usize, slot_id) << umem.UMEM_CHUNK_SHIFT) + offset;
        return self.ctx.umem_map_ptr.?[addr .. addr + len];
    }
};
