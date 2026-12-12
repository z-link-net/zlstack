//! zlstack: DPDK 23.11 原生 PMD 零拷贝驱动引擎实现 (P2)
//!
//! 实现 NicQueueEngine 规范契约：
//! - rxBurst: 直接调用 rte_eth_rx_burst 获取 mbuf 并映射为 PacketDesc，0 内存拷贝
//! - txBurst: 直接将 PacketDesc 对应 mbuf 提交 rte_eth_tx_burst，0 内存拷贝
//! - refillSlots: 释放已消费的 mbuf 归还给 rte_mempool
//! - reapTxCompletions: DPDK PMD 自动回收已发送 mbuf
//! - flushTx: 纯硬件 MMIO 直发，无需系统调用 kick
//! - getSlice: 通过 mbuf 指针直接访问物理数据区

const std = @import("std");
const zabi = @import("zlstack_abi");
const PacketDesc = zabi.backend_desc.PacketDesc;
const PacketFlags = zabi.backend_desc.PacketFlags;
const build_options = @import("build_options");
const is_dpdk = std.mem.eql(u8, build_options.backend, "dpdk");

const DEFAULT_MAX_SLOTS: usize = 16384;

pub const DpdkEngineDriver = if (is_dpdk) struct {
    const c = @import("c.zig");
    const counters = @import("counters.zig");

    pub const MAX_SLOTS: usize = DEFAULT_MAX_SLOTS;

    port_id: u16,
    queue_id: u16,
    numa_node: u16,
    mempool: ?*c.rte_mempool = null,

    slot_to_mbuf: [DEFAULT_MAX_SLOTS]?*c.rte_mbuf = [_]?*c.rte_mbuf{null} ** DEFAULT_MAX_SLOTS,
    free_slots: [DEFAULT_MAX_SLOTS]u32 = undefined,
    free_count: u32 = 0,

    pub fn init(port_id: u16, queue_id: u16, numa_node: u16, mp: ?*c.rte_mempool) DpdkEngineDriver {
        var driver = DpdkEngineDriver{
            .port_id = port_id,
            .queue_id = queue_id,
            .numa_node = numa_node,
            .mempool = mp,
        };

        for (0..MAX_SLOTS) |i| {
            driver.free_slots[i] = @intCast(i);
        }
        driver.free_count = MAX_SLOTS;

        return driver;
    }

    pub inline fn allocSlot(self: *DpdkEngineDriver, mbuf: *c.rte_mbuf) ?u32 {
        if (self.free_count == 0) return null;
        self.free_count -= 1;
        const slot = self.free_slots[self.free_count];
        self.slot_to_mbuf[slot] = mbuf;
        return slot;
    }

    pub inline fn freeSlot(self: *DpdkEngineDriver, slot: u32) void {
        if (slot >= MAX_SLOTS) return;
        self.slot_to_mbuf[slot] = null;
        if (self.free_count < MAX_SLOTS) {
            self.free_slots[self.free_count] = slot;
            self.free_count += 1;
        }
    }

    pub inline fn rxBurst(self: *DpdkEngineDriver, out_descs: []PacketDesc) usize {
        var mbufs: [32]*c.rte_mbuf = undefined;
        const burst_limit = @min(out_descs.len, 32);
        const nb_rx = c.rte_eth_rx_burst(self.port_id, self.queue_id, @ptrCast(&mbufs), @intCast(burst_limit));
        if (nb_rx == 0) {
            _ = counters.rx_empty_polls.fetchAdd(1, .monotonic);
            return 0;
        }

        var valid: usize = 0;
        var total_bytes: usize = 0;

        for (0..nb_rx) |i| {
            const mbuf = mbufs[i];
            const slot_id = self.allocSlot(mbuf) orelse {
                c.rte_pktmbuf_free(mbuf);
                continue;
            };

            const data_len = c.rte_pktmbuf_data_len(mbuf);
            const data_ptr: [*]u8 = @ptrCast(@alignCast(c.rte_pktmbuf_mtod(mbuf)));

            var flags = PacketFlags{
                .csum_calculated = true,
                .csum_valid = true,
            };

            if (data_len >= 14) {
                const eth_proto = std.mem.readInt(u16, data_ptr[12..14], .big);
                if (eth_proto == 0x0800 and data_len >= 34) {
                    flags.is_ipv4 = true;
                    const ip_proto = data_ptr[23];
                    if (ip_proto == 6) flags.is_tcp = true;
                    if (ip_proto == 17) flags.is_udp = true;
                } else if (eth_proto == 0x86DD and data_len >= 54) {
                    flags.is_ipv6 = true;
                    const next_hdr = data_ptr[20];
                    if (next_hdr == 6) flags.is_tcp = true;
                    if (next_hdr == 17) flags.is_udp = true;
                }
            }

            out_descs[valid] = .{
                .slot_id = slot_id,
                .len = data_len,
                .flags = flags,
            };
            valid += 1;
            total_bytes += data_len;
        }

        _ = counters.rx_pkts.fetchAdd(valid, .monotonic);
        _ = counters.rx_bytes.fetchAdd(total_bytes, .monotonic);
        _ = counters.rx_batch_calls.fetchAdd(1, .monotonic);
        _ = counters.rx_batch_pkts.fetchAdd(valid, .monotonic);

        return valid;
    }

    pub inline fn txBurst(self: *DpdkEngineDriver, in_descs: []const PacketDesc) usize {
        var tx_mbufs: [32]*c.rte_mbuf = undefined;
        const count = @min(in_descs.len, 32);

        var prepared: usize = 0;
        for (0..count) |i| {
            const desc = in_descs[i];
            if (desc.slot_id >= MAX_SLOTS) continue;
            if (self.slot_to_mbuf[desc.slot_id]) |mbuf| {
                c.rte_pktmbuf_set_len(mbuf, desc.len);
                tx_mbufs[prepared] = mbuf;
                self.freeSlot(desc.slot_id);
                prepared += 1;
            }
        }

        if (prepared == 0) return 0;

        const nb_tx = c.rte_eth_tx_burst(self.port_id, self.queue_id, @ptrCast(&tx_mbufs), @intCast(prepared));

        if (nb_tx < prepared) {
            for (nb_tx..prepared) |i| {
                c.rte_pktmbuf_free(tx_mbufs[i]);
            }
        }

        if (nb_tx > 0) {
            _ = counters.tx_pkts.fetchAdd(nb_tx, .monotonic);
            _ = counters.tx_batch_calls.fetchAdd(1, .monotonic);
            _ = counters.tx_batch_pkts.fetchAdd(nb_tx, .monotonic);
        }

        return nb_tx;
    }

    pub inline fn refillSlots(self: *DpdkEngineDriver, slots: []const u32) usize {
        for (slots) |slot_id| {
            if (slot_id >= MAX_SLOTS) continue;
            if (self.slot_to_mbuf[slot_id]) |mbuf| {
                c.rte_pktmbuf_free(mbuf);
                self.freeSlot(slot_id);
            }
        }
        return slots.len;
    }

    pub inline fn reapTxCompletions(self: *DpdkEngineDriver, out_slots: []u32) usize {
        _ = self;
        _ = out_slots;
        return 0;
    }

    pub inline fn flushTx(self: *DpdkEngineDriver) void {
        _ = self;
    }

    pub inline fn getSlice(self: *const DpdkEngineDriver, slot_id: u32, offset: u16, len: u16) []u8 {
        if (slot_id >= MAX_SLOTS) return &[_]u8{};
        if (self.slot_to_mbuf[slot_id]) |mbuf| {
            const data_ptr: [*]u8 = @ptrCast(@alignCast(c.rte_pktmbuf_mtod(mbuf)));
            return data_ptr[offset .. offset + len];
        }
        return &[_]u8{};
    }
} else struct {
    port_id: u16,
    queue_id: u16,
    numa_node: u16,
    slot_to_mbuf: [16384]?*anyopaque = [_]?*anyopaque{null} ** 16384,
    free_slots: [16384]u32 = undefined,
    free_count: u32 = 0,

    pub const MAX_SLOTS: usize = 16384;

    pub fn init(port_id: u16, queue_id: u16, numa_node: u16, mp: ?*anyopaque) DpdkEngineDriver {
        _ = mp;
        var driver = DpdkEngineDriver{
            .port_id = port_id,
            .queue_id = queue_id,
            .numa_node = numa_node,
        };
        for (0..DEFAULT_MAX_SLOTS) |i| {
            driver.free_slots[i] = @intCast(i);
        }
        driver.free_count = DEFAULT_MAX_SLOTS;
        return driver;
    }

    pub inline fn allocSlot(self: *DpdkEngineDriver, mbuf: ?*anyopaque) ?u32 {
        if (self.free_count == 0) return null;
        self.free_count -= 1;
        const slot = self.free_slots[self.free_count];
        self.slot_to_mbuf[slot] = mbuf;
        return slot;
    }

    pub inline fn freeSlot(self: *DpdkEngineDriver, slot: u32) void {
        if (slot >= DEFAULT_MAX_SLOTS) return;
        self.slot_to_mbuf[slot] = null;
        if (self.free_count < DEFAULT_MAX_SLOTS) {
            self.free_slots[self.free_count] = slot;
            self.free_count += 1;
        }
    }

    pub inline fn rxBurst(self: *DpdkEngineDriver, out_descs: []PacketDesc) usize {
        _ = self;
        _ = out_descs;
        return 0;
    }

    pub inline fn txBurst(self: *DpdkEngineDriver, in_descs: []const PacketDesc) usize {
        _ = self;
        _ = in_descs;
        return 0;
    }

    pub inline fn refillSlots(self: *DpdkEngineDriver, slots: []const u32) usize {
        _ = self;
        _ = slots;
        return 0;
    }

    pub inline fn reapTxCompletions(self: *DpdkEngineDriver, out_slots: []u32) usize {
        _ = self;
        _ = out_slots;
        return 0;
    }

    pub inline fn flushTx(self: *DpdkEngineDriver) void {
        _ = self;
    }

    pub inline fn getSlice(self: *const DpdkEngineDriver, slot_id: u32, offset: u16, len: u16) []u8 {
        _ = self;
        _ = slot_id;
        _ = offset;
        _ = len;
        return &[_]u8{};
    }
};
