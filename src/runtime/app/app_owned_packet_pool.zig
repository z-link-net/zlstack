//! App 持有的交付包缓冲池。
//!
//! copyPacketToOwnedStorage / freeOwnedPacket 依赖的有界 free list 与字节计数
//! 收敛在此。调用方仍需持有 protocol lock，池本身不加锁。

const std = @import("std");
const config_mod = @import("../../config.zig");
const zlink = @import("zlink");

pub const Pool = struct {
    free_list: std.ArrayList(*zlink.buffer.PacketBuf) = .empty,
    bytes: usize = 0,
    /// 生效配置快照指针（由 AppProtocolRuntime 绑定到自身 cfg）。
    cfg: ?*const config_mod.Config = null,

    pub fn deinit(self: *Pool, allocator: std.mem.Allocator) void {
        while (self.free_list.pop()) |packet| {
            allocator.free(packet.buf_addr[0..packet.buf_len]);
            allocator.destroy(packet);
        }
        self.free_list.deinit(allocator);
    }

    pub fn copy(
        self: *Pool,
        allocator: std.mem.Allocator,
        headroom: usize,
        packet: *const zlink.buffer.PacketBuf,
    ) !*zlink.buffer.PacketBuf {
        const copy_len = packet.data_len;
        const capacity = headroom + copy_len;
        if (packet.data_off > packet.buf_len or copy_len > packet.buf_len - packet.data_off or
            capacity > std.math.maxInt(u16)) return error.BadFd;
        var stable: *zlink.buffer.PacketBuf = undefined;
        var fresh_backing = false;
        if (self.free_list.pop()) |candidate| {
            self.bytes -= candidate.buf_len;
            if (candidate.buf_len >= capacity) {
                stable = candidate;
            } else {
                allocator.free(candidate.buf_addr[0..candidate.buf_len]);
                allocator.destroy(candidate);
                fresh_backing = true;
            }
        } else {
            fresh_backing = true;
        }
        if (fresh_backing) {
            stable = allocator.create(zlink.buffer.PacketBuf) catch return error.NoMem;
            errdefer allocator.destroy(stable);
            const backing = allocator.alloc(u8, capacity) catch return error.NoMem;
            errdefer allocator.free(backing);
            stable.* = zlink.buffer.PacketBuf.init(backing.ptr);
            stable.buf_len = @intCast(capacity);
        } else {
            stable.free_cb = null;
            stable.free_ctx = null;
            stable.completion_cb = null;
            stable.lease_queue = 0;
            stable.lease_generation = 0;
            stable.lease_id = 0;
            stable.owner_core = 0;
            stable.refcnt = 1;
            stable.tx_time_ns = 0;
        }
        stable.data_off = @intCast(headroom);
        stable.data_len = copy_len;
        stable.l2_len = packet.l2_len;
        stable.l3_len = packet.l3_len;
        stable.l4_len = packet.l4_len;
        stable.ol_flags = packet.ol_flags;
        stable.seq = packet.seq;
        @memcpy(stable.buf_addr[stable.data_off .. stable.data_off + copy_len], packet.buf_addr[packet.data_off .. packet.data_off + copy_len]);
        if (packet.data_off >= 28 and stable.data_off >= 28) {
            @memcpy(stable.buf_addr[stable.data_off - 28 .. stable.data_off], packet.buf_addr[packet.data_off - 28 .. packet.data_off]);
        }
        return stable;
    }

    pub fn release(self: *Pool, allocator: std.mem.Allocator, packet: *zlink.buffer.PacketBuf) void {
        const max_bytes: usize = if (self.cfg) |cfg| cfg.app_owned_packet_max_bytes else 0;
        if (self.bytes + packet.buf_len <= max_bytes) {
            self.free_list.append(allocator, packet) catch {
                allocator.free(packet.buf_addr[0..packet.buf_len]);
                allocator.destroy(packet);
                return;
            };
            self.bytes += packet.buf_len;
            return;
        }
        allocator.free(packet.buf_addr[0..packet.buf_len]);
        allocator.destroy(packet);
    }
};
