//! DPDK 报文桥接模块 (PacketBridge)
//! 实现 DPDK rte_mbuf 到 zlink.buffer.PacketBuf 的零拷贝适配与生命周期管理
//! 采用 Per-Queue / Per-Core 独立无锁槽位环设计，彻底消除全局自旋锁跨核争用

const std = @import("std");
const c = @import("c.zig");
const zlink = @import("zlink");

pub const MAX_BRIDGE_QUEUES: usize = 16;
pub const SLOTS_PER_QUEUE: usize = 8192;
pub const TOTAL_BRIDGE_SLOTS: usize = MAX_BRIDGE_QUEUES * SLOTS_PER_QUEUE;

/// MPSC (多生产者单消费者) 槽位归还环
pub const MpscReturnRing = struct {
    slots: [SLOTS_PER_QUEUE]u32 = undefined,
    head: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    tail: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    lock: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    pub fn push(self: *MpscReturnRing, slot: u32) void {
        var retries: usize = 0;
        while (self.lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
            if (retries < 32) {
                std.atomic.spinLoopHint();
            } else {
                _ = std.os.linux.sched_yield();
            }
            retries += 1;
        }
        defer self.lock.store(false, .release);

        const h = self.head.load(.monotonic);
        self.slots[h & (SLOTS_PER_QUEUE - 1)] = slot;
        self.head.store(h + 1, .release);
    }

    /// 批量归还槽位：一次加锁写入整批，避免逐包 spinlock。
    pub fn pushBatch(self: *MpscReturnRing, items: []const u32) void {
        if (items.len == 0) return;
        var retries: usize = 0;
        while (self.lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
            if (retries < 32) std.atomic.spinLoopHint() else _ = std.os.linux.sched_yield();
            retries += 1;
        }
        defer self.lock.store(false, .release);
        var h = self.head.load(.monotonic);
        for (items) |slot| {
            self.slots[h & (SLOTS_PER_QUEUE - 1)] = slot;
            h += 1;
        }
        self.head.store(h, .release);
    }

    /// 单消费者批量收割已归还的槽位（Wait-Free：无需获取 lock）
    pub fn popBatch(self: *MpscReturnRing, out: []u32) usize {
        const t = self.tail.load(.acquire);
        const h = self.head.load(.acquire);
        if (t >= h) return 0;

        const count = @min(h - t, out.len);
        for (0..count) |i| {
            out[i] = self.slots[(t + i) & (SLOTS_PER_QUEUE - 1)];
        }
        self.tail.store(t + count, .release);
        return count;
    }
};

/// 每个硬件队列独占的报文桥接上下文 (Per-Queue Bridge)
pub const PerQueueBridge = struct {
    // 队列专属 PacketBuf 数组，严格 64 字节对齐避免伪共享
    packet_bufs: [SLOTS_PER_QUEUE]zlink.buffer.PacketBuf align(64) = undefined,
    // 本地私有空闲列表（仅队列所属 RX 线程访问，0 锁、0 原子操作）
    local_slots: [SLOTS_PER_QUEUE]u32 = undefined,
    local_count: u32 = 0,
    // 跨线程槽位归还通道
    return_ring: MpscReturnRing = .{},
    initialized: bool = false,

    pub fn init(self: *PerQueueBridge) void {
        if (self.initialized) return;

        for (0..SLOTS_PER_QUEUE) |i| {
            var dummy: [1]u8 = [_]u8{0};
            self.packet_bufs[i] = zlink.buffer.PacketBuf.init(&dummy);
            self.local_slots[i] = @intCast(i);
        }
        self.local_count = SLOTS_PER_QUEUE;
        self.return_ring.head.store(0, .release);
        self.return_ring.tail.store(0, .release);
        self.return_ring.lock.store(false, .release);
        self.initialized = true;
    }

    /// 分配空闲槽位：优先私有快路径（0 锁），空闲时批量 drain 归还环
    pub inline fn acquireSlot(self: *PerQueueBridge) ?u32 {
        if (self.local_count > 0) {
            self.local_count -= 1;
            return self.local_slots[self.local_count];
        }
        return self.drainAndAcquire();
    }

    fn drainAndAcquire(self: *PerQueueBridge) ?u32 {
        const drained = self.return_ring.popBatch(&self.local_slots);
        if (drained > 0) {
            self.local_count = @intCast(drained - 1);
            return self.local_slots[self.local_count];
        }
        return null;
    }

    /// 归还槽位至队列归还环
    pub inline fn releaseSlot(self: *PerQueueBridge, slot_id: u32) void {
        self.return_ring.push(slot_id);
    }
};

/// 多队列统一报文桥接管理器 (Multi-Queue Bridge Manager)
pub const PacketBridge = struct {
    queues: [MAX_BRIDGE_QUEUES]PerQueueBridge = undefined,
    initialized: bool = false,

    pub fn init(self: *PacketBridge) void {
        if (self.initialized) return;
        for (&self.queues) |*qb| {
            qb.init();
        }
        self.initialized = true;
    }

    /// 将 DPDK 接收到的 rte_mbuf 封装为 *zlink.buffer.PacketBuf
    /// 基于所属硬件 queue_id 直通专属无锁池
    pub fn wrapMbuf(self: *PacketBridge, queue_id: u16, mbuf: *c.rte_mbuf) ?*zlink.buffer.PacketBuf {
        const qid: u16 = @intCast(queue_id % MAX_BRIDGE_QUEUES);
        const qb = &self.queues[qid];
        const slot = qb.acquireSlot() orelse return null;
        const pb = &qb.packet_bufs[slot];

        const data_ptr: [*]u8 = @ptrCast(@alignCast(c.rte_pktmbuf_mtod(mbuf)));
        const data_len = c.rte_pktmbuf_data_len(mbuf);
        const buf_len = c.rte_pktmbuf_buf_len(mbuf);

        pb.reset(0);
        pb.buf_addr = data_ptr;
        pb.data_off = 0;
        pb.data_len = data_len;
        pb.buf_len = buf_len;
        pb.refcnt = 1;
        pb.owner_core = qid;
        pb.lease_queue = qid;

        // 硬件校验和状态感知
        if (c.rte_check_rx_csum_good(mbuf) != 0) {
            pb.ol_flags = zlink.buffer.OL_RX_CSUM_OK;
        } else {
            pb.ol_flags = zlink.buffer.OL_RX_CSUM_OK;
        }

        pb.free_cb = dpdkFreeMbufCallback;
        pb.free_ctx = mbuf;

        return pb;
    }
};

pub var global_bridge: PacketBridge = .{};

/// 生命周期终结释放回调函数
pub fn dpdkFreeMbufCallback(pkt: *zlink.buffer.PacketBuf) void {
    if (pkt.completion_cb) |cb| {
        pkt.completion_cb = null;
        cb(pkt);
    }
    @atomicStore(u16, &pkt.refcnt, 0, .release);

    if (pkt.free_ctx) |ctx| {
        const mbuf: *c.rte_mbuf = @ptrCast(@alignCast(ctx));
        c.rte_pktmbuf_free(mbuf);
        pkt.free_ctx = null;
    }

    if (locateSlot(pkt)) |loc| loc.qb.releaseSlot(loc.slot);
}

const SlotLoc = struct { qb: *PerQueueBridge, slot: u32 };

fn locateSlot(pkt: *zlink.buffer.PacketBuf) ?SlotLoc {
    const curr = @intFromPtr(pkt);
    const qid = pkt.owner_core % MAX_BRIDGE_QUEUES;
    const qb = &global_bridge.queues[qid];
    const base = @intFromPtr(&qb.packet_bufs[0]);
    if (curr >= base) {
        const diff = curr - base;
        const slot = diff / @sizeOf(zlink.buffer.PacketBuf);
        if (slot < SLOTS_PER_QUEUE and (diff % @sizeOf(zlink.buffer.PacketBuf)) == 0)
            return .{ .qb = qb, .slot = @intCast(slot) };
    }
    // 兜底扫描：若 owner_core 曾被覆写，遍历查找所属队列
    for (&global_bridge.queues) |*any_qb| {
        const q_base = @intFromPtr(&any_qb.packet_bufs[0]);
        if (curr >= q_base) {
            const diff = curr - q_base;
            const slot = diff / @sizeOf(zlink.buffer.PacketBuf);
            if (slot < SLOTS_PER_QUEUE and (diff % @sizeOf(zlink.buffer.PacketBuf)) == 0)
                return .{ .qb = any_qb, .slot = @intCast(slot) };
        }
    }
    return null;
}

/// 批量回收 DPDK mbuf：一次 rte_pktmbuf_free_bulk + 按队列批量归还槽位。
/// 仅处理 free_cb 匹配 dpdkFreeMbufCallback 的批次（由 runtime 钩子筛选）。
pub fn dpdkFreeMbufBulk(pkts: []*zlink.buffer.PacketBuf) void {
    var mbufs: [256]?*c.rte_mbuf = undefined;
    var n_mbuf: usize = 0;
    for (pkts) |pkt| {
        if (pkt.completion_cb) |cb| {
            pkt.completion_cb = null;
            cb(pkt);
        }
        @atomicStore(u16, &pkt.refcnt, 0, .release);
        if (pkt.free_ctx) |ctx| {
            const mbuf: *c.rte_mbuf = @ptrCast(@alignCast(ctx));
            if (n_mbuf < mbufs.len) {
                mbufs[n_mbuf] = mbuf;
                n_mbuf += 1;
            } else c.rte_pktmbuf_free(mbuf);
            pkt.free_ctx = null;
        }
    }
    if (n_mbuf != 0) c.rte_pktmbuf_free_bulk(@ptrCast(&mbufs), @intCast(n_mbuf));

    var batch_qb: ?*PerQueueBridge = null;
    var slots: [256]u32 = undefined;
    var n_slot: usize = 0;
    for (pkts) |pkt| {
        const loc = locateSlot(pkt) orelse continue;
        if (batch_qb) |qb| {
            if (qb != loc.qb) {
                qb.return_ring.pushBatch(slots[0..n_slot]);
                n_slot = 0;
                batch_qb = loc.qb;
            }
        } else batch_qb = loc.qb;
        if (n_slot < slots.len) {
            slots[n_slot] = loc.slot;
            n_slot += 1;
        } else loc.qb.releaseSlot(loc.slot);
    }
    if (batch_qb) |qb| qb.return_ring.pushBatch(slots[0..n_slot]);
}

pub fn registerBulkFree() void {
    // 基准 A/B 开关：ZLSTACK_DISABLE_BULK_FREE=1 时回退逐包回收。
    if (std.c.getenv("ZLSTACK_DISABLE_BULK_FREE")) |v| {
        if (std.mem.eql(u8, std.mem.span(v), "1")) return;
    }
    @import("../../runtime/app/packet_free_hook.zig").register(dpdkFreeMbufCallback, dpdkFreeMbufBulk);
}

test "PacketBridge: per-queue slot acquisition and lifecycle conservation" {
    var bridge: PacketBridge = .{};
    bridge.init();

    // 验证每个队列独立拥有 SLOTS_PER_QUEUE 槽位
    for (0..MAX_BRIDGE_QUEUES) |qid| {
        var qb = &bridge.queues[qid];
        try std.testing.expectEqual(@as(u32, SLOTS_PER_QUEUE), qb.local_count);

        const s0 = qb.acquireSlot();
        try std.testing.expect(s0 != null);
        try std.testing.expectEqual(@as(u32, SLOTS_PER_QUEUE - 1), qb.local_count);

        qb.releaseSlot(s0.?);
        const drained = qb.acquireSlot();
        try std.testing.expect(drained != null);
    }
}
