//! DPDK 后端主模块。
//! 实现 BackendOps 接口，提供 DPDK 的初始化、销毁、单包/批量收发、轮询及统计查询功能。

const std = @import("std");
const bootstrap = @import("../../runtime/core/bootstrap.zig");
const trait = @import("../trait.zig");
const stats_mod = @import("../../observability/stats.zig");

const types = @import("types.zig");
const dpdk_config = @import("config.zig");
const dpdk_init = @import("init.zig");
const dpdk_mempool = @import("mempool.zig");
const dpdk_rx = @import("rx.zig");
const dpdk_tx = @import("tx.zig");
const dpdk_queue = @import("queue.zig");
const counters = @import("counters.zig");
const packet_bridge = @import("packet_bridge.zig");
const zlink = @import("zlink");

const c = @import("c.zig");

/// DPDK 后端运行时状态与上下文封装（治理散落的全局状态）
pub const DpdkBackendContext = struct {
    stats: trait.BackendStats = .{ .init_ok = false },
    config: ?types.DpdkConfig = null,
    mempool: ?dpdk_mempool.MempoolManager = null,
    queue_count: u32 = 0,
    queue_ctxs: [types.MAX_QUEUES]types.DpdkQueueCtx = undefined,
};

pub var g_dpdk_ctx: DpdkBackendContext = .{};

// 当前线程的队列 ID
threadlocal var g_current_queue_id: u16 = 0;

// 设置当前线程使用的队列 ID
pub fn setCurrentQueue(queue_id: u16) void {
    if (g_dpdk_ctx.queue_count > 0) {
        g_current_queue_id = @intCast(queue_id % g_dpdk_ctx.queue_count);
    } else {
        g_current_queue_id = 0;
    }
}

// 获取当前线程的队列上下文指针
pub fn getCurrentQueueCtx() *types.DpdkQueueCtx {
    const qid = if (g_dpdk_ctx.queue_count > 0) g_current_queue_id % g_dpdk_ctx.queue_count else 0;
    return &g_dpdk_ctx.queue_ctxs[qid];
}

// 初始化 DPDK 后端：解析配置、初始化 EAL、创建内存池、配置端口和队列
pub fn init() !void {
    g_dpdk_ctx.stats.init_ok = false;

    std.log.info("DPDK: initializing backend...", .{});

    packet_bridge.global_bridge.init();
    packet_bridge.registerBulkFree();

    const cfg = dpdk_config.parseConfig(std.heap.page_allocator, bootstrap.config());
    g_dpdk_ctx.config = cfg;

    std.log.info("DPDK: config port={s} interface={s} queues={} mempool={}", .{ cfg.port_name, cfg.interface, cfg.queue_count, cfg.mempool_size });

    dpdk_init.initEal(std.heap.page_allocator, &cfg) catch |err| {
        std.log.err("DPDK: EAL init failed: {}", .{err});
        return err;
    };

    const port_id = dpdk_init.findPortByName(cfg.port_name) orelse {
        std.log.err("DPDK: port not found: {s}", .{cfg.port_name});
        return error.PortNotFound;
    };

    const port_info = dpdk_init.getPortInfo(port_id).?;
    var numa_node = port_info.numa_node;
    if (numa_node >= 65535) {
        numa_node = 0;
        std.log.info("DPDK: invalid numa node, using 0", .{});
    }

    std.log.info("DPDK: found port {} numa={}", .{ port_id, numa_node });

    g_dpdk_ctx.mempool = dpdk_mempool.MempoolManager.init("zlstack_pool", cfg.mempool_size, numa_node) catch |err| {
        std.log.err("DPDK: mempool init failed: {}", .{err});
        return err;
    };

    g_dpdk_ctx.queue_count = cfg.queue_count;

    std.log.info("DPDK: configuring port {} with {} rx/tx queues...", .{ port_id, cfg.queue_count });
    // 多队列时启用 RSS Toeplitz 硬件分流（与 AF_XDP 软件 RSS 键对齐）
    if (cfg.queue_count > 1) {
        dpdk_queue.configurePortRss(port_id, @intCast(cfg.queue_count), @intCast(cfg.queue_count)) catch |err| {
            std.log.err("DPDK: port configure with RSS failed: {}", .{err});
            return err;
        };
    } else {
        dpdk_queue.configurePort(port_id, @intCast(cfg.queue_count), @intCast(cfg.queue_count)) catch |err| {
            std.log.err("DPDK: port configure failed: {}", .{err});
            return err;
        };
    }

    std.log.info("DPDK: setting up {} queues...", .{cfg.queue_count});
    for (0..cfg.queue_count) |qid| {
        const qcfg = dpdk_queue.QueueConfig{
            .port_id = port_id,
            .queue_id = @intCast(qid),
            .numa_node = numa_node,
            .rx_desc = dpdk_queue.DEFAULT_RX_DESC,
            .tx_desc = dpdk_queue.DEFAULT_TX_DESC,
        };
        std.log.info("DPDK: setting up RX queue {}...", .{qid});
        dpdk_queue.setupRxQueue(qcfg, &g_dpdk_ctx.mempool.?) catch |err| {
            std.log.err("DPDK: RX queue {} setup failed: {}", .{ qid, err });
            return err;
        };
        std.log.info("DPDK: setting up TX queue {}...", .{qid});
        dpdk_queue.setupTxQueue(qcfg) catch |err| {
            std.log.err("DPDK: TX queue {} setup failed: {}", .{ qid, err });
            return err;
        };

        g_dpdk_ctx.queue_ctxs[qid] = types.DpdkQueueCtx.init(port_id, @intCast(qid), numa_node);
    }

    std.log.info("DPDK: starting port {}...", .{port_id});
    dpdk_queue.startPort(port_id) catch |err| {
        std.log.err("DPDK: port start failed: {}", .{err});
        return err;
    };

    g_dpdk_ctx.stats.init_ok = true;
    std.log.info("DPDK: backend initialized: port={} queues={}", .{ port_id, cfg.queue_count });
}

// 销毁 DPDK 后端：停止端口、释放内存池、清理 EAL
pub fn deinit() void {
    const port_id = if (g_dpdk_ctx.queue_count > 0) g_dpdk_ctx.queue_ctxs[0].port_id else return;
    dpdk_queue.stopPort(port_id);
    if (g_dpdk_ctx.mempool) |*mp| {
        mp.deinit();
    }
    dpdk_init.deinitEal();
    g_dpdk_ctx.stats.init_ok = false;
}

// 发送单个数据包
pub fn send(buf: []const u8) !usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;
    const ctx = getCurrentQueueCtx();

    var bufs = [_][]const u8{buf};
    return dpdk_tx.sendBatch(ctx.port_id, ctx.queue_id, &g_dpdk_ctx.mempool.?, &bufs);
}

// 接收单个数据包
pub fn recv(out: []u8) !usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;
    const ctx = getCurrentQueueCtx();

    var mbufs: [1]*c.rte_mbuf = undefined;
    const n = dpdk_rx.rxBurst(ctx.port_id, ctx.queue_id, &mbufs, 1);
    if (n == 0) return 0;

    const len = dpdk_rx.extractPacketData(mbufs[0], out);
    c.rte_pktmbuf_free(mbufs[0]);
    _ = counters.rx_pkts.fetchAdd(1, .monotonic);
    _ = counters.rx_bytes.fetchAdd(len, .monotonic);
    _ = stats_mod.globalStats().rx_packets.fetchAdd(1, .monotonic);
    _ = stats_mod.globalStats().rx_bytes.fetchAdd(len, .monotonic);
    return len;
}

// 轮询等待（DPDK PMD 模式下对网卡做有界忙轮询）。
// DPDK 没有 fd 级唤醒机制：空闲阻塞若盲目 sleep，每个 idle→busy 转换都会
// 叠加 timeout_ms 的固定延迟（AF_XDP 靠 poll(xsk_fd) 被包即时唤醒，DPDK 无此能力）。
// 因此这里改为在 timeout_ms 窗口内忙轮询 rte_eth_rx_burst，把收到的 mbuf 缓冲进
// 队列上下文，由同轮 recvBatchPktEntry drain，实现接近零延迟的空闲唤醒。
// 使用迭代预算而非 clock_gettime 计时：vDSO/libc 时钟在热循环中占比过高。
pub fn poll(timeout_ms: i32) !usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;

    // 周期性适度让出 CPU 给内核 softirq，但降低频率避免在热路径频繁触发上下文切换
    const tlr = struct {
        threadlocal var poll_calls: u32 = 0;
    };
    tlr.poll_calls +%= 1;
    if ((tlr.poll_calls & 255) == 0) {
        _ = std.os.linux.sched_yield();
    }

    if (timeout_ms <= 0) return 0;

    const ctx = getCurrentQueueCtx();
    if (ctx.pending_count > 0) return ctx.pending_count;

    var mbufs: [types.RX_BURST_SIZE]*c.rte_mbuf = undefined;
    const n = dpdk_rx.rxBurst(ctx.port_id, ctx.queue_id, &mbufs, types.RX_BURST_SIZE);
    if (n > 0) {
        const room = ctx.pending_mbufs.len - ctx.pending_count;
        const copy_n = @min(n, room);
        for (0..copy_n) |i| {
            ctx.pending_mbufs[ctx.pending_count + i] = mbufs[i];
        }
        ctx.pending_count += copy_n;
        for (copy_n..n) |i| {
            c.rte_pktmbuf_free(mbufs[i]);
        }
        return copy_n;
    }

    _ = counters.rx_empty_polls.fetchAdd(1, .monotonic);
    _ = std.os.linux.sched_yield();
    return 0;
}

// 获取后端统计信息
pub fn stats() trait.BackendStats {
    return .{
        .init_ok = g_dpdk_ctx.stats.init_ok,
        .tx_pkts = counters.tx_pkts.load(.monotonic),
        .rx_pkts = counters.rx_pkts.load(.monotonic),
        .tx_bytes = counters.tx_bytes.load(.monotonic),
        .rx_bytes = counters.rx_bytes.load(.monotonic),
    };
}

// 批量发送数据包
pub fn sendBatch(bufs: [][]const u8) !usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;
    const ctx = getCurrentQueueCtx();

    const sent = dpdk_tx.sendBatch(ctx.port_id, ctx.queue_id, &g_dpdk_ctx.mempool.?, bufs);
    if (sent > 0) {
        var total_tx_bytes: usize = 0;
        for (0..sent) |i| total_tx_bytes += bufs[i].len;
        _ = stats_mod.globalStats().tx_packets.fetchAdd(sent, .monotonic);
        _ = stats_mod.globalStats().tx_bytes.fetchAdd(total_tx_bytes, .monotonic);
    }
    return sent;
}

// 批量接收数据包到输出缓冲区
pub fn recvBatch(out: [][]u8, out_lens: []usize) !usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;
    const ctx = getCurrentQueueCtx();

    const batch_size = @min(out.len, types.RX_BURST_SIZE);
    const n = dpdk_rx.rxBurst(ctx.port_id, ctx.queue_id, &ctx.mbufs, batch_size);
    if (n == 0) {
        _ = counters.rx_empty_polls.fetchAdd(1, .monotonic);
        return 0;
    }
    _ = counters.rx_batch_calls.fetchAdd(1, .monotonic);
    _ = counters.rx_batch_pkts.fetchAdd(n, .monotonic);

    const received = dpdk_rx.recvBatchFromMbufs(&ctx.mbufs, n, out, out_lens);

    var total_rx_bytes: usize = 0;
    for (0..received) |i| total_rx_bytes += out_lens[i];
    _ = stats_mod.globalStats().rx_packets.fetchAdd(received, .monotonic);
    _ = stats_mod.globalStats().rx_bytes.fetchAdd(total_rx_bytes, .monotonic);

    return received;
}

// 批量接收数据包，以 *zlink.buffer.PacketBuf（anyopaque 指针）形式返回
fn recvBatchPktEntry(out: []*anyopaque) anyerror!usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;
    const ctx = getCurrentQueueCtx();

    var valid: usize = 0;
    var total_rx_bytes: usize = 0;

    // 1. 先 drain poll() 在空闲阻塞期间预取的 mbuf，避免空闲唤醒引入延迟。
    while (ctx.pending_count > 0 and valid < out.len) {
        ctx.pending_count -= 1;
        const mbuf = ctx.pending_mbufs[ctx.pending_count];
        ctx.pending_mbufs[ctx.pending_count] = undefined;
        if (packet_bridge.global_bridge.wrapMbuf(ctx.queue_id, mbuf)) |pb| {
            pb.owner_core = ctx.queue_id;
            pb.lease_queue = ctx.queue_id;
            out[valid] = @ptrCast(pb);
            total_rx_bytes += pb.data_len;
            valid += 1;
        } else {
            c.rte_pktmbuf_free(mbuf);
        }
    }

    // 2. 再从 NIC 直接 burst 剩余槽位。
    const batch_size = @min(out.len - valid, types.RX_BURST_SIZE);
    var local_mbufs: [types.RX_BURST_SIZE]*c.rte_mbuf = undefined;
    const n = dpdk_rx.rxBurst(ctx.port_id, ctx.queue_id, &local_mbufs, batch_size);
    if (n == 0) {
        if (valid == 0) _ = counters.rx_empty_polls.fetchAdd(1, .monotonic);
    } else {
        _ = counters.rx_batch_calls.fetchAdd(1, .monotonic);
        _ = counters.rx_batch_pkts.fetchAdd(n, .monotonic);
    }

    for (0..n) |i| {
        const mbuf = local_mbufs[i];
        if (valid >= out.len) {
            c.rte_pktmbuf_free(mbuf);
            continue;
        }
        if (packet_bridge.global_bridge.wrapMbuf(ctx.queue_id, mbuf)) |pb| {
            pb.owner_core = ctx.queue_id;
            pb.lease_queue = ctx.queue_id;
            out[valid] = @ptrCast(pb);
            total_rx_bytes += pb.data_len;
            valid += 1;
        } else {
            c.rte_pktmbuf_free(mbuf);
        }
    }

    if (valid > 0) {
        _ = counters.rx_pkts.fetchAdd(valid, .monotonic);
        _ = counters.rx_bytes.fetchAdd(total_rx_bytes, .monotonic);
        _ = stats_mod.globalStats().rx_packets.fetchAdd(valid, .monotonic);
        _ = stats_mod.globalStats().rx_bytes.fetchAdd(total_rx_bytes, .monotonic);
    }
    return valid;
}

// 批量发送数据包 (*zlink.buffer.PacketBuf 指针形式)
fn sendBatchPktEntry(pkts: []*anyopaque) anyerror!usize {
    if (!g_dpdk_ctx.stats.init_ok) return error.BackendUnavailable;
    const ctx = getCurrentQueueCtx();
    const mp = &(g_dpdk_ctx.mempool orelse return error.BackendUnavailable);
    var mbufs: [types.RX_BURST_SIZE]*c.rte_mbuf = undefined;
    const count = @min(pkts.len, types.RX_BURST_SIZE);
    var prepared: usize = 0;
    var total_bytes: usize = 0;

    for (0..count) |i| {
        const p: *zlink.buffer.PacketBuf = @ptrCast(@alignCast(pkts[i]));
        const payload = p.buf_addr[p.data_off .. p.data_off + p.data_len];
        const mbuf = mp.get() orelse break;
        if (dpdk_tx.prepareMbufWithFlags(mbuf, payload, p.ol_flags, p.l2_len, p.l3_len)) {
            mbufs[prepared] = mbuf;
            prepared += 1;
            total_bytes += payload.len;
        } else {
            mp.put(mbuf);
        }
    }

    if (prepared == 0) return 0;

    const nb_tx = dpdk_tx.txBurst(ctx.port_id, ctx.queue_id, &mbufs, prepared);

    // 释放成功发送的携带回调的数据包
    for (0..nb_tx) |i| {
        const p: *zlink.buffer.PacketBuf = @ptrCast(@alignCast(pkts[i]));
        if (p.free_cb) |cb| {
            cb(p);
        }
    }

    for (nb_tx..prepared) |i| {
        c.rte_pktmbuf_free(mbufs[i]);
    }
    if (nb_tx > 0) {
        _ = stats_mod.globalStats().tx_packets.fetchAdd(nb_tx, .monotonic);
        _ = stats_mod.globalStats().tx_bytes.fetchAdd(total_bytes, .monotonic);
        _ = counters.tx_pkts.fetchAdd(nb_tx, .monotonic);
        _ = counters.tx_bytes.fetchAdd(total_bytes, .monotonic);
    }
    return nb_tx;
}

fn selectQueueEntry(queue_id: u32) void {
    setCurrentQueue(@intCast(queue_id));
}

pub const engine_driver = @import("engine_driver.zig");

/// DPDK 只读能力描述（B3）。
/// 连续帧构建支持且运行启用（单 mbuf）；checksum 卸载路径已接线（rte_set_tx_offload_flags）但默认运行未启用；
/// 外部内存不支持（sendBatchPktEntry 拷贝入 mbuf，无 UMEM lend）；完成语义为同步（tx_burst 后同步触发 free_cb）。
pub fn capabilities() trait.BackendCapabilities {
    return .{
        .contiguous_frame = .{ .build_supported = true, .runtime_enabled = true },
        .checksum_offload = .{ .build_supported = true, .runtime_enabled = false },
        .external_memory = .{ .build_supported = false, .runtime_enabled = false },
        .completion = .synchronous,
    };
}

// 导出 BackendOps 接口表
pub const ops = trait.BackendOps{
    .init = init,
    .deinit = deinit,
    .send = send,
    .recv = recv,
    .sendBatch = sendBatch,
    .recvBatch = recvBatch,
    .recvBatchPkt = recvBatchPktEntry,
    .sendBatchPkt = sendBatchPktEntry,
    .poll = poll,
    .selectQueue = selectQueueEntry,
    .stats = stats,
    .capabilities = capabilities,
};
