//! AF_XDP 后端数据类型定义
//! 包含队列遥测、发送拷贝遥测、镜像环、空闲环和真实模式上下文等核心类型
const std = @import("std");
const zlink = @import("zlink");
const ring = @import("ring.zig");
const config_mod = @import("../../config.zig");

pub const MAX_QUEUES = 64;

// Linux XDP socket bind 标志（linux/if_xdp.h）
pub const XDP_SHARED_UMEM: u16 = 1 << 0;
pub const XDP_COPY: u16 = 1 << 1;
pub const XDP_ZEROCOPY: u16 = 1 << 2;
pub const XDP_USE_NEED_WAKEUP: u16 = 1 << 3;

// 队列遥测数据，反映各环的当前占用情况
pub const QueueTelemetry = struct {
    rx_ring_occupancy: u64,
    tx_ring_occupancy: u64,
    fill_ring_occupancy: u64,
    completion_ring_occupancy: u64,
    mirror_ring_occupancy: u64,
    free_ring_occupancy: u64,
};

// 发送拷贝遥测数据，记录 TX copy 路径的性能指标
pub const TxCopyTelemetry = struct {
    copy_calls: u64,
    copy_bytes: u64,
    copy_len_le_64: u64,
    copy_len_65_128: u64,
    copy_len_129_512: u64,
    copy_len_gt_512: u64,
};

pub const MirrorDesc = ring.MirrorDesc;

// 镜像环，用于在 worker 之间传递数据包引用
pub const MirrorRing = struct {
    producer: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    consumer: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    desc: [4096]MirrorDesc = [_]MirrorDesc{.{ .addr = 0, .len = 0 }} ** 4096,
    mask: u32 = 4095,
};

// 空闲环，用于回收已释放的 UMEM 地址
// 支持原子生产者和已发布生产者，实现安全的批量回收
pub const FreeRing = struct {
    /// 归还的 UMEM 帧可能由 processing 或 application 线程释放，
    /// 而队列属主则负责补充内核 Fill ring。
    mutex: std.atomic.Mutex = .unlocked,
    producer: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    published_producer: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    consumer: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    desc: [65536]u64 = [_]u64{0} ** 65536,
    mask: u32 = 65535,
    /// 由同一 Queue Owner 拥有的有界溢出区。这可以防止已满的
    /// FreeRing 静默丢失物理 UMEM 回收地址。
    ///
    /// D-4 容量缓解（混沌矩阵 N7/R4 取证）：单队列 RSS 聚集 + IRQ 迁移下，属主线程
    /// 因内核 Fill 环满（flushFreeRing 见 fill_avail==0 即早退、不推进 free_ring.consumer）
    /// 无法排空，65536 主环填满后回落到 pending/overflow。原各 1024 的窗口对聚集突发
    /// 过小，很快触底 → packetFreeCallback 1024 次重试 → terminal_fail（地址滞留、CPU 放大，
    /// 实测 deferred_overflow 270k→49M）。把两级 backlog 各放大到 8192（合计 16384，主环的 1/4）
    /// 作为突发吸收窗口：降低触底/重试放大频率。**这是容量缓解而非根因修复**——根因是
    /// RX 消费停滞（见 D-2）与单队列聚集，未在此处处理。所有访问均以 `% .len` 动态取模、
    /// head/tail 为 u32 环绕、无 mask 假设，且 FreeRing 非冻结 ABI 结构，改尺寸安全；
    /// 内存代价 (8192-1024)*8*2*MAX_QUEUES(64) ≈ 7.3MB 静态，相对每 FreeRing 既有 512KB desc 环可接受。
    /// 不变式 `ring+pending+overflow ≥ num_chunks`（num_chunks=umem_bytes/UMEM_CHUNK_SIZE）
    /// 由 main.zig setupXskRings 的 D-4 守卫在启动期校验：若 UMEM 超过本寄存池则告警。
    pending: [8192]u64 = [_]u64{0} ** 8192,
    pending_head: u32 = 0,
    pending_tail: u32 = 0,
    /// 当 ring 与 pending 预留都已满时使用的二级有界积压区。
    /// 它由队列属主排空。
    overflow: [8192]u64 = [_]u64{0} ** 8192,
    overflow_head: u32 = 0,
    overflow_tail: u32 = 0,
};

// 真实模式上下文，保存每个队列的所有运行时状态
// 包括 XSK FD、UMEM 映射、各环指针、绑定状态和统计数据
//
// 2026-09-09: Cache Line 对齐与伪共享消除。
// real_contexts 是 [MAX_QUEUES]RealCtx 数组，若不 64B 对齐，相邻队列
// 上下文会共享缓存行——一个 IO worker 的原子计数写会使邻近 worker 的
// 计数行失效（ping-pong）。增加 align(64) 保证每个队列独占缓存行，
// 并将每包热路径原子计数（rx_packets/tx_packets/rx_bytes/tx_bytes）
// 隔离在独立缓存行中，避免与低频字段（UMEM 指针/ring 映射）相互驱逐。
pub const CACHE_LINE_SIZE: usize = 64;

/// 64 字节缓存行填充（仅用于对齐，不携带语义）。
/// 用零初始化而非 undefined：Debug 构建会把 undefined 填成 0xaa，
/// 使包含该字段的全局（real_contexts）整体落入 .data；零值才能落到 .bss。
pub const CacheLinePad = struct {
    bytes: [CACHE_LINE_SIZE]u8 = std.mem.zeroes([CACHE_LINE_SIZE]u8),
};

pub const RealCtx = struct {
    xsk_fd: ?i32 = null,
    ifindex: u32 = 0,
    queue: u32 = 0,
    numa_node: u32 = 0,
    cpu_id: u32 = 0,
    worker_id: usize = 0,
    owner_id: ?u64 = null,

    umem_bytes: usize = 0,
    umem_fd: ?i32 = null,
    umem_mem: ?[]align(4096) u8 = null,
    umem_map_ptr: ?[*]u8 = null,
    umem_map_size: usize = 0,

    rx_map_ptr: ?[*]u8 = null,
    rx_map_size: usize = 0,
    tx_map_ptr: ?[*]u8 = null,
    tx_map_size: usize = 0,
    fill_map_ptr: ?[*]u8 = null,
    fill_map_size: usize = 0,
    comp_map_ptr: ?[*]u8 = null,
    comp_map_size: usize = 0,

    fill_ring: ?ring.XdpUmemRing = null,
    comp_ring: ?ring.XdpUmemRing = null,
    rx_ring: ?ring.XdpRing = null,
    tx_ring: ?ring.XdpRing = null,

    rx_entries: u32 = 32768,
    tx_entries: u32 = 32768,
    poll_fd_calls: usize = 0,
    /// STAGE3 NAPI 救活 kick 的上次执行时刻(monotonic ns;线程局部轮询者私有,
    /// 单 IO worker 所有权,无需原子)。用于把 kick 频率钉在 ≤1k/s/线程。
    last_napi_kick_ns: u64 = 0,
    /// 空闲阻塞模式下上次 sendto 安全网唤醒的时间戳（us，MONOTONIC）。
    /// 防止 NAPI 停摆后无人恢复（见 main.zig poll 的 P0-STALL-FIX 注释）。
    last_idle_wakeup_us: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// 绑定互斥：单队列模式下多个 IO worker 共享同一 queue ctx，
    /// 防止并发 ensureLazyInit（openPlaceholderXsk/setupXskRings/tryBindXsk）
    /// 相互覆盖导致 XSK 投递失败（af_xdp_rx=0, rx_dropped 增长）。
    bind_mutex: std.atomic.Mutex = .unlocked,
    poll_fd_last_errno: u16 = 0,
    bind_attempted: bool = false,
    bind_ok: bool = false,
    map_registered: bool = false,
    bind_last_errno: u16 = 0,
    bind_last_flags: u16 = 0,
    bind_calls: u32 = 0,
    bind_last_fail_ns: u64 = 0,
    bind_failures: u32 = 0,
    bind_short_circuit: bool = false,
    tx_alloc_idx: u32 = 0,
    tx_completed_idx: std.atomic.Value(u32) = .{ .raw = 0 },
    tx_region_base_chunk: u32 = 0,
    tx_region_chunks: u32 = 0,
    /// 直接 UMEM chunk 借出池的几何布局。Chunk 从
    /// UMEM 顶部（[lend_chunk_base, lend_chunk_base+count)）切分，
    /// 位于 RX fill 区域和循环 TX 区域之外，因此借出的缓冲
    /// 绝不会被 RX 回收或 TX region 轮转复用。
    lend_chunk_base: u32 = 0,
    lend_chunk_count: u32 = 0,
    /// Phase 8 / Task 12.2: TX 零拷贝借出池双水位迟滞仲裁器
    lend_arbiter: ?@import("../../io/lend_arbiter.zig").LendArbiter = null,
    /// TX region 峰值使用量（tx_alloc_idx % tx_region_chunks 的历史最大值）
    tx_region_peak: std.atomic.Value(u32) = .{ .raw = 0 },
    /// TX_COMPLETION_PIPELINE: 本队列上 processCompletionRingForCtx 调用次数 (atomic: 避免 IO worker 与 processing worker 并发自增的数据竞争)
    completion_poll_calls: std.atomic.Value(u64) = .{ .raw = 0 },
    /// TX_COMPLETION_PIPELINE: 每次调用处理的 descriptor 数之和（用于计算平均批次）
    completion_batch_sum: std.atomic.Value(u64) = .{ .raw = 0 },
    /// TX_COMPLETION_PIPELINE: 单次处理的最大 descriptor 数
    completion_batch_max: std.atomic.Value(u32) = .{ .raw = 0 },
    /// Fill Ring 主动补充：下一个可用于补充的 RX region chunk 索引
    /// 当 Fill Ring 水位极低且 FreeRing 为空时，从此索引开始取未使用的 chunk
    fill_reserve_next: u32 = 0,
    /// Fill Ring reserve 补充峰值（用于诊断）
    fill_reserve_peak: std.atomic.Value(u32) = .{ .raw = 0 },
    /// Fill Ring 低水位日志节流计数器（避免每轮 poll 都输出 warning）
    fill_low_log_tick: u32 = 0,
    tx_kick_pending: bool = false,
    tx_kick_count: u32 = 0,
    tx_kick_threshold: u32 = 32,
    /// 上次 TX sendto 的时间戳（ns, MONOTONIC，原子：IO/processing worker 可并发触发）。
    /// busy-poll 下用于把逐 poll/逐批 sendto 节流到 ZLSTACK_TX_KICK_INTERVAL_US。
    tx_kick_last_ns: std.atomic.Value(u64) = .{ .raw = 0 },
    // busy-poll 模式下周期性 sendto 触发 NAPI 轮询 RX 的节流计数器
    rx_wakeup_counter: u32 = 0,
    rx_wakeup_interval: u32 = 4, // 每 4 次 poll 发送一次 sendto 唤醒 NAPI（之前 8 导致 RX 轮询滞后）
    init_pid: i32 = 0,
    umem_instance_gen: u64 = 1,
    drain_timed_out_count: u64 = 0,
    stale_completions_rejected: u64 = 0,
    mirror_ring: MirrorRing = .{},
    free_ring: FreeRing = .{},
    packet_bufs: ?[]zlink.buffer.PacketBuf = null,

    // 用零初始化而非 undefined：Debug 构建会给 undefined 填 0xaa，
    // 使 64 个 RealCtx（含 512KB FreeRing）整体落入 .data，
    // 二进制膨胀 ~37MB；零值可落到 .bss，RSS 按需分页。
    tx_flat_addrs: [config_mod.GLOBAL_BATCH_SIZE]u64 = std.mem.zeroes([config_mod.GLOBAL_BATCH_SIZE]u64),
    tx_flat_lens: [config_mod.GLOBAL_BATCH_SIZE]u32 = std.mem.zeroes([config_mod.GLOBAL_BATCH_SIZE]u32),
    tx_pkt_type: [config_mod.GLOBAL_BATCH_SIZE]u8 = std.mem.zeroes([config_mod.GLOBAL_BATCH_SIZE]u8),
    // 热原子计数缓存行隔离。每个 IO worker 每包写一次，
    // 与低频控制字段分开，避免相互驱逐。
    hot_pad_before: CacheLinePad = .{},

    // per-queue packet stats — 原子字段，允许 stats() 跨线程安全读取
    rx_packets: std.atomic.Value(u64) = .{ .raw = 0 },
    tx_packets: std.atomic.Value(u64) = .{ .raw = 0 },
    rx_bytes: std.atomic.Value(u64) = .{ .raw = 0 },
    tx_bytes: std.atomic.Value(u64) = .{ .raw = 0 },
    hot_pad_after: CacheLinePad = .{},

    // ============================================================================
    // 控制报文预分配槽（Phase 5 优化）
    // ============================================================================
    // 控制报文（ACK/RST/FIN）≤ 128 字节，预分配 16 个槽避免旋转分配碎片
    ctrl_tx_slots: [CTRL_TX_SLOTS]CtrlTxSlot align(CTRL_TX_SLOT_SIZE) = std.mem.zeroes([CTRL_TX_SLOTS]CtrlTxSlot),
    ctrl_tx_next_idx: u32 = 0,
};

pub fn assertOwner(ctx: *const RealCtx) error{OwnerMismatch}!void {
    if (ctx.owner_id == null) return error.OwnerMismatch;
    const main = @import("main.zig");
    if (main.current_ctx) |cur| {
        if (cur != ctx and cur.queue != ctx.queue) {
            return error.OwnerMismatch;
        }
    }
}

/// 调用方已从 threadlocal `main.current_ctx` 解引用得到 ctx 时的轻量校验：
/// 跳过再次读取 TLS 与指针比较（owner 绑定仍校验）。
pub inline fn assertOwnerBound(ctx: *const RealCtx) error{OwnerMismatch}!void {
    if (ctx.owner_id == null) return error.OwnerMismatch;
}

test "types: queue owner assertion checks owner id" {
    var ctx: RealCtx = std.mem.zeroes(RealCtx);
    try std.testing.expectError(error.OwnerMismatch, assertOwner(&ctx));
    ctx.owner_id = 1;
    ctx.queue = 0;
    try assertOwner(&ctx);

    ctx.owner_id = 0;
    try assertOwner(&ctx);

    // 跨队列 mismatch 拒绝：当 worker 线程绑定了 queue 1 时，访问 queue 0 的 ctx 必须拦截
    const main = @import("main.zig");
    var worker_ctx: RealCtx = std.mem.zeroes(RealCtx);
    worker_ctx.owner_id = 2;
    worker_ctx.queue = 1;
    main.current_ctx = &worker_ctx;
    defer main.current_ctx = null;

    try std.testing.expectError(error.OwnerMismatch, assertOwner(&ctx));

    // 访问属主自身的 worker_ctx 应当正常放行
    try assertOwner(&worker_ctx);
}

/// 控制报文 TX 槽（128 字节，64 字节对齐）
pub const CtrlTxSlot = extern struct {
    data: [CTRL_TX_SLOT_SIZE]u8,
    in_use: std.atomic.Value(bool) = .init(false),
};

/// 控制报文槽数量（每队列 16 个，足够处理突发 ACK 风暴）
pub const CTRL_TX_SLOTS: usize = 16;

/// 控制报文槽大小（128 字节，覆盖 ACK/RST/FIN 最大尺寸）
pub const CTRL_TX_SLOT_SIZE: usize = 128;

/// 控制报文阈值：≤ 128 字节的报文视为控制报文，使用预分配槽
pub const CTRL_TX_THRESHOLD: usize = 128;
