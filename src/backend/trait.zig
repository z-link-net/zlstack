//! 后端抽象层 trait 定义
//! 定义后端（TAP/AF_XDP/DPDK）的统一接口规范，
//! 包括 BackendKind 枚举、BackendStats 统计结构和 BackendOps 操作函数表。

const std = @import("std");
const util = @import("../common/util.zig");
const zabi = @import("zlstack_abi");

pub const engine = @import("engine.zig");
pub const mempool = @import("mempool.zig");
pub const NicQueueEngine = engine.NicQueueEngine;
pub const PacketDesc = zabi.backend_desc.PacketDesc;
pub const PacketFlags = zabi.backend_desc.PacketFlags;
pub const PacketMemPool = mempool.PacketMemPool;

/// 后端类型枚举：tap（虚拟设备）、af_xdp、dpdk
pub const BackendKind = enum {
    tap,
    af_xdp,
    dpdk,
};

// CONTRACT 架构：后端要么初始化成功，要么失败退出
/// 后端运行时统计信息
pub const BackendStats = struct {
    /// 初始化是否成功
    init_ok: bool = false,
    /// 发送的数据包总数
    tx_pkts: usize = 0,
    /// 接收的数据包总数
    rx_pkts: usize = 0,
    /// 发送的总字节数
    tx_bytes: usize = 0,
    /// 接收的总字节数
    rx_bytes: usize = 0,
};

/// TX 完成语义（B3 只读能力维度）。
/// 描述后端如何向 worker 通知 TX 完成；设备完成不等同 TCP ACK。
pub const CompletionSemantics = enum {
    /// 同步：send/sendBatch 返回即后端已接受并同步触发释放回调（TAP write、DPDK tx_burst）。
    synchronous,
    /// 异步：经完成环回收后才触发释放回调（AF_XDP completion ring）。
    async_completion_ring,
};

/// 单项能力的构建/运行两态。
/// 每包可用由调用方按帧几何/卸载标志判定（见 BackendCapabilities.contiguousFrameFits）。
pub const CapabilitySupport = struct {
    /// 构建支持：编译期是否编入该能力路径（如 DPDK dummy 为 false）。
    build_supported: bool = false,
    /// 运行启用：当前配置/绑定是否激活；默认保守 false。
    runtime_enabled: bool = false,
};

/// 后端只读能力描述（B3）。
/// 四个维度各区分构建支持/运行启用，每包可用由调用方判定；只读查询不改变后端状态。
/// scatter-gather 不在 B3 启用（另立实验）；连续帧能力即隐含单段连续内存约束。
pub const BackendCapabilities = struct {
    /// 连续帧：单帧须落于一段连续内存（UMEM chunk / TAP write / DPDK mbuf）。
    contiguous_frame: CapabilitySupport = .{},
    /// checksum 卸载：硬件 TX checksum offload；否则由软件 fixup。
    checksum_offload: CapabilitySupport = .{},
    /// 外部内存：能否从调用方注册的外部内存（UMEM lend / sendExternal）零拷贝发送。
    external_memory: CapabilitySupport = .{},
    /// 完成语义：同步或异步完成环。
    completion: CompletionSemantics = .synchronous,

    /// 每包可用：连续帧能力构建支持且运行启用，且帧长不超过单 chunk 容量。
    /// 超出则单段连续内存无法容纳（scatter-gather 未启用），调用方须保持复制/错误路径。
    pub fn contiguousFrameFits(self: BackendCapabilities, frame_len: usize, chunk_size: usize) bool {
        return self.contiguous_frame.build_supported and self.contiguous_frame.runtime_enabled and frame_len <= chunk_size;
    }
};

/// 后端操作函数表
/// 定义所有后端必须实现的接口函数指针集合
pub const BackendOps = struct {
    /// 初始化后端设备
    init: *const fn () anyerror!void,
    /// 销毁后端设备，释放资源
    deinit: *const fn () void,
    /// 发送单个数据包
    send: *const fn ([]const u8) anyerror!usize,
    /// 接收单个数据包
    recv: *const fn ([]u8) anyerror!usize,
    /// 批量发送数据包
    sendBatch: *const fn ([][]const u8) anyerror!usize,
    /// 批量接收数据包
    recvBatch: *const fn ([][]u8, []usize) anyerror!usize,
    /// 批量接收数据包（指针形式，零拷贝路径）
    recvBatchPkt: ?*const fn ([]*anyopaque) anyerror!usize = null,
    /// 批量发送数据包（指针形式，零拷贝路径）
    sendBatchPkt: ?*const fn ([]*anyopaque) anyerror!usize = null,
    /// 触发 TX 刷新（kick），可选
    flushTxKick: ?*const fn () void = null,
    /// 高频率处理完成事件（如 AF_XDP completion ring 回收），不阻塞。
    /// 用于在 busy-poll 循环中定期调用，防止 TX completion 堆积导致系统挂死。
    processCompletions: ?*const fn () void = null,
    /// 轮询后端，等待数据包到达（timeout_ms 为超时毫秒数）
    poll: *const fn (i32) anyerror!usize,
    /// 选择调用线程使用的队列上下文。只有单个共享上下文的后端
    /// 可以不设置此项。
    selectQueue: ?*const fn (u32) void = null,
    /// 获取后端统计信息
    stats: *const fn () BackendStats,
    /// 获取后端只读能力描述（B3）；可选，未接线时调用方按保守默认（全不支持/同步）处理。
    capabilities: ?*const fn () BackendCapabilities = null,
};

// 检查环境变量是否启用（值为 "1"/"true"/"yes"）
fn envEnabled(name: [:0]const u8) bool {
    const p = std.c.getenv(name) orelse return false;
    const v = std.mem.span(p);
    return std.mem.eql(u8, v, "1") or std.ascii.eqlIgnoreCase(v, "true") or std.ascii.eqlIgnoreCase(v, "yes");
}

// 读取环境变量值，返回可选字符串
fn envValue(name: [:0]const u8) ?[]const u8 {
    const p = std.c.getenv(name) orelse return null;
    return std.mem.span(p);
}

// CONTRACT 架构：移除自动回退机制
// 后端选择完全由配置决定，失败即错误

test "trait: BackendCapabilities defaults are conservative" {
    const caps = BackendCapabilities{};
    try std.testing.expect(!caps.contiguous_frame.build_supported);
    try std.testing.expect(!caps.contiguous_frame.runtime_enabled);
    try std.testing.expect(!caps.checksum_offload.build_supported);
    try std.testing.expect(!caps.external_memory.build_supported);
    try std.testing.expectEqual(CompletionSemantics.synchronous, caps.completion);
    // 默认保守：连续帧能力未启用→每包不可用。
    try std.testing.expect(!caps.contiguousFrameFits(64, 2048));
}

test "trait: contiguousFrameFits distinguishes build/runtime/per-packet" {
    // 构建支持但运行未启用→每包不可用（区分构建支持与运行启用）。
    const build_only = BackendCapabilities{ .contiguous_frame = .{ .build_supported = true, .runtime_enabled = false } };
    try std.testing.expect(!build_only.contiguousFrameFits(64, 2048));
    // 运行启用：帧长<=chunk 可用，超出不可用（每包维度）。
    const enabled = BackendCapabilities{ .contiguous_frame = .{ .build_supported = true, .runtime_enabled = true } };
    try std.testing.expect(enabled.contiguousFrameFits(2048, 2048));
    try std.testing.expect(enabled.contiguousFrameFits(64, 2048));
    try std.testing.expect(!enabled.contiguousFrameFits(2049, 2048));
}
