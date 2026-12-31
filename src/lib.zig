// ============================================================================
//! zlstack - 用户态 TCP/IP 协议栈根模块
//! 作为唯一主数据面 owner，拥有 XDP/XSK 主入口、AF_XDP queue/RX/TX ring、
//! queue -> worker 分配、事件分发、runtime event loop 和应用 ABI
//
//! 架构边界:
//! - zlstack 拥有 XDP/XSK 主入口、xsk_map、AF_XDP queue/RX/TX ring
//! - zlstack 拥有 queue -> worker 分配和事件分发
//! - zlstack 拥有 runtime event loop 和应用 ABI
//! - zlink 是纯协议引擎，不持有 I/O 资源
//! - netxafz 是镜像/检查应用，通过 mmap 只读访问
//! - zlwebserver 是 HTTP 应用，仅通过 abi.zig_api 交互
// ============================================================================
const std = @import("std");

// 配置系统（TOML 文件 + 环境变量）
pub const config = @import("config.zig");
// 公共基础类型
pub const types = @import("common/types.zig");
// 公共工具模块（日志、环形缓冲区、工具函数、OS 兼容层、TOML 解析）
pub const common = struct {
    pub const log = @import("common/log.zig");
    pub const ring = @import("common/ring.zig");
    pub const util = @import("common/util.zig");
};
// 通用无锁数据结构（SPMC 分发器等）
pub const utils = struct {
    pub const spmc_distributor = @import("utils/spmc_distributor.zig");
};
// 后端抽象层（trait + AF_XDP / TAP / DPDK 实现 + 自动选择器）
pub const backend = struct {
    pub const trait = @import("backend/trait.zig");
    pub const mempool = @import("backend/mempool.zig");
    pub const af_xdp = @import("backend/af_xdp.zig");
    pub const tap = @import("backend/tap.zig");
    pub const dpdk = if (std.mem.eql(u8, @import("build_options").backend, "dpdk"))
        @import("backend/dpdk.zig")
    else
        struct {};
    pub const select = @import("backend/select.zig");
};
// 队列本地数据面契约。这些类型不拥有 AF_XDP 环；
// 它们为调用方显式化所有权与描述符生命周期。
pub const io = struct {
    pub const app_io_lane = @import("runtime/app/app_io_lane.zig");
    pub const buffer_lease = @import("io/buffer_lease.zig");
    pub const lease_state = @import("io/lease_state.zig");
    pub const rx_envelope = @import("io/rx_envelope.zig");
    pub const tx_envelope = @import("io/tx_envelope.zig");
    pub const tx_mailbox = @import("io/tx_mailbox.zig");
    pub const owner_mailbox = @import("io/owner_mailbox.zig");
    pub const shard_direct_primitives = @import("io/shard_direct_primitives.zig");
    pub const shard_direct_route = @import("io/shard_direct_route.zig");
};
pub const dispatch = struct {
    pub const descriptor_dispatch = @import("dispatch/descriptor_dispatch.zig");
    pub const flow_scheduler = @import("dispatch/flow_scheduler.zig");
};
// 核心协议引擎（缓冲区、完成队列、连接、监听器、调度器、会话管理）
pub const core = struct {
    pub const buffer = @import("core/buffer.zig");
    pub const completion = @import("core/completion.zig");
    pub const conn = @import("core/conn.zig");
    pub const listener = @import("core/listener.zig");
    pub const scheduler = @import("core/scheduler.zig");
    pub const session = @import("core/session.zig");
};
// 控制面 std.Io 迁移原型（Task 6）：控制面低频 timer/health/shutdown 用
// std.Io.Group + cancel 表达；数据面禁 Future（data_plane_no_future）。
pub const controlplane = struct {
    pub const io_group_prototype = @import("controlplane/io_group_prototype.zig");
};
// 运行时系统（初始化、工作线程、MPSC 队列、自适应监控、工作线程池、拓扑决策）
pub const runtime = struct {
    pub const output_sink = @import("runtime/datapath/output_sink.zig");
    pub const init = @import("runtime/core/init.zig");
    pub const worker = @import("runtime/worker/worker.zig");
    pub const mpsc_queue = @import("runtime/core/mpsc_queue.zig");
    pub const adaptive_monitor = @import("runtime/core/adaptive_monitor.zig");
    pub const worker_pool = @import("runtime/worker/worker_pool.zig");
    pub const topology = @import("runtime/core/topology.zig");
    pub const ingress_scheduler = @import("runtime/datapath/ingress_scheduler.zig");
    pub const app_io_lane = @import("runtime/app/app_io_lane.zig");
    pub const rx_batch = @import("runtime/datapath/rx_batch.zig");
    pub const runtime_registry = @import("runtime/core/runtime_registry.zig");
    pub const object_identity = @import("runtime/core/object_identity.zig");
    pub const runtime_context = @import("runtime/core/runtime_context.zig");
    pub const runtime_pool = @import("runtime/core/runtime_pool.zig");
    pub const dos_mapping = @import("runtime/core/dos_mapping.zig");
};
// 应用二进制接口（Zig API、C API、兼容层、性能 API）
pub const abi = struct {
    pub const zig_api = @import("abi/zig_api.zig");
    pub const app_runtime_adapter = @import("abi/app_runtime_adapter.zig");
    pub const c_api = @import("abi/c_api.zig");
    pub const perf_api = @import("abi/perf_api.zig");
};
// zlink 类型门面（应用/基准层经由此命名空间访问 zlink 类型，不直接引入 zlink 模块）。
// 本模块属 zlstack，门面源文件单一归属由此固化；下游 exe 应经 zlstack.adapter.zlink_types
// 引用，不得相对 import 门面文件（否则同一源文件落入两个模块触发编译冲突）。
pub const adapter = struct {
    pub const zlink_types = @import("adapter/zlink_types.zig");
};
// 可观测性（统计、调试导出、管理 API）
pub const observability = struct {
    pub const stats = @import("observability/stats.zig");
    pub const debug_export = @import("observability/debug_export.zig");
    pub const mgmt_api = @import("observability/mgmt_api.zig");
    pub const trace = @import("observability/trace.zig");
    pub const sampler = @import("observability/sampler.zig");
};

comptime {
    // 批次 1 外迁测试按 HEAD 基线相对顺序注册，并保持在 all.zig 之前：
    // 这些测试共享全局状态（配置单例、UDS 状态等），必须与生产模块树同段执行。
    _ = @import("tests/config_defaults_test.zig");
    _ = @import("tests/app_context_test.zig");
    _ = @import("tests/app_runtime_test.zig");
    _ = @import("tests/app_protocol_runtime_test.zig");
    _ = @import("tests/app_runtime_lanes_test.zig");
    _ = @import("tests/lease_state_test.zig");
    _ = @import("tests/detached_tx_ledger_test.zig");
    _ = @import("tests/app_runtime_worker_test.zig");
    _ = @import("tests/ingress_router_test.zig");
    _ = @import("tests/uds_server_test.zig");
    _ = @import("tests/all.zig");
    // Task 6 控制面 std.Io 迁移原型（独立控制面测试，数据面无 Future）
    _ = @import("controlplane/io_group_prototype.zig");
    _ = @import("abi/zlcore_hooks.zig");
    _ = @import("abi/zstack_exports.zig");
    // P2 统一网卡驱动抽象与单态化引擎测试
    _ = @import("runtime/core/dos_mapping.zig");
}

// 自定义 panic 处理
// Debug 模式：输出 panic 消息和返回地址到 stderr，便于调试
// Release 模式：直接 abort，零开销
pub fn panic(msg: []const u8, trace: ?*std.builtin.StackTrace, ret_addr: ?usize) noreturn {
    std.debug.print("\n=== ZLSTACK PANIC ===\n  msg: {s}\n  ret_addr: {?x}\n", .{ msg, ret_addr }); // allow-debug-print: panic handler
    if (trace) |t| {
        std.debug.dumpStackTrace(@ptrCast(t));
    }
    std.process.abort();
}

/// 全局日志选项：统一引用 common.log.default_std_options，消除双 root 模块配置漂移
pub const std_options: std.Options = common.log.default_std_options;
