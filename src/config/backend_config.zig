//! ZLStack 后端网络与硬件驱动配置
const std = @import("std");
const builtin = @import("builtin");

/// 支持的网络后端类型
pub const BackendKind = enum {
    /// AF_XDP（快速数据路径），用于高性能生产环境
    af_xdp,
    /// DPDK（数据平面开发套件），未来高性能后端
    dpdk,
    /// TAP 设备（Linux TUN/TAP），主要用于开发和调试
    tap,
};

/// 网络接口默认掩码；集中定义避免多处默认值漂移。
pub const DEFAULT_IFACE_NETMASK = "255.255.255.0"; // allow-hardcoded: 接口默认掩码，可经配置覆盖

/// 硬件队列配置
pub const QueueConfig = struct {
    queue_id: u32,
    umem_bytes: ?usize = null,
    rx_entries: ?u32 = null,
    tx_entries: ?u32 = null,
};

/// 后端网络接口与硬件配置
pub const BackendConfig = struct {
    /// 网络后端类型
    kind: BackendKind = if (builtin.is_test) .tap else .af_xdp,
    /// 是否启用 AF_XDP 逻辑
    enable_af_xdp: bool = true,
    /// AF_XDP: 网络接口名称 (如 ens16f0)
    af_xdp_iface: ?[]const u8 = null,
    /// AF_XDP: 基础硬件队列 ID
    af_xdp_queue: u32 = 0,
    /// AF_XDP: 使用的硬件队列数量
    af_xdp_queue_count: u32 = 1,
    /// AF_XDP: UMEM 总内存大小（字节）
    af_xdp_umem_bytes: usize = 16 * 1024 * 1024,
    /// AF_XDP: RX 环大小
    af_xdp_rx_entries: u32 = 2048,
    /// AF_XDP: TX 环大小
    af_xdp_tx_entries: u32 = 2048,
    /// AF_XDP: Fill 环大小
    af_xdp_fill_entries: u32 = 4096,
    /// AF_XDP: Completion 环大小
    af_xdp_comp_entries: u32 = 4096,
    /// AF_XDP: UMEM 头部预留空间
    af_xdp_umem_headroom: u32 = 256,
    /// AF_XDP: 唤醒超时 (微秒)
    af_xdp_wakeup_us: u32 = 0,
    /// AF_XDP: 绑定标志位 (XDP_ZEROCOPY 等)
    af_xdp_bind_flags: u16 = 0,
    /// AF_XDP: 是否使用大页内存
    af_xdp_hugepages: bool = true,
    /// AF_XDP: 是否使用 need_wakeup 机制
    af_xdp_use_need_wakeup: bool = false,
    /// AF_XDP: TX kick 批量阈值
    af_xdp_tx_kick_threshold: u32 = 32,
    /// 是否使用零拷贝
    zero_copy: bool = true,
    /// AF_XDP 仿真模式
    af_xdp_sim: bool = false,
    /// 禁用硬件校验和卸载
    af_xdp_disable_checksum: bool = true,
    /// 软件 RSS 分流
    af_xdp_software_rss: bool = true,

    // 网络接口三层基础参数
    iface_ip: []const u8 = "",
    iface_netmask: []const u8 = DEFAULT_IFACE_NETMASK,
    iface_mac: []const u8 = "",
    iface_mtu: u16 = 1500,
    iface_gateway: ?[]const u8 = null,
    /// 接口的本地 IPv6 地址（例如 "fd00::1"）。
    iface_ipv6: ?[]const u8 = null,
};
