//! ZLStack 跨进程通信（UDS + SHM）配置
const std = @import("std");
const zabi = @import("zlstack_abi");

pub const DEFAULT_MGMT_PATH = zabi.contract.paths.mgmt;
pub const DEFAULT_PROC_PATH = zabi.contract.paths.proc;

/// 跨进程 IPC 配置
pub const IpcConfig = struct {
    /// 管理 UDS 套接字路径
    mgmt_path: []const u8 = DEFAULT_MGMT_PATH,
    /// 虚拟 proc 目录路径
    proc_path: []const u8 = DEFAULT_PROC_PATH,
    /// 单连接最大事件队列深度
    max_events: u32 = 65536,
    /// 单连接最大待发 TX 条目
    max_pending_tx: u32 = 65536,
    /// 单连接默认 RX 环容量
    default_ring_capacity: u32 = 64,
    /// 单连接最大 RX 缓冲帧数
    max_rx_frames_per_conn: u32 = 64,
    /// 最大并发 TCP 连接数
    max_tcp_conn: u32 = 65536,
    /// 最大 Pending Accept 队列长度
    max_pending_accepts: u32 = 65536,
    /// 最大并发 UDP 会话数
    max_udp_sessions: u32 = 65536,
    /// 阶段回退/溢出队列容量（针对 50k+ 瞬发）
    deferred_backlog_capacity: usize = 65536,
    /// EventFD 节流防抖时间 (微秒，0 表示禁用防抖)
    eventfd_debounce_us: u32 = 50,
};
