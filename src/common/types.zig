//! zlstack 基础类型定义
//! 包含工作线程、核心、流的 ID 类型，以及 FD、Socket、生命周期和所有权枚举

// 工作线程 ID
pub const WorkerId = u16;
// 物理核心 ID
pub const CoreId = u16;
// 流 ID（64 位，用于唯一标识数据流）
pub const FlowId = u64;
// Shard 偏移量（高 48 位用于 shard 路由，低 16 位用于索引）
pub const SHARD_SHIFT = 48;
// 索引掩码
pub const INDEX_MASK = (1 << SHARD_SHIFT) - 1;

// FD 类型枚举
pub const FdKind = enum(u8) {
    // TCP socket
    tcp,
    // 监听 socket
    listener,
    // epoll FD
    epoll,
    // 真实操作系统 FD
    real_fd,
};

// Socket 状态枚举
pub const SocketState = enum(u8) {
    // 初始状态
    init,
    // 已绑定
    bound,
    // 正在监听
    listening,
    // 正在连接
    connecting,
    // 已连接
    connected,
    // 正在关闭
    closing,
    // 已关闭
    closed,
    // 回退到内核
    fallback,
};

// FD 生命周期阶段枚举
pub const FdLifecycle = enum(u8) {
    // 不受管理
    unmanaged,
    // 受管理但未激活
    managed,
    // 活跃中
    active,
    // 正在关闭
    closing,
    // 已关闭
    closed,
    // 已回退
    fallback,
};

// 所有权归属枚举
pub const Ownership = enum(u8) {
    // 归属用户层
    user,
    // 归属工作线程
    worker,
    // 归属引擎
    engine,
    // 归属后端
    backend,
    // 已释放
    released,
};
