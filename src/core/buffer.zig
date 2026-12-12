// ============================================================================
//! 缓冲区模块
//! 缓冲区管理
//
//! 功能说明：
//! - 重新导出内存管理子系统的核心类型
//! - Buffer: 网络数据包缓冲区
//! - BufferPool: 缓冲区池，管理缓冲区的分配和回收
//! - OwnerState: 缓冲区所有权状态
// ============================================================================
pub const ownership = @import("../memory/ownership.zig");
pub const pool = @import("../memory/buffer_pool.zig");

pub const Buffer = pool.Buffer;
pub const BufferPool = pool.BufferPool;
pub const OwnerState = ownership.OwnerState;
