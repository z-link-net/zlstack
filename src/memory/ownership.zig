//! zlstack 内存所有权管理
//! 跟踪缓冲区在不同组件（用户/工作线程/引擎/后端）之间的转移

const types = @import("../common/types.zig");

// 所有者状态，记录当前持有者
pub const OwnerState = struct {
    owner: types.Ownership = .user,

    // 转移所有权到指定持有者
    pub fn borrow(self: *OwnerState, to: types.Ownership) void {
        self.owner = to;
    }

    // 释放所有权（标记为已释放）
    pub fn release(self: *OwnerState) void {
        self.owner = .released;
    }
};
