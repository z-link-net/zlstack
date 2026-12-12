//! typed RX 移交的队列属主串行化终端动作。
//!
//! 生产者仅将这些值命令放入源 AppIoLane 的 OwnerMailbox。
//! Queue Owner 校验活动挂起账本，并在其自身执行上下文中执行租约/描述符终结动作。
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");

pub const RxOwnerCommand = union(enum) {
    abort_and_requeue: struct {
        /// 完整的源/目标/租约身份快照。源
        /// AppIoLane 的待处理账本仍是权威。
        envelope: rx_envelope.RxEnvelope,
        /// 完整描述符身份，包括生产者提供时的
        /// generation 与租约 ID。属主仅刷新由
        /// abort 推进的租约 ID 后再重排队。
        descriptor: descriptor.PacketDescriptor,
    },
    commit: struct {
        /// 仅当此精确 envelope 在源账本中待处理时，
        /// Commit 才有效。其 typed 目标身份保留 App 世代。
        envelope: rx_envelope.RxEnvelope,
        /// 零拷贝 typed-RX 收养：物理缓冲已交给
        /// App Engine，因此源 commit 只能关闭其待处理账本，
        /// 且不得回收 PacketBuf。缓冲经由自身
        /// 物理回收回调在 App Engine 释放后返回。
        adopted: bool = false,
    },

    pub fn envelope(self: RxOwnerCommand) rx_envelope.RxEnvelope {
        return switch (self) {
            .abort_and_requeue => |command| command.envelope,
            .commit => |command| command.envelope,
        };
    }
};

pub const Result = enum {
    committed,
    requeued,
    reclaimed,
    stale_rejected,
};
