//! typed RX 移交的队列属主串行化终端动作。
//!
//! 生产者仅将这些值命令放入源 AppIoLane 的 OwnerMailbox。
//! Queue Owner 校验活动挂起账本，并在其自身执行上下文中执行租约/描述符终结动作。
const descriptor = @import("../../dispatch/descriptor_dispatch.zig");
const rx_envelope = @import("../../io/rx_envelope.zig");

/// 紧凑交接票据：仅携带 `pendingRxSlot` 用于定位源待处理账本槽所需的
/// 完整身份元组（含 completion_incarnation，槽复用时必然不同 → 天然 ABA
/// 防护）。属主排空时以本票据解析 `pending.envelope` 得到权威快照，
/// 因此命令无需再内嵌 424B 的 RxEnvelope，环元素从 480B 缩到约 104B。
pub const RxHandoffTicket = struct {
    source_queue_id: u32,
    buffer_id: u32,
    generation: u32,
    lease_id: u64,
    completion_incarnation: u64,
    target_runtime_id: u16,
    target_generation: u32,

    /// 从 envelope 提取身份六元组。必须与 `pendingRxSlot` 的匹配字段严格一致，
    /// 以保证 “按票据解析 == 按内嵌 envelope 解析” 的语义等价。
    /// 按 `*const` 接收：调用方均持有本地 envelope，避免 424B 按值拷贝。
    pub fn fromEnvelope(env: *const rx_envelope.RxEnvelope) RxHandoffTicket {
        return .{
            .source_queue_id = env.source_queue_id,
            .buffer_id = env.descriptor.buffer_id,
            .generation = env.descriptor.generation,
            .lease_id = env.descriptor.lease_id,
            .completion_incarnation = env.lease.completion_incarnation,
            .target_runtime_id = env.target_runtime_id,
            .target_generation = env.target_generation,
        };
    }
};

pub const RxOwnerCommand = union(enum) {
    abort_and_requeue: struct {
        /// 源/目标/租约身份票据；源 AppIoLane 的待处理账本仍是权威。
        ticket: RxHandoffTicket,
        /// 完整描述符身份，包括生产者提供时的 generation 与租约 ID。
        /// 属主仅刷新由 abort 推进的租约 ID 后再重排队。
        descriptor: descriptor.PacketDescriptor,
    },
    commit: struct {
        /// 仅当此身份在源账本中待处理时，Commit 才有效。
        ticket: RxHandoffTicket,
        /// 零拷贝 typed-RX 收养：物理缓冲已交给 App Engine，因此源
        /// commit 只能关闭其待处理账本，且不得回收 PacketBuf。缓冲经由
        /// 自身物理回收回调在 App Engine 释放后返回。
        adopted: bool = false,
    },

    /// 生产者便捷构造：由 envelope 生成 commit 命令（携带 adopted）。
    pub fn commitEnvelope(env: *const rx_envelope.RxEnvelope, adopted: bool) RxOwnerCommand {
        return .{ .commit = .{ .ticket = RxHandoffTicket.fromEnvelope(env), .adopted = adopted } };
    }

    /// 生产者便捷构造：由 envelope + descriptor 生成 abort/requeue 命令。
    pub fn abortEnvelope(env: *const rx_envelope.RxEnvelope, desc: descriptor.PacketDescriptor) RxOwnerCommand {
        return .{ .abort_and_requeue = .{ .ticket = RxHandoffTicket.fromEnvelope(env), .descriptor = desc } };
    }

    pub fn ticket(self: RxOwnerCommand) RxHandoffTicket {
        return switch (self) {
            .abort_and_requeue => |command| command.ticket,
            .commit => |command| command.ticket,
        };
    }
};

pub const Result = enum {
    committed,
    requeued,
    reclaimed,
    stale_rejected,
};

comptime {
    // 环元素必须保持紧凑（票据化）。旧实现内嵌完整 424B RxEnvelope，
    // union 达 480B，每包 commit/abort 交接都拷贝整行数组。上界断言防止
    // 未来把完整 envelope 重新塞回命令而悄悄放大每包 memcpy 与栈数组。
    if (@sizeOf(RxOwnerCommand) >= 128) {
        @compileError("RxOwnerCommand must stay compact (ticket-based); got too large");
    }
}
