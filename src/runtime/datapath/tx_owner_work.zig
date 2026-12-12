//! QueueOwner 工作项与 PacketBuf sidecar 管理。
const std = @import("std");
const zlink = @import("zlink");
const tx_owner_command = @import("tx_owner_command.zig");
const detached_tx_ledger = @import("../../io/detached_tx_ledger.zig");
const descriptor_dispatch = @import("../../dispatch/descriptor_dispatch.zig");

/// PacketBuf 仅是物理回调 sidecar。命令本身
/// 仅值，经由属主邮箱复制仍安全。
pub const TxOwnerWorkKind = enum { terminal, source_detach, source_complete };

pub const TxOwnerWork = struct {
    kind: TxOwnerWorkKind = .terminal,
    action: tx_owner_command.Action = .finalize_ack,
    ledger: ?*detached_tx_ledger.DetachedTxLedger = null,
    key: detached_tx_ledger.DetachedTxKey = .{ .slot = 0, .incarnation = 0, .transfer_id = 0 },
    instance_nonce: u64 = 0,
    receipt_kind: detached_tx_ledger.TerminalKind = .none,
    receipt_token: u64 = 0,
    receipt_lease_id: u64 = 0,
    /// 此 PacketBuf sidecar 排队或执行期间持有的
    /// 注册表回调 pin。token 为注册表本地，绝非权威
    /// 指针。
    callback_pin_token: u64 = 0,
    destination: detached_tx_ledger.BindingCapability = .{
        .runtime = .{ .slot = 0, .generation = 0 },
        .queue = .{ .domain = .physical_queue, .slot = 0, .generation = 0 },
        .binding_epoch = 0,
        .token = 0,
    },
    physical_queue: detached_tx_ledger.ObjectIdentity = .{ .domain = .physical_queue, .slot = 0, .generation = 0 },
    item: descriptor_dispatch.PacketDescriptor = .{
        .queue_id = 0,
        .buffer_id = 0,
        .offset = 0,
        .length = 0,
        .flow_hash = 0,
        .timestamp_ns = 0,
    },
    packet: ?*zlink.buffer.PacketBuf = null,
};
