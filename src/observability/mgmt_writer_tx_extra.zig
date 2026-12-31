//! 管理面 TX 视图附加观测片段（lent dispatch 计数文本 + Stage2 RX 收养/克隆比例）。
// 自 mgmt_writer.zig 拆出以守源文件行数棘轮上限；输出契约不变。

const state_obs = @import("../ipc/uds/state_observability.zig");
const swallowed = @import("../common/swallowed.zig");

/// 统计 FLAG_LENT 描述符处理结果。`ok` 表示描述符
/// 被发送路径接受（包括复制回退或排队后缀
/// 重试）；不表示报文已到达 NIC 或在 CQ 上完成。
pub const LentTxDispatchCounters = struct {
    ok: u64,
    failed: u64,
};

pub fn lentTxDispatchCounters() LentTxDispatchCounters {
    return .{
        .ok = state_obs.counters.tx_flush_lent_ok.load(.monotonic),
        .failed = state_obs.counters.tx_flush_lent_failed.load(.monotonic),
    };
}

pub fn writeLentTxDispatchCountersText(writer: anytype, counters: LentTxDispatchCounters) void {
    writer.print("tx_flush_lent_ok={d}\ntx_flush_lent_failed={d}\n", .{ counters.ok, counters.failed }) catch {
        swallowed.note(.mgmt_io);
    };
}

/// Stage2 观测:typed-RX 收养/克隆比例(数据面零拷贝生效性)。
pub fn writeRxAdoptCloneText(writer: anytype) void {
    writer.print("rx_adopted_total={d}\nrx_clone_total={d}\n", .{
        state_obs.counters.rx_adopted_total.load(.monotonic),
        state_obs.counters.rx_clone_total.load(.monotonic),
    }) catch {
        swallowed.note(.mgmt_io);
    };
}
