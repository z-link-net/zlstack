//! 入站 worker 选择策略。
const std = @import("std");

/// 入站 worker 选择策略。新增策略必须保持 flow
/// 归属，不得重新分配已建立连接的包。
pub const SchedulerMode = enum {
    flow_hash,
};

/// 在 RX 队列属主收到包后选择处理 worker。
/// 这绝不改变 RX/TX 队列归属。
pub const IngressScheduler = struct {
    mode: SchedulerMode = .flow_hash,

    pub fn choose(self: IngressScheduler, flow_hash: u32, queue_id: u32, candidates: []const u16) u16 {
        std.debug.assert(candidates.len > 0);
        _ = queue_id;

        return switch (self.mode) {
            .flow_hash => candidates[flow_hash % candidates.len],
        };
    }
};

test "ingress_scheduler: flow_hash selection preserves the existing candidate mapping" {
    const scheduler = IngressScheduler{};
    const candidates = [_]u16{ 4, 7, 9 };

    try std.testing.expectEqual(@as(u16, 4), scheduler.choose(0, 0, &candidates));
    try std.testing.expectEqual(@as(u16, 7), scheduler.choose(1, 0, &candidates));
    try std.testing.expectEqual(@as(u16, 9), scheduler.choose(2, 0, &candidates));
    try std.testing.expectEqual(@as(u16, 4), scheduler.choose(3, 0, &candidates));
}

test "ingress_scheduler: flow_hash selection is stable for a flow and independent per queue" {
    const scheduler = IngressScheduler{};
    const queue_zero_candidates = [_]u16{ 4, 5 };
    const queue_one_candidates = [_]u16{ 6, 7 };
    const flow_hash: u32 = 0x8f31;

    const first = scheduler.choose(flow_hash, 0, &queue_zero_candidates);
    try std.testing.expectEqual(first, scheduler.choose(flow_hash, 0, &queue_zero_candidates));
    try std.testing.expectEqual(
        queue_one_candidates[flow_hash % queue_one_candidates.len],
        scheduler.choose(flow_hash, 1, &queue_one_candidates),
    );
}
