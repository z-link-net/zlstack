//! DPDK 统计计数器模块。
//! 提供线程安全的原子计数器，用于跟踪 RX/TX 数据包数量、字节数及批量操作统计。

const std = @import("std");

// RX 数据包总数
pub var rx_pkts: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
// RX 总字节数
pub var rx_bytes: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
// TX 数据包总数
pub var tx_pkts: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
// TX 总字节数
pub var tx_bytes: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
// RX 空轮询次数
pub var rx_empty_polls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
// RX 批量调用次数
pub var rx_batch_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
// RX 批量接收的数据包总数
pub var rx_batch_pkts: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
// TX 批量调用次数
pub var tx_batch_calls: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
// TX 批量发送的数据包总数
pub var tx_batch_pkts: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);

// 计数器快照，记录某一时刻的所有计数器值
pub const CounterSnapshot = struct {
    rx_pkts: usize,
    rx_bytes: usize,
    tx_pkts: usize,
    tx_bytes: usize,
    rx_empty_polls: u64,
    rx_batch_calls: u64,
    rx_batch_pkts: u64,
    tx_batch_calls: u64,
    tx_batch_pkts: u64,
};

// 获取当前所有计数器的快照
pub fn snapshot() CounterSnapshot {
    return .{
        .rx_pkts = rx_pkts.load(.monotonic),
        .rx_bytes = rx_bytes.load(.monotonic),
        .tx_pkts = tx_pkts.load(.monotonic),
        .tx_bytes = tx_bytes.load(.monotonic),
        .rx_empty_polls = rx_empty_polls.load(.monotonic),
        .rx_batch_calls = rx_batch_calls.load(.monotonic),
        .rx_batch_pkts = rx_batch_pkts.load(.monotonic),
        .tx_batch_calls = tx_batch_calls.load(.monotonic),
        .tx_batch_pkts = tx_batch_pkts.load(.monotonic),
    };
}

// 将所有计数器重置为零
pub fn reset() void {
    rx_pkts.store(0, .monotonic);
    rx_bytes.store(0, .monotonic);
    tx_pkts.store(0, .monotonic);
    tx_bytes.store(0, .monotonic);
    rx_empty_polls.store(0, .monotonic);
    rx_batch_calls.store(0, .monotonic);
    rx_batch_pkts.store(0, .monotonic);
    tx_batch_calls.store(0, .monotonic);
    tx_batch_pkts.store(0, .monotonic);
}

test "counters: counters - initial values are zero" {
    reset();
    const snap = snapshot();
    try std.testing.expectEqual(@as(usize, 0), snap.rx_pkts);
    try std.testing.expectEqual(@as(usize, 0), snap.rx_bytes);
    try std.testing.expectEqual(@as(usize, 0), snap.tx_pkts);
    try std.testing.expectEqual(@as(usize, 0), snap.tx_bytes);
    try std.testing.expectEqual(@as(u64, 0), snap.rx_empty_polls);
    try std.testing.expectEqual(@as(u64, 0), snap.rx_batch_calls);
    try std.testing.expectEqual(@as(u64, 0), snap.rx_batch_pkts);
    try std.testing.expectEqual(@as(u64, 0), snap.tx_batch_calls);
    try std.testing.expectEqual(@as(u64, 0), snap.tx_batch_pkts);
}

test "counters: counters - fetchAdd increments atomically" {
    reset();
    _ = rx_pkts.fetchAdd(10, .monotonic);
    _ = rx_bytes.fetchAdd(256, .monotonic);
    _ = tx_pkts.fetchAdd(5, .monotonic);
    _ = tx_bytes.fetchAdd(128, .monotonic);
    _ = rx_empty_polls.fetchAdd(3, .monotonic);
    _ = rx_batch_calls.fetchAdd(2, .monotonic);
    _ = rx_batch_pkts.fetchAdd(10, .monotonic);

    const snap = snapshot();
    try std.testing.expectEqual(@as(usize, 10), snap.rx_pkts);
    try std.testing.expectEqual(@as(usize, 256), snap.rx_bytes);
    try std.testing.expectEqual(@as(usize, 5), snap.tx_pkts);
    try std.testing.expectEqual(@as(usize, 128), snap.tx_bytes);
    try std.testing.expectEqual(@as(u64, 3), snap.rx_empty_polls);
    try std.testing.expectEqual(@as(u64, 2), snap.rx_batch_calls);
    try std.testing.expectEqual(@as(u64, 10), snap.rx_batch_pkts);
}

test "counters: counters - reset clears all values" {
    _ = rx_pkts.fetchAdd(999, .monotonic);
    _ = tx_bytes.fetchAdd(4096, .monotonic);
    reset();
    const snap = snapshot();
    try std.testing.expectEqual(@as(usize, 0), snap.rx_pkts);
    try std.testing.expectEqual(@as(usize, 0), snap.tx_bytes);
}
