//! TAP 后端模块。
//! 提供基于内存环的 TAP 设备模拟，用于注入和捕获数据包，支持数据包帧解析和统计。

const trait = @import("trait.zig");
const ring = @import("../common/ring.zig");
const std = @import("std");

// 数据包帧摘要信息，记录解析后的网络层/传输层关键字段
pub const DebugFrameSummary = struct {
    len: usize,
    ether_type: ?u16,
    ip_proto: ?u8,
    src_ip: ?u32,
    dst_ip: ?u32,
    src_port: ?u16,
    dst_port: ?u16,
    tcp_flags: ?u8,
    payload_len: ?usize,
};

// 固定大小的帧摘要环形缓冲区，用于记录最近的 RX/TX 帧信息
const SummaryRing = struct {
    items: [8]DebugFrameSummary = [_]DebugFrameSummary{.{
        .len = 0,
        .ether_type = null,
        .ip_proto = null,
        .src_ip = null,
        .dst_ip = null,
        .src_port = null,
        .dst_port = null,
        .tcp_flags = null,
        .payload_len = null,
    }} ** 8,
    next: usize = 0,
    count: usize = 0,

    // 清空环形缓冲区
    fn clear(self: *SummaryRing) void {
        self.* = .{};
    }

    // 写入一条摘要记录
    fn push(self: *SummaryRing, item: DebugFrameSummary) void {
        self.items[self.next] = item;
        self.next = (self.next + 1) % self.items.len;
        if (self.count < self.items.len) self.count += 1;
    }

    // 将最近的摘要记录拷贝到输出切片中
    fn copyRecent(self: *const SummaryRing, out: []DebugFrameSummary) usize {
        const count = @min(out.len, self.count);
        if (count == 0) return 0;
        const start = (self.next + self.items.len - count) % self.items.len;
        for (0..count) |i| {
            out[i] = self.items[(start + i) % self.items.len];
        }
        return count;
    }
};

// 后端统计状态
var s = trait.BackendStats{ .init_ok = false };
// RX 注入环形缓冲区
var rx_inject = ring.ByteRing(2 * 1024 * 1024){};
// TX 捕获环形缓冲区
var tx_capture = ring.ByteRing(512 * 1024){};

// 自旋锁封装，基于原子 Mutex
const SpinLock = struct {
    state: std.atomic.Mutex = .unlocked,

    fn lock(self: *SpinLock) void {
        while (!self.state.tryLock()) {
            std.atomic.spinLoopHint();
        }
    }

    fn unlock(self: *SpinLock) void {
        self.state.unlock();
    }
};

// RX 和 TX 的互斥锁
var rx_mutex = SpinLock{};
var tx_mutex = SpinLock{};
// 最近的 RX/TX 帧摘要记录
var recent_rx = SummaryRing{};
var recent_tx = SummaryRing{};

// 从数据包中读取 2 字节大端序值
fn be16(data: []const u8, off: usize) ?u16 {
    if (off + 2 > data.len) return null;
    return (@as(u16, data[off]) << 8) | @as(u16, data[off + 1]);
}

// 从数据包中读取 4 字节大端序值
fn be32(data: []const u8, off: usize) ?u32 {
    if (off + 4 > data.len) return null;
    return (@as(u32, data[off]) << 24) |
        (@as(u32, data[off + 1]) << 16) |
        (@as(u32, data[off + 2]) << 8) |
        @as(u32, data[off + 3]);
}

// 解析数据包帧头部，返回 DebugFrameSummary 摘要
fn parseFrameSummary(frame: []const u8) DebugFrameSummary {
    var summary = DebugFrameSummary{
        .len = frame.len,
        .ether_type = null,
        .ip_proto = null,
        .src_ip = null,
        .dst_ip = null,
        .src_port = null,
        .dst_port = null,
        .tcp_flags = null,
        .payload_len = null,
    };

    const ether_type = be16(frame, 12) orelse return summary;
    summary.ether_type = ether_type;
    if (ether_type != 0x0800 or frame.len < 34) return summary;

    const ihl_words = frame[14] & 0x0F;
    const ihl = @as(usize, ihl_words) * 4;
    if (frame.len < 14 + ihl or ihl < 20) return summary;

    const ip_proto = frame[23];
    summary.ip_proto = ip_proto;
    summary.src_ip = be32(frame, 26);
    summary.dst_ip = be32(frame, 30);

    if (ip_proto == 6) {
        const tcp_off = 14 + ihl;
        const src_port = be16(frame, tcp_off) orelse return summary;
        const dst_port = be16(frame, tcp_off + 2) orelse return summary;
        if (tcp_off + 20 > frame.len) return summary;
        const data_off = @as(usize, frame[tcp_off + 12] >> 4) * 4;
        if (data_off < 20 or tcp_off + data_off > frame.len) return summary;
        summary.src_port = src_port;
        summary.dst_port = dst_port;
        summary.tcp_flags = frame[tcp_off + 13];
        summary.payload_len = frame.len - (tcp_off + data_off);
        return summary;
    }

    if (ip_proto == 17) {
        const udp_off = 14 + ihl;
        const src_port = be16(frame, udp_off) orelse return summary;
        const dst_port = be16(frame, udp_off + 2) orelse return summary;
        if (udp_off + 8 > frame.len) return summary;
        summary.src_port = src_port;
        summary.dst_port = dst_port;
        summary.payload_len = frame.len - (udp_off + 8);
        return summary;
    }

    return summary;
}

// 初始化 TAP 后端，重置环形缓冲区和计数器
pub fn init() !void {
    rx_mutex.lock();
    defer rx_mutex.unlock();
    tx_mutex.lock();
    defer tx_mutex.unlock();
    s = .{ .init_ok = true };
    rx_inject = .{};
    tx_capture = .{};
    recent_rx.clear();
    recent_tx.clear();
}

// 销毁 TAP 后端，重置所有状态
pub fn deinit() void {
    rx_mutex.lock();
    defer rx_mutex.unlock();
    tx_mutex.lock();
    defer tx_mutex.unlock();
    s.init_ok = false;
    rx_inject = .{};
    tx_capture = .{};
    recent_rx.clear();
    recent_tx.clear();
}

// 发送数据包到 TX 捕获缓冲区
pub fn send(buf: []const u8) !usize {
    tx_mutex.lock();
    defer tx_mutex.unlock();

    if (buf.len > 65535) return error.WouldBlock;
    const len_buf: [2]u8 = .{
        @intCast((buf.len >> 8) & 0xFF),
        @intCast(buf.len & 0xFF),
    };
    const used = tx_capture.available();
    const free_space = 512 * 1024 - used;
    if (free_space < 2 + buf.len) return error.WouldBlock;

    _ = tx_capture.write(&len_buf);
    const n = tx_capture.write(buf);
    s.tx_pkts += 1;
    s.tx_bytes += n;
    recent_tx.push(parseFrameSummary(buf));
    if (n < buf.len) return error.WouldBlock;
    return n;
}

// 从 RX 注入缓冲区接收单个数据包
pub fn recv(out: []u8) !usize {
    var batch = [_][]u8{out};
    var lens = [_]usize{0};
    const n = try recvBatch(batch[0..], lens[0..]);
    return if (n > 0) lens[0] else 0;
}

// 从 RX 注入缓冲区批量接收数据包
pub fn recvBatch(out: [][]u8, out_lens: []usize) !usize {
    if (out_lens.len < out.len) return error.InvalidArgument;

    rx_mutex.lock();
    defer rx_mutex.unlock();

    var count: usize = 0;
    for (out, 0..) |buf, i| {
        const avail = rx_inject.available();
        if (avail < 2) break;

        var len_buf: [2]u8 = undefined;
        _ = rx_inject.peek(len_buf[0..]);
        const frame_len = (@as(u16, len_buf[0]) << 8) | len_buf[1];

        if (avail < 2 + frame_len) break;

        if (buf.len < frame_len) break;

        var skip_len: [2]u8 = undefined;
        _ = rx_inject.read(skip_len[0..]);
        const n = rx_inject.read(buf[0..frame_len]);
        out_lens[i] = n;
        if (n > 0) {
            s.rx_pkts += 1;
            s.rx_bytes += n;
        }
        count += 1;
    }
    return count;
}

// 从 RX 注入缓冲区接收单个数据包（内部使用，带长度校验和清理）
fn recvOne(out: []u8) !usize {
    rx_mutex.lock();
    defer rx_mutex.unlock();

    const avail = rx_inject.available();
    if (avail < 2) return 0;
    var len_buf: [2]u8 = undefined;
    const n_header = rx_inject.peek(&len_buf);
    if (n_header < 2) return 0;
    const frame_len: usize = (@as(usize, len_buf[0]) << 8) | @as(usize, len_buf[1]);
    if (frame_len == 0) {
        _ = rx_inject.read(&len_buf);
        return 0;
    }
    if (frame_len > out.len or frame_len > 2048) {
        std.log.warn("tap.recv: invalid frame_len={} out.len={} avail={}, clearing rx ring", .{ frame_len, out.len, avail });
        rx_inject = .{};
        return 0;
    }
    const available = rx_inject.available();
    if (available < 2 + frame_len) return 0;
    _ = rx_inject.read(&len_buf);
    const n = rx_inject.read(out[0..frame_len]);
    if (n > 0) s.rx_pkts += 1;
    return n;
}

// 批量发送数据包到 TX 捕获缓冲区
pub fn sendBatch(bufs: [][]const u8) !usize {
    var count: usize = 0;
    for (bufs) |buf| {
        const n = try send(buf);
        if (n == 0) break;
        count += 1;
    }
    return count;
}

// 轮询 RX 注入缓冲区是否有数据
pub fn poll(timeout_ms: i32) !usize {
    _ = timeout_ms;
    rx_mutex.lock();
    defer rx_mutex.unlock();
    const avail = rx_inject.available();
    if (avail < 2) return 0;

    var len_buf: [2]u8 = undefined;
    if (rx_inject.peek(&len_buf) < 2) return 0;
    const frame_len = (@as(usize, len_buf[0]) << 8) | @as(usize, len_buf[1]);
    return if (avail >= 2 + frame_len) 1 else 0;
}

// 获取后端统计信息
pub fn stats() trait.BackendStats {
    rx_mutex.lock();
    defer rx_mutex.unlock();
    tx_mutex.lock();
    defer tx_mutex.unlock();
    return s;
}

// 向 RX 注入缓冲区写入一个数据包帧（用于外部注入）
pub fn injectRx(frame: []const u8) !void {
    if (frame.len > 65535) return error.WouldBlock;

    rx_mutex.lock();
    defer rx_mutex.unlock();

    const used = rx_inject.available();
    const free_space = 2 * 1024 * 1024 - used;
    if (free_space < 2 + frame.len) return error.WouldBlock;

    const len_buf: [2]u8 = .{
        @intCast((frame.len >> 8) & 0xFF),
        @intCast(frame.len & 0xFF),
    };
    _ = rx_inject.write(&len_buf);
    _ = rx_inject.write(frame);
    recent_rx.push(parseFrameSummary(frame));
}

// 批量向 RX 注入缓冲区写入数据包（测试用）
pub fn injectBatchTestRx(bufs: [][]const u8) !void {
    for (bufs) |buf| {
        _ = try injectRx(buf);
    }
}

// 从 TX 捕获缓冲区读取一个数据包帧
pub fn readTx(out: []u8) usize {
    tx_mutex.lock();
    defer tx_mutex.unlock();

    const avail = tx_capture.available();
    if (avail < 2) return 0;
    var len_buf: [2]u8 = undefined;
    const n_header = tx_capture.peek(&len_buf);
    if (n_header < 2) return 0;
    const frame_len: usize = (@as(usize, len_buf[0]) << 8) | @as(usize, len_buf[1]);
    if (frame_len == 0) {
        _ = tx_capture.read(&len_buf);
        return 0;
    }
    if (frame_len > out.len or frame_len > 2048) {
        std.log.warn("tap.readTx: invalid frame_len={} out.len={} avail={}, clearing tx ring", .{ frame_len, out.len, avail });
        tx_capture = .{};
        return 0;
    }
    if (avail < 2 + frame_len) return 0;
    _ = tx_capture.read(&len_buf);
    return tx_capture.read(out[0..frame_len]);
}

// 查询 RX 注入缓冲区中待处理的数据量
pub fn pendingInjectedRx() usize {
    rx_mutex.lock();
    defer rx_mutex.unlock();
    return rx_inject.available();
}

// 查询 TX 捕获缓冲区中待读取的数据量
pub fn pendingCapturedTx() usize {
    tx_mutex.lock();
    defer tx_mutex.unlock();
    return tx_capture.available();
}

// 拷贝最近的 RX 帧摘要记录
pub fn copyRecentRx(out: []DebugFrameSummary) usize {
    return recent_rx.copyRecent(out);
}

// 拷贝最近的 TX 帧摘要记录
pub fn copyRecentTx(out: []DebugFrameSummary) usize {
    return recent_tx.copyRecent(out);
}

/// TAP 只读能力描述（B3）。
/// 连续帧构建支持且运行启用（write 单段连续内存）；无硬件 checksum 卸载、无外部内存零拷贝；
/// 完成语义为同步（write 返回即完成）。
pub fn capabilities() trait.BackendCapabilities {
    return .{
        .contiguous_frame = .{ .build_supported = true, .runtime_enabled = true },
        .checksum_offload = .{ .build_supported = false, .runtime_enabled = false },
        .external_memory = .{ .build_supported = false, .runtime_enabled = false },
        .completion = .synchronous,
    };
}

// 导出 BackendOps 接口表
pub const ops = trait.BackendOps{
    .init = init,
    .deinit = deinit,
    .send = send,
    .recv = recv,
    .sendBatch = sendBatch,
    .recvBatch = recvBatch,
    .poll = poll,
    .stats = stats,
    .capabilities = capabilities,
};
