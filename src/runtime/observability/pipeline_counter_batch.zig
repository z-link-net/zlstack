//! 每分片管线计数器的批量累积与刷新。
const std = @import("std");
const pipeline = @import("../../observability/pipeline_counters.zig");

/// 每分片管线计数器批次。在本地字段中累积增量，
/// 并在每次 driveEngine 迭代时刷新到全局原子计数器，
/// 从而在 5000 rps 下消除约 45k 次缓存弹跳原子 RMW/s。
pub const PipelineCounterBatch = struct {
    rx_packets: u64 = 0,
    tcp_syn: u64 = 0,
    listener_match: u64 = 0,
    accept_ready_drained: u64 = 0,
    accept_completion_pushed: u64 = 0,
    connected_drained: u64 = 0,
    connected_completion_pushed: u64 = 0,
    recv_ready_drained: u64 = 0,
    closed_drained: u64 = 0,
    completion_push_ok: u64 = 0,
    socket_create: u64 = 0,
    arp_fast_path_reply: u64 = 0,
    arp_fast_path_dropped: u64 = 0,
    /// 批量化 execution_path 计数器，避免每轮 atomic fetchAdd（P0-PERF）。
    app_shard_protocol_drives: u64 = 0,
    /// 批量化 RX 路径分类计数器，避免每包 3 次 atomic fetchAdd（P0-PERF）。
    ep_typed: u64 = 0,
    ep_typed_rejected: u64 = 0,
    ep_queue_owner: u64 = 0,
    ep_app_runtime: u64 = 0,

    pub fn incRxPackets(self: *PipelineCounterBatch, n: u64) void {
        self.rx_packets += n;
    }
    pub fn incTcpSyn(self: *PipelineCounterBatch) void {
        self.tcp_syn += 1;
    }
    pub fn incListenerMatch(self: *PipelineCounterBatch) void {
        self.listener_match += 1;
    }
    pub fn incAcceptReadyDrained(self: *PipelineCounterBatch) void {
        self.accept_ready_drained += 1;
    }
    pub fn incAcceptCompletionPushed(self: *PipelineCounterBatch) void {
        self.accept_completion_pushed += 1;
    }
    pub fn incConnectedDrained(self: *PipelineCounterBatch) void {
        self.connected_drained += 1;
    }
    pub fn incConnectedCompletionPushed(self: *PipelineCounterBatch) void {
        self.connected_completion_pushed += 1;
    }
    pub fn incRecvReadyDrained(self: *PipelineCounterBatch) void {
        self.recv_ready_drained += 1;
    }
    pub fn incClosedDrained(self: *PipelineCounterBatch) void {
        self.closed_drained += 1;
    }
    pub fn incCompletionPushOk(self: *PipelineCounterBatch, n: u64) void {
        self.completion_push_ok += n;
    }
    pub fn incSocketCreate(self: *PipelineCounterBatch) void {
        self.socket_create += 1;
    }
    pub fn incArpFastPathReply(self: *PipelineCounterBatch) void {
        self.arp_fast_path_reply += 1;
    }
    pub fn incArpFastPathDropped(self: *PipelineCounterBatch) void {
        self.arp_fast_path_dropped += 1;
    }
    pub fn incAppShardProtocolDrive(self: *PipelineCounterBatch) void {
        self.app_shard_protocol_drives += 1;
    }
    /// 批量化 RX 路径分类。调用者传入 path/owner/rejected，（P0-PERF）
    /// flush 时一次性 fetchAdd 到全局原子计数器。
    pub fn recordIngressPathBatch(self: *PipelineCounterBatch, owner_queue: bool, owner_app: bool, rejected: bool) void {
        self.ep_typed += 1;
        if (rejected) self.ep_typed_rejected += 1;
        if (owner_queue) self.ep_queue_owner += 1;
        if (owner_app) self.ep_app_runtime += 1;
    }

    pub fn flush(self: *PipelineCounterBatch) void {
        // g_pipeline 前若干计数器共享 1-2 条 cache line，4 个 IO worker 每轮
        // fetchAdd 会造成弹跳；这些诊断计数允许累积到阈值再发布（最多滞后
        // 63 轮），execution_paths 的 ep_typed 仍保持本轮即时发布（测试与
        // 执行路径诊断断言单轮后 count 可见）。
        if (self.rx_packets >= 64) {
            pipeline.incRxPackets(self.rx_packets);
            self.rx_packets = 0;
        }
        if (self.tcp_syn > 0) {
            _ = pipeline.g_pipeline.tcp_syn.fetchAdd(self.tcp_syn, .monotonic);
            self.tcp_syn = 0;
        }
        if (self.listener_match > 0) {
            _ = pipeline.g_pipeline.listener_match.fetchAdd(self.listener_match, .monotonic);
            self.listener_match = 0;
        }
        if (self.accept_ready_drained > 0) {
            _ = pipeline.g_pipeline.accept_ready_drained.fetchAdd(self.accept_ready_drained, .monotonic);
            self.accept_ready_drained = 0;
        }
        if (self.accept_completion_pushed > 0) {
            _ = pipeline.g_pipeline.accept_completion_pushed.fetchAdd(self.accept_completion_pushed, .monotonic);
            self.accept_completion_pushed = 0;
        }
        if (self.connected_drained > 0) {
            _ = pipeline.g_pipeline.connected_drained.fetchAdd(self.connected_drained, .monotonic);
            self.connected_drained = 0;
        }
        if (self.connected_completion_pushed > 0) {
            _ = pipeline.g_pipeline.connected_completion_pushed.fetchAdd(self.connected_completion_pushed, .monotonic);
            self.connected_completion_pushed = 0;
        }
        if (self.recv_ready_drained >= 64) {
            _ = pipeline.g_pipeline.recv_ready_drained.fetchAdd(self.recv_ready_drained, .monotonic);
            self.recv_ready_drained = 0;
        }
        if (self.closed_drained >= 64) {
            _ = pipeline.g_pipeline.closed_drained.fetchAdd(self.closed_drained, .monotonic);
            self.closed_drained = 0;
        }
        if (self.completion_push_ok >= 64) {
            pipeline.incCompletionPushOk(self.completion_push_ok);
            self.completion_push_ok = 0;
        }
        if (self.socket_create > 0) {
            _ = pipeline.g_pipeline.socket_create.fetchAdd(self.socket_create, .monotonic);
            self.socket_create = 0;
        }
        if (self.arp_fast_path_reply > 0) {
            _ = pipeline.g_pipeline.arp_fast_path_reply.fetchAdd(self.arp_fast_path_reply, .monotonic);
            self.arp_fast_path_reply = 0;
        }
        if (self.arp_fast_path_dropped > 0) {
            _ = pipeline.g_pipeline.arp_fast_path_dropped.fetchAdd(self.arp_fast_path_dropped, .monotonic);
            self.arp_fast_path_dropped = 0;
        }
        // 每次 drive 迭代执行一次全局原子 RMW 会让 4 个 IO worker 在
        // 同一 cache line 上争用（指令画像中 ~8% 停顿）；诊断计数允许
        // 最多滞后 63 轮，累积到阈值再发布。
        if (self.app_shard_protocol_drives >= 64) {
            @import("../../observability/execution_path_counters.zig").recordAppShardProtocolDriveBatch(self.app_shard_protocol_drives);
            self.app_shard_protocol_drives = 0;
        }
        if (self.ep_typed > 0) {
            const ep = @import("../../observability/execution_path_counters.zig");
            _ = ep.g_counters.typed.fetchAdd(self.ep_typed, .monotonic);
            self.ep_typed = 0;
        }
        if (self.ep_typed_rejected > 0) {
            _ = @import("../../observability/execution_path_counters.zig").g_counters.typed_rejected.fetchAdd(self.ep_typed_rejected, .monotonic);
            self.ep_typed_rejected = 0;
        }
        if (self.ep_queue_owner > 0) {
            _ = @import("../../observability/execution_path_counters.zig").g_counters.queue_owner.fetchAdd(self.ep_queue_owner, .monotonic);
            self.ep_queue_owner = 0;
        }
        if (self.ep_app_runtime > 0) {
            _ = @import("../../observability/execution_path_counters.zig").g_counters.app_runtime.fetchAdd(self.ep_app_runtime, .monotonic);
            self.ep_app_runtime = 0;
        }
    }
};
