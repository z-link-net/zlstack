//! 分阶段时延与吞吐统计快照。
const std = @import("std");
const atomic = std.atomic;

pub const StageStatsSnapshot = struct {
    poll_calls: u64,
    poll_ns: u64,
    poll_max_ns: u64,
    ingest_calls: u64,
    ingest_ns: u64,
    backend_rx_calls: u64,
    backend_rx_ns: u64,
    backend_rx_max_ns: u64,
    zlink_ingest_calls: u64,
    zlink_ingest_ns: u64,
    drain_calls: u64,
    drain_ns: u64,
    advance_calls: u64,
    advance_ns: u64,
    flush_calls: u64,
    flush_ns: u64,
    app_recv_calls: u64,
    app_recv_ns: u64,
    app_parse_calls: u64,
    app_parse_ns: u64,
    app_handler_calls: u64,
    app_handler_ns: u64,
    app_pipeline_steps: u64,
    forward_shm_control_events: u64,
    forward_shm_data_events: u64,
    pending_replay_hits: u64,
    pending_replay_requeues: u64,
    pending_replay_clears: u64,
    pending_replay_duplicates: u64,
    control_async_send_calls: u64,
    control_async_send_failures: u64,
    app_send_attempts: u64,
    app_send_wouldblock: u64,
    completion_send_ready_calls: u64,
    app_send_calls: u64,
    app_send_ns: u64,
    zig_api_send_calls: u64,
    zig_api_recv_calls: u64,
    tx_flush_iterations: u64,
    tx_flush_empty_breaks: u64,
    tx_flush_poll_calls: u64,
    tx_flush_poll_ns: u64,
    tx_flush_engine_ns: u64,
    tx_backend_send_calls: u64,
    tx_backend_send_ns: u64,
    tx_backend_send_pkts: u64,
    tx_backend_send_partial: u64,
    rx_poll_yields: u64,
    ingest_budget_yields: u64,
    advance_budget_yields: u64,
    event_budget_yields: u64,
    tx_budget_yields: u64,
    reclaim_budget_yields: u64,
    advance_time_budget_exceeded: u64,
    /// 分阶段分解：让出前连续服务的轮数
    stage_consecutive_rounds: u64,
    /// 上一阶段让出时的积压数量
    stage_backlog_on_yield: u64,
    /// RX 轮询/路由/摄取阶段的包含式墙钟时间
    stage_rx_inclusive_ns: u64,
    /// 协议推进阶段的独占式墙钟时间
    stage_protocol_inclusive_ns: u64,
    /// 引擎事件排空阶段的包含式墙钟时间
    stage_event_inclusive_ns: u64,
    /// TX 提交/刷新阶段的包含式墙钟时间
    stage_tx_inclusive_ns: u64,
    /// 协议进度停滞计数：引擎推进连续
    /// 轮次无进展（负载下非零表示某阶段独占
    /// IO 工作线程并阻碍协议推进）。
    protocol_progress_stall: u64,
    /// 事件排空饥饿计数：因 RX/协议阶段在多个
    /// 连续轮次中耗尽全部预算，引擎事件排空
    /// 被跳过。
    event_starvation: u64,
    /// TX 提交饥饿计数：因 RX/协议/事件阶段在多个
    /// 连续轮次中耗尽全部预算，TX 刷新
    /// 被跳过。
    tx_starvation: u64,
};

pub const StageStats = struct {
    poll_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    poll_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    poll_max_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    ingest_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    ingest_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    backend_rx_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    backend_rx_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    backend_rx_max_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    zlink_ingest_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    zlink_ingest_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    drain_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    drain_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    advance_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    advance_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    flush_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    flush_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_recv_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_recv_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_parse_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_parse_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_handler_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_handler_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_pipeline_steps: atomic.Value(u64) = atomic.Value(u64).init(0),
    forward_shm_control_events: atomic.Value(u64) = atomic.Value(u64).init(0),
    forward_shm_data_events: atomic.Value(u64) = atomic.Value(u64).init(0),
    pending_replay_hits: atomic.Value(u64) = atomic.Value(u64).init(0),
    pending_replay_requeues: atomic.Value(u64) = atomic.Value(u64).init(0),
    pending_replay_clears: atomic.Value(u64) = atomic.Value(u64).init(0),
    pending_replay_duplicates: atomic.Value(u64) = atomic.Value(u64).init(0),
    control_async_send_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    control_async_send_failures: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_send_attempts: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_send_wouldblock: atomic.Value(u64) = atomic.Value(u64).init(0),
    completion_send_ready_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_send_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    app_send_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    zig_api_send_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    zig_api_recv_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_flush_iterations: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_flush_empty_breaks: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_flush_poll_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_flush_poll_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_flush_engine_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_backend_send_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_backend_send_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_backend_send_pkts: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_backend_send_partial: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_poll_yields: atomic.Value(u64) = atomic.Value(u64).init(0),
    ingest_budget_yields: atomic.Value(u64) = atomic.Value(u64).init(0),
    advance_budget_yields: atomic.Value(u64) = atomic.Value(u64).init(0),
    event_budget_yields: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_budget_yields: atomic.Value(u64) = atomic.Value(u64).init(0),
    reclaim_budget_yields: atomic.Value(u64) = atomic.Value(u64).init(0),
    advance_time_budget_exceeded: atomic.Value(u64) = atomic.Value(u64).init(0),
    stage_consecutive_rounds: atomic.Value(u64) = atomic.Value(u64).init(0),
    stage_backlog_on_yield: atomic.Value(u64) = atomic.Value(u64).init(0),
    stage_rx_inclusive_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    stage_protocol_inclusive_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    stage_event_inclusive_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    stage_tx_inclusive_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    protocol_progress_stall: atomic.Value(u64) = atomic.Value(u64).init(0),
    event_starvation: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_starvation: atomic.Value(u64) = atomic.Value(u64).init(0),

    pub fn snapshot(self: *StageStats) StageStatsSnapshot {
        return .{
            .poll_calls = self.poll_calls.load(.seq_cst),
            .poll_ns = self.poll_ns.load(.seq_cst),
            .poll_max_ns = self.poll_max_ns.load(.seq_cst),
            .ingest_calls = self.ingest_calls.load(.seq_cst),
            .ingest_ns = self.ingest_ns.load(.seq_cst),
            .backend_rx_calls = self.backend_rx_calls.load(.seq_cst),
            .backend_rx_ns = self.backend_rx_ns.load(.seq_cst),
            .backend_rx_max_ns = self.backend_rx_max_ns.load(.seq_cst),
            .zlink_ingest_calls = self.zlink_ingest_calls.load(.seq_cst),
            .zlink_ingest_ns = self.zlink_ingest_ns.load(.seq_cst),
            .drain_calls = self.drain_calls.load(.seq_cst),
            .drain_ns = self.drain_ns.load(.seq_cst),
            .advance_calls = self.advance_calls.load(.seq_cst),
            .advance_ns = self.advance_ns.load(.seq_cst),
            .flush_calls = self.flush_calls.load(.seq_cst),
            .flush_ns = self.flush_ns.load(.seq_cst),
            .app_recv_calls = self.app_recv_calls.load(.seq_cst),
            .app_recv_ns = self.app_recv_ns.load(.seq_cst),
            .app_parse_calls = self.app_parse_calls.load(.seq_cst),
            .app_parse_ns = self.app_parse_ns.load(.seq_cst),
            .app_handler_calls = self.app_handler_calls.load(.seq_cst),
            .app_handler_ns = self.app_handler_ns.load(.seq_cst),
            .app_pipeline_steps = self.app_pipeline_steps.load(.seq_cst),
            .forward_shm_control_events = self.forward_shm_control_events.load(.seq_cst),
            .forward_shm_data_events = self.forward_shm_data_events.load(.seq_cst),
            .pending_replay_hits = self.pending_replay_hits.load(.seq_cst),
            .pending_replay_requeues = self.pending_replay_requeues.load(.seq_cst),
            .pending_replay_clears = self.pending_replay_clears.load(.seq_cst),
            .pending_replay_duplicates = self.pending_replay_duplicates.load(.seq_cst),
            .control_async_send_calls = self.control_async_send_calls.load(.seq_cst),
            .control_async_send_failures = self.control_async_send_failures.load(.seq_cst),
            .app_send_attempts = self.app_send_attempts.load(.seq_cst),
            .app_send_wouldblock = self.app_send_wouldblock.load(.seq_cst),
            .completion_send_ready_calls = self.completion_send_ready_calls.load(.seq_cst),
            .app_send_calls = self.app_send_calls.load(.seq_cst),
            .app_send_ns = self.app_send_ns.load(.seq_cst),
            .zig_api_send_calls = self.zig_api_send_calls.load(.seq_cst),
            .zig_api_recv_calls = self.zig_api_recv_calls.load(.seq_cst),
            .tx_flush_iterations = self.tx_flush_iterations.load(.seq_cst),
            .tx_flush_empty_breaks = self.tx_flush_empty_breaks.load(.seq_cst),
            .tx_flush_poll_calls = self.tx_flush_poll_calls.load(.seq_cst),
            .tx_flush_poll_ns = self.tx_flush_poll_ns.load(.seq_cst),
            .tx_flush_engine_ns = self.tx_flush_engine_ns.load(.seq_cst),
            .tx_backend_send_calls = self.tx_backend_send_calls.load(.seq_cst),
            .tx_backend_send_ns = self.tx_backend_send_ns.load(.seq_cst),
            .tx_backend_send_pkts = self.tx_backend_send_pkts.load(.seq_cst),
            .tx_backend_send_partial = self.tx_backend_send_partial.load(.seq_cst),
            .rx_poll_yields = self.rx_poll_yields.load(.seq_cst),
            .ingest_budget_yields = self.ingest_budget_yields.load(.seq_cst),
            .advance_budget_yields = self.advance_budget_yields.load(.seq_cst),
            .event_budget_yields = self.event_budget_yields.load(.seq_cst),
            .tx_budget_yields = self.tx_budget_yields.load(.seq_cst),
            .reclaim_budget_yields = self.reclaim_budget_yields.load(.seq_cst),
            .advance_time_budget_exceeded = self.advance_time_budget_exceeded.load(.seq_cst),
            .stage_consecutive_rounds = self.stage_consecutive_rounds.load(.seq_cst),
            .stage_backlog_on_yield = self.stage_backlog_on_yield.load(.seq_cst),
            .stage_rx_inclusive_ns = self.stage_rx_inclusive_ns.load(.seq_cst),
            .stage_protocol_inclusive_ns = self.stage_protocol_inclusive_ns.load(.seq_cst),
            .stage_event_inclusive_ns = self.stage_event_inclusive_ns.load(.seq_cst),
            .stage_tx_inclusive_ns = self.stage_tx_inclusive_ns.load(.seq_cst),
            .protocol_progress_stall = self.protocol_progress_stall.load(.seq_cst),
            .event_starvation = self.event_starvation.load(.seq_cst),
            .tx_starvation = self.tx_starvation.load(.seq_cst),
        };
    }

    pub fn reset(self: *StageStats) void {
        self.poll_calls.store(0, .seq_cst);
        self.poll_ns.store(0, .seq_cst);
        self.poll_max_ns.store(0, .seq_cst);
        self.ingest_calls.store(0, .seq_cst);
        self.ingest_ns.store(0, .seq_cst);
        self.backend_rx_calls.store(0, .seq_cst);
        self.backend_rx_ns.store(0, .seq_cst);
        self.backend_rx_max_ns.store(0, .seq_cst);
        self.zlink_ingest_calls.store(0, .seq_cst);
        self.zlink_ingest_ns.store(0, .seq_cst);
        self.drain_calls.store(0, .seq_cst);
        self.drain_ns.store(0, .seq_cst);
        self.advance_calls.store(0, .seq_cst);
        self.advance_ns.store(0, .seq_cst);
        self.flush_calls.store(0, .seq_cst);
        self.flush_ns.store(0, .seq_cst);
        self.app_recv_calls.store(0, .seq_cst);
        self.app_recv_ns.store(0, .seq_cst);
        self.app_parse_calls.store(0, .seq_cst);
        self.app_parse_ns.store(0, .seq_cst);
        self.app_handler_calls.store(0, .seq_cst);
        self.app_handler_ns.store(0, .seq_cst);
        self.app_pipeline_steps.store(0, .seq_cst);
        self.forward_shm_control_events.store(0, .seq_cst);
        self.forward_shm_data_events.store(0, .seq_cst);
        self.pending_replay_hits.store(0, .seq_cst);
        self.pending_replay_requeues.store(0, .seq_cst);
        self.pending_replay_clears.store(0, .seq_cst);
        self.pending_replay_duplicates.store(0, .seq_cst);
        self.control_async_send_calls.store(0, .seq_cst);
        self.control_async_send_failures.store(0, .seq_cst);
        self.app_send_attempts.store(0, .seq_cst);
        self.app_send_wouldblock.store(0, .seq_cst);
        self.completion_send_ready_calls.store(0, .seq_cst);
        self.app_send_calls.store(0, .seq_cst);
        self.app_send_ns.store(0, .seq_cst);
        self.zig_api_send_calls.store(0, .seq_cst);
        self.zig_api_recv_calls.store(0, .seq_cst);
        self.tx_flush_iterations.store(0, .seq_cst);
        self.tx_flush_empty_breaks.store(0, .seq_cst);
        self.tx_flush_poll_calls.store(0, .seq_cst);
        self.tx_flush_poll_ns.store(0, .seq_cst);
        self.tx_flush_engine_ns.store(0, .seq_cst);
        self.tx_backend_send_calls.store(0, .seq_cst);
        self.tx_backend_send_ns.store(0, .seq_cst);
        self.tx_backend_send_pkts.store(0, .seq_cst);
        self.tx_backend_send_partial.store(0, .seq_cst);
        self.rx_poll_yields.store(0, .seq_cst);
        self.ingest_budget_yields.store(0, .seq_cst);
        self.advance_budget_yields.store(0, .seq_cst);
        self.event_budget_yields.store(0, .seq_cst);
        self.tx_budget_yields.store(0, .seq_cst);
        self.reclaim_budget_yields.store(0, .seq_cst);
        self.advance_time_budget_exceeded.store(0, .seq_cst);
        self.stage_consecutive_rounds.store(0, .seq_cst);
        self.stage_backlog_on_yield.store(0, .seq_cst);
        self.stage_rx_inclusive_ns.store(0, .seq_cst);
        self.stage_protocol_inclusive_ns.store(0, .seq_cst);
        self.stage_event_inclusive_ns.store(0, .seq_cst);
        self.stage_tx_inclusive_ns.store(0, .seq_cst);
        self.protocol_progress_stall.store(0, .seq_cst);
        self.event_starvation.store(0, .seq_cst);
        self.tx_starvation.store(0, .seq_cst);
    }
};

pub const StageStatsPlain = struct {
    // §12.63 热行：以下三个计数每轮 drive 循环都会 +1，置于结构头部；
    // 配合 AppRuntimeWorker 中 `shard_stage_stats align(64)` 使三者同处
    // 第一条 cache line（原布局 backend_rx_calls 在线 0、zlink_ingest_calls
    // 越到线 1，每轮两条冷行 RMW）。
    poll_calls: u64 = 0,
    backend_rx_calls: u64 = 0,
    zlink_ingest_calls: u64 = 0,
    poll_ns: u64 = 0,
    poll_max_ns: u64 = 0,
    ingest_calls: u64 = 0,
    ingest_ns: u64 = 0,
    backend_rx_ns: u64 = 0,
    backend_rx_max_ns: u64 = 0,
    zlink_ingest_ns: u64 = 0,
    drain_calls: u64 = 0,
    drain_ns: u64 = 0,
    advance_calls: u64 = 0,
    advance_ns: u64 = 0,
    flush_calls: u64 = 0,
    flush_ns: u64 = 0,
    app_recv_calls: u64 = 0,
    app_recv_ns: u64 = 0,
    app_parse_calls: u64 = 0,
    app_parse_ns: u64 = 0,
    app_handler_calls: u64 = 0,
    app_handler_ns: u64 = 0,
    app_pipeline_steps: u64 = 0,
    forward_shm_control_events: u64 = 0,
    forward_shm_data_events: u64 = 0,
    pending_replay_hits: u64 = 0,
    pending_replay_requeues: u64 = 0,
    pending_replay_clears: u64 = 0,
    pending_replay_duplicates: u64 = 0,
    control_async_send_calls: u64 = 0,
    control_async_send_failures: u64 = 0,
    app_send_attempts: u64 = 0,
    app_send_wouldblock: u64 = 0,
    completion_send_ready_calls: u64 = 0,
    app_send_calls: u64 = 0,
    app_send_ns: u64 = 0,
    zig_api_send_calls: u64 = 0,
    zig_api_recv_calls: u64 = 0,
    tx_flush_iterations: u64 = 0,
    tx_flush_empty_breaks: u64 = 0,
    tx_flush_poll_calls: u64 = 0,
    tx_flush_poll_ns: u64 = 0,
    tx_flush_engine_ns: u64 = 0,
    tx_backend_send_calls: u64 = 0,
    tx_backend_send_ns: u64 = 0,
    tx_backend_send_pkts: u64 = 0,
    tx_backend_send_partial: u64 = 0,
    rx_poll_yields: u64 = 0,
    ingest_budget_yields: u64 = 0,
    advance_budget_yields: u64 = 0,
    event_budget_yields: u64 = 0,
    tx_budget_yields: u64 = 0,
    reclaim_budget_yields: u64 = 0,
    advance_time_budget_exceeded: u64 = 0,
    stage_consecutive_rounds: u64 = 0,
    stage_backlog_on_yield: u64 = 0,
    stage_rx_inclusive_ns: u64 = 0,
    stage_protocol_inclusive_ns: u64 = 0,
    stage_event_inclusive_ns: u64 = 0,
    stage_tx_inclusive_ns: u64 = 0,
    protocol_progress_stall: u64 = 0,
    event_starvation: u64 = 0,
    tx_starvation: u64 = 0,

    pub fn snapshot(self: *const StageStatsPlain) StageStatsSnapshot {
        return .{
            .poll_calls = self.poll_calls,
            .poll_ns = self.poll_ns,
            .poll_max_ns = self.poll_max_ns,
            .ingest_calls = self.ingest_calls,
            .ingest_ns = self.ingest_ns,
            .backend_rx_calls = self.backend_rx_calls,
            .backend_rx_ns = self.backend_rx_ns,
            .backend_rx_max_ns = self.backend_rx_max_ns,
            .zlink_ingest_calls = self.zlink_ingest_calls,
            .zlink_ingest_ns = self.zlink_ingest_ns,
            .drain_calls = self.drain_calls,
            .drain_ns = self.drain_ns,
            .advance_calls = self.advance_calls,
            .advance_ns = self.advance_ns,
            .flush_calls = self.flush_calls,
            .flush_ns = self.flush_ns,
            .app_recv_calls = self.app_recv_calls,
            .app_recv_ns = self.app_recv_ns,
            .app_parse_calls = self.app_parse_calls,
            .app_parse_ns = self.app_parse_ns,
            .app_handler_calls = self.app_handler_calls,
            .app_handler_ns = self.app_handler_ns,
            .app_pipeline_steps = self.app_pipeline_steps,
            .forward_shm_control_events = self.forward_shm_control_events,
            .forward_shm_data_events = self.forward_shm_data_events,
            .pending_replay_hits = self.pending_replay_hits,
            .pending_replay_requeues = self.pending_replay_requeues,
            .pending_replay_clears = self.pending_replay_clears,
            .pending_replay_duplicates = self.pending_replay_duplicates,
            .control_async_send_calls = self.control_async_send_calls,
            .control_async_send_failures = self.control_async_send_failures,
            .app_send_attempts = self.app_send_attempts,
            .app_send_wouldblock = self.app_send_wouldblock,
            .completion_send_ready_calls = self.completion_send_ready_calls,
            .app_send_calls = self.app_send_calls,
            .app_send_ns = self.app_send_ns,
            .zig_api_send_calls = self.zig_api_send_calls,
            .zig_api_recv_calls = self.zig_api_recv_calls,
            .tx_flush_iterations = self.tx_flush_iterations,
            .tx_flush_empty_breaks = self.tx_flush_empty_breaks,
            .tx_flush_poll_calls = self.tx_flush_poll_calls,
            .tx_flush_poll_ns = self.tx_flush_poll_ns,
            .tx_flush_engine_ns = self.tx_flush_engine_ns,
            .tx_backend_send_calls = self.tx_backend_send_calls,
            .tx_backend_send_ns = self.tx_backend_send_ns,
            .tx_backend_send_pkts = self.tx_backend_send_pkts,
            .tx_backend_send_partial = self.tx_backend_send_partial,
            .rx_poll_yields = self.rx_poll_yields,
            .ingest_budget_yields = self.ingest_budget_yields,
            .advance_budget_yields = self.advance_budget_yields,
            .event_budget_yields = self.event_budget_yields,
            .tx_budget_yields = self.tx_budget_yields,
            .reclaim_budget_yields = self.reclaim_budget_yields,
            .advance_time_budget_exceeded = self.advance_time_budget_exceeded,
            .stage_consecutive_rounds = self.stage_consecutive_rounds,
            .stage_backlog_on_yield = self.stage_backlog_on_yield,
            .stage_rx_inclusive_ns = self.stage_rx_inclusive_ns,
            .stage_protocol_inclusive_ns = self.stage_protocol_inclusive_ns,
            .stage_event_inclusive_ns = self.stage_event_inclusive_ns,
            .stage_tx_inclusive_ns = self.stage_tx_inclusive_ns,
            .protocol_progress_stall = self.protocol_progress_stall,
            .event_starvation = self.event_starvation,
            .tx_starvation = self.tx_starvation,
        };
    }

    fn atomicMax(target: *atomic.Value(u64), value: u64) void {
        var current = target.load(.monotonic);
        while (value > current) {
            const result = target.cmpxchgWeak(current, value, .monotonic, .monotonic);
            if (result == null) break;
            current = result.?;
        }
    }

    pub fn addToAtomic(self: *const StageStatsPlain, target: *StageStats) void {
        _ = target.poll_calls.fetchAdd(self.poll_calls, .monotonic);
        _ = target.poll_ns.fetchAdd(self.poll_ns, .monotonic);
        atomicMax(&target.poll_max_ns, self.poll_max_ns);
        _ = target.ingest_calls.fetchAdd(self.ingest_calls, .monotonic);
        _ = target.ingest_ns.fetchAdd(self.ingest_ns, .monotonic);
        _ = target.backend_rx_calls.fetchAdd(self.backend_rx_calls, .monotonic);
        _ = target.backend_rx_ns.fetchAdd(self.backend_rx_ns, .monotonic);
        atomicMax(&target.backend_rx_max_ns, self.backend_rx_max_ns);
        _ = target.zlink_ingest_calls.fetchAdd(self.zlink_ingest_calls, .monotonic);
        _ = target.zlink_ingest_ns.fetchAdd(self.zlink_ingest_ns, .monotonic);
        _ = target.drain_calls.fetchAdd(self.drain_calls, .monotonic);
        _ = target.drain_ns.fetchAdd(self.drain_ns, .monotonic);
        _ = target.advance_calls.fetchAdd(self.advance_calls, .monotonic);
        _ = target.advance_ns.fetchAdd(self.advance_ns, .monotonic);
        _ = target.flush_calls.fetchAdd(self.flush_calls, .monotonic);
        _ = target.flush_ns.fetchAdd(self.flush_ns, .monotonic);
        _ = target.app_recv_calls.fetchAdd(self.app_recv_calls, .monotonic);
        _ = target.app_recv_ns.fetchAdd(self.app_recv_ns, .monotonic);
        _ = target.app_parse_calls.fetchAdd(self.app_parse_calls, .monotonic);
        _ = target.app_parse_ns.fetchAdd(self.app_parse_ns, .monotonic);
        _ = target.app_handler_calls.fetchAdd(self.app_handler_calls, .monotonic);
        _ = target.app_handler_ns.fetchAdd(self.app_handler_ns, .monotonic);
        _ = target.app_pipeline_steps.fetchAdd(self.app_pipeline_steps, .monotonic);
        _ = target.app_send_attempts.fetchAdd(self.app_send_attempts, .monotonic);
        _ = target.app_send_wouldblock.fetchAdd(self.app_send_wouldblock, .monotonic);
        _ = target.completion_send_ready_calls.fetchAdd(self.completion_send_ready_calls, .monotonic);
        _ = target.app_send_calls.fetchAdd(self.app_send_calls, .monotonic);
        _ = target.app_send_ns.fetchAdd(self.app_send_ns, .monotonic);
        _ = target.zig_api_send_calls.fetchAdd(self.zig_api_send_calls, .monotonic);
        _ = target.zig_api_recv_calls.fetchAdd(self.zig_api_recv_calls, .monotonic);
        _ = target.tx_flush_iterations.fetchAdd(self.tx_flush_iterations, .monotonic);
        _ = target.tx_flush_empty_breaks.fetchAdd(self.tx_flush_empty_breaks, .monotonic);
        _ = target.tx_flush_poll_calls.fetchAdd(self.tx_flush_poll_calls, .monotonic);
        _ = target.tx_flush_poll_ns.fetchAdd(self.tx_flush_poll_ns, .monotonic);
        _ = target.tx_flush_engine_ns.fetchAdd(self.tx_flush_engine_ns, .monotonic);
        _ = target.tx_backend_send_calls.fetchAdd(self.tx_backend_send_calls, .monotonic);
        _ = target.tx_backend_send_ns.fetchAdd(self.tx_backend_send_ns, .monotonic);
        _ = target.tx_backend_send_pkts.fetchAdd(self.tx_backend_send_pkts, .monotonic);
        _ = target.rx_poll_yields.fetchAdd(self.rx_poll_yields, .monotonic);
        _ = target.ingest_budget_yields.fetchAdd(self.ingest_budget_yields, .monotonic);
        _ = target.advance_budget_yields.fetchAdd(self.advance_budget_yields, .monotonic);
        _ = target.event_budget_yields.fetchAdd(self.event_budget_yields, .monotonic);
        _ = target.tx_budget_yields.fetchAdd(self.tx_budget_yields, .monotonic);
        _ = target.reclaim_budget_yields.fetchAdd(self.reclaim_budget_yields, .monotonic);
        _ = target.advance_time_budget_exceeded.fetchAdd(self.advance_time_budget_exceeded, .monotonic);
        _ = target.stage_consecutive_rounds.fetchAdd(self.stage_consecutive_rounds, .monotonic);
        _ = target.stage_backlog_on_yield.fetchAdd(self.stage_backlog_on_yield, .monotonic);
        _ = target.stage_rx_inclusive_ns.fetchAdd(self.stage_rx_inclusive_ns, .monotonic);
        _ = target.stage_protocol_inclusive_ns.fetchAdd(self.stage_protocol_inclusive_ns, .monotonic);
        _ = target.stage_event_inclusive_ns.fetchAdd(self.stage_event_inclusive_ns, .monotonic);
        _ = target.stage_tx_inclusive_ns.fetchAdd(self.stage_tx_inclusive_ns, .monotonic);
        _ = target.protocol_progress_stall.fetchAdd(self.protocol_progress_stall, .monotonic);
        _ = target.event_starvation.fetchAdd(self.event_starvation, .monotonic);
        _ = target.tx_starvation.fetchAdd(self.tx_starvation, .monotonic);
        _ = target.pending_replay_clears.fetchAdd(self.pending_replay_clears, .monotonic);
        _ = target.pending_replay_duplicates.fetchAdd(self.pending_replay_duplicates, .monotonic);
        _ = target.control_async_send_calls.fetchAdd(self.control_async_send_calls, .monotonic);
        _ = target.control_async_send_failures.fetchAdd(self.control_async_send_failures, .monotonic);
    }

    pub fn reset(self: *StageStatsPlain) void {
        @memset(std.mem.asBytes(self), 0);
    }
};
