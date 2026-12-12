//! 流水线计数器类型定义（从 pipeline_counters.zig 拆分）。
//! 字段顺序、原子类型与语义保持不变。
const std = @import("std");
const atomic = std.atomic;

// ============================================================================
// Counter Snapshot — 所有累计计数器的只读快照
// ============================================================================
pub const PipelineCountersSnapshot = struct {
    // ============================================================================
    // RX 前端
    // ============================================================================
    rx_packets: u64, // AF_XDP RX ring 收到的包
    rx_ipv4: u64, // 解析为 IPv4 的包
    rx_tcp: u64, // 解析为 TCP 的包

    // ============================================================================
    // TCP SYN / accept 创建
    // ============================================================================
    tcp_syn: u64, // SYN 包（产生 accept_ready 事件）
    listener_match: u64, // listener 匹配成功
    socket_create: u64, // createAcceptedConn 调用成功

    // ============================================================================
    // accept 事件链路
    // ============================================================================
    accept_ready_drained: u64, // worker drainEngineSignals 处理 accept_ready
    accept_completion_pushed: u64, // accept completion push 到 queue
    accept_ipc_pop: u64, // shm_forward reap 出 accept_ready
    accept_publish: u64, // app.noteAcceptReady 被调用
    accept_consume: u64, // app reapOn 取出 accept_ready

    // ============================================================================
    // connected 事件链路
    // ============================================================================
    connected_drained: u64,
    connected_completion_pushed: u64,
    connected_forwarded: u64,
    connected_consumed: u64,

    // ============================================================================
    // recv_ready 事件链路
    // ============================================================================
    recv_ready_drained: u64,
    recv_ready_forwarded: u64,
    recv_ready_consumed: u64,

    // ============================================================================
    // closed 事件链路
    // ============================================================================
    closed_drained: u64,
    closed_forwarded: u64,
    closed_consumed: u64,

    // ============================================================================
    // 失败路径
    // ============================================================================
    completion_push_ok: u64, // completion queue push 成功
    completion_push_full: u64, // completion queue 满
    shm_push_ok: u64, // SHM delivery_queue push 成功
    shm_push_fail: u64, // SHM delivery_queue push 失败

    // ============================================================================
    // HTTP / TX 阶段
    // ============================================================================
    request_begin: u64, // app recv 开始处理请求
    response_send: u64, // app send 发送响应
    tx_kick: u64, // TX kick/sendto 计数

    // ============================================================================
    // TX Buffer 生命周期追踪
    // ============================================================================
    // enqueue → alloc → submit → completion → recycle → free
    tx_enqueue: u64, // engine.flushTx() 返回的包数（TCP output 进入 TX 管道）
    tx_alloc: u64, // TX buffer 分配（从 TX region 取 chunk）
    tx_submit: u64, // TX descriptor 写入 TX ring
    cq_completion: u64, // 内核 DMA 完成，completion ring 条目被处理
    tx_recycled: u64, // UMEM chunk 回收到 fill ring（可重用）
    tx_free: u64, // PacketBuf 释放（copy path 立即释放，zero-copy 延迟释放）
    tx_invalid: u64, // TX 无效描述符 / 环满 / 越界
    tx_ring_full: u64, // TX ring 满导致丢弃
    rx_recycled: u64, // RX buffer 回收完成

    // ============================================================================
    // Dispatch 路径追踪 (IO Worker → Processing Worker)
    // ============================================================================
    dispatch_enq_ok: u64, // dispatch lane 入队成功
    dispatch_enq_fail: u64, // dispatch lane 入队失败（队列满）
    dispatch_dropped: u64, // dispatch 失败后丢弃的包
    dispatch_fallback: u64, // dispatch 失败后回退到本地 engine 处理
    rx_batch_calls: u64, // recvBackendRxBatch 调用次数
    rx_batch_full: u64, // RX batch 命中上限次数（budget 饥饿指标）
    rx_batch_total_pkts: u64, // RX batch 累计收包数（用于计算平均 batch size）

    // ============================================================================
    // Connection 生命周期追踪
    // ============================================================================
    // ALLOC → ESTABLISHED → CLOSE → DESTROY
    // live = alloc - destroy (当前存活连接数)
    conn_alloc: u64, // createAcceptedConn 成功（从 free pool 取出 slot）
    conn_alloc_fail: u64, // createAcceptedConn 失败（free_conn_top == 0）
    conn_established: u64, // markConnected 被调用（state → connected）
    conn_close: u64, // markClosed 被调用（state → closed）
    conn_destroy: u64, // destroyConn 完成（unbind + unset conn_in_use + 归还 free pool）

    // ============================================================================
    // Accept 链路精细化追踪
    // ============================================================================
    // 拆分 accept_publish 以区分 accept_ready 和 connected 两种触发路径
    accept_publish_via_connected: u64, // connected 事件触发 noteAcceptReady（app_for_conn==null 时）
    accept_claim: u64, // app.claimPendingAccept 成功
    accept_complete: u64, // app.completePendingAccept 完成（accept_conn IPC 响应）

    // ============================================================================
    // 控制面生命周期（IPC 层吞吐）
    // ============================================================================
    ctrl_accept_received: u64, // engine 生成 accept_ready 事件（shm_forward reap）
    ctrl_accept_processed: u64, // accept_conn IPC 成功完成
    ctrl_accept_failed: u64, // accept_conn IPC 总失败数
    ctrl_accept_would_block: u64,
    ctrl_accept_bad_fd: u64,
    ctrl_accept_stale_generation: u64,
    ctrl_accept_listener_not_found: u64,
    ctrl_accept_other: u64,
    ctrl_close_received: u64, // engine 生成 closed 事件（shm_forward reap）
    ctrl_close_processed: u64, // close_conn IPC 处理完成
    register_pending_age_max_ns: u64, // register_pending 最大等待时长（纳秒）
    register_pending_age_sum_ns: u64, // register_pending 等待时长累计（纳秒，用于计算平均）
    // accept_conn IPC 各阶段耗时（累计纳秒）
    accept_stage_engine_ns: u64, // zig_api.accept
    accept_stage_eventfd_ns: u64, // createEventFd x2
    accept_stage_register_ns: u64, // installConnAppStateAndReplay
    accept_stage_sendmsg_ns: u64, // writeIpcResponseToAppOrFdWithFds

    // ============================================================================
    // TCP 状态统计诊断
    // ============================================================================
    tcp_state_null_zlink: u64, // zlink_conn 为 null（已被 unbind 但 conn_in_use 仍为 true）
    tcp_state_lookup_fail: u64, // getTcpState 返回错误（zlink session 已被移除）
    tcp_state_ok: u64, // getTcpState 成功

    // ============================================================================
    // ARP 快速路径
    // ============================================================================
    arp_fast_path_reply: u64, // ARP fast path 直接构造 reply 数量
    arp_fast_path_dropped: u64, // ARP fast path 分配失败丢弃数量

    // ============================================================================
    // UDS 交付路径分段统计
    // ============================================================================
    delivery_batch_calls: u64, // flushAppDelivery 调用次数
    delivery_batch_items: u64, // 每轮处理的 item 总数
    delivery_batch_max: u64, // 单次 flushAppDelivery 最大 items
    delivery_rx_reserve_us: u64, // rxReserve 累计耗时 (us)
    delivery_commit_us: u64, // commit 累计耗时 (us)
    delivery_eventfd_us: u64, // eventfd write 累计耗时 (us)
    delivery_retry_items: u64, // 从 retry backlog 恢复的 item 数
    delivery_pending_items: u64, // 从 delivery_pending 恢复的 item 数
    delivery_copy_bytes: u64, // makeRecvItem 累计 copy 字节数
    delivery_copy_us: u64, // makeRecvItem memcpy 累计耗时 (us)
    delivery_alloc_us: u64, // makeRecvItem allocBuffer 累计耗时 (us)

    // ============================================================================
    // TX dispatch 子阶段分段统计
    // ============================================================================
    tx_dispatch_dequeue_us: u64, // entry 出队累计耗时 (us)
    tx_dispatch_validate_us: u64, // ownership/buffer 验证累计耗时 (us)
    tx_dispatch_conn_lookup_us: u64, // conn lookup + session 验证累计耗时 (us)
    tx_dispatch_send_us: u64, // zig_api.send 整体 (us)
    tx_dispatch_release_us: u64, // releaseBuffer + releaseProducer 累计耗时 (us)
    tx_dispatch_requeue_us: u64, // 失败后 push 回队列累计耗时 (us)

    // ============================================================================
    // zig_api.send 内部子阶段
    // ============================================================================
    zig_api_send_setup_us: u64, // getShard + getConn + protocolEngine + zlink_conn
    zig_api_send_engine_us: u64, // engine.send 调用
    zig_api_send_notify_us: u64, // noteSend + incResponseSend
};

// ============================================================================
// Counters — 原子累计计数器
// ============================================================================
pub const PipelineCounters = struct {
    // ============================================================================
    // RX 前端
    // ============================================================================
    rx_packets: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_ipv4: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_tcp: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // TCP SYN / accept 创建
    // ============================================================================
    tcp_syn: atomic.Value(u64) = atomic.Value(u64).init(0),
    listener_match: atomic.Value(u64) = atomic.Value(u64).init(0),
    socket_create: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // accept 事件链路
    // ============================================================================
    accept_ready_drained: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_completion_pushed: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_ipc_pop: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_publish: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_consume: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // connected 事件链路
    // ============================================================================
    connected_drained: atomic.Value(u64) = atomic.Value(u64).init(0),
    connected_completion_pushed: atomic.Value(u64) = atomic.Value(u64).init(0),
    connected_forwarded: atomic.Value(u64) = atomic.Value(u64).init(0),
    connected_consumed: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // recv_ready 事件链路
    // ============================================================================
    recv_ready_drained: atomic.Value(u64) = atomic.Value(u64).init(0),
    recv_ready_forwarded: atomic.Value(u64) = atomic.Value(u64).init(0),
    recv_ready_consumed: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // closed 事件链路
    // ============================================================================
    closed_drained: atomic.Value(u64) = atomic.Value(u64).init(0),
    closed_forwarded: atomic.Value(u64) = atomic.Value(u64).init(0),
    closed_consumed: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // 失败路径
    // ============================================================================
    completion_push_ok: atomic.Value(u64) = atomic.Value(u64).init(0),
    completion_push_full: atomic.Value(u64) = atomic.Value(u64).init(0),
    shm_push_ok: atomic.Value(u64) = atomic.Value(u64).init(0),
    shm_push_fail: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // HTTP / TX 阶段
    // ============================================================================
    request_begin: atomic.Value(u64) = atomic.Value(u64).init(0),
    response_send: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_kick: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // TX Buffer 生命周期追踪
    // ============================================================================
    tx_enqueue: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_alloc: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_submit: atomic.Value(u64) = atomic.Value(u64).init(0),
    cq_completion: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_recycled: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_free: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_invalid: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_ring_full: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_recycled: atomic.Value(u64) = atomic.Value(u64).init(0),
    // TX completion 延迟追踪
    tx_submit_ts: atomic.Value(u64) = atomic.Value(u64).init(0), // 最近一次 tx_submit 时间戳
    tx_completion_ts: atomic.Value(u64) = atomic.Value(u64).init(0), // 最近一次 completion 时间戳
    tx_completion_max_ns: atomic.Value(u64) = atomic.Value(u64).init(0), // completion 最大延迟

    // ============================================================================
    // Dispatch 路径追踪 (IO Worker → Processing Worker)
    // ============================================================================
    dispatch_enq_ok: atomic.Value(u64) = atomic.Value(u64).init(0),
    dispatch_enq_fail: atomic.Value(u64) = atomic.Value(u64).init(0),
    dispatch_dropped: atomic.Value(u64) = atomic.Value(u64).init(0),
    dispatch_fallback: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_batch_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_batch_full: atomic.Value(u64) = atomic.Value(u64).init(0),
    rx_batch_total_pkts: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // Connection 生命周期追踪
    // ============================================================================
    conn_alloc: atomic.Value(u64) = atomic.Value(u64).init(0),
    conn_alloc_fail: atomic.Value(u64) = atomic.Value(u64).init(0),
    conn_established: atomic.Value(u64) = atomic.Value(u64).init(0),
    conn_close: atomic.Value(u64) = atomic.Value(u64).init(0),
    conn_destroy: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // Accept 链路精细化追踪
    // ============================================================================
    accept_publish_via_connected: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_claim: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_complete: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // 控制面生命周期（IPC 层吞吐）
    // ============================================================================
    ctrl_accept_received: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_processed: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_failed: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_would_block: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_bad_fd: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_stale_generation: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_listener_not_found: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_accept_other: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_close_received: atomic.Value(u64) = atomic.Value(u64).init(0),
    ctrl_close_processed: atomic.Value(u64) = atomic.Value(u64).init(0),
    register_pending_age_max_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    register_pending_age_sum_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    // accept_conn IPC 各阶段耗时（累计纳秒）
    accept_stage_engine_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_stage_eventfd_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_stage_register_ns: atomic.Value(u64) = atomic.Value(u64).init(0),
    accept_stage_sendmsg_ns: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // TCP 状态统计诊断
    // ============================================================================
    tcp_state_null_zlink: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_state_lookup_fail: atomic.Value(u64) = atomic.Value(u64).init(0),
    tcp_state_ok: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // ARP 快速路径
    // ============================================================================
    arp_fast_path_reply: atomic.Value(u64) = atomic.Value(u64).init(0),
    arp_fast_path_dropped: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // UDS 交付路径分段统计
    // ============================================================================
    delivery_batch_calls: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_batch_items: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_batch_max: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_rx_reserve_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_commit_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_eventfd_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_retry_items: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_pending_items: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_copy_bytes: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_copy_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    delivery_alloc_us: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // TX dispatch 子阶段分段统计
    // ============================================================================
    tx_dispatch_dequeue_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_dispatch_validate_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_dispatch_conn_lookup_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_dispatch_send_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_dispatch_release_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    tx_dispatch_requeue_us: atomic.Value(u64) = atomic.Value(u64).init(0),

    // ============================================================================
    // zig_api.send 内部子阶段
    // ============================================================================
    zig_api_send_setup_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    zig_api_send_engine_us: atomic.Value(u64) = atomic.Value(u64).init(0),
    zig_api_send_notify_us: atomic.Value(u64) = atomic.Value(u64).init(0),
};

pub const PipelineRate = struct {
    elapsed_ms: u64, // 本次 rate 窗口的实际整过毫秒数
    rx_packets: u64, // per-second
    rx_ipv4: u64,
    rx_tcp: u64,
    tcp_syn: u64,
    listener_match: u64,
    socket_create: u64,
    accept_ready_drained: u64,
    accept_completion_pushed: u64,
    accept_ipc_pop: u64,
    accept_publish: u64,
    accept_consume: u64,
    connected_drained: u64,
    connected_forwarded: u64,
    connected_consumed: u64,
    recv_ready_drained: u64,
    recv_ready_forwarded: u64,
    recv_ready_consumed: u64,
    closed_drained: u64,
    closed_forwarded: u64,
    closed_consumed: u64,
    completion_push_full: u64,
    shm_push_fail: u64,
    request_begin: u64,
    response_send: u64,
    tx_kick: u64,
    tx_enqueue: u64,
    tx_alloc: u64,
    tx_submit: u64,
    cq_completion: u64,
    tx_recycled: u64,
    tx_free: u64,
    tx_invalid: u64,
    tx_ring_full: u64,
    rx_recycled: u64,
    dispatch_enq_ok: u64,
    dispatch_enq_fail: u64,
    dispatch_dropped: u64,
    dispatch_fallback: u64,
    rx_batch_full: u64,

    // ============================================================================
    // UDS 交付路径
    // ============================================================================
    delivery_batch_calls: u64,
    delivery_batch_items: u64,
    delivery_batch_max: u64,
    delivery_rx_reserve_us: u64,
    delivery_commit_us: u64,
    delivery_eventfd_us: u64,
    delivery_retry_items: u64,
    delivery_pending_items: u64,
    delivery_copy_bytes: u64,
    delivery_copy_us: u64,
    delivery_alloc_us: u64,

    // ============================================================================
    // TX dispatch 子阶段
    // ============================================================================
    tx_dispatch_dequeue_us: u64,
    tx_dispatch_validate_us: u64,
    tx_dispatch_conn_lookup_us: u64,
    tx_dispatch_send_us: u64,
    tx_dispatch_release_us: u64,
    tx_dispatch_requeue_us: u64,

    // ============================================================================
    // zig_api.send 内部子阶段
    // ============================================================================
    zig_api_send_setup_us: u64,
    zig_api_send_engine_us: u64,
    zig_api_send_notify_us: u64,
};

// ============================================================================
// Gauge — 当前状态（由 runtime_init 在日志时填充）
// ============================================================================
pub const PipelineGauges = struct {
    completion_queue_depth: u64 = 0, // 所有 shard completion queue 深度之和
    accept_backlog: u64 = 0, // 所有 listener 待 accept 队列深度之和
    socket_count: u64 = 0, // 所有 shard 活跃连接数之和
    active_listeners: u64 = 0, // 所有 shard 活跃监听器数之和
    tx_dispatch_depth: u64 = 0, // TX dispatch 队列深度之和
    delivery_queue_depth: u64 = 0, // app delivery_queue 深度之和
};
