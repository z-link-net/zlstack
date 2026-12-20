# 07 运行时与数据路径

> 本页聚焦 `src/runtime/`（124 文件、35,255 行，全仓最大子系统）与 `src/io/`、`src/core/`、`src/dispatch/`、`src/shared/` 的协作：worker 线程模型、AppShard、IO lane、SPSC 通道与描述符生命周期。

## 1. runtime 目录分层

[src/runtime/](../../src/runtime/) 分五个子域：

| 子目录 | 内容 |
|--------|------|
| `core/` | 生命周期与调度：`init`、`bootstrap`、`topology`、`runtime`、`runtime_context`、`runtime_pool`、`runtime_registry`、`io_manager`、`io_plane`、`lifecycle`、`stage_scheduler`、`protocol_engine_factory`、`shard_gc`、`shard_lookup`、`cascade_reaper`、`adaptive_monitor`、`adaptive_batch`、`arp_fast_path`/`arp_preload`、`binding_snapshot`、`object_identity`、`server_context`（ServerContext 唯一实例类型）等（35 文件） |
| `app/` | App Runtime：`app_runtime`、`app_shard`、`app_runtime_shard`、`app_context`、`app_protocol_runtime`、`app_io_lane`、`app_runtime_lanes`、`app_runtime_accept`、`app_runtime_send`、`app_runtime_rx_drain`、`app_runtime_worker`、`app_runtime_registry`、`app_runtime_lifecycle`、`app_runtime_query`、`app_runtime_spsc`、`app_handle`、`app_stack_manager`、`app_context_drain`（29 文件） |
| `datapath/` | Queue-local 数据面：`ingress_router`/`ingress_parser`/`ingress_scheduler`、`lane_*`（binding/callback_bridge/dispatch/lease_manager/lease_table/rx_handoff/rx_stream/tx_stream/detached_tx）、`output_sink`（+compat）、`rx_batch`、`physical_rx_reclaim`、`protocol_reclaim`、`protocol_command_lane`、`detached_reclaim_directory`、`lent_tx_queue`（41 文件） |
| `worker/` | worker 驱动：`worker`、`worker_loop`、`worker_pool`、`worker_completion`、`worker_event_dispatch`、`worker_ipc_forward`、`worker_physical_rx`、`worker_sched`、`worker_stage`、`worker_telemetry`、`worker_util`（11 文件） |
| `observability/` | runtime 侧观测：`observability.zig` 等 |

## 2. Worker 线程模型

- `IoManager`（[core/io_manager.zig](../../src/runtime/core/io_manager.zig)）持有硬件 IO 线程（QueueOwner 域）
- `AppStackManager`（[app/app_stack_manager.zig](../../src/runtime/app/app_stack_manager.zig)）为每个 App 派生专属处理线程（AppShard 域）
- worker 数量：`effective_workers = max(workers, effective_queue_count) + max_apps`
- 主循环：`AppRuntimeWorker.enterExecutionLoop()` → 每自旋 `driveEngine()`（见 [04 核心架构](04-architecture.md) §4）

`driveEngine` 位于 [worker/worker_loop.zig](../../src/runtime/worker/worker_loop.zig)，事件派发/完成/物理 RX/IPC 转发拆分在同目录 `worker_event_dispatch.zig`、`worker_completion.zig`、`worker_physical_rx.zig`、`worker_ipc_forward.zig`。`execution_mode` 由 `RuntimeContext` 决定（`selectedExecutionMode`）。

## 3. AppShard 与协议引擎

`AppShard`（[app/app_shard.zig](../../src/runtime/app/app_shard.zig) + `app_runtime_shard.zig`）独占：

- 该 App 的 `zlink.Engine`（由 [core/protocol_engine_factory.zig](../../src/runtime/core/protocol_engine_factory.zig) 创建，BBR/NewReno 拥塞控制在此配置）
- SessionTable（[shared/session_table.zig](../../src/shared/session_table.zig)）
- timer、SHM Pool

约束：Engine 单线程绑定，禁止跨 shard 共享（详见 [04 核心架构](04-architecture.md) §6）。shard 查找/回收：`shard_lookup.zig`、`shard_gc.zig`、`cascade_reaper.zig`。

## 4. 数据路径：ingress → lane → engine → tx

```
backend RX 批 → ingress_router/parser（[datapath/](../../src/runtime/datapath/)）
   → 按端口/五元组路由到目标 App 的 lane
   → per-source SPSC lane（[io/](../../src/io/)）
   → AppShard 的 zlink.Engine.ingestBatch
   → drainEngineSignals → completion（[core/completion.zig](../../src/core/completion.zig)）
   → engine.flushTx → tx_envelope → lane TX → backend
```

- **描述符 dispatch**：[src/dispatch/descriptor_dispatch.zig](../../src/dispatch/descriptor_dispatch.zig)、[flow_scheduler.zig](../../src/dispatch/flow_scheduler.zig) 决定 flow→queue/lane 亲和
- **flow 调度**：[src/dispatch/flow_scheduler.zig](../../src/dispatch/flow_scheduler.zig)
- **输出汇聚**：[datapath/output_sink.zig](../../src/runtime/datapath/output_sink.zig)（+ `output_sink_compat.zig`）
- **ARP 快路径**：[core/arp_fast_path.zig](../../src/runtime/core/arp_fast_path.zig)、`arp_preload.zig`
- **物理 RX 回收**：[datapath/physical_rx_reclaim.zig](../../src/runtime/datapath/physical_rx_reclaim.zig)、`detached_reclaim_directory.zig`、`protocol_reclaim.zig`

数据流以本页和当前源码为准。

## 5. IO 层：per-source SPSC 与 lease

[src/io/](../../src/io/)（13 文件、4,760 行）实现跨域无锁通道与描述符生命周期：

| 文件 | 职责 |
|------|------|
| `rx_spsc_lane.zig` | per-source 无锁 RX lane |
| `rx_envelope.zig` / `tx_envelope.zig` | RX/TX 描述符封装 |
| `tx_mailbox.zig` / `owner_mailbox.zig` / `runtime_rx_mailbox.zig` | 跨线程邮箱（owner↔app） |
| `buffer_lease.zig` / `lease_state.zig` / `lend_arbiter.zig` | 缓冲区租约与借出仲裁 |
| `typed_tx_descriptor.zig` | typed TX 描述符 |
| `detached_tx_ledger.zig` / `detached_tx_record.zig` | 分离式 TX 台账（守恒核心） |
| `app_tx_copy.zig` | 非特权/测试回退通道（主通道推荐 Zero-Copy） |

租约/ledger 保证 `alloc == close == destroy` 守恒。

## 6. core 与 shared

[src/core/](../../src/core/)（7 文件）为协议无关的核心数据结构：`buffer`、`completion`、`conn`、`listener`、`scheduler`、`session`、`event_flags`。

[src/shared/](../../src/shared/)（6 文件）为跨模块共享设施：`session_table`、`flow_cache`、`net_cache`、`tx_batcher`、`dispatch_queue`、`cache_line`（false-sharing 防护）。

## 7. 生命周期与恢复

- `runtime_init.zig` / `bootstrap.zig` / `lifecycle.zig`：按需初始化、shard 派生、优雅退出
- `runtime_recovery.zig`：异常恢复；`runtime_pressure.zig` / `runtime_stats.zig` / `runtime_debug.zig`：背压与自省
- `runtime_detached_tx.zig` / `lane_detached_tx.zig`：TX 与 App 生命周期解绑
- `runtime_context.zig` / `runtime_pool.zig` / `runtime_registry.zig` / `object_identity.zig`：上下文与对象身份（防句柄混用）

## 编写依据

- 子目录/文件清单对照 `ls src/runtime/{core,app,datapath,worker}`、`ls src/io src/core src/shared src/dispatch`（2026-10-30 实测）
- worker 主循环对照 [worker_loop.zig](../../src/runtime/worker/worker_loop.zig)（`enterExecutionLoop`/`driveEngine`/`advanceWithBudget`）
- 数据流路径对照 [04 architecture](04-architecture.md) §5、[07 runtime datapath](07-runtime-datapath.md)

---

[← 06 后端：TAP 与 DPDK](06-backend-tap-dpdk.md) · [Wiki 首页](Home.md) · [08 ABI 与应用集成 →](08-abi-app-integration.md)
