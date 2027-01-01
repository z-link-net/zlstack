# 07 运行时与数据路径

> 本页聚焦 `src/runtime/`（127 文件、39,249 行，全仓最大子系统；2026-12-31 实测）与
> `src/io/`、`src/core/`、`src/dispatch/`、`src/shared/` 的协作：worker 线程模型、AppShard、
> IO lane、Shard-Direct 独立 region、pull-only SPSC、描述符生命周期。
> 自 2026-12-31 起 Shard-Direct 是唯一数据面：`shard_direct_enabled` / `lent_async_tx`
> 配置项已删除，旧 `tx_drain*` / `lent_async_lane` / `rx_handoff` / `runtime_rx_mailbox` 模块已移除。

## 1. runtime 目录分层

[src/runtime/](../../src/runtime/) 分五个子域：

| 子目录 | 内容 |
|--------|------|
| `core/` | 生命周期与调度：`init`、`bootstrap`、`topology`、`runtime`、`runtime_context`、`runtime_pool`、`runtime_registry`、`io_manager`、`io_plane`、`lifecycle`、`stage_scheduler`、`protocol_engine_factory`、`shard_gc`、`shard_lookup`、`cascade_reaper`、`adaptive_monitor`、`adaptive_batch`、`arp_fast_path`/`arp_preload`、`binding_snapshot`、`object_identity`、`server_context`（ServerContext 唯一实例类型）等（36 文件） |
| `app/` | App Runtime：`app_runtime`、`app_shard`、`app_runtime_shard`、`app_context`、`app_protocol_runtime`、`app_io_lane`、`app_runtime_lanes`、`app_runtime_accept`、`app_runtime_send`、`app_runtime_rx_drain`、`app_runtime_worker`、`app_runtime_registry`、`app_runtime_lifecycle`、`app_runtime_query`、`app_runtime_spsc`、`app_handle`、`app_stack_manager`、`app_context_drain`、**`shard_direct_consume`**（TX lane 消费）、**`shard_direct_cleanup`**（lent chunk 清理/隔离）等（31 文件） |
| `datapath/` | Queue-local 数据面：`ingress_router`/`ingress_parser`/`ingress_scheduler`、`lane_*`（binding/callback_bridge/dispatch/lease_manager/lease_table/rx_stream/tx_stream/detached_tx；`lane_rx_handoff.zig` 保留但**旧 `rx_handoff` 模块已删除**）、`output_sink`（+compat）、`rx_batch`、`rx_ingress`、`rx_owner_command`、`tx_egress`、`tx_owner_command`、`protocol_command_lane`、`physical_rx_reclaim`、`protocol_reclaim`、`detached_reclaim_directory`、`lent_tx_queue`、`lent_tx_accounting` 等（41 文件） |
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

## 4. 数据路径：ingress → pull-only SPSC → engine → Shard-Direct TX

```
backend RX 批 → ingress_router/parser（[datapath/](../../src/runtime/datapath/)）
   → 按端口/五元组路由到目标 App 的 lane
   → QueueOwner 先 reserveRx 占槽，再 commitRx 发布 RxEnvelope
   → per-(source, target shard) SPSC lane（[io/rx_spsc_lane.zig](../../src/io/rx_spsc_lane.zig)）
   → AppShard worker 主动 pull：shardDrainTypedRx → popRxSpscForShard（pull-only，无推送/mailbox）
   → AppShard 的 zlink.Engine.ingestBatch
   → drainEngineSignals → completion（[core/completion.zig](../../src/core/completion.zig)）
   → engine.flushTx → tx_envelope → QueueOwner / backend
App TX（zlcore 侧）→ Shard-Direct app_tx_submit lane → AppShard shard_direct_consume → 协议发送
```

- **RX 路径唯一化**（2026-12-31，commit `11176f5`）：`rx_spsc` 开关已移除，
  `runtime_rx_mailbox.zig` 与 `datapath/rx_handoff.zig` 已删除；App worker 每轮按预算
  `shardDrainTypedRx` 主动拉取，空闲按 `rx_pull_short_idle_us`（250us）/
  `rx_pull_deep_idle_ms`（1ms）定时退避。生产代码中不再存在 push/mailbox 投递回退。
- **Shard-Direct 是唯一 TX 数据面**（2026-12-31，commit `ba0f7b2`）：旧 `tx_drain.zig` /
  `tx_drain_lent.zig` / `tx_drain_batch_async.zig` / `app/lent_async_lane.zig` 与
  `shard_direct_enabled` / `lent_async_tx` 配置项已移除；`registerAppTransaction` 强制
  `requested_abi_version >= 5` 并回置 `NEG_CAP_SHARD_DIRECT`。
  - `src/ipc/uds/shard_direct_attach.zig`：daemon 以 memfd 创建 `ZLSD` v1 region，
    初始化 per-(worker, shard) 两条 lane（`app_tx_submit` / `app_result_release`）。
  - `src/runtime/app/shard_direct_consume.zig`：AppShard owner 线程消费
    `app_tx_submit`，支持 copy_tx / lent_tx；partial/WouldBlock 保留 pending 重试；
    每轮按 `tx_submit_budget_bytes`（256 KiB）/`tx_submit_budget_time_us`（200us）预算消费，
    跨 worker lane 轮转，并统计 `direct_tx_*` 与 lane 年龄/发送时长。
  - `shard_direct_pending_retry_us`（默认 50us）控制 pending 重试退避；
    `tx_submit_budget`（默认 256）控制单轮数量上限。
- **TX/RX 公平调度**（2026-12-30，commit `cc3c2b0`）：per-App 字节 DRR
  （`app_tx_quantum_bytes=4096` / `app_tx_deficit_cap_bytes=16384` /
  `app_tx_max_burst_bytes=8192`，含 reserved 预算）；RX 属主命令受
  `rx_owner_command_budget=64` 限制，终态回收与普通命令共享预算并轮转。
- **热路径调度参数化**（2026-12-31，commit `1b53037`）：AF_XDP `sched_yield_*`、
  `napi_kick_*`、`idle_wakeup_interval_us` 与 AppShard `app_shard_engine_probe_interval_rounds`、
  `worker_idle_medium_rounds`、`worker_idle_deep_rounds` 均来自 `Config`。
- **描述符 dispatch**：[src/dispatch/descriptor_dispatch.zig](../../src/dispatch/descriptor_dispatch.zig)、[flow_scheduler.zig](../../src/dispatch/flow_scheduler.zig) 决定 flow→queue/lane 亲和
- **flow 调度**：[src/dispatch/flow_scheduler.zig](../../src/dispatch/flow_scheduler.zig)
- **输出汇聚**：[datapath/output_sink.zig](../../src/runtime/datapath/output_sink.zig)（+ `output_sink_compat.zig`）
- **ARP 快路径**：[core/arp_fast_path.zig](../../src/runtime/core/arp_fast_path.zig)、`arp_preload.zig`
- **物理 RX 回收**：[datapath/physical_rx_reclaim.zig](../../src/runtime/datapath/physical_rx_reclaim.zig)、`detached_reclaim_directory.zig`、`protocol_reclaim.zig`
- **预实现（未接线）**：`src/io/shard_direct_route.zig` 的路由快照/epoch 与
  `src/io/shard_direct_primitives.zig` 的通用 SPSC/credit 原语标注未接入生产，仅单测覆盖。

数据流以本页和当前源码为准。

## 5. IO 层：per-source SPSC 与 lease

[src/io/](../../src/io/)（18 文件、8,101 行；2026-12-31 实测）实现跨域无锁通道与描述符生命周期：

| 文件 | 职责 |
|------|------|
| `rx_spsc_lane.zig` | per-(source, shard) 无锁 RX lane（reserve/commit/cancel 预留准入；生产者/消费者游标各占独立 cache line） |
| `rx_envelope.zig` / `tx_envelope.zig` | RX/TX 描述符封装 |
| `tx_mailbox.zig` / `owner_mailbox.zig` | 跨线程邮箱（owner↔app；typed TX 公平调度经 `typed_tx_fair_scheduler.zig`/`app_drr_scheduler.zig`） |
| `typed_tx_descriptor.zig` / `typed_tx_fair_scheduler.zig` / `app_drr_scheduler.zig` / `queue_owner_drr.zig` | typed TX 描述符与 DRR 公平调度 |
| `shard_direct_route.zig` / `shard_direct_primitives.zig` | Shard-Direct 路由快照与基础原语**预实现（未接入生产）** |
| `buffer_lease.zig` / `lease_state.zig` / `lend_arbiter.zig` | 缓冲区租约与借出仲裁 |
| `detached_tx_ledger.zig` / `detached_tx_record.zig` | 分离式 TX 台账（守恒核心） |
| `shm_buffer_cache.zig` / `app_tx_copy.zig` | SHM buffer 缓存与复制 TX 辅助路径 |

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

- 子目录/文件清单与行数：`find zlstack/src/runtime -name '*.zig' | wc -l` 等（2026-12-31 实测：127 文件 / 39,249 行；`src/io/` 18 文件 / 8,101 行）
- Shard-Direct / pull-only 变更：`zlstack` 提交 `11176f5`、`ba0f7b2`、`cc3c2b0`、`fc6f470`、`1b53037`、`db21068`
- 配置项与默认值：`zlstack/docs/CONFIG_REFERENCE.md`（机器生成，276 字段）与 `src/config_types.zig`
- worker 主循环对照 [worker_loop.zig](../../src/runtime/worker/worker_loop.zig)（`enterExecutionLoop`/`driveEngine`/`advanceWithBudget`）
- 数据流路径对照 [04 architecture](04-architecture.md) §5、[07 runtime datapath](07-runtime-datapath.md)

---

[← 06 后端：TAP 与 DPDK](06-backend-tap-dpdk.md) · [Wiki 首页](Home.md) · [08 ABI 与应用集成 →](08-abi-app-integration.md)
