# 04 核心架构

> 本页描述 zlstack 的当前架构（CURRENT）：三域所有权收敛、Global IO Plane + App Runtime、后端 trait、数据流主干。
> 本页描述架构边界；实际行为以当前源码和测试为准。

## 1. 三域所有权（Single Owner 收敛）

| 域 | 拥有者 | 独占资源 | 禁入 |
|----|--------|----------|------|
| **Physical IO** | `QueueOwner`（datapath worker） | NIC queue / XSK / UMEM / RX-TX-CQ-Fill ring | 不做协议处理，不进 App 逻辑 |
| **Protocol Runtime** | `AppShard`（app worker） | 每 App 的 zlink Engine、SessionTable、timer、SHM Pool | 不直接触物理 I/O |
| **Process Boundary** | UDS 控制面 + SHM | App 注册/映射/回投、跨进程描述符 | ABI 契约唯一归属 zlstack-abi |

设计目标：物理 I/O 与协议处理解耦到不同线程域，域间仅经 owner mailbox / per-source SPSC 通道传递 typed descriptor，避免锁争用与跨线程共享 Engine。

## 2. Global IO Plane + 多 App Runtime

单一 daemon 内：

```
Global IO Plane（统一持有 NIC 资源）
   QueueOwner：physical poll → route → lane → TX → CQ → reclaim
        │  按端口/五元组路由，per-source SPSC 无锁收发
        ▼
App Runtime（每 App 一份）
   AppShard：Engine + SessionTable + timer + SHM Pool
   App A / App B / ... App N 相互隔离，teardown 不连坐
```

- `IoManager`（[src/runtime/core/io_manager.zig](../../src/runtime/core/io_manager.zig)）负责硬件 IO 线程
- `AppStackManager`（[src/runtime/app/app_stack_manager.zig](../../src/runtime/app/app_stack_manager.zig)）负责各 App 专属处理线程
- runtime 推迟到 App 首次注册端口时按需初始化（Idle Mode，见 [src/main.zig](../../src/main.zig)）

## 3. 后端抽象：BackendOps trait

[src/backend/trait.zig](../../src/backend/trait.zig) 定义统一接口表 `BackendOps`，三种后端各自实现：

| 字段 | 必选/可选 | 语义 |
|------|-----------|------|
| `init` / `deinit` | 必选 | 后端生命周期；**CONTRACT：要么成功要么退出，无自动回退** |
| `send` / `recv` | 必选 | 单包收发 |
| `sendBatch` / `recvBatch` | 必选 | 批收发（拷贝路径） |
| `sendBatchPkt` / `recvBatchPkt` | 可选（默认 null） | 指针形式零拷贝批收发 |
| `flushTxKick` | 可选 | 触发 TX 刷新 |
| `processCompletions` | 可选 | busy-poll 中回收 CQ，防 TX completion 堆积挂死 |
| `poll(timeout_ms)` | 必选 | 轮询等待包到达 |
| `selectQueue(qid)` | 可选 | 选择调用线程使用的队列上下文 |
| `stats()` | 必选 | 返回 `BackendStats{init_ok, tx_pkts, rx_pkts, tx_bytes, rx_bytes}` |

选择逻辑在 [src/backend/select.zig](../../src/backend/select.zig)：

```zig
pub fn select(kind: cfg.BackendKind) trait.BackendOps {
    return switch (kind) {
        .tap => tap.ops,
        .af_xdp => af_xdp.ops,
        .dpdk => @import("dpdk.zig").ops,
    };
}
```

`select.zig` 还维护 `HARDWARE_MATRIX`（15 条驱动适配项）与 `HardwareTier`（tier1 零拷贝 / tier2 copy / tier3 generic / dpdk_bypass / virtual_tap / unknown），用于驱动能力推荐。

`BackendKind` 枚举在 [src/config/backend_config.zig](../../src/config/backend_config.zig)：`af_xdp` / `dpdk` / `tap`（运行时默认 `af_xdp`，`builtin.is_test` 时 `tap`）。

## 4. 数据流主干（driveEngine）

每个 App worker 的主循环在 [src/runtime/worker/worker_loop.zig](../../src/runtime/worker/worker_loop.zig) 的 `driveEngine()`，单轮做四件事：

1. **free 回收** + TX owner 命令处理
2. `ingestBackendRx(engine, backend, now_ns)` —— 从 backend 拉包喂给 `engine.ingestBatch(...)`
3. `drainEngineSignals()` —— 消费 zlink event，映射为 zlstack completion（在 [worker_event_dispatch.zig](../../src/runtime/worker/worker_event_dispatch.zig)）
4. `advanceWithBudget()` + `flushEngineTx(...)` —— 按时间预算推进协议、取包写回 backend

`advanceWithBudget` 受 `config.global.advance_time_budget_us` 与 `timer_budget` 约束（超时计数 `advance_time_budget_exceeded`）。批统计经 `pc_batch.flush()`（约 60 Hz 一次事件循环自旋）。

## 5. 拓扑决策

[src/runtime/core/topology.zig](../../src/runtime/core/topology.zig) 依据 `processing_workers` 与 `queue_count` 关系自动选择：

| 拓扑 | 触发条件（语义） |
|------|------------------|
| `.spsc_one_to_one` | 队列与处理 worker 一一对应 |
| `.mpsc_aggregate` | 多队列聚合到单处理点 |
| `.spmc_fanout` | 单生产者多消费者扇出 |

worker 扩展规则（[src/runtime/core/bootstrap.zig](../../src/runtime/core/bootstrap.zig)）：
- `effective_queue_count`：af_xdp 取 `af_xdp_queue_count`，dpdk 取 `dpdk_queue_count`，其余为 1
- `effective_workers = max(workers, effective_queue_count) + max_apps`

## 6. zlink 引擎单线程约束（关键）

每个 `zlink.Engine` 绑定一个 worker shard，`ingestBatch/advance/flushTx` 只能由该 shard 线程调用。Engine 内部 session 表、buffer pool、timer 无跨线程锁。`zlink.Config.single_threaded` 默认 `true`（内部 SpscRing 移除原子操作）——**禁止跨线程共享同一 Engine 或将该开关改为 `false`**。跨 shard 交互只能经 owner mailbox / SPSC 通道。

下游 exe 访问 zlink 类型必须经 [src/adapter/zlink_types.zig](../../src/adapter/zlink_types.zig) 门面（`zlstack.adapter.zlink_types`），不得相对 import 门面文件（否则同一源文件落入两个模块触发编译冲突）。

## 7. 控制面 std.Io 迁移原型

[src/controlplane/io_group_prototype.zig](../../src/controlplane/io_group_prototype.zig)（Task 6）用 `std.Io.Group` + cancel 表达控制面低频 timer/health/shutdown；**数据面禁用 Future**（`data_plane_no_future` 约束）。当前为原型，独立于热路径。

## 8. 守恒不变式（Conservation）

连接与描述符生命周期全程守恒：`alloc == close == destroy`。相关实现与测试：
- detached TX ledger（[src/io/detached_tx_ledger.zig](../../src/io/detached_tx_ledger.zig)）
- buffer lease / lease_state（[src/io/buffer_lease.zig](../../src/io/buffer_lease.zig)）
- 测试：`lease_accounting_test.zig`、`detached_tx_ledger_test.zig`、`detached_tx_lifecycle_test.zig`

所有权类型关系图见 [07 runtime datapath](07-runtime-datapath.md)（PacketBuf → lease → completion → envelope → detached ledger）。

## 编写依据

- 三域边界对照 [src/lib.zig](../../src/lib.zig) 头注释、[04 architecture](04-architecture.md) §3-§5、[README.md](../../README.md) §架构
- BackendOps 字段表逐项对照 [src/backend/trait.zig](../../src/backend/trait.zig) 源码
- driveEngine 流程对照 [src/runtime/worker/worker_loop.zig](../../src/runtime/worker/worker_loop.zig)（66-171 行）
- 拓扑/扩展规则对照 [04 architecture](04-architecture.md) §4 与 `bootstrap.zig`/`topology.zig` 存在性

---

[← 03 构建·测试·门禁](03-build-test-gates.md) · [Wiki 首页](Home.md) · [05 后端：AF_XDP →](05-backend-af-xdp.md)
