# 11 可观测性

> zlstack 的可观测性分三面：**统计/计数器**（内存聚合）、**trace 事件**（可选环形缓冲 + SHM reader 线程）、**管理面 JSON / Prometheus**（UDS / TCP 对外）。
> 实现于 [src/observability/](../../src/observability/)（22 文件、10,395 行，2026-12-31 实测）。

## 1. 模块全景

| 文件 | 职责 |
|------|------|
| `stats.zig` | 统计门面，re-export `stats_aggregate` 的 `Stats`/`StatsSnapshot` 与全局实例 |
| `stats_aggregate.zig` | 聚合统计实现（`globalStats`、`globalStageStats`、`globalZlinkProbe`、`globalBatchStats`、`reset`） |
| `stats_reader.zig` | `zlstat-bin` CLI：读取统计并打印（首行 `format_version=1`） |
| `stage_stats.zig` / `batch_stats.zig` | 分段/批处理统计 |
| `pipeline_counters.zig` / `execution_path_counters.zig` | 流水线/执行路径计数 |
| `capacity_model.zig` | 容量模型（`capacity-json` 视图） |
| `zlink_probe.zig` | zlink 引擎探针 |
| `trace.zig` | trace 事件环形缓冲（可选构建） |
| `sampler.zig` | 周期采样器（`Sampler`，可挂 `std.Io.Group`） |
| `mgmt_server.zig` | 管理面 UDS 服务 + Prometheus HTTP + JSON 视图渲染 |
| `mgmt_writer.zig` | JSON/Prometheus 文本渲染（`json_schema_version`） |
| `mgmt_api.zig` | 5 行门面，re-export `server.start/stop` 与 `SocketSnapshot` |
| `debug_export.zig` | 调试快照导出 |
| `tap_mirror.zig` | TAP 镜像捕获 |

## 2. 管理面 UDS（默认 `/var/run/zlstack-mgmt.sock`）

[mgmt_server.zig](../../src/observability/mgmt_server.zig) 接收**单行文本命令**，按顶层动词分三组：`show <子命令>`（视图）、`log set-level <err|warn|info|debug>`（动态日志级别）、`mirror <status|on|off>`（TAP 镜像）。JSON 视图为单行 NDJSON；flow/queue/batch/wakeup/drop/stage/tx/pipeline/capacity/all 系列根对象带 `schema_version`，`app-runtime-json` / `io-plane-json` 为裸对象。

| 命令 | 输出 | 主要字段 |
|------|------|----------|
| `show flow-json` | `{"view":"flow"}` | `ingress_packets` `processing_packets` `egress_packets` `dropped_packets` |
| `show queue-json` | `{"view":"queue"}` | `rx/tx/fill/completion/mirror/free_ring_occupancy` + 各 `*_capacity` |
| `show batch-json` | `{"view":"batch"}` | `avg_batch` `p95_batch` `max_batch` `samples` |
| `show wakeup-json` | `{"view":"wakeup"}` | `poll_calls` `poll_wake_count` `empty_wakeup_count` `futex_wake_count` |
| `show drop-json` | `{"view":"drop"}` | `drop_total` `rx_drop` `tx_drop` `errors` `event_queue_depth` `event_queue_drop` `rx_queue_drop` |
| `show stage-json` / `tx-json` / `pipeline-json` / `capacity-json` | 同名 view | 分段耗时与预算、TX、流水线阶段、容量模型 |
| `show app-runtime[-json]` | 文本表 / `{"app_runtime_count":..,"app_runtimes":[..]}`（无 `schema_version`） | App 槽位、端口、flow、SPSC 深度、worker 分段耗时 |
| `show io-plane[-json]` | 文本表 / `{"running":..,"physical_owners":[..]}`（无 `schema_version`） | QueueOwner / IO 面计数 |
| `show all-json` | `{"view":"all","data":{...}}` | 固定包含 `flow` `queue` `batch` `drop` `tx` `pipeline` `capacity` 七个子视图（每个子对象也带 `schema_version`） |
| `show stats` / `show trace` | 纯文本 `k=v` | 全局计数器 / trace 计数 |
| `show info` | 纯文本 `k=v` | 版本 / mgmt schema / backend / worker / shard / 连接数 / pressure / detached |
| `show workers` / `sw`、`show latency` / `lat` | 纯文本表 | 每 shard 负载与 RX/TX；分段延迟分位 |
| `show fd` / `show listeners` / `show sockets`（别名 `show ss [tag]`） | 纯文本 | fd 水位、监听器状态表、连接表（可按 tag 过滤） |
| `show metrics` / `show prometheus` | Prometheus 文本 | 与 TCP 端点同一份指标 |
| `show mirror` / `mirror status` | 纯文本 `k=v` | TAP 镜像开关与计数 |

无 runtime（尚未有 App 注册）时仍可用：`show stats|trace|fd|flow|queue|batch|wakeup` 及其 `-json` 变体，以及 `prometheus`/`metrics`（`isRuntimeFreeSubcommand`）。

```bash
printf 'show all-json\n' | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
# {"schema_version":1,"view":"all","data":{...}}
printf 'show flow-json\n' | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
# {"schema_version":1,"view":"flow","ingress_packets":...,"processing_packets":...,"egress_packets":...,"dropped_packets":...}
```

**schema 版本**：`mgmt_writer.json_schema_version = 1`（第 534 行）。字段增删/改名必须递增；消费方（`zlstat-bin`、外部采集）先校验 `schema_version` 再解析。`zlstat-bin` 文本首行 `format_version=1`，规则同上。

### 2.1 `proc_path` 伪文件

daemon 周期性把同一份渲染结果写入 `{proc_path}/<name>`。2026-12-06 新增 `contract` 文件（17 个之一）：

```text
schema=zlstack.contract-proc/v1
abi_version=0.1.0
pool_layout_version=7
mgmt_version=1
shm_control_version=1
layout_hash=10807942269617648500
app_ipc_path=/var/run/zlstack.sock
mgmt_path=/var/run/zlstack-mgmt.sock
proc_path=/var/run/zlstack/
state=idle|active
app_count=...
accept_batch_max=64
close_batch_max=32
max_record_bytes=1024
```

用途：排障时先确认 daemon/app 看到的路径、版本轴和 `layout_hash` 是否一致，再判断是 Idle Mode 还是配置漂移。per-app negotiated caps 仍看 `app-runtime`。

## 3. Prometheus

- 由 `mgmt_server` 在同一 UDS 服务内启动独立 TCP 监听：`cfg.prometheus_bind:cfg.prometheus_port`（默认 `127.0.0.1:9100`）
- HTTP 端点：`GET /metrics`（`GET /` 等价，返回 Prometheus 文本）、`GET /healthz` / `GET /readyz`（返回 `OK`），其余路径 404
- UDS 侧 `show metrics` / `show prometheus` 返回同一份文本，无需 TCP
- 指标统一 `zlstack_` 前缀：`flow_*`、`queue_*_occupancy`、`batch_*`、`drop_*`、`mirror_*`
- 监听失败仅告警跳过（不致命）；端口占用不漂移（见 [10 configuration](10-configuration.md)）
- **安全**：`prometheus_bind` 默认仅回环；设 `0.0.0.0` 会无鉴权暴露连接/端口统计，仅在可信网络使用

## 4. trace 事件

[trace.zig](../../src/observability/trace.zig)：

- 构建开关：`build_options.enable_trace`（`-Dtrace`，Debug 默认开）
- `EventType` 共 24 种（`EVENT_TYPE_COUNT` 由枚举推导），值即 u8 序号：

| 值 | 事件 | 值 | 事件 |
|---:|---|---:|---|
| 0 | `rx_packet` | 12 | `tx_agg_pop` |
| 1 | `dispatch` | 13 | `wakeup` |
| 2 | `queue_push` | 14 | `drop` |
| 3 | `queue_pop` | 15 | `poll` |
| 4 | `conn_accept` | 16 | `advance` |
| 5 | `conn_close` | 17 | `route_match` |
| 6 | `conn_error` | 18 | `handler_begin` |
| 7 | `http_begin` | 19 | `handler_end` |
| 8 | `http_end` | 20 | `response_create` |
| 9 | `tx_push` | 21 | `send_attempt` |
| 10 | `tx_send` | 22 | `send_wouldblock` |
| 11 | `tx_agg_push` | 23 | `send_error` |

> 17-23 为 pipeline v2 中间事件；`TraceEvent = { conn_id, timestamp_ns, worker_id, cpu_id, event_type, extra }`。

- `RING_SIZE = 16384` 环形缓冲；写满丢事件并计数；`TraceMetrics` / `TraceRates` 派生指标
- 守护进程启动时 `trace.initShm()` + `trace.start()` 起 reader 线程（[src/main.zig](../../src/main.zig)），失败仅告警

## 5. 采样与调试

- `Sampler`（[sampler.zig](../../src/observability/sampler.zig)）：按 `interval_ms` 周期采样 `StatsSnapshot`，可 `startOnIoGroup` 挂控制面 `std.Io.Group`
- `debug_export.zig`：调试快照导出（`debugRuntime`/`debugConn` 等 API 的数据源）
- `zlstat-bin`：命令行读取统计（`zig build` 默认产物）
- AF_XDP 启动失败原因文件：默认 `/tmp/af_xdp_fail_reason.txt`，可经 `[global].af_xdp_fail_reason_path` 或 `ZLSTACK_XDP_FAIL_REASON_FILE` 覆盖（见 [05](05-backend-af-xdp.md) §9）；daemon 启动失败后先查该文件

## 6. 关键统计字段

`StatsSnapshot` 至少含：`active_backend`、`worker_count`（[04 architecture](04-architecture.md) §6）及计数器 `rx_packets`/`tx_packets`/`dropped`/stage 计数。分段预算超限计数 `advance_time_budget_exceeded` 见 [worker_loop.zig](../../src/runtime/worker/worker_loop.zig)。

## 编写依据

- 文件/职责对照 `ls src/observability/`（22 文件，2026-12-31 实测）与各文件 `pub fn`/`pub const`
- 视图字段对照 [mgmt_writer.zig](../../src/observability/mgmt_writer.zig) 格式串（534-810 行）与 [mgmt_server.zig](../../src/observability/mgmt_server.zig) 分发分支（497-736 行 routeShow/routeLog/routeMirror；165-200 行 HTTP 分支）
- 无 runtime 可用子命令对照 `isRuntimeFreeSubcommand`（[mgmt_server.zig](../../src/observability/mgmt_server.zig) 204-216 行）
- trace 事件枚举逐项对照 [trace.zig](../../src/observability/trace.zig) `EventType`（8-34 行，24 项）、`RING_SIZE=16384`（第 48 行）
- Prometheus 对照 [08 abi app integration](08-abi-app-integration.md) §6、[10 configuration](10-configuration.md) §可观测性与管理面

---

[← 10 配置体系](10-configuration.md) · [Wiki 首页](Home.md) · [12 性能与压测 →](12-performance.md)
