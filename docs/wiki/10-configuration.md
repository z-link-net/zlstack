# 10 配置体系

> zlstack 配置 = **TOML 文件**（默认 `zlstack.toml`）+ **环境变量**（`ZLSTACK_` 前缀，优先级更高）+ **代码默认值**。
> `Config` 本体位于 [src/config_types.zig](../../src/config_types.zig)（纯数据类型），[src/config.zig](../../src/config.zig) 仅 re-export（`pub const Config = config_types.Config;`）并保留解析/加载逻辑。
> 权威全量字段表见 [docs/CONFIG_REFERENCE.md](../CONFIG_REFERENCE.md)（由脚本从 `Config` 结构体自动生成）；
> **逐参数的默认值/合法值/调优说明**见 [21 配置参数逐项详解](21-config-parameters-guide.md)；本页为导航与要点。

## 1. 加载顺序（`config.load`）

[src/config.zig](../../src/config.zig) 的 `load()` 顺序：

1. `Config{}` 代码默认值
2. `loadTomlFile()` —— 读 `ZLSTACK_CONFIG_FILE` 指定的文件，缺省用 `zlstack.toml`；**显式指定但不存在**且 `fail_fast` 时退出
3. `applyEnvFieldOverrides()` —— `ZLSTACK_<字段大写>` 环境变量覆盖（**env > TOML**）
4. `applyDefaultsValidation()` —— 校验与箝位（如 `max_apps` 限制 1..16）
5. 同步运行时可变字段（`rt_max_tcp_conn`、`rt_tcp_msl_ms`），写入全局 `global`

> 测试构建（`builtin.is_test`）走 `applyTestEnvOverrides` 直接返回，不读 TOML。

## 2. TOML 节与承接结构体

配置节与承接结构如下：

**规模口径**（2026-12-31 机器生成核对）：[docs/CONFIG_REFERENCE.md](../CONFIG_REFERENCE.md) 共 **276** 个 `Config` 字段（2026-12-11 曾为 177）；新增 Shard-Direct 唤醒/调度/RX 预算字段，并删除 `shard_direct_enabled`、`lent_async_tx`。发行版 [zlstack.toml](../../zlstack.toml) 的键集合随字段增减变化，部署时以该模板与 `CONFIG_REFERENCE.md` 为准。

| 节 | 承接结构体 | 说明 |
|----|-----------|------|
| `[global]` | `TomlConfig.Global` | 主配置节，字段最全 |
| `[debug]` | `TomlConfig.Debug` | debug/pcap/prometheus_* |
| `[network]` `[mem]` `[af_xdp]` `[dpdk]` `[zlink]` `[ipc]` | 同名结构体 | 分领域配置 |
| `[queues]` `[apps]` | `QueueConfig` / `AppConfig` 数组 | 表数组 |
| `[topology]` | 无（脚本消费） | 仅供 `scripts/ops/start_af_xdp.sh` awk 读取 |

**未知键校验**：默认对未知键打印 `config: unknown TOML key '<section>.<key>' has no effect` 告警；`ZLSTACK_CONFIG_STRICT=1` 时任一未知键返回 `error.UnknownConfigKey`，配合 `ZLSTACK_FAIL_FAST=true` 即 fail-closed。校验委托 [src/config/toml_validate.zig](../../src/config/toml_validate.zig)。

## 3. 核心配置项（高频）

以下默认值取自 [src/config_types.zig](../../src/config_types.zig)（注意区分 TOML 键名与内部字段名 `af_xdp_*`）：

| 概念 | 内部字段 | 默认 | 备注 |
|------|----------|------|------|
| 后端 | `backend` | `af_xdp`（`is_test` 时 `tap`） | `tap`/`af_xdp`/`dpdk`；运行时由配置文件 `[network] backend` 选择。请求的后端必须已编入当前二进制（tap/af_xdp 恒编入，dpdk 仅 `-Dbackend=dpdk`），否则启动 fail-closed 退出 |
| worker 数 | `workers` | `1` | 运行时按 `max(workers, queue_count)+max_apps` 扩展 |
| App 槽位 | `max_apps` | `4` | 范围 `1..=16`（`max_apps_limit`） |
| 处理 worker | `processing_workers` | `0`（auto） | 决定拓扑选择；many_to_many 须 `> queue_count×rx_workers_per_queue` |
| 每队列 RX worker | `rx_workers_per_queue` | `1` | Layer 1 |
| 零拷贝 | `zero_copy` | `true` | XDP_ZEROCOPY |
| typed RX 零拷贝 | `typed_rx_zero_copy` | `true` | |
| TX 零拷贝模式 | `tx_zero_copy_mode` | `.auto` | |
| AF_XDP 队列数 | `af_xdp_queue_count` | `1` | |
| AF_XDP 网卡 | `af_xdp_iface` | `null` | 如 `ens16f0` |
| 软件 RSS | `af_xdp_software_rss` | `true` | 对称流哈希 |
| UMEM 大小 | `af_xdp_umem_bytes` | `64 MiB` | TOML 键 `[mem].umem_size_mb`（MB 口径）/ `[af_xdp].umem_bytes`（字节口径） |
| RX/TX ring | `af_xdp_rx_entries`/`tx_entries` | `2048` | |
| DPDK 队列数 | `dpdk_queue_count` | `1` | |
| IPC 路径 | `ipc_path` | `/var/run/zlstack.sock` | 与 zlcore `ZLSTACK_IPC_PATH` 一致 |
| 管理面路径 | `mgmt_path` | `/var/run/zlstack-mgmt.sock` | |
| 调试诊断路径 | `diag_path` | `/tmp/zlstack.diag` | |
| AF_XDP 失败原因路径 | `af_xdp_fail_reason_path` | `null`（生效默认 `/tmp/af_xdp_fail_reason.txt`） | TOML > env > 默认，见 [05](05-backend-af-xdp.md) §9 |
| Shard-Direct pending 退避 | `shard_direct_pending_retry_us` | `50` | 微秒；0 按 1us 处理 |
| TX 单轮预算 | `tx_submit_budget` / `tx_submit_budget_bytes` / `tx_submit_budget_time_us` | `256` / `256 KiB` / `200` | Shard-Direct copy TX 单轮数量/字节/时间预算（0 表示不额外限制） |
| per-App DRR | `app_tx_quantum_bytes` / `app_tx_deficit_cap_bytes` / `app_tx_max_burst_bytes` | `4096` / `16384` / `8192` | Typed TX 公平调度 |
| RX 属主命令预算 | `rx_owner_command_budget` | `64` | 单轮命令数量预算，耗尽保留 pending 下一轮继续 |
| pull-only RX 退避 | `rx_pull_short_idle_us` / `rx_pull_deep_idle_ms` | `250` / `1` | AppShard 无 RX 数据时的定时退避 |
| TCP 纯 ACK 抑制 | `tcp_defer_pure_ack` | `false` | 跳过“TX 环空即立即纯 ACK”启发式，映射 zlink `tcp.defer_pure_ack`；延迟 ACK 上限由 zlink `tcp.delayed_ack_timeout_ms` 默认 40ms 控制 |
| 空闲/探针 | `worker_idle_medium_rounds` / `worker_idle_deep_rounds` / `app_shard_engine_probe_interval_rounds` | `16` / `64` / `8` | App worker 空闲退避与 AppShard engine 探针周期 |
| AF_XDP 轮询调度 | `af_xdp_sched_yield_{enabled,quiet_streak,quiet_interval,active_interval}`、`af_xdp_napi_kick_{interval_rounds,min_interval_us}`、`af_xdp_idle_wakeup_interval_us` | 见 `CONFIG_REFERENCE.md` | 原硬编码阈值配置化（yield 档位/间隔、NAPI kick 间隔、阻塞态安全网唤醒） |

> 已移除：`shard_direct_enabled`（旧环境变量 `ZLSTACK_SHARD_DIRECT`）与 `lent_async_tx`
> （`ZLSTACK_LENT_TX_ASYNC`）——Shard-Direct 自 2026-12-31 起是唯一数据面，不再有开关或旧路径回退。
> 留旧键只会触发未知键告警（`ZLSTACK_CONFIG_STRICT=1` 时拒绝启动）。

## 4. 环境变量（常用）

以下来自 `config.zig` 的环境变量读取：

| 环境变量 | 默认 | 说明 |
|----------|------|------|
| `ZLSTACK_ENABLED` | `true` | 是否启用协议栈 |
| `ZLSTACK_BACKEND` | `af_xdp` | 运行期后端选择（权威） |
| `ZLSTACK_WORKERS` | `1` | worker 数 |
| `ZLSTACK_MAX_APPS` | `4` | App 槽位（1..16） |
| `ZLSTACK_ZERO_COPY` | `true` | 零拷贝 |
| `ZLSTACK_AFFINITY` | `flow_hash` | CPU 亲和模式（none/flow_hash/core_local） |
| `ZLSTACK_FAIL_FAST` | `true` | 启动失败即退出 |
| `ZLSTACK_CONFIG_FILE` | `zlstack.toml` | 配置文件路径 |
| `ZLSTACK_CONFIG_STRICT` | 关 | 未知键 fail-closed |
| `ZLSTACK_IPC_PATH` | `/var/run/zlstack.sock` | 控制面路径 |
| `ZLSTACK_DIAG_PATH` | `/tmp/zlstack.diag` | 诊断输出 |
| `ZLSTACK_ENABLE_AF_XDP` | — | `0` 时禁用 AF_XDP（TAP 联调用） |
| `ZLSTACK_RX_SPSC_CAPACITY` | — | 每条 AppShard RX SPSC lane 的容量 |
| `ZLSTACK_FLOW_TABLE_CAPACITY` | — | flow 表容量 |
| `ZLSTACK_APP_TX_MAILBOX_CAPACITY` / `ZLSTACK_LENT_TX_MAILBOX_CAPACITY` | — | 邮箱容量 |
| `ZLSTACK_DAEMON` | daemon 自带置 `1` | 标识守护进程模式 |
| `ZLSTACK_XDP_FAIL_REASON_FILE` | — | AF_XDP 失败原因落盘路径；仅在 `[global].af_xdp_fail_reason_path` 未设置时生效 |
| `ZLSTACK_SHM_FWD_BUDGET` | `512` | SHM 单轮转发预算；进程内首次读取后原子缓存，`0`/非法值回落 `512` |
| `ZLSTACK_DISABLE_BULK_FREE` | — | `1` 时 DPDK 后端回退逐包回收（默认批量回收） |

## 5. 分级内存预设档（`configs/`）

为避免低内存环境沿用默认大内存参数导致 OOM 或大页分配失败，[configs/](../../configs/README.md) 提供了 5 档开箱即用的配置模板：

| 配置文件 | 适用内存 | 目标并发 | 队列 / 分片 | 每分片 `max_tcp_conn` | 总 UMEM | 实测总内存（空载 / 5k 负载） |
|---|---|---|---|---|---|---|
| [zlstack-5k-min.toml](../../configs/zlstack-5k-min.toml) | ≥ 512 MB（1G 机器推荐） | 5,000 | 1 队列 / 1 分片 | 8,192 | 32 MB | 300.3 MB / 406.2 MB |
| [zlstack-2g.toml](../../configs/zlstack-2g.toml) | 2 GB | 5,000 ~ 10,000 | 2 队列 / 2 分片 | 8,192（共 16,384） | 128 MB | 502.3 MB / 619.2 MB |
| [zlstack-4g.toml](../../configs/zlstack-4g.toml) | 4 GB | 10,000 ~ 20,000 | 2 队列 / 2 分片 | 16,384（共 32,768） | 256 MB | 812.7 MB / — |
| [zlstack-8g.toml](../../configs/zlstack-8g.toml) | 8 GB | 30,000 ~ 50,000 | 4 队列 / 4 分片 | 16,384（共 65,536） | 512 MB | — |
| [zlstack-16g.toml](../../configs/zlstack-16g.toml) | 16 GB+ | 50,000 ~ 100,000+ | 4 队列 / 4 分片 | 16,384（共 65,536） | 1024 MB | — |

## 6. 运行时动态调参（`sysctl`）与需重启参数

`zlstackd` 管理面 UDS（[mgmt_server.zig](../../src/observability/mgmt_server.zig)）与 `zlstack-cli sysctl` 支持类似 Linux `sysctl` 的分级参数管理（运行期改动仅对当前进程生效，重启后回到 TOML/env 配置）：

| 类别 | 参数键 | 运行期行为 |
|---|---|---|
| `[runtime]` | `log.level` | 在线调整日志级别（`err` / `warn` / `info` / `debug`） |
| `[runtime]` | `log.level`、`zlink.max_tcp_conn`（仅缩容）、`zlink.tcp_msl_ms`、`stats.sample_interval_ms`、`stats.idle_sleep_us`、`stats.heap_trim_interval_ms`、`zlink.flow_ctrl_enabled`、`zlink.flow_ctrl_sample_interval_ms`、`global.reclaim_gc_budget`、`global.reclaim_gc_scan_limit`、`global.reclaim_terminal_timeout_ms`、`global.reclaim_closed_force_timeout_ms`、`global.time_wait_reclaim_timeout_ms`、`global.ingress_pressure_idle_ms`、`global.ingress_pressure_expire_budget`、`global.cid_route_idle_ms`、`global.cid_route_expire_budget` | 热路径经 `Config.rt_*` 原子镜像读取，`sysctl set` 立即生效（范围校验失败拒绝） |
| `[runtime]` | `zlink.max_tcp_conn` | 支持在线**缩容**（`1..=当前值`）；扩容受启动期预分配会话表限制需重启 |
| `[restart_required]` | `net.backend`、`net.interface`、`global.workers`、`global.app_shard_count`、`global.rx_spsc_capacity`、`mem.umem_size_mb`、`af_xdp.queue_count`、`af_xdp.rx_entries`、`af_xdp.tx_entries`、`af_xdp.fill_entries`、`af_xdp.comp_entries`、`af_xdp.lend_chunks`、`af_xdp.hugepages`、`zlink.max_rx_frames_per_conn`、`zlink.pool_size_2048` | 只读回显；在线 `set` 会被安全拒绝并提示需重启 daemon |

## 7. 可观测性配置

| TOML 键 | 默认 | 说明 |
|---------|------|------|
| `prometheus_enabled` | `true` | `/metrics` 导出 |
| `prometheus_bind` | `127.0.0.1` | 仅回环；设 `0.0.0.0` 才对外（无鉴权，慎用） |
| `prometheus_port` | `9100` | 占用即失败，不漂移 |
| `mgmt_path` | `/var/run/zlstack-mgmt.sock` | 管理面 UDS |

## 8. 配置项根因与全量表

- **逐参数详解**：[21 配置参数逐项详解](21-config-parameters-guide.md)（按 TOML 节组织：默认值、合法取值、覆盖关系、校验箝位、调优建议）
- 参数说明：[配置参数指南](21-config-parameters-guide.md)
- 全量字段：[docs/CONFIG_REFERENCE.md](../CONFIG_REFERENCE.md)，由 [scripts/lib/gen_config_reference.py](../../scripts/lib/gen_config_reference.py) 从 `Config` 自动生成；`--check` 校验过期（CI 用）
- `[global].optimize` 由 `scripts/lib/build_common.sh` 按 env > TOML > ReleaseFast 解析（部署脚本专用键，白名单不告警）

## 编写依据

- 加载顺序对照 [src/config.zig](../../src/config.zig) `load`/`loadTomlFile`/`applyEnvFieldOverrides`
- `Config` 字段默认值逐项对照 [src/config_types.zig](../../src/config_types.zig)（`workers=1`、`max_apps=4`、`zero_copy=true`、`af_xdp_software_rss=true`、`af_xdp_queue_count=1` 等）
- 节/键与安全提示对照 `src/config_types.zig`、`src/config.zig` 与 [zlstack.toml](../../zlstack.toml)
- 新增环境变量对照 `src/ipc/uds/shm_forward.zig`（`ZLSTACK_SHM_FWD_BUDGET`）、`src/backend/dpdk/packet_bridge.zig`（`ZLSTACK_DISABLE_BULK_FREE`）、`src/backend/af_xdp/real_mode_helpers.zig`（`ZLSTACK_XDP_FAIL_REASON_FILE`）

---

[← 09 IPC 控制面与 SHM 数据面](09-ipc-uds-shm.md) · [Wiki 首页](Home.md) · [11 可观测性 →](11-observability.md) · [21 配置参数逐项详解 →](21-config-parameters-guide.md)
