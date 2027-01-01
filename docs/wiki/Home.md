# zlstack Wiki 首页

> zlstack 是 z-link-net 项目的**用户态网络栈守护进程（zlstackd）**：
> 像内核协议栈一样作为用户态常驻服务运行，多应用经 UDS 控制面注册、SHM 数据面收发，
> 底层由 [zlink](../../../zlink/) 纯协议引擎驱动，经 TAP / AF_XDP / DPDK 三种后端访问网卡。
>
> 本 Wiki 基于当期源码（CURRENT，2026-12-31 源码核查）撰写；所有量化数据均来自源码实测，与代码冲突时以代码为准。
> 深度专题文档见 [Home](Home.md) 权威索引。

## 项目定位

- **是**用户态网络栈运行时 —— 持有 NIC queue / XSK / UMEM，运行事件循环，管理全局连接状态
- **是**多 App 平台 —— 单一 daemon 服务多个用户态应用（如 [zlwebserver](../../../zlwebserver/)），按端口/五元组路由，App 间隔离不连坐
- **不是**协议引擎 —— TCP/UDP 状态机由 [zlink](../../../zlink/) 负责（zlink 不持有 I/O 资源）
- **不是** ABI 定义方 —— 跨进程契约唯一归属 [zlstack-abi](../../../zlstack-abi/)；zlstack 依赖实现它

## 核心事实速览（源码实测）

| 维度 | 数据 | 依据 |
|------|------|------|
| 源码规模 | `src/` 共 369 个 `.zig` 文件、109,105 行 | 实测统计 2026-12-31 |
| 最大子系统 | `runtime/` 127 文件 39,249 行 | 同上 |
| 文档规模 | `docs/wiki/` 共 22 页（01-21 + Home） | 同上 |
| 后端 | 3 种：TAP / AF_XDP / DPDK（`BackendKind` 枚举） | [src/config/backend_config.zig](../../src/config/backend_config.zig) |
| Zig API | `zig_api.zig` 含 15 个 `pub fn` | [src/abi/zig_api.zig](../../src/abi/zig_api.zig) |
| C ABI 导出 | `zl_*` 16 个 + `zstack_*` 26 个导出符号 | [c_api.zig](../../src/abi/c_api.zig) / [zstack_exports.zig](../../src/abi/zstack_exports.zig) |
| IPC 消息类型 | 18 种 `IpcMsgType`（1..18，19 空缺：register_app … get_dns_config / bind_udp_auto / shard_direct_attach） | [zlstack-abi ipc.zig](../../../zlstack-abi/src/ipc.zig) |
| 构建产物 | `libzlstack`（库）+ `zlstackd` + `dpdk_connectivity_check` + `zlstat-bin` + 7 个可选 bench | [build.zig](../../build.zig) |
| 运维/压测脚本 | `scripts/` 下 94 个 `.sh`/`.py` | 实测统计 |
| 测试声明 | `src/` 顶层 946 个命名 `test` + 5 个匿名块（共 951） | 实测统计 2026-12-31 |
| 测试文件 | `src/tests/` 下 34 个 `*_test.zig` + unit/smoke/integration 入口 + support 夹具（48 文件 16,190 行） | 同上 |
| 双机基准记录 | 4-App 横向扩展 72,794 QPS；50k 并发 0 泄漏自愈（记录值，随环境变化） | dual-host-benchmark.md（`docs/dual-host-benchmark.md` 当前工作树缺失；摘要见 [12 性能](12-performance.md)） |

## 2026-12 新增能力

| 能力 | 要点 | 详见 |
|------|------|------|
| Shard-Direct 唯一数据面 | 独立 `ZLSD` v1 region（`shard_direct_attach` IPC 18）；per-(worker,shard) `app_tx_submit`/`app_result_release` SPSC lane；注册强制 ABI v5 + `NEG_CAP_SHARD_DIRECT`；删除 `shard_direct_enabled`/`lent_async_tx` 与 `tx_drain*` | [09](09-ipc-uds-shm.md) §5.1、[07](07-runtime-datapath.md) §4 |
| RX pull-only SPSC | 删除 `rx_spsc` 开关、`rx_handoff`、`runtime_rx_mailbox`；AppShard 主动拉取 typed RX，`rx_pull_short_idle_us=250`/`rx_pull_deep_idle_ms=1` | [07](07-runtime-datapath.md) §4 |
| 公平调度与预算 | per-App 字节 DRR（`app_tx_quantum_bytes=4096`/`app_tx_deficit_cap_bytes=16384`/`app_tx_max_burst_bytes=8192`）、`rx_owner_command_budget=64`、`shard_direct_pending_retry_us=50` | [10](10-configuration.md) §3 |
| 热路径参数化 | AF_XDP `sched_yield_*`/`napi_kick_*`/`idle_wakeup_interval_us` 与 worker 空闲/探针档位改为 Config 字段（`CONFIG_REFERENCE.md` 276 字段） | [21](21-config-parameters-guide.md) |
| AF_XDP 失败原因落盘 | `[global].af_xdp_fail_reason_path`，默认 `/tmp/af_xdp_fail_reason.txt`；配置值（TOML 或 `ZLSTACK_AF_XDP_FAIL_REASON_PATH`）> `ZLSTACK_XDP_FAIL_REASON_FILE` > 默认 | [05 AF_XDP](05-backend-af-xdp.md) §9、[10 配置](10-configuration.md) |
| SHM 单轮转发预算 | 环境变量 `ZLSTACK_SHM_FWD_BUDGET`，默认 512；进程内首次读取后原子缓存 | [09 IPC 与 SHM](09-ipc-uds-shm.md)、[21 参数详解](21-config-parameters-guide.md) §13 |
| DPDK 批量回收 | `rte_pktmbuf_free_bulk` + `packet_free_hook`，按 `free_cb` 分组批量释放；`ZLSTACK_DISABLE_BULK_FREE=1` 回退逐包回收 | [06 TAP 与 DPDK](06-backend-tap-dpdk.md) §2.5 |
| DPDK 启动参数覆盖 | `scripts/ops/start_dpdk.sh` 支持 `DPDK_QUEUES` 与 `APP_WORKERS` 覆盖 | [06 TAP 与 DPDK](06-backend-tap-dpdk.md) §2.6 |
| 默认配置常量集中 | 默认配置常量集中定义，减少硬编码漂移 | [10 配置体系](10-configuration.md)、[20 开发指南](20-development-guide.md) |

## 我该读哪一页？

| 我想…… | 去读 |
|--------|------|
| 了解项目全貌、架构边界与目录地图 | [01 项目总览](01-overview.md) |
| 从零编译、跑测试、过门禁 | [02 快速上手](02-quickstart.md) |
| 查全部构建目标与 `-D` 选项 | [03 构建·测试·门禁](03-build-test-gates.md) |
| 理解三域所有权 / Global IO Plane / App Runtime | [04 核心架构](04-architecture.md) |
| 深入 AF_XDP 零拷贝数据面 | [05 后端：AF_XDP](05-backend-af-xdp.md) |
| 了解 TAP 与 DPDK 后端现状 | [06 后端：TAP 与 DPDK](06-backend-tap-dpdk.md) |
| 理解 worker / AppShard / lane / 拓扑调度 | [07 运行时与数据路径](07-runtime-datapath.md) |
| 查 Zig API / C ABI / 管理面接口 | [08 ABI 与应用集成](08-abi-app-integration.md) |
| 查 UDS 控制面 18 种消息（1..18，19 空缺）与 SHM 数据面 | [09 IPC 控制面与 SHM 数据面](09-ipc-uds-shm.md) |
| 查配置项、加载顺序、默认值 | [10 配置体系](10-configuration.md) |
| 逐项查 TOML 可调参数的默认值/合法值/调优建议 | [21 配置参数逐项详解](21-config-parameters-guide.md) |
| 了解统计 / trace / 管理面 JSON 视图 | [11 可观测性](11-observability.md) |
| 查性能数据口径与调优路线 | [12 性能与压测](12-performance.md) |
| 部署、排障、Oncall | [13 运维与故障排查](13-operations-runbook.md) |
| 查测试清单与已知限制 | [14 测试体系与已知限制](14-testing-and-limitations.md) |
| 按文件找代码、查术语 | [15 源码地图与术语表](15-source-map-glossary.md) |
| 把现有 POSIX socket/epoll 应用迁过来 | [16 从 POSIX 迁移](16-posix-migration.md) |
| 深入 zlink L2-L4 协议引擎（TCP/UDP/IP/BBR） | [17 zlink 协议引擎深度](17-zlink-protocol-engine.md) |
| 查 TLS/国密/后量子加密能力 | [18 安全与 TLS 加密](18-security-tls-crypto.md) |
| 了解 zlstack 与全栈生态项目关系 | [19 生态项目概览](19-ecosystem-projects.md) |
| 查不可破坏约束、编码规范、提交清单 | [20 开发指南与贡献规范](20-development-guide.md) |

## 推荐阅读路线

| 路线 | 顺序 | 适合 |
|------|------|------|
| 新人上手 | 01 → 02 → 04 → 07 | 先建立域边界与数据流心智模型，再动手编译运行 |
| 应用接入 | 08 → 16 → 09 → 10 | 先定 API/事件语义与 IPC 契约，再接配置与示例 |
| 后端与性能 | 05 → 06 → 12 → 03 | 先看 AF_XDP 零拷贝细节，再用压测口径验证调优 |
| 运维排障 | 13 → 11 → 10 → 21 → 14 | 先按 runbook 定位，再用观测视图/配置机制/参数详解/限制交叉确认 |
| 协议与安全 | 17 → 18 → 19 | 深入协议引擎与加密能力，了解全栈生态关系 |
| 开发贡献 | 20 → 14 → 03 → 15 | 先读约束清单与提交规范，再查测试与源码地图 |

## 30 秒心智模型

```
App A / App B / ... App N          （zlwebserver、自定义应用，经 zlstack-sdk / zlcore 链接）
        │  UDS 控制面(register/bind/accept/send/close)  +  SHM 数据面(RX/TX ring、eventfd 回投)
        ▼
┌────────────── zlstackd（本仓库）──────────────┐
│ UDS 控制面 → Global IO Plane(QueueOwner:      │
│ poll/route/TX/CQ/reclaim) → App Runtime       │
│ (每 App 独立 Engine/AppShard/SHM Pool)        │
│              │ backend trait                  │
│         TAP ─┼─ AF_XDP ─┼─ DPDK               │
└──────────────┼──────────┼─────────────────────┘
               ▼          ▼
          zlink 协议引擎（TCP/UDP 状态机，纯计算无 I/O）
```

- **单 owner 收敛**：物理 I/O（QueueOwner）/ 协议处理（AppShard）/ 进程边界（UDS+SHM）三域职责分离
- **守恒可验证**：连接与描述符生命周期 `alloc == close == destroy`，fail-closed 门禁兜底

## 相关仓库

| 仓库 | 与 zlstack 的关系 |
|------|-------------------|
| [zlink](../../../zlink/) | 协议引擎依赖（`build.zig.zon` 本地路径依赖 `../zlink`） |
| [zlstack-abi](../../../zlstack-abi/) | 唯一 ABI 契约（IPC 消息、SHM 布局、错误码枚举） |
| [zlcore](../../../zlcore/) | 运行时基座，zlstack 为其 backend 之一（经 C ABI 链接） |
| [zlstack-sdk](../../../zlstack-sdk/) | 多语言应用侧 SDK，经 C ABI 消费 libzlstack |
| [zlstack-cli](../../../zlstack-cli/) | 管理面 CLI，消费 `zlstack-mgmt.sock` NDJSON 视图 |
| [zlwebserver](../../../zlwebserver/) | HTTP 应用范例；经 zlcore 的 socket 适配层（`zlcore.impl.socket`）接入，`build.zig` 链接 `zlstack` 依赖 |
| [zlquic](../../../zlquic/) | QUIC/HTTP3 引擎；**zlstack 不直接依赖**（`build.zig.zon` 仅 zlink / zlstack-abi / toml），QUIC 由 zlcore/zlquic 侧承接，本仓提供 UDP/事件面 |
| [zlbench](../../../zlbench/) | 压测工具，`scripts/zlbench.toml` 为其对接配置 |

## 维护约定

- **事实优先**：页面中的文件数、行数、枚举值、默认值均以当期源码为准，发现冲突先改文档。
- **状态标记**：页面内容与代码同步时标注 `CURRENT`；结构或口径变化时同步更新本页导航与 [Home](Home.md)。
- **提交前校验**：`python3 scripts/gate/check_doc_links.py` 必须通过（校验全部相对 Markdown 链接）。
- **变更留痕**：修正历史文档偏差时，在 [14 测试体系与已知限制](14-testing-and-limitations.md) §6 记录日期与结论。

## 编写依据

- 本页全部量化数据经 `find`/`wc`/`grep` 对 `src/`、`build.zig`、`scripts/` 实测统计（CURRENT，2026-12-31）
- 架构表述对照 [src/lib.zig](../../src/lib.zig) 头注释、[04 architecture](04-architecture.md)、[README.md](../../README.md)
- Wiki 共 22 页（01-21 + 本页），覆盖项目总览到开发贡献的完整体系（21 为配置参数逐项详解）

---

[Home](Home.md) · [仓库 README](../../README.md) · [01 项目总览 →](01-overview.md)
