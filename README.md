# zlstack - 用户态网络栈

> 文档导航：[**Wiki 首页**](docs/wiki/Home.md) · 架构图：[docs/archify/zlstack-architecture.html](docs/archify/zlstack-architecture.html)

**zlstack** 是一个用 Zig 编写的用户态网络栈，基于 `zlink` 协议引擎构建。它**像内核协议栈一样作为用户态常驻服务运行**，多个用户态应用通过 UDS 控制面自动注册并共享同一数据面，经 ABI 契约与 SHM 数据面交互，支持三种后端（TAP、AF_XDP、DPDK）。

## 核心特性

- **AF_XDP 数据面**：零拷贝（XDP_ZEROCOPY）批处理、per-source SPSC 无锁收发、typed RX/TX descriptor，绕过内核协议栈；有真实双机基准记录
- **Shard-Direct 唯一数据面**：独立 `ZLSD` v1 region 承载 per-(worker, shard) 的 `app_tx_submit` / `app_result_release` SPSC lane（App→daemon TX 直连、futex 唤醒），RX 内部统一 pull-only SPSC；旧 `tx_drain*` / `rx_handoff` / `runtime_rx_mailbox` 与 `shard_direct_enabled`/`lent_async_tx` 配置已移除
- **多后端**：TAP（开发/联调主路径）、AF_XDP（已验证）、DPDK（实验性，vdev 模式）
- **Global IO Plane + 多 App Runtime**：单一 daemon 统一持有 NIC queue/XSK/UMEM，多 App 独立协议状态、Engine、Worker 与 SHM Pool，按端口/五元组路由
- **单 owner 收敛架构**：Physical IO / Protocol Runtime / Process Boundary 三域职责分离，QueueOwner 只做物理 I/O，AppShard 独占协议处理；typed TX 采用 per-App 字节 DRR 公平调度
- **多 App 隔离**：App 独立 SHM/socket/eventfd/conn 归属，teardown 不连坐
- **协议覆盖**：TCP（BBR/NewReno 拥塞控制）、UDP；QUIC/HTTP3 由 zlcore/zlquic 侧承接，zlstack 提供 UDP/事件面
- **守恒可验证**：连接/描述符生命周期全程守恒（`alloc == close == destroy`），fail-closed 门禁

## 项目状态

当前状态：AF_XDP 数据面有真实双机基准记录；TAP 是开发/联调主路径；DPDK 仍为实验性（af_packet vdev 已跑通，`rte_eth` 硬件路径待验证）。

| 能力        | 状态                                                                            |
| ----------- | ------------------------------------------------------------------------------- |
| TAP 后端    | 可用（开发/联调主路径）                                                         |
| AF_XDP 后端 | 已验证（real mode + zero-copy，双机基准记录）                                   |
| DPDK 后端   | 实验性（af_packet vdev，rte_eth 硬件路径待验证）                                |
| 多 App 隔离 | 已验证（App restart 不连坐其它 App）                                            |
| TCP / UDP   | TCP 已实现（BBR/NewReno）；UDP 已支持                                           |
| 代码规模    | `src/` 369 个 `.zig` 文件、109,105 行；顶层 946 个命名测试声明 + 5 个匿名块（共 951，2026-12-31 实测） |
| 文档规模    | `docs/wiki/` 22 页（01-21 + Home）                                              |

双机基准记录（真实 AF_XDP，详见 docs/dual-host-benchmark.md（`docs/dual-host-benchmark.md` 当前工作树缺失；替代摘要见 [zh 12 性能](docs/wiki/12-performance.md)）；数值随机器与负载变化）：

- **5k~30k 并发**：双机 2.6 万 ~ 3.7 万 QPS（30k 档峰值 3.68 万，错误率 ≤0.18%）
- **纯饱和场景**（每档干净重启）：3.3 万 ~ 5.5 万 QPS
- **50k 并发（该基准口径）**：连接生命周期守恒、0 泄漏、Post-conn 成功率 100%（数值随机器与负载变化）

## 2026-12 变更

- **Shard-Direct 唯一数据面（12-27~12-31）**：新增 `shard_direct_attach`（IPC 18）独立 region；App TX 经 `app_tx_submit` lane 直连 AppShard；删除 `shard_direct_enabled`/`lent_async_tx` 配置与 `tx_drain*`/`lent_async_lane`；注册强制 `requested_abi_version >= 5`
- **RX pull-only SPSC（12-31）**：移除 `rx_spsc` 开关、`rx_handoff` 与 `runtime_rx_mailbox`；AppShard 主动拉取 typed RX，新增 `rx_pull_short_idle_us`/`rx_pull_deep_idle_ms`（deep 默认 1ms）
- **公平调度与预算（12-30~12-31）**：per-App 字节 DRR（`app_tx_quantum_bytes`/`deficit_cap`/`max_burst`）、RX 属主命令预算 `rx_owner_command_budget`、Shard-Direct TX 预算与 pending 退避
- **热路径参数化（12-31）**：AF_XDP `sched_yield_*`/`napi_kick_*`/`idle_wakeup_interval_us` 与 AppShard 探针/空闲档位改为配置项（`Config` 共 276 字段）
- `[global].af_xdp_fail_reason_path`：AF_XDP 启动失败原因落盘（默认 `/tmp/af_xdp_fail_reason.txt`）
- `ZLSTACK_SHM_FWD_BUDGET`：SHM 单轮转发预算，默认 512，进程内首次读取后原子缓存
- DPDK 批量回收：`rte_pktmbuf_free_bulk` + `packet_free_hook`，按 `free_cb` 分组批量释放；`ZLSTACK_DISABLE_BULK_FREE=1` 回退逐包回收
- `scripts/ops/start_dpdk.sh` 支持 `DPDK_QUEUES` / `APP_WORKERS` 覆盖

## 架构

```
┌────────────────────────────────────────────────────────┐
│              App A / App B / ... / App N               │
│              (e.g. zlwebserver / 自定义应用)            │
└───────────────┬───────────────────┬────────────────────┘
      UDS 控制面（register/listen/accept/close/shard_direct_attach）
      SHM 数据面（App 池 v7：事件/UDP/生命周期；Shard-Direct `ZLSD` v1：TX 提交与唤醒）
┌───────────────▼───────────────────▼────────────────────┐
│                 zlstackd（用户态常驻协议栈）              │
│  ┌──────────────────────────────────────────────────┐  │
│  │  UDS 控制面 (uds_server) — 多 App 注册/映射/回投   │  │
│  ├──────────────────────────────────────────────────┤  │
│  │  Global IO Plane — 统一持有 NIC queue/XSK/UMEM    │  │
│  │    QueueOwner：物理 poll/route/lane/TX/CQ/reclaim │  │
│  ├──────────────────────────────────────────────────┤  │
│  │  App Runtime — 每 App 独立 Engine/Worker/SHM Pool │  │
│  │    AppShard：协议状态机 + per-source SPSC 无锁收发 │  │
│  └──────────────┬───────────────────────────────────┘  │
│                 │ backend trait                        │
│      ┌──────────┼──────────┐                           │
│      ▼          ▼          ▼                           │
│   TAP        AF_XDP      DPDK                          │
│  (开发/联调) (已验证)    (实验性)                        │
│              zero-copy   vdev                          │
└─────────────────────────────────────────────────────────┘
                 │
                 ▼
        zlink（TCP/UDP 协议状态机）
```

职责边界：

- `zlstackd` 统一持有硬件资源与 worker，维护全局连接状态
- `AppShard` 独占协议状态、SessionTable、timer，物理 I/O 不进入 App 热路径
- `zlstack-abi` 为唯一 ABI 契约；`zlstack-sdk` / `zlcore` 经 C ABI 链接，不导入 `zlstack` Zig module

## 快速开始

### 前置要求

- Zig 0.16.0-dev 或更高版本
- Linux 内核 5.4+（AF_XDP 需要）
- 依赖仓（与 `zlstack` 同级）：`zlink`、`zlstack-abi`、`zlcore`、`zlstack-sdk`、`zlwebserver`、`zlquic`

### 构建与测试

```bash
# 构建（构建期 -Dbackend 默认 tap，不链接 libdpdk；运行后端由配置决定，默认 af_xdp）
zig build

# 需要链入 DPDK 后端时
zig build -Dbackend=dpdk

# 单元/集成测试
zig build test

# 门禁（编译验证 + 双机连通性）
./scripts/gate/regression_test.sh          # 不带参数即含编译验证
./scripts/gate/ci_gate.sh                  # 本地 fail-closed 门禁
```

### 运行

```bash
# AF_XDP 后端（已验证）
./scripts/ops/start_af_xdp.sh restart 1   # 1 个 App 监听 :8080

# TAP 后端（开发，零配置）
ZLSTACK_BACKEND=tap ./zlstackd

# 应用侧经 ABI 自动注册
```

```zig
const zlstack = @import("zlstack");
const listener_id = try zlstack.abi.zig_api.listen(8080);
```

## 配置

配置通过 `zlstack.toml`（默认）或 `ZLSTACK_` 前缀环境变量提供。核心项：

| 配置                                    | 说明                              | 默认                               |
| --------------------------------------- | --------------------------------- | ---------------------------------- |
| `network.backend`                       | 后端（`tap` / `af_xdp` / `dpdk`） | `af_xdp`                           |
| `af_xdp.queue_count`                    | 物理队列数                        | `1`                                |
| `global.workers` / `processing_workers` | 处理线程拓扑                      | `1` / `0`（0 表示按 App 自动推导） |
| `mem.zero_copy`                         | XDP_ZEROCOPY 开关                 | `true`                             |
| `af_xdp.software_rss`                   | 软件 RSS（对称流哈希）            | `true`                             |

> 表中默认值取自 `src/config_types.zig` 的 `Config` 结构体（`src/config.zig` 仅 re-export 并保留解析逻辑）；构建期 `-Dbackend` 默认 `tap`，与运行时后端默认 `af_xdp` 是两件事。

详细说明见 [配置体系](docs/wiki/10-configuration.md)；参数说明见 [配置参数指南](docs/wiki/21-config-parameters-guide.md)。

## 文档

文档索引见 [Wiki 首页](docs/wiki/Home.md)：

- [架构](docs/wiki/04-architecture.md) · [应用与 ABI](docs/wiki/08-abi-app-integration.md)
- [配置体系](docs/wiki/10-configuration.md) · [参数说明](docs/wiki/21-config-parameters-guide.md)
- [开发指南](docs/wiki/20-development-guide.md) · 双机压测规范（`docs/dual-host-benchmark.md` 当前工作树缺失；替代摘要见 [zh 12 性能](docs/wiki/12-performance.md)）

## 仓库结构

```
src/
  abi/             Zig/C ABI、契约、perf API
  backend/         tap / af_xdp / dpdk + trait + selector
  runtime/         init、worker、AppShard、AppRuntime、IO lane
  core/            session/conn/listener/completion/scheduler/buffer
  io/              per-source SPSC lane、envelope/mailbox、lease
  ipc/uds/         多 App 注册、accept/bind/connect/close、SHM 投递
  observability/   stats / sampler / trace / mgmt
  controlplane/    控制面 std.Io 原型
  tests/           单测 / smoke / integration
```

## 贡献

请先阅读 [开发指南](docs/wiki/20-development-guide.md)。代码修改后必须通过全量单元测试 `zig build test` 与本地 Fail-Closed 门禁 `./scripts/gate/ci_gate.sh`。涉及双机物理网络时，通过 `./scripts/gate/regression_test.sh` 验证连通性。

## 许可证

Apache License 2.0

## 致谢

- [Zig](https://ziglang.org/) — 系统编程语言
- [zlink](../zlink) — 协议引擎
- Linux AF_XDP — 用户态网络路径
