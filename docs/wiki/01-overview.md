# 01 项目总览

> 本页描述 zlstack 当前（CURRENT）定位、能力矩阵、模块分层与目录地图。
> 与代码冲突时以代码为准；架构方向的 TARGET 方案见 [Home](Home.md) 登记的权威文档。

## 1. 是什么

`zlstack` 是用 Zig 编写的用户态网络栈，编译产物为常驻守护进程 `zlstackd` 与共享库 `libzlstack`。它像内核协议栈一样服务多个用户态应用：

- 应用经 **UDS 控制面**（默认 `/var/run/zlstack.sock`）注册、绑定端口、accept/connect/send/close
- 数据经 **SHM 数据面**（lend ring / UMEM 共享）零拷贝收发，事件经 eventfd 回投
- 报文处理下沉到 [zlink](../../../zlink/) 协议引擎（TCP/UDP 状态机，纯计算、不持有 I/O 资源）
- 网卡访问经统一的 `BackendOps` trait，落地为 TAP / AF_XDP / DPDK 三种后端

## 2. 能力矩阵（源码与门禁实测）

| 能力 | 状态 | 说明 / 依据 |
|------|------|-------------|
| TAP 后端 | 可用 | 开发/联调主路径，`src/backend/tap.zig`，零配置 |
| AF_XDP 后端 | **已验证** | real mode + XDP_ZEROCOPY，`src/backend/af_xdp/` 31 个文件；双机基准记录 |
| DPDK 后端 | 实验性 | af_packet vdev 模式，`src/backend/dpdk/`；`rte_eth` 硬件路径待独立门禁 |
| 多 App 隔离 | 已验证 | App 独立 SHM/socket/eventfd/conn 归属，teardown 不连坐（`src/ipc/uds/`） |
| TCP | 已实现 | BBR / NewReno 拥塞控制经 [src/runtime/core/protocol_engine_factory.zig](../../src/runtime/core/protocol_engine_factory.zig) 配置到 zlink 引擎 |
| UDP | 已支持 | `zig_api_udp.zig`、`udp_integration_only.zig` 门禁 |
| QUIC / HTTP3 | 非本仓能力 | 引擎在 zlquic 项目，由 zlcore 侧承接；zlstack 提供 UDP/事件面 |
| IPv6 双栈 | 有测试入口 | `src/tests/ipv6_dualstack_test.zig`、`scripts/diag/verify_ipv6_dualstack.sh` |
| 网卡硬件 Inline TLS 卸载 | 契约已定义 | `IpcMsgType.set_tls_crypto`（15 号消息）与 [zlstack-abi tls_offload.zig](../../../zlstack-abi/src/tls_offload.zig)；zlstack 侧为阶段三规划 |
| 平台 | 仅 Linux | 直接使用 `std.os.linux`、AF_XDP/XSK、BPF pin、mmap/大页，无跨平台移植层 |

## 3. 分层与所有权边界

[src/lib.zig](../../src/lib.zig) 头注释固化的边界契约：

| 域 | Owner | 职责 |
|----|-------|------|
| Physical IO | `QueueOwner`（`src/runtime/datapath/` + backend） | 物理 poll / route / lane / TX / CQ / reclaim，只做物理 I/O |
| Protocol Runtime | `AppShard`（`src/runtime/app/`） | 独占每 App 的 zlink Engine、SessionTable、timer，per-source SPSC 无锁收发 |
| Process Boundary | UDS 控制面 + SHM（`src/ipc/`） | App 注册/映射/回投；ABI 契约唯一归属 zlstack-abi |
| 协议引擎 | zlink（外部依赖） | 纯协议状态机，不持有 I/O 资源 |

关键约束（详见 [04 architecture](04-architecture.md) §4）：

- `zlstackd` 统一持有 NIC queue / XSK / UMEM 与 worker，维护全局连接状态
- 每个 `zlink.Engine` 绑定一个 worker shard，`ingestBatch/advance/flushTx` 只能由该 shard 线程调用（`single_threaded = true` 假设，禁止跨线程共享）
- backend `init()` 失败直接退出，**无自动回退**（CONTRACT）
- TCP flow 必须按 flow 亲和到同一 RX queue

## 4. 模块目录地图

`src/` 下 16 个子目录 + 9 个根文件，共 369 个 `.zig` 文件、109,105 行（2026-12-31 实测）：

| 目录 | 文件数 | 行数 | 职责 |
|------|-------:|-----:|------|
| `runtime/` | 127 | 39,249 | 初始化、worker、AppShard/AppRuntime、IO lane、datapath |
| `tests/` | 48 | 16,190 | 单测 / smoke / integration 与夹具 |
| `backend/` | 49 | 11,161 | tap / af_xdp / dpdk + trait + engine + selector |
| `ipc/` | 35 | 11,077 | UDS 多 App 注册、accept/bind/connect/close、SHM 投递 |
| `observability/` | 22 | 10,395 | stats / sampler / trace / mgmt API |
| `io/` | 18 | 8,101 | per-source SPSC lane、envelope / mailbox / lease |
| `abi/` | 19 | 3,730 | Zig API、C ABI、v1 API、perf API、zlcore hooks |
| `common/` | 15 | 1,664 | log / ring / shm_ring / os_compat / toml / types |
| `config/` | 6 | 594 | TOML 校验与分领域配置结构（backend/worker/ipc/obs） |
| `core/` | 7 | 1,990 | buffer / completion / conn / listener / scheduler / session |
| `shared/` | 6 | 932 | session table / flow cache / tx batcher / cache line |
| `dispatch/` | 2 | 311 | descriptor dispatch / flow scheduler |
| `controlplane/` | 2 | 409 | 控制面 `std.Io` 迁移原型（数据面禁 Future） |
| `memory/` | 2 | 53 | buffer pool / ownership 类型 |
| `utils/` | 1 | 157 | SPMC distributor |
| `adapter/` | 1 | 50 | zlink 类型门面（下游 exe 访问入口） |

根文件（9 个，3,042 行）：[main.zig](../../src/main.zig)（zlstackd 入口，233 行）、[lib.zig](../../src/lib.zig)（根模块/re-export，145 行）、[config.zig](../../src/config.zig)（解析/加载 + re-export，1,300 行）、[config_types.zig](../../src/config_types.zig)（`Config` 本体，552 行）、[udp_joint_perf_main.zig](../../src/udp_joint_perf_main.zig)、[udp_integration_only_main.zig](../../src/udp_integration_only_main.zig)、[dpdk_connectivity_check.zig](../../src/dpdk_connectivity_check.zig)、[build_options_witness.zig](../../src/build_options_witness.zig)。

## 5. 进程模型

```
zlstackd 主进程（src/main.zig）
 ├─ signalfd 接收 SIGINT/SIGTERM（不可用时回退 sigaction + 100ms 轮询）
 ├─ config.load()（TOML + 环境变量）
 ├─ trace.initShm()/start()          —— 观测共享内存 + reader 线程
 ├─ uds_server.start(cfg.ipc_path)   —— App 控制面（默认 /var/run/zlstack.sock）
 ├─ mgmt_api.start()                 —— 管理面（默认 /var/run/zlstack-mgmt.sock）
 └─ Idle Mode：runtime 推迟到 App 首次注册端口时按需初始化
      ├─ IoManager       —— 硬件 IO 线程（QueueOwner）
      └─ AppStackManager —— 每 App 专属处理线程（AppShard）
```

线程拓扑由 [src/runtime/core/bootstrap.zig](../../src/runtime/core/bootstrap.zig) 决定：
`effective_workers = max(workers, effective_queue_count) + max_apps`（至少一队列一 worker，外加 `max_apps` 默认 4、可配 1..16 个 App 槽位）。

## 6. 上下游依赖

[build.zig.zon](../../build.zig.zon) 声明 3 个依赖（`minimum_zig_version = 0.16.0`）：

| 依赖 | 路径 | 用途 |
|------|------|------|
| `zlink` | `../zlink` | TCP/UDP 协议引擎 |
| `zlstack_abi` | `../zlstack-abi` | IPC/SHM/错误码契约 |
| `toml` | `https://github.com/sam701/zig-toml`（`zig-0.16` 分支 `8685923`） | 配置文件解析（远程 tar 包锁定） |

反向依赖（消费 zlstack 的项目）：zlcore（zlstack backend）、zlstack-sdk（C ABI）、zlwebserver（HTTP 应用）——均经 C ABI / abi.zig_api 交互，不导入 zlstack Zig module。zlquic **不直接消费 zlstack**；其 UDP 传输由 zlcore 通过 `TransportProvider` 注入，HTTP/3 路径经 zlcore 间接落到 zlstack 数据面。

## 编写依据

- 能力矩阵对照 [README.md](../../README.md) §项目状态、[04 architecture](04-architecture.md)、各 `src/` 源文件存在性
- 目录行数/文件数经 `find`+`wc` 实测（2026-12-31）
- 进程模型对照 [src/main.zig](../../src/main.zig) 主流程与 [src/lib.zig](../../src/lib.zig) 头注释

---

[← Wiki 首页](Home.md) · [02 快速上手 →](02-quickstart.md)
