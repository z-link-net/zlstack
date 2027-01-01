# 15 源码地图与术语表

> 按「我想改什么 → 去哪个目录/文件」组织，并给出核心术语解释。规模数据为 2026-10-30 实测。

## 1. 源码地图（按关注点）

### 1.1 入口与根模块

| 关注点 | 文件 |
|--------|------|
| 守护进程入口 / 信号 / 启停 | [src/main.zig](../../src/main.zig) |
| 根模块 re-export / panic / std_options | [src/lib.zig](../../src/lib.zig) |
| 全局配置单例 / 运行时原子旋钮 | [src/config.zig](../../src/config.zig)（注入读取见 [src/config_access.zig](../../src/config_access.zig)） |
| 构建选项见证 | [src/build_options_witness.zig](../../src/build_options_witness.zig) |
| UDP 集成/联调入口 | [src/udp_integration_only_main.zig](../../src/udp_integration_only_main.zig)、[src/udp_joint_perf_main.zig](../../src/udp_joint_perf_main.zig) |
| DPDK 连通性自检 | [src/dpdk_connectivity_check.zig](../../src/dpdk_connectivity_check.zig) |

### 1.2 按子系统

| 我想…… | 去 |
|---------|----|
| 加/改后端接口 | [src/backend/trait.zig](../../src/backend/trait.zig)、[mempool.zig](../../src/backend/mempool.zig)、[select.zig](../../src/backend/select.zig)（`NicQueueEngine` 已于 2026-12-21 退役） |
| 改 AF_XDP 收发/ring/UMEM | [src/backend/af_xdp/](../../src/backend/af_xdp/)（`rx_path`/`tx_path`/`umem`/`ring_init`/`bpf`/`queue_manager`） |
| 改 TAP 仿真 | [src/backend/tap.zig](../../src/backend/tap.zig) |
| 改 DPDK | [src/backend/dpdk/](../../src/backend/dpdk/)（`init`/`rx`/`tx`/`mempool`/`queue`/`packet_bridge`） |
| 改 App Runtime / Shard | [src/runtime/app/](../../src/runtime/app/)（`app_runtime`/`app_shard`/`app_context`/`app_stack_manager`） |
| 改 worker 主循环 | [src/runtime/worker/worker_loop.zig](../../src/runtime/worker/worker_loop.zig)、`worker_event_dispatch.zig`、`worker_completion.zig` |
| 改初始化/拓扑 | [src/runtime/core/init.zig](../../src/runtime/core/init.zig)、`bootstrap.zig`、`topology.zig`、`runtime_context.zig` |
| 改 ingress 路由/lane | [src/runtime/datapath/](../../src/runtime/datapath/)（`ingress_router`/`ingress_parser`/`lane_*`） |
| 改 SPSC/邮箱/租约/ledger | [src/io/](../../src/io/)（`rx_spsc_lane`/`tx_mailbox`/`owner_mailbox`/`buffer_lease`/`detached_tx_ledger`） |
| 改 UDS 控制面 | [src/ipc/uds/](../../src/ipc/uds/)（`server`/`register`/`bind`/`connect`/`accept`/`close_conn`/`shm_forward`） |
| 改 SHM 契约 | [zlstack-abi/src/](../../../zlstack-abi/src/)（`ipc.zig`/`shm_control.zig`/`shm_pool.zig`/`shm_pool_lend.zig`） |
| 改 Zig/C API | [src/abi/](../../src/abi/)（`zig_api`/`c_api`/`zstack_exports`/`v1_api`/`zlcore_hooks`） |
| 改统计/trace/mgmt | [src/observability/](../../src/observability/)（`stats_aggregate`/`trace`/`mgmt_server`/`mgmt_writer`/`sampler`） |
| 改 core 数据结构 | [src/core/](../../src/core/)（`buffer`/`completion`/`conn`/`listener`/`scheduler`/`session`） |
| 改共享设施 | [src/shared/](../../src/shared/)（`session_table`/`flow_cache`/`tx_batcher`/`cache_line`） |
| 改 flow 调度 | [src/dispatch/](../../src/dispatch/)（`descriptor_dispatch`/`flow_scheduler`） |
| 加测试 | [src/tests/](../../src/tests/)（`*_test.zig` + `support/`） |
| 加运维/压测脚本 | [scripts/](../../scripts/) |
| 改构建 | [build.zig](../../build.zig)、[build.zig.zon](../../build.zig.zon) |

## 2. 子系统规模一览

| 目录 | 文件 | 行数 |
|------|-----:|-----:|
| `src/runtime/` | 127 | 39,249 |
| `src/tests/` | 48 | 16,190 |
| `src/backend/` | 49 | 11,161 |
| `src/ipc/` | 35 | 11,077 |
| `src/observability/` | 22 | 10,395 |
| `src/io/` | 18 | 8,101 |
| `src/abi/` | 19 | 3,730 |
| `src/core/` | 7 | 1,990 |
| `src/config/` | 6 | 594 |
| `src/common/` | 15 | 1,664 |
| `src/shared/` | 6 | 932 |
| `src/dispatch/` | 2 | 311 |
| `src/controlplane/` | 2 | 409 |
| `src/memory/` | 2 | 53 |
| `src/utils/` | 1 | 157 |
| `src/adapter/` | 1 | 50 |
| 根文件（9 个） | 9 | 3,042 |
| **合计** | **369** | **109,105** |

## 3. 术语表

| 术语 | 含义 |
|------|------|
| **zlstackd** | 常驻守护进程，持有 NIC/worker 的单一主 owner |
| **QueueOwner** | Physical IO 域执行者：物理 poll / route / lane / TX / CQ / reclaim |
| **AppShard** | Protocol Runtime 域：每 App 独占 Engine/SessionTable/timer/SHM Pool |
| **Global IO Plane** | 统一持有 NIC queue/XSK/UMEM 的全局平面 |
| **BackendOps** | 后端统一接口函数表（trait） |
| **UMEM** | AF_XDP 预注册大页内存（默认 16 MiB），描述符指向其 chunk |
| **XSK** | AF_XDP socket，绑定一个 UMEM 与一组 ring |
| **Ring** | RX / TX / Fill / Completion 环形队列 |
| **CQ** | Completion ring，TX 完成回收通道（`processCompletions`） |
| **XDP_ZEROCOPY** | 网卡 DMA 直接读写 UMEM 的零拷贝模式 |
| **need_wakeup** | AF_XDP 唤醒机制，避免 TX 空转/延迟 |
| **per-source SPSC** | 每来源单向无锁队列（单生产单消费） |
| **lane** | 连接/来源级的收发通道（`lane_rx_stream`/`lane_tx_stream`） |
| **typed descriptor** | 携带语义标志（FIN/RST/ERR/LENT/UDP 等）的描述符 |
| **lease** | 缓冲区租约（`buffer_lease`/`lease_state`），控制借出与回收 |
| **detached TX ledger** | 分离式 TX 台账，App 生命周期结束后仍追踪未回收 TX，保障守恒 |
| **owner mailbox** | owner 与 app 域间跨线程消息邮箱（`owner_mailbox`/`tx_mailbox`） |
| **flow 亲和** | TCP flow 固定到同一 RX queue/lane |
| **Toeplitz / 软件 RSS** | 流哈希（`af_xdp_software_rss`）用于对称分发 |
| **fail-closed** | 出错即失败退出，绝不静默降级（门禁/后端 init） |
| **守恒（Conservation）** | `alloc == close == destroy` 不变式 |
| **BBR / NewReno** | zlink 支持的两类拥塞控制（在 engine factory 配置） |
| **BBR** | 基于带宽与时延模型的拥塞控制 |
| **mgmt 面** | 管理面 UDS（`/var/run/zlstack-mgmt.sock`）JSON 视图 + Prometheus |
| **Idle Mode** | daemon 空闲常驻，runtime 在 App 首次注册端口时按需初始化 |
| **shard** | 运行时分片（worker/shard），`MAX_SHARDS = 16` |
| **IPC** | 控制面（UDS）消息协议，`IpcMsgType` 18 种（1..18，19 空缺） |
| **SHM 数据面** | 共享内存环承载批量数据/描述符（`AppControlShm`） |
| **UMEM lend** | daemon 把 UMEM memfd 借给 App（`share_umem`）直接零拷贝 TX |

## 4. 常用命令速查

```bash
# 构建 / 测试
zig build && zig build test
zig build test --test-filter=<name>

# 门禁
./scripts/gate/ci_gate.sh --all
./scripts/gate/regression_test.sh

# 启停（AF_XDP）
./scripts/ops/start_af_xdp.sh restart 1
./scripts/ops/start_af_xdp.sh status

# 诊断
./zig-out/bin/zlstackd --validate-driver-mode
./scripts/diag/zlstack_doctor.sh
./zig-out/bin/zlstat-bin

# 文档校验
python3 scripts/gate/check_doc_links.py
python3 scripts/lib/gen_config_reference.py --check
```

## 编写依据

- 地图条目逐个对照 `src/` 实际文件（2026-10-30 实测 `ls`/`find`）
- 规模表经 `find ... -name '*.zig' | wc -l` 与 `cat | wc -l` 统计
- 术语定义对照 [src/lib.zig](../../src/lib.zig)、[src/backend/trait.zig](../../src/backend/trait.zig)、[04 architecture](04-architecture.md)、[07 runtime datapath](07-runtime-datapath.md) 与各源文件注释

---

[← 14 测试体系与已知限制](14-testing-and-limitations.md) · [Wiki 首页](Home.md) · [16 从 POSIX 迁移 →](16-posix-migration.md)
