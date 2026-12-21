# 06 后端：TAP 与 DPDK

> zlstack 有三个后端：**TAP**（开发/联调主路径）、**AF_XDP**（双机基准已验证的数据面）与 **DPDK**（实验性：af_packet vdev 已跑通，`rte_eth` 硬件路径待验证）。三者都实现 [trait.BackendOps](../../src/backend/trait.zig)，由 [select.zig](../../src/backend/select.zig) 按 `BackendKind` 路由。

## 一、TAP 后端（开发/联调）

实现：[src/backend/tap.zig](../../src/backend/tap.zig)（`ops = trait.BackendOps{...}` 在文件末尾）。

### 1. 定位

TAP 是**基于内存环的设备模拟**（源码注释：「提供基于内存环的 TAP 设备模拟，用于注入和捕获数据包」），零配置、无需网卡与大页，是：

- `zig build test` / `builtin.is_test` 下的默认后端
- 大量可选 bench（`joint_perf`、`udp_joint_perf` 等）通过 `ZLSTACK_BACKEND=tap` 运行
- 单测注入/捕获报文的确定性通道

### 2. BackendOps 实现

`tap.ops` 覆盖 `init/deinit/send/recv/recvBatch/sendBatch/poll/stats`。热路径外还暴露测试辅助：

| 函数 | 作用 |
|------|------|
| `injectRx(frame)` | 注入单个 RX 帧 |
| `injectBatchTestRx(bufs)` | 批量注入 RX |
| `readTx(out)` | 捕获最近 TX 帧 |
| `pendingInjectedRx()` / `pendingCapturedTx()` | 待处理计数 |
| `copyRecentRx/copyRecentTx(out)` | 导出 `DebugFrameSummary` 环形缓冲（最近 8 帧，含 ether_type/ip_proto/五元组/tcp_flags/payload_len） |

这些正是 `zig_api.injectTestRx/readTestTx/debugRecentTestRx/...` 调试 API 的底座（见 [08 ABI 与应用集成](08-abi-app-integration.md)）。

### 3. 运行

```bash
ZLSTACK_BACKEND=tap ZLSTACK_ENABLE_AF_XDP=0 ./zig-out/bin/zlstackd
```

## 二、DPDK 后端（实验性）

实现：[src/backend/dpdk/](../../src/backend/dpdk/)（14 个 `.zig` 文件 + `dpdk_import.h` + `dummy.c`），入口 [main.zig](../../src/backend/dpdk/main.zig)。

### 1. 状态

README 明确：DPDK「已实现（af_packet vdev），`rte_eth` 硬件路径待验证」。即当前通过 DPDK PMD 虚拟设备跑通收发，尚未在真实 `rte_eth` 硬件队列上过独立门禁，按实验性能力对待。构建仅在 `-Dbackend=dpdk` 时链接 libdpdk（见 [build.zig](../../build.zig) `linkDpdkToModule`）。

### 2. 子系统

| 文件 | 职责 |
|------|------|
| `main.zig` | BackendOps 实现 + `DpdkBackendContext`（收敛散落全局状态） |
| `init.zig` | EAL 初始化（大页、vdev、日志级别）+ 端口发现 |
| `c.zig` / `dpdk_import.h` | `rte_eth_*` C 绑定 |
| `mempool.zig` | DPDK mempool 管理（`MempoolManager`） |
| `queue.zig` | 收发队列配置（net_af_packet PMD 下 TX ring 需足够大防锁死） |
| `rx.zig` / `tx.zig` | `rte_eth_rx_burst` / `rte_eth_tx_burst` 路径 |
| `numa.zig` | NUMA 感知 |
| `packet_bridge.zig` | 报文桥接 |
| `counters.zig` / `debug.zig` / `types.zig` / `config.zig` | 计数 / 调试 / 类型 / 配置（原 `engine_driver.zig` 已随 NicQueueEngine 退役，2026-12-21） |

### 3. vdev 类型

`init.zig` 依据 `cfg.use_vdev` 与 `cfg.vdev_type` 构造：

| vdev_type | 设备串 | 用途 |
|-----------|--------|------|
| `virtio_user` | `net_virtio_user0,path=/dev/vhost-net,queues=1` | vhost-net 后端 |
| `af_packet` | `net_af_packet...`（`qpairs` 须与 `queue_count` 一致） | 基于 raw socket 的旁路 |

`DpdkConfig`（[types.zig](../../src/backend/dpdk/types.zig)）关键字段：`port_id`、`queue_count`、`numa_node`、`use_hugepages`。

### 4. 自检与运行

```bash
./scripts/gate/check_dpdk_compile.sh                 # DPDK 编译门禁
./zig-out/bin/dpdk_connectivity_check           # DPDK 连通性检查（src/dpdk_connectivity_check.zig）
./scripts/ops/start_dpdk.sh                          # DPDK 启动
ZLSTACK_REQUIRE_DPDK=1 ./scripts/gate/ci_gate.sh      # CI 无 libdpdk 即失败
./scripts/gate/regression_test_dpdk.sh                # DPDK 专项回归
```

### 5. 数据包批量回收

- **实现**：[packet_bridge.zig](../../src/backend/dpdk/packet_bridge.zig) 的 `dpdkFreeMbufBulk`；`registerBulkFree()` 向 [packet_free_hook.zig](../../src/runtime/app/packet_free_hook.zig) 注册 `(dpdkFreeMbufCallback, dpdkFreeMbufBulk)`。
- **机制**：runtime 按 `free_cb` 分组，匹配 DPDK `free_cb` 的批次一次调用 `rte_pktmbuf_free_bulk`（单批最多 256 个 mbuf）；对应桥接槽位按队列用 `pushBatch` 批量归还，跨队列切换时先 flush 当前批次。
- **回退开关**：`ZLSTACK_DISABLE_BULK_FREE=1` 时 `registerBulkFree()` 直接返回，不注册批量钩子，保持逐包回收（用于 A/B 基准对照）。
- **适用范围**：仅 DPDK 后端注册；AF_XDP 不适用，仍逐包释放。

### 6. 启动脚本参数覆盖

`scripts/ops/start_dpdk.sh` 支持环境变量覆盖：

| 变量 | 默认 | 作用 |
|------|------|------|
| `DPDK_QUEUES` | `4` | 传给 daemon 的 DPDK 队列数 |
| `APP_WORKERS` | `2` | App 侧 worker 数（映射 `ZLWEBSERVER_WORKERS`；单 App 分支脚本固定为 `2`） |

## 三、三后端对比

| 维度 | TAP | AF_XDP | DPDK |
|------|-----|--------|------|
| 目标场景 | 开发/联调/单测（主路径） | 双机基准已验证 | 实验性（待硬件验证） |
| 需要网卡/大页 | 否 | 是 | 是 |
| 零拷贝 | N/A（内存环） | XDP_ZEROCOPY | 依赖 PMD/mempool |
| `BackendOps` | ✅ | ✅（含 `sendBatchPkt`/`processCompletions`） | ✅（含批量回收钩子） |
| 默认用于测试 | ✅（`is_test`） | 否 | 否 |
| 门禁脚本 | `zig build test` | `start_af_xdp.sh`/双机 | `regression_test_dpdk.sh`/`dpdk_connectivity_check` |

## 编写依据

- TAP 函数清单对照 [src/backend/tap.zig](../../src/backend/tap.zig)（`pub fn` 与 `ops`；`ops` 起于第 401 行，全文 411 行）
- DPDK 子系统对照 `ls src/backend/dpdk/`（14 文件，2026-12-11）与 [init.zig](../../src/backend/dpdk/init.zig)（vdev 分支 39 行起）、[main.zig](../../src/backend/dpdk/main.zig)（`DpdkBackendContext`）
- 批量回收对照 [packet_bridge.zig](../../src/backend/dpdk/packet_bridge.zig)（`dpdkFreeMbufBulk` / `registerBulkFree`）与 [packet_free_hook.zig](../../src/runtime/app/packet_free_hook.zig)
- 启动参数对照 [scripts/ops/start_dpdk.sh](../../scripts/ops/start_dpdk.sh)（`DPDK_QUEUES` / `APP_WORKERS`）
- 后端状态与门禁对照 [README.md](../../README.md) §项目状态、[scripts/](../../scripts/) 下 `check_dpdk_compile.sh`/`start_dpdk.sh`/`regression_test_dpdk.sh`/`ci_gate.sh`

---

[← 05 后端：AF_XDP](05-backend-af-xdp.md) · [Wiki 首页](Home.md) · [07 运行时与数据路径 →](07-runtime-datapath.md)
