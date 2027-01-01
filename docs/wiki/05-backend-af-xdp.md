# 05 后端：AF_XDP（已验证数据面）

> AF_XDP 是 zlstack 已在双机基准中验证的数据面，实现于 [src/backend/af_xdp/](../../src/backend/af_xdp/)（31 个 `.zig` 文件），入口 [main.zig](../../src/backend/af_xdp/main.zig)，实现 `trait.BackendOps`。
> 双机基准记录见 dual-host-benchmark.md（`docs/dual-host-benchmark.md` 当前工作树缺失；摘要见 [12 性能](12-performance.md)）。

## 1. 为什么用 AF_XDP

AF_XDP（Address Family XDP）让用户态程序绕过内核协议栈，直接在网卡驱动的 XDP 层收发以太网帧。zlstack 用其 **XDP_ZEROCOPY** 模式配合 UMEM 实现零拷贝批处理，即 README 所述「绕过内核协议栈」的落地路径。

## 2. 子系统划分

[src/backend/af_xdp/](../../src/backend/af_xdp/) 关键模块：

| 文件 | 职责 |
|------|------|
| `main.zig` | BackendOps 实现入口、生命周期编排 |
| `real_mode_init.zig` / `real_mode_helpers.zig` | 真实 AF_XDP 模式初始化 |
| `ring_init.zig` / `ring.zig` / `free_ring_manager.zig` | RX/TX/Fill/Completion ring 与 free ring 管理 |
| `umem.zig` | UMEM 大页内存池 |
| `rx_path.zig` / `tx_path.zig` | 收/发热路径 |
| `queue_manager.zig` | 多队列生命周期 |
| `bpf.zig` | XDP 程序挂载与 XSK map（pin 于 `/sys/fs/bpf`） |
| `port_registry.zig` / `port_registry_helpers.zig` | 端口注册（监听映射到队列） |
| `numa_manager.zig` | NUMA 感知内存/队列放置 |
| `xsk_poll_driver.zig` | XSK 轮询（原 `engine_driver.zig` 已随 NicQueueEngine 退役，2026-12-21） |
| `checksum.zig` | 校验和卸载处理 |
| `flow_ctrl.zig` | 流控 |
| `counters.zig` / `telemetry.zig` / `debug.zig` / `debug_accessors.zig` | 计数、遥测、调试访问器 |
| `sim.zig` | 模拟模式（无硬件时的软件回环，供离线测试） |
| `lifecycle.zig` / `config_helpers.zig` / `types.zig` / `worker_context.zig` | 生命周期/配置/类型/上下文 |

## 3. 零拷贝机制

- **UMEM**：大块预注册内存（默认 `af_xdp_umem_bytes = 64 MiB`，见 [config_types.zig](../../src/config_types.zig)），RX/TX 描述符指向 UMEM chunk
- **XDP_ZEROCOPY**：网卡 DMA 直接读写 UMEM，无用户/内核拷贝
- **typed RX/TX descriptor**：`PacketDesc`（来自 zlstack-abi `backend_desc`）携带 FLAG_FIN/RST/ERR/CONNECTED/SEND_READY/LENT/UDP 语义
- **direct UMEM chunk lend**：`tx_zero_copy_mode = .auto` 下，Free chunk 高于高水位（`direct_umem_lend_high_pct`）时切零拷贝，低于则直接借出 UMEM chunk（`share_umem` IPC 把 daemon UMEM memfd 共享给 App）
- `UMEM_HEADROOM = 256`（[zlstack-abi ipc.zig](../../../zlstack-abi/src/ipc.zig)）

关键开关（[src/config_types.zig](../../src/config_types.zig)，`Config` 本体；[src/config.zig](../../src/config.zig) 仅 re-export）：

| 配置 | 默认 | 说明 |
|------|------|------|
| `zero_copy` | `true` | XDP_ZEROCOPY 总开关 |
| `typed_rx_zero_copy` | `true` | typed RX 零拷贝路径 |
| `tx_zero_copy_mode` | `.auto` | TX 零拷贝模式 |
| `af_xdp_queue_count` | `1` | 物理队列数（多队列门禁常设 4） |
| `af_xdp_software_rss` | `true` | 软件 RSS（对称流哈希） |
| `af_xdp_rx_entries` / `tx_entries` | `2048` | ring 深度 |
| `af_xdp_fail_reason_path` | `null`（生效默认 `/tmp/af_xdp_fail_reason.txt`） | 启动失败原因落盘路径，见 §9 |

## 4. Ring 批处理调参

来自 [build.zig](../../build.zig) 构建期常量：

| 选项 | 默认 | 用途 |
|------|------|------|
| `batch_size`（build.zig 内部常量，非 `-D`） | `512` | 通用批大小 |
| `-Dfree_batch_size` | `128` | free ring 补充批 |
| `-Dcq_burst_size` | `64` | completion ring 每次 burst |
| `-Dcq_batch_max` | `1024` | 每次 poll 处理 completion 上限 |

> `processCompletions`（BackendOps 可选钩子）必须在 busy-poll 循环周期调用，回收 TX completion，否则 completion ring 堆积会挂死发送。

## 5. need_wakeup 与唤醒

- `main.zig` 定义 `zero_wakeup_buf`，配合 `XDP_UMEM_REG` / poll wakeup
- `uds_state.initAdaptivePollWake()`（[src/main.zig](../../src/main.zig)）启用自适应轮询唤醒
- 调试计数经 mgmt 面 `wakeup` 视图暴露：`poll_calls` / `poll_wake_count` / `empty_wakeup_count`（见 [mgmt_server.zig](../../src/observability/mgmt_server.zig)）

## 6. 驱动能力门禁

```bash
./zig-out/bin/zlstackd --validate-driver-mode   # fail-closed 校验网卡 ZeroCopy 支持
```

[select.zig](../../src/backend/select.zig) 的 `HARDWARE_MATRIX` 列出 15 条驱动的 `HardwareTier`；Tier 1（ixgbe/i40e/ice/igb 等 Intel 系列）支持硬件零拷贝，Tier 2/3 退化为 copy/generic。

## 7. 多队列与并发

- `queue_count` 决定物理队列数，每队列一个 XSK；`QueueOwner` 按 flow 亲和把 TCP flow 固定到同一 RX queue
- 并发和超时行为以当前实现及回归测试为准。
- 软件 RSS（`af_xdp_software_rss`）在硬件不支持对称哈希时提供 Toeplitz 流哈希（测试 `rss_toeplitz_test.zig`、`verify_rss_distribution.sh`）

## 8. 已知限制

- 仅 Linux；需 root 或 `CAP_BPF`/`CAP_NET_ADMIN`，依赖大页/`/sys/fs/bpf` 可写
- `init()` 失败即退出，无自动回退到 TAP（CONTRACT）
- 相关定位入口：[性能与压测](12-performance.md)

## 9. 启动失败原因落盘

- **路径解析**（[real_mode_helpers.zig](../../src/backend/af_xdp/real_mode_helpers.zig) `failReasonPath()`）：配置值（TOML `[global].af_xdp_fail_reason_path` 或通用环境变量 `ZLSTACK_AF_XDP_FAIL_REASON_PATH`）> 专用环境变量 `ZLSTACK_XDP_FAIL_REASON_FILE` > 内置默认 `/tmp/af_xdp_fail_reason.txt`。
- **写入方式**：`writeReason()` 以 `WRONLY|CREAT|TRUNC` 打开并写入，打开失败则静默返回，不影响主流程。
- **当前显式调用点**：`zc_policy = require` 且驱动 ZeroCopy 绑定失败时，写入 `af_xdp_zc_policy=require but driver failed ZeroCopy bind`。
- **用途**：`init()` fail-closed 退出后仍保留失败原因，便于按 [13 运维与故障排查](13-operations-runbook.md) 定位。

## 编写依据

- 子系统清单对照 `ls src/backend/af_xdp/`（30 文件，2026-12-31 实测）与 [main.zig](../../src/backend/af_xdp/main.zig) import 段
- 配置默认值对照 [src/config_types.zig](../../src/config_types.zig)（`zero_copy`/`typed_rx_zero_copy`/`af_xdp_software_rss` 等）与 [backend_config.zig](../../src/config/backend_config.zig)
- 失败原因路径与写入逻辑对照 [real_mode_helpers.zig](../../src/backend/af_xdp/real_mode_helpers.zig)（`failReasonPath` / `writeReason`）
- Ring 参数对照 [build.zig](../../build.zig) `b.option`；描述符 FLAG/UMEM_HEADROOM 对照 [zlstack-abi ipc.zig](../../../zlstack-abi/src/ipc.zig)

---

[← 04 核心架构](04-architecture.md) · [Wiki 首页](Home.md) · [06 后端：TAP 与 DPDK →](06-backend-tap-dpdk.md)
