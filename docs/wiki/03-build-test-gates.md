# 03 构建·测试·门禁

> 本页汇总 [build.zig](../../build.zig) 的全部构建目标、`-D` 选项、测试入口与 CI 门禁脚本。数据经源码核对（2026-10-30）。

## 1. 构建产物（默认 `zig build` 安装）

| Step / Artifact | 类型 | 源 | 说明 |
|-----------------|------|----|------|
| `libzlstack` | Library | `src/lib.zig` | 共享库（C ABI 由此导出，供 zlstack-sdk/zlcore 链接） |
| `zlstackd` | Executable | `src/main.zig` | 守护进程主入口（空闲/服务模式） |
| `dpdk_connectivity_check` | Executable | `src/dpdk_connectivity_check.zig` | DPDK 连通性自检 |
| `zlstat-bin` | Executable | `src/observability/stats_reader.zig` | 观测统计读取 CLI（文本首行 `format_version=1`） |
| `test` | Step | `src/tests/*` | 全量测试（经 test_gate_runner） |
| `test-abi-exports` | Step | `src/abi/*` | C ABI 符号提供者测试 |

## 2. 可选基准二进制（`-Dinclude_optional_benchmarks=true`）

由 `bench_specs` 数组定义，共 7 个（默认不构建）：

| Step | 名称 | Root | 默认环境 |
|------|------|------|----------|
| `run-native-flood` | native_flood | `test/native_flood.zig` | AF_XDP |
| `run-af-xdp-owner-probe` | af_xdp_owner_probe | `test/af_xdp_owner_probe.zig` | 纯 AF_XDP owner 探针 |
| `run-af-xdp-ingress-probe` | af_xdp_ingress_probe | `test/af_xdp_ingress_probe.zig` | AF_XDP real ingress |
| `run-joint-perf` | joint_perf | `test/joint_perf.zig` | `ZLSTACK_BACKEND=tap`，OOO=bitmap_segmented |
| `run-pure-zlink-perf` | pure_zlink_perf | `test/pure_zlink_perf.zig` | 不链 zlstack（纯 zlink） |
| `run-udp-integration` | udp_integration_only | `src/udp_integration_only_main.zig` | tap，链 toml+abi+dpdk |
| `run-udp-joint-perf` | udp_joint_perf | `src/udp_joint_perf_main.zig` | tap |

## 3. `-D` 构建选项全集

从 [build.zig](../../build.zig) `b.option(...)` 提取（选项名以下划线为准）：

| 选项 | 类型 | 默认 | 含义 |
|------|------|------|------|
| `-Dbackend` | string | **`tap`**（回退 `-Ddriver`，再回退字面量 `tap`） | 构建期后端 `tap\|af_xdp\|dpdk`；决定 DPDK 是否链接 |
| `-Ddriver` | string | `tap` | `backend` 的别名（统一 driver engine 语义） |
| `-Doptimize` | enum | Zig 标准（Debug） | 优化模式；影响 `trace`/`strip`/`omit_frame_pointer` 默认 |
| `-Dfree_batch_size` | u32 | `128` | AF_XDP free ring 批大小 |
| `-Dcq_burst_size` | u32 | `64` | AF_XDP completion ring burst 大小 |
| `-Dcq_batch_max` | u32 | `1024` | 每次 poll 的 completion ring 最大批 |
| `-Denable_stage_profiling` | bool | `false` | driveEngine 内分段性能剖析 |
| `-Dipc_tx_poll_fallback` | bool | `false` | 启用旧版 IPC TX ring 轮询回退 |
| `-Dinclude_optional_benchmarks` | bool | `false` | 是否构建上表 7 个 bench（别名 `-Dbenchmarks`） |
| `-Dtrace` | bool | `optimize==Debug` | 事件 trace 基础设施 |
| `-Denable_rx_diag` | bool | `false` | 每包 RX SPSC 诊断原子计数（test 段强制 `true`） |
| `-Dstrip` | bool | `optimize!=Debug` | 剥离调试符号 |
| `-Domit_frame_pointer` | bool | `optimize!=Debug` | Release 省略帧指针 |

> 注意：**构建期默认后端是 `tap`**，而运行时 [src/config.zig](../../src/config.zig) 的 `BackendKind` 默认是 `af_xdp`（仅 `builtin.is_test` 时回落 `tap`）——两者语义不同，勿混淆。`batch_size`（=512）与 `free_batch_size` 等经 `build_options` 注入；`batch_size` 是 build.zig 内硬编码常量，非 `-D` 选项。[src/build_options_witness.zig](../../src/build_options_witness.zig)（3 行）用于固化/校验选项可见性。DPDK 仅在 `-Dbackend=dpdk` 时经 `linkDpdkToModule` 链接。

## 4. 测试体系

- 根测试模块：`src/tests/`，47 个文件、14,018 行；其中 33 个 `*_test.zig` 覆盖 app runtime、backend trait/tap/dpdk、config、core buffer/completion/scheduler、lease/detached-tx 守恒、ingress router、shm pool/ring、ipv6 双栈、rss toeplitz、phase1/2 perf 等
- 入口/聚合：`unit.zig`、`smoke.zig`、`smoke_af_xdp.zig`、`integration.zig`、`all.zig`
- 门禁 runner：`src/tests/test_gate_runner.zig`（fail-closed 判定）
- 夹具：`src/tests/support/`（af_xdp_probe、app_probe、runtime_probe、frames、assertions、uds_daemon_fixtures）
- 注册顺序约束：[src/lib.zig](../../src/lib.zig) `comptime` 块显式外迁批次 1 共享全局状态的测试，保持在 `all.zig` 之前（配置单例、UDS 状态共享）

`--test-filter` 支持：`zig build test --test-filter=<name>`（build.zig 校验只允许一个 filter，值非空）。

## 5. CI / 门禁脚本

| 脚本 | 作用 |
|------|------|
| [scripts/gate/ci_gate.sh](../../scripts/gate/ci_gate.sh) | 本地 fail-closed 总门禁；`--regression/--conn-cap/--rate-1000/--multi-app/--all`；`ZLSTACK_REQUIRE_DPDK=1` 时无 libdpdk 即失败 |
| [scripts/gate/regression_test.sh](../../scripts/gate/regression_test.sh) | 构建→重启→远程连通性验证全流程；支持 `--stress`（extreme/insane 级）、`--qps-regression`（严格 10k+ QPS）；退出码 0~5 分级 |
| [scripts/gate/regression_gate.sh](../../scripts/gate/regression_gate.sh) | 回归门禁封装 |
| [scripts/gate/regression_test_dpdk.sh](../../scripts/gate/regression_test_dpdk.sh) | DPDK 专项回归 |
| [scripts/gate/check_doc_links.py](../../scripts/gate/check_doc_links.py) | 校验全站相对 Markdown 链接可解析（`--status` 附带缺状态标记清单） |
| [scripts/lib/gen_config_reference.py](../../scripts/lib/gen_config_reference.py) | 从 `Config` 结构体生成 `docs/CONFIG_REFERENCE.md`；`--check` 过期即失败（CI 用） |
| [scripts/gate/validate_ci_test_summary.py](../../scripts/gate/validate_ci_test_summary.py) | 校验测试汇总，防假绿 |

GitHub Actions 工作流见 .github/workflows/ci.yml（`zlstack` 无 GitHub Actions workflow，当前由 `scripts/gate/ci_gate.sh` 承载）。

## 6. 双后端构建验证约定

依据项目记忆与 `build.zig`：改动数据面/ABI 后应分别验证 `-Dbackend=af_xdp` 与 `-Dbackend=tap`（后者覆盖离线 CI 无网卡场景），DPDK 用 `-Dbackend=dpdk` + `check_dpdk_compile.sh`。

## 编写依据

- 产物/step 对照 [build.zig](../../build.zig)（`addLibrary`/`addExecutable`/`b.step`/`bench_specs`）
- 选项默认值对照 `b.option(...)` 与 `addOption(...)` 调用（第 30–57、112–122 行）
- 脚本清单对照 `ls scripts/`；测试计数对照 `ls src/tests/`（2026-10-30 实测）

---

[← 02 快速上手](02-quickstart.md) · [Wiki 首页](Home.md) · [04 核心架构 →](04-architecture.md)
