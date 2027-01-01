# 14 测试体系与已知限制

> 本页汇总测试清单、门禁判据与**明确的已知限制/边界**，避免对外过度断言（如实标注原则）。

## 1. 测试规模

`src/tests/` 共 48 个文件、16,190 行（2026-12-31 实测）；`src/` 顶层共 946 个命名 `test` 声明 + 5 个匿名块（共 951 个）：

- 33 个单元/集成用例 `*_test.zig`
- 聚合入口：`all.zig`、`unit.zig`、`smoke.zig`、`smoke_af_xdp.zig`、`integration.zig`、`udp_integration_only.zig`
- 门禁 runner：`test_gate_runner.zig`（fail-closed 汇总）
- 夹具 `support/`（6 个）：`af_xdp_probe`、`app_probe`、`app_runtime_probe`、`runtime_probe`、`frames`、`assertions`、`uds_daemon_fixtures`

## 2. 用例覆盖矩阵

| 域 | 用例 |
|----|------|
| App 运行时 | `app_runtime_test`、`app_runtime_worker_test`、`app_runtime_lanes_test`、`app_runtime_adapter_test`、`app_protocol_runtime_test`、`app_context_test`、`app_binding_test`、`app_io_lane_test`、`app_crash_test` |
| 后端 | `backend_trait_test`、`backend_tap_test`、`dpdk_test` |
| 配置 | `config_defaults_test`、`config_tier_test` |
| core | `core_buffer_test`、`core_completion_test`、`core_scheduler_test` |
| 守恒/租约 | `lease_state_test`、`lease_accounting_test`、`detached_tx_ledger_test`、`detached_tx_lifecycle_test` |
| 数据路径 | `ingress_router_test`、`rx_production_path_test`、`output_sink_test`、`rx_spsc_lane` |
| SHM / UDS | `shm_pool_test`、`shm_ring_test`、`uds_server_test`、`fd_table_test` |
| 协议/网络 | `ipv6_dualstack_test`、`rss_toeplitz_test` |
| 性能/阶段 | `phase1_perf_test`、`phase2_perf_test` |

## 3. 测试运行

```bash
zig build test                      # 全量（test_gate_runner 判据）
zig build test --test-filter=<name> # 过滤单用例
zig build test-abi-exports          # C ABI 符号提供者
./scripts/gate/ci_gate.sh [--all]        # 本地 fail-closed 门禁
./scripts/gate/validate_ci_test_summary.py  # 校验测试汇总（防假绿）
```

> Zig 0.16 的 `zig build test` 可能打印 `failed command` 但用例实际通过，需以 test_gate_runner 汇总/`--test-filter` 复核判定，勿仅凭关键字。

## 4. 双后端验证约定

改动数据面/ABI 后应分别验证 `-Dbackend=af_xdp` 与 `-Dbackend=tap`（离线 CI 覆盖），DPDK 用 `-Dbackend=dpdk` + `scripts/gate/check_dpdk_compile.sh`。

## 5. 已知限制与边界（如实标注）

| 类别 | 限制 | 影响 / 现状 |
|------|------|-------------|
| 平台 | 仅 Linux（无 macOS/Windows/BSD 移植层） | 数据面直接用 `std.os.linux`/AF_XDP/BPF/mmap，跨平台需自建抽象 |
| AF_XDP 内核 | 需 5.4+，root 或 `CAP_BPF`/`CAP_NET_ADMIN`，依赖大页/`/sys/fs/bpf` | 无权限/驱动不支持时 `init()` 失败即退出 |
| 后端回退 | 无自动回退（CONTRACT） | 后端初始化失败直接退出，不降级到 TAP |
| DPDK | `rte_eth` 硬件路径未验证（当前 af_packet vdev 跑通） | 真实硬件队列需独立门禁；批量回收仅 DPDK 后端，AF_XDP 不适用 |
| QUIC / HTTP3 | 非本仓能力（由 zlcore/zlquic 承接），未过双机独立门禁 | 生产启用前需补门禁 |
| 硬件 Inline TLS | 契约（`set_tls_crypto` / tls_offload）已定义，zlstack 侧为阶段三规划 | 尚未作为默认能力交付 |
| 引擎并发 | 每 Engine 单线程绑定（`single_threaded=true`） | 禁止跨线程共享 Engine；跨 shard 只能走 mailbox/SPSC |
| 管理面安全 | Prometheus 默认仅回环；`0.0.0.0` 无鉴权 | 仅可信网络可对外暴露 |
| 配置错误 | TOML 未知键默认只告警（静默回落） | 需 `ZLSTACK_CONFIG_STRICT=1` + `FAIL_FAST` 才 fail-closed |
| 50k 并发 | 尾延迟仍高（P99 ~3.1s），少量错误（92） | 极端并发下吞吐让位于守恒（0 泄漏） |
| Shard-Direct 唯一数据面 | 2026-12-31 起强制 `requested_abi_version >= 5` 并回置 `NEG_CAP_SHARD_DIRECT`；旧配置 `shard_direct_enabled` / `lent_async_tx` 已删除 | 旧 app/旧 daemon 不能混配；需同批升级并 attach region（契约见 ABI 03 §10/04 §1.5） |
| 预实现模块 | `src/io/shard_direct_route.zig`（路由快照/epoch）与 `src/io/shard_direct_primitives.zig`（通用 SPSC/credit）标注未接入生产 | 不要作为已生效能力引用；仅单测覆盖 |

## 6. 文档漂移点（维护提醒）

- 历史架构文档曾提及的 `src/fd/` 目录已不存在；以当前源码为准。
- `connect` 签名与 ABI 符号以当前源码和头文件为准。
- README 配置表的 `af_xdp.queue_count` / `global.workers` / `processing_workers` / `af_xdp.software_rss` 默认值已于 2026-10-30 按 `src/config.zig` 修正。
- 管理面命令此前示例缺少 `show` 前缀（真实协议为 `show <sub>` / `log set-level` / `mirror ...`），已于 2026-10-30 在 [11](11-observability.md)、[13](13-operations-runbook.md) 修正。
- `AsyncEventType` 由 6 种更正为 **5 种**（[09](09-ipc-uds-shm.md) §4）；`set_tls_crypto` 标注为 ABI 定义但 daemon 未接线。
- Wiki 此前称 zlstack 侧构建已开启 QUIC；实际 `build.zig.zon` 仅依赖 zlink / zlstack-abi / toml，已改为「QUIC 由 zlcore/zlquic 侧承接」。
- README 的性能概览区间与 dual-host-benchmark.md（`docs/dual-host-benchmark.md` 当前工作树缺失；摘要见 [12 性能](12-performance.md)） §19 表格口径不同，引用具体数值以 benchmark 表格为准。
- 2026-12-11：Wiki 规模/测试数字按当期源码更新（`src/` 358 文件 / 101,343 行 / 899 测试声明 / 22 页）；`Config` 本体已迁至 `src/config_types.zig`，相关引用同步更正。
- 2026-12-31：`src/` 369 文件 / 109,105 行 / 946 命名 + 5 匿名测试声明（共 951）；`src/tests/` 48 文件 / 16,190 行；`Config` 276 字段；Shard-Direct 成为唯一数据面（删除 `shard_direct_enabled`/`lent_async_tx`、`tx_drain*`/`lent_async_lane`/`rx_handoff`/`runtime_rx_mailbox`），RX 统一 pull-only SPSC。

## 7. 相关指南

- 回归测试入口：[构建与测试门禁](03-build-test-gates.md)
- 压测方法学：[12 performance](12-performance.md)
- 跨项目对齐：[cross-project-alignment.md](../../../docs/cross-project-alignment.md)

## 编写依据

- 用例清单逐条对照 `ls src/tests/*_test.zig`（34 个）与聚合入口清单（2026-12-31 实测）
- 限制条目对照 [README.md](../../README.md) §项目状态、[04 architecture](04-architecture.md) §4.2、[10 configuration](10-configuration.md) 安全提示
- 漂移点经源码核查（`ls src/fd` 不存在；`zig_api.connect` 签名；benchmark 表格）

---

[← 13 运维与故障排查](13-operations-runbook.md) · [Wiki 首页](Home.md) · [15 源码地图与术语表 →](15-source-map-glossary.md)
