# gate/ — 门禁与回归

本目录是可离线执行的 fail-closed 门禁、回归与契约校验脚本集合，也是 `./scripts/README.md`
第一类（自动化门禁与回归）的落盘位置。

## 脚本清单

| 脚本 | 用途 |
|---|---|
| `ci_gate.sh` | 本地门禁唯一入口：构建测试、边界审计、配置/文档检查、离线回归 |
| `audit_app_ipc_deps.sh` | App/Backend 层反向 `@import("zlink")` 静态审计 |
| `check_dpdk_compile.sh` | DPDK 后端编译门禁（`-Dbackend=dpdk`；无 libdpdk 时显式 SKIP） |
| `check_doc_links.py` | 文档相对链接 fail-closed 校验（`--status` 报告缺失状态标记） |
| `check_hardcoded_nets.py` | 私网字面量 lint：RFC1918 地址必须可被环境变量覆盖 |
| `check_cli_daemon_key_contract.py` | CLI 解析键与 daemon 输出键的跨仓契约门禁 |
| `validate_ci_test_summary.py` | `TEST_GATE_RESULT` 测试契约校验器 |
| `test_ci_gate_contract.py` | 上述校验器的离线契约夹具 |
| `test_benchmark_gate.sh` | 压测门禁公共库自验证 |
| `test_rate_1000.sh` | 1000 RPS 固定速率回归门禁（wrk2） |
| `test_sync_zlbench.sh` | zlbench 同步库离线自测（桩 ssh/scp） |
| `regression_test.sh` | 双机端到端全链路功能回归 |
| `regression_test_dpdk.sh` | DPDK 后端模式双机回归 |
| `regression_gate.sh` | 回归门禁强化执行器（环境自检 + 守恒断言） |
| `archive_candidate.sh` | 候选归档（九仓源码、补丁、构建输入、配置） |
| `rebuild_candidate.sh` | 干净目录独立重建并校验产物 |
| `compare_artifact.sh` | 构建产物一致性与可解释差异比较 |
| `test_rebuild_candidate.sh` | 重建/比较器的单元与否定测试 |
| `sample_xdp_conservation.py` | 采样 `XDP_DIAG`，核对 TX/CQ 计数守恒 |
| `test_sample_xdp_conservation.py` | 上述采样器离线测试 |
| `sample_cq_pipeline.py` | 采样 `CQ_PIPELINE`，检查队列本地 TX 区域收敛 |
| `test_sample_cq_pipeline.py` | 上述采样器离线测试 |
| `sample_mgmt_tx_conservation.py` | 管理 UDS TX 计数采样 |
| `test_sample_mgmt_tx_conservation.py` | 上述采样器离线测试 |
| `sample_shm_rx_ring.py` | SHM RX 子环读写索引采样 |
| `test_sample_shm_rx_ring.py` | 上述采样器离线测试 |

## 约定

- 默认只读、离线；联网/SUT 阶段由 `ci_gate.sh --regression`、`--conn-cap`、`--rate-1000`、
  `--multi-app`、`--rebuild-candidate` 显式开启。
- CI 直接调用 `audit_app_ipc_deps.sh` 与 `check_dpdk_compile.sh`（见 `.github/workflows/ci.yml`）。
- 所有可执行脚本都支持 `-h/--help`；统一入口：`./scripts/zlstack.sh run <name>`。
