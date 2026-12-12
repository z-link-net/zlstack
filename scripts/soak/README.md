# soak/ — 稳定性与长稳压测

| 脚本 | 用途 |
|---|---|
| `soak_48h_runner.sh` | **核心长稳主控**：48 小时、每小时全矩阵压测 + 混沌注入 |
| `soak_48h_check.py` | 长稳 JSON 指标与连接遥测 fail-closed 校验 |
| `test_soak_48h_check.py` | 指标校验故障注入测试 |
| `test_soak_48h_runner.py` | 调度与失败传播离线测试 |
| `benchmark_long_stable.sh` | 双发生器长稳定性压测（fail-closed 守恒判定） |
| `benchmark_random_soak.sh` | 随机混合流长稳（24~48 小时） |
| `zlstack_random_soak.sh` | 压机侧守护型随机长稳（适合 crontab） |
| `nightly_soak.sh` | 每晚长稳回归（对比 `scripts/baseline.json` 阈值） |
| `nightly_cron.sh` | crontab 触发入口（配合 `scripts/zlstack-crontab`） |
| `collect_soak_metrics.sh` | 长稳采样收集器（只采集，不裁决） |

## 约定

- 长稳依赖真实双机拓扑与 `scripts/benchmark.env`；产物写入 `soak-output/`（运行时生成）。
- `nightly_cron.sh` 由 `crontab scripts/zlstack-crontab` 安装。
- `soak_48h_runner.sh` 同时驱动 zlbench 与 zlstack-cli，需二者可用。

统一入口：`./scripts/zlstack.sh run soak_48h_runner.sh start`。
