# lib/ — 配置与公共库

| 文件 | 用途 | 使用方式 |
|---|---|---|
| `benchmark_gate_lib.sh` | fail-closed 压测门禁函数库 | 仅 `source` |
| `build_common.sh` | 构建参数收敛（optimize：env > toml > ReleaseFast） | 仅 `source` |
| `sync_zlbench.sh` | 发压机 zlbench 引擎内容哈希同步 | 仅 `source` |
| `afxdp_rss.py` | XSK 队列覆盖检查与可回滚 RSS 配置 | 由 `ops/start_af_xdp.sh` 调用 |
| `rss_coverage.py` | 读取 `xdp_stats` 断言 RSS 覆盖率 | 由启动脚本调用 |
| `gen_config_reference.py` | 从 `src/config.zig` 生成/校验 `docs/CONFIG_REFERENCE.md` | 可直接执行 |

## 约定

- 前 3 个为**仅 source** 的库，不提供 CLI，也不要求 `--help`。
- `afxdp_rss.py`、`rss_coverage.py` 的调用参数由启动脚本控制；单独执行时请先看文件头注释。
- `gen_config_reference.py --check` 已接入 CI（`gate/ci_gate.sh`）。

统一入口：`./scripts/zlstack.sh run gen_config_reference.py --check`。
