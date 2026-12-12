# bench/h2h3/ — HTTP/2 与 HTTP/3 压测

| 脚本 | 用途 |
|---|---|
| `run_6ip_h2_bench.sh` | 6 IP 并发 HTTP/2 压测（h2load，TLS 1.3 / h2c） |
| `run_6ip_h3_stepped.sh` | **推荐主入口**：10k~50k 真实 HTTP/3 + TLS 1.3 自动阶梯扫描 |
| `run_6ip_h3_bench.sh` | 6 IP HTTP/3 + TLS 1.3 压测；支持按节点 `CPU_LIST_*` 指定 CPU |
| `test_h3_tls_worker.py` | HTTP/3 回退 worker 本地集成测试（需 `aioquic`） |

## 前置条件

- H2 默认端口 8443，H3 默认端口 9443（以 `zlwebserver.toml` 的 `http2_port` / `http3_port` 为准）。
- `run_6ip_h3_*` 依赖 zlbench 输出 `worker_cpu_ids`，并会在不一致时同步发压机引擎。
- `test_h3_tls_worker.py` 依赖 Python 包 `aioquic`；CI 缺失时显式 SKIP。

统一入口：`./scripts/zlstack.sh run run_6ip_h3_stepped.sh`。
