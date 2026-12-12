# bench/http/ — HTTP/1.1 压测矩阵

| 脚本 | 用途 |
|---|---|
| `run_stepped_bench.sh` | **推荐主入口**：5k~50k 自动阶梯扫描 + 汇总报表 |
| `benchmark_baseline.sh` | 固定档位基准采集（CSV 报表） |
| `benchmark_conn_capacity.sh` | 连接容量分级压测（空闲/心跳/极限饱和），含资源守恒判定 |
| `benchmark_multi_app.sh` | 多 App 实例并行负载对比 |
| `benchmark_ciphers.sh` | `cipher_suite` 矩阵压测（aes_128_gcm / aes_256_gcm / chacha20_poly1305 / sm4_gcm） |
| `run_6ip_multi_bench.sh` | 6-IP 核心引擎：单端口或 6 IP × 4 端口（24 wrk 并行） |
| `run_6ip_multi_9600.sh` | 9600 并发全压，固定 IP-to-port 映射消除 Toeplitz 偏斜 |
| `run_6ip_balanced_bench.sh` | 4 端口均衡映射、1 核 1 进程 |
| `run_6ip_single_port_bench.sh` | 6 IP 打单 URL 高并发探测 |
| `bench_ab.sh` | 双机同参数交替 A/B 采样 |

## 前置条件

- 已准备 `scripts/benchmark.env`（或通过环境变量传入 `SUT_IP` / `GEN1_IP` / `GEN2_IP` / `MGMT_IP`）。
- `run_6ip_*` 系列默认按 6 个源 IP 分布在两台发压机上，需与现场拓扑一致。
- `benchmark_ciphers.sh` 会改写 `zlwebserver.toml` 的 `cipher_suite` 并重启服务。

统一入口：`./scripts/zlstack.sh run run_stepped_bench.sh`。
