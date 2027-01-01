# 12 性能与压测

> ⚠️ 2026-12-31 核查：历史权威文档 `docs/dual-host-benchmark.md` 在当前工作树缺失（仅 git 历史可检索）。
> 本页保留历史实测摘要与口径（引用时标注日期），新结论需重新跑同口径基准。压测必须跨真实网卡（禁止 `127.0.0.1`）。

## 1. 权威口径

- **SUT**（被测机）= zlstack + 应用（如 zlwebserver）；**GEN**（压测机）= `wrk2`/`h2load`/`zlbench`
- 阶梯主入口：`scripts/bench/http/run_stepped_bench.sh`（5k~50k 自动扫描 + 报表）
- 多流：`scripts/bench/http/run_6ip_multi_bench.sh`（6 IP × 4 端口）、`scripts/bench/http/run_6ip_multi_9600.sh`（9600 并发，固定 IP-to-port 消除 Toeplitz 偏斜）
- **错误主导区间**：`timeout`/`connect errors` 占比 >5% 的档位不作为性能结论

## 2. 关键结论（4-App 横向扩展，2026-09-30 实测）

6 源 IP 分布式发压 → SUT:8080，15s/档（详见 dual-host-benchmark §19）：

| 并发 | 1-App 聚合 QPS | 4-App 聚合 QPS | 提升 | P50（4-App） | 错误 |
|-----:|---------------:|---------------:|-----:|-------------:|-----:|
| 20,000 | 42,301.98 | **72,794.64** | **+72.1%** | 10.51 ms | 0 |
| 30,000 | 42,297.28 | 63,455.44 | +50.0% | 21.20 ms | 0 |
| 50,000 | 17,680.14 | 19,540.68 | +10.5% | 1.10 s | 92（降 61%） |

- 1-App 在 20k 档单核饱和（App CPU 100%），30k 档仍受限单核
- 4-App 绑定独立 CPU 核 8-15 后线性扩展，20k 档冲破 **7.2 万 QPS**
- 50k 档生命周期严格守恒：`alloc == established == close == destroy`，**0 泄漏**；UMEM `fill_lvl` 稳定 ≥15,880

> README 另给出「5k~30k 双机 2.6万~3.7万 QPS、纯饱和 3.3万~5.5万」的概览区间，属不同轮次口径；引用具体数字时以 dual-host-benchmark 表格为准。

## 3. 分级内存预设实测基线（`zlbench`，单发压机 `-t 4 -d 5s --warmup 1s`）

在物理网卡 `ens16f1`（AF_XDP 零拷贝模式）上使用 `zlbench` 从远端发压机对各档配置模板进行实测：

| 配置档 | 内存占用（空载 / 压测后） | H1 (`c=200`) | H1 (`c=5000`) | H2 (`200 × 10` 流) | H3 (`50 × 10` 流) | H3 (`200 × 10` 流) |
|---|---|---|---|---|---|---|
| **1G** (`zlstack-5k-min.toml`) | 300.3 MB / 388.3~406.2 MB | 53.0k QPS | 42.7k QPS | **363.8k QPS** (P99 9.84 ms) | 53.5k QPS | 60.6k QPS |
| **2G** (`zlstack-2g.toml`) | 502.3 MB / 595.1~619.2 MB | 84.6k QPS | 51.8k QPS | **557.1k QPS** (P99 7.52 ms) | 72.4k QPS | **106.4k QPS** |
| **4G** (`zlstack-4g.toml`) | 812.7 MB / — | 93.6k QPS | **63.8k QPS** | — | — | — |

## 4. 两条关键调优经验（实测归因）

1. **分 Shard 无锁 Accept 队列**（commit `ace6158`）：把 accept 队列按 `shard_id` 物理隔离，消除多 App 共享全局 accept 锁导致的 cache bounce，是 4-App 线性扩展的主要归因之一
2. **TX Kick 自适应阈值**：简单增大 `tx_kick_threshold` 会让 `SYN-ACK` 等握手小包积聚、建连超时（实测建连数从 20k 跌至 5.8k）。实测采用的做法在 [src/backend/af_xdp/tx_path.zig](../../src/backend/af_xdp/tx_path.zig)：`count <= 2` 立即 kick，大数据流聚合至 16/32 再 kick

## 5. 连接容量与吞吐解耦

`scripts/bench/http/benchmark_conn_capacity.sh` 在 10k/20k/50k/75k/100k/131k 梯度验证三类场景（长连接容量、请求吞吐、饱和全流量）。场景 C 门禁 QPS ≥8000、错误率 ≤1%、P99 ≤3000ms（面向优化后构建）。

## 6. 压测脚本地图

| 脚本 | 用途 |
|------|------|
| `scripts/bench/http/run_stepped_bench.sh` | 阶梯压测主入口 |
| `scripts/bench/http/benchmark_baseline.sh` | 固定档位基线采集 |
| `scripts/bench/http/benchmark_conn_capacity.sh` | 连接容量梯度 |
| `scripts/soak/benchmark_long_stable.sh` / `scripts/soak/nightly_soak.sh` / `scripts/soak/soak_48h_runner.sh` | 长稳/soak |
| `scripts/soak/benchmark_random_soak.sh` | 随机 soak |
| `scripts/bench/http/benchmark_ciphers.sh` | 密码套件压测 |
| `scripts/bench/http/benchmark_multi_app.sh` | 多 App 压测 |
| `scripts/run_6ip_*.sh` / `scripts/run_6ip_h3_*.sh` | 6-IP / h3 矩阵 |
| `scripts/gate/test_benchmark_gate.sh` | 压测门禁自测 |
| `scripts/zlbench.toml` | 对接 zlbench 的配置 |
| `scripts/soak/collect_soak_metrics.sh` / `scripts/diag/collect_tx_bottleneck.sh` | 指标采集 |

## 7. 调优入口

- AF_XDP ring 深度/批大小：[10 配置体系](10-configuration.md)、[05 后端：AF_XDP](05-backend-af-xdp.md)
- 环境/网卡/系统调优：[12 performance](12-performance.md)
- 瓶颈排查手册：[13 operations runbook](13-operations-runbook.md)
- 压测方法学：[12 performance](12-performance.md)（仓库组根 `docs/`）

## 编写依据

- 性能数字逐行对照 docs/dual-host-benchmark.md（`docs/dual-host-benchmark.md` 当前工作树缺失；摘要见 [12 性能](12-performance.md)） §19 两张表（655-672 行）与归因段落（674-690 行）
- 脚本清单对照 `ls scripts/*benchmark* scripts/run_* scripts/soak*`（2026-10-30 实测）
- 口径/门禁对照 dual-host-benchmark §1-§3、§场景 C（79、94 行）

---

[← 11 可观测性](11-observability.md) · [Wiki 首页](Home.md) · [13 运维与故障排查 →](13-operations-runbook.md)
