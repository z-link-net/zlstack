# bench/ — 压测工具矩阵

本目录按协议拆分压测入口，均依赖真实双机网络（SUT + 发压机），禁止回环地址。

## 子目录

| 子目录 | 内容 |
|---|---|
| [`http/`](http/README.md) | HTTP/1.1 阶梯、6-IP 多源、连接容量、cipher 矩阵 |
| [`h2h3/`](h2h3/README.md) | HTTP/2、HTTP/3 与 H3 worker 测试 |
| [`udp-quic/`](udp-quic/README.md) | UDP / QUIC 数据报打流 |

## 通用前置

1. 复制本机压测配置：`cp scripts/benchmark.env.example scripts/benchmark.env`（已被 gitignore；
   也可使用 `zlbench.toml.example`）。
2. 通过 `SUT_IP`、`GEN1_IP`、`GEN2_IP`、`MGMT_IP` 等环境变量或 `benchmark.env` 指定拓扑。
3. 发压机需具备 `wrk`、`h2load` 或 `zlbench`；部分脚本会按内容哈希同步 `zlbench` 引擎。

## 推荐入口

- HTTP/1.1 阶梯：`./scripts/bench/http/run_stepped_bench.sh`
- HTTP/3 阶梯：`./scripts/bench/h2h3/run_6ip_h3_stepped.sh`

完整清单与分类说明见 [`../README.md`](../README.md)，单脚本用法：
`./scripts/zlstack.sh describe <name>`。
