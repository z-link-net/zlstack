# bench/udp-quic/ — UDP 与 QUIC 打流

| 脚本 | 用途 |
|---|---|
| `run_6ip_udp_bench.sh` | 6 IP UDP 极限发包（调用 `multi_ip_udp_bench.py`） |
| `multi_ip_udp_bench.py` | 多进程分布式 UDP 报文发生器 |
| `run_6ip_quic_bench.sh` | 6 IP QUIC 数据报极限发压（调用 `multi_ip_quic_bench.py`） |
| `multi_ip_quic_bench.py` | QUIC 协议数据报发生器 |

## 前置条件

- 目标端口需与 zlwebserver / zlstack 的 UDP 用户态直通配置一致。
- `multi_ip_*` 由对应的 `run_6ip_*` 调度，一般不需要单独执行。

统一入口：`./scripts/zlstack.sh run run_6ip_udp_bench.sh`。
