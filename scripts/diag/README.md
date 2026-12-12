# diag/ — 环境诊断与状态采集

| 脚本 | 用途 | 是否只读 |
|---|---|---|
| `zlstack_doctor.sh` | CPU/NUMA/大页/网卡驱动/XSK/Offload 体检并给出修复指令 | 只读（`--fix` 除外） |
| `collect_diagnostic.sh` | 一键采集网络、协议栈、BPF、系统诊断包 | 只读 |
| `host_numa_diagnose.sh` | KVM 宿主机与虚机跨 NUMA 开销诊断 | 只读 |
| `collect_tx_bottleneck.sh` | TX 队列与 Completion Ring 瓶颈快照 | 只读 |
| `verify_ipv6_dualstack.sh` | IPv4/IPv6 双栈功能与路由连通性验证 | 只读 |
| `verify_rss_distribution.sh` | 硬件 RSS Toeplitz 分流均衡性验证 | 只读 |
| `verify_cgroup_launch.sh` | 验证 zlwebserver 是否在 datapath cgroup 内启动 | `--setup/--restart/--cleanup` 会改系统 |
| `verify_datapath_isolation.sh` | 数据面 CPU 隔离、IRQ 亲和与 RT 优先级校验 | 只读 |
| `enable_pcap_mirror.sh` | 开启网卡 PCAP 抓包镜像 | 会改网卡配置 |
| `sample_xdp_stats.py` | XDP BPF 统计快照与差分（PERCPU_ARRAY 跨 CPU 求和） | 只读 |
| `clean_artifacts.sh` | 回收 zig-out 陈旧构建产物 | 默认 dry-run，`--apply` 才删除 |

## 约定

- 除标注外均可在生产环境只读执行；涉及网卡/cgroup/删除的命令请先 `--help` 确认参数。
- 诊断输出默认写入 `/tmp` 或 `artifacts/`，请勿提交到仓库。

统一入口：`./scripts/zlstack.sh run zlstack_doctor.sh`。
