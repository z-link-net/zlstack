# 13 运维与故障排查

> 本页是 zlstack 的部署/启停/排障索引。深度 SOP 见 [Home](Home.md) 登记的 RUNBOOK 文档；脚本清单见 [scripts/README.md](../../scripts/README.md)。

## 1. 部署形态

- **进程**：`zlstackd`（守护进程，Idle Mode 常驻，App 首次注册端口时按需起 runtime）
- **运行身份**：AF_XDP 生产路径需 root 或 `CAP_BPF`/`CAP_NET_ADMIN`
- **路径**：App 控制面 `/var/run/zlstack.sock`；管理面 `/var/run/zlstack-mgmt.sock`；systemd 非 root 部署移到 `/run/zlstack/`
- **systemd**：模板 [scripts/zlstack.service.example](../../scripts/zlstack.service.example) / [zlwebserver/scripts/zlwebserver.service.example](../../../zlwebserver/scripts/zlwebserver.service.example)，安装脚本 [scripts/ops/install_systemd.sh](../../scripts/ops/install_systemd.sh)
  - **XDP 挂载与非 root 隔离**：`zlstack.service` 通过带 `+` 前缀的 `ExecStartPre=+` 以 root 执行网卡队列/环初始化（读取 `/etc/zlstack/zlstack.env` 的 `ZLSTACK_IFACE`、`ZLSTACK_QUEUES`、`ZLSTACK_RING_ENTRIES`）与 `build_bpf.sh mount $ZLSTACK_IFACE plugin`，随后以非 root 用户 `zlstack`（配合 `AmbientCapabilities` + `LimitMEMLOCK=infinity`）运行 `zlstackd`；停止时由 `ExecStopPost=+` 卸载 XDP。
  - **应用层热重启**：`zlwebserver` 与 `zlstackd` 通过 `/run/zlstack/zlstack.sock` 解耦，升级应用层或调整 `zlwebserver.toml` 时直接 `systemctl restart zlwebserver` 即可，**无需重启 `zlstackd` 或重挂 XDP**。
  - **数据面动态调参 vs 重启**：`runtime` 参数（如 `zlink.tcp_msl_ms`、`log.level`、`zlink.max_tcp_conn` 缩容，以及 `stats.*` / `zlink.flow_ctrl_*` / `global.reclaim_*` / `global.ingress_pressure_*` / `global.cid_route_*` 等热路径原子旋钮）可通过 `zlstack-cli sysctl` 在线调整；拓扑/UMEM/队列类参数（`restart_required`）需修改 `zlstack.toml` 后 `systemctl restart zlstack`。

## 2. 常用启停

| 目标 | 命令 |
|------|------|
| AF_XDP 单 App | `./scripts/ops/start_af_xdp.sh restart 1` |
| AF_XDP 多 App | `./scripts/ops/start_af_xdp_multi.sh` |
| 查看状态 | `./scripts/ops/start_af_xdp.sh status` |
| 停止 | `./scripts/ops/start_af_xdp.sh stop` |
| DPDK | `./scripts/ops/start_dpdk.sh` |
| 干净重启 | `./scripts/ops/restart_clean.sh` |
| TAP（开发） | `ZLSTACK_BACKEND=tap ZLSTACK_ENABLE_AF_XDP=0 ./zig-out/bin/zlstackd` |
| 驱动自检 | `./zig-out/bin/zlstackd --validate-driver-mode` |

## 3. 一键诊断与采集

| 脚本 | 用途 |
|------|------|
| `scripts/diag/zlstack_doctor.sh` | 环境/配置/网卡/大页体检 |
| `scripts/diag/collect_diagnostic.sh` | 收集诊断包（日志、统计、系统信息） |
| `scripts/diag/host_numa_diagnose.sh` | NUMA 拓扑诊断 |
| `scripts/diag/enable_pcap_mirror.sh` | 开启 pcap 镜像抓包 |
| `scripts/soak/collect_soak_metrics.sh` | soak 指标采集 |

## 4. 故障场景与入口

| 现象 | 排查入口 |
|------|----------|
| AF_XDP 起不来 / ZeroCopy 不支持 | `--validate-driver-mode`；检查大页、内核参数、XDP 挂载与 redirect map |
| 联调不通（zlstack+zlink+zlwebserver） | [测试与限制](14-testing-and-limitations.md)、相关进程日志 |
| 并发/延迟瓶颈 | [性能与压测](12-performance.md)、`collect_tx_bottleneck.sh` |
| 配置项 | [配置参数指南](21-config-parameters-guide.md) |
| 空闲 stall / 假死 | 检查进程、连接和队列状态 |
| 资源泄漏/连接不回收 | mgmt `all-json` 看守恒；[运行时数据流](07-runtime-datapath.md) |
| 性能不达标 | [性能与压测](12-performance.md) |

## 5. 稳定性与混沌

| 脚本 | 用途 |
|------|------|
| `scripts/chaos/chaos_kill_test.sh` | 混沌杀进程（验证 App/daemon 隔离与自愈） |
| `scripts/ops/failover.sh` | 故障切换 |
| `scripts/soak/nightly_soak.sh` / `scripts/soak/nightly_cron.sh` | 夜间 soak / 定时任务（`scripts/zlstack-crontab`） |
| `scripts/soak/soak_48h_runner.sh` / `scripts/soak/benchmark_long_stable.sh` | 48h 长稳 |
| `scripts/gate/regression_gate.sh` / `scripts/gate/regression_test.sh` | 回归门禁 |

## 6. 可观测面速查

```bash
# 管理面命令（必须带 show 前缀，单行文本）
printf 'show all-json\n'  | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
printf 'show flow-json\n' | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
printf 'show stats\n'     | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock

# 动态调日志级别 / TAP 镜像 / sysctl 运行时参数
printf 'log set-level debug\n' | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
printf 'mirror status\n'       | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
printf 'sysctl list\n'         | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock
printf 'sysctl set zlink.tcp_msl_ms=250\n' | socat - UNIX-CONNECT:/var/run/zlstack-mgmt.sock

# 也可以使用 zlstack-cli（systemd 部署默认 socket 为 /run/zlstack/zlstack-mgmt.sock）
zlstack-cli sysctl
zlstack-cli sysctl set zlink.tcp_msl_ms=250

# 统计 CLI
./zig-out/bin/zlstat-bin          # 文本首行 format_version=1

# Prometheus（默认仅回环）
curl -s http://127.0.0.1:9100/metrics | head
```

视图与 `schema_version` 语义见 [11 可观测性](11-observability.md)。

## 7. 优雅退出

`zlstackd` 用 signalfd 同步接收 `SIGINT`/`SIGTERM`（不可用时回退 sigaction + 100ms 轮询），先停 UDS 服务再释放 runtime；`SIGPIPE` 被忽略，避免并发关闭 App UDS 写导致进程被杀。详见 [src/main.zig](../../src/main.zig)。

## 编写依据

- 脚本对照 `ls scripts/*.sh`（2026-10-30 实测）与 [scripts/README.md](../../scripts/README.md)
- 排障文档对照 `ls docs/*.md` 中 RUNBOOK/DEBUG/PLAYBOOK 系列
- 退出机制对照 [src/main.zig](../../src/main.zig) 主流程（信号处理、uds_server/mgmt_api/trace 生命周期）

---

[← 12 性能与压测](12-performance.md) · [Wiki 首页](Home.md) · [14 测试体系与已知限制 →](14-testing-and-limitations.md)
