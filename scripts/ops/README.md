# ops/ — 启动、部署与生命周期运维

| 脚本 | 用途 |
|---|---|
| `start_af_xdp.sh` | AF_XDP 生产级启停主入口（支持 `AF_XDP_RSS_MODE=check`） |
| `start_af_xdp_multi.sh` | 多端口/多实例启动辅助 |
| `start_dpdk.sh` | DPDK 驱动模式启动入口 |
| `start_zlstackd.example.sh` | zlstackd 启动脚本示例（后端由配置决定） |
| `restart_clean.sh` | 清理残存进程、SHM、UDS 后重启 |
| `failover.sh` | 模拟故障转移与网络重路由自愈 |
| `install_systemd.sh` | 安装二进制/配置/BPF，创建非 root 用户并启用 systemd unit |
| `owned_process.py` | PID + starttime + pidfd 的受监管进程身份校验库 |
| `test_owned_process.py` | 上述身份校验的回归测试 |
| `test_start_guard.sh` | 启动前置检查与停止失败保护的模拟测试 |

## 约定

- 启停脚本通常需要 root 或对应 capability；`start_dpdk.sh start` 发现已有 daemon/业务进程时拒绝启动。
- `install_systemd.sh` 支持 `--prefix`、`--conf-dir`、`--user`、`--dry-run`；其中 `zlwebserver.service`
  模板从 `../zlwebserver/scripts/` 读取。
- 统一入口：`./scripts/zlstack.sh run start_af_xdp.sh start`。
