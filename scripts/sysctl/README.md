# sysctl/

| 文件 | 用途 |
|---|---|
| `90-zlstack.conf` | zlstackd/zlwebserver 运行所需的 sysctl 参数（由 `ops/install_systemd.sh` 安装到 `/etc/sysctl.d/`） |

## 约定

- 安装脚本会执行 `install -m 0644 ... /etc/sysctl.d/90-zlstack.conf` 并运行 `sysctl --system`。
- 修改前请确认与现场内核版本、内存与网卡配置兼容；不要在未评估的情况下直接覆盖生产值。
