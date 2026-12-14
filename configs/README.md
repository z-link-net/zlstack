# ZLStack 预设配置档（按并发与物理内存规模分级）

本目录提供开箱即用的 `zlstack.toml` 预设模板，避免在低内存环境沿用默认大内存参数导致 OOM 或大页分配失败。

## 预设一览

| 配置文件 | 适用内存 | 目标并发 | 队列 / 分片 | 每分片 `max_tcp_conn` | UMEM (`umem_size_mb × queues`) | 每连接 RX 环 |
|---|---|---|---|---|---|---|
| [zlstack-5k-min.toml](zlstack-5k-min.toml) | ≥ 512 MB（最低门槛） | 5,000 | 1 队列 / 1 分片 | 8,192 | 32 MB × 1 = 32 MB | 64 |
| [zlstack-2g.toml](zlstack-2g.toml) | 2 GB | 5,000 ~ 10,000 | 2 队列 / 2 分片 | 8,192（共 16,384） | 64 MB × 2 = 128 MB | 64 |
| [zlstack-4g.toml](zlstack-4g.toml) | 4 GB | 10,000 ~ 20,000 | 2 队列 / 2 分片 | 16,384（共 32,768） | 128 MB × 2 = 256 MB | 128 |
| [zlstack-8g.toml](zlstack-8g.toml) | 8 GB | 30,000 ~ 50,000 | 4 队列 / 4 分片 | 16,384（共 65,536） | 128 MB × 4 = 512 MB | 256 |
| [zlstack-16g.toml](zlstack-16g.toml) | 16 GB+ | 50,000 ~ 100,000+ | 4 队列 / 4 分片 | 16,384（共 65,536） | 256 MB × 4 = 1024 MB | 1024 |

## 运行时调优块

各预设的 `[global]` 段末尾附有一组注释形式的运行时超时/退避/容量键，覆盖连接回收、Ingress 流表与 CID 路由过期、UDP ARP 重试、控制面采样、IO/processing 循环与休眠、管理面导出节奏、App 队列容量、启动就绪与 AF_XDP 重试、UDS 控制面与 delivery、关停排空与统计采样等维度。默认值与改造前的硬编码一致，取消注释即可覆盖；也可用 `ZLSTACK_<字段名大写>` 环境变量覆盖（优先级更高）。完整字段与默认值见 [配置字段参考](../docs/CONFIG_REFERENCE.md)。

## 使用方式

1. 复制对应配置到 `zlstack/zlstack.toml`（或通过环境变量 `ZLSTACK_CONFIG` 指定路径）：
   ```bash
   cp configs/zlstack-5k-min.toml zlstack.toml
   ```
2. 根据实际环境修改 `[network].interface`（及按需取消注释 `ip` / `gateway`）。
3. 若开启 `hugepages = true`，请确保宿主机已预留足够的 2MB 大页（至少覆盖 `umem_size_mb × queue_count` 及 SHM 池余量）。容器或无大页环境可设 `hugepages = false`。
4. 各参数含义与约束详见 [配置参数逐项详解](../docs/wiki/21-config-parameters-guide.md)。
