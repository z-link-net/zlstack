# 09 IPC 控制面与 SHM 数据面

> zlstack 与 App 之间是**进程边界**：控制走 UDS（Unix Domain Socket），数据走共享内存
> （App SHM 池 v7 的 RX/控制环 + 独立的 Shard-Direct region `ZLSD` v1）+ eventfd/futex 唤醒。
> 契约唯一归属 [zlstack-abi](../../../zlstack-abi/)，本页按源码核对（2026-12-31）。

## 1. 通道

| 通道 | 路径/介质 | 用途 |
|------|-----------|------|
| 应用控制面 UDS | `cfg.ipc_path`（默认 `/var/run/zlstack.sock`） | register/bind/connect/accept/close/shard_direct_attach 等请求-响应 |
| 管理面 UDS | `cfg.mgmt_path`（默认 `/var/run/zlstack-mgmt.sock`） | 只读 JSON 视图（见 [11 可观测性](11-observability.md)） |
| App SHM 池（v7） | `AppControlShm` + RX 子环 + UDP 子环 | daemon→App 事件/数据/生命周期零拷贝流转（池内 `tx_ring` 契约保留但生产 TX 已不写） |
| Shard-Direct region | `ZLSD` v1（`shard_direct_attach` memfd） | App→daemon TX 唯一生产路径：per-(worker, shard) `app_tx_submit` / `app_result_release` SPSC lane（默认环 256，槽步长 128B，lane 控制块 256B） |
| 唤醒 | per-worker RX eventfd（协商 v4）+ 池 v7 `app_sleep_slots[17]`；Shard-Direct `wake_seq` futex | 按需唤醒，避免每轮 syscall |

默认路径常量在 [src/config.zig](../../src/config.zig)：`DEFAULT_IPC_PATH = "/var/run/zlstack.sock"`、`DEFAULT_MGMT_PATH = "/var/run/zlstack-mgmt.sock"`。

## 2. 控制面实现

[src/ipc/](../../src/ipc/)（35 文件、11,077 行；2026-12-31 实测），核心在 `src/ipc/uds/`（34 文件）：

| 文件 | 职责 |
|------|------|
| `server.zig` / `io.zig` / `handler.zig` | UDS 服务端、事件循环、请求分发 |
| `register.zig` | App 注册（分配 app_id、绑定 SHM、lend ring 配置、强制 `requested_abi_version >= 5` 并回置 `NEG_CAP_SHARD_DIRECT`） |
| `shard_direct_attach.zig` | 创建/初始化/销毁 Shard-Direct 独立 region（memfd） |
| `bind.zig` / `connect.zig` / `accept.zig` / `close_conn.zig` | 端口绑定、连接建立/接受/关闭 |
| `app.zig` / `app_registry.zig` / `state*.zig` | App 对象、注册表与全局状态（`global_apps`、`global_listeners`、`app_id_bitmap`） |
| `shm_forward.zig` | SHM 流量转发（`forwardShmTraffic`/`forwardShmTrafficBudgeted`）与向 RX 环直投 |
| `delivery_route.zig` / `delivery_ack.zig` / `delivery_flush.zig` | 投递路由、交付 ACK、交付 flush |
| `completion_scan.zig` / `reaped_traffic.zig` | 完成扫描、已回收流量 |
| `tx_dispatch.zig` / `tx_schedule.zig` / `retry_wake.zig` | TX 调度/唤醒与交付重试唤醒（旧 `tx_drain*.zig` 已移除） |
| `conn_install.zig` / `epoll_register.zig` / `eventfd_pool.zig` / `limits.zig` | 连接安装、epoll 注册、eventfd 池、上限 |
| `handoff.zig` | 零停机连接迁移/热接管（`handoff_takeover`） |
| `traffic_retry.zig` / `cleanup.zig` / `util.zig` / `worker_tables.zig` / `cfg_injection.zig` | 重试、清理、工具、worker 表、配置注入 |
| `uds_server.zig`（上一层） | 仅 re-export `server.start/stop` 与 `shm_forward` |

## 3. 控制面消息类型（`IpcMsgType`，1..18，19 空缺）

来自 [zlstack-abi ipc.zig](../../../zlstack-abi/src/ipc.zig) `IpcMsgType = enum(u8)`：

| 值 | 名称 | 含义 |
|---:|------|------|
| 1 | `register_app` | App 注册（分配 app_id、映射 SHM；强制 v5+Shard-Direct；按能力下发 eventfd） |
| 2 | `bind_port` | 绑定 TCP 监听端口到单 shard |
| 3 | `connect_req` | 主动连接请求 |
| 4 | `accept_conn` | accept 单个连接（v2 带对端地址/代际） |
| 5 | `close_conn` | 关闭单个连接 |
| 6 | `async_event` | 服务端 → App 异步事件 |
| 7 | `register_async` | 二次 connect 建立纯 async_event 通道 |
| 8 | `bind_port_all` | 广播绑定到所有 processing shards |
| 9 | `register_worker` | 注册 worker 并分配 AF_XDP 队列 |
| 10 | `bind_udp_port` | 绑定 UDP 端口 |
| 11 | `handoff_takeover` | 零停机连接迁移/热接管 |
| 12 | `accept_conn_batch` | 批量 accept（至多 `ACCEPT_BATCH_MAX=64`，v2 总 2504B） |
| 13 | `close_conn_batch` | 批量 close（至多 `CLOSE_BATCH_MAX=32`，防 FIN 洪峰 UDS 拥塞） |
| 14 | `share_umem` | daemon 共享 UMEM memfd 给 App（直接 UMEM 借出零拷贝 TX） |
| 15 | `set_tls_crypto` | 下发对称密钥开启网卡硬件 Inline TLS 卸载（daemon 显式回 NOT_SUPPORTED，未实现） |
| 16 | `get_dns_config` | 返回 `[dns]` 上游给 App/zldns（需 `NEG_CAP_DNS_CONFIG`） |
| 17 | `bind_udp_auto` | daemon 选择独占临时 UDP 端口并返回 listener（需 `NEG_CAP_UDP_AUTO`） |
| 18 | `shard_direct_attach` | 分配并下发 Shard-Direct region memfd（需 `NEG_CAP_SHARD_DIRECT`；成功回 1 fd） |

消息头 `IpcHeader` 带 `magic = 0x5A4C5354`（"ZLST"），单条记录上限 `MAX_IPC_RECORD_BYTES = 4096`（AcceptBatch v2 2504B 所需）。
旧 `prepare_udp_ownership=18` / `activate_udp_ownership=19` 已退役；值 18 已复用为 `shard_direct_attach`。

> `set_tls_crypto` 在 handler 中显式回 `SetTlsCryptoResp{status=NOT_SUPPORTED}`（不再落入未知消息分支），
> 硬件 Inline TLS 卸载仍未实现。

## 4. 异步事件类型（`AsyncEventType`，5 种）

`accept_ready`(1)、`connected`(2)、`closed`(3)、`err`(4)、`send_ready`(5)（发送窗口可用）。`AsyncEvent` 结构：`{ event_type, reserved[7], handle }`，`handle` 为 listener_id 或 conn_id。

> 注意区分两套枚举：UDS 异步通知是 `AsyncEventType`（5 种）；进程内 Zig API 的 `Event.typ` 是 ABI v1 `EventType`（8 种，另有 `recv_ready` / `udp_recv_ready` / `reset`）。对照见 [16 从 POSIX 迁移](16-posix-migration.md) §3。

## 5. SHM 数据面

来自 [zlstack-abi shm_control.zig](../../../zlstack-abi/src/shm_control.zig)：

- `SHM_MAGIC = 0x5A4C5343`（"ZLSC"）
- `SHM_ABI_VERSION_1 = 1`（固定容量 32768）→ `SHM_ABI_VERSION_2 = 2`（扩展动态 65536/131072，`SHM_CAP_DYNAMIC_RING`）
- `AppControlShm.RING_CAPACITY = 32768`、`RING_MASK = 32767`
- `AppAcceptEntry` 携带 `rx_ring_offset` / `tx_ring_offset`（该连接私有/分片 RX/TX SHM 队列偏移）
- `AppCloseEntry.FLAG_RST=0x0001` / `FLAG_FIN=0x0000`

数据面处理在 [src/ipc/uds/shm_forward.zig](../../src/ipc/uds/shm_forward.zig)：worker 侧经 `forwardShmTrafficBudgeted` 按预算转发 SHM 流量到引擎。单轮预算默认 `512`，可用环境变量 `ZLSTACK_SHM_FWD_BUDGET` 覆盖（进程内首次读取后原子缓存；`0`/非法值回落 `512`，见 [21](21-config-parameters-guide.md) §13）。

### 5.1 Shard-Direct region 与 TX/RX 数据面

- 布局：`ZLSD` v1，header 128B + per-(worker, shard) 2 条 lane × 256B + slot 128B × lane × capacity；
  默认 `worker_count=4, shard_count=4, ring_capacity=256`；与 App 池 v7 独立，不改池 `layout_hash`。
- 注册门控：`registerAppTransaction` 要求 `requested_abi_version >= 5`（否则 `NotSupported`），
  响应回置 `NEG_CAP_SHARD_DIRECT`；客户端随后发 `shard_direct_attach` 取得 memfd。
- TX：`zlcore` `shard_direct_tx.pushCopy/pushLent` 写入 `app_tx_submit` lane；AppShard 在
  `runtime/app/shard_direct_consume.zig` 直接消费（partial/WouldBlock 保留 pending 重试，
  受 `tx_submit_budget_bytes`/`tx_submit_budget_time_us` 约束，pending 退避
  `shard_direct_pending_retry_us=50`）。旧 `tx_drain*.zig` / `lent_async_lane.zig` 与
  `shard_direct_enabled` / `lent_async_tx` 配置已删除。
- RX：AppShard 内部 typed RX 已收敛为 pull-only SPSC（`runtime/app/app_runtime_rx_drain.zig` +
  `io/rx_spsc_lane.zig`）；App worker 主动 `shardDrainTypedRx` 拉取，空闲按
  `rx_pull_short_idle_us=250` / `rx_pull_deep_idle_ms=1` 退避；`rx_handoff`、
  `runtime_rx_mailbox` 与 `rx_spsc` 开关已删除。池内 RX 子环仍用于 daemon→App 的事件/交付。
- 调度：per-App 字节 DRR（`app_tx_quantum_bytes`/`app_tx_deficit_cap_bytes`/`app_tx_max_burst_bytes`）；
  RX 属主命令预算 `rx_owner_command_budget=64`。

## 6. 容量与上限（`uds/state.zig`）

| 常量 | 值 | 含义 |
|------|---:|------|
| `MAX_APPS` / `MAX_DRAIN_APPS` | 16 | 最大 App 数 |
| `MAX_SHARDS` | 16 | 最大 shard 数 |
| `MAX_CONNS_PER_SHARD` | 131,072 | 每 shard 最大连接 |
| `MAX_EPOLL_EVENTS` | 32 | epoll 单轮最大事件 |
| `MAX_PENDING_ASYNC` | 256 | 待发异步事件上限 |
| `TX_DISPATCH_CAPACITY` | 8,192 | TX dispatch 队列容量 |
| `DELIVERY_ACK_CAPACITY` | 8,192 | 投递 ACK 队列容量 |

这些上限同时约束 `config.max_apps_limit = 16`（[src/config.zig](../../src/config.zig)）。

## 7. 隔离与 teardown

- 每个 App 独立 SHM pool / socket / eventfd / conn 归属；`app_id_bitmap` 管理 app_id 分配（`allocateAppId`）
- App 崩溃/重启只回收该 App 资源，不连坐其它 App（`cleanup.zig`、`reaped_traffic.zig`、`cascade_reaper`）
- 测试：`uds_server_test.zig`、`app_crash_test.zig`、`shm_pool_test.zig`、`shm_ring_test.zig`

## 编写依据

- 消息/事件枚举值逐条对照 [zlstack-abi ipc.zig](../../../zlstack-abi/src/ipc.zig) 与 `contract/zlstack-contract.json`（2026-12-31）
- SHM/Shard-Direct 常量对照 [zlstack-abi shm_control.zig](../../../zlstack-abi/src/shm_control.zig) 与 [shard_direct_shm.zig](../../../zlstack-abi/src/shard_direct_shm.zig)
- 容量上限与文件清单对照 [src/ipc/uds/state.zig](../../src/ipc/uds/state.zig) 与 `ls src/ipc/uds/`（34 文件；`src/ipc/` 35 文件 11,077 行）
- 默认路径对照 [src/config.zig](../../src/config.zig) 12-13、206 行

---

[← 08 ABI 与应用集成](08-abi-app-integration.md) · [Wiki 首页](Home.md) · [10 配置体系 →](10-configuration.md)
