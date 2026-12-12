# 08 ABI 与应用集成

> zlstack 对外暴露三层接口：**Zig API**（`zlstack.abi.zig_api`）、**C ABI**（`libzlstack.so` 导出符号）、**管理面 JSON**（UDS NDJSON）。
> 本页与 [08 abi app integration](08-abi-app-integration.md) 互为补充；量化数以源码为准（2026-10-30）。

## 1. 模块入口

[src/abi/](../../src/abi/)（14 文件、3,309 行）：

| 文件 | 行数 | 角色 |
|------|-----:|------|
| `zig_api.zig` | 1,746 | Zig 主 API（43 个 `pub fn`） |
| `v1_api.zig` | 340 | v1 ABI 生命周期/轮询/缓冲/配置（30 个 `pub fn`） |
| `c_api.zig` | 243 | `zl_*` C ABI（16 个导出符号） |
| `zstack_exports.zig` | 146 | `zstack_*` C ABI（26 个导出符号） |
| `zlcore_hooks.zig` | 174 | zlcore 消费的运行时钩子（`zlstack_*`） |
| `zig_api_events.zig` | 111 | `reap`/`reapBatch` |
| `zig_api_worker.zig` | 99 | worker 绑定 |
| `zig_api_udp.zig` | 84 | UDP 门面 |
| `zig_api_socket.zig` / `zig_api_port.zig` / `zig_api_diag.zig` | 67/56/51 | socket/port/diag 分片 |
| `app_runtime_adapter.zig` | 153 | App runtime 适配 |
| `perf_api.zig` | 17 | `zl_submit`/`zl_reap`（基准） |
| `zig_api_test.zig` | 22 | 测试辅助 |

## 2. Zig API（`zlstack.abi.zig_api`）

### 2.1 监听与连接

- `listen(port: u16) !ListenerHandle` —— 单 shard 监听
- `listenOnAllShards(port: u16) !void` —— 广播到所有 processing shard（对应 `bind_port_all`）
- `setListenerTag(handle, tag) !void`
- `resolveHost(host) !u32`
- `connect(remote_ip: u32, remote_port: u16) !ConnHandle` —— 主动连接
- `accept(listener_id) !ConnHandle` / `acceptBatch(listener_id, out_conns) usize`
- `injectAccepted(listener_id, flow_id) !ConnHandle` —— 测试/注入辅助

> 说明：`connect` 以源码签名 `(remote_ip, remote_port)` 为准；[08 abi app integration](08-abi-app-integration.md) 已于 2026-10-30 同步修正（此前记作 `connect(flow_id)`）。

### 2.2 收发

- `send(conn_id, buf) !usize` / `sendBatch(conn_id, bufs) !usize` / `sendBatchMulti(reqs) !usize`
- `recv(conn_id, out) !usize`
- 零拷贝：`recvZc(conn_id) !ZcBuffer`、`recvBatchZC(conn_id, out_buffers) !usize`、`releaseZcBuffer(handle) void`
- `flushAllTx() void`

`recvBatchZC` 返回的每个 buffer 都需 `releaseZcBuffer` 回收（守恒要求）。

### 2.3 事件推进与回收

- `wait(timeout_ms: i32) !usize` —— 阻塞推进
- `reap() ?Event` / `reapBatch(out: []Event) usize`（[zig_api_events.zig](../../src/abi/zig_api_events.zig)）
- `driveOnce()` / `driveOnceTimeout(ms)` / `driveAt(now_ns)` / `driveAtOn(conn_id, now_ns)` / `driveAndPublish()` / `driveAndPublishOn(worker_id)`
- `close(handle)` / `abort(handle)`
- 事件枚举（ABI v1 `EventType`，8 种）：`accept_ready`(1) `recv_ready`(2) `send_ready`(3) `closed`(4) `err`(5) `connected`(6) `udp_recv_ready`(7) `reset`(8)；`Event` 字段为 `typ` / `worker` / `conn_id?` / `listener_id?`。语义与应用侧用法见 [16 从 POSIX 迁移](16-posix-migration.md) §3。

### 2.4 UDP（[zig_api_udp.zig](../../src/abi/zig_api_udp.zig)）

- `udpOpen(local_port: u16) !UdpHandle`
- `udpSendTo(conn_id, dst_ip: u32, dst_port: u16, buf) !usize`
- `udpRecv(conn_id, out) !UdpRecv`（`UdpRecv = struct { n: usize, conn_id: UdpHandle }`）
- `udpClose(conn_id) !void`

### 2.5 worker / NUMA 绑定

`registerWorker(config) !u32`、`unregisterWorker(queue_id)`、`bindWorkerToQueue(...)`、`unbindWorkerFromQueue(queue_id)`、`bindToNumaNode(node_id)`、`getQueueManager()`、`getNumaManager()`、`setCurrentShardId(shard_id)`、`mapWorkerToActiveShard(...)`。

### 2.6 常用类型与状态

`ListenerHandle = u64`、`ConnHandle = u64`、`UdpHandle = u64`、`Event = core.completion.Completion`、`ZcBuffer = struct { data: []const u8, handle: *anyopaque }`。连接状态枚举：`init / bound / listening / connecting / connected / closing / closed / fallback`。

## 3. C ABI

### 3.1 `zl_*`（[c_api.zig](../../src/abi/c_api.zig)，16 符号）

`zl_init`、`zl_listener_create`、`zl_listener_create_all`、`zl_conn_open`、`zl_conn_send`、`zl_conn_send_batch`、`zl_conn_send_batch_multi`、`zl_conn_recv`、`zl_close`、`zl_flush`、`zl_wait`、`zl_get_global_stats`、`zl_get_runtime_info`、`zl_get_tcp_state`、`zl_buf_alloc`、`zl_buf_free`。

约定：失败返回 `0`（句柄）或 `-1`（长度/状态）；`errno` 经 `util.osErrToErrno(...)` 映射。

### 3.2 `zstack_*`（[zstack_exports.zig](../../src/abi/zstack_exports.zig)，26 符号）

分四类：
- **引擎生命周期**：`zstack_engine_create/destroy`、`zstack_is_initialized/is_running/get_state`、`zstack_signal_shutdown/wait_for_shutdown/on_shutdown`
- **轮询**：`zstack_poll_one/poll/poll_on/poll_batch`、`zstack_drive_once/drive_until_event`
- **缓冲区**：`zstack_buf_release/buf_release_batch/buf_pool_size/buf_pool_available/buf_capacity`
- **配置**：`zstack_set_log_level/set_logger/set_cpu_affinity/set_numa_node/set_max_connections/set_close_timeout/set_poll_timeout`

该层「仅限 ABI 适配」，运行行为仍在 `zig_api`。

### 3.3 zlcore 钩子（[zlcore_hooks.zig](../../src/abi/zlcore_hooks.zig)）

`__zlstack_runtime_ready`、`zlstack_buf_alloc/release/capacity/pool_size/pool_available`、`zlstack_wait_on(worker_id, timeout_ms)`、`zlstack_reap_on/reap_on_batch`、`zlstack_drive_once`。zlcore 的 zlstack backend 经这些符号驱动运行时。

## 4. 集成拓扑

```
应用（zlwebserver / 自定义） 
  └─ 经 zlstack-sdk（C ABI）或 zlcore（zlstack backend 经 C ABI 钩子）
       └─ libzlstack.so（zl_* / zstack_* / zlstack_* 导出）
            └─ UDS 控制面 + SHM 数据面 → zlstackd
```

- 下游**不导入 zlstack Zig module**，仅经 C ABI 链接（[README.md](../../README.md) §职责边界）
- `zlcore` 经 C ABI 链接，与 zlstack 的唯一契约是 `zlstack-abi` + `zlcore` 的 `ZLSTACK_IPC_PATH`（默认 `/var/run/zlstack.sock`）

## 5. 错误语义（高频）

`error.BadFd`（句柄无效/未绑定会话）、`error.WouldBlock`（非阻塞暂无数据/不可写）、`error.NotSupported`（当前 backend/路径不支持）、`error.NoMem`（资源耗尽）。错误码翻译经 `zlstack-abi` 的 `Error.fromZigError`。

## 6. 最小示例

```zig
const zlstack = @import("zlstack");
const api = zlstack.abi.zig_api;

pub fn main() !void {
    _ = try api.listen(8080);
    _ = try api.wait(10);
    while (api.reap()) |ev| { _ = ev; }
}
```

## 编写依据

- Zig API 函数签名对照 [src/abi/zig_api.zig](../../src/abi/zig_api.zig)（`pub fn` 行号 93–1612）及 udp/events 分片
- C ABI 符号清单对照 `grep pub export fn` on [c_api.zig](../../src/abi/c_api.zig)、[zstack_exports.zig](../../src/abi/zstack_exports.zig)、[zlcore_hooks.zig](../../src/abi/zlcore_hooks.zig)
- 类型/错误/示例对照 [08 abi app integration](08-abi-app-integration.md) §2/§4/§5

---

[← 07 运行时与数据路径](07-runtime-datapath.md) · [Wiki 首页](Home.md) · [09 IPC 控制面与 SHM 数据面 →](09-ipc-uds-shm.md)
