# 16 从 POSIX socket 迁移

> 面向存量应用：把 `socket / bind / listen / accept / read / write / epoll_wait` 迁到 zlstack 的 **`<u64 句柄 + 事件泵 + 显式推进>`** 模型。
> 本页签名与语义对照当期源码（2026-10-30）；绑定层可用 Zig API（`zlstack.abi.zig_api`）或 C ABI（`zl_*`）。

## 1. 五条根本差异

| POSIX 习惯 | zlstack 模型 | 说明 |
|------------|--------------|------|
| `int fd` | `u64` 句柄 | 句柄编码：bit 0-46 槽位下标、bit 47 类型（0=conn / 1=listener）、bit 48-63 shard；`0` 为 INVALID。**不可 dup / poll / select** |
| 阻塞 `read` | `recv` 返回 `error.WouldBlock` | 必须先拿到 `recv_ready` 事件再收 |
| `epoll_wait` | `wait(timeout_ms)` + `reap/reapBatch` | `wait` 先推进协议栈，再返回各 shard 待取事件总数 |
| `close(fd)` | `close(handle)` | 关闭后仍需继续推进运行时，完成 TX flush 与资源回收（守恒判据 `alloc == close == destroy`） |
| `setsockopt` 调优 | 配置项 / 构建选项 | 见 [10 配置体系](10-configuration.md)、[03 构建·测试·门禁](03-build-test-gates.md) |

句柄是**带类型与 shard 的编码值**，只能由 API 返回并原样回传；不要自行拼装，也不要与 fd 混用（fd `0` 是 stdin，句柄 `0` 是无效）。

## 2. 调用对照

| POSIX | zlstack（Zig API） | 备注 |
|-------|--------------------|------|
| `socket + bind + listen` | `listen(port) !ListenerHandle` | 只绑一个 shard（按 `current_app_shard_id` 或端口哈希选择） |
| `bind` 到全部 worker | `listenOnAllShards(port) !void` | 广播到所有带 engine 的 shard；IO worker 跳过 |
| `accept` | `accept(listener_id) !ConnHandle` / `acceptBatch(listener_id, out)` | 无待接受连接返回 `error.WouldBlock`；`bind_port_all` 场景会自动遍历其它 shard 的 accept 队列 |
| `connect` | `connect(remote_ip: u32, remote_port: u16) !ConnHandle` | 立即失败映射为 `error.WouldBlock`；建立成功以 `connected` 事件通知 |
| `read` / `recv` | `recv(conn_id, out) !usize` | 先消费 `recv_ready`；无数据返回 `WouldBlock` |
| `write` / `send` | `send(conn_id, buf) !usize` | 发送窗口不足返回 `WouldBlock`（内部会先 flush 再重试一次） |
| 零拷贝接收 | `recvZc(conn_id) !ZcBuffer`、`recvBatchZC(conn_id, out) !usize` | 每个 buffer 必须 `releaseZcBuffer(handle)` |
| `close` | `close(handle) !void`、`abort(handle)` | `close` 走正常关闭，`abort` 直接放弃 |
| `socket(AF_INET, SOCK_DGRAM)` | `udpOpen(local_port) !UdpHandle` | 数据报就绪发 `udp_recv_ready` |
| `sendto` | `udpSendTo(conn_id, dst_ip, dst_port, buf) !usize` | |
| `recvfrom` | `udpRecv(conn_id, out) !UdpRecv` | 返回 `{ n, conn_id }` |
| `close`（UDP） | `udpClose(conn_id) !void` | |

C ABI 一一对应：`zl_listener_create` / `zl_listener_create_all` / `zl_conn_open` / `zl_conn_send[_batch|_batch_multi]` / `zl_conn_recv` / `zl_close` / `zl_wait` / `zl_flush` / `zl_get_tcp_state`（详见 [08 ABI](08-abi-app-integration.md)）。

## 3. 事件语义（ABI v1 `EventType`，8 种）

`Event`（即 `Completion`）字段：`typ`、`worker`、`conn_id ?u64`、`listener_id ?u64`。`reap` 会把 `conn_id` / `listener_id` 重新编码为带 shard 的全局句柄后返回。

| 值 | 事件 | 含义 | 应用动作 |
|---:|------|------|----------|
| 1 | `accept_ready` | 有新连接待接受（带 `listener_id`） | 调 `accept` / `acceptBatch` |
| 2 | `recv_ready` | 连接有数据可读 | `recv` 或 `recvBatchZC` |
| 3 | `send_ready` | 发送窗口恢复 | 继续 `send` 积压数据 |
| 4 | `closed` | 连接已关闭 | 释放应用侧资源并 `close` |
| 5 | `err` | 连接错误 | 记录后 `close` |
| 6 | `connected` | 主动连接建立成功 | 开始发送请求 |
| 7 | `udp_recv_ready` | UDP 数据报就绪 | `udpRecv` |
| 8 | `reset` | 连接被重置 | 按错误路径 `close` |

> 与多进程 UDS 用的 `AsyncEventType`（5 种）不是同一枚举，切勿混用；对照见 [09 IPC](09-ipc-uds-shm.md) §4。

## 4. 事件循环改写模板

```zig
const api = @import("zlstack").abi.zig_api;

pub fn serve() !void {
    const listener = try api.listen(8080);
    var buf: [64 * 1024]u8 = undefined;

    while (true) {
        _ = try api.wait(10); // 推进协议栈并等待事件（毫秒）
        while (api.reap()) |ev| {
            switch (ev.typ) {
                .accept_ready => {
                    const lid = ev.listener_id orelse continue;
                    const conn = api.accept(lid) catch |err| switch (err) {
                        error.WouldBlock => continue,
                        else => return err,
                    };
                    _ = conn; // 新连接随后以 connected / recv_ready 事件驱动
                },
                .recv_ready => {
                    const conn = ev.conn_id orelse continue;
                    const n = api.recv(conn, buf[0..]) catch |err| switch (err) {
                        error.WouldBlock => continue, // 事件与数据不是严格一一对应
                        else => return err,
                    };
                    _ = try api.send(conn, buf[0..n]); // 回显
                },
                .closed, .err, .reset => {
                    if (ev.conn_id) |conn| api.close(conn) catch {};
                },
                else => {},
            }
        }
    }
}
```

要点：
- `wait` 的返回值是「待取事件总数」，不是就绪 fd 数；真正的数据用 `reap` 取。
- 每次 `recv` 只取当前可用数据，`WouldBlock` 是正常分支。
- `send` 返回 `WouldBlock` 表示发送窗口不足，应退回事件循环等 `send_ready`，不要忙等。
- 批量场景用 `reapBatch(out)` / `acceptBatch` / `sendBatch` 降低每次调用的开销。

## 5. 零拷贝接收的释放纪律

1. `recvZc` / `recvBatchZC` 取得的 `ZcBuffer` 指向共享内存（可能来自 UMEM 借出）；
2. 处理完必须调用 `releaseZcBuffer(buffer.handle)`；
3. 忘记释放会耗尽 buffer lease，最终 `recv...ZC` 失败或吞吐塌陷；
4. 不要把 `ZcBuffer.data` 的切片留到释放之后使用。

## 6. 多 shard / 多进程

- **单进程多 shard**：`listen` 只绑一个 shard；需要全 shard 监听用 `listenOnAllShards`，`accept` 会自动扫描各 shard 的 accept 队列。
- **多进程**：应用不链接 libzlstack，而是经 UDS 向 `zlstackd` 注册（`register_app` / `bind_port` / `accept_conn` / `close_conn`），事件经 SHM/eventfd 回投；契约见 [09 IPC](09-ipc-uds-shm.md) 与 `zlstack-abi`。
- **C ABI 消费者**（zlcore / SDK）：走 `zl_*` / `zlstack_*` 等价函数；zlcore 的 zlstack backend 用 `zlstack_wait_on(worker_id, timeout)` + `zlstack_reap_on[_batch]` 按 worker 驱动与收割（[zlcore direct_socket.zig](../../../zlcore/src/backends/zlstack/direct_socket.zig)）。

## 7. 错误语义对照

| POSIX | zlstack error | 典型场景 |
|-------|---------------|----------|
| `EAGAIN` / `EWOULDBLOCK` | `error.WouldBlock` | 无数据可读、发送窗口不足、无待接受连接 |
| `EBADF` | `error.BadFd` | 句柄无效 / 未绑定 / 运行时未初始化 |
| `EADDRINUSE` | `error.AddressInUse` | 端口已被监听（重复 bind） |
| `ENOTSUP` | `error.NotSupported` | 当前 backend 或路径不支持（如 shard 无 engine） |
| `ENOMEM` | `error.NoMem` | 资源耗尽（连接/缓冲/大页不足） |

C ABI 层失败返回 `0`（句柄）或 `-1`（长度/状态），`errno` 经 `util.osErrToErrno(...)` 映射。

## 8. 迁移检查清单

- [ ] 所有 fd 变量替换为 `u64` 句柄，且只使用 API/事件返回的值，不自行拼装
- [ ] `epoll_wait` 主循环改为 `wait(timeout)` + `reapBatch`
- [ ] `recv_ready` 后 `recv`，`WouldBlock` 不当作错误
- [ ] `send` 的 `WouldBlock` 退回事件驱动，等 `send_ready`
- [ ] `recvZc` / `recvBatchZC` 与 `releaseZcBuffer` 严格配对
- [ ] 关闭流程：`close` 后继续 `wait` 推进，直到 `closed` 且资源回收
- [ ] 多 shard 场景确认用 `listenOnAllShards` 而非单次 `listen`
- [ ] 多进程应用改走 UDS 控制面（[09](09-ipc-uds-shm.md)），不直接调用进程内 API

## 编写依据

- 句柄编码对照 [zlstack-abi handle.zig](../../../zlstack-abi/src/handle.zig)（bit 0-46 / 47 / 48-63，`INVALID=0`）
- 事件枚举对照 [zlstack-abi event.zig](../../../zlstack-abi/src/event.zig) `EventType` 1-8；`Completion` 结构对照 [src/core/completion.zig](../../src/core/completion.zig)
- `wait` / `reap` 对照 [src/abi/zig_api.zig](../../src/abi/zig_api.zig) 1108 行与 [zig_api_events.zig](../../src/abi/zig_api_events.zig) 13/93 行
- `accept` / `send` 错误语义对照 [zig_api.zig](../../src/abi/zig_api.zig) 631-663、766-802 行；`listenOnAllShards` 对照 302-330 行
- UDP 对照 [zig_api_udp.zig](../../src/abi/zig_api_udp.zig)；C ABI 对照 [c_api.zig](../../src/abi/c_api.zig)

---

[← 15 源码地图与术语表](15-source-map-glossary.md) · [Wiki 首页](Home.md)
