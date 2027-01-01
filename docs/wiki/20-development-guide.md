# 20 开发指南与贡献规范

> 本页是 zlstack 开发者的必读约束清单与编码规范。依据 AGENTS.md（`zlstack/AGENTS.md` 当前工作树缺失）、[20 development guide](20-development-guide.md) 与源码约定整理（2026-10-30）。

## 1. 不可破坏的约束

以下约束是 zlstack 的**架构安全底线**，违反将导致数据面竞态、内存泄漏或性能崩塌：

| 约束 | 说明 | 依据 |
|------|------|------|
| **数据面禁 Future** | AF_XDP/XSK/SPSC/per-core 路径禁止 `std.Io.Future`/`Group`；控制面（UDS/生命周期/低频 timer）才用 Zig 0.16 `std.Io` 原语 | AGENTS.md |
| **单生产者 SHM RX ring** | 每 App 只有一个 Processing Worker 写 SHM RX ring，勿改 `rxReserve` 为多写入者 | AGENTS.md |
| **TCP flow RX queue affinity** | 同一 TCP flow 的所有包必须 steering 到同一 RX queue，禁用时间/round-robin 分发 | AGENTS.md |
| **app_shard_id 区间** | `app_shard_id = io_worker_count + (app_id - 1) % 16`，必须落在非 IO worker 区间 | AGENTS.md |
| **模块边界** | 应用层/控制层/ABI 层不得直接 `@import("zlink")`（仅允许 adapter、backend 包类型与 runtime 协议 owner 引用）；越界由 `audit_app_ipc_deps.sh` fail-closed | AGENTS.md + 脚本 |
| **backend init 无回退** | `backend.init()` 失败直接退出，**无自动回退**（CONTRACT） | ARCHITECTURE.md §4 |
| **zlink 单线程** | `Config.single_threaded` 默认 `true`，禁止改为 `false` 来"支持"跨线程调用 | ARCHITECTURE.md §4.1 |
| **g_runtime 发布** | `bootstrap.g_runtime` 通过 `g_runtime_ready`（release/acquire）配对发布，禁止直接读写 `g_runtime` 本体 | ARCHITECTURE.md §7.3 |

## 2. 验证命令（唯一入口）

```bash
# 单元/集成测试（改动必跑）
zig build test

# 本地 fail-closed 门禁
./scripts/gate/ci_gate.sh

# 双机连通性回归
./scripts/gate/regression_test.sh

# 模块边界静态审计
./scripts/gate/audit_app_ipc_deps.sh

# DPDK 后端编译门禁
./scripts/gate/check_dpdk_compile.sh

# C ABI 符号导出验证
zig build test-abi-exports
```

## 3. 代码规范

### 3.1 日志

| 级别 | 使用场景 | 限流 |
|------|----------|------|
| `log.err` | 门禁依赖的严重错误 | **不做限流** |
| `log.warn` | 热路径告警 | **必须** 走 `common/rate_limit_log.zig` |
| `log.info` | 启动/关闭/生命周期 | 无限制 |
| `log.debug` | 调试细节 | 仅 Debug 编译 |
| `std.debug.print` | stderr 直接输出 | 仅供调试，不进生产 |

> 热路径（rx/tx/worker_loop）的逐包/逐批次 warn 必须降级为 `std.log.debug` 或走 `rate_limit_log`，避免日志风暴。[[memory:17929449572761480229]]

### 3.2 全局状态

- `src/` 仍有约 177 处 `pub var`，新增状态**优先放入** `Config` / `RuntimeContext` / 模块内 `threadlocal`
- **禁止新增跨 shard 无锁写入的全局变量**
- RX 热路径的 `threadlocal` 计数跨线程不可求和；需要全局计数时用 `observability/stats.zig` 聚合快照

### 3.3 超大文件管理

| 文件 | 行数 | 拆分状态 |
|------|------|----------|
| `runtime/app/app_runtime.zig` | ~1900 | 已拆出 `app_runtime_accept/send/rx_drain/lifecycle/query/registry/lanes/shard` |
| `config.zig` | ~1514 | 已拆出 `config/backend_config/ipc_config/obs_config/worker_config/toml_validate` |
| `abi/zig_api.zig` | ~1746 | 已拆出 `zig_api_events/socket/port/diag/udp/worker` |
| `backend/af_xdp/main.zig` | 大 | 已拆出 27 个子模块 |
| `ipc/uds_server.zig` | 大 | 已拆出 `uds/` 下 23 个子文件 |

> 新增逻辑优先拆到同目录子模块并由原文件 `pub` 引用，避免继续堆叠。文件超过 1200 行时参考 [20 development guide](20-development-guide.md) 拆分。

### 3.4 内存安全

- `close` 后仍需继续推进运行时，完成 TX flush 与资源回收（守恒判据 `alloc == close == destroy`）
- ARP pending queue PacketBuf 泄漏：`arp.zig` 的 `remove()`/`lookup()` 过期/`gc()` 过期/`allocSlot()` LRU 驱逐四条路径均需 `freePendingQueue()` [[memory:17929449572761480229]]
- detached TX ledger 回收语义：`flushEngineTx` 按提交描述符数释放，部分发送失败由 `detached_tx_ledger` 兜底
- 密钥材料退出前 `@memset` 清零

### 3.5 平台约束

- **仅支持 Linux**：直接使用 `std.os.linux`、AF_XDP/XSK、BPF pin、`mmap`/大页
- 无 macOS/Windows/BSD 移植层
- 内核版本要求：AF_XDP 需 5.4+

## 4. Zig 0.16 注意事项

以下是项目中遇到的 Zig 0.16 特有注意事项 [[memory:17913002874651982433]] [[memory:17929358223931783077]]：

| 注意 | 说明 |
|------|------|
| `std.crypto.Ghash` | 而非 `std.crypto.ghash.Ghash` |
| `std.crypto.core.modes.ctr` | 而非直接 `modes` |
| `std.crypto.timing_safe.eql` | 而非 `std.crypto.utils.timingSafeEql` |
| `Sha256.digest()` | 不存在，用 `Sha256.hash()` |
| `hkdfExpandLabel` 的 len | comptime 参数，需分支处理 |
| `X25519.KeyPair.generate` | 需要 `std.Io`，用 `generateDeterministic` 替代 |
| AEAD encrypt/decrypt | key 和 tag 参数需要值类型用 `[N]u8.*` 解引用 |
| `pub usingnamespace` | 文件顶层不可用，需用 `pub const` 逐个 re-export |
| `ngtcp2_conn_set_keep_alive_timeout` | 在 ngtcp2 1.25.0 中可用 |
| 数组初始化 | 用 `[_]DynEntry{.{...}} ** MAX_ENTRIES` 语法 |
| `std.Thread.Mutex` | 不存在，用 FutexMutex（Linux futex 实现） |

## 5. 提交前检查清单

- [ ] `zig build test` 通过（0 fail / 0 leak / 0 `log.err`）
- [ ] `zig build -Doptimize=ReleaseFast` 通过
- [ ] `./scripts/gate/ci_gate.sh` 通过
- [ ] `./scripts/gate/audit_app_ipc_deps.sh` 通过（无越界 import）
- [ ] 双后端验证：`-Dbackend=tap`（离线 CI）+ `-Dbackend=af_xdp`（生产路径）
- [ ] DPDK 涉及时：`./scripts/gate/check_dpdk_compile.sh` 通过
- [ ] 新增文档顶部标注状态（`CURRENT / TARGET / RUNBOOK / HISTORICAL`）
- [ ] 性能数据引用 `docs/dual-host-benchmark.md` 口径
- [ ] 新增 `pub var` 前确认是否可放入 `Config` / `RuntimeContext`
- [ ] 热路径日志无 `log.warn`（降级为 `debug` 或走 `rate_limit_log`）

## 6. 文档约定

| 约定 | 说明 |
|------|------|
| 状态标记 | 新增文档顶部标注 `CURRENT / TARGET / RUNBOOK / HISTORICAL` 之一，并写明日期 |
| 架构冲突 | 先核对当前源码、测试和 [架构文档](04-architecture.md)，再同步更新导航 |
| 性能数据 | 只引用 `dual-host-benchmark.md` 的口径，避免散落多处冲突数字 |
| 语言约定 | 中文为权威版本；英文为参考译文，可能滞后 |
| 链接校验 | `python3 scripts/gate/check_doc_links.py` 必须通过 |

## 7. AF_XDP 联调边界

调试 `zlstackd + zlwebserver` 的 AF_XDP 用户态链路时：

- **正确验证目标**：XDP 已挂载、`zlstackd` 完成启动并注册 UDS、`zlwebserver` 完成控制面注册、redirect map 已写入目标端口、用户态链路能收发流量
- **不要用** `ss -lntp` 是否显示 8080 判断 AF_XDP 是否通；不要把内核 TCP 监听当作成功路径
- **调试顺序**：XDP 挂载 + redirect map → `zlstackd`/`zlwebserver` UDS 注册与 IPC → 用户态 HTTP 响应 → 压测

## 8. 性能调优禁忌

以下优化尝试已实测验证为**有害或无效**，不应重复 [[memory:17912335578447153437]] [[memory:17912071875198503722]]：

| 禁忌 | 原因 |
|------|------|
| 修改 `worker_idle_spin_count`（默认 16） | 16→256 导致 QPS 从 43900 降至 12810（-71%） |
| 修改 `worker_idle_sleep_min_us`（默认 100） | 100→10 导致严重性能回退 |
| 修改 accept 水位 85%→92% + 批量 64→128 | 20K 从 29K 塌陷到 459 QPS |
| 移除 P0-FASTPATH 中 `shardReclaimSingleConn` | 让连接走 stale 链表 10ms 回收，QPS 下降 23-30% |
| 异步延迟回收 | 导致 SessionTable 槽位饥饿 |
| 移除 `close_conn.zig` 的 `!is_runtime_handle` 守卫 | 导致双重调用引入锁竞争，4-5 倍性能回退 |

## 编写依据

- 约束清单对照 AGENTS.md（`zlstack/AGENTS.md` 当前工作树缺失） §不可破坏的约束
- 验证命令对照 AGENTS.md（`zlstack/AGENTS.md` 当前工作树缺失） §验证命令
- 代码规范参照跨仓风格门禁；冻结规范原文需恢复。
- Zig 0.16 注意事项对照项目记忆中的开发经验
- 提交清单对照 AGENTS.md（`zlstack/AGENTS.md` 当前工作树缺失） 与 [20 development guide](20-development-guide.md)

---

[← 19 生态项目概览](19-ecosystem-projects.md) · [Wiki 首页](Home.md) · [21 配置参数逐项详解 →](21-config-parameters-guide.md) · [15 源码地图与术语表 →](15-source-map-glossary.md)
