# 19 生态项目概览

> zlstack 不孤立存在——它是 z-link-net 全栈生态的核心运行时。本页梳理 8 个同级子项目与 zlstack 的关系（2026-10-30 核查）。
> 全局架构图见 [README.md](../../README.md) §一。

## 1. 生态全景

```
┌───── 应用层 ──────────────────────────────────────────┐
│  zlwebserver (HTTP/1.1·H2·H3)  zlquic (协议库，被 zlcore 引用) │
│  Custom Apps (via zlstack-sdk)                       │
└──────────┬──────────────────────────┬────────────────┘
           │                          │
┌──── 门面/SDK 层 ────┐    │
│  zlcore (双后端门面)  │    │  zlstack-sdk (多语言 SDK)
│  zlstack-cli (CLI)   │    │
└──────────┬───────────┘    │
           │                │
├──── 契约层 ─────────┤    │
│  zlstack-abi (C ABI / SHM / IPC)    │
└──────────┬─────────────────────────┘
           │
┌──── 运行时/协议层 ───┐
│  zlstack (守护进程)  │──→ zlink (协议引擎)
│  zlbench (压测工具)  │
└──────────┬───────────┘
           │
┌──── 驱动层 ─────────┐
│  AF_XDP / DPDK / TAP │
└──────────────────────┘
```

## 2. 各项目与 zlstack 的关系

### 2.1 zlink — 协议引擎依赖

| 维度 | 详情 |
|------|------|
| 路径 | `../zlink` |
| 依赖方式 | `build.zig.zon` 本地路径依赖 |
| 编译关系 | zlstack 的 `lib_mod` / `tests_mod` 均添加 `@import("zlink")` |
| 职责 | TCP/UDP/IP L2-L4 协议状态机（纯计算，不持有 I/O 资源） |
| 边界约束 | 应用层/控制层/ABI 层**不得直接** `@import("zlink")`，越界由 `audit_app_ipc_deps.sh` fail-closed |
| 详细文档 | [17 zlink 协议引擎深度](17-zlink-protocol-engine.md) |

### 2.2 zlstack-abi — 跨进程契约

| 维度 | 详情 |
|------|------|
| 路径 | `../zlstack-abi` |
| 依赖方式 | `build.zig.zon` 本地路径依赖 |
| 编译关系 | zlstack 导入 `zlstack_abi` 模块 |
| 职责 | IPC 消息类型（18 种 `IpcMsgType`，1..18，19 空缺）、SHM Ring 布局、错误码枚举、TLS 卸载契约 |
| 成熟度 | **STABLE / FROZEN** — 契约冻结，变更需全生态协调 |
| 关键文件 | `ipc.zig`（IPC 消息）、`error.zig`（错误码）、`event.zig`（事件类型）、`tls_offload.zig`（TLS 契约） |

### 2.3 zlcore — 双后端门面

| 维度 | 详情 |
|------|------|
| 路径 | `../zlcore` |
| 依赖方式 | zlcore 链接 `libzlstack`（C ABI），不导入 Zig module |
| 编译关系 | `build_options.enable_zlstack` 时，`impl.socket` 路由至 zlstack backend |
| 职责 | 编译期泛型单态化（Monomorphism）消除抽象税，无缝衔接 POSIX 内核栈与 zlstack 零拷贝栈 |
| 双后端 | `impl/posix/socket.zig`（POSIX epoll）↔ `backends/zlstack/socket.zig`（UDS + SHM） |
| 加密模块 | `impl/tls/`（SM3/SM4-GCM/TLS 1.3 record/handshake），详见 [18 安全与 TLS 加密](18-security-tls-crypto.md) |
| QUIC 集成 | `impl/quic/`（crypto_provider / transport_provider / tls_handshake_provider） |
| 成熟度 | **STABLE** |

### 2.4 zlwebserver — 高性能 Web 服务

| 维度 | 详情 |
|------|------|
| 路径 | `../zlwebserver` |
| 依赖方式 | 经 zlcore 的 socket 适配层（`zlcore.impl.socket`）接入；`build.zig.zon` 仅依赖 `zlcore`，`build.zig` 不再直接链接 `zlstack` 或 `zlquic` |
| 职责 | HTTP/1.1、HTTP/2、HTTP/3 服务器，支持多实例横向扩展；静态大文件在 posix 明文 H1 下走 `sendfile` |
| 与 zlstack 交互 | UDS 控制面注册端口 → SHM 数据面收发 → eventfd 事件回投（QUIC/H3 类型经 zlcore 单向拉入） |
| 源码解耦 | 无 `@import("zlstack")`、无 `extern fn`；zlstack 与 zlquic 均由 zlcore 间接消费 |
| 成熟度 | **PRODUCTION (HTTP/1.1)** |

### 2.5 zlquic — QUIC/HTTP3 引擎

| 维度 | 详情 |
|------|------|
| 路径 | `../zlquic` |
| 依赖方式 | zlcore 引用 zlquic，注入加密和传输 provider；zlstack **不直接依赖** zlquic |
| 编译关系 | zlstack 的 `build.zig.zon` 仅含 zlink / zlstack-abi / toml，不含 zlquic |
| 职责 | QUIC/HTTP3 协议库：默认纯 Zig native 引擎，hybrid（ngtcp2）可选；含 HTTP/3/QPACK 编解码 |
| 加密注入 | zlcore 实现 `CryptoProvider` → 注入 zlquic |
| 传输注入 | zlcore 实现 `TransportProvider`（基于 `protocols.udp`）→ 注入 zlquic |
| 成熟度 | **QUIC v1 主路径**；H3 在 zlbench 侧仍为实验性，不纳入硬门禁 |
| 关键文件 | `engine/native/engine.zig`（默认）、`engine/ngtcp2/engine.zig`（hybrid）、`http3/server.zig`、`http3/client.zig`、`http3/qpack.zig`、`http3/qpack_dyn.zig` |

### 2.6 zlstack-sdk — 应用开发 SDK

| 维度 | 详情 |
|------|------|
| 路径 | `../zlstack-sdk` |
| 依赖方式 | 经 C ABI 消费 `libzlstack` |
| 职责 | 多语言应用侧 SDK（Zig/C 基础库 + Envoy/Rust 原型） |
| 成熟度 | **Zig/C STABLE**；Envoy/Rust 为 PROTOTYPE |

### 2.7 zlstack-cli — CLI 工具

| 维度 | 详情 |
|------|------|
| 路径 | `../zlstack-cli` |
| 依赖方式 | 消费 zlstack 管理面 UDS（`/var/run/zlstack-mgmt.sock`）NDJSON 视图 |
| 职责 | 读取共享内存统计 Ring、监控连接生命周期与队列水位 |
| 产物 | `zlstat-bin` 二进制（构建于 zlstack `build.zig`） |

### 2.8 zlbench — 压测工具

| 维度 | 详情 |
|------|------|
| 路径 | `../zlbench` |
| 依赖方式 | 独立压测工具，`scripts/zlbench.toml` 为对接配置 |
| 职责 | HTTP/1.1/HTTP/2/HTTP/3/UDP/QUIC 压测客户端，阶梯/长稳/混沌场景 |
| 关键模块 | `engine/`（压测引擎）、`scenarios/`（9 种场景）、`proto/`（HTTP/H2/H3 协议）、`report/`（指标输出） |
| 成熟度 | **STABLE**（142/142 测试全绿） |

## 3. 依赖拓扑

```
zlstack ──依赖──→ zlink（协议引擎）
         ──依赖──→ zlstack-abi（ABI 契约）
         ──依赖──→ toml（配置解析，vendor 内置）

zlcore ──引用──→ zlquic（QUIC 引擎，注入 crypto/transport provider）
       ──链接──→ libzlstack（C ABI，zlstack backend）

zlwebserver ──依赖──→ zlcore
            ──链接──→ zlstack

zlstack-sdk ──链接──→ libzlstack（C ABI）
zlstack-cli ──消费──→ zlstack mgmt UDS
zlbench ──独立运行──→ HTTP/UDP/QUIC 客户端
```

## 4. 统一构建

根目录 `build.zig` 提供统一入口：

```bash
# 构建所有子项目
zig build build-all

# 运行全量测试
zig build test-all

# 单独构建/测试
zig build build-zlstack    # 或 test-zlstack
zig build build-zlwebserver
zig build test-zlink
zig build test-zlcore
```

## 5. 版本要求

| 组件 | 版本 |
|------|------|
| Zig | 0.16.0-dev 或更高 |
| Linux 内核 | 5.4+（AF_XDP） |
| ngtcp2 | 1.25.0（zlquic，Debian 12 自带 0.12.1 有已知 bug） |
| DPDK | 可选，仅 `-Dbackend=dpdk` 时需要 |
| libdpdk | 20.11+ |

## 编写依据

- 项目关系对照 [README.md](../../README.md) §一 系统架构与模块拓扑
- 编译依赖对照 [build.zig.zon](../../build.zig.zon) 与各子项目 `build.zig`
- 成熟度对照 [README.md](../../README.md) §一 模块表
- 统一构建对照根 [build.zig](../../build.zig)

---

[← 18 安全与 TLS 加密](18-security-tls-crypto.md) · [Wiki 首页](Home.md) · [20 开发指南与贡献规范 →](20-development-guide.md)
