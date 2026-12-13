# 02 快速上手

> 从零把 zlstack 编译、跑通、起服务。所有命令与仓库真实脚本一致（2026-10-30 核对）。

## 1. 前置要求

| 项目 | 要求 | 依据 |
|------|------|------|
| Zig | 0.16.0-dev 或更高（`minimum_zig_version = "0.16.0"`） | [build.zig.zon](../../build.zig.zon) |
| 操作系统 | Linux（AF_XDP 需内核 5.4+）；无 macOS/Windows/BSD 移植层 | [04 architecture](04-architecture.md) §4.2 |
| 同级依赖仓 | `../zlink`、`../zlstack-abi`（必须）；TOML 解析器为远程 `zig-toml`（`zig-0.16` 分支 `8685923`） | [build.zig.zon](../../build.zig.zon) |
| 大页 / CAP | AF_XDP 生产路径需 root 或 `CAP_BPF`/`CAP_NET_ADMIN`，BPF pin 于 `/sys/fs/bpf` | [13 operations runbook](13-operations-runbook.md) |

依赖仓须与 `zlstack` 同级目录存在（路径依赖 `../zlink`、`../zlstack-abi`）。

## 2. 构建

```bash
cd zlstack

# 默认构建：产出 libzlstack、zlstackd、dpdk_connectivity_check、zlstat-bin
#   （构建期 -Dbackend 默认 tap，即不链 DPDK；实际运行后端由配置决定，默认 af_xdp）
zig build

# 编译 DPDK 后端（需 libdpdk）
zig build -Dbackend=dpdk

# Release 优化
zig build -Doptimize=ReleaseFast
```

> 构建期 `-Dbackend` 主要决定是否编译/链接 DPDK；运行期真正走哪个后端由 `zlstack.toml` / `ZLSTACK_BACKEND` 环境变量决定（见 [10 配置体系](10-configuration.md)）。

## 3. 跑测试

```bash
# 全量单元/集成测试（fail-closed 门禁 runner：src/tests/test_gate_runner.zig）
zig build test

# 只跑某个过滤用例
zig build test --test-filter=<name>

# C ABI 符号提供者测试
zig build test-abi-exports
```

> 判读提示（见记忆经验）：Zig 0.16 `zig build test` 有时输出 `failed command` 但测试实际通过，需结合 `--test-filter` 或 test_gate_runner 汇总判断，勿仅凭关键字判失败。

## 4. 本地门禁（无硬件也能跑）

```bash
# 编译验证 + fail-closed 静态检查（离线默认，可选开关访问 SUT）
./scripts/gate/ci_gate.sh

# 叠加子门禁
./scripts/gate/ci_gate.sh --regression     # 回归
./scripts/gate/ci_gate.sh --conn-cap       # 连接容量
./scripts/gate/ci_gate.sh --multi-app      # 多 App 隔离
./scripts/gate/ci_gate.sh --rate-1000      # 1000 rps 稳态
./scripts/gate/ci_gate.sh --all            # 全部
```

## 5. 起服务

### 5.1 TAP 后端（零配置，推荐入门）

```bash
ZLSTACK_BACKEND=tap ZLSTACK_ENABLE_AF_XDP=0 ./zig-out/bin/zlstackd
```

### 5.2 AF_XDP 后端（生产）

```bash
# 启停主入口：build / start [app_count] / stop / restart [app_count] / status / bench
./scripts/ops/start_af_xdp.sh restart 1     # 1 个 App 监听（默认 :8080）
./scripts/ops/start_af_xdp.sh status
./scripts/ops/start_af_xdp.sh stop
```

多 App 用 `./scripts/ops/start_af_xdp_multi.sh`。

### 5.3 驱动能力自检（fail-closed）

```bash
./zig-out/bin/zlstackd --validate-driver-mode   # 校验网卡是否支持 AF_XDP ZeroCopy
```

## 6. 应用侧最小接入（Zig API）

```zig
const zlstack = @import("zlstack");
const api = zlstack.abi.zig_api;

pub fn main() !void {
    _ = try api.listen(8080);   // 绑定监听端口
    _ = try api.wait(10);        // 阻塞推进事件
    while (api.reap()) |ev| {    // 回收 completion
        _ = ev;
    }
}
```

> 实际生产集成多经 zlcore / zlstack-sdk 间接调用 `abi.zig_api`，应用一般不直接依赖 zlstack Zig module（见 [08 ABI 与应用集成](08-abi-app-integration.md)）。

## 7. 下一步

- 构建目标与 `-D` 选项全集：[03 构建·测试·门禁](03-build-test-gates.md)
- 配置项与默认值：[10 配置体系](10-configuration.md)
- 性能压测：[12 性能与压测](12-performance.md)
- 联调排障：[13 运维与故障排查](13-operations-runbook.md)

## 编写依据

- 构建/测试命令对照 [build.zig](../../build.zig) 各 step 与 [README.md](../../README.md) §快速开始
- 门禁与启停脚本对照 [scripts/gate/ci_gate.sh](../../scripts/gate/ci_gate.sh)、[scripts/ops/start_af_xdp.sh](../../scripts/ops/start_af_xdp.sh)、[scripts/gate/regression_test.sh](../../scripts/gate/regression_test.sh)
- Zig API 示例对照 [08 abi app integration](08-abi-app-integration.md) §5、[src/abi/zig_api.zig](../../src/abi/zig_api.zig)

---

[← 01 项目总览](01-overview.md) · [Wiki 首页](Home.md) · [03 构建·测试·门禁 →](03-build-test-gates.md)
