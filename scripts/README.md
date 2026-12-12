# ZLStack 运维与压测脚本索引指南 (scripts/)

> **文档状态：CURRENT (2026-10-15)**
> 本文档全面梳理 `scripts/` 目录下的自动化压测、诊断、部署及 CI 脚本，提供分类索引、典型使用场景与命令速查。
> 权威运行命令见仓库根 `AGENTS.md`；性能数据只引用 `docs/dual-host-benchmark.md` 口径。
> 脚本归类以本文各 `##` 章节标题为唯一事实来源：`./scripts/zlstack.sh list` 按分类分组输出，`list --flat` 输出平铺清单。

---

## 目录速览

- [一、自动化门禁与回归 (CI & Gate)](#一自动化门禁与回归-ci--gate)
- [二、HTTP 压测工具矩阵 (HTTP/1.1 Benchmark)](#二http-压测工具矩阵-http11-benchmark)
- [三、HTTP/2 & HTTP/3 压测工具 (H2/H3)](#三http2--http3-压测工具-h2h3)
- [四、UDP & QUIC 压测工具 (Datagram & QUIC)](#四udp--quic-压测工具-datagram--quic)
- [五、稳定性与长稳压测 (Stability & Soak)](#五稳定性与长稳压测-stability--soak)
- [六、环境诊断与状态采集 (Diagnostics & Doctor)](#六环境诊断与状态采集-diagnostics--doctor)
- [七、服务启动与生命周期运维 (Ops & Services)](#七服务启动与生命周期运维-ops--services)
- [八、混沌工程与问题复现 (Chaos & Reproduction)](#八混沌工程与问题复现-chaos--reproduction)
- [九、AF_XDP 联调与探针 (Joint Debug & Probes)](#九af_xdp-联调与探针-joint-debug--probes)
- [十、配置与公共库 (Config & Shared Libraries)](#十配置与公共库-config--shared-libraries)
- [十一、压机侧辅助工具与长连接 (Loadgen Tools)](#十一压机侧辅助工具与长连接-loadgen-tools)
- [十二、归档脚本与历史实验 (Archive)](#十二归档脚本与历史实验-archive)

---

## 一、自动化门禁与回归 (CI & Gate)

> 目录说明：[gate/README.md](gate/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| **`zlstack.sh`** | **scripts 统一入口**：`list` 列出全部脚本、`describe` 查看说明与文件头用法、`run` 透传执行；`list --check` fail-closed 校验本 README 索引与磁盘一致 | `./scripts/zlstack.sh list`<br>`./scripts/zlstack.sh describe ci_gate.sh`<br>`./scripts/zlstack.sh run ci_gate.sh` |
| **`gate/ci_gate.sh`** | **本地 fail-closed 门禁唯一入口**：包含构建测试、ABI 符号检查、代码格式化及依赖审计 | `./scripts/gate/ci_gate.sh` |
| `gate/archive_candidate.sh` | 候选归档脚本：完整归档九仓源码、补丁、未跟踪构建输入、编译器元数据与配置，生成用于独立重建的归档清单 | `./scripts/gate/archive_candidate.sh [output_dir]` |
| `gate/rebuild_candidate.sh` | 候选独立重建脚本：在干净空目录不复用旧 cache 独立构建 daemon、SDK、webserver、CLI、bench 和 BPF，校验产物完整性与哈希一致性 | `./scripts/gate/rebuild_candidate.sh <archive_dir> [output_dir]` |
| `gate/compare_artifact.sh` | 单个构建产物的一致性与可解释差异比较器：严格校验二进制代码段与共享库规范化导出函数指令 | `./scripts/gate/compare_artifact.sh <ref_full> <new_full> <rel_path>` |
| `gate/test_rebuild_candidate.sh` | 候选重建与产物比较器的单元与否定测试（覆盖空符号表、ABI篡改、不同返回值等） | `./scripts/gate/test_rebuild_candidate.sh` |
| **`gate/regression_test.sh`** | 双机端到端全链路连通性与功能回归测试（不带参数调用） | `./scripts/gate/regression_test.sh` |
| `gate/regression_test_dpdk.sh` | DPDK 后端模式专用端到端双机回归 | `./scripts/gate/regression_test_dpdk.sh` |
| `gate/regression_gate.sh` | 回归门禁强化执行器（集成环境自检与守恒断言） | `./scripts/gate/regression_gate.sh` |
| `gate/audit_app_ipc_deps.sh` | 模块依赖边界静态审计：严防 App/Backend 层非法反向 `@import("zlink")` | `./scripts/gate/audit_app_ipc_deps.sh` |
| `gate/test_benchmark_gate.sh` | 压测门禁公共库 `benchmark_gate_lib.sh` 的自验证测试 | `./scripts/gate/test_benchmark_gate.sh` |
| `gate/sample_xdp_conservation.py` | 连续采样新增 `XDP_DIAG` 行，核对 daemon PID starttime 与单调计数；跨 counter gap 只输出推测值，不作一致性断言。至少两窗且必须看到 submit 进展才报告采样 PASS，可选要求末两样本观察到 submit=CQ 且静止；输出文件拒绝覆盖 | `python3 scripts/gate/sample_xdp_conservation.py /tmp/zlstackd.log --pid "$(cat /tmp/zlstackd.pid)" --samples 3 --interval 5 --quiescent-last --output /tmp/tx-samples.jsonl` |
| `gate/test_sample_xdp_conservation.py` | 连续采样与 TX/CQ 校验器的离线测试（不启动服务或负载） | `python3 scripts/gate/test_sample_xdp_conservation.py` |
| `gate/sample_cq_pipeline.py` | 从 daemon 日志 EOF 起逐窗采集新鲜 `CQ_PIPELINE` queue 记录；核对 PID/starttime、日志轮转/截断及每队列 `comp_desc` 单调，末两窗要求 `tx_inflight=0`。`free_pending`/`free_overflow` 分别报告、不以零为门槛；`tx_inflight` 仅覆盖 TX region，不含 lent chunks | `python3 scripts/gate/sample_cq_pipeline.py /tmp/zlstackd.log --pid "$(cat /tmp/zlstackd.pid)" --queues 0,1,2,3 --samples 4 --interval 1 --timeout 3 --output /tmp/cq-pipeline.jsonl` |
| `gate/test_sample_cq_pipeline.py` | `CQ_PIPELINE` 日志采样器离线测试（临时文件与伪 `/proc`，不启动服务或负载） | `python3 scripts/gate/test_sample_cq_pipeline.py` |
| `gate/sample_mgmt_tx_conservation.py` | 每窗主动查询管理 UDS `show info`/`show pipeline`/`show queue-json`；严格核对 info PID 与 `--pid`，采集 daemon RSS/FD 与 conn_alloc/destroy；跨 counter gap 只作推测记录。至少两窗且看到 submit 进展才输出采样 PASS；tx_alloc 是常规 TX region 子路径计数，lent TX 不增加它。`--queue` 是调用方核对的配置队列标号（响应不带 queue id），该视图不提供 `tx_region_used` | `python3 scripts/gate/sample_mgmt_tx_conservation.py --socket /var/run/zlstack-mgmt.sock --pid "$(cat /tmp/zlstackd.pid)" --queue 0 --samples 3 --interval 5 --output /tmp/mgmt-tx-samples.jsonl` |
| `gate/test_sample_mgmt_tx_conservation.py` | 管理 UDS TX 实时采样器离线测试（桩 Unix socket，不启动服务或负载） | `python3 scripts/gate/test_sample_mgmt_tx_conservation.py` |
| `gate/sample_shm_rx_ring.py` | 连续查询 `show app-resource-json PID`，按 app_id/PID/starttime 采集 4 个 SHM RX 子环 u64 索引；负载期只检查单调与 publish/pop 增量，停止负载后可要求末两窗 write=read；只证明 ring publish/pop，不证明 lease 归还或 App 处理 | `python3 scripts/gate/sample_shm_rx_ring.py --socket /var/run/zlstack-mgmt.sock --daemon-pid "$(cat /tmp/zlstackd.pid)" --app-pid "$APP_PID" --app-id "$APP_ID" --samples 5 --interval 5 --quiescent-last --output /tmp/shm-rx-ring.jsonl` |
| `gate/test_sample_shm_rx_ring.py` | SHM RX 子环 sampler 离线测试（桩 Unix socket，不启动服务或负载） | `python3 scripts/gate/test_sample_shm_rx_ring.py` |
| **`gate/check_dpdk_compile.sh`** | **DPDK 后端编译门禁**：`-Dbackend=dpdk` 必须编译通过。DPDK 是编译期开关，默认 `tap` 路径下其 14 个源文件不进入编译图，故"只有 DPDK 才能发现的编译错误"需独立门禁；无 libdpdk 时显式 `SKIP`（输出 `DPDK_COMPILE_GATE=` 契约行），`--require-dpdk` 升级为硬失败；`--self-test` 离线自测判定逻辑 | `./scripts/gate/check_dpdk_compile.sh --require-dpdk`<br>`./scripts/gate/check_dpdk_compile.sh --workspace` |
| `gate/test_sync_zlbench.sh` | `lib/sync_zlbench.sh` 的离线自测（桩 ssh/scp 模拟发压机，覆盖六个同步分支与调用方接线；不依赖真实发压机在线） | `./scripts/gate/test_sync_zlbench.sh` |
| `gate/validate_ci_test_summary.py` | `TEST_GATE_RESULT` 测试契约的 fail-closed 校验器（CI 解析测试日志时使用） | `python3 scripts/gate/validate_ci_test_summary.py <log>` |
| `gate/test_ci_gate_contract.py` | `validate_ci_test_summary.py` 的离线契约测试夹具（不依赖真实测试运行） | `python3 scripts/gate/test_ci_gate_contract.py` |
| `gate/check_doc_links.py` | 文档相对链接 fail-closed 校验（跳过代码块/外链；`--status` 额外报告缺少文档状态标记的文件） | `python3 scripts/gate/check_doc_links.py` |
| `gate/check_hardcoded_nets.py` | 私有网段字面量 fail-closed lint：脚本内 RFC1918 地址必须写成 `${VAR:-默认值}` 或 `os.environ.get(...)`，便于整网段迁移；`--list` 仅列违规 | `python3 scripts/gate/check_hardcoded_nets.py` |
| `gate/check_cli_daemon_key_contract.py` | 跨仓键名契约门禁：抽出 zlstack-cli 所有 `parseKv*/extractJson*` 正在读的键，与 daemon 字面量键集做差集；幽灵键（daemon 从不输出）静默读成 0 并报 HEALTHY，故 fail-closed；非管理面数据源（shm/latency/CLI 自算）登记在 `cli_daemon_key_allowlist.txt` | `python3 scripts/gate/check_cli_daemon_key_contract.py --cli-src ../zlstack-cli/src` |
| `gate/test_rate_1000.sh` | 1000 RPS 固定速率自动化回归门禁脚本（wrk2 速率验证） | `./scripts/gate/test_rate_1000.sh` |

---

## 二、HTTP 压测工具矩阵 (HTTP/1.1 Benchmark)

> 目录说明：[bench/README.md](bench/README.md) / [bench/http/README.md](bench/http/README.md)

压测架构：由两台发压机（GEN1 `192.168.2.31`, GEN2 `192.168.2.32`）绑定 6 个源 IP，通过 `libbind.so` 协同向 SUT（`192.168.2.148`）施压。

### 1. 阶梯与容量基准
| 脚本 | 说明 | 典型用法 |
|---|---|---|
| **`bench/http/run_stepped_bench.sh`** | **【推荐】全自动化 5k~50k 极限阶梯扫描器**：自动按 5k, 10k, 20k, 30k, 50k 档位施压并输出汇总报表 | `./scripts/bench/http/run_stepped_bench.sh [端口] [时长] [梯度列表]`<br>`./scripts/bench/http/run_stepped_bench.sh 8080 15 "5000,10000,20000,30000,50000"` |
| `bench/http/benchmark_conn_capacity.sh` | 权威连接容量与生命周期分级压测（场景 A 空闲 / B 心跳 / C 极限饱和），含退出后资源守恒判定 | `./scripts/bench/http/benchmark_conn_capacity.sh --scenario c --gradients 5000,10000,20000` |
| `bench/http/benchmark_baseline.sh` | 固定档位标准基准采集脚本（生成 CSV 报表） | `./scripts/bench/http/benchmark_baseline.sh` |
| `bench/http/benchmark_multi_app.sh` | 多 App 实例并行负载对比压测（横向扩展评估） | `./scripts/bench/http/benchmark_multi_app.sh` |

### 2. 多 IP 发压执行引擎
| 脚本 | 说明 | 典型用法 |
|---|---|---|
| **`bench/http/run_6ip_multi_bench.sh`** | **6-IP 压测核心引擎**：参数 1 为端口时以单端口打流；无参时执行 6 IP × 4 端口（24 wrk 并行） | `./scripts/bench/http/run_6ip_multi_bench.sh 8080 15 3333 2`（单端口 8080，每 IP 3333 连接）<br>`./scripts/bench/http/run_6ip_multi_bench.sh`（全 4 端口） |
| `bench/http/run_6ip_multi_9600.sh` | 9600 并发全压（固定 IP-to-port 映射消除网卡 Toeplitz 哈希偏斜） | `./scripts/bench/http/run_6ip_multi_9600.sh` |
| `bench/http/run_6ip_balanced_bench.sh` | 4 端口均衡负载打流脚本（1 核 1 进程避免 CPU 争抢） | `./scripts/bench/http/run_6ip_balanced_bench.sh` |
| `bench/http/run_6ip_single_port_bench.sh`| 6 IP 打单 URL 高并发探测 | `./scripts/bench/http/run_6ip_single_port_bench.sh` |
| `bench/http/bench_ab.sh` | 快速双机 wrk 对比执行器 | `./scripts/bench/http/bench_ab.sh` |

### 3. 全协议 / 全加密套件流水线
| 脚本 | 说明 | 典型用法 |
|---|---|---|
| `bench/http/benchmark_ciphers.sh` | 加密套件矩阵压测：逐一改写 `zlwebserver.toml` 的 `cipher_suite`，重启后验证连通性并压测（`aes_128_gcm` / `aes_256_gcm` / `chacha20_poly1305` / `sm4_gcm`） | `./scripts/bench/http/benchmark_ciphers.sh` |

---

## 三、HTTP/2 & HTTP/3 压测工具 (H2/H3)

> 目录说明：[bench/h2h3/README.md](bench/h2h3/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| `bench/h2h3/run_6ip_h2_bench.sh` | 6 IP 并发 HTTP/2 极限压测（`h2load`，TLS 1.3 / h2c，3+3 IP 跨两台发压机） | `./scripts/bench/h2h3/run_6ip_h2_bench.sh [端口=8443] [时长=10] [每IP连接=20] [每连接流=10]` |
| **`bench/h2h3/run_6ip_h3_stepped.sh`** | **【推荐】10k~50k 真实 HTTP/3 + TLS 1.3 自动化阶梯扫描与报表汇总**（双机 6 IP） | `./scripts/bench/h2h3/run_6ip_h3_stepped.sh` |
| `bench/h2h3/run_6ip_h3_bench.sh` | 6 IP 真实 HTTP/3 + TLS 1.3。可同时设置 `CPU_LIST_31`、`CPU_LIST_34`、`CPU_LIST_35`、`CPU_LIST_32`、`CPU_LIST_36`、`CPU_LIST_37`，按节点指定逗号分隔的 CPU ID，列表长度决定 worker 数。同机列表须互斥，且所用 zlbench 需支持输出 `worker_cpu_ids` | `./scripts/bench/h2h3/run_6ip_h3_bench.sh [时长=10]` |
| `bench/h2h3/test_h3_tls_worker.py` | HTTP/3 回退 worker 本地集成测试（需 aioquic） | `python3 scripts/bench/h2h3/test_h3_tls_worker.py` |

---

## 四、UDP & QUIC 压测工具 (Datagram & QUIC)

> 目录说明：[bench/udp-quic/README.md](bench/udp-quic/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| `bench/udp-quic/run_6ip_udp_bench.sh` | 6 IP UDP 极限发包压测（调用 `multi_ip_udp_bench.py`） | `./scripts/bench/udp-quic/run_6ip_udp_bench.sh [时长=10]` |
| `bench/udp-quic/multi_ip_udp_bench.py` | 基于 Python 多进程的分布式 UDP 报文发生器 | 被 `run_6ip_udp_bench.sh` 远程调度 |
| `bench/udp-quic/run_6ip_quic_bench.sh`| 6 IP QUIC 数据报极限发压（调用 `multi_ip_quic_bench.py`） | `./scripts/bench/udp-quic/run_6ip_quic_bench.sh [时长=10]` |
| `bench/udp-quic/multi_ip_quic_bench.py`| 基于 Python 的 QUIC 协议数据报发生器 | 被 `run_6ip_quic_bench.sh` 远程调度 |

---

## 五、稳定性与长稳压测 (Stability & Soak)

> 目录说明：[soak/README.md](soak/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| `soak/benchmark_long_stable.sh` | 双发生器长稳定性压测（fail-closed 守恒判定） | `./scripts/soak/benchmark_long_stable.sh` |
| `soak/benchmark_random_soak.sh` | 随机混合流长稳压测（设计运行 24~48 小时） | `./scripts/soak/benchmark_random_soak.sh` |
| `soak/soak_48h_runner.sh` | **【核心长稳】48小时自动化长稳主控**：每1小时全矩阵压测 zlwebserver(H1/H2/H3+TLS) 与 Go/Rust/C/Python/Node.js（全常驻），集成 zlbench 与 zlstack-cli | `./scripts/soak/soak_48h_runner.sh start`<br>`./scripts/soak/soak_48h_runner.sh status`<br>`./scripts/soak/soak_48h_runner.sh report` |
| `soak/soak_48h_check.py` | 长稳 JSON 指标与连接遥测 fail-closed 校验 | `python3 scripts/soak/soak_48h_check.py metrics FILE` |
| `soak/test_soak_48h_check.py` | 长稳指标校验故障注入测试 | `python3 scripts/soak/test_soak_48h_check.py` |
| `soak/test_soak_48h_runner.py` | 长稳调度与失败传播离线测试 | `python3 scripts/soak/test_soak_48h_runner.py` |
| `soak/zlstack_random_soak.sh` | 压测机侧守护型随机长稳脚本（适于 crontab 调度） | 发压机端运行 |
| `soak/nightly_soak.sh` | 每晚自动化长稳回归压测（对比 `baseline.json` 阈值） | `./scripts/soak/nightly_soak.sh` |
| `soak/nightly_cron.sh` | Crontab 触发入口（配合 `zlstack-crontab`） | 由 cron 自动触发 |
| `soak/collect_soak_metrics.sh` | 长稳采样收集器（仅采集系统与协议栈状态，不做裁决） | `./scripts/soak/collect_soak_metrics.sh` |

---

## 六、环境诊断与状态采集 (Diagnostics & Doctor)

> 目录说明：[diag/README.md](diag/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| **`diag/zlstack_doctor.sh`** | **【核心运维工具】环境与硬件诊断医生**：自动检测 CPU/NUMA 亲和、大页配置、网卡驱动兼容性、XSK 零拷贝与 Offload 配置，输出修复指令 | `./scripts/diag/zlstack_doctor.sh`（全面体检）<br>`./scripts/diag/zlstack_doctor.sh --fix`（一键修复建议配置） |
| `diag/collect_diagnostic.sh` | 一键采集全量网络、协议栈日志、BPF 与系统诊断包 | `./scripts/diag/collect_diagnostic.sh` |
| `diag/host_numa_diagnose.sh` | KVM 宿主机与虚拟机跨 NUMA 拓扑开销诊断 | `./scripts/diag/host_numa_diagnose.sh` |
| `diag/collect_tx_bottleneck.sh` | 只读采集 TX 队列与 Completion Ring 瓶颈快照 | `./scripts/diag/collect_tx_bottleneck.sh` |
| `diag/verify_ipv6_dualstack.sh` | 自动化 IPv4/IPv6 双栈网络功能与路由连通性验证 | `./scripts/diag/verify_ipv6_dualstack.sh` |
| `diag/verify_rss_distribution.sh` | 硬件 RSS 队列 Toeplitz 分流均衡性深度验证 | `./scripts/diag/verify_rss_distribution.sh` |
| `diag/verify_cgroup_launch.sh` | 验证 zlwebserver 是否在 datapath cgroup 隔离分区内启动（可 --setup/--restart/--cleanup） | `./scripts/diag/verify_cgroup_launch.sh` |
| `diag/verify_datapath_isolation.sh` | 只读校验 AF_XDP 数据面 CPU 隔离、IRQ 亲和性与 RT 优先级 | `./scripts/diag/verify_datapath_isolation.sh` |
| `diag/enable_pcap_mirror.sh` | 开启网卡 PCAP 抓包镜像导出（调试数据面报文） | `./scripts/diag/enable_pcap_mirror.sh` |
| `diag/sample_xdp_stats.py` | XDP BPF 统计快照与差分（PERCPU_ARRAY 必须跨 CPU 求和） | `python3 scripts/diag/sample_xdp_stats.py --help` |
| `diag/clean_artifacts.sh` | 回收构建产物磁盘（zig-out 陈旧二进制；默认 dry-run） | `./scripts/diag/clean_artifacts.sh`<br>`./scripts/diag/clean_artifacts.sh --apply [--cache]` |

---

## 七、服务启动与生命周期运维 (Ops & Services)

> 目录说明：[ops/README.md](ops/README.md)

| 脚本 / 文件 | 说明 | 典型用法 |
|---|---|---|
| **`ops/start_af_xdp.sh`** | **AF_XDP 生产级启停主入口**。可设 `AF_XDP_RSS_MODE=check` 在 XSK 绑定后检查 PID、队列范围及 RSS 覆盖：配置 `GEN1_IP` 时先做 5s/c=1000 预热，再由 `scripts/lib/rss_coverage.py` 断言每个 XSK 队列命中 > 0 且最大偏差 ≤ `AF_XDP_RSS_MAX_DEVIATION_PCT`（默认 35%），最小命中 `AF_XDP_RSS_MIN_HITS`（默认 1000）。`udp4` 模式对从队列 0 开始的 XSK 应用等权队列表与 UDPv4 四元组哈希，要求原表为可恢复的轮询表。启动失败或停止时恢复原表、RSS key 和 UDP 哈希字段 | `./scripts/ops/start_af_xdp.sh start`<br>`./scripts/ops/start_af_xdp.sh stop`<br>`./scripts/ops/start_af_xdp.sh restart 4`（启动 4 个 App） |
| `ops/start_af_xdp_multi.sh` | 多端口/多实例高级启动辅助脚本 | `./scripts/ops/start_af_xdp_multi.sh` |
| `ops/start_dpdk.sh` | DPDK 驱动模式启动入口；`start` 不再隐式停止已有服务，发现运行中的 daemon 或业务进程时拒绝启动 | `./scripts/ops/start_dpdk.sh` |
| `ops/start_zlstackd.example.sh` | zlstackd 启动脚本示例：后端由配置文件 `[network] backend` 决定，脚本不设置模式环境变量；支持 `start`/`stop`/`status`/`restart` | `./scripts/ops/start_zlstackd.example.sh start [配置文件]`<br>`./scripts/ops/start_zlstackd.example.sh status` |
| `ops/owned_process.py` | 使用 PID、启动时间和 pidfd 校验受监管进程；尚未接入启停脚本 | Python 模块 |
| `ops/test_owned_process.py` | 使用独立子进程验证错误身份拒绝发送信号 | `python3 scripts/ops/test_owned_process.py` |
| `ops/test_start_guard.sh` | 使用模拟命令验证启动前检查、DPDK start 不会隐式终止进程，以及停止失败后拒绝资源清理 | `bash scripts/ops/test_start_guard.sh` |
| `ops/restart_clean.sh` | 彻底清理残存进程、SHM 文件与 UDS 套接字后重启 | `./scripts/ops/restart_clean.sh` |
| `ops/failover.sh` | 模拟故障转移与网络重路由自愈 | `./scripts/ops/failover.sh` |
| `ops/install_systemd.sh` | 安装二进制/配置/BPF 资产到 `/usr/local` 与 `/etc/zlstack`，创建非 root 用户 `zlstack`，启用 systemd unit；支持 `--dry-run` | `sudo ./scripts/ops/install_systemd.sh --start` |
| `zlstack.service` | `zlstackd` systemd 单元：以 `zlstack` 用户运行，路径参数化，sysctl 移到 `/etc/sysctl.d/90-zlstack.conf` | 由 `install_systemd.sh` 安装 |
| `zlwebserver.service` | `zlwebserver` systemd 单元：与 `zlstackd` 共用用户与 `ZLSTACK_IPC_PATH` | 由 `install_systemd.sh` 安装 |

---

## 八、混沌工程与问题复现 (Chaos & Reproduction)

> 目录说明：[chaos/README.md](chaos/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| `chaos/chaos_kill_test.sh` | 客户端 kill -9 混沌注入，验证协议栈级联清收与无泄漏自愈 | `./scripts/chaos/chaos_kill_test.sh` |
| `chaos/chaos_app_reclaim_gate.py` | 独立 fail-closed App 强杀清收门禁：等待临时 App PID 注册并采集连接基线；URL 必须匹配声明的专有端口，HTTP 后 connections 必须高于基线；SIGSTOP 后沿同一 keepalive 发 GET，要求 connections 仍高于基线且某个独立 RX subring 深度>0 才 SIGKILL 自建 App；要求 fresh `rx_reclaim rx_bufs>0`、`cascade_reclaim conns>0` 且 `conn_failures=0` 与 App absent；缺少失败计数的旧日志不通过。原始 subring 索引是独立原子采样，仅代表 ring push/pop（含 cleanup），不代表 App 处理或 buffer lease | `python3 scripts/chaos/chaos_app_reclaim_gate.py --help` |
| `chaos/test_chaos_app_reclaim_gate.py` | `chaos_app_reclaim_gate.py` 的离线合同/UDS fixture 测试，不启动服务、不访问 AF_XDP、不向进程发送信号 | `python3 scripts/chaos/test_chaos_app_reclaim_gate.py` |
| `chaos/lend_audit_validator.py` | `show lend-audit-json` 全池借出账本与分区守恒 fail-closed 校验器 | `python3 scripts/chaos/lend_audit_validator.py --help` |
| `chaos/test_lend_audit_validator.py` | `lend_audit_validator.py` 的离线单元测试（覆盖守恒、重复/跨代返回等异常） | `python3 scripts/chaos/test_lend_audit_validator.py` |

---

## 九、AF_XDP 联调与探针 (Joint Debug & Probes)

> 目录说明：[joint_debug/README.md](joint_debug/README.md)

| 脚本 | 说明 | 典型用法 |
|---|---|---|
| `joint_debug/run_app_runtime_v2.sh` | 联调主入口：启动 zlstackd 核心守护进程并在控制面 UDS 注册 | `./scripts/joint_debug/run_app_runtime_v2.sh` |
| `joint_debug/http_probe.sh` | 用户态 HTTP 探测器，绕过内核直接验证 AF_XDP 收发连通性 | `./scripts/joint_debug/http_probe.sh` |

---

## 十、配置与公共库 (Config & Shared Libraries)

> 目录说明：[lib/README.md](lib/README.md)；sysctl 配置见 [sysctl/README.md](sysctl/README.md)

| 文件 | 说明 |
|---|---|
| `benchmark.env` | 本地特化环境变量（SUT/发压机 IP、VIP 源地址、阶梯梯度、SLA 阈值）。**已被 `.gitignore` 忽略，严禁提交**；建议 `chmod 600`。被 `failover.sh`、`test_rate_1000.sh`、`run_6ip_h2_bench.sh` 等 source |
| `benchmark.env.example` | 环境变量配置模板。使用：`cp scripts/benchmark.env.example scripts/benchmark.env && chmod 600 scripts/benchmark.env` |
| `zlbench.toml` | **统一 TOML 声明式压测配置实例**：演进自 `benchmark.env`，统一编排目标、集群发压机、阶梯与长稳梯度及 SLA 门禁。已被 `.gitignore` 忽略 |
| `zlbench.toml.example` | 统一 TOML 压测配置模板。使用：`cp scripts/zlbench.toml.example scripts/zlbench.toml` |
| `baseline.json` | nightly soak 回归基线（源自 `docs/dual-host-benchmark.md §19`）：含各档位 QPS/P99/错误率参考值与阈值（QPS 回退 ≤5%、P99 回退 ≤20%、错误率 ≤1%） |
| `lib/benchmark_gate_lib.sh` | **fail-closed 门禁公共函数库（仅 source，不直接执行）**：被 `regression_test.sh`、`nightly_soak.sh`、`benchmark_*.sh` 等 13 个脚本引用，只校验调用方传入的数值/文件，绝不伪造性能结果 |
| `lib/build_common.sh` | 构建参数收敛库（仅 source）：`resolve_optimize_mode` 统一解析 optimize（env > `zlstack.toml` > ReleaseFast）并校验非法值 |
| `lib/afxdp_rss.py` | 在 AF_XDP 启动和停止期间检查 XSK 队列覆盖并管理可回滚的 UDPv4 RSS 配置 |
| `lib/rss_coverage.py` | 读取 xdp_stats 断言 XSK 队列 RSS 覆盖率：总命中、每队列命中与最大偏差 |
| `lib/sync_zlbench.sh` | 发压机侧 zlbench 引擎同步库（仅 source）：`sync_zlbench_to <host>` 按内容哈希比对、不一致才 scp 并回读校验；同步不上返回 1 让调用方回退 wrk/h2load（旧版“存在即跳过”会永跑旧引擎，其自带的 `requests_failed` 把零容忍 SLA 判成 FAIL） |
| `lib/gen_config_reference.py` | 从 `src/config.zig` 的 `Config` 结构自动生成 `docs/CONFIG_REFERENCE.md`；`--check` 供 CI fail-closed 校验是否过期 |
| `zlstack-crontab` | crontab 安装模板（每日 02:00 触发 `nightly_cron.sh`）。使用：`crontab scripts/zlstack-crontab` |

---

## 十一、压机侧辅助工具与长连接 (Loadgen Tools)

> 目录说明：工具位于 [`../tools/bench/`](../tools/bench/)，构建与用法见 [tools/bench/README.md](../tools/bench/README.md)。

位于 `tools/bench/` 目录：

| 工具 / 脚本 | 说明 |
|---|---|
| `idle_conn_holder.c` / `idle_conn_holder` | 高性能 C 语言 epoll 长连接持有器（支持单机 50k+ 空闲或低频心跳长连接） |
| `idle_conn_holder.py` | Python 跨平台长连接持有器原型 |
| `run_multi_ip_holder.sh` | 协同 2 台发压机、6 个源 IP 冲刺超高并发长连接（C10k~C100k+） |
| `remote_wrk.sh` | SSH 远程标准 wrk 压测包装器（支持并发与持续时间参数） |
| `remote_wrk2.sh` | SSH 远程 wrk2 速率受限压测包装器（支持 `--rate` 参数） |
| `perf_collect.sh` | 抓取 SUT 进程 CPU 热点（`perf record`）与生成火焰图 |
| `libbind.c` | 发压端 LD_PRELOAD 库，拦截 `connect` 并绑定源 IP，同时启用 `IP_BIND_ADDRESS_NO_PORT` |

---

## 十二、归档脚本与历史实验 (Archive)

特定历史缺陷复现与一次性实验评测脚本严重依赖实验室双机硬件与拓扑，已在开源清理中从仓库移除。

---

## 规范与约束

1. **执行权限**：所有新建脚本必须赋予可执行权限（`chmod +x`）。
2. **环境参数解耦**：所有压测脚本优先 source `scripts/benchmark.env`；本地特异配置请复制 `benchmark.env.example` 使用，严禁提交含私有 IP 的实例文件。
3. **Fail-Closed 约束**：门禁与压测脚本必须遵循 fail-closed 原则，任何前置检查（网络/大页/进程）失败必须立即非 0 退出，禁止静默吞错。
4. **统一入口与 `--help` 约定**：新增可执行脚本必须支持 `-h|--help`（打印用法后以 0 退出，且不产生任何副作用）；仅 source 的函数库（`benchmark_gate_lib.sh`、`lib/sync_zlbench.sh`）与被 import 的模块（`owned_process.py`）不要求 `--help`。历史脚本的用法可随时通过 `./scripts/zlstack.sh describe <name>` 查看文件头注释。新增/删除脚本时必须同步更新本 README 索引，`./scripts/zlstack.sh list --check` 会在 CI 中 fail-closed 检出未登记脚本或失效索引。
