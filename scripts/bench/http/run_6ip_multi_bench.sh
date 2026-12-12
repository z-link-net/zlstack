#!/usr/bin/env bash
# run_6ip_multi_bench.sh
# 采用单一 SSH 通道批处理拉起远端 wrk 实例，彻底避免 SSH MaxStartups 拒绝连接
# 6 个源 IP (GEN1: 31, 34, 35; GEN2: 32, 36, 37) 并行打流 SUT
#
# 用法：
#   全端口模式（4 端口 × 6 IP = 24 wrk）：
#     ./run_6ip_multi_bench.sh [DURATION=20] [CONNS_PER_FLOW=300] [THREADS=2]
#
#   单端口模式（6 IP 打单一端口，输出 per-IP QPS，原 bench_port_6ip.sh 功能）：
#     ./run_6ip_multi_bench.sh <PORT> [DURATION=15] [CONNS_PER_IP=250] [THREADS=2]
#     例：./run_6ip_multi_bench.sh 8082 15 300

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

# 环境变量动态解耦（优先加载 benchmark.env）
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

GEN1="${LOADGEN1_IP:-192.168.2.31}"
GEN2="${LOADGEN2_IP:-192.168.2.32}"
SUT_IP="${SUT_IP:-192.168.2.148}"
SSH_BIND_IP="${SSH_BIND_IP:-192.168.2.149}"
SSH_CMD="ssh -b ${SSH_BIND_IP} -o StrictHostKeyChecking=no"

# 构造 6 个源 IP 列表 (每台压机 1 物理 + 2 VIP)
GEN1_ALL_IPS="${GEN1} ${LOADGEN1_VIPS:-192.168.2.34 192.168.2.35}"
GEN2_ALL_IPS="${GEN2} ${LOADGEN2_VIPS:-192.168.2.36 192.168.2.37}"
# 提取每台压机的 IP 末段用于日志命名
GEN1_SUFFIXES=()
for ip in ${GEN1_ALL_IPS}; do GEN1_SUFFIXES+=("${ip##*.}"); done
GEN2_SUFFIXES=()
for ip in ${GEN2_ALL_IPS}; do GEN2_SUFFIXES+=("${ip##*.}"); done

ZLBENCH_BIN="${ROOT_DIR}/zlbench/zig-out/bin/zlbench"
USE_ZLBENCH="${USE_ZLBENCH:-1}"

# 自动同步并验证发压机上的 zlbench 引擎（按内容哈希比对，不一致才装）。
# 不能只判「存在」：那样装过的引擎永不更新，会拿着旧版跑门禁（详见 lib/sync_zlbench.sh 头注释）。
# 同步不上就回退 wrk：本脚本的 SLA 是 total_errs==0 零容忍，旧引擎的自带失败会把无故障的 SUT 判成 FAIL。
if [[ "$USE_ZLBENCH" == "1" ]]; then
    source "${ROOT_DIR}/scripts/lib/sync_zlbench.sh"
    sync_zlbench_to "${GEN1}" || USE_ZLBENCH=0
    sync_zlbench_to "${GEN2}" || USE_ZLBENCH=0
fi

# ---------------------------------------------------------------------------
# 判断模式：$1 为合法端口号（4位数字）时进入单端口模式
# ---------------------------------------------------------------------------
if [[ "${1:-}" =~ ^[0-9]{4,5}$ ]]; then
    PORT="${1}"
    DURATION="${2:-15}"
    CONNS_PER_IP="${3:-250}"   # 6 * 250 = 1500 并发 (>1k)
    THREADS="${4:-2}"
    SCHEME="${BENCH_SCHEME:-${5:-http}}"

    echo "=========================================================="
    echo "6-IP Single-Port Benchmark (Engine: $([ "$USE_ZLBENCH" == "1" ] && echo "zlbench Native" || echo "wrk + libbind"))"
    echo "Target:      ${SCHEME}://${SUT_IP}:${PORT}/"
    echo "Duration:    ${DURATION}s  |  Conns/IP: ${CONNS_PER_IP}  |  Total: $((CONNS_PER_IP * 6))"
    echo "=========================================================="

    ${SSH_CMD} root@${GEN1} "rm -f /tmp/wrk_6ip_sp_*.log /tmp/zlbench_6ip_sp_*.json" &
    ${SSH_CMD} root@${GEN2} "rm -f /tmp/wrk_6ip_sp_*.log /tmp/zlbench_6ip_sp_*.json" &
    wait

    if [[ "$USE_ZLBENCH" == "1" ]]; then
        echo "[*] Launching 3 zlbench instances on GEN1..."
        ${SSH_CMD} root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN1_ALL_IPS}; do
    s=\${ip##*.}
    /usr/local/bin/zlbench -c ${CONNS_PER_IP} -t ${THREADS} -d ${DURATION}s --bind \${ip} --json ${SCHEME}://${SUT_IP}:${PORT}/ > /tmp/zlbench_6ip_sp_\${s}.json 2>&1 &
done
wait
EOF
        PID_GEN1=$!

        echo "[*] Launching 3 zlbench instances on GEN2..."
        ${SSH_CMD} root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN2_ALL_IPS}; do
    s=\${ip##*.}
    /usr/local/bin/zlbench -c ${CONNS_PER_IP} -t ${THREADS} -d ${DURATION}s --bind \${ip} --json ${SCHEME}://${SUT_IP}:${PORT}/ > /tmp/zlbench_6ip_sp_\${s}.json 2>&1 &
done
wait
EOF
        PID_GEN2=$!
    else
        echo "[*] Launching 3 wrk instances on GEN1..."
        ${SSH_CMD} root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN1_ALL_IPS}; do
    s=\${ip##*.}
    BIND_IP=\${ip} LD_PRELOAD=/tmp/libbind.so timeout --kill-after=5 $((DURATION + 15)) wrk -t${THREADS} -c${CONNS_PER_IP} -d${DURATION}s --timeout 10s --latency ${SCHEME}://${SUT_IP}:${PORT}/ > /tmp/wrk_6ip_sp_\${s}.log 2>&1 &
done
wait
EOF
        PID_GEN1=$!

        echo "[*] Launching 3 wrk instances on GEN2..."
        ${SSH_CMD} root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN2_ALL_IPS}; do
    s=\${ip##*.}
    BIND_IP=\${ip} LD_PRELOAD=/tmp/libbind.so timeout --kill-after=5 $((DURATION + 15)) wrk -t${THREADS} -c${CONNS_PER_IP} -d${DURATION}s --timeout 10s --latency ${SCHEME}://${SUT_IP}:${PORT}/ > /tmp/wrk_6ip_sp_\${s}.log 2>&1 &
done
wait
EOF
        PID_GEN2=$!
    fi

    echo "[*] All 6 benchmark instances running. Waiting ${DURATION}s..."
    wait $PID_GEN1 $PID_GEN2

    echo "=========================================================="
    echo "Benchmark Finished. Results for Port ${PORT}:"
    echo "=========================================================="

    python3 - <<PYEOF
import subprocess, re, json

port  = "${PORT}"
GEN1 = "${GEN1}"
GEN2 = "${GEN2}"
GEN1_SUFFIXES = "${GEN1_SUFFIXES[*]}".split()
GEN2_SUFFIXES = "${GEN2_SUFFIXES[*]}".split()

pairs = []
for i, s in enumerate(GEN1_SUFFIXES):
    label = f"GEN1 (.{s})" if i == 0 else f"GEN1 (.{s} VIP)"
    pairs.append((label, GEN1, s))
for i, s in enumerate(GEN2_SUFFIXES):
    label = f"GEN2 (.{s})" if i == 0 else f"GEN2 (.{s} VIP)"
    pairs.append((label, GEN2, s))

total_qps  = 0.0
gen1_qps   = 0.0
gen2_qps   = 0.0
total_errs = 0
all_p50 = []
all_p99 = []

def parse_log(txt):
    qps = 0.0; errs = 0
    p50 = "0ms"; p99 = "0ms"
    m = re.search(r'Requests/sec:\s+([\d\.]+)', txt)
    if m: qps = float(m.group(1))
    m = re.search(r'timeout\s+(\d+)', txt)
    if m: errs = int(m.group(1))
    m = re.search(r'50%\s+([\d\.]+(?:ms|us|s))', txt)
    if m: p50 = m.group(1)
    m = re.search(r'99%\s+([\d\.]+(?:ms|us|s))', txt)
    if m: p99 = m.group(1)
    return qps, errs, p50, p99

def parse_content(raw):
    raw = raw.strip()
    idx1 = raw.find("{")
    idx2 = raw.rfind("}")
    if idx1 != -1 and idx2 != -1 and idx2 > idx1:
        try:
            d = json.loads(raw[idx1:idx2+1])
            qps = float(d.get("qps", 0.0))
            errs = int(d.get("requests_failed", 0))
            p50 = f"{d['latency_ms']['p50']:.2f}ms"
            p99 = f"{d['latency_ms']['p99']:.2f}ms"
            return qps, errs, p50, p99
        except Exception:
            pass
    return parse_log(raw)

for label, host, s in pairs:
    res = subprocess.run(
        ["ssh", "-b", "${SSH_BIND_IP}", "-o", "StrictHostKeyChecking=no", f"root@{host}", f"cat /tmp/zlbench_6ip_sp_{s}.json 2>/dev/null || cat /tmp/wrk_6ip_sp_{s}.log 2>/dev/null"],
        capture_output=True, text=True)
    qps, errs, p50, p99 = parse_content(res.stdout)
    total_qps  += qps
    total_errs += errs
    if "GEN1" in label:
        gen1_qps += qps
    else:
        gen2_qps += qps
    all_p50.append(p50)
    all_p99.append(p99)
    print(f"  {label:<20}  QPS: {qps:10.2f}  P50: {p50:>8}  P99: {p99:>8}  Errs: {errs}")

print("------------------------------------------")
print(f"  GEN1 QPS: {gen1_qps:10.2f} | GEN2 QPS: {gen2_qps:10.2f}")
print(f"  Port {port} Total 6-IP QPS: {total_qps:10.2f}  Total Errs: {total_errs}")
print(f"  P50 范围: {all_p50} | P99 范围: {all_p99}")
sla_status = "PASS" if total_errs == 0 and total_qps > 0 else "FAIL"
print(f"  SLA 判定: {sla_status} (QPS: {total_qps:.2f}, Errs: {total_errs})")
print(f"__BENCH_METRICS__|qps={total_qps:.2f}|errs={total_errs}|sla={sla_status}|p50={all_p50}|p99={all_p99}")
print("==========================================")
PYEOF

    exit 0
fi

# ---------------------------------------------------------------------------
# 全端口模式（默认）：4 端口 × 6 IP = 24 wrk 实例
# ---------------------------------------------------------------------------
PORTS_STR="${BENCH_PORTS:-8080 8081 8082 8083}"
read -r -a PORTS <<< "$PORTS_STR"
DURATION="${1:-20}"
CONNS_PER_FLOW="${2:-300}"  # 6 * 300 = 1800 并发/端口 (>1k)
THREADS="${3:-2}"

echo "=========================================================="
echo "6-IP Multi-Port RSS Balance Benchmark (Optimized Single SSH)"
echo "Target SUT:      ${SUT_IP}:${PORTS[*]}"
echo "Duration:        ${DURATION}s"
echo "Flows per port:  6 client IPs (3 from GEN1, 3 from GEN2)"
echo "Conns per flow:  ${CONNS_PER_FLOW}"
echo "Total per port:  $((CONNS_PER_FLOW * 6)) conns (>1,000 conns)"
echo "Grand Total:     $((CONNS_PER_FLOW * 6 * ${#PORTS[@]})) connections across 24 wrk instances"
echo "(Tip: pass a port number as \$1, e.g. './run_6ip_multi_bench.sh 8082', for single-port per-IP mode)"
echo "=========================================================="

# 1. 清理历史日志
${SSH_CMD} root@${GEN1} "rm -f /tmp/wrk_6ip_*.log /tmp/zlbench_6ip_*.json" &
${SSH_CMD} root@${GEN2} "rm -f /tmp/wrk_6ip_*.log /tmp/zlbench_6ip_*.json" &
wait

# 2. 单会话拉起 GEN1 上的 12 个实例
echo "[*] Launching 12 instances on GEN1 in single batch..."
if [[ "$USE_ZLBENCH" == "1" ]]; then
    ${SSH_CMD} root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN1_ALL_IPS}; do
    s=\${ip##*.}
    for p in ${PORTS_STR}; do
        /usr/local/bin/zlbench -c ${CONNS_PER_FLOW} -t ${THREADS} -d ${DURATION}s --bind \${ip} --json http://${SUT_IP}:\${p}/ > /tmp/zlbench_6ip_\${s}_\${p}.json 2>&1 &
    done
done
wait
EOF
    PID_GEN1=$!
else
    ${SSH_CMD} root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN1_ALL_IPS}; do
    s=\${ip##*.}
    for p in ${PORTS_STR}; do
        BIND_IP=\${ip} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:\${p}/ > /tmp/wrk_6ip_\${s}_\${p}.log 2>&1 &
    done
done
wait
EOF
    PID_GEN1=$!
fi

# 3. 单会话拉起 GEN2 上的 12 个实例
echo "[*] Launching 12 instances on GEN2 in single batch..."
if [[ "$USE_ZLBENCH" == "1" ]]; then
    ${SSH_CMD} root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN2_ALL_IPS}; do
    s=\${ip##*.}
    for p in ${PORTS_STR}; do
        /usr/local/bin/zlbench -c ${CONNS_PER_FLOW} -t ${THREADS} -d ${DURATION}s --bind \${ip} --json http://${SUT_IP}:\${p}/ > /tmp/zlbench_6ip_\${s}_\${p}.json 2>&1 &
    done
done
wait
EOF
    PID_GEN2=$!
else
    ${SSH_CMD} root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN2_ALL_IPS}; do
    s=\${ip##*.}
    for p in ${PORTS_STR}; do
        BIND_IP=\${ip} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:\${p}/ > /tmp/wrk_6ip_\${s}_\${p}.log 2>&1 &
    done
done
wait
EOF
    PID_GEN2=$!
fi

echo "[*] All 24 instances launched. Waiting for benchmark to complete (${DURATION}s)..."
wait $PID_GEN1 $PID_GEN2

echo "=========================================================="
echo "Benchmark Finished. Parsing results by Port..."
echo "=========================================================="

python3 - <<PYEOF
import subprocess, re, json

ports     = [int(p) for p in "${PORTS_STR}".split()]
gen1_ips  = "${GEN1_SUFFIXES[*]}".split()
gen2_ips  = "${GEN2_SUFFIXES[*]}".split()
total_qps = 0.0
total_errs = 0

def parse_log(txt):
    qps = 0.0; errs = 0
    m = re.search(r'Requests/sec:\s+([\d\.]+)', txt)
    if m: qps = float(m.group(1))
    m = re.search(r'timeout\s+(\d+)', txt)
    if m: errs = int(m.group(1))
    return qps, errs

def parse_content(raw):
    raw = raw.strip()
    idx1 = raw.find("{")
    idx2 = raw.rfind("}")
    if idx1 != -1 and idx2 != -1 and idx2 > idx1:
        try:
            d = json.loads(raw[idx1:idx2+1])
            qps = float(d.get("qps", 0.0))
            errs = int(d.get("requests_failed", 0))
            return qps, errs
        except Exception:
            pass
    return parse_log(raw)

for p in ports:
    print(f"\n--- Port {p} ---")
    p_qps = 0.0; p_errs = 0
    for s in gen1_ips:
        res = subprocess.run(
            ["ssh", "-b", "${SSH_BIND_IP}", "-o", "StrictHostKeyChecking=no", "root@${GEN1}", f"cat /tmp/zlbench_6ip_{s}_{p}.json 2>/dev/null || cat /tmp/wrk_6ip_{s}_{p}.log 2>/dev/null"],
            capture_output=True, text=True)
        qps, errs = parse_content(res.stdout)
        p_qps += qps; p_errs += errs
        print(f"  [GEN1 IP .{s}] QPS: {qps:10.2f}, Errs: {errs}")
    for s in gen2_ips:
        res = subprocess.run(
            ["ssh", "-b", "${SSH_BIND_IP}", "-o", "StrictHostKeyChecking=no", "root@${GEN2}", f"cat /tmp/zlbench_6ip_{s}_{p}.json 2>/dev/null || cat /tmp/wrk_6ip_{s}_{p}.log 2>/dev/null"],
            capture_output=True, text=True)
        qps, errs = parse_content(res.stdout)
        p_qps += qps; p_errs += errs
        print(f"  [GEN2 IP .{s}] QPS: {qps:10.2f}, Errs: {errs}")
    print(f"==> Port {p} Total QPS: {p_qps:10.2f}, Total Errs: {p_errs}")
    total_qps += p_qps
    total_errs += p_errs

print("==========================================================")
print(f"Grand Total Cluster QPS:  {total_qps:10.2f}")
print(f"Grand Total Cluster Errs: {total_errs}")
sla_status = "PASS" if total_errs == 0 and total_qps > 0 else "FAIL"
print(f"SLA Verdict:              {sla_status} (QPS: {total_qps:.2f}, Errs: {total_errs})")
print(f"__BENCH_METRICS__|qps={total_qps:.2f}|errs={total_errs}|sla={sla_status}")
print("==========================================================")
PYEOF
