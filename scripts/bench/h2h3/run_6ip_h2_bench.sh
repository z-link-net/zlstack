#!/usr/bin/env bash
# run_6ip_h2_bench.sh
# 6 IP 并发 HTTP/2 (TLS 1.3 / h2c) 极限压测
# GEN1: 192.168.2.31, 192.168.2.34, 192.168.2.35
# GEN2: 192.168.2.32, 192.168.2.36, 192.168.2.37
# SUT:  192.168.2.148

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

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

GEN1_ALL_IPS="${GEN1} ${LOADGEN1_VIPS:-192.168.2.34 192.168.2.35}"
GEN2_ALL_IPS="${GEN2} ${LOADGEN2_VIPS:-192.168.2.36 192.168.2.37}"

GEN1_SUFFIXES=()
for ip in ${GEN1_ALL_IPS}; do GEN1_SUFFIXES+=("${ip##*.}"); done
GEN2_SUFFIXES=()
for ip in ${GEN2_ALL_IPS}; do GEN2_SUFFIXES+=("${ip##*.}"); done

ZLBENCH_BIN="${ROOT_DIR}/zlbench/zig-out/bin/zlbench"
USE_ZLBENCH="${USE_ZLBENCH:-1}"

# 自动同步并验证发压机上的 zlbench 引擎（按内容哈希比对，不一致才装）。
# 不能只判「存在」：那样装过的引擎永不更新，门禁跑的是旧版而输出看着正常（见 lib/sync_zlbench.sh）。
# 同步不上则回退 h2load，避开“引擎版本 unknown”的读数。
if [[ "$USE_ZLBENCH" == "1" ]]; then
    source "${ROOT_DIR}/scripts/lib/sync_zlbench.sh"
    sync_zlbench_to "${GEN1}" || USE_ZLBENCH=0
    sync_zlbench_to "${GEN2}" || USE_ZLBENCH=0
fi
PORT="${1:-8443}"
DURATION="${2:-10}"
CONNS_PER_IP="${3:-20}"
STREAMS_PER_CONN="${4:-10}"
SCHEME="${5:-https}"
REQ_PATH="${6:-/}"

# h2load rejects the "h2c://" pseudo-scheme; cleartext HTTP/2 (prior knowledge)
# is requested with a plain "http://" URI. Keep h2c as the CLI selector while
# translating the transport scheme h2load actually understands.
TRANSPORT_SCHEME="${SCHEME}"
if [ "${TRANSPORT_SCHEME}" = "h2c" ]; then
    TRANSPORT_SCHEME="http"
fi

TARGET_URL="${TRANSPORT_SCHEME}://${SUT_IP}:${PORT}${REQ_PATH}"
TOTAL_CONNS=$((CONNS_PER_IP * 6))
TOTAL_STREAMS=$((TOTAL_CONNS * STREAMS_PER_CONN))

echo "=========================================================="
echo "          6-IP Distributed HTTP/2 Benchmark               "
echo "=========================================================="
echo "Target:           ${TARGET_URL}"
echo "Duration:         ${DURATION}s"
echo "Conns/IP:         ${CONNS_PER_IP}  (Total Connections: ${TOTAL_CONNS})"
echo "Streams/Conn:     ${STREAMS_PER_CONN}  (Total In-flight Streams: ${TOTAL_STREAMS})"
echo "=========================================================="

WARMUP_SECS="${WARMUP_SECS:-3}"
WARMUP_OPT=""
if [ -n "${WARMUP_SECS}" ] && [ "${WARMUP_SECS}" -gt 0 ]; then
    WARMUP_OPT="--warmup ${WARMUP_SECS}s"
fi

# 确保发压机上的日志清理
${SSH_CMD} root@${GEN1} "rm -f /tmp/h2load_6ip_*.log /tmp/zlbench_h2_*.json" &
${SSH_CMD} root@${GEN2} "rm -f /tmp/h2load_6ip_*.log /tmp/zlbench_h2_*.json" &
wait

if [[ "$USE_ZLBENCH" == "1" ]]; then
    echo "[*] Launching 3 zlbench H2 instances on GEN1 (${GEN1_ALL_IPS})..."
    ${SSH_CMD} root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN1_ALL_IPS}; do
    s=\${ip##*.}
    /usr/local/bin/zlbench --h2 -c ${CONNS_PER_IP} -s ${STREAMS_PER_CONN} -t 2 -d ${DURATION}s ${WARMUP_OPT} --timeout 15s --bind \${ip} --json "${TARGET_URL}" > /tmp/zlbench_h2_\${s}.json 2>&1 &
done
wait
EOF
    PID_GEN1=$!

    echo "[*] Launching 3 zlbench H2 instances on GEN2 (${GEN2_ALL_IPS})..."
    ${SSH_CMD} root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN2_ALL_IPS}; do
    s=\${ip##*.}
    /usr/local/bin/zlbench --h2 -c ${CONNS_PER_IP} -s ${STREAMS_PER_CONN} -t 2 -d ${DURATION}s ${WARMUP_OPT} --timeout 15s --bind \${ip} --json "${TARGET_URL}" > /tmp/zlbench_h2_\${s}.json 2>&1 &
done
wait
EOF
    PID_GEN2=$!
else
    echo "[*] Launching 3 h2load instances on GEN1 (${GEN1_ALL_IPS})..."
    ${SSH_CMD} root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN1_ALL_IPS}; do
    s=\${ip##*.}
    BIND_IP=\${ip} LD_PRELOAD=/tmp/libbind.so timeout --kill-after=5 $((DURATION + 15)) h2load -D${DURATION} -c${CONNS_PER_IP} -m${STREAMS_PER_CONN} --connection-active-timeout=15 --connection-inactivity-timeout=15 "${TARGET_URL}" > /tmp/h2load_6ip_\${s}.log 2>&1 &
done
wait
EOF
    PID_GEN1=$!

    echo "[*] Launching 3 h2load instances on GEN2 (${GEN2_ALL_IPS})..."
    ${SSH_CMD} root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
for ip in ${GEN2_ALL_IPS}; do
    s=\${ip##*.}
    BIND_IP=\${ip} LD_PRELOAD=/tmp/libbind.so timeout --kill-after=5 $((DURATION + 15)) h2load -D${DURATION} -c${CONNS_PER_IP} -m${STREAMS_PER_CONN} --connection-active-timeout=15 --connection-inactivity-timeout=15 "${TARGET_URL}" > /tmp/h2load_6ip_\${s}.log 2>&1 &
done
wait
EOF
    PID_GEN2=$!
fi

echo "[*] All 6 benchmark instances running. Waiting for ${DURATION}s test to complete..."
wait $PID_GEN1 $PID_GEN2

echo "=========================================================="
echo "Benchmark Finished. Aggregating 6-IP Results:"
echo "=========================================================="

python3 - <<PYEOF
import subprocess, re, json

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

total_qps = 0.0
gen1_qps  = 0.0
gen2_qps  = 0.0
total_reqs = 0
total_succ = 0
total_fail = 0
total_errs = 0
total_to   = 0

def parse_log(txt):
    qps = 0.0
    reqs = succ = fail = errs = to = 0
    mean_req = "N/A"
    
    m = re.search(r'finished in .*?,\s*([\d\.]+)\s*req/s', txt)
    if m:
        qps = float(m.group(1))
    
    m = re.search(r'requests:\s*(\d+)\s*total,\s*(\d+)\s*started,\s*(\d+)\s*done,\s*(\d+)\s*succeeded,\s*(\d+)\s*failed,\s*(\d+)\s*errored,\s*(\d+)\s*timeout', txt)
    if m:
        reqs = int(m.group(1))
        succ = int(m.group(4))
        fail = int(m.group(5))
        errs = int(m.group(6))
        to   = int(m.group(7))
        
    m = re.search(r'time for request:\s+[\d\.]+\w+\s+[\d\.]+\w+\s+([\d\.]+\w+)', txt)
    if m:
        mean_req = m.group(1)

    return qps, reqs, succ, fail, errs, to, mean_req

for label, host, s in pairs:
    res = subprocess.run(
        ["ssh", "-b", "${SSH_BIND_IP}", "-o", "StrictHostKeyChecking=no", f"root@{host}", f"cat /tmp/zlbench_h2_{s}.json 2>/dev/null || cat /tmp/h2load_6ip_{s}.log 2>/dev/null"],
        capture_output=True, text=True)
    raw = res.stdout.strip()
    idx1 = raw.find("{")
    idx2 = raw.rfind("}")
    if idx1 != -1 and idx2 != -1 and idx2 > idx1:
        try:
            d = json.loads(raw[idx1:idx2+1])
            qps = float(d.get("qps", 0.0))
            reqs = int(d.get("requests_completed", 0))
            succ = int(d.get("status_2xx", 0))
            fail = int(d.get("requests_failed", 0))
            errs = int(d.get("errors_connect", 0) + d.get("errors_read_write", 0))
            to = int(d.get("errors_timeout", 0))
            lat_mean = d.get("latency_ms", {}).get("mean", 0.0)
            mean_req = f"{lat_mean:.2f}ms"
        except Exception as e:
            qps, reqs, succ, fail, errs, to, mean_req = parse_log(raw)
    else:
        qps, reqs, succ, fail, errs, to, mean_req = parse_log(raw)
    total_qps  += qps
    total_reqs += reqs
    total_succ += succ
    total_fail += fail
    total_errs += errs
    total_to   += to
    if "GEN1" in label:
        gen1_qps += qps
    else:
        gen2_qps += qps
    print(f"  {label:<18}  QPS: {qps:10.2f}  Succ: {succ:8}  Mean Lat: {mean_req:>8}  Err: {errs}  TO: {to}")

print("----------------------------------------------------------")
print(f"  Total Aggregated QPS:  {total_qps:10.2f} req/s")
print(f"  GEN1 Subtotal QPS:     {gen1_qps:10.2f} req/s")
print(f"  GEN2 Subtotal QPS:     {gen2_qps:10.2f} req/s")
print(f"  Total Completed Reqs:  {total_reqs}")
print(f"  Total Succeeded Reqs:  {total_succ}")
print(f"  Total Errors/Failures: {total_errs + total_fail}")
print(f"  Total Timeouts:        {total_to}")
sla_status = "PASS" if (total_errs + total_fail + total_to) == 0 and total_qps > 0 else "FAIL"
print(f"  SLA Verdict:           {sla_status}")
print(f"__BENCH_METRICS__|qps={total_qps:.2f}|errs={total_errs + total_fail + total_to}|sla={sla_status}|reqs={total_reqs}")
print("==========================================================")
PYEOF
