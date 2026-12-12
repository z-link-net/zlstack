#!/usr/bin/env bash
# bench_ab.sh — A/B 双轮压测对比执行器（同参数交替采样）
# 用法：./scripts/bench/http/bench_ab.sh [参数]，详见脚本内说明。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

TOTAL_CONNS="${1:-3000}"
DURATION="${2:-20}"
CONNS_PER_HOST=$((TOTAL_CONNS / 2))

SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
GEN1="${LOADGEN1_IP:-192.168.2.31}"
GEN2="${LOADGEN2_IP:-192.168.2.32}"

OUT1="/tmp/wrk_ab_gen1.log"
OUT2="/tmp/wrk_ab_gen2.log"

# Clean old
ssh -o StrictHostKeyChecking=no root@${GEN1} "rm -f /tmp/wrk_run.log" &
ssh -o StrictHostKeyChecking=no root@${GEN2} "rm -f /tmp/wrk_run.log" &
wait

# Launch simultaneously on GEN1 and GEN2 with libbind.so
ssh -o StrictHostKeyChecking=no root@${GEN1} "ulimit -n 1048576 2>/dev/null || true; LD_PRELOAD=/tmp/libbind.so wrk -t8 -c${CONNS_PER_HOST} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:${SUT_PORT}/ > /tmp/wrk_run.log 2>&1" &
PID1=$!
ssh -o StrictHostKeyChecking=no root@${GEN2} "ulimit -n 1048576 2>/dev/null || true; LD_PRELOAD=/tmp/libbind.so wrk -t8 -c${CONNS_PER_HOST} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:${SUT_PORT}/ > /tmp/wrk_run.log 2>&1" &
PID2=$!

wait $PID1 $PID2

scp -q -o StrictHostKeyChecking=no root@${GEN1}:/tmp/wrk_run.log "$OUT1"
scp -q -o StrictHostKeyChecking=no root@${GEN2}:/tmp/wrk_run.log "$OUT2"

python3 - <<PYEOF
import re

def parse(path):
    with open(path) as f:
        txt = f.read()
    qps = 0.0
    p50 = "0ms"
    p99 = "0ms"
    errs = 0
    m = re.search(r'Requests/sec:\s+([\d\.]+)', txt)
    if m: qps = float(m.group(1))
    m = re.search(r'50%\s+([\d\.]+(?:ms|us|s))', txt)
    if m: p50 = m.group(1)
    m = re.search(r'99%\s+([\d\.]+(?:ms|us|s))', txt)
    if m: p99 = m.group(1)
    m = re.search(r'Socket errors:.*timeout\s+(\d+)', txt)
    if m: errs = int(m.group(1))
    return qps, p50, p99, errs

q1, p50_1, p99_1, e1 = parse("$OUT1")
q2, p50_2, p99_2, e2 = parse("$OUT2")

total_qps = q1 + q2
print(f"GEN1 (.31) QPS: {q1:10.2f} | P50: {p50_1:>8} | P99: {p99_1:>8} | Errs: {e1}")
print(f"GEN2 (.32) QPS: {q2:10.2f} | P50: {p50_2:>8} | P99: {p99_2:>8} | Errs: {e2}")
print(f"聚合 QPS:       {total_qps:10.2f} | 总错误: {e1 + e2}")
PYEOF
