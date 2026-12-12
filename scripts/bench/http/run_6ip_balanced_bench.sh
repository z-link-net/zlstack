#!/usr/bin/env bash
# run_6ip_balanced_bench.sh
# 6 IP 轮转映射 4 端口，1 核 1 进程避免发机 CPU 饥饿
# 每个端口由独立源 IP 对打，单端口并发 1,200 (>1k 并发要求)
# 4 端口全开，总并发 4,800

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

GEN1="${GEN1_IP:-192.168.2.31}"
GEN2="${GEN2_IP:-192.168.2.32}"
SUT_IP="${SUT_IP:-192.168.2.148}"

DURATION="${1:-30}"
CONNS_PER_FLOW="${2:-600}"  # 2 * 600 = 1200 并发/端口 (>1k)
THREADS="${3:-2}"

echo "=========================================================="
echo "6-IP Balanced Multi-Port Benchmark"
echo "Target SUT:      ${SUT_IP}: 8080, 8081, 8082, 8083"
echo "Duration:        ${DURATION}s"
echo "Port 8080:       GEN1 (${GEN1_IP:-192.168.2.31}) + GEN2 (${GEN2_IP:-192.168.2.32})"
echo "Port 8081:       GEN1 (${GEN1_IP2:-192.168.2.34}) + GEN2 (${GEN2_IP2:-192.168.2.36})"
echo "Port 8082:       GEN1 (${GEN1_IP3:-192.168.2.35}) + GEN2 (${GEN2_IP3:-192.168.2.37})"
echo "Port 8083:       GEN1 (${GEN1_IP:-192.168.2.31}) + GEN2 (${GEN2_IP3:-192.168.2.37})"
echo "Concurrency:     ${CONNS_PER_FLOW} per flow -> $((CONNS_PER_FLOW * 2)) conns/port (>1k)"
echo "Total Conns:     $((CONNS_PER_FLOW * 8)) across 8 wrk instances (4 per host = 1 per core)"
echo "=========================================================="

# 清理历史日志
ssh -o StrictHostKeyChecking=no root@${GEN1} "rm -f /tmp/wrk_bal_*.log" &
ssh -o StrictHostKeyChecking=no root@${GEN2} "rm -f /tmp/wrk_bal_*.log" &
wait

# 在 GEN1 启动 4 个 wrk (分别对应 8080, 8081, 8082, 8083，使用 31, 34, 35, 31)
echo "[*] Launching 4 wrk instances on GEN1..."
ssh -o StrictHostKeyChecking=no root@${GEN1} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
BIND_IP=${GEN1_IP:-192.168.2.31} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8080/ > /tmp/wrk_bal_8080.log 2>&1 &
BIND_IP=${GEN1_IP2:-192.168.2.34} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8081/ > /tmp/wrk_bal_8081.log 2>&1 &
BIND_IP=${GEN1_IP3:-192.168.2.35} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8082/ > /tmp/wrk_bal_8082.log 2>&1 &
BIND_IP=${GEN1_IP2:-192.168.2.34} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8083/ > /tmp/wrk_bal_8083.log 2>&1 &
wait
EOF
PID_GEN1=$!

# 在 GEN2 启动 4 个 wrk (分别对应 8080, 8081, 8082, 8083)
echo "[*] Launching 4 wrk instances on GEN2..."
ssh -o StrictHostKeyChecking=no root@${GEN2} "bash -s" <<EOF &
ulimit -n 1048576 2>/dev/null || true
BIND_IP=${GEN2_IP:-192.168.2.32} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8080/ > /tmp/wrk_bal_8080.log 2>&1 &
BIND_IP=${GEN2_IP2:-192.168.2.36} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8081/ > /tmp/wrk_bal_8081.log 2>&1 &
BIND_IP=${GEN2_IP3:-192.168.2.37} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8082/ > /tmp/wrk_bal_8082.log 2>&1 &
BIND_IP=${GEN2_IP:-192.168.2.32} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_FLOW} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8083/ > /tmp/wrk_bal_8083.log 2>&1 &
wait
EOF
PID_GEN2=$!

echo "[*] Benchmark is running across 4 ports for ${DURATION}s..."
wait $PID_GEN1 $PID_GEN2

echo "=========================================================="
echo "Benchmark Finished. Parsing Results..."
echo "=========================================================="

python3 -c "
import subprocess, re

ports = [8080, 8081, 8082, 8083]
ip_map = {
    8080: ('${GEN1_IP:-192.168.2.31}', '${GEN2_IP:-192.168.2.32}'),
    8081: ('${GEN1_IP2:-192.168.2.34}', '${GEN2_IP2:-192.168.2.36}'),
    8082: ('${GEN1_IP3:-192.168.2.35}', '${GEN2_IP3:-192.168.2.37}'),
    8083: ('${GEN1_IP2:-192.168.2.34}', '${GEN2_IP:-192.168.2.32}')
}

total_qps = 0.0

def parse_log(content):
    qps = 0.0
    errs = 0
    p50, p99 = '0ms', '0ms'
    m_qps = re.search(r'Requests/sec:\s+([\d\.]+)', content)
    if m_qps:
        qps = float(m_qps.group(1))
    m_p50 = re.search(r'50%\s+([\d\.]+\w+)', content)
    if m_p50:
        p50 = m_p50.group(1)
    m_p99 = re.search(r'99%\s+([\d\.]+\w+)', content)
    if m_p99:
        p99 = m_p99.group(1)
    m_err = re.search(r'Socket errors:.*?connect\s+(\d+).*?read\s+(\d+).*?write\s+(\d+).*?timeout\s+(\d+)', content)
    if m_err:
        errs = sum(int(x) for x in m_err.groups())
    return qps, p50, p99, errs

print(f'{\"Port\":<6} | {\"GEN1 (Client IP)\":<20} | {\"GEN2 (Client IP)\":<20} | {\"Total QPS\":<12} | {\"Errors\":<8}')
print('-' * 76)

for p in ports:
    res1 = subprocess.run(['ssh', '-o', 'StrictHostKeyChecking=no', 'root@${GEN1_IP:-192.168.2.31}', f'cat /tmp/wrk_bal_{p}.log'], capture_output=True, text=True)
    qps1, p50_1, p99_1, errs1 = parse_log(res1.stdout)

    res2 = subprocess.run(['ssh', '-o', 'StrictHostKeyChecking=no', 'root@${GEN2_IP:-192.168.2.32}', f'cat /tmp/wrk_bal_{p}.log'], capture_output=True, text=True)
    qps2, p50_2, p99_2, errs2 = parse_log(res2.stdout)

    p_total = qps1 + qps2
    total_qps += p_total

    g1_str = f'{qps1:.1f} ({ip_map[p][0].split(\".\")[-1]})'
    g2_str = f'{qps2:.1f} ({ip_map[p][1].split(\".\")[-1]})'
    print(f'{p:<6} | {g1_str:<20} | {g2_str:<20} | {p_total:<12.2f} | {errs1 + errs2:<8}')

print('=' * 76)
print(f'Cluster Grand Total QPS: {total_qps:.2f}')
print('=' * 76)
"
