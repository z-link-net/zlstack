#!/usr/bin/env bash
# run_6ip_multi_9600.sh
# 6 IP 映射 4 端口，单机每端口 1200 并发 (总并发 9600)，线程 4
# 还原原始 run_multi_bench.sh 的全部高并发压测压力，并加入多 IP 消除 Toeplitz 偏斜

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
PORTS=(8080 8081 8082 8083)

DURATION="${1:-30}"
CONNS_PER_PORT="${2:-1200}"  # 单机每端口 1200 并发，单端口两机共 2400 并发，总计 9600 并发
THREADS="${3:-4}"

echo "=========================================================="
echo "6-IP Multi-Port Benchmark (9,600 Conns Full Pressure)"
echo "Target SUT:      ${SUT_IP}:${PORTS[*]}"
echo "Duration:        ${DURATION}s"
echo "Concurrency:     ${CONNS_PER_PORT} conns/port/host (Total 2,400 conns/port)"
echo "Grand Total:     $((CONNS_PER_PORT * 8)) conns across 8 wrk instances"
echo "IP Mapping:"
echo "  8080 -> GEN1 (.31) + GEN2 (.32)"
echo "  8081 -> GEN1 (.34 VIP) + GEN2 (.36 VIP)"
echo "  8082 -> GEN1 (.35 VIP) + GEN2 (.37 VIP)"
echo "  8083 -> GEN1 (.34 VIP) + GEN2 (.36 VIP)"
echo "=========================================================="

SSH_CMD="ssh -b ${MGMT_IP:-192.168.2.149} -o StrictHostKeyChecking=no"

# 清理历史日志
for p in "${PORTS[@]}"; do
    ${SSH_CMD} root@${GEN1} "rm -f /tmp/wrk_96k_gen1_${p}.log" &
    ${SSH_CMD} root@${GEN2} "rm -f /tmp/wrk_96k_gen2_${p}.log" &
done
wait

# GEN1 启动 4 个 wrk 实例
echo "[*] Launching 4 wrk instances on GEN1..."
${SSH_CMD} root@${GEN1} "
    ulimit -n 1048576 2>/dev/null || true
    BIND_IP=${GEN1_IP2:-192.168.2.34} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8080/ > /tmp/wrk_96k_gen1_8080.log 2>&1 &
    BIND_IP=${GEN1_IP3:-192.168.2.35} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8081/ > /tmp/wrk_96k_gen1_8081.log 2>&1 &
    BIND_IP=${GEN1_IP:-192.168.2.31} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8082/ > /tmp/wrk_96k_gen1_8082.log 2>&1 &
    BIND_IP=${GEN1_IP3:-192.168.2.35} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8083/ > /tmp/wrk_96k_gen1_8083.log 2>&1 &
    wait
" &
PID_GEN1=$!

# GEN2 启动 4 个 wrk 实例
echo "[*] Launching 4 wrk instances on GEN2..."
${SSH_CMD} root@${GEN2} "
    ulimit -n 1048576 2>/dev/null || true
    BIND_IP=${GEN2_IP2:-192.168.2.36} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8080/ > /tmp/wrk_96k_gen2_8080.log 2>&1 &
    BIND_IP=${GEN2_IP3:-192.168.2.37} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8081/ > /tmp/wrk_96k_gen2_8081.log 2>&1 &
    BIND_IP=${GEN2_IP:-192.168.2.32} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8082/ > /tmp/wrk_96k_gen2_8082.log 2>&1 &
    BIND_IP=${GEN2_IP3:-192.168.2.37} LD_PRELOAD=/tmp/libbind.so wrk -t${THREADS} -c${CONNS_PER_PORT} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:8083/ > /tmp/wrk_96k_gen2_8083.log 2>&1 &
    wait
" &
PID_GEN2=$!

echo "[*] All 8 instances launched. Waiting for benchmark to complete (${DURATION}s)..."
wait $PID_GEN1 $PID_GEN2

echo "=========================================================="
echo "Benchmark Finished. Parsing Results..."
echo "=========================================================="

python3 -c "
import subprocess, re

ports = [8080, 8081, 8082, 8083]
ip_map = {
    8080: ('.34 VIP', '.36 VIP'),
    8081: ('.35 VIP', '.37 VIP'),
    8082: ('.31', '.32'),
    8083: ('.35 VIP', '.37 VIP')
}

total_gen1 = 0.0
total_gen2 = 0.0
total_all = 0.0

def parse_log(content):
    qps = 0.0
    errs = 0
    m_qps = re.search(r'Requests/sec:\s+([\d\.]+)', content)
    if m_qps:
        qps = float(m_qps.group(1))
    m_err = re.search(r'Socket errors:.*?connect\s+(\d+).*?read\s+(\d+).*?write\s+(\d+).*?timeout\s+(\d+)', content)
    if m_err:
        errs = sum(int(x) for x in m_err.groups())
    return qps, errs

print(f'{\"端口 (Port)\":<10}\t{\"GEN1 RPS (1200 conn)\":<22}\t{\"GEN2 RPS (1200 conn)\":<22}\t{\"端口总吞吐 (Total RPS)\":<22}\t{\"Errors\"}')
print('-' * 95)

for p in ports:
    res1 = subprocess.run(['ssh', '-b', '${MGMT_IP:-192.168.2.149}', '-o', 'StrictHostKeyChecking=no', 'root@${GEN1_IP:-192.168.2.31}', f'cat /tmp/wrk_96k_gen1_{p}.log'], capture_output=True, text=True)
    qps1, errs1 = parse_log(res1.stdout)

    res2 = subprocess.run(['ssh', '-b', '${MGMT_IP:-192.168.2.149}', '-o', 'StrictHostKeyChecking=no', 'root@${GEN2_IP:-192.168.2.32}', f'cat /tmp/wrk_96k_gen2_{p}.log'], capture_output=True, text=True)
    qps2, errs2 = parse_log(res2.stdout)

    p_total = qps1 + qps2
    total_gen1 += qps1
    total_gen2 += qps2
    total_all += p_total

    g1_str = f'{qps1:10.2f} ({ip_map[p][0]})'
    g2_str = f'{qps2:10.2f} ({ip_map[p][1]})'
    print(f'{p:<10}\t{g1_str:<22}\t{g2_str:<22}\t{p_total:10.2f}\t\t{errs1 + errs2}')

print('=' * 95)
print(f'{\"合计\":<10}\t{total_gen1:10.2f}\t\t{total_gen2:10.2f}\t\t{total_all:10.2f}')
print('=' * 95)
"
