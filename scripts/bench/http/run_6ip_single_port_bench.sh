#!/usr/bin/env bash
# multi_ip_wrk_test.sh: 利用 6 个客户端 IP 别名进行多进程并行发压测试

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

SSH_OPTS="-b ${MGMT_IP:-192.168.2.149} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"
SUT_URL="http://${SUT_IP:-192.168.2.148}:8080/"
DURATION="${1:-10s}"
PER_IP_CONNS="${2:-5000}"

echo "=== 启动多 IP 别名压测 ==="
echo "持续时间: $DURATION, 每 IP 并发: $PER_IP_CONNS"

# 6 个源 IP:
# .31 主机: 192.168.2.31, 192.168.2.34, 192.168.2.35
# .32 主机: 192.168.2.32, 192.168.2.36, 192.168.2.37
TOTAL_IPS=6
TOTAL_CONNS=$((PER_IP_CONNS * TOTAL_IPS))
echo "总计划并发连接数: $TOTAL_CONNS"

# 清理历史日志
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "rm -f /tmp/wrk_31.log /tmp/wrk_34.log /tmp/wrk_35.log" &
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "rm -f /tmp/wrk_32.log /tmp/wrk_36.log /tmp/wrk_37.log" &
wait

# 在 .31 上并发启动 3 个 wrk 实例
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "
    ulimit -n 131072 2>/dev/null || true
    BIND_IP=${GEN1_IP:-192.168.2.31} LD_PRELOAD=/tmp/libbind.so wrk -t4 -c${PER_IP_CONNS} -d${DURATION} --timeout 10s --latency $SUT_URL > /tmp/wrk_31.log 2>&1 &
    BIND_IP=${GEN1_IP2:-192.168.2.34} LD_PRELOAD=/tmp/libbind.so wrk -t4 -c${PER_IP_CONNS} -d${DURATION} --timeout 10s --latency $SUT_URL > /tmp/wrk_34.log 2>&1 &
    BIND_IP=${GEN1_IP3:-192.168.2.35} LD_PRELOAD=/tmp/libbind.so wrk -t4 -c${PER_IP_CONNS} -d${DURATION} --timeout 10s --latency $SUT_URL > /tmp/wrk_35.log 2>&1 &
    wait
" &

# 在 .32 上并发启动 3 个 wrk 实例
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "
    ulimit -n 131072 2>/dev/null || true
    BIND_IP=${GEN2_IP:-192.168.2.32} LD_PRELOAD=/tmp/libbind.so wrk -t4 -c${PER_IP_CONNS} -d${DURATION} --timeout 10s --latency $SUT_URL > /tmp/wrk_32.log 2>&1 &
    BIND_IP=${GEN2_IP2:-192.168.2.36} LD_PRELOAD=/tmp/libbind.so wrk -t4 -c${PER_IP_CONNS} -d${DURATION} --timeout 10s --latency $SUT_URL > /tmp/wrk_36.log 2>&1 &
    BIND_IP=${GEN2_IP3:-192.168.2.37} LD_PRELOAD=/tmp/libbind.so wrk -t4 -c${PER_IP_CONNS} -d${DURATION} --timeout 10s --latency $SUT_URL > /tmp/wrk_37.log 2>&1 &
    wait
" &

wait

echo "所有压测实例执行完毕，正在汇总指标..."

echo "=== 压测指标汇总 ==="
for h in ${GEN1_IP:-192.168.2.31} ${GEN2_IP:-192.168.2.32}; do
    echo "--- 主机 $h 结果 ---"
    if [ "$h" = "${GEN1_IP:-192.168.2.31}" ]; then
        logs="/tmp/wrk_31.log /tmp/wrk_34.log /tmp/wrk_35.log"
    else
        logs="/tmp/wrk_32.log /tmp/wrk_36.log /tmp/wrk_37.log"
    fi
    ssh $SSH_OPTS $h "for f in $logs; do echo '>>> '\$f; grep -E 'Requests/sec|Latency|Socket errors' \$f || true; done"
done
