#!/usr/bin/env bash
# run_6ip_udp_bench.sh: 利用 6 个客户端 IP 别名进行多进程并行 UDP 极限发压测试

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

SSH_OPTS="-b ${MGMT_IP:-192.168.2.149} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"
SCP_OPTS="-o BindAddress=${MGMT_IP:-192.168.2.149} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"
TARGET_IP="${SUT_IP:-192.168.2.148}"
TARGET_PORT="8080"
DURATION="${1:-10}"
THREADS_PER_IP="${2:-4}"
PKT_SIZE="${3:-1200}"

echo "=== 启动多 IP 别名 UDP 极限压测 ==="
echo "目标: ${TARGET_IP}:${TARGET_PORT}, 持续时间: ${DURATION}s, 每 IP 线程数: ${THREADS_PER_IP}, 单包大小: ${PKT_SIZE}B"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# 同步测试脚本到两台远程发机
scp $SCP_OPTS "${SCRIPT_DIR}/multi_ip_udp_bench.py" root@${GEN1_IP:-192.168.2.31}:/tmp/multi_ip_udp_bench.py
scp $SCP_OPTS "${SCRIPT_DIR}/multi_ip_udp_bench.py" root@${GEN2_IP:-192.168.2.32}:/tmp/multi_ip_udp_bench.py

# 清理历史日志
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "rm -f /tmp/udp_31.log /tmp/udp_34.log /tmp/udp_35.log" &
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "rm -f /tmp/udp_32.log /tmp/udp_36.log /tmp/udp_37.log" &
wait

# 在 .31 上并发启动 3 个源 IP 压测
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "
    python3 /tmp/multi_ip_udp_bench.py --bind ${GEN1_IP:-192.168.2.31} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE > /tmp/udp_31.log 2>&1 &
    python3 /tmp/multi_ip_udp_bench.py --bind ${GEN1_IP2:-192.168.2.34} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE > /tmp/udp_34.log 2>&1 &
    python3 /tmp/multi_ip_udp_bench.py --bind ${GEN1_IP3:-192.168.2.35} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE > /tmp/udp_35.log 2>&1 &
    wait
" &

# 在 .32 上并发启动 3 个源 IP 压测
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "
    python3 /tmp/multi_ip_udp_bench.py --bind ${GEN2_IP:-192.168.2.32} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE > /tmp/udp_32.log 2>&1 &
    python3 /tmp/multi_ip_udp_bench.py --bind ${GEN2_IP2:-192.168.2.36} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE > /tmp/udp_36.log 2>&1 &
    python3 /tmp/multi_ip_udp_bench.py --bind ${GEN2_IP3:-192.168.2.37} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE > /tmp/udp_37.log 2>&1 &
    wait
" &

wait

echo "所有 UDP 压测发机实例执行完毕，正在汇总指标..."
echo "=== UDP 压测指标汇总 ==="
for h in ${GEN1_IP:-192.168.2.31} ${GEN2_IP:-192.168.2.32}; do
    echo "--- 主机 $h 结果 ---"
    if [ "$h" = "${GEN1_IP:-192.168.2.31}" ]; then
        logs="/tmp/udp_31.log /tmp/udp_34.log /tmp/udp_35.log"
    else
        logs="/tmp/udp_32.log /tmp/udp_36.log /tmp/udp_37.log"
    fi
    ssh $SSH_OPTS $h "for f in $logs; do cat \$f || true; done"
done
