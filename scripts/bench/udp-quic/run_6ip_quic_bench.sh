#!/usr/bin/env bash
# run_6ip_quic_bench.sh: 6 IP 并发 QUIC 协议数据报极限压测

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
TARGET_PORT="${TARGET_PORT:-8443}"
DURATION="${1:-10}"
THREADS_PER_IP="${2:-4}"
PKT_SIZE="${3:-1200}"
CONNS_PER_THREAD="${4:-500}"

echo "=================================================="
echo "      启动 6-IP 并发 QUIC 协议极限压测"
echo "=================================================="
echo "目标: ${TARGET_IP}:${TARGET_PORT}"
echo "持续时间: ${DURATION}s, 每 IP 线程数: ${THREADS_PER_IP} (总并发线程: $((THREADS_PER_IP * 6)))"
echo "单包大小: ${PKT_SIZE} 字节 (标准 QUIC 载荷)"
echo "每线程模拟连接数: ${CONNS_PER_THREAD} (总并发模拟 QUIC 连接: $((CONNS_PER_THREAD * THREADS_PER_IP * 6)))"
echo "--------------------------------------------------"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# 同步测试脚本到两台远程发机
scp $SCP_OPTS "${SCRIPT_DIR}/multi_ip_quic_bench.py" root@${GEN1_IP:-192.168.2.31}:/tmp/multi_ip_quic_bench.py
scp $SCP_OPTS "${SCRIPT_DIR}/multi_ip_quic_bench.py" root@${GEN2_IP:-192.168.2.32}:/tmp/multi_ip_quic_bench.py

# 清理历史日志
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "rm -f /tmp/quic_31.log /tmp/quic_34.log /tmp/quic_35.log" &
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "rm -f /tmp/quic_32.log /tmp/quic_36.log /tmp/quic_37.log" &
wait

# 在 .31 上并发启动 3 个源 IP 压测
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "
    python3 /tmp/multi_ip_quic_bench.py --bind ${GEN1_IP:-192.168.2.31} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE --conns $CONNS_PER_THREAD > /tmp/quic_31.log 2>&1 &
    python3 /tmp/multi_ip_quic_bench.py --bind ${GEN1_IP2:-192.168.2.34} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE --conns $CONNS_PER_THREAD > /tmp/quic_34.log 2>&1 &
    python3 /tmp/multi_ip_quic_bench.py --bind ${GEN1_IP3:-192.168.2.35} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE --conns $CONNS_PER_THREAD > /tmp/quic_35.log 2>&1 &
    wait
" &

# 在 .32 上并发启动 3 个源 IP 压测
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "
    python3 /tmp/multi_ip_quic_bench.py --bind ${GEN2_IP:-192.168.2.32} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE --conns $CONNS_PER_THREAD > /tmp/quic_32.log 2>&1 &
    python3 /tmp/multi_ip_quic_bench.py --bind ${GEN2_IP2:-192.168.2.36} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE --conns $CONNS_PER_THREAD > /tmp/quic_36.log 2>&1 &
    python3 /tmp/multi_ip_quic_bench.py --bind ${GEN2_IP3:-192.168.2.37} --target $TARGET_IP --port $TARGET_PORT --threads $THREADS_PER_IP --duration $DURATION --size $PKT_SIZE --conns $CONNS_PER_THREAD > /tmp/quic_37.log 2>&1 &
    wait
" &

wait

echo "--------------------------------------------------"
echo "所有发机执行完毕，汇总 QUIC 压测指标:"
echo "--------------------------------------------------"
for h in ${GEN1_IP:-192.168.2.31} ${GEN2_IP:-192.168.2.32}; do
    echo "--- 主机 $h 结果 ---"
    if [ "$h" = "${GEN1_IP:-192.168.2.31}" ]; then
        logs="/tmp/quic_31.log /tmp/quic_34.log /tmp/quic_35.log"
    else
        logs="/tmp/quic_32.log /tmp/quic_36.log /tmp/quic_37.log"
    fi
    ssh $SSH_OPTS $h "for f in $logs; do cat \$f || true; done"
done
echo "=================================================="
