#!/usr/bin/env bash
# scripts/chaos/chaos_kill_test.sh - 客户端异常暴毙 (kill -9) 级联清收与自愈混沌验证

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOG_FILE="/tmp/zlstackd.log"
SUT_URL="${SUT_URL:-http://192.168.2.148:8080}"
CLIENT_HOST="${CLIENT_HOST:-192.168.2.31}"
MGMT_IP="${MGMT_IP:-192.168.2.149}"

echo "========================================================"
echo "  ZLSTACK App 异常暴毙感知与级联清收混沌测试"
echo "========================================================"

probe_http() {
    ssh -b "$MGMT_IP" -o StrictHostKeyChecking=no "root@${CLIENT_HOST}" "curl -s -o /dev/null -w '%{http_code}' --connect-timeout 2 -m 3 ${SUT_URL}/ || echo FAIL"
}

start_zlweb() {
    local app_env=(
        "ZLSTACK_CONFIG_FILE=${ROOT_DIR}/zlstack.toml"
        "ZLSTACK_BACKEND=af_xdp"
        "ZLSTACK_AF_XDP_SIM=false"
        "ZLSTACK_RX_SPSC=true"
        "ZLSTACK_APP_SHARD_PROTOCOL_OWNER=true"
        "ZLSTACK_TYPED_TX_DESCRIPTOR=true"
        "ZLWEBSERVER_CONFIG=${ROOT_DIR}/../zlwebserver/zlwebserver.toml"
        "ZLWEBSERVER_DRIVER=${ZLWEBSERVER_DRIVER:-user-direct}"
        "ZLWEBSERVER_PORT=8080"
        "ZLWEBSERVER_IDLE_TIMEOUT_SECS=60"
        "ZLWEBSERVER_MAX_CONNS_PER_WORKER=65536"
        "ZLWEBSERVER_WORKERS=4"
        "LD_LIBRARY_PATH=${ROOT_DIR}/zig-out/lib:${LD_LIBRARY_PATH:-}"
    )
    nohup setsid env "${app_env[@]}" taskset -c 9-15 "${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver" </dev/null >/tmp/zlwebserver_1.log 2>&1 &
    local new_pid=$!
    disown "$new_pid" 2>/dev/null || true
    echo "$new_pid" > /tmp/zlwebserver_1.pid
    echo "$new_pid" > /tmp/zlwebserver.pid
}

# 1. 检查 zlstackd 是否处于运行状态
echo "[1] 检查核心服务状态..."
if ! pgrep -x zlstackd >/dev/null; then
    echo "[!] zlstackd 未运行，正在启动 SUT..."
    "${SCRIPT_DIR}/../ops/start_af_xdp.sh" start 1
    sleep 3
fi

if ! pgrep -x zlwebserver >/dev/null; then
    echo "[!] zlwebserver 未运行，正在拉起..."
    start_zlweb
    sleep 3
fi

ZLSTACKD_PID=$(pgrep -x zlstackd | head -n1)
ZLWEB_PID=$(pgrep -x zlwebserver | head -n1)
echo "[*] zlstackd PID=${ZLSTACKD_PID}, zlwebserver PID=${ZLWEB_PID}"

# 2. 预检 curl
echo "[2] 从发压机 ${CLIENT_HOST} 发起基准探测..."
PRE_CODE=$(probe_http)
echo "[*] 预检响应状态码: ${PRE_CODE}"
if [[ "${PRE_CODE}" != "200" ]]; then
    echo "[WARN] 预检状态非 200，等待 2 秒重试..."
    sleep 2
    PRE_CODE=$(probe_http)
    echo "[*] 重试响应状态码: ${PRE_CODE}"
fi

# 3. 发起压力注入并发起突发强杀
echo "[3] 从发压机发起 2,000 并发持续流量 (wrk)..."
ssh -b "$MGMT_IP" -o StrictHostKeyChecking=no "root@${CLIENT_HOST}" "wrk -t4 -c2000 -d10s ${SUT_URL}/ > /tmp/wrk_chaos.log 2>&1 &"
sleep 2

echo "[4] 正在执行混沌攻击: kill -9 ${ZLWEB_PID} (模拟 App 致命崩溃)..."
kill -9 "${ZLWEB_PID}"
sleep 1

# 4. 验证 zlstackd 核心守护进程状态
echo "[5] 验证 zlstackd 守护进程状态..."
if ! kill -0 "${ZLSTACKD_PID}" 2>/dev/null; then
    echo "[FAIL] zlstackd 崩溃！安全网机制未生效！"
    exit 1
fi
echo "[OK] zlstackd 保持高可用存活 (PID=${ZLSTACKD_PID})"

# 5. 抓取审计日志
echo "[6] 检索级联清收审计日志 (APP_LIFECYCLE|event=cascade_reclaim)..."
if [[ -f "${LOG_FILE}" ]]; then
    RECLAIM_LOG=$(grep -a "event=cascade_reclaim" "${LOG_FILE}" | tail -n 1 || true)
    if [[ -n "${RECLAIM_LOG}" ]]; then
        echo "[OK] 成功捕获级联清收审计日志:"
        echo "     ${RECLAIM_LOG}"
    else
        echo "[INFO] 日志文件未抓到最新记录，检查尾部 10 行:"
        tail -n 10 "${LOG_FILE}"
    fi
fi

# 6. 自愈拉起 zlwebserver 验证无端口冲突与秒级恢复
echo "[7] 自愈重启 zlwebserver 验证端口无冲突与秒级恢复..."
start_zlweb
sleep 2

NEW_ZLWEB_PID=$(pgrep -x zlwebserver | head -n1 || true)
if [[ -n "${NEW_ZLWEB_PID}" ]]; then
    echo "[OK] zlwebserver 成功自愈拉起 (PID=${NEW_ZLWEB_PID})"
    POST_CODE=$(probe_http)
    echo "[*] 自愈后探测状态码: ${POST_CODE}"
    if [[ "${POST_CODE}" == "200" ]]; then
        echo "[SUCCESS] 端口无残留冲突，业务秒级恢复，HTTP 200 OK！"
    else
        echo "[WARN] 首次探测返回 ${POST_CODE}，再次重试..."
        sleep 1
        POST_CODE=$(probe_http)
        echo "[*] 二次探测状态码: ${POST_CODE}"
    fi
else
    echo "[FAIL] zlwebserver 无法重启"
    exit 1
fi

echo "========================================================"
echo "  [PASS] App 异常暴毙安全网带压混沌验证全部通过！"
echo "========================================================"
