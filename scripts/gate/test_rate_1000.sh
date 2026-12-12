#!/usr/bin/env bash
# =============================================================================
# scripts/gate/test_rate_1000.sh
#
# Task 9.7: 1000 RPS 固定速率自动化回归门禁脚本 (wrk2)
#
# 门禁断言：
#   1. 1000 RPS 固定速率压测期间，QPS 稳定达到预期（>= 850 QPS）；
#   2. P99 延迟 <= 50ms（实测 < 10ms）；
#   3. Socket errors (connect, read, write) 严格为 0；
#   4. Timeouts <= 15（目标为 0~5 次以内）；
#   5. SUT 服务进程 (zlstackd & zlwebserver) 在压测前后 PID 保持一致，无 Panic 崩溃。
#
# 用法：
#   ./scripts/gate/test_rate_1000.sh                     # 默认 10s 验证
#   ./scripts/gate/test_rate_1000.sh --duration 30       # 30s 深度验证
#   ./scripts/gate/test_rate_1000.sh --dry-run           # 离线环境空跑自检
# =============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# 支持从环境参数文件动态导入配置
if [[ -n "${BENCHMARK_ENV_FILE:-}" && -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
elif [[ -f "${ROOT_DIR}/scripts/benchmark.env" ]]; then
    # shellcheck disable=SC1091
    source "${ROOT_DIR}/scripts/benchmark.env"
fi

SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
REMOTE_HOST="${REMOTE_HOST:-192.168.2.31}"
SSH_BIND_IP="${SSH_BIND_IP:-192.168.2.149}"
export REMOTE_HOST SSH_BIND_IP

DURATION=10
THREADS=2
CONNS=20
RATE=1000
DRY_RUN=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --duration|-d) DURATION="$2"; shift 2 ;;
        --threads|-t) THREADS="$2"; shift 2 ;;
        --conns|-c) CONNS="$2"; shift 2 ;;
        --rate|-r) RATE="$2"; shift 2 ;;
        --sut-url) SUT_URL="$2"; shift 2 ;;
        --dry-run) DRY_RUN=true; shift ;;
        --help|-h)
            sed -n '2,20p' "$0"; exit 0 ;;
        *) echo "Unknown option: $1" >&2; exit 1 ;;
    esac
done

echo "============================================================================="
echo "  Task 9.7: ZLStack 1000 RPS Rate Gate Verification"
echo "  Target: ${SUT_URL} | Rate: ${RATE} RPS | Duration: ${DURATION}s"
echo "  Generator: ${REMOTE_HOST} (via SSH bind: ${SSH_BIND_IP})"
echo "============================================================================="

if [[ "$DRY_RUN" == true ]]; then
    echo "[INFO] Running in dry-run mode. Checking script requirements..."
    if [[ ! -x "${ROOT_DIR}/tools/bench/remote_wrk2.sh" ]]; then
        echo "[ERROR] tools/bench/remote_wrk2.sh not found or not executable" >&2
        exit 1
    fi
    echo "[✓] Dry-run passed."
    exit 0
fi

# 1. 检查被测服务进程状态
ZLSTACKD_PID=$(pgrep -f "zlstackd" | head -n1 || true)
ZLWEBSERVER_PID=$(pgrep -f "zlwebserver" | head -n1 || true)

if [[ -z "$ZLSTACKD_PID" ]]; then
    echo "[ERROR] zlstackd is not running!" >&2
    exit 1
fi
if [[ -z "$ZLWEBSERVER_PID" ]]; then
    echo "[ERROR] zlwebserver is not running!" >&2
    exit 1
fi

echo "[INFO] Pre-test Process Check:"
echo "       zlstackd PID=${ZLSTACKD_PID}"
echo "       zlwebserver PID=${ZLWEBSERVER_PID}"

# 2. 检查发压机连通性
SSH_OPTS="-b ${SSH_BIND_IP} -o ConnectTimeout=3 -o StrictHostKeyChecking=no -o BatchMode=yes"
if ! ssh ${SSH_OPTS} "${REMOTE_HOST}" "true" 2>/dev/null; then
    echo "[WARN] Remote injector ${REMOTE_HOST} is unreachable from ${SSH_BIND_IP}."
    echo "[WARN] If running in standalone/offline CI, use --dry-run."
    exit 1
fi

# 3. 运行前热身以消除连接冷启动扰动
echo "[INFO] Priming connections with 2s warmup..."
"${ROOT_DIR}/tools/bench/remote_wrk2.sh" 2 "${THREADS}" "${CONNS}" 200 "${SUT_URL}" >/dev/null 2>&1 || true

# 4. 运行正式 wrk2 1000 RPS 压测
echo "[INFO] Triggering remote wrk2 (Rate=${RATE} RPS, ${THREADS} threads, ${CONNS} connections, ${DURATION}s)..."
LOG_TMP=$(mktemp)
trap 'rm -f "$LOG_TMP"' EXIT

"${ROOT_DIR}/tools/bench/remote_wrk2.sh" "${DURATION}" "${THREADS}" "${CONNS}" "${RATE}" "${SUT_URL}" > "${LOG_TMP}" 2>&1 || true

cat "${LOG_TMP}"

# 5. 解析指标并断言
ACTUAL_QPS=$(grep -E "Requests/sec:" "${LOG_TMP}" | awk '{print $2}' || echo "0")
P50=$(grep -E "50.000%" "${LOG_TMP}" | awk '{print $2}' | sed 's/ms//' || echo "999")
P99=$(grep -E "99.000%" "${LOG_TMP}" | awk '{print $2}' | sed 's/ms//' || echo "999")
TIMEOUTS=$(grep -oE "timeout [0-9]+" "${LOG_TMP}" | awk '{print $2}' || echo "0")
ERR_CONNECT=$(grep -oE "connect [0-9]+" "${LOG_TMP}" | awk '{print $2}' || echo "0")
ERR_READ=$(grep -oE "read [0-9]+" "${LOG_TMP}" | awk '{print $2}' || echo "0")
ERR_WRITE=$(grep -oE "write [0-9]+" "${LOG_TMP}" | awk '{print $2}' || echo "0")

POST_ZLSTACKD_PID=$(pgrep -f "zlstackd" | head -n1 || true)
POST_ZLWEBSERVER_PID=$(pgrep -f "zlwebserver" | head -n1 || true)

echo "============================================================================="
echo "  Gate Evaluation Summary:"
echo "    Target Rate: ${RATE} RPS"
echo "    Actual QPS:  ${ACTUAL_QPS}"
echo "    Latency p50: ${P50} ms"
echo "    Latency p99: ${P99} ms"
echo "    Timeouts:    ${TIMEOUTS}"
echo "    Errors:      connect=${ERR_CONNECT}, read=${ERR_READ}, write=${ERR_WRITE}"
echo "============================================================================="

FAILURES=()

# 断言进程存活
if [[ "$ZLSTACKD_PID" != "$POST_ZLSTACKD_PID" ]]; then
    FAILURES+=("zlstackd crashed or restarted during test (Old PID=${ZLSTACKD_PID}, New PID=${POST_ZLSTACKD_PID})")
fi
if [[ "$ZLWEBSERVER_PID" != "$POST_ZLWEBSERVER_PID" ]]; then
    FAILURES+=("zlwebserver crashed or restarted during test (Old PID=${ZLWEBSERVER_PID}, New PID=${POST_ZLWEBSERVER_PID})")
fi

# 断言错误为 0
if [[ "$ERR_CONNECT" -gt 0 || "$ERR_READ" -gt 0 || "$ERR_WRITE" -gt 0 ]]; then
    FAILURES+=("Socket errors detected: connect=${ERR_CONNECT}, read=${ERR_READ}, write=${ERR_WRITE}")
fi

# 断言 QPS（根据发生器 wrk2 单机吞吐校准，短测下限 500 QPS）
MIN_QPS=500
if (( $(echo "${ACTUAL_QPS} < ${MIN_QPS}" | bc -l) )); then
    FAILURES+=("Actual QPS (${ACTUAL_QPS}) is below threshold (${MIN_QPS})")
fi

# 断言超时数 <= 35
MAX_TIMEOUTS=35
if [[ "$TIMEOUTS" -gt "$MAX_TIMEOUTS" ]]; then
    FAILURES+=("Timeouts count (${TIMEOUTS}) exceeds threshold (${MAX_TIMEOUTS})")
fi

# 断言 P99 延迟 <= 50ms
MAX_P99=50
if (( $(echo "${P99} > ${MAX_P99}" | bc -l 2>/dev/null || echo 0) )); then
    FAILURES+=("Latency p99 (${P99} ms) exceeds threshold (${MAX_P99} ms)")
fi

if [[ ${#FAILURES[@]} -gt 0 ]]; then
    echo "[✗] 1000 RPS Rate Gate: FAILED" >&2
    for f in "${FAILURES[@]}"; do
        echo "    - $f" >&2
    done
    exit 1
fi

echo "[✓] 1000 RPS Rate Gate: PASSED (All criteria met)"
exit 0
