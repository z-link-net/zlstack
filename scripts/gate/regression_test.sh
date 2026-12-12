#!/usr/bin/env bash
# =============================================================================
# ZLStack 回归测试脚本（含极限压测）
#
# 用途：每次代码修改后，自动执行 构建 → 重启 → 远程连通性验证 全流程
#       支持极限压测模式，对 AF_XDP 网络栈进行高强度负载验证
#
# 用法：
#   ./scripts/gate/regression_test.sh                        # 完整流程（build + restart + test）
#   ./scripts/gate/regression_test.sh --no-build             # 跳过构建，仅重启+测试
#   ./scripts/gate/regression_test.sh --test-only            # 仅测试连通性（不重启）
#   ./scripts/gate/regression_test.sh --stress               # 启用极限压测（默认 extreme 级别）
#   ./scripts/gate/regression_test.sh --stress --stress-level insane   # 地狱级压测
#   ./scripts/gate/regression_test.sh --stress --stress-duration 120   # 自定义压测时长(秒)
#   ./scripts/gate/regression_test.sh --stress --stress-concurrency 2000  # 自定义并发数
#   ./scripts/gate/regression_test.sh --stress --stress-tool ab        # 指定压测工具
#   ./scripts/gate/regression_test.sh --stress --no-monitor            # 禁用实时监控
#   ./scripts/gate/regression_test.sh --qps-regression                 # 严格验证 10k+ QPS（构建模式由 ZLSTACK_OPTIMIZE 控制）
#   ./scripts/gate/regression_test.sh --qps-regression --qps-rate 500  # 覆盖每台发生器速率
#
# 退出码：
#   0 = 全部通过
#   1 = 构建失败
#   2 = 启动失败
#   3 = 连通性测试失败
#   4 = 压测未达标（错误率超标 / QPS 过低 / 延迟过高）
#   5 = 环境配置缺失（无 benchmark.env 且未显式指定 SUT_IP/REMOTE_HOSTS_STR）
# =============================================================================
set -euo pipefail

# ---------- 配置区 ----------
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# 环境变量动态解耦（优先加载外部指定或默认 benchmark.env 文件）
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"
ZLWEB_DIR="${ROOT_DIR}/../zlwebserver"
START_SCRIPT="${ROOT_DIR}/scripts/ops/start_af_xdp.sh"

# SUT (System Under Test) 信息
# 在回落默认值之前记录调用方/环境文件是否显式给出了目标地址。
SUT_IP_EXPLICIT="${SUT_IP:+1}"
SUT_IP="${SUT_IP:-192.168.2.148}"
# 以下默认值只适用于实验室网络（192.168.2.0/24 + ens16f0）。未提供
# benchmark.env 且未显式指定目标地址时 fail-closed，避免在陌生环境
# 静默把流量/重启操作打到别人的机器上。
if [[ ! -f "${BENCHMARK_ENV_FILE}" && -z "${SUT_IP_EXPLICIT:-}" && -z "${REMOTE_HOSTS_STR:-}" && "${ZLSTACK_ALLOW_EXPERIMENTAL_DEFAULTS:-0}" != "1" ]]; then
    cat >&2 <<'EOF'
ERROR: 未找到 scripts/benchmark.env，且未显式设置 SUT_IP / REMOTE_HOSTS_STR。
       默认值（${SUT_IP:-192.168.2.148} / .31 / .32 / ens16f0）仅适用于实验室网络。
修复方式：
  cp scripts/benchmark.env.example scripts/benchmark.env 并编辑
  或：SUT_IP=<被测IP> REMOTE_HOSTS_STR="<压机1> <压机2>" ./scripts/gate/regression_test.sh
  确需实验默认值：ZLSTACK_ALLOW_EXPERIMENTAL_DEFAULTS=1 ./scripts/gate/regression_test.sh
EOF
    exit 5
fi
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
SUT_IFACE="${IFACE:-${SUT_IFACE:-ens16f1}}"
AF_XDP_DIAG_PATH="${AF_XDP_DIAG_PATH:-/tmp/zlstack.diag}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"

# 远程测试主机列表（免密 SSH）
if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${LOADGEN1_IP:-192.168.2.31}" "${LOADGEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi
if [[ ${#REMOTE_HOSTS[@]} -eq 0 ]]; then
    echo "REMOTE_HOSTS_STR must contain at least one host" >&2
    exit 1
fi

# SSH 选项（源 IP 参数化解耦）
SSH_BIND_IP="${SSH_BIND_IP:-192.168.2.149}"
SSH_OPTS="-b ${SSH_BIND_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"

# AF_XDP data-plane readiness may lag behind process and UDS socket creation
# while XSK registration, App attachment, and neighbor state settle.
CONNECTIVITY_READY_TIMEOUT=60
CONNECTIVITY_RETRY_INTERVAL=2
CONNECTIVITY_REQUIRED_SUCCESSES=2
CONNECTIVITY_REQUEST_TIMEOUT=5

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
MAGENTA='\033[0;35m'
BOLD='\033[1m'
NC='\033[0m' # No Color

# ---------- 压测级别配置 ----------
# 格式: "并发数:持续时间:超时秒:总请求数(0=无限):描述"
declare -A STRESS_LEVELS
STRESS_LEVELS=(
    ["light"]="50:10:5:0:轻量压测"
    ["normal"]="200:30:10:0:标准压测"
    ["extreme"]="1000:60:15:0:极限压测"
    ["insane"]="5000:120:30:0:地狱压测"
)

# 压测通过标准
STRESS_MAX_ERROR_RATE=1.0       # 最大错误率 (%)
STRESS_MIN_QPS=100              # 最小 QPS（低于此值判定失败）
STRESS_MAX_P99_MS="${STRESS_MAX_P99_MS:-1000}"       # P99 延迟上限 (ms)

# ---------- 10k QPS 回归门禁 ----------
# 两台发生器以固定速率发压；先用连接数阶梯探测瓶颈上限，再做最终确认样本。
QPS_RATE_PER_HOST=5500
QPS_MIN_PER_HOST=5000
QPS_THREADS=8
QPS_CONNECTIONS=2500
QPS_MIN_CONNECTIONS_PER_HOST=2500
QPS_DURATION=30
QPS_SAMPLES=3
QPS_MIN_MEDIAN=10000
QPS_MAX_ERROR_RATE=1.0
QPS_MAX_P99_MS=500
QPS_PROBE_DURATION=15
QPS_PROBE_CONNECTIONS=(8 16 32 64 128 256 512 768 1024 2500)
QPS_PROBE_RATE_PER_CONN=50
QPS_PROBE_MIN_RATE=250
QPS_PROBE_MAX_ERROR_RATE=5.0
QPS_PROBE_MAX_P99_MS=2000
QPS_WRK_RUNNER="${ROOT_DIR}/tools/bench/remote_wrk.sh"
QPS_REMOTE_WRK="${QPS_REMOTE_WRK:-wrk}"
# Do not force a slow ReleaseFast packaging step for every diagnostic run.
# The caller can select Debug (default) or another Zig optimization mode.
BUILD_OPTIMIZE_MODE="${ZLSTACK_OPTIMIZE:-Debug}"
RUN_STARTED_AT=$(date +%s)
ARTIFACT_ROOT="${ARTIFACT_ROOT:-/tmp/zlstack-gates}"
QPS_MIN_STEADY_SAMPLES="${QPS_MIN_STEADY_SAMPLES:-3}"
QPS_QUIESCENCE_TIMEOUT="${QPS_QUIESCENCE_TIMEOUT:-120}"

# ---------- 参数解析 ----------
DO_BUILD=true
DO_RESTART=true
DO_TEST=true
DO_STRESS=false
STRESS_LEVEL="extreme"
STRESS_DURATION=""     # 空则使用级别默认值
STRESS_CONCURRENCY=""  # 空则使用级别默认值
STRESS_TOOL=""         # 空则自动检测
STRESS_NO_MONITOR=false
DO_QPS_REGRESSION=false
QPS_RATE_OVERRIDE=""
DO_IDLE_RECONNECT=false
IDLE_RECONNECT_SECONDS=360

while [[ $# -gt 0 ]]; do
    case "$1" in
        --no-build)  DO_BUILD=false; shift ;;
        --test-only) DO_BUILD=false; DO_RESTART=false; shift ;;
        --stress)    DO_STRESS=true; shift ;;
        --stress-level)
            shift
            STRESS_LEVEL="${1:-}"
            if [[ -z "${STRESS_LEVELS[$STRESS_LEVEL]:-}" ]]; then
                echo "Unknown stress level: ${STRESS_LEVEL:-<empty>}"
                echo "Available: light, normal, extreme, insane"
                exit 1
            fi
            shift
            ;;
        --stress-duration)
            shift
            [[ $# -gt 0 ]] || { echo "--stress-duration requires a value" >&2; exit 1; }
            STRESS_DURATION="$1"
            shift
            ;;
        --stress-concurrency)
            shift
            [[ $# -gt 0 ]] || { echo "--stress-concurrency requires a value" >&2; exit 1; }
            STRESS_CONCURRENCY="$1"
            shift
            ;;
        --stress-tool)
            shift
            [[ $# -gt 0 ]] || { echo "--stress-tool requires a value" >&2; exit 1; }
            STRESS_TOOL="$1"
            [[ "$STRESS_TOOL" =~ ^(wrk|wrk2|wrk_rate|ab|curl)$ ]] || { echo "unsupported stress tool: $STRESS_TOOL" >&2; exit 1; }
            shift
            ;;
        --no-monitor)
            STRESS_NO_MONITOR=true
            shift
            ;;
        --qps-regression)
            DO_QPS_REGRESSION=true
            shift
            ;;
        --idle-reconnect)
            DO_IDLE_RECONNECT=true
            shift
            ;;
        --idle-reconnect-seconds)
            shift
            IDLE_RECONNECT_SECONDS="${1:-}"
            [[ "$IDLE_RECONNECT_SECONDS" =~ ^[1-9][0-9]*$ ]] || { echo "--idle-reconnect-seconds requires a positive integer" >&2; exit 1; }
            shift
            ;;
        --qps-rate)
            shift
            QPS_RATE_OVERRIDE="${1:-}"
            [[ "$QPS_RATE_OVERRIDE" =~ ^[1-9][0-9]*$ ]] || { echo "--qps-rate requires a positive integer"; exit 1; }
            shift
            ;;
        --help|-h)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "  基础选项:"
            echo "    (default)              build → restart → test"
            echo "    --no-build             skip build, restart → test"
            echo "    --test-only            only run connectivity tests"
            echo ""
            echo "  极限压测选项:"
            echo "    --stress               enable stress testing"
            echo "    --stress-level <lvl>   light|normal|extreme|insane (default: extreme)"
            echo "    --stress-duration <s>  override duration in seconds"
            echo "    --stress-concurrency <n>  override concurrency"
            echo "    --stress-tool <tool>   wrk|ab|curl (default: auto-detect)"
            echo "    --no-monitor           disable real-time SUT monitoring"
            echo "    --qps-regression       strict two-host 10k+ QPS gate (build: ${BUILD_OPTIMIZE_MODE})"
            echo "    --qps-rate <rps>       override per-generator QPS rate for diagnosis"
            echo "    --idle-reconnect       idle N s then reconnect must succeed (Task1 regression gate)"
            echo "    --idle-reconnect-seconds <s>  idle duration for --idle-reconnect (default: ${IDLE_RECONNECT_SECONDS}s)"
            echo ""
            echo "  退出码:"
            echo "    0=pass  1=build_fail  2=start_fail  3=conn_fail  4=stress_fail"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

if [[ -n "$STRESS_DURATION" && ! "$STRESS_DURATION" =~ ^[1-9][0-9]*$ ]]; then
    echo "--stress-duration must be a positive integer" >&2
    exit 1
fi
if [[ -n "$STRESS_CONCURRENCY" && ! "$STRESS_CONCURRENCY" =~ ^[1-9][0-9]*$ ]]; then
    echo "--stress-concurrency must be a positive integer" >&2
    exit 1
fi

if [[ "$DO_QPS_REGRESSION" == true ]]; then
    # The QPS path is the acceptance gate; its SLOs are immutable. Use a
    # separate diagnostic script for exploratory rate/concurrency overrides.
    QPS_RATE_PER_HOST=5500
    QPS_MIN_PER_HOST=5000
    QPS_CONNECTIONS=2500
    QPS_MIN_CONNECTIONS_PER_HOST=2500
    QPS_MIN_MEDIAN=10000
    QPS_MAX_ERROR_RATE=1.0
    QPS_MAX_P99_MS=500
    QPS_RATE_OVERRIDE=""
fi

log_info()  { echo -e "${GREEN}[✓]${NC} $*"; }
log_warn()  { echo -e "${YELLOW}[!]${NC} $*"; }
log_error() { echo -e "${RED}[✗]${NC} $*"; }
log_step()  { echo -e "${BLUE}=== $* ===${NC}"; }
log_stress(){ echo -e "${MAGENTA}[⚡]${NC} $*"; }
log_mon()   { echo -e "${CYAN}[📊]${NC} $*"; }

# 检查 SSH 免密连通性
check_ssh() {
    local host="$1"
    ssh $SSH_OPTS "$host" 'echo ok' &>/dev/null
}

# 单次远程 HTTP 探测。调用方负责重试和连续成功判定。
probe_host_once() {
    local host="$1"
    timeout 15 ssh $SSH_OPTS "$host" \
        "if command -v curl >/dev/null 2>&1; then \
             curl -sS -o /dev/null -w '%{http_code}' -H 'Connection: close' --connect-timeout ${CONNECTIVITY_REQUEST_TIMEOUT} --max-time ${CONNECTIVITY_REQUEST_TIMEOUT} http://${SUT_IP}:${SUT_PORT}/; \
         elif command -v wget >/dev/null 2>&1; then \
             wget -q --spider -T ${CONNECTIVITY_REQUEST_TIMEOUT} http://${SUT_IP}:${SUT_PORT}/ && echo 200 || echo WGET_FAIL; \
         else \
             echo NO_HTTP_CLIENT; \
         fi" 2>&1 || true
}

# 单主机连通性测试。要求连续成功，以排除 AF_XDP 冷启动、ARP 和
# 应用注册期间的瞬态可达状态。
test_host() {
    local host="$1"
    local attempts="${2:-1}"
    local required_successes="${3:-1}"
    local result consecutive=0 attempt

    for ((attempt = 1; attempt <= attempts; attempt += 1)); do
        result="$(probe_host_once "$host")"
        if [[ "$result" == "200" ]]; then
            consecutive=$((consecutive + 1))
            if (( consecutive >= required_successes )); then
                log_info "  ${host} → HTTP 200 (${consecutive}/${required_successes} consecutive)"
                return 0
            fi
        else
            consecutive=0
            [[ "$attempt" -eq "$attempts" ]] || log_warn "  ${host} → HTTP ${result:-FAIL}; retrying"
        fi
        if (( attempt < attempts )); then
            sleep "$CONNECTIVITY_RETRY_INTERVAL"
        fi
    done

    log_error "  ${host} → HTTP ${result:-FAIL} after ${attempts} attempts"
    return 1
}

# 等待服务就绪（AF_XDP 绕过内核协议栈，本机 curl 不可用，改用进程+socket 检测）
wait_for_service() {
    local max_wait=30
    local waited=0
    while [[ $waited -lt $max_wait ]]; do
        # 检查 zlstackd UDS socket 和 zlwebserver 进程
        if [[ -S /var/run/zlstack.sock ]] && \
           [[ -S /var/run/zlstack-mgmt.sock ]] && \
           (pid_matches_binary /tmp/zlwebserver.pid "$ZLWEB_DIR/zig-out/bin/zlwebserver" || pid_matches_binary /tmp/zlwebserver_1.pid "$ZLWEB_DIR/zig-out/bin/zlwebserver") && \
           pid_matches_binary /tmp/zlstackd.pid "$ROOT_DIR/zig-out/bin/zlstackd"; then
            # 额外等待 2 秒让 zlwebserver 完成内部初始化
            sleep 2
            return 0
        fi
        sleep 1
        waited=$((waited + 1))
    done
    return 1
}

pid_matches_binary() {
    local pid_file="$1" binary="$2" pid exe
    [[ -r "$pid_file" ]] || return 1
    read -r pid < "$pid_file"
    [[ "$pid" =~ ^[0-9]+$ && -r "/proc/$pid/exe" ]] || return 1
    exe=$(readlink -f "/proc/$pid/exe") || return 1
    [[ "$exe" == "$(readlink -f "$binary")" ]]
}

# Validate the actual remote-to-AF_XDP HTTP data path after the local UDS and
# process checks pass. A process-ready server is not necessarily data-ready.
wait_for_remote_connectivity() {
    local attempts=$((CONNECTIVITY_READY_TIMEOUT / CONNECTIVITY_RETRY_INTERVAL))
    local all_ok=true
    local host

    for host in "${REMOTE_HOSTS[@]}"; do
        if ! check_ssh "$host"; then
            log_error "  ${host} → SSH unavailable during readiness check"
            all_ok=false
            continue
        fi
        if ! test_host "$host" "$attempts" "$CONNECTIVITY_REQUIRED_SUCCESSES"; then
            all_ok=false
        fi
    done
    [[ "$all_ok" == "true" ]]
}

# 解析压测级别配置
parse_stress_level() {
    local config="${STRESS_LEVELS[$STRESS_LEVEL]}"
    IFS=':' read -r STRESS_CONC_DEFAULT STRESS_DUR_DEFAULT STRESS_TIMEOUT STRESS_TOTAL_REQ STRESS_DESC <<< "$config"

    # 应用覆盖值
    [[ -n "$STRESS_DURATION" ]] && STRESS_DUR_DEFAULT="$STRESS_DURATION"
    [[ -n "$STRESS_CONCURRENCY" ]] && STRESS_CONC_DEFAULT="$STRESS_CONCURRENCY"
}

# 检测远程主机上可用的压测工具（按主机独立检测）
# 设置全局关联数组 HOST_TOOLS[host]="tool_name"
declare -A HOST_TOOLS

detect_stress_tool_for_host() {
    local host="$1"

    # 如果用户指定了全局工具，所有主机都使用该工具
    if [[ -n "$STRESS_TOOL" ]]; then
        HOST_TOOLS["$host"]="$STRESS_TOOL"
        return 0
    fi

    # 自动检测：wrk > ab > curl (wrk2 的 --rate 校准在高压下不可靠，优先使用标准 wrk)
    # 注意：所有 SSH 命令都加 || true 防止 set -e 下退出
    local tool
    tool=$(ssh $SSH_OPTS "$host" 'which wrk 2>/dev/null || which wrk2 2>/dev/null || which ab 2>/dev/null || echo curl' 2>/dev/null || echo "curl")
    tool=$(basename "$tool" 2>/dev/null || echo "curl")
    # 去除可能的空白和换行
    tool=$(echo "$tool" | tr -d '[:space:]')

    # 验证 wrk 版本，统一使用标准 wrk（wrk_rate 兼容性有问题）
    if [[ "$tool" == "wrk" ]]; then
        # 不再检测 --rate 支持，统一使用标准 wrk 模式
        :
    fi

    HOST_TOOLS["$host"]="$tool"
}

# ============================================================================
# 极限压测模块
# ============================================================================

# --- 单主机 wrk 压测（标准版）---
run_wrk_on_host() {
    local host="$1"
    local concurrency="$2"
    local duration="$3"
    local timeout="${4:-10}"
    local outfile="$5"

    local threads
    # wrk 线程数 = min(并发数, CPU核心数*2)
    threads=$(ssh $SSH_OPTS "$host" 'nproc' 2>/dev/null || echo "2")
    threads=$((threads * 2))
    [[ $threads -gt $concurrency ]] && threads=$concurrency
    [[ $threads -lt 1 ]] && threads=1

    log_stress "  ${host}: wrk -t${threads} -c${concurrency} -d${duration}s --timeout ${timeout}s --latency"

    # 使用 --latency 获取百分位数据
    ssh $SSH_OPTS "$host" \
        "ulimit -n 1048576 2>/dev/null || true; wrk -t${threads} -c${concurrency} -d${duration}s --timeout ${timeout}s --latency ${SUT_URL} 2>&1" \
        > "$outfile" 2>&1 || true
}

# --- 单主机 wrk 压测（需要 --rate 的版本）---
run_wrk_rate_on_host() {
    local host="$1"
    local concurrency="$2"
    local duration="$3"
    local timeout="${4:-10}"
    local outfile="$5"

    local threads
    threads=$(ssh $SSH_OPTS "$host" 'nproc' 2>/dev/null || echo "2")
    threads=$((threads * 2))
    [[ $threads -gt $concurrency ]] && threads=$concurrency
    [[ $threads -lt 1 ]] && threads=1

    # --rate: 使用合理速率避免 wrk2 校准失败
    # 旧值 concurrency*1000 (1M req/s)/concurrency*100 (100k req/s) 均会导致
    # wrk2 校准返回 INT64_MAX 延迟，所有线程无法完成任何请求。
    # 基准测试显示 SUT 每台约 20k rps，因此上限设为 20000。
    local rate=$((concurrency * 20))
    [[ $rate -gt 20000 ]] && rate=20000

    log_stress "  ${host}: wrk2 -t${threads} -c${concurrency} -d${duration}s --timeout ${timeout}s --rate ${rate} --latency"

    ssh $SSH_OPTS "$host" \
        "ulimit -n 1048576 2>/dev/null || true; wrk2 -t${threads} -c${concurrency} -d${duration}s --timeout ${timeout}s --rate ${rate} --latency ${SUT_URL} 2>&1" \
        > "$outfile" 2>&1 || true
}

# --- 单主机 ab 压测 ---
run_ab_on_host() {
    local host="$1"
    local concurrency="$2"
    local duration="$3"
    local timeout="${4:-10}"
    local outfile="$5"

    # ab 按持续时间运行，请求数设大
    local total_req=$((concurrency * duration * 100))
    # ab 超时 = duration + 10s 缓冲（防止 ab 挂起）
    local ab_kill=$((duration + 10))

    log_stress "  ${host}: ab -n ${total_req} -c ${concurrency} -s ${timeout} -t ${duration} -k"

    # 使用 -k 启用 Keep-Alive，使用 timeout 命令防止 ab 挂起
    ssh $SSH_OPTS "$host" \
        "timeout ${ab_kill} ab -n ${total_req} -c ${concurrency} -s ${timeout} -t ${duration} -k ${SUT_URL} 2>&1" \
        > "$outfile" 2>&1 || true
}

# --- 单主机 curl 压测（降级方案）---
run_curl_on_host() {
    local host="$1"
    local concurrency="$2"
    local duration="$3"
    local timeout="${4:-10}"
    local outfile="$5"

    log_stress "  ${host}: curl-loop c=${concurrency} d=${duration}s (fallback mode)"

    ssh $SSH_OPTS "$host" \
        "end_time=\$(($(date +%s) + ${duration})); \
         success=0; fail=0; total=0; \
         while [ \$(date +%s) -lt \$end_time ]; do \
             for i in \$(seq 1 ${concurrency}); do \
                 (curl -s -o /dev/null -w '%{http_code}' --connect-timeout ${timeout} ${SUT_URL} >> /tmp/curl_$$.out 2>&1 &) \
             done; \
             wait; \
         done; \
         echo '=== curl stress results ==='; \
         echo 'Requests (approx): see /tmp/curl_$$.out'; \
         cat /tmp/curl_$$.out | sort | uniq -c; \
         rm -f /tmp/curl_$$.out" \
        > "$outfile" 2>&1 || true
}

# --- 解析 wrk 输出 ---
parse_wrk_output() {
    local file="$1"
    local result_var="$2"

    local qps latency_avg latency_p50 latency_p90 latency_p99 errors_non2xx
    local complete_reqs total_reqs

    # QPS (Requests/sec).  Standard wrk and wrk2 both emit this line, but
    # spacing and optional ANSI decoration vary between remote builds.
    qps=$(awk '/Requests\/sec:/ { gsub(/[^0-9.]/, "", $2); print $2; exit }' "$file" 2>/dev/null || true)
    [[ "$qps" =~ ^[0-9]+([.][0-9]+)?$ ]] || qps="0"

    # Latency
    latency_avg=$(grep -oP 'Latency\s+\K[\d.]+' "$file" 2>/dev/null || echo "0")
    local lat_unit
    lat_unit=$(grep -oP 'Latency\s+[\d.]+\s+\K\w+' "$file" 2>/dev/null || echo "ms")
    case "$lat_unit" in
        us|μs) latency_avg=$(awk -v v="$latency_avg" 'BEGIN { printf "%.2f", v / 1000 }' 2>/dev/null || echo "0") ;;
        s)     latency_avg=$(awk -v v="$latency_avg" 'BEGIN { printf "%.2f", v * 1000 }' 2>/dev/null || echo "0") ;;
    esac

    # wrk percentile (if available from --latency flag, otherwise estimate).
    # Accept both 99% and 99.0%, and both "2.5ms" and "2.5 ms" tokens.
    local raw_percentile
    for pct_var in latency_p50 latency_p90 latency_p99; do
        raw_percentile=$(awk -v pct="${pct_var#latency_p}" \
            '$1 ~ ("^" pct "([.]0+)?%$") { value = $2; if ($3 != "") value = value $3; print value; exit }' \
            "$file" 2>/dev/null || true)
        if [[ -n "$raw_percentile" ]]; then
            printf -v "$pct_var" '%s' "$(qps_normalize_ms "$raw_percentile" || printf 'N/A')"
        else
            printf -v "$pct_var" '%s' "N/A"
        fi
    done

    # Non-2xx responses
    errors_non2xx=$(grep -oP 'Non-2xx or 3xx responses:\s+\K\d+' "$file" 2>/dev/null || echo "0")

    # Standard wrk prints "N requests in ..." rather than the "Complete
    # requests" label used by some forks.  Accept both formats.
    complete_reqs=$(awk '$1 ~ /^[0-9]+$/ && $2 == "requests" && $3 == "in" { print $1; exit }' "$file" 2>/dev/null || true)
    if [[ ! "$complete_reqs" =~ ^[0-9]+$ ]]; then
        complete_reqs=$(grep -oP 'Complete requests:\s+\K\d+' "$file" 2>/dev/null || true)
    fi
    [[ "$complete_reqs" =~ ^[0-9]+(\.[0-9]+)?$ ]] || complete_reqs="0"
    complete_reqs=$(printf "%.0f" "$complete_reqs" 2>/dev/null || echo "0")

    # Socket errors (count every category; wrk reports four comma-separated
    # counters and the old parser only counted connect failures).
    local sock_errors socket_line socket_connect socket_read socket_write socket_timeout
    socket_line=$(grep -m1 -E '^[[:space:]]*Socket errors:' "$file" 2>/dev/null || true)
    socket_connect=0
    socket_read=0
    socket_write=0
    socket_timeout=0
    if [[ "$socket_line" =~ connect[[:space:]]+([0-9]+),[[:space:]]*read[[:space:]]+([0-9]+),[[:space:]]*write[[:space:]]+([0-9]+),[[:space:]]*timeout[[:space:]]+([0-9]+) ]]; then
        socket_connect="${BASH_REMATCH[1]}"
        socket_read="${BASH_REMATCH[2]}"
        socket_write="${BASH_REMATCH[3]}"
        socket_timeout="${BASH_REMATCH[4]}"
    fi
    sock_errors=$((socket_connect + socket_read + socket_write + socket_timeout))

    local error_rate="0"
    if [[ $complete_reqs -gt 0 ]]; then
        error_rate=$(awk -v errors="$errors_non2xx" -v socket_errors="$sock_errors" -v requests="$complete_reqs" \
            'BEGIN { printf "%.2f", (errors + socket_errors) * 100 / requests }')
    fi

    eval "$result_var=\"wrk|${qps}|${latency_avg}|${latency_p50}|${latency_p90}|${latency_p99}|${errors_non2xx}|${sock_errors}|${complete_reqs}|${error_rate}\""
}

# --- 解析 ab 输出 ---
parse_ab_output() {
    local file="$1"
    local result_var="$2"

    local qps latency_avg latency_p50 latency_p90 latency_p99 errors_non2xx
    local complete_reqs failed_reqs

    # QPS (Requests per second)
    qps=$(grep -oP 'Requests per second:\s+\K[\d.]+' "$file" 2>/dev/null || echo "0")

    # Time per request (mean)
    local tpr_mean
    tpr_mean=$(grep -oP 'Time per request:\s+\K[\d.]+' "$file" 2>/dev/null | head -1 || echo "0")
    latency_avg="$tpr_mean"

    # ab doesn't provide percentiles by default, use mean as estimate
    latency_p50="$tpr_mean"
    latency_p90="N/A"
    latency_p99="N/A"

    # Try to get percentile from ab -e output (CSV)
    local p99_csv
    p99_csv=$(grep -oP '99%,\K[\d.]+' "$file" 2>/dev/null)
    [[ -n "$p99_csv" ]] && latency_p99="$p99_csv"

    # Complete requests
    complete_reqs=$(grep -oP 'Complete requests:\s+\K\d+' "$file" 2>/dev/null || echo "0")
    failed_reqs=$(grep -oP 'Failed requests:\s+\K\d+' "$file" 2>/dev/null || echo "0")

    # Non-2xx responses
    errors_non2xx=$(grep -oP 'Non-2xx responses:\s+\K\d+' "$file" 2>/dev/null || echo "0")

    local error_rate="0"
    if [[ $complete_reqs -gt 0 ]]; then
        error_rate=$(awk -v f="$failed_reqs" -v e="$errors_non2xx" -v r="$complete_reqs" 'BEGIN { printf "%.2f", (f + e) * 100 / r }' 2>/dev/null || echo "0")
    fi

    eval "$result_var=\"ab|${qps}|${latency_avg}|${latency_p50}|${latency_p90}|${latency_p99}|${errors_non2xx}|${failed_reqs}|${complete_reqs}|${error_rate}\""
}

# --- 解析 curl 输出（降级模式）---
parse_curl_output() {
    local file="$1"
    local result_var="$2"

    local total success fail error_rate
    total=$(wc -l < "$file" 2>/dev/null || echo "0")
    success=$(grep -c '200' "$file" 2>/dev/null) || success=0
    fail=$((total - success))

    if [[ $total -gt 0 ]]; then
        error_rate=$(awk -v f="$fail" -v t="$total" 'BEGIN { printf "%.2f", f * 100 / t }' 2>/dev/null || echo "0")
    else
        error_rate="100"
    fi

    eval "$result_var=\"curl|0|N/A|N/A|N/A|N/A|0|${fail}|${total}|${error_rate}\""
}

# --- 系统资源监控（后台运行）---
# 全局变量用于监控结果
MONITOR_PID=""
MONITOR_FILE="/tmp/zlstack_stress_monitor_$$.log"

start_monitor() {
    if [[ "$STRESS_NO_MONITOR" == "true" ]]; then
        return 0
    fi

    log_mon "启动 SUT 实时监控..."

    # 后台监控脚本：每秒采集一次 CPU/内存/NIC/XDP 统计
    (
        echo "timestamp,cpu_user,cpu_sys,cpu_idle,mem_used_mb,mem_total_mb,rx_packets,rx_bytes,tx_packets,tx_bytes,xdp_drop,xdp_redirect"

        local prev_rx_pkts=0 prev_tx_pkts=0 prev_xdp_drop=0
        local prev_cpu_user=0 prev_cpu_sys=0 prev_cpu_idle=0
        local first=true

        while true; do
            local ts
            ts=$(date '+%H:%M:%S')

            # CPU 使用率（取 /proc/stat 第一行）
            local cpu_line
            cpu_line=$(head -1 /proc/stat 2>/dev/null)
            local raw_cpu_user raw_cpu_sys raw_cpu_idle
            raw_cpu_user=$(echo "$cpu_line" | awk '{print $2}')
            raw_cpu_sys=$(echo "$cpu_line" | awk '{print $4}')
            raw_cpu_idle=$(echo "$cpu_line" | awk '{print $5}')

            local cpu_user=$((raw_cpu_user - prev_cpu_user))
            local cpu_sys=$((raw_cpu_sys - prev_cpu_sys))
            local cpu_idle=$((raw_cpu_idle - prev_cpu_idle))

            prev_cpu_user=$raw_cpu_user
            prev_cpu_sys=$raw_cpu_sys
            prev_cpu_idle=$raw_cpu_idle

            if [ "$first" = true ]; then
                first=false
                sleep 1
                continue
            fi

            # 内存使用
            local mem_used mem_total
            mem_used=$(awk '/MemAvailable/{avail=$2} /MemTotal/{total=$2} END{print (total-avail)/1024}' /proc/meminfo 2>/dev/null || echo "0")
            mem_total=$(awk '/MemTotal/{print $2/1024}' /proc/meminfo 2>/dev/null || echo "0")

            # NIC 统计 (ens16f0)
            local rx_pkts rx_bytes tx_pkts tx_bytes
            local stats_file="/sys/class/net/${SUT_IFACE}/statistics"
            rx_pkts=$(cat "${stats_file}/rx_packets" 2>/dev/null || echo "0")
            rx_bytes=$(cat "${stats_file}/rx_bytes" 2>/dev/null || echo "0")
            tx_pkts=$(cat "${stats_file}/tx_packets" 2>/dev/null || echo "0")
            tx_bytes=$(cat "${stats_file}/tx_bytes" 2>/dev/null || echo "0")

            # XDP drop 计数 (从 ethtool -S)
            local xdp_drop="0"
            local xdp_redirect="0"
            local xdp_stats
            xdp_stats=$(ethtool -S "$SUT_IFACE" 2>/dev/null | grep -iE 'xdp_drop|xdp_redirect' || true)
            if [[ -n "$xdp_stats" ]]; then
                xdp_drop=$(echo "$xdp_stats" | grep -i 'drop' | awk -F: '{gsub(/ /,"",$2); print $2}' | head -1)
                xdp_redirect=$(echo "$xdp_stats" | grep -i 'redirect' | awk -F: '{gsub(/ /,"",$2); print $2}' | head -1)
            fi
            [[ -z "$xdp_drop" ]] && xdp_drop="0"
            [[ -z "$xdp_redirect" ]] && xdp_redirect="0"

            echo "${ts},${cpu_user},${cpu_sys},${cpu_idle},${mem_used},${mem_total},${rx_pkts},${rx_bytes},${tx_pkts},${tx_bytes},${xdp_drop},${xdp_redirect}"

            sleep 1
        done
    ) > "$MONITOR_FILE" 2>/dev/null &
    MONITOR_PID=$!

    log_mon "监控 PID=$MONITOR_PID, 数据 → ${MONITOR_FILE}"
}

stop_monitor() {
    if [[ "$STRESS_NO_MONITOR" == "true" || -z "$MONITOR_PID" ]]; then
        return 0
    fi

    kill "$MONITOR_PID" 2>/dev/null || true
    wait "$MONITOR_PID" 2>/dev/null || true
    MONITOR_PID=""

    log_mon "监控数据已保存 → ${MONITOR_FILE}"
}

# --- 打印监控摘要 ---
print_monitor_summary() {
    if [[ "$STRESS_NO_MONITOR" == "true" || ! -f "$MONITOR_FILE" ]]; then
        return 0
    fi

    echo ""
    log_mon "SUT 资源监控摘要:"
    echo "  ┌─────────────────────────────────────────────────────────────┐"

    # CPU 峰值
    local cpu_peak cpu_avg
    cpu_peak=$(awk -F, 'NR>1{load=100-($5/($3+$4+$5)*100); if(load>peak) peak=load} END{printf "%.1f", peak}' "$MONITOR_FILE" 2>/dev/null || echo "N/A")
    cpu_avg=$(awk -F, 'NR>1{load=100-($5/($3+$4+$5)*100); sum+=load; n++} END{if(n>0) printf "%.1f", sum/n; else print "N/A"}' "$MONITOR_FILE" 2>/dev/null || echo "N/A")
    echo "  │ CPU 使用率:   峰值 ${cpu_peak}%  平均 ${cpu_avg}%"

    # 内存峰值
    local mem_peak mem_avg
    mem_peak=$(awk -F, 'NR>1{if($6>peak) peak=$6} END{printf "%.0f", peak}' "$MONITOR_FILE" 2>/dev/null || echo "N/A")
    mem_avg=$(awk -F, 'NR>1{sum+=$6; n++} END{if(n>0) printf "%.0f", sum/n; else print "N/A"}' "$MONITOR_FILE" 2>/dev/null || echo "N/A")
    echo "  │ 内存使用:     峰值 ${mem_peak}MB  平均 ${mem_avg}MB"

    # NIC 包速率
    local rx_delta tx_delta monitor_duration
    local first_rx last_rx first_tx last_tx
    first_rx=$(awk -F, 'NR==2{print $7}' "$MONITOR_FILE" 2>/dev/null || echo "0")
    last_rx=$(awk -F, 'END{print $7}' "$MONITOR_FILE" 2>/dev/null || echo "0")
    first_tx=$(awk -F, 'NR==2{print $9}' "$MONITOR_FILE" 2>/dev/null || echo "0")
    last_tx=$(awk -F, 'END{print $9}' "$MONITOR_FILE" 2>/dev/null || echo "0")
    monitor_duration=$(($(wc -l < "$MONITOR_FILE") - 1))

    if [[ $monitor_duration -gt 0 ]]; then
        rx_delta=$((last_rx - first_rx))
        tx_delta=$((last_tx - first_tx))
        local rx_pps tx_pps
        rx_pps=$((rx_delta / monitor_duration))
        tx_pps=$((tx_delta / monitor_duration))
        echo "  │ NIC RX:       ${rx_delta} 包 (${rx_pps} pps)"
        echo "  │ NIC TX:       ${tx_delta} 包 (${tx_pps} pps)"
    fi

    # XDP drop
    local xdp_drop_first xdp_drop_last xdp_drop_delta
    xdp_drop_first=$(awk -F, 'NR==2{print $11}' "$MONITOR_FILE" 2>/dev/null || echo "0")
    xdp_drop_last=$(awk -F, 'END{print $11}' "$MONITOR_FILE" 2>/dev/null || echo "0")
    xdp_drop_delta=$((xdp_drop_last - xdp_drop_first))

    if [[ $xdp_drop_delta -gt 0 ]]; then
        echo "  │ XDP Drop:     ${RED}${xdp_drop_delta}${NC} 包"
    else
        echo "  │ XDP Drop:     0 包"
    fi

    echo "  └─────────────────────────────────────────────────────────────┘"
}

# --- 压测后日志分析 ---
analyze_logs_post_stress() {
    echo ""
    log_stress "压测后日志分析:"

    local log_issues=0

    # 检查 zlstackd 日志中的 error
    local zls_errors
    zls_errors=$(grep -c '^\[err\]' /tmp/zlstackd.log 2>/dev/null) || zls_errors=0
    if [[ $zls_errors -gt 0 ]]; then
        log_warn "  zlstackd 日志发现 ${zls_errors} 条 error"
        # 显示最近的几条
        grep '^\[err\]' /tmp/zlstackd.log 2>/dev/null | tail -5 | sed 's/^/    /'
        log_issues=$((log_issues + 1))
    else
        log_info "  zlstackd 日志无 error"
    fi

    # 检查 zlwebserver 日志中的 error
    local zlw_errors
    zlw_errors=$(grep -c '^error:' /tmp/zlwebserver.log 2>/dev/null) || zlw_errors=0
    if [[ $zlw_errors -gt 0 ]]; then
        log_warn "  zlwebserver 日志发现 ${zlw_errors} 条 error"
        grep '^error:' /tmp/zlwebserver.log 2>/dev/null | tail -5 | sed 's/^/    /'
        log_issues=$((log_issues + 1))
    else
        log_info "  zlwebserver 日志无 error"
    fi

    # 检查 zlstackd 日志中的 warn（非致命但需关注）
    local zls_warns
    zls_warns=$(grep -c '^\[warn\]' /tmp/zlstackd.log 2>/dev/null) || zls_warns=0
    if [[ $zls_warns -gt 0 ]]; then
        log_warn "  zlstackd 日志有 ${zls_warns} 条 warn（非致命）"
    fi

    # 检查 OOM / panic
    if grep -qiE 'oom killer|out of memory|panic|segfault' /tmp/zlstackd.log /tmp/zlwebserver.log 2>/dev/null; then
        log_error "  检测到 OOM/Panic/Segfault！"
        grep -iE 'oom killer|out of memory|panic|segfault' /tmp/zlstackd.log /tmp/zlwebserver.log 2>/dev/null | tail -5 | sed 's/^/    /'
        log_issues=$((log_issues + 2))
    fi

    # 检查进程是否仍在运行
    if ! pgrep -x zlstackd &>/dev/null; then
        log_error "  zlstackd 进程已崩溃！"
        log_issues=$((log_issues + 5))
    else
        log_info "  zlstackd 进程存活"
    fi

    if ! pgrep -x zlwebserver &>/dev/null; then
        log_error "  zlwebserver 进程已崩溃！"
        log_issues=$((log_issues + 5))
    else
        log_info "  zlwebserver 进程存活"
    fi

    return $log_issues
}

# --- 压测后 Trace 指标收集 ---
collect_trace_metrics() {
    echo ""
    log_stress "Trace 观测指标 (观测系统):"

    # 读取 JSON 指标文件
    local metrics_file="/tmp/zlstack_metrics.json"
    if [[ ! -f "$metrics_file" ]]; then
        log_warn "  trace metrics 文件不存在 (${metrics_file})"
        log_warn "  确保构建时使用了 -Dtrace=true"
        return 0
    fi

    # 解析 JSON 中的累积指标和速率指标
    local rx_total disp_total qpush_total qpop_total accept_total close_total err_total
    local http_b_total http_e_total txpush_total txsend_total drop_total wakeup_total
    local route_total hdl_b_total hdl_e_total resp_total send_att_total send_wb_total send_err_total
    local rx_rate disp_rate qpush_rate qpop_rate accept_rate close_rate err_rate
    local http_b_rate http_e_rate txpush_rate txsend_rate drop_rate wakeup_rate
    local route_rate hdl_b_rate hdl_e_rate resp_rate send_att_rate send_wb_rate send_err_rate

    # 使用 grep + sed 提取 JSON 值（不依赖 jq）
    rx_total=$(grep -oP '"rx_packet":\s*\K\d+' "$metrics_file" | head -1)
    disp_total=$(grep -oP '"dispatch":\s*\K\d+' "$metrics_file" | head -1)
    qpush_total=$(grep -oP '"queue_push":\s*\K\d+' "$metrics_file" | head -1)
    qpop_total=$(grep -oP '"queue_pop":\s*\K\d+' "$metrics_file" | head -1)
    accept_total=$(grep -oP '"conn_accept":\s*\K\d+' "$metrics_file" | head -1)
    close_total=$(grep -oP '"conn_close":\s*\K\d+' "$metrics_file" | head -1)
    err_total=$(grep -oP '"conn_error":\s*\K\d+' "$metrics_file" | head -1)
    http_b_total=$(grep -oP '"http_begin":\s*\K\d+' "$metrics_file" | head -1)
    http_e_total=$(grep -oP '"http_end":\s*\K\d+' "$metrics_file" | head -1)
    route_total=$(grep -oP '"route_match":\s*\K\d+' "$metrics_file" | head -1)
    hdl_b_total=$(grep -oP '"handler_begin":\s*\K\d+' "$metrics_file" | head -1)
    hdl_e_total=$(grep -oP '"handler_end":\s*\K\d+' "$metrics_file" | head -1)
    resp_total=$(grep -oP '"response_create":\s*\K\d+' "$metrics_file" | head -1)
    send_att_total=$(grep -oP '"send_attempt":\s*\K\d+' "$metrics_file" | head -1)
    send_wb_total=$(grep -oP '"send_wouldblock":\s*\K\d+' "$metrics_file" | head -1)
    send_err_total=$(grep -oP '"send_error":\s*\K\d+' "$metrics_file" | head -1)
    txpush_total=$(grep -oP '"tx_push":\s*\K\d+' "$metrics_file" | head -1)
    txsend_total=$(grep -oP '"tx_send":\s*\K\d+' "$metrics_file" | head -1)
    drop_total=$(grep -oP '"drop":\s*\K\d+' "$metrics_file" | head -1)
    wakeup_total=$(grep -oP '"wakeup":\s*\K\d+' "$metrics_file" | head -1)

    # 速率指标（第二次出现的值）
    rx_rate=$(grep -oP '"rx_packet":\s*\K\d+' "$metrics_file" | sed -n '2p')
    disp_rate=$(grep -oP '"dispatch":\s*\K\d+' "$metrics_file" | sed -n '2p')
    qpush_rate=$(grep -oP '"queue_push":\s*\K\d+' "$metrics_file" | sed -n '2p')
    qpop_rate=$(grep -oP '"queue_pop":\s*\K\d+' "$metrics_file" | sed -n '2p')
    accept_rate=$(grep -oP '"conn_accept":\s*\K\d+' "$metrics_file" | sed -n '2p')
    close_rate=$(grep -oP '"conn_close":\s*\K\d+' "$metrics_file" | sed -n '2p')
    err_rate=$(grep -oP '"conn_error":\s*\K\d+' "$metrics_file" | sed -n '2p')
    http_b_rate=$(grep -oP '"http_begin":\s*\K\d+' "$metrics_file" | sed -n '2p')
    http_e_rate=$(grep -oP '"http_end":\s*\K\d+' "$metrics_file" | sed -n '2p')
    route_rate=$(grep -oP '"route_match":\s*\K\d+' "$metrics_file" | sed -n '2p')
    hdl_b_rate=$(grep -oP '"handler_begin":\s*\K\d+' "$metrics_file" | sed -n '2p')
    hdl_e_rate=$(grep -oP '"handler_end":\s*\K\d+' "$metrics_file" | sed -n '2p')
    resp_rate=$(grep -oP '"response_create":\s*\K\d+' "$metrics_file" | sed -n '2p')
    send_att_rate=$(grep -oP '"send_attempt":\s*\K\d+' "$metrics_file" | sed -n '2p')
    send_wb_rate=$(grep -oP '"send_wouldblock":\s*\K\d+' "$metrics_file" | sed -n '2p')
    send_err_rate=$(grep -oP '"send_error":\s*\K\d+' "$metrics_file" | sed -n '2p')
    txpush_rate=$(grep -oP '"tx_push":\s*\K\d+' "$metrics_file" | sed -n '2p')
    txsend_rate=$(grep -oP '"tx_send":\s*\K\d+' "$metrics_file" | sed -n '2p')
    drop_rate=$(grep -oP '"drop":\s*\K\d+' "$metrics_file" | sed -n '2p')
    wakeup_rate=$(grep -oP '"wakeup":\s*\K\d+' "$metrics_file" | sed -n '2p')

    # 设置默认值
    : "${rx_total:=0}"; : "${disp_total:=0}"; : "${qpush_total:=0}"; : "${qpop_total:=0}"
    : "${accept_total:=0}"; : "${close_total:=0}"; : "${err_total:=0}"
    : "${http_b_total:=0}"; : "${http_e_total:=0}"; : "${txpush_total:=0}"; : "${txsend_total:=0}"
    : "${drop_total:=0}"; : "${wakeup_total:=0}"
    : "${route_total:=0}"; : "${hdl_b_total:=0}"; : "${hdl_e_total:=0}"; : "${resp_total:=0}"
    : "${send_att_total:=0}"; : "${send_wb_total:=0}"; : "${send_err_total:=0}"
    : "${rx_rate:=0}"; : "${disp_rate:=0}"; : "${qpush_rate:=0}"; : "${qpop_rate:=0}"
    : "${accept_rate:=0}"; : "${close_rate:=0}"; : "${err_rate:=0}"
    : "${http_b_rate:=0}"; : "${http_e_rate:=0}"; : "${txpush_rate:=0}"; : "${txsend_rate:=0}"
    : "${drop_rate:=0}"; : "${wakeup_rate:=0}"
    : "${route_rate:=0}"; : "${hdl_b_rate:=0}"; : "${hdl_e_rate:=0}"; : "${resp_rate:=0}"
    : "${send_att_rate:=0}"; : "${send_wb_rate:=0}"; : "${send_err_rate:=0}"

    echo "  ┌──────────────────────────────────────────────────────────────────────────────┐"
    echo "  │ Pipeline 累积指标 (Total) + 每秒速率 (Rate/s)                                │"
    echo "  ├──────────────────────────────────────────────────────────────────────────────┤"
    echo "  │ Stage         │ Total          │ Rate/s          │ 备注                       │"
    echo "  ├──────────────────────────────────────────────────────────────────────────────┤"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "RX Packet" "$rx_total" "$rx_rate" "AF_XDP 收包"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Dispatch" "$disp_total" "$disp_rate" "IO→Proc 分发"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Queue Push" "$qpush_total" "$qpush_rate" "入队"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Queue Pop" "$qpop_total" "$qpop_rate" "出队"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Conn Accept" "$accept_total" "$accept_rate" "连接建立"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Conn Close" "$close_total" "$close_rate" "连接关闭"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Conn Error" "$err_total" "$err_rate" "连接错误"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "HTTP Begin" "$http_b_total" "$http_b_rate" "请求开始"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Route Match" "$route_total" "$route_rate" "路由匹配"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Handler Beg" "$hdl_b_total" "$hdl_b_rate" "处理器开始"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Handler End" "$hdl_e_total" "$hdl_e_rate" "处理器结束"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Resp Create" "$resp_total" "$resp_rate" "响应构建"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "HTTP End" "$http_e_total" "$http_e_rate" "响应发送完成"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Send Attempt" "$send_att_total" "$send_att_rate" "发送尝试"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Send WouldBlk" "$send_wb_total" "$send_wb_rate" "发送阻塞"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Send Error" "$send_err_total" "$send_err_rate" "发送错误"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "TX Push" "$txpush_total" "$txpush_rate" "引擎TX"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "TX Send" "$txsend_total" "$txsend_rate" "后端发送"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Drop" "$drop_total" "$drop_rate" "丢包"
    printf "  │ %-13s │ %14s │ %15s │ %s\n" "Wakeup" "$wakeup_total" "$wakeup_rate" "eventfd唤醒"
    echo "  └──────────────────────────────────────────────────────────────────────────────┘"

    # 瓶颈分析
    echo ""
    log_stress "Pipeline 瓶颈分析:"
    local bottleneck_found=false

    if [[ $rx_total -gt 0 && $disp_total -lt $((rx_total / 2)) ]]; then
        log_warn "  [RX→Dispatch] Dispatch($disp_total) < 50% of RX($rx_total) — 分发队列堵塞"
        bottleneck_found=true
    fi
    if [[ $qpush_total -gt 0 && $qpop_total -lt $((qpush_total / 2)) ]]; then
        log_warn "  [Queue] Push($qpush_total) >> Pop($qpop_total) — 处理Worker积压"
        bottleneck_found=true
    fi
    if [[ $http_b_total -gt 0 && $http_e_total -lt $((http_b_total / 2)) ]]; then
        log_warn "  [HTTP] Begin($http_b_total) >> End($http_e_total) — 应用处理或发送路径问题"
        bottleneck_found=true
    fi
    # 细粒度阶段分析
    if [[ $hdl_b_total -gt 0 && $hdl_e_total -lt $((hdl_b_total / 2)) ]]; then
        log_warn "  [Handler] Begin($hdl_b_total) >> End($hdl_e_total) — 处理器卡住或崩溃"
        bottleneck_found=true
    fi
    if [[ $hdl_e_total -gt 0 && $resp_total -lt $((hdl_e_total / 2)) ]]; then
        log_warn "  [Response] Handler_End($hdl_e_total) >> Response_Create($resp_total) — 响应构建失败"
        bottleneck_found=true
    fi
    if [[ $resp_total -gt 0 && $http_e_total -lt $((resp_total / 2)) ]]; then
        log_warn "  [Send] Response_Create($resp_total) >> HTTP_End($http_e_total) — 发送路径断路"
        bottleneck_found=true
    fi
    if [[ $send_att_total -gt 0 && $send_wb_total -gt $((send_att_total / 2)) ]]; then
        log_warn "  [Send] WouldBlock($send_wb_total) > 50% of Attempts($send_att_total) — TX ring满"
        bottleneck_found=true
    fi
    if [[ $send_err_total -gt 0 ]]; then
        log_warn "  [Send] 错误 $send_err_total 次 — socket 发送路径失败"
        bottleneck_found=true
    fi
    if [[ $txpush_total -gt 0 && $txsend_total -lt $((txpush_total / 2)) ]]; then
        log_warn "  [TX] Push($txpush_total) >> Send($txsend_total) — TX后端阻塞"
        bottleneck_found=true
    fi
    if [[ $err_total -gt 0 ]]; then
        log_warn "  [Conn] 错误连接 $err_total 个 — 连接稳定性问题"
        bottleneck_found=true
    fi
    if [[ $drop_total -gt 0 ]]; then
        log_warn "  [Drop] 丢包 $drop_total 个 — 内存池耗尽或分发失败"
        bottleneck_found=true
    fi
    if [[ "$bottleneck_found" == "false" ]]; then
        log_info "  未检测到明显瓶颈"
    fi

    # 读取 trace 日志中的 BOTTLENECK 警告
    local bottleneck_warns
    bottleneck_warns=$(grep -c 'TRACE BOTTLENECK' /tmp/zlstackd.log 2>/dev/null) || bottleneck_warns=0
    if [[ $bottleneck_warns -gt 0 ]]; then
        log_warn "  zlstackd 日志中有 ${bottleneck_warns} 条 TRACE BOTTLENECK 警告:"
        grep 'TRACE BOTTLENECK' /tmp/zlstackd.log 2>/dev/null | tail -5 | sed 's/^/    /'
    fi

    # 读取最后几条 TRACE 摘要
    local trace_lines
    trace_lines=$(grep -c '\[TRACE\]' /tmp/zlstackd.log 2>/dev/null) || trace_lines=0
    if [[ $trace_lines -gt 0 ]]; then
        echo ""
        log_stress "最近3条 TRACE 摘要:"
        grep '\[TRACE\]' /tmp/zlstackd.log 2>/dev/null | tail -3 | sed 's/^/    /'
    fi

    # Timeline 日志检查
    if [[ -f /tmp/zlstack_timeline.log ]]; then
        local timeline_count
        timeline_count=$(wc -l < /tmp/zlstack_timeline.log 2>/dev/null) || timeline_count=0
        log_info "  Timeline 日志: ${timeline_count} 行 → /tmp/zlstack_timeline.log"
    fi

    # --- 延迟统计 (Latency Scope v5: 全阶段 Histogram) ---
    local latency_file="/tmp/zlstack_latency.json"
    if [[ -f "$latency_file" ]]; then
        echo ""
        log_stress "Latency Scope 统计 (v5 全阶段):"

        # Helper: 从 latency JSON 中提取指定 stage 的指定字段
        # 使用 "stage":\s*\{ 确保精确匹配，避免 "send" 匹配到 "tx_send"
        lat_get() {
            local file="$1" stage="$2" field="$3"
            grep -oP "\"${stage}\":\s*\{.*?\"${field}\":\s*\K[\d.]+" "$file" 2>/dev/null | head -1
        }

        # v5 Stage 列表（与 trace.zig Stage enum 一致）
        local stages=("accept" "parse" "route" "handler" "response" "send" "complete" "tx_enqueue" "tx_send" "tx_flush")
        local stage_labels=("Accept" "Parse" "Route" "Handler" "Response" "Send" "Complete" "TX_Enqueue" "TX_Send" "TX_Flush")

        echo "  ┌────────────────────────────────────────────────────────────────────────────────────────┐"
        echo "  │ Stage          │ Count      │ Avg(us)  │ P50(us)  │ P90(us)  │ P99(us)  │ P999(us) │ Max(us)  │"
        echo "  ├────────────────────────────────────────────────────────────────────────────────────────┤"

        # 存储关键阶段的 P99 用于瓶颈分析
        local lat_handler_p99=0 lat_send_p99=0 lat_route_p99=0 lat_complete_p99=0 lat_tx_send_p99=0

        for i in "${!stages[@]}"; do
            local s="${stages[$i]}"
            local label="${stage_labels[$i]}"
            local n avg p50 p90 p99 p999 max
            n=$(lat_get "$latency_file" "$s" "count"); : "${n:=0}"
            avg=$(lat_get "$latency_file" "$s" "avg"); : "${avg:=0}"
            p50=$(lat_get "$latency_file" "$s" "p50"); : "${p50:=0}"
            p90=$(lat_get "$latency_file" "$s" "p90"); : "${p90:=0}"
            p99=$(lat_get "$latency_file" "$s" "p99"); : "${p99:=0}"
            p999=$(lat_get "$latency_file" "$s" "p999"); : "${p999:=0}"
            max=$(lat_get "$latency_file" "$s" "max"); : "${max:=0}"

            # 跳过无数据的阶段
            if [[ "$n" == "0" || -z "$n" ]]; then
                printf "  │ %-15s│ %10s│ %9s│ %9s│ %9s│ %9s│ %9s│ %9s│\n" "$label" "-" "-" "-" "-" "-" "-" "-"
            else
                printf "  │ %-15s│ %10s│ %9.1f│ %9.1f│ %9.1f│ %9.1f│ %9.1f│ %9.1f│\n" "$label" "$n" "$avg" "$p50" "$p90" "$p99" "$p999" "$max"
            fi

            # 保存关键阶段 P99
            case "$s" in
                handler)  lat_handler_p99="$p99" ;;
                send)     lat_send_p99="$p99" ;;
                route)    lat_route_p99="$p99" ;;
                complete) lat_complete_p99="$p99" ;;
                tx_send)  lat_tx_send_p99="$p99" ;;
            esac
        done
        echo "  └────────────────────────────────────────────────────────────────────────────────────────┘"

        # 延迟瓶颈分析
        local lat_bottleneck_found=false
        if awk -v p="$lat_handler_p99" 'BEGIN { exit !(p > 1000) }' 2>/dev/null; then
            log_warn "  [LATENCY] Handler P99=${lat_handler_p99}us > 1ms — 处理器存在长尾延迟"
            lat_bottleneck_found=true
        fi
        if awk -v p="$lat_send_p99" 'BEGIN { exit !(p > 1000) }' 2>/dev/null; then
            log_warn "  [LATENCY] Send P99=${lat_send_p99}us > 1ms — 发送路径存在长尾延迟"
            lat_bottleneck_found=true
        fi
        if awk -v p="$lat_route_p99" 'BEGIN { exit !(p > 100) }' 2>/dev/null; then
            log_warn "  [LATENCY] Route P99=${lat_route_p99}us > 100us — 路由匹配异常耗时"
            lat_bottleneck_found=true
        fi
        if awk -v p="$lat_complete_p99" 'BEGIN { exit !(p > 2000) }' 2>/dev/null; then
            log_warn "  [LATENCY] Complete P99=${lat_complete_p99}us > 2ms — 端到端长尾延迟"
            lat_bottleneck_found=true
        fi
        if awk -v p="$lat_tx_send_p99" 'BEGIN { exit !(p > 500) }' 2>/dev/null; then
            log_warn "  [LATENCY] TX_Send P99=${lat_tx_send_p99}us > 500us — TX 后端发送延迟"
            lat_bottleneck_found=true
        fi
        if [[ "$lat_bottleneck_found" == "false" ]]; then
            log_info "  Latency 各阶段 P99 均在正常范围"
        fi
    fi

    # --- Timeline 采样输出 ---
    local timeline_samples
    timeline_samples=$(grep -c '\[TIMELINE\]' /tmp/zlstackd.log 2>/dev/null) || timeline_samples=0
    if [[ $timeline_samples -gt 0 ]]; then
        echo ""
        log_stress "Request Timeline 采样 (最近 5 条):"
        grep '\[TIMELINE\]' /tmp/zlstackd.log 2>/dev/null | tail -5 | sed 's/^/    /'
    fi
}

# --- 压测后连通性验证 ---
verify_post_stress() {
    echo ""
    log_stress "压测后连通性验证:"
    sleep 2
    local all_ok=true
    for host in "${REMOTE_HOSTS[@]}"; do
        if check_ssh "$host"; then
            if test_host "$host" 6 2; then
                :
            else
                all_ok=false
            fi
        else
            log_error "  ${host} → SSH unavailable after stress"
            all_ok=false
        fi
    done
    if [[ "$all_ok" == "true" ]]; then
        log_info "压测后服务仍可用 ✓"
    else
        log_error "压测后服务不可用！"
    fi
    [[ "$all_ok" == "true" ]]
}

verify_af_xdp_runtime_gates() {
    verify_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" || {
        log_error "AF_XDP backend/accounting gate 失败: $(gate_reason_or invalid_runtime_sample)"
        return 1
    }
}

# --- 主压测函数 ---
run_stress_test() {
    parse_stress_level

    mkdir -p "$ARTIFACT_ROOT"
    local tmpdir
    tmpdir=$(mktemp -d "${ARTIFACT_ROOT}/stress-XXXXXX")
    local failure_file="${tmpdir}/failure_reasons.tsv"
    printf 'timestamp\tcategory\tdetail\n' > "$failure_file"
    write_gate_metadata "${tmpdir}/run_metadata.txt" "stress" "${REMOTE_HOSTS[*]}" "$RUN_STARTED_AT"

    verify_af_xdp_runtime_gates || {
        record_gate_failure "$failure_file" "runtime_gate" "$(gate_reason_or invalid_runtime_sample)"
        return 1
    }
    verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" 0 || {
        record_gate_failure "$failure_file" "lifecycle_gate" "$(gate_reason_or invalid_lifecycle_sample)"
        log_error "连接 lifecycle gate 失败"
        return 1
    }

    echo ""
    log_step "极限压测 - ${STRESS_DESC}"
    echo "  压测参数:"
    echo "    级别:       ${STRESS_LEVEL}"
    echo "    并发数:     ${STRESS_CONC_DEFAULT}"
    echo "    持续时间:   ${STRESS_DUR_DEFAULT}s"
    echo "    超时:       ${STRESS_TIMEOUT}s"
    echo "    SUT:        ${SUT_URL}"
    echo "    远程主机:   ${REMOTE_HOSTS[*]}"

    # 检测每台主机的压测工具
    local first_host="${REMOTE_HOSTS[0]}"
    if ! check_ssh "$first_host"; then
        log_error "无法连接到远程主机 ${first_host}，无法执行压测"
        exit 4
    fi

    log_stress "检测各主机压测工具..."
    for host in "${REMOTE_HOSTS[@]}"; do
        if check_ssh "$host"; then
            detect_stress_tool_for_host "$host"
            log_info "  ${host} → ${HOST_TOOLS[$host]}"
        else
            log_warn "  ${host} SSH 不通"
        fi
    done

    echo ""

    # 准备临时目录
    # 启动监控
    start_monitor

    # 预热阶段（短时低并发预热）
    log_stress "预热阶段 (5s, 10 并发)..."
    local warmup_file="${tmpdir}/warmup.log"
    local warmup_conc=10
    local warmup_tool="${HOST_TOOLS[$first_host]:-curl}"
    case "$warmup_tool" in
        wrk)           run_wrk_on_host "$first_host" "$warmup_conc" 5 5 "$warmup_file" ;;
        wrk2|wrk_rate) run_wrk_rate_on_host "$first_host" "$warmup_conc" 5 5 "$warmup_file" ;;
        ab)            run_ab_on_host "$first_host" "$warmup_conc" 5 5 "$warmup_file" ;;
        curl)          run_curl_on_host "$first_host" "$warmup_conc" 5 5 "$warmup_file" ;;
    esac

    local warmup_ok
    warmup_ok=$(grep -c '200' "$warmup_file" 2>/dev/null) || warmup_ok=0
    if [[ $warmup_ok -eq 0 ]]; then
        # wrk/ab 不一定输出 200，检查是否有成功请求
        if grep -qE 'Complete requests:\s+[1-9]' "$warmup_file" 2>/dev/null || \
           grep -qE 'Requests/sec:\s+[1-9]' "$warmup_file" 2>/dev/null; then
            log_info "预热完成"
        else
            log_warn "预热无成功响应，继续压测（可能服务异常）"
        fi
    else
        log_info "预热完成"
    fi
    echo ""

    # 正式压测：多主机并行
    log_stress "正式压测开始 - ${STRESS_DUR_DEFAULT}s × ${STRESS_CONC_DEFAULT} 并发 × ${#REMOTE_HOSTS[@]} 主机"
    echo ""

    local pids=()
    local result_files=()
    local stress_pass=true

    for host in "${REMOTE_HOSTS[@]}"; do
        if ! check_ssh "$host"; then
            log_error "  ${host} SSH 不通，拒绝将双机压测降级为单机"
            stress_pass=false
            continue
        fi

        local outfile="${tmpdir}/stress_${host}.log"
        result_files+=("${host}:${outfile}")

        case "${HOST_TOOLS[$host]:-curl}" in
            wrk)
                run_wrk_on_host "$host" "$STRESS_CONC_DEFAULT" "$STRESS_DUR_DEFAULT" "$STRESS_TIMEOUT" "$outfile" &
                ;;
            wrk2|wrk_rate)
                run_wrk_rate_on_host "$host" "$STRESS_CONC_DEFAULT" "$STRESS_DUR_DEFAULT" "$STRESS_TIMEOUT" "$outfile" &
                ;;
            ab)
                run_ab_on_host "$host" "$STRESS_CONC_DEFAULT" "$STRESS_DUR_DEFAULT" "$STRESS_TIMEOUT" "$outfile" &
                ;;
            curl)
                run_curl_on_host "$host" "$STRESS_CONC_DEFAULT" "$STRESS_DUR_DEFAULT" "$STRESS_TIMEOUT" "$outfile" &
                ;;
            *)
                log_error "未知压测工具: ${HOST_TOOLS[$host]}"
                stop_monitor
                exit 4
                ;;
        esac
        pids+=($!)
    done

    # 等待所有压测进程完成
    log_stress "等待 ${#pids[@]} 个压测进程完成..."
    for pid in "${pids[@]}"; do
        if ! wait "$pid" 2>/dev/null; then
            stress_pass=false
        fi
    done

    # 停止监控
    stop_monitor

    echo ""
    log_stress "压测完成，收集结果..."
    echo ""

    # 解析各主机结果
    local all_results=()
    local total_qps=0
    local total_errors=0
    local total_reqs=0
    local max_p99=0
    local host_count=0

    if [[ "$stress_pass" == "false" || ${#result_files[@]} -ne ${#REMOTE_HOSTS[@]} ]]; then
        stress_pass=false
        log_error "压测结果未覆盖全部远程主机 (${#result_files[@]}/${#REMOTE_HOSTS[@]})"
    fi

    for entry in "${result_files[@]}"; do
        local host="${entry%%:*}"
        local file="${entry#*:}"

        if [[ ! -s "$file" ]]; then
            log_error "  ${host}: 无压测输出"
            record_gate_failure "$failure_file" "missing_sample" "$host"
            all_results+=("${host}|error|0|0|0|0|0|0|0|0|100")
            stress_pass=false
            continue
        fi

        local parsed
        local host_tool="${HOST_TOOLS[$host]:-unknown}"
        if ! case "$host_tool" in
            wrk|wrk2|wrk_rate) parse_wrk_output "$file" "parsed" ;;
            ab)       parse_ab_output "$file" "parsed" ;;
            curl)     parse_curl_output "$file" "parsed" ;;
            *)        parse_wrk_output "$file" "parsed" ;;
        esac; then
            log_error "  ${host}: 压测输出解析失败"
            record_gate_failure "$failure_file" "parse_failure" "$host"
            stress_pass=false
            continue
        fi

        all_results+=("${host}|${parsed}")
        host_count=$((host_count + 1))

        # 解析汇总数据
        IFS='|' read -r tool qps lat_avg lat_p50 lat_p90 lat_p99 non2xx sock_err complete err_rate <<< "$parsed"

        if ! verify_qps_sample "$qps" "$complete" "$lat_p99" "$err_rate" "$STRESS_MIN_QPS" "$STRESS_MAX_P99_MS" "$STRESS_MAX_ERROR_RATE"; then
            log_error "  ${host}: QPS/P99/error-rate gate 失败或样本不完整"
            record_gate_failure "$failure_file" "sample_gate" "$host:$(gate_reason_or invalid_sample)"
            stress_pass=false
        fi

        log_stress "  ${host} 结果 (${host_tool}):"
        echo "    QPS:          ${qps}"
        echo "    延迟(平均):   ${lat_avg} ms"
        echo "    延迟(P50):    ${lat_p50} ms"
        echo "    延迟(P90):    ${lat_p90} ms"
        echo "    延迟(P99):    ${lat_p99} ms"
        echo "    总请求数:     ${complete}"
        echo "    非 2xx:       ${non2xx}"
        echo "    Socket错误:   ${sock_err}"
        echo "    错误率:       ${err_rate}%"
        echo ""

        # 累加统计
        total_qps=$(awk -v a="$total_qps" -v b="$qps" 'BEGIN { printf "%.3f", a + b }' 2>/dev/null || echo "$total_qps")
        total_errors=$((total_errors + non2xx + sock_err))
        complete=$(printf "%.0f" "$complete" 2>/dev/null || echo "0")
        total_reqs=$((total_reqs + complete))

        # P99 最大值
        if [[ "$lat_p99" != "N/A" ]]; then
            max_p99=$(awk -v a="$max_p99" -v b="$lat_p99" 'BEGIN { printf "%.3f", (a > b) ? a : b }' 2>/dev/null || echo "$max_p99")
        fi
    done

    # 计算总体错误率
    local overall_error_rate="100"
    if [[ $total_reqs -gt 0 ]]; then
        overall_error_rate=$(awk -v e="$total_errors" -v r="$total_reqs" 'BEGIN { printf "%.2f", e * 100 / r }' 2>/dev/null || echo "0")
    fi
    if ! verify_result_accounting "$total_reqs" "$total_errors" "$overall_error_rate"; then
        log_error "整体 accounting gate 失败: $(gate_reason_or accounting_failure)"
        record_gate_failure "$failure_file" "accounting_failure" "$(gate_reason_or accounting_failure)"
        stress_pass=false
    fi
    # 确保 overall_error_rate 是有效数字
    [[ -z "$overall_error_rate" ]] && overall_error_rate=0

    # 打印监控摘要
    print_monitor_summary

    # 日志分析
    local log_issues
    analyze_logs_post_stress || log_issues=$?

    # Trace 观测指标收集
    collect_trace_metrics

    # 压测后连通性
    if ! verify_post_stress; then
        stress_pass=false
    fi

    # 汇总判定
    echo ""
    log_step "压测判定"

    echo "  ┌─────────────────────────────────────────────────────────────┐"
    # 收集所有主机使用的工具
    local tools_summary=""
    for h in "${REMOTE_HOSTS[@]}"; do
        tools_summary="${tools_summary}${h}:${HOST_TOOLS[$h]:-?} "
    done
    echo "  │ 压测汇总 (${STRESS_LEVEL})"
    echo "  │ 工具:          ${tools_summary}"
    echo "  │ 总 QPS:        ${total_qps}"
    echo "  │ 总请求数:      ${total_reqs}"
    echo "  │ 总错误数:      ${total_errors}"
    echo "  │ 整体错误率:    ${overall_error_rate}%"
    echo "  │ 最大 P99:      ${max_p99} ms"
    echo "  │ 压测主机数:    ${host_count}"
    echo "  │ 日志问题数:    ${log_issues:-0}"
    echo "  └─────────────────────────────────────────────────────────────┘"
    echo ""

    # 判定标准
    echo "  判定标准:"
    # 预计算判定结果
    local error_pass_str qps_pass_str
    if [[ $total_reqs -eq 0 ]]; then
        error_pass_str="false (无请求)"
    else
        error_pass_str=$(awk -v e="$overall_error_rate" -v m="$STRESS_MAX_ERROR_RATE" 'BEGIN { printf "%s", (e <= m) ? "true" : "false" }' 2>/dev/null || echo "false")
    fi
    qps_pass_str=$(awk -v q="${total_qps:-0}" -v m="$STRESS_MIN_QPS" 'BEGIN { printf "%s", (q >= m) ? "true" : "false" }' 2>/dev/null || echo "false")

    echo "    错误率 ≤ ${STRESS_MAX_ERROR_RATE}%:  ${error_pass_str} (实际: ${overall_error_rate}%)"
    echo "    QPS ≥ ${STRESS_MIN_QPS}:             ${qps_pass_str} (实际: ${total_qps})"

    if [[ "$max_p99" != "0" ]]; then
        local p99_pass
        p99_pass=$(awk -v p="$max_p99" -v m="$STRESS_MAX_P99_MS" 'BEGIN { printf "%s", (p <= m) ? "true" : "false" }' 2>/dev/null || echo "false")
        echo "    P99 ≤ ${STRESS_MAX_P99_MS}ms:         ${p99_pass} (实际: ${max_p99}ms)"
    fi
    echo ""

    # 最终判定
    local pass_error pass_qps pass_p99 pass_logs
    # 当总请求数为 0 时，错误率判定为不通过
    if [[ $total_reqs -eq 0 ]]; then
        pass_error=0
    else
        pass_error=$(awk -v e="$overall_error_rate" -v m="$STRESS_MAX_ERROR_RATE" 'BEGIN { printf "%d", (e <= m) ? 1 : 0 }' 2>/dev/null || echo "0")
    fi
    # QPS 判定
    pass_qps=$(awk -v q="${total_qps:-0}" -v m="$STRESS_MIN_QPS" 'BEGIN { printf "%d", (q >= m) ? 1 : 0 }' 2>/dev/null || echo "0")
    pass_p99=0
    [[ "$max_p99" != "0" ]] && pass_p99=$(awk -v p="$max_p99" -v m="$STRESS_MAX_P99_MS" 'BEGIN { printf "%d", (p <= m) ? 1 : 0 }' 2>/dev/null || echo "0")
    pass_logs=1
    [[ ${log_issues:-0} -ge 3 ]] && pass_logs=0

    if [[ $pass_error -eq 1 && $pass_qps -eq 1 && $pass_p99 -eq 1 && $pass_logs -eq 1 && "$stress_pass" == "true" ]]; then
        log_info "极限压测通过 ✓ (${STRESS_DESC})"
        return 0
    else
        log_error "极限压测未达标 ✗"
        [[ $pass_error -eq 0 ]] && log_error "  原因: 错误率 ${overall_error_rate}% > ${STRESS_MAX_ERROR_RATE}%"
        [[ $pass_qps -eq 0 ]] && log_error "  原因: QPS ${total_qps} < ${STRESS_MIN_QPS}"
        [[ $pass_p99 -eq 0 ]] && log_error "  原因: P99 ${max_p99}ms > ${STRESS_MAX_P99_MS}ms"
        [[ $pass_logs -eq 0 ]] && log_error "  原因: 日志问题 ${log_issues} ≥ 3"
        return 1
    fi
}

# ---------- 固定速率 QPS 回归门禁 ----------
qps_require_generator() {
    local host="$1"
    ssh $SSH_OPTS "$host" \
        "test -x $(command -v wrk 2>/dev/null || echo /usr/local/bin/wrk) || which wrk >/dev/null 2>&1" \
        >/dev/null 2>&1
}

qps_normalize_ms() {
    local raw="$1"
    if [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)(us|µs|μs|ms|s)$ ]]; then
        local value="${BASH_REMATCH[1]}"
        local unit="${BASH_REMATCH[3]}"
        case "$unit" in
            us|µs|μs) awk -v value="$value" 'BEGIN { printf "%.3f", value / 1000 }' ;;
            ms)       awk -v value="$value" 'BEGIN { printf "%.3f", value }' ;;
            s)        awk -v value="$value" 'BEGIN { printf "%.3f", value * 1000 }' ;;
        esac
        return 0
    fi
    return 1
}

qps_threads_for_connections() {
    local connections="$1"
    local threads=$((connections / 32))

    [[ $threads -lt 8 ]] && threads=8
    [[ $threads -gt 32 ]] && threads=32
    printf '%s' "$threads"
}

qps_probe_rate_for_connections() {
    local connections="$1"
    local target_rate="$2"
    local probe_rate=$((connections * QPS_PROBE_RATE_PER_CONN))

    [[ $probe_rate -lt $QPS_PROBE_MIN_RATE ]] && probe_rate=$QPS_PROBE_MIN_RATE
    [[ $probe_rate -gt $target_rate ]] && probe_rate=$target_rate
    printf '%s' "$probe_rate"
}

# Result schema: qps|requests|errors|p99_ms|error_rate
qps_parse_wrk_output() {
    local file="$1"
    local result_var="$2"
    local qps requests p99_raw p99_ms socket_line non2xx=0 connect=0 read_err=0 write_err=0 timeouts=0 errors error_rate

    qps=$(awk '/Requests\/sec:/ { print $2; exit }' "$file")
    requests=$(awk '$1 ~ /^[0-9]+$/ && $2 == "requests" && $3 == "in" { print $1; exit }' "$file")
    if [[ ! "$requests" =~ ^[0-9]+$ ]]; then
        requests=$(grep -oP 'Complete requests:\s+\K[0-9]+' "$file" 2>/dev/null | head -1 || true)
    fi
    p99_raw=$(awk '$1 ~ /^99([.]0+)?%$/ { value = $2; if ($3 != "") value = value $3; print value; exit }' "$file")
    socket_line=$(awk '/Socket errors:/ { print; exit }' "$file")
    non2xx=$(awk '/Non-2xx or 3xx responses:/ { print $NF; exit }' "$file")
    [[ -n "$non2xx" ]] || non2xx=0

    if [[ "$socket_line" =~ connect[[:space:]]+([0-9]+),[[:space:]]*read[[:space:]]+([0-9]+),[[:space:]]*write[[:space:]]+([0-9]+),[[:space:]]*timeout[[:space:]]+([0-9]+) ]]; then
        connect="${BASH_REMATCH[1]}"
        read_err="${BASH_REMATCH[2]}"
        write_err="${BASH_REMATCH[3]}"
        timeouts="${BASH_REMATCH[4]}"
    fi

    [[ "$qps" =~ ^[0-9]+([.][0-9]+)?$ ]] || return 1
    [[ "$requests" =~ ^[0-9]+$ ]] || return 1
    # A failed/empty wrk run is still parseable.  The caller must reject it as
    # a gate failure, rather than treating parser failure as a missing sample.
    if [[ "$requests" -eq 0 ]]; then
        errors=$((non2xx + connect + read_err + write_err + timeouts))
        printf -v "$result_var" '%s|0|%s|N/A|100.000' "$qps" "$errors"
        return 0
    fi
    [[ -n "$p99_raw" ]] || return 1
    p99_ms=$(qps_normalize_ms "$p99_raw") || return 1
    errors=$((non2xx + connect + read_err + write_err + timeouts))
    error_rate=$(awk -v errors="$errors" -v requests="$requests" 'BEGIN { printf "%.3f", errors * 100 / requests }')
    printf -v "$result_var" '%s|%s|%s|%s|%s' "$qps" "$requests" "$errors" "$p99_ms" "$error_rate"
}

qps_run_pair() {
    local sample="$1"
    local duration="$2"
    local rate="$3"
    local threads="$4"
    local connections="$5"
    local artifact_dir="$6"
    local strict_slo="${7:-false}"
    local host outputs=() pids=()

    for host in "${REMOTE_HOSTS[@]}"; do
        local output="${artifact_dir}/sample-${sample}-${host}.log"
        outputs+=("${host}:${output}")
        REMOTE_HOST="$host" REMOTE_WRK="$QPS_REMOTE_WRK" "$QPS_WRK_RUNNER" "$duration" "$threads" "$connections" "$rate" "$SUT_URL" >"$output" 2>&1 &
        pids+=("$!")
    done
    for host in "${!pids[@]}"; do
        wait "${pids[$host]}" || return 1
    done

    local total_qps=0 total_requests=0 total_errors=0 max_p99=0 entry parsed
    for entry in "${outputs[@]}"; do
        host="${entry%%:*}"
        local output="${entry#*:}"
        qps_parse_wrk_output "$output" parsed || {
            log_error "QPS sample ${sample}: ${host} 输出无法解析 (${output})"
            return 1
        }
        local qps requests errors p99_ms error_rate
        IFS='|' read -r qps requests errors p99_ms error_rate <<< "$parsed"
        if [[ "$requests" -eq 0 ]]; then
            log_error "QPS sample ${sample}: ${host} 无请求完成，拒绝作为有效门禁样本 (${output})"
            return 1
        fi
        total_qps=$(awk -v a="$total_qps" -v b="$qps" 'BEGIN { printf "%.3f", a + b }')
        total_requests=$((total_requests + requests))
        total_errors=$((total_errors + errors))
        max_p99=$(awk -v a="$max_p99" -v b="$p99_ms" 'BEGIN { printf "%.3f", ((a > b) ? a : b) }')
        if [[ "$strict_slo" == true ]]; then
            verify_qps_sample "$qps" "$requests" "$p99_ms" "$error_rate" "$QPS_MIN_PER_HOST" "$QPS_MAX_P99_MS" "$QPS_MAX_ERROR_RATE" || {
                log_error "QPS sample ${sample}: ${host} violates per-generator SLO ($(gate_reason_or invalid_sample))"
                return 1
            }
        fi
        log_info "  sample ${sample} ${host}: ${qps} QPS, p99=${p99_ms}ms, errors=${error_rate}%" >&2
    done
    local aggregate_error_rate
    aggregate_error_rate=$(awk -v errors="$total_errors" -v requests="$total_requests" 'BEGIN { if (requests > 0) printf "%.3f", errors * 100 / requests; else print "100.000" }')
    verify_result_accounting "$total_requests" "$total_errors" "$aggregate_error_rate" || return 1
    printf '%s|%s|%s\n' "$total_qps" "$aggregate_error_rate" "$max_p99"
}

qps_run_probe_stage() {
    local stage="$1"
    local duration="$2"
    local rate="$3"
    local connections="$4"
    local artifact_dir="$5"
    local threads
    local result qps error_rate p99_ms

    threads=$(qps_threads_for_connections "$connections")
    result=$(qps_run_pair "probe-${stage}" "$duration" "$rate" "$threads" "$connections" "$artifact_dir") || return 1
    IFS='|' read -r qps error_rate p99_ms <<< "$result"
    printf 'probe=%s connections=%s threads=%s qps=%s error_rate=%s p99_ms=%s\n' \
        "$stage" "$connections" "$threads" "$qps" "$error_rate" "$p99_ms" | tee -a "${artifact_dir}/summary.tsv" >&2
    printf '%s|%s|%s|%s|%s\n' "$connections" "$threads" "$qps" "$error_rate" "$p99_ms"
}

qps_wait_for_quiescence() {
    local deadline=$((SECONDS + QPS_QUIESCENCE_TIMEOUT)) line live pending
    while (( SECONDS < deadline )); do
        line=$(grep -a 'CONN_LIFECYCLE:' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 || true)
        live=$(printf '%s\n' "$line" | grep -oP '(?<!\w)live=\K[0-9]+' || true)
        pending=$(printf '%s\n' "$line" | grep -oP 'close_pending_gc=\K[0-9]+' || true)
        if [[ "$live" == 0 && "$pending" == 0 ]]; then return 0; fi
        sleep 1
    done
    log_error "QPS sample quiescence timeout: live=${live:-unknown} close_pending_gc=${pending:-unknown}"
    return 1
}

# =============================================================================
# Task 1 回归门禁：空闲后重连交付停滞（idle-reconnect stall）
#
# 背景：2026-09-05 在 10k 全门禁通过后空闲约 6 分钟，再次连接出现
#   「TCP 握手成功但 daemon 不再分配连接（alloc 不变）、App 收不到事件、
#    IDLE_HEARTBEAT rx 累加」的停滞。本门禁定向覆盖该场景。
#
# 流程：预热压测（建立连接状态）→ 空闲 N 秒 → 重连并断言 alloc 增长 + HTTP 200。
# 判定：alloc 前后不变即失败（fail-closed）。
# =============================================================================
run_idle_reconnect() {
    local artifact_dir="/tmp/zlstack-gates/idle-reconnect-$(date +%Y%m%dT%H%M%SZ)"
    mkdir -p "$artifact_dir"
    printf 'started_at=%s\nmode=idle_reconnect\nidle_seconds=%s\nhosts=%s\n' \
        "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$IDLE_RECONNECT_SECONDS" "${REMOTE_HOSTS[*]}" \
        > "${artifact_dir}/run_metadata.txt"

    log_step "Task1 空闲后重连回归（idle=${IDLE_RECONNECT_SECONDS}s）"

    alloc_before() { grep -a 'CONN_LIFECYCLE:' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 | grep -oP 'alloc=\K[0-9]+' || echo 0; }
    local before after code
    before=$(alloc_before)
    log_info "  alloc(before)=${before}"

    # 1. 预热：两台压机各 1000 并发 15s，建立连接状态
    log_info "  预热压测 1000x15s（双机）..."
    local pids=() host
    for host in "${REMOTE_HOSTS[@]}"; do
        ssh $SSH_OPTS "$host" "ulimit -n 131072 2>/dev/null || true; timeout --signal=TERM --kill-after=5s 25s wrk -t4 -c1000 -d15s --timeout 10s --latency http://${SUT_IP}:${SUT_PORT}/ 2>&1 || true" > "${artifact_dir}/warmup_${host}.log" 2>&1 &
        pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" || true; done
    sleep 10

    # 2. 空闲等待
    log_info "  空闲 ${IDLE_RECONNECT_SECONDS}s..."
    sleep "$IDLE_RECONNECT_SECONDS"
    before=$(alloc_before)
    log_info "  alloc(after idle, before reconnect)=${before}"

    # 3. 重连断言
    local ok=true
    for host in "${REMOTE_HOSTS[@]}"; do
        code=$(ssh $SSH_OPTS "$host" "curl -s -o /dev/null -w '%{http_code}' -H 'Connection: close' --connect-timeout 5 --max-time 10 http://${SUT_IP}:${SUT_PORT}/ 2>/dev/null || echo FAIL")
        log_info "  reconnect ${host}: HTTP=${code}"
        if [[ "$code" != "200" ]]; then ok=false; fi
        sleep 2
    done
    sleep 3
    after=$(alloc_before)
    log_info "  alloc(after reconnect)=${after}"

    if [[ "$ok" == "false" ]]; then
        log_error "  重连 HTTP 失败"
        return 1
    fi
    if [[ "$after" -le "$before" ]]; then
        log_error "  重连后 alloc 未增长（before=${before} after=${after}）→ 疑似空闲后交付停滞"
        return 1
    fi
    log_info "  alloc 增长 ${before} → ${after}，空闲重连正常"
    printf 'alloc_before=%s\nalloc_after=%s\n' "$before" "$after" | tee -a "${artifact_dir}/summary.tsv" >&2
    return 0
}

run_qps_regression() {
    local artifact_dir
    mkdir -p "$ARTIFACT_ROOT"
    artifact_dir=$(mktemp -d "${ARTIFACT_ROOT}/qps-XXXXXX")
    local failure_file="${artifact_dir}/failure_reasons.tsv"
    printf 'timestamp\tcategory\tdetail\n' > "$failure_file"
    local qps_rate_per_host="${QPS_RATE_OVERRIDE:-$QPS_RATE_PER_HOST}"
    mkdir -p "$artifact_dir"
    log_step "10k+ QPS 严格回归"
    echo "  Artifacts: ${artifact_dir}"
    printf 'started_at=%s\nmode=qps_regression\nhosts=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${REMOTE_HOSTS[*]}" > "${artifact_dir}/run_metadata.txt"
    verify_af_xdp_runtime_gates || {
        record_gate_failure "$failure_file" "runtime_gate" "$(gate_reason_or invalid_runtime_sample)"
        return 1
    }
    echo "  Contract: ${#REMOTE_HOSTS[@]} hosts x ${qps_rate_per_host} RPS, probe ${#QPS_PROBE_CONNECTIONS[@]} stages + ${QPS_SAMPLES} x ${QPS_DURATION}s confirm"
    echo "  Build: ${BUILD_OPTIMIZE_MODE}; pass: median >= ${QPS_MIN_MEDIAN} QPS, error <= ${QPS_MAX_ERROR_RATE}%, P99 <= ${QPS_MAX_P99_MS}ms"

    [[ -x "$QPS_WRK_RUNNER" ]] || { log_error "缺少 wrk runner: ${QPS_WRK_RUNNER}"; return 1; }
    local host
    for host in "${REMOTE_HOSTS[@]}"; do
        if ! check_ssh "$host" || ! qps_require_generator "$host"; then
            log_error "${host} 缺少支持 -R 和 -L 的 ${QPS_REMOTE_WRK}"
            return 1
        fi
    done
    if ! ip link show "$SUT_IFACE" >/dev/null 2>&1 || ! ip -details link show dev "$SUT_IFACE" 2>/dev/null | grep -q 'prog/xdp'; then
        log_error "${SUT_IFACE} 未检测到已挂载的 XDP 程序"
        return 1
    fi
    if [[ ! -e /sys/fs/bpf/zlstack/xsks_map ]]; then
        log_error "缺少 XSK map: /sys/fs/bpf/zlstack/xsks_map"
        return 1
    fi

    local selected_connections=""
    local selected_threads=""
    local last_good_connections=""
    local last_good_threads=""
    local probe_ceil=""
    local probe_rate=""

    echo "  Probe sweep:"
    for connections in "${QPS_PROBE_CONNECTIONS[@]}"; do
        probe_rate=$(qps_probe_rate_for_connections "$connections" "$qps_rate_per_host")
        if ! result=$(qps_run_probe_stage "$connections" "$QPS_PROBE_DURATION" "$probe_rate" "$connections" "$artifact_dir"); then
            probe_ceil="$connections"
            log_warn "  ${connections} connections 探测失败，停止上探"
            break
        fi

        IFS='|' read -r selected_connections selected_threads qps error_rate p99_ms <<< "$result"
        if ! awk -v actual="$error_rate" -v limit="$QPS_PROBE_MAX_ERROR_RATE" 'BEGIN { exit !(actual <= limit) }' || \
           ! awk -v actual="$p99_ms" -v limit="$QPS_PROBE_MAX_P99_MS" 'BEGIN { exit !(actual <= limit) }'; then
            probe_ceil="$connections"
            log_warn "  ${connections} connections 未满足错误率或 P99，停止上探"
            break
        fi

        last_good_connections="$connections"
        last_good_threads="$selected_threads"
    done

    if [[ -z "$last_good_connections" ]]; then
        log_error "QPS 阶梯探测未找到稳定区间"
        return 1
    fi

    if (( last_good_connections < QPS_MIN_CONNECTIONS_PER_HOST )); then
        log_error "QPS 探测未证明每台发生器至少 ${QPS_MIN_CONNECTIONS_PER_HOST} 并发"
        record_gate_failure "$failure_file" "insufficient_concurrency" "last_good=${last_good_connections},required=${QPS_MIN_CONNECTIONS_PER_HOST}"
        return 1
    fi
    selected_connections="$QPS_CONNECTIONS"
    selected_threads=$(qps_threads_for_connections "$selected_connections")
    (( selected_connections >= QPS_MIN_CONNECTIONS_PER_HOST )) || {
        log_error "固定确认样本并发低于门禁"
        return 1
    }

    echo "  Selected stage: connections=${selected_connections} threads=${selected_threads}"
    [[ -n "$probe_ceil" ]] && echo "  Bottleneck ceiling: first failing stage at ${probe_ceil} connections"

    # 探测阶梯（8→2500 conns 连续压测）会在 daemon 累积大量连接 churn，
    # 直接进入 confirm 会测到退化状态而非稳态容量。先等连接全部回收 +
    # 10s 冷却，再进入 warmup/正式样本。daemon 重启后日志可能刚滚动，
    # 允许短暂追赶窗口（live==0 连续 3 次采样）避免误判。
    local quiet_streak=0
    local quiet_deadline=$((SECONDS + QPS_QUIESCENCE_TIMEOUT + 30))
    while (( SECONDS < quiet_deadline )); do
        local qline
        qline=$(grep -a 'CONN_LIFECYCLE:' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 || true)
        local qlive qpend
        qlive=$(printf '%s\n' "$qline" | grep -oP '(?<!\w)live=\K[0-9]+' || true)
        qpend=$(printf '%s\n' "$qline" | grep -oP 'close_pending_gc=\K[0-9]+' || true)
        if [[ "$qlive" == "0" && "$qpend" == "0" ]]; then
            quiet_streak=$((quiet_streak + 1))
            (( quiet_streak >= 3 )) && break
        else
            quiet_streak=0
        fi
        sleep 1
    done
    if (( quiet_streak < 3 )); then
        record_gate_failure "$failure_file" "pre_confirm_quiescence" "live=${qlive:-unknown} pending=${qpend:-unknown}"
        log_error "confirm 前连接未回收（探测阶梯残留），拒绝进入稳态样本"
        return 1
    fi
    sleep 10

    # Warm caches and connections; this output is retained but excluded from SLOs.
    if ! qps_run_pair warmup 10 "$(($qps_rate_per_host / 10))" "$selected_threads" "$selected_connections" "$artifact_dir" >/dev/null; then
        log_warn "QPS warmup 未产出有效结果，继续正式样本"
    fi

    local qps_samples=() sample result qps error_rate p99_ms
    [[ "$QPS_SAMPLES" =~ ^[1-9][0-9]*$ && "$QPS_SAMPLES" -ge "$QPS_MIN_STEADY_SAMPLES" ]] || {
        record_gate_failure "$failure_file" "insufficient_steady_samples" "samples=${QPS_SAMPLES},required=${QPS_MIN_STEADY_SAMPLES}"
        log_error "QPS 稳态样本数不足，拒绝通过"
        return 1
    }
    for ((sample = 1; sample <= QPS_SAMPLES; sample += 1)); do
        result=$(qps_run_pair "$sample" "$QPS_DURATION" "$qps_rate_per_host" "$selected_threads" "$selected_connections" "$artifact_dir" true) || {
            record_gate_failure "$failure_file" "sample_execution" "sample-${sample}"
            return 1
        }
        IFS='|' read -r qps error_rate p99_ms <<< "$result"
        printf 'sample=%s qps=%s error_rate=%s p99_ms=%s\n' "$sample" "$qps" "$error_rate" "$p99_ms" | tee -a "${artifact_dir}/summary.tsv"
        qps_samples+=("$qps")
        if ! awk -v actual="$error_rate" -v limit="$QPS_MAX_ERROR_RATE" 'BEGIN { exit !(actual <= limit) }' || \
           ! awk -v actual="$p99_ms" -v limit="$QPS_MAX_P99_MS" 'BEGIN { exit !(actual <= limit) }'; then
            log_error "sample ${sample} 未满足错误率或 P99 SLO"
            record_gate_failure "$failure_file" "sample_slo" "sample-${sample}"
            return 1
        fi
        if (( sample < QPS_SAMPLES )) && ! qps_wait_for_quiescence; then
            record_gate_failure "$failure_file" "sample_quiescence" "sample-${sample}"
            return 1
        fi
    done

    verify_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" || {
        record_gate_failure "$failure_file" "post_quiescence_runtime" "$(gate_reason_or invalid_runtime_sample)"
        return 1
    }
    verify_af_xdp_quiescent "$XDP_DIAG_LOG_PATH" || {
        record_gate_failure "$failure_file" "post_quiescence_tx" "$(gate_reason_or invalid_xdp_quiescent_record)"
        return 1
    }
    verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" || {
        record_gate_failure "$failure_file" "post_quiescence_lifecycle" "$(gate_reason_or invalid_lifecycle_sample)"
        return 1
    }

    local median_qps
    median_qps=$(printf '%s\n' "${qps_samples[@]}" | sort -n | awk '
        { values[NR] = $1 }
        END {
            if (NR == 0) exit 1
            if (NR % 2) print values[(NR + 1) / 2]
            else printf "%.3f\n", (values[NR / 2] + values[NR / 2 + 1]) / 2
        }
    ')
    [[ -n "$median_qps" ]] || {
        record_gate_failure "$failure_file" "missing_steady_summary" "median_qps"
        return 1
    }
    echo "median_qps=${median_qps}" | tee -a "${artifact_dir}/summary.tsv"
    if awk -v actual="$median_qps" -v limit="$QPS_MIN_MEDIAN" 'BEGIN { exit !(actual >= limit) }'; then
        log_info "10k+ QPS 回归通过: median ${median_qps} QPS"
        return 0
    fi
    log_error "10k+ QPS 回归失败: median ${median_qps} < ${QPS_MIN_MEDIAN}"
    return 1
}

# ---------- 前置检查 ----------
log_step "前置检查"

# 检查远程主机 SSH 免密
SSH_OK=true
for host in "${REMOTE_HOSTS[@]}"; do
    if check_ssh "$host"; then
        log_info "SSH 免密 → ${host} OK"
    else
        log_error "SSH 免密 → ${host} FAIL（请配置 ssh-keygen + ssh-copy-id）"
        SSH_OK=false
    fi
done

if [[ "$SSH_OK" == "false" ]]; then
    log_error "远程 SSH 前置检查失败，拒绝继续，避免无远端样本误报成功"
    exit 3
fi

# ---------- Step 1: 构建 ----------
if [[ "$DO_BUILD" == "true" ]]; then
    log_step "Step 1/3: 构建"

    echo "  [1/2] Building zlstack..."
    BUILD_OPTIMIZE="-Doptimize=${BUILD_OPTIMIZE_MODE}"
    if ! (cd "$ROOT_DIR" && zig build -Dbackend=af_xdp $BUILD_OPTIMIZE -Dtrace=true 2>&1 | tail -5); then
        log_error "zlstack 构建失败"
        exit 1
    fi
    log_info "zlstack 构建成功"

    echo "  [2/2] Building zlwebserver..."
    if ! (cd "$ZLWEB_DIR" && zig build $BUILD_OPTIMIZE -Denable-zlstack=true -Dhttp3=true -Dtrace=true 2>&1 | tail -5); then
        log_error "zlwebserver 构建失败"
        exit 1
    fi
    log_info "zlwebserver 构建成功"
else
    log_step "Step 1/3: 构建（跳过）"
fi

# ---------- Step 2: 重启服务 ----------
if [[ "$DO_RESTART" == "true" ]]; then
    log_step "Step 2/3: 重启服务"

    echo "  停止旧服务..."
    "$START_SCRIPT" stop 2>&1 | sed 's/^/    /'

    echo "  启动新服务..."
    "$START_SCRIPT" start 2>&1 | sed 's/^/    /'

    echo "  等待服务就绪..."
    if ! wait_for_service; then
        log_error "服务在 30s 内未就绪"
        log_warn "zlstackd 日志尾部:"
        tail -20 /tmp/zlstackd.log 2>/dev/null | sed 's/^/    /'
        log_warn "zlwebserver 日志尾部:"
        tail -20 /tmp/zlwebserver.log 2>/dev/null | sed 's/^/    /'
        exit 2
    fi
    log_info "服务已就绪 (http://${SUT_IP}:${SUT_PORT}/)"
    echo "  验证远端 AF_XDP HTTP 数据面就绪..."
    if ! wait_for_remote_connectivity; then
        log_error "服务进程已启动，但远端 HTTP 数据面在 ${CONNECTIVITY_READY_TIMEOUT}s 内未稳定就绪"
        log_warn "zlstackd 日志尾部:"
        tail -50 /tmp/zlstackd.log 2>/dev/null | sed 's/^/    /'
        log_warn "zlwebserver 日志尾部:"
        tail -50 /tmp/zlwebserver.log 2>/dev/null | sed 's/^/    /'
        exit 3
    fi
else
    log_step "Step 2/3: 重启服务（跳过）"
fi

# ---------- Step 3: 连通性测试 ----------
log_step "Step 3/3: 远程连通性测试"

ALL_PASS=true
for host in "${REMOTE_HOSTS[@]}"; do
    if ! check_ssh "$host"; then
        log_error "  ${host} → SSH 不通，拒绝将双机测试降级为单机"
        ALL_PASS=false
        continue
    fi
    if ! test_host "$host" 5 2; then
        ALL_PASS=false
    fi
done

if [[ "$ALL_PASS" == "false" ]]; then
    # 连通性失败，直接退出（不进入压测）
    log_error "连通性测试失败，跳过压测"
    echo ""
    log_warn "排查建议:"
    echo "  1. 检查 zlstackd 日志:    tail -50 /tmp/zlstackd.log"
    echo "  2. 检查 zlwebserver 日志: tail -50 /tmp/zlwebserver.log"
    echo "  3. 检查 XDP 状态:        ${START_SCRIPT} status"
    echo "  4.  内核态工具失效检查端口监听:         ss -tlnp | grep ${SUT_PORT}"
    echo "  5. 检查 BPF map:         bpftool map show pinned /sys/fs/bpf/zlstack/xsks_map"
    echo ""
    exit 3
fi

# ---------- Step 3.5: Server Counter 性能基线 ----------
log_step "Step 3.5: Server Counter 性能基线 (v6)"
echo "  以下指标直接来自服务端，不依赖 wrk2 校准:"
echo ""

# 读取 zlstack trace 延迟统计
if [[ -f /tmp/zlstack_latency.json ]]; then
    echo "  --- Trace Latency Histogram (zlstackd) ---"
    # 用 python 解析 JSON 并输出关键阶段
    python3 -c '
import json, sys
try:
    with open("/tmp/zlstack_latency.json") as f:
        data = json.load(f)
    lat = data.get("latency_us", {})
    stages = ["handler", "send", "send_prepare", "enqueue_tx", "runtime_flush", "ipc_close", "backend_send"]
    for s in stages:
        if s in lat:
            v = lat[s]
            n = v.get("count", 0)
            if n > 0:
                avg = v.get("avg", 0)
                p99 = v.get("p99", 0)
                mx = v.get("max", 0)
                print("    %-20s: n=%8d  avg=%8.1fus  p99=%8.1fus  max=%8.1fus" % (s, n, avg, p99, mx))
except Exception as e:
    print("    (parse error: %s)" % e)
' 2>/dev/null || echo "    (无法解析 /tmp/zlstack_latency.json)"
else
    echo "    /tmp/zlstack_latency.json 不存在"
fi
echo ""

# 读取 zlstack trace 计数器
if [[ -f /tmp/zlstack_metrics.json ]]; then
    echo "  --- Trace Counters (zlstackd) ---"
    python3 -c '
import json
try:
    with open("/tmp/zlstack_metrics.json") as f:
        data = json.load(f)
    cum = data.get("cumulative", {})
    rates = data.get("rates_per_sec", {})
    keys = ["http_begin", "http_end", "tx_push", "tx_send", "send_attempt", "send_wouldblock", "conn_accept", "conn_close", "poll", "wakeup", "drop"]
    for k in keys:
        c = cum.get(k, 0)
        r = rates.get(k, 0)
        print("    %-20s: total=%10d  rate=%8d/s" % (k, c, r))
except Exception as e:
    print("    (parse error: %s)" % e)
' 2>/dev/null || echo "    (无法解析 /tmp/zlstack_metrics.json)"
else
    echo "    /tmp/zlstack_metrics.json 不存在"
fi
echo ""

# 读取 zlwebserver V6_STAGE 日志
if [[ -f /tmp/zlwebserver.log ]]; then
    echo "  --- V6 Socket Stage Stats (zlwebserver, last entry) ---"
    grep 'V6_STAGE' /tmp/zlwebserver.log 2>/dev/null | tail -1 | sed 's/^/    /' || echo "    (暂无 V6_STAGE 日志)"
    echo "  --- V6 Poll Stats (zlwebserver, last entry) ---"
    grep 'V6_POLL' /tmp/zlwebserver.log 2>/dev/null | tail -1 | sed 's/^/    /' || echo "    (暂无 V6_POLL 日志)"
    echo ""
    echo "  --- IPC Diag (zlwebserver, last entry) ---"
    grep 'IPC_DIAG' /tmp/zlwebserver.log 2>/dev/null | tail -1 | sed 's/^/    /' || echo "    (暂无 IPC_DIAG 日志)"
else
    echo "  /tmp/zlwebserver.log 不存在"
fi
echo ""
log_info "Server Counter 基线已输出（压测后再次查看可对比变化）"
echo ""

# ---------- Step 4: 10k+ QPS 回归（可选）----------
if [[ "$DO_QPS_REGRESSION" == "true" ]]; then
    log_step "Step 4: 10k+ QPS 回归"
    if ! run_qps_regression; then
        log_error "10k+ QPS 回归未达标"
        exit 4
    fi
fi

# ---------- Step 4.5: Task1 空闲后重连回归（可选）----------
if [[ "$DO_IDLE_RECONNECT" == "true" ]]; then
    if ! run_idle_reconnect; then
        echo ""
        log_error "空闲后重连回归未达标（Task 1 停滞复现）"
        log_warn "排查建议:"
        echo "  1. 检查 zlstackd 日志:        tail -100 /tmp/zlstackd.log"
        echo "  2. 检查 zlwebserver 日志:     tail -100 /tmp/zlwebserver.log"
        echo "  3. 检查 accept 管线:          grep -a 'accept_ready\\|APP_RUNTIME_HANDOFF\\|WORKER_PATH_DIAG' /tmp/zlstackd.log /tmp/zlwebserver.log | tail -20"
        echo "  4. 检查 XDP redirect map:     bpftool map dump pinned /sys/fs/bpf/zlstack/xdp_ports"
        exit 4
    fi
fi

# ---------- Step 5: 极限压测（可选）----------
if [[ "$DO_STRESS" == "true" ]]; then
    log_step "Step 5: 极限压测"

    if ! run_stress_test; then
        echo ""
        log_error "极限压测未达标"
        echo ""
        log_warn "排查建议:"
        echo "  1. 检查 zlstackd 日志:        tail -100 /tmp/zlstackd.log"
        echo "  2. 检查 zlwebserver 日志:     tail -100 /tmp/zlwebserver.log"
        echo "  3. 检查 NIC 统计:            ethtool -S ${SUT_IFACE} | grep -i xdp"
        echo "  4. 检查 NIC 队列:            ethtool -l ${SUT_IFACE}"
        echo "  5. 检查大页内存:             cat /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages"
        echo "  6. 检查 CPU/内存:            top -b -n1 | head -20"
        echo "  7. 监控数据:                  cat ${MONITOR_FILE}"
        echo ""
        # 清理监控文件
        [[ -f "$MONITOR_FILE" ]] && rm -f "$MONITOR_FILE"
        exit 4
    fi

    # 清理监控文件
    [[ -f "$MONITOR_FILE" ]] && rm -f "$MONITOR_FILE"
fi

# ---------- 汇总 ----------
echo ""
log_step "测试结果汇总"

if [[ "$ALL_PASS" == "true" ]]; then
    log_info "所有连通性测试通过 ✓"
    echo ""
    echo "  SUT:        ${SUT_IP}:${SUT_PORT}"
    echo "  远程主机:   ${REMOTE_HOSTS[*]}"
    if [[ "$DO_STRESS" == "true" ]]; then
        echo "  压测级别:   ${STRESS_LEVEL} (${STRESS_DESC})"
        tools_final=""
        for h in "${REMOTE_HOSTS[@]}"; do
            tools_final="${tools_final}${h}:${HOST_TOOLS[$h]:-?} "
        done
        echo "  压测工具:   ${tools_final}"
    fi
    echo ""
    exit 0
else
    log_error "部分连通性测试失败 ✗"
    echo ""
    log_warn "排查建议:"
    echo "  1. 检查 zlstackd 日志:    tail -50 /tmp/zlstackd.log"
    echo "  2. 检查 zlwebserver 日志: tail -50 /tmp/zlwebserver.log"
    echo "  3. 检查 XDP 状态:        ${START_SCRIPT} status"
    echo "  4. 内核态工具失效检查端口监听:         ss -tlnp | grep ${SUT_PORT}"
    echo "  5. 检查 BPF map:         bpftool map show pinned /sys/fs/bpf/zlstack/xsks_map"
    echo ""
    exit 3
fi
