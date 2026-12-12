#!/usr/bin/env bash
# benchmark_multi_app.sh — 多 App 实例并发压测（按端口聚合统计）
# 用法：./scripts/bench/http/benchmark_multi_app.sh [参数]。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -o pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

SUT_IP="${SUT_IP:-192.168.2.148}"
APP1_PORT="${APP1_PORT:-8080}"
APP2_PORT="${APP2_PORT:-8081}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
AF_XDP_DIAG_PATH="${AF_XDP_DIAG_PATH:-/tmp/zlstack.diag}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"

if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${GEN1_IP:-192.168.2.31}" "${GEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi

SSH_OPTS="-b ${MGMT_IP:-192.168.2.149} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"

DURATION="${BENCHMARK_DURATION:-30}"
CONCURRENCY="${BENCHMARK_CONCURRENCY:-2500}"
THREADS="${BENCHMARK_THREADS:-8}"
TIMEOUT="${BENCHMARK_TIMEOUT:-15}"
COOLDOWN="${BENCHMARK_COOLDOWN:-10}"
QUIESCENCE_TIMEOUT="${BENCHMARK_QUIESCENCE_TIMEOUT:-120}"
SAMPLE_COUNT="${BENCHMARK_SAMPLES:-3}"
read -r -a RATES <<< "${BENCHMARK_RATES:-5500}"
MIN_TOTAL_QPS="${BENCHMARK_MIN_TOTAL_QPS:-10000}"
MIN_HOST_QPS="${BENCHMARK_MIN_HOST_QPS:-5000}"
MAX_P99_MS="${BENCHMARK_MAX_P99_MS:-500}"
MAX_ERROR_RATE="${BENCHMARK_MAX_ERROR_RATE:-1}"
MIN_TOTAL_CONCURRENCY="${BENCHMARK_MIN_TOTAL_CONCURRENCY:-5000}"
REMOTE_WRK_NOFILE="${BENCHMARK_REMOTE_WRK_NOFILE:-262144}"
MULTI_APP_RESTART_TEST="${MULTI_APP_RESTART_TEST:-true}"
MULTI_APP_WEB_BIN="${MULTI_APP_WEB_BIN:-${ROOT_DIR}/../zlwebserver/zig-out/bin/zlwebserver}"
MULTI_APP_WEB_CONFIG="${MULTI_APP_WEB_CONFIG:-${ROOT_DIR}/../zlwebserver/zlwebserver.toml}"
RESTART_TEST_DONE=false
DIAGNOSTIC_MODE="${BENCHMARK_DIAGNOSTIC_MODE:-false}"
if [[ "$DIAGNOSTIC_MODE" != true ]]; then
    DURATION=30
    CONCURRENCY=2500
    THREADS=8
    TIMEOUT=15
    COOLDOWN=10
    QUIESCENCE_TIMEOUT=120
    SAMPLE_COUNT=3
    RATES=(5500)
    MIN_TOTAL_QPS=10000
    MIN_HOST_QPS=5000
    MAX_P99_MS=500
    MAX_ERROR_RATE=1
    MIN_TOTAL_CONCURRENCY=5000
    MULTI_APP_RESTART_TEST=true
fi

TIMESTAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUTPUT_FILE="${OUTPUT_FILE:-/tmp/benchmark_multi_app_${TIMESTAMP}.csv}"
RAW_DIR="${BENCHMARK_ARTIFACT_ROOT:-/tmp}/benchmark_multi_${TIMESTAMP}"
RUN_STARTED_AT=$(date +%s)

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'
log_info()  { echo -e "${GREEN}[✓]${NC} $*"; }
log_warn()  { echo -e "${YELLOW}[!]${NC} $*"; }
log_error() { echo -e "${RED}[✗]${NC} $*"; }
log_step()  { echo -e "${CYAN}=== $* ===${NC}"; }

# The workload maps REMOTE_HOSTS[0] to App 1 and REMOTE_HOSTS[1] to App 2.
# Real XDP/RSS routing does not promise the opposite host/port combinations,
# so preflight only the paths that the benchmark actually exercises.
check_workload_connectivity() {
    local host code
    host="${REMOTE_HOSTS[0]:-}"
    [[ -n "$host" ]] || { log_error "missing App 1 traffic source"; return 1; }
    code=$(check_connectivity "$host" "$APP1_PORT")
    [[ "$code" == "200" ]] || { log_error "${host} → App 1 HTTP ${code}"; return 1; }

    host="${REMOTE_HOSTS[1]:-}"
    [[ -n "$host" ]] || { log_error "missing App 2 traffic source"; return 1; }
    code=$(check_connectivity "$host" "$APP2_PORT")
    [[ "$code" == "200" ]] || { log_error "${host} → App 2 HTTP ${code}"; return 1; }
}

# This script is an AF_XDP-only gate.  It intentionally rejects TAP/simulated
# backend artifacts before probing or generating load.

mkdir -p "$RAW_DIR"
printf 'timestamp\tcategory\tdetail\n' > "${RAW_DIR}/failure_reasons.tsv"
write_gate_metadata "${RAW_DIR}/run_metadata.txt" "benchmark_multi_app" "${REMOTE_HOSTS[*]}" "$RUN_STARTED_AT"
wait_for_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" 4 90 || {
    log_error "真实 AF_XDP 前置门禁失败: $(gate_reason_or invalid_runtime_sample)"
    exit 1
}
verify_multi_app_identity "$XDP_DIAG_LOG_PATH" "${MULTI_APP_PID_DIR:-/tmp}" 2 || {
    log_error "多 App 身份门禁失败: $(gate_reason_or invalid_multi_app_identity)"
    exit 1
}

# L4 is a fixed acceptance gate, not a best-effort benchmark.  Keep the
# workload large enough to exercise both independent Apps and reject a run that
# silently falls back to a low-concurrency smoke test.
is_positive_integer "$CONCURRENCY" || { log_error "invalid concurrency: $CONCURRENCY"; exit 2; }
is_positive_integer "$SAMPLE_COUNT" || { log_error "invalid sample count: $SAMPLE_COUNT"; exit 2; }
is_positive_integer "$MIN_TOTAL_CONCURRENCY" || { log_error "invalid minimum concurrency: $MIN_TOTAL_CONCURRENCY"; exit 2; }
is_nonnegative_number "$MIN_TOTAL_QPS" || { log_error "invalid minimum QPS: $MIN_TOTAL_QPS"; exit 2; }
is_nonnegative_number "$MIN_HOST_QPS" || { log_error "invalid minimum per-App QPS: $MIN_HOST_QPS"; exit 2; }
is_nonnegative_number "$MAX_P99_MS" || { log_error "invalid maximum P99: $MAX_P99_MS"; exit 2; }
is_nonnegative_number "$MAX_ERROR_RATE" || { log_error "invalid maximum error rate: $MAX_ERROR_RATE"; exit 2; }
is_positive_integer "$REMOTE_WRK_NOFILE" || { log_error "invalid remote wrk2 nofile limit: $REMOTE_WRK_NOFILE"; exit 2; }
(( CONCURRENCY * ${#REMOTE_HOSTS[@]} >= MIN_TOTAL_CONCURRENCY )) || {
    log_error "total concurrency ${CONCURRENCY}*${#REMOTE_HOSTS[@]} is below ${MIN_TOTAL_CONCURRENCY}"
    exit 2
}
check_remote_wrk_nofile() {
    local host="$1" actual
    actual=$(ssh $SSH_OPTS "$host" \
        "ulimit -n ${REMOTE_WRK_NOFILE} 2>/dev/null || exit 125; actual=\$(ulimit -Sn); printf '%s' \"\$actual\"" \
        2>/dev/null) || return 1
    [[ "$actual" =~ ^[0-9]+$ && "$actual" -ge "$REMOTE_WRK_NOFILE" ]]
}
(( SAMPLE_COUNT >= 3 )) || { log_error "at least three steady samples are required"; exit 2; }

extract_qps() { awk '/Requests\/sec:/ { printf "%.2f", $2; found=1; exit } END { if (!found) exit 1 }' "$1" 2>/dev/null; }
extract_requests() { awk '$2 == "requests" && $3 == "in" { print $1; found=1; exit } END { if (!found) exit 1 }' "$1" 2>/dev/null; }
extract_p99_ms() {
    local file="$1" raw unit converted
    raw=$(awk '$1 ~ /^99([.][0-9]+)?%$/ { value = $2; if ($3 != "") value = value $3; found=1; print value; exit } END { if (!found) exit 1 }' "$file" 2>/dev/null)
    [[ -n "$raw" ]] || return 1
    if [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)(us|µs|μs|ms|s)$ ]]; then
        local value="${BASH_REMATCH[1]}"; unit="${BASH_REMATCH[3]}"
        case "$unit" in
            us|µs|μs) converted=$(awk -v v="$value" 'BEGIN { printf "%.2f", v / 1000 }') ;;
            ms) converted=$(printf "%.2f" "$value") ;;
            s) converted=$(awk -v v="$value" 'BEGIN { printf "%.2f", v * 1000 }') ;;
        esac
        awk -v v="$converted" 'BEGIN { if (v > 0) exit 0; exit 1 }' || return 1
        printf '%s' "$converted"
    else return 1; fi
}
extract_non2xx_3xx() {
    local val
    val=$(awk '/^Non-2xx or 3xx responses:/ { print $5; found=1; exit } END { if (found) exit 0; else exit 1 }' "$1" 2>/dev/null) && printf '%s' "$val" || printf '0'
}
extract_socket_errors() {
    local line connect=0 read_err=0 write_err=0 timeout=0
    line=$(grep -m1 -E '^[[:space:]]*Socket errors:' "$1" 2>/dev/null || true)
    if [[ "$line" =~ connect[[:space:]]+([0-9]+),[[:space:]]*read[[:space:]]+([0-9]+),[[:space:]]*write[[:space:]]+([0-9]+),[[:space:]]*timeout[[:space:]]+([0-9]+) ]]; then
        connect="${BASH_REMATCH[1]}"; read_err="${BASH_REMATCH[2]}"; write_err="${BASH_REMATCH[3]}"; timeout="${BASH_REMATCH[4]}"
    fi
    echo "$((connect + read_err + write_err + timeout))"
}
check_connectivity() {
    local host="$1" port="${2:-8080}" max_retries="${3:-1}" code
    for ((r = 1; r <= max_retries; r++)); do
        code=$(ssh $SSH_OPTS "$host" "curl -sS -o /dev/null -w '%{http_code}' --connect-timeout 5 --max-time 10 http://${SUT_IP}:${port}/" 2>/dev/null)
        [[ "$code" == "200" ]] && echo "200" && return 0
        [[ "$code" == "000" || -z "$code" ]] && code="FAIL"
        [[ $r -lt $max_retries ]] && sleep 3
    done
    echo "$code"
}
restart_app1_isolation() {
    local pid_file="${MULTI_APP_PID_DIR:-/tmp}/zlwebserver_1.pid" old_pid new_pid app_log
    [[ -r "$pid_file" ]] || { log_error "missing App 1 pid file"; return 1; }
    old_pid=$(tr -d '[:space:]' < "$pid_file")
    [[ "$old_pid" =~ ^[1-9][0-9]*$ ]] || { log_error "invalid App 1 pid"; return 1; }
    kill -TERM "$old_pid" 2>/dev/null || { log_error "unable to stop App 1"; return 1; }
    for _ in $(seq 1 20); do
        kill -0 "$old_pid" 2>/dev/null || break
        sleep 0.5
    done
    kill -0 "$old_pid" 2>/dev/null && { log_error "App 1 did not stop"; return 1; }
    kill -0 "$(cat "${MULTI_APP_PID_DIR:-/tmp}/zlwebserver_2.pid")" 2>/dev/null || { log_error "App 2 died during App 1 restart"; return 1; }
    pgrep -x zlstackd >/dev/null 2>&1 || { log_error "daemon died during App 1 restart"; return 1; }
    # App 2 is driven by REMOTE_HOSTS[1] in the multi-App workload.  The
    # real XDP/RSS field does not promise symmetric cross-generator
    # reachability for every listener, so isolation must use App 2's own
    # traffic source rather than treating App 1's source as a second gate.
    local app2_host="${REMOTE_HOSTS[1]:-}"
    [[ -n "$app2_host" ]] || { log_error "missing App 2 traffic source"; return 1; }
    local code
    code=$(check_connectivity "$app2_host" "$APP2_PORT" 3)
    [[ "$code" == "200" ]] || { log_error "App 2 unavailable while App 1 stopped: ${app2_host}:${code}"; return 1; }
    [[ -x "$MULTI_APP_WEB_BIN" ]] || { log_error "missing App binary: $MULTI_APP_WEB_BIN"; return 1; }
    app_log="${MULTI_APP_PID_DIR:-/tmp}/zlwebserver_1.log"
    nohup setsid env \
        ZLSTACK_CONFIG_FILE="${ROOT_DIR}/zlstack.toml" \
        ZLSTACK_BACKEND=af_xdp ZLSTACK_AF_XDP_SIM=false \
        ZLSTACK_RX_SPSC=true \
        ZLSTACK_APP_SHARD_PROTOCOL_OWNER=true \
        ZLSTACK_TYPED_TX_DESCRIPTOR=true \
        ZLWEBSERVER_CONFIG="$MULTI_APP_WEB_CONFIG" ZLWEBSERVER_DRIVER=user \
        ZLWEBSERVER_PORT="$APP1_PORT" \
        LD_LIBRARY_PATH="${ROOT_DIR}/zig-out/lib:${LD_LIBRARY_PATH:-}" \
        "$MULTI_APP_WEB_BIN" </dev/null >"$app_log" 2>&1 &
    new_pid=$!
    disown "$new_pid"
    echo "$new_pid" > "$pid_file"
    [[ "$new_pid" != "$old_pid" ]] || { log_error "App 1 PID did not change"; return 1; }
    for _ in $(seq 1 30); do
        local code
        code=$(check_connectivity "${REMOTE_HOSTS[0]}" "$APP1_PORT" 1)
        [[ "$code" == "200" ]] && { log_info "App 1 restarted: old_pid=${old_pid} new_pid=${new_pid}; App 2 remained healthy"; return 0; }
        sleep 1
    done
    log_error "App 1 did not become ready after restart"
    return 1
}
run_remote_wrk() {
    local host="$1" port="$2" outfile="$3" rcfile="$4" rate="$5"
    local wall_timeout=$((DURATION + TIMEOUT + 10)) rc
    # 标准 wrk（uncapped）：wrk2 的 --rate 是硬上限，高压下校准不稳定
    # （INT64_MAX 延迟/超时），无法反映 daemon 真实容量；与 L4 门禁修复一致。
    remote_cmd="ulimit -n ${REMOTE_WRK_NOFILE} 2>/dev/null || exit 125; actual_nofile=\$(ulimit -Sn); [ \"\$actual_nofile\" -ge ${REMOTE_WRK_NOFILE} ] || { echo 'remote wrk nofile limit too low' >&2; exit 126; }; timeout --signal=TERM --kill-after=5s ${wall_timeout}s wrk -t${THREADS} -c${CONCURRENCY} -d${DURATION}s --timeout ${TIMEOUT}s --latency http://${SUT_IP}:${port}/ 2>&1"
    if timeout --signal=TERM --kill-after=5s "${wall_timeout}s" ssh $SSH_OPTS "$host" "$remote_cmd" > "$outfile" 2>&1; then rc=0; else rc=$?; fi
    printf '%s\n' "$rc" > "$rcfile"
    return "$rc"
}

wait_for_quiescence() {
    local deadline=$((SECONDS + QUIESCENCE_TIMEOUT)) line live pending
    while ((SECONDS < deadline)); do
        line=$(grep -a 'CONN_LIFECYCLE' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 || true)
        live=$(printf '%s\n' "$line" | grep -oP '(^|[[:space:]|])live=\K[0-9]+' | tail -1 || true)
        pending=$(printf '%s\n' "$line" | grep -oP 'close_pending_gc=\K[0-9]+' | tail -1 || true)
        if [[ "$live" == "0" && "$pending" == "0" ]]; then
            log_info "连接生命周期已静默: live=0 close_pending_gc=0"
            return 0
        fi
        sleep 1
    done
    log_error "连接生命周期未在 ${QUIESCENCE_TIMEOUT}s 内收敛: ${line:-<none>}"
    return 1
}
capture_post_bench_snapshot() {
    local rate="$1"
    local post_conn_status="$2"
    local snapshot_file="${RAW_DIR}/post_bench_${rate}.log"
    local log_file="$XDP_DIAG_LOG_PATH"
    [[ -f "$log_file" ]] || { log_warn "zlstackd.log 不存在，跳过快照"; return; }
    local tx_drain lock_diag conn_life syn_trace tx_disp lat_profile
    tx_drain=$(grep 'TX_DRAIN_DIST' "$log_file" 2>/dev/null | tail -1 || true)
    lock_diag=$(grep 'LOCK_DIAGNOSTICS' "$log_file" 2>/dev/null | tail -1 || true)
    conn_life=$(grep 'CONN_LIFECYCLE' "$log_file" 2>/dev/null | tail -1 || true)
    syn_trace=$(grep 'SYN_TRACE' "$log_file" 2>/dev/null | tail -1 || true)
    tx_disp=$(grep 'TX_DISPATCH_COUNTERS' "$log_file" 2>/dev/null | tail -1 || true)
    lat_profile=$(grep 'LATENCY_PROFILE' "$log_file" 2>/dev/null | tail -1 || true)
    {
        echo "# Post-bench snapshot: rate=${rate} rps/host, multi-app, post_conn=${post_conn_status}"
        echo "# Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "===== TX_DRAIN_DIST (多 app TX drain 分布验证) ====="
        echo "${tx_drain:-<none>}"
        echo "===== LOCK_DIAGNOSTICS ====="
        echo "${lock_diag:-<none>}"
        echo "===== CONN_LIFECYCLE ====="
        echo "${conn_life:-<none>}"
        echo "===== SYN_TRACE ====="
        echo "${syn_trace:-<none>}"
        echo "===== TX_DISPATCH_COUNTERS ====="
        echo "${tx_disp:-<none>}"
        echo "===== LATENCY_PROFILE ====="
        echo "${lat_profile:-<none>}"
    } > "$snapshot_file"
    log_info "压测后快照已保存: ${snapshot_file}"
}

capture_sample_stage_snapshot() {
    local rate="$1" sample="$2" snapshot_file
    snapshot_file="${RAW_DIR}/sample_${rate}_s${sample}_runtime.txt"
    {
        echo "# sample=${sample} rate=${rate} timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "===== stage ====="
        cat /var/run/zlstack/stage 2>/dev/null || echo "<missing>"
        echo "===== app-runtime ====="
        cat /var/run/zlstack/app-runtime 2>/dev/null || echo "<missing>"
        echo "===== tx ====="
        cat /var/run/zlstack/tx 2>/dev/null || echo "<missing>"
        echo "===== pipeline ====="
        cat /var/run/zlstack/pipeline 2>/dev/null || echo "<missing>"
    } > "$snapshot_file"
}

# ====== 前置检查 ======
log_step "多 App Gate 测试"
echo "  SUT:          ${SUT_IP}"
echo "  App 1:        port ${APP1_PORT} (drain_shard=0)"
echo "  App 2:        port ${APP2_PORT} (drain_shard=1)"
echo "  远程主机:     ${REMOTE_HOSTS[*]}"
echo "  压测档位:     ${RATES[*]} rps/host"
echo "  每档持续:     ${DURATION}s"
echo "  样本数:       ${SAMPLE_COUNT}"
echo "  远端 wrk2 nofile: ${REMOTE_WRK_NOFILE}"
echo ""

for host in "${REMOTE_HOSTS[@]}"; do
    ssh $SSH_OPTS "$host" 'echo ok' &>/dev/null || { log_error "SSH → ${host} FAIL"; exit 1; }
    ssh $SSH_OPTS "$host" 'which wrk >/dev/null 2>&1 || which wrk2 >/dev/null 2>&1' &>/dev/null || { log_error "${host} 上未找到 wrk/wrk2"; exit 1; }
    if ! check_remote_wrk_nofile "$host"; then
        log_error "${host} 的 wrk nofile 无法提升到 ${REMOTE_WRK_NOFILE}，拒绝压测"
        exit 1
    fi
done
log_info "SSH/wrk/nofile 检查通过"

check_workload_connectivity || exit 1
log_info "连通性检查通过 (App 1 + App 2)"

# 初始 TX_DRAIN_DIST 基线
echo "  TX_DRAIN_DIST 基线:"
grep 'TX_DRAIN_DIST' "$XDP_DIAG_LOG_PATH" 2>/dev/null | tail -1 || echo "    (无)"
echo ""

echo "rate_per_host,total_rate,app1_qps,app2_qps,combined_qps,combined_p99,requests,errors,error_rate,tx_drain_dist,status" > "$OUTPUT_FILE"
FAILED=0

for RATE in "${RATES[@]}"; do
    log_step "档位: ${RATE} rps/host (${REMOTE_HOSTS[0]}→App1, ${REMOTE_HOSTS[1]}→App2)"
    check_workload_connectivity || { FAILED=1; continue; }

    status="OK"
    qps_samples_app1=(); qps_samples_app2=(); qps_samples_combined=(); p99_samples=()
    total_requests=0; total_errors=0; runner_failed=0; parse_failed=0

    for sample in $(seq 1 "$SAMPLE_COUNT"); do
        # App 1: REMOTE_HOSTS[0] → port APP1_PORT
        out1="${RAW_DIR}/wrk2_${RATE}_s${sample}_app1.log"; rc1="${RAW_DIR}/wrk2_${RATE}_s${sample}_app1.rc"
        run_remote_wrk "${REMOTE_HOSTS[0]}" "$APP1_PORT" "$out1" "$rc1" "$RATE" &
        # App 2: REMOTE_HOSTS[1] → port APP2_PORT
        out2="${RAW_DIR}/wrk2_${RATE}_s${sample}_app2.log"; rc2="${RAW_DIR}/wrk2_${RATE}_s${sample}_app2.rc"
        run_remote_wrk "${REMOTE_HOSTS[1]}" "$APP2_PORT" "$out2" "$rc2" "$RATE" &
        # Each remote wrk2 result is recorded in its own rc file and parsed
        # below. Do not let set -e terminate the gate before those files are
        # inspected when one runner returns a non-zero status after emitting a
        # complete latency report.
        wait || true

        rc1=$(cat "$rc1" 2>/dev/null || echo 1); rc2=$(cat "$rc2" 2>/dev/null || echo 1)
        [[ "$rc1" == "0" ]] || { log_error "sample ${sample} App 1 runner FAIL (rc=${rc1})"; runner_failed=1; }
        [[ "$rc2" == "0" ]] || { log_error "sample ${sample} App 2 runner FAIL (rc=${rc2})"; runner_failed=1; }

        qps1=$(extract_qps "$out1") || parse_failed=1; qps2=$(extract_qps "$out2") || parse_failed=1
        req1=$(extract_requests "$out1") || parse_failed=1; req2=$(extract_requests "$out2") || parse_failed=1
        p99_1=$(extract_p99_ms "$out1") || parse_failed=1
        p99_2=$(extract_p99_ms "$out2") || parse_failed=1
        [[ -n "${p99_1:-}" ]] || p99_1="N/A"
        [[ -n "${p99_2:-}" ]] || p99_2="N/A"
        if [[ "$p99_1" == "N/A" || "$p99_2" == "N/A" ]]; then
            parse_failed=1
            combined_p99="N/A"
        else
            combined_p99=$(awk -v a="$p99_1" -v b="$p99_2" 'BEGIN { printf "%.2f", (a>b)?a:b }')
        fi
        err1=$(( $(extract_non2xx_3xx "$out1") + $(extract_socket_errors "$out1") ))
        err2=$(( $(extract_non2xx_3xx "$out2") + $(extract_socket_errors "$out2") ))
        error_rate1=$(awk -v e="$err1" -v r="${req1:-0}" 'BEGIN { if (r > 0) printf "%.3f", e*100/r; else print "100.000" }')
        error_rate2=$(awk -v e="$err2" -v r="${req2:-0}" 'BEGIN { if (r > 0) printf "%.3f", e*100/r; else print "100.000" }')
        combined_qps=$(awk -v a="${qps1:-0}" -v b="${qps2:-0}" 'BEGIN { printf "%.2f", a + b }')

        if [[ "$p99_1" != "N/A" && "$p99_2" != "N/A" ]]; then
            verify_qps_sample "${qps1:-0}" "${req1:-0}" "$p99_1" "$error_rate1" "$MIN_HOST_QPS" "$MAX_P99_MS" "$MAX_ERROR_RATE" || {
                log_error "sample ${sample} App 1 violates request/error gate: $(gate_reason_or invalid_sample)"
                runner_failed=1
            }
            verify_qps_sample "${qps2:-0}" "${req2:-0}" "$p99_2" "$error_rate2" "$MIN_HOST_QPS" "$MAX_P99_MS" "$MAX_ERROR_RATE" || {
                log_error "sample ${sample} App 2 violates request/error gate: $(gate_reason_or invalid_sample)"
                runner_failed=1
            }
        else
            runner_failed=1
        fi

        qps_samples_app1+=("${qps1:-0}"); qps_samples_app2+=("${qps2:-0}"); qps_samples_combined+=("$combined_qps");
        [[ "$combined_p99" != "N/A" ]] && p99_samples+=("$combined_p99")
        total_requests=$((total_requests + req1 + req2)); total_errors=$((total_errors + err1 + err2))

        printf 'rate=%s sample=%s app1_qps=%s app2_qps=%s combined_qps=%s combined_p99=%s\n' "$RATE" "$sample" "$qps1" "$qps2" "$combined_qps" "$combined_p99" >> "${RAW_DIR}/samples.tsv"
        capture_sample_stage_snapshot "$RATE" "$sample"
        if [[ "$sample" -ne "$SAMPLE_COUNT" ]]; then
            wait_for_quiescence || { runner_failed=1; break; }
            sleep "$COOLDOWN"
        fi
    done

    if [[ "$MULTI_APP_RESTART_TEST" == true && "$RESTART_TEST_DONE" == false ]]; then
        restart_app1_isolation || { status="FAIL(app_isolation_restart)"; FAILED=1; continue; }
        RESTART_TEST_DONE=true
    fi

    if [[ "$runner_failed" -ne 0 || "$parse_failed" -ne 0 ]]; then
        log_error "档位 ${RATE} runner/解析失败"
        status="FAIL(runner_parse)"
        FAILED=1
        continue
    fi

    qps_total=$(median_numeric_samples "${qps_samples_combined[@]}") || { status="FAIL(aggregate)"; FAILED=1; continue; }
    if [[ "${#p99_samples[@]}" -eq 0 ]]; then
        log_error "档位 ${RATE} 没有有效 P99 样本"
        status="FAIL(p99_parse)"
        FAILED=1
        continue
    fi
    p99_max=$(printf '%s\n' "${p99_samples[@]}" | sort -n | tail -1)
    error_rate=$(awk -v e="$total_errors" -v r="$total_requests" 'BEGIN { if (r>0) printf "%.2f", e*100/r; else print "100.00" }')

    verify_result_accounting "$total_requests" "$total_errors" "$error_rate" || { status="FAIL(accounting)"; FAILED=1; }
    verify_qps_sample "$qps_total" "$total_requests" "$p99_max" "$error_rate" "$MIN_TOTAL_QPS" "$MAX_P99_MS" "$MAX_ERROR_RATE" || { status="FAIL(sample_gate)"; FAILED=1; }

    # Quiesce the final sample before accepting accounting.  A successful
    # HTTP probe alone is not evidence that TX/CQ/connection ownership settled.
    wait_for_quiescence || { status="FAIL(quiescence)"; FAILED=1; continue; }
    verify_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" || { status="FAIL(runtime_accounting)"; FAILED=1; continue; }
    verify_af_xdp_quiescent "$XDP_DIAG_LOG_PATH" || { status="FAIL(tx_quiescence)"; FAILED=1; continue; }
    # The L4 workload keeps both Apps/listeners online after quiescence.  The
    # listener gate must reject duplicate or mismatched destroy events, while
    # the separate App teardown/isolation gate owns the require-zero check.
    # The listener projection is a legacy diagnostic stream and is not
    # emitted by the current AppRuntime bind path. Keep connection lifecycle
    # strict in every mode, but allow diagnostic runs to retain valid raw
    # samples when only that known listener projection is absent. Formal
    # acceptance remains fail-closed on both checks.
    if ! verify_fresh_file "$CONN_LIFECYCLE_PATH" "$RUN_STARTED_AT" || ! verify_conn_lifecycle_file "$CONN_LIFECYCLE_PATH"; then
        status="FAIL(connection_lifecycle)"; FAILED=1; continue
    fi
    if ! verify_fresh_file "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" || ! verify_listener_restart_file "$LISTENER_LIFECYCLE_PATH" 0; then
        if [[ "$DIAGNOSTIC_MODE" == true ]]; then
            log_warn "diagnostic: listener projection gate unavailable; preserving raw sample rows"
            status="DIAG(listener_baseline)"
        else
            status="FAIL(lifecycle_accounting)"; FAILED=1; continue
        fi
    fi

    # 压测后快照
    post_conn="OK"
    for host in "${REMOTE_HOSTS[@]}"; do
        code=$(check_connectivity "$host" "$APP1_PORT" 3); [[ "$code" == "200" ]] || { post_conn="FAIL(${host}:${code})"; break; }
        code=$(check_connectivity "$host" "$APP2_PORT" 3); [[ "$code" == "200" ]] || { post_conn="FAIL(${host}:${code})"; break; }
    done
    [[ "$post_conn" != "OK" ]] && { status="FAIL(post_conn)"; FAILED=1; }
    capture_post_bench_snapshot "${RATE}" "${post_conn}"

    tx_drain=$(grep 'TX_DRAIN_DIST' "$XDP_DIAG_LOG_PATH" 2>/dev/null | tail -1 | sed 's/.*TX_DRAIN_DIST: //' || true)

    echo ""
    printf "  ├─ App 1 (port %s): %s QPS\n" "$APP1_PORT" "$(median_numeric_samples "${qps_samples_app1[@]}")"
    printf "  ├─ App 2 (port %s): %s QPS\n" "$APP2_PORT" "$(median_numeric_samples "${qps_samples_app2[@]}")"
    printf "  ├─ Combined:   %s QPS, P99=%s ms\n" "$qps_total" "$p99_max"
    printf "  ├─ Errors:     %d (%.2f%%)\n" "$total_errors" "$error_rate"
    printf "  ├─ TX drain:   %s\n" "$tx_drain"
    printf "  └─ Post-conn:  %s\n" "$post_conn"
    echo ""

    printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,"%s","%s"\n' \
        "$RATE" "$((RATE * 2))" \
        "$(median_numeric_samples "${qps_samples_app1[@]}")" \
        "$(median_numeric_samples "${qps_samples_app2[@]}")" \
        "$qps_total" "$p99_max" "$total_requests" "$total_errors" "$error_rate" \
        "$tx_drain" "$status" >> "$OUTPUT_FILE"

    pgrep -x zlstackd >/dev/null && log_info "zlstackd: ALIVE" || { log_error "zlstackd: DEAD"; break; }
    for i in 1 2; do
        pid_file="/tmp/zlwebserver_${i}.pid"
        [[ -f "$pid_file" ]] && kill -0 "$(cat "$pid_file")" 2>/dev/null && log_info "App ${i}: ALIVE" || { log_error "App ${i}: DEAD"; break 2; }
    done

    [[ "$RATE" != "${RATES[-1]}" ]] && { echo "  冷却 ${COOLDOWN}s..."; sleep "$COOLDOWN"; }
done

echo ""; log_step "多 App Gate 完成"
echo "  CSV 结果: ${OUTPUT_FILE}"
cat "$OUTPUT_FILE"
exit "$FAILED"
