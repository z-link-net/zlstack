#!/usr/bin/env bash
# =============================================================================
# nightly_soak.sh — ZLStack 夜间长稳阶梯压测执行器
#
# 4 小时阶梯压测（5k → 10k → 20k → 50k），每档持续 1 小时。
# 每分钟采集 QPS / P99 / 错误率 / CPU / 内存到 soak_YYYYMMDD.json。
# 产物供 regression_gate.sh 进行基线对比门禁裁决。
#
# 用法：
#   ./scripts/soak/nightly_soak.sh                           # 默认 4h 阶梯
#   ./scripts/soak/nightly_soak.sh --output /tmp/soak        # 指定输出目录
#   ./scripts/soak/nightly_soak.sh --dry-run                 # 仅打印计划不执行
#
# 退出码：0 = 全部完成；1 = 配置错误；2 = 运行时失败
# =============================================================================
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

# ---- 环境变量动态解耦 ----
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
AF_XDP_DIAG_PATH="${AF_XDP_DIAG_PATH:-/tmp/zlstack.diag}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"
PID_DIR="${PID_DIR:-/tmp}"
SOAK_METRICS_SCRIPT="${ROOT_DIR}/scripts/soak/collect_soak_metrics.sh"

if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${GEN1_IP:-192.168.2.31}" "${GEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi
SSH_OPTS="${SSH_OPTS:--b 192.168.2.149 -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes}"

# ---- 默认参数 ----
# 阶梯：5k → 10k → 20k → 50k，每档 1 小时 = 3600s
SOAK_LEVELS="${SOAK_LEVELS:-5000,10000,20000,50000}"
LEVEL_DURATION="${LEVEL_DURATION:-3600}"      # 每档持续秒数
SAMPLE_INTERVAL="${NIGHTLY_SAMPLE_INTERVAL:-60}"  # 采样间隔（秒）
THREADS="${NIGHTLY_THREADS:-8}"
TIMEOUT="${NIGHTLY_TIMEOUT:-15}"
COOLDOWN="${NIGHTLY_COOLDOWN:-30}"            # 档间冷却（秒）
DRY_RUN=false
ARTIFACT_ROOT="${ARTIFACT_ROOT:-/tmp/zlstack-gates}"
RUN_DATE=$(date -u +%Y%m%d)
OUTPUT_DIR="${NIGHTLY_OUTPUT_DIR:-${ARTIFACT_ROOT}/nightly-soak-${RUN_DATE}T$(date -u +%H%M%S)Z}"

# ---- 颜色 ----
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'
log_info()  { echo -e "${GREEN}[✓]${NC} $*"; }
log_warn()  { echo -e "${YELLOW}[!]${NC} $*"; }
log_error() { echo -e "${RED}[✗]${NC} $*"; }
log_step()  { echo -e "${CYAN}=== $* ===${NC}"; }

usage() {
    cat <<'EOF'
用法: nightly_soak.sh [--output DIR] [--levels CSV] [--duration SEC]
      [--sample-interval SEC] [--cooldown SEC] [--dry-run] [--help]

  --output           输出目录（默认 /tmp/zlstack-gates/nightly-soak-<date>）
  --levels           阶梯档位 CSV（默认 5000,10000,20000,50000）
  --duration         每档持续秒数（默认 3600 = 1h）
  --sample-interval  采样间隔秒数（默认 60）
  --cooldown         档间冷却秒数（默认 30）
  --dry-run          仅打印执行计划不实际压测
  --help             显示帮助
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --output) shift; OUTPUT_DIR="$1"; shift ;;
        --levels) shift; SOAK_LEVELS="$1"; shift ;;
        --duration) shift; LEVEL_DURATION="$1"; shift ;;
        --sample-interval) shift; SAMPLE_INTERVAL="$1"; shift ;;
        --cooldown) shift; COOLDOWN="$1"; shift ;;
        --dry-run) DRY_RUN=true; shift ;;
        --help|-h) usage; exit 0 ;;
        *) printf 'unknown option: %s\n' "$1" >&2; usage >&2; exit 1 ;;
    esac
done

IFS=',' read -r -a LEVELS <<< "$SOAK_LEVELS"

# ---- 参数校验 ----
is_positive_integer "$LEVEL_DURATION" || { printf 'invalid duration\n' >&2; exit 1; }
is_positive_integer "$SAMPLE_INTERVAL" || { printf 'invalid sample_interval\n' >&2; exit 1; }
is_positive_integer "$COOLDOWN" || { printf 'invalid cooldown\n' >&2; exit 1; }
is_positive_integer "$THREADS" || { printf 'invalid threads\n' >&2; exit 1; }
(( ${#LEVELS[@]} >= 1 )) || { printf 'no levels\n' >&2; exit 1; }
(( ${#REMOTE_HOSTS[@]} >= 1 )) || { printf 'no remote hosts\n' >&2; exit 1; }
for lvl in "${LEVELS[@]}"; do
    is_positive_integer "$lvl" || { printf 'invalid level: %s\n' "$lvl" >&2; exit 1; }
done

TOTAL_DURATION=$(( ${#LEVELS[@]} * LEVEL_DURATION + (${#LEVELS[@]} - 1) * COOLDOWN ))

# ---- Dry-run 模式 ----
if [[ "$DRY_RUN" == true ]]; then
    echo -e "${CYAN}=== Nightly Soak Dry Run ===${NC}"
    echo "  Levels:         ${LEVELS[*]}"
    echo "  Per-level:      ${LEVEL_DURATION}s"
    echo "  Sample interval: ${SAMPLE_INTERVAL}s"
    echo "  Cooldown:       ${COOLDOWN}s"
    echo "  Total duration: ${TOTAL_DURATION}s ($(( TOTAL_DURATION / 3600 ))h $(( TOTAL_DURATION % 3600 / 60 ))m)"
    echo "  SUT:            ${SUT_URL}"
    echo "  Generators:     ${REMOTE_HOSTS[*]}"
    echo "  Output:         ${OUTPUT_DIR}"
    exit 0
fi

# ---- 准备输出目录 ----
mkdir -p "$OUTPUT_DIR" || { printf 'cannot create output dir: %s\n' "$OUTPUT_DIR" >&2; exit 1; }

RUN_STARTED_AT=$(date +%s)
RUN_DATE_ISO=$(date -u +%Y-%m-%dT%H:%M:%SZ)
SOAK_JSON="${OUTPUT_DIR}/soak_${RUN_DATE}.json"

# 初始化 JSON 产物
cat > "$SOAK_JSON" <<EOF
{
  "run_id": "nightly-${RUN_DATE}",
  "started_at": "${RUN_DATE_ISO}",
  "sut_ip": "${SUT_IP}",
  "sut_port": ${SUT_PORT},
  "backend": "af_xdp",
  "levels": [$(IFS=,; echo "${LEVELS[*]}" | sed 's/\([0-9]*\)/\1/g')],
  "level_duration_s": ${LEVEL_DURATION},
  "sample_interval_s": ${SAMPLE_INTERVAL},
  "generators": [$(printf '"%s"' "${REMOTE_HOSTS[0]}$(for h in "${REMOTE_HOSTS[@]:1}"; do printf ', "%s"' "$h"; done)")],
  "samples": []
}
EOF

# TSV 采样文件（便于 regression_gate.sh 解析）
printf 'level\tconcurrency\tsample_idx\ttimestamp\tqps\trequests\terrors\terror_rate\tp50_ms\tp99_ms\tzlstackd_rss_kb\tapp_rss_kb\tlive_connections\tclose_pending_gc\n' \
    > "$OUTPUT_DIR/nightly_samples.tsv"

# gate metadata
write_gate_metadata "$OUTPUT_DIR/run_metadata.txt" "nightly_soak" "${REMOTE_HOSTS[*]}" "$RUN_STARTED_AT"

# ---- p99 归一化 ----
p99_to_ms() {
    local raw="$1"
    [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)(us|ms|s)$ ]] || { printf '0'; return 1; }
    case "${BASH_REMATCH[3]}" in
        us) awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.2f", v / 1000 }' ;;
        ms) printf '%s' "${BASH_REMATCH[1]}" ;;
        s)  awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.2f", v * 1000 }' ;;
    esac
}

# ---- wrk 结果解析 ----
parse_wrk_result() {
    local file="$1" qps requests errors p99 p50 non2xx socket_errors
    qps=$(awk '/Requests\/sec:/ { printf "%.2f", $2; exit }' "$file" 2>/dev/null); qps=${qps:-0}
    requests=$(awk '$2 == "requests" && $3 == "in" { print $1; exit }' "$file" 2>/dev/null); requests=${requests:-0}
    socket_errors=$(grep -m1 -E 'Socket errors:' "$file" 2>/dev/null | grep -oE '[0-9]+' | awk '{ s += $1 } END { print s+0 }')
    [[ -z "$socket_errors" ]] && socket_errors=0
    non2xx=$(awk '/Non-2xx or 3xx responses:/ { print $NF; exit }' "$file" 2>/dev/null); non2xx=${non2xx:-0}
    [[ "$non2xx" =~ ^[0-9]+$ ]] || non2xx=0
    errors=$((socket_errors + non2xx))
    p99=$(awk '$1 ~ /^99([.]0+)?%$/ { v=$2; if ($3 != "") v=v $3; print v; exit }' "$file" 2>/dev/null)
    [[ -z "$p99" ]] && p99="0ms"
    p50=$(awk '$1 ~ /^50([.]0+)?%$/ { v=$2; if ($3 != "") v=v $3; print v; exit }' "$file" 2>/dev/null)
    [[ -z "$p50" ]] && p50="0ms"
    local rate
    rate=$(awk -v e="$errors" -v r="$requests" 'BEGIN { if (r <= 0) print "100.000"; else printf "%.3f", e*100/r }')
    printf '%s|%s|%s|%s|%s|%s\n' "$qps" "$requests" "$errors" "$rate" "$p50" "$p99"
}

# ---- 采集资源指标（从 /proc + daemon log） ----
collect_resource_snapshot() {
    local zl_pid app_pid zl_rss=0 app_rss=0 live=0 pending=0
    zl_pid=$(cat "$PID_DIR/zlstackd.pid" 2>/dev/null || true)
    [[ "$zl_pid" =~ ^[1-9][0-9]*$ && -r "/proc/$zl_pid/status" ]] && \
        zl_rss=$(awk '$1 == "VmRSS:" { print $2; exit }' "/proc/$zl_pid/status" 2>/dev/null || printf 0)

    # 取第一个 app pid
    for pid_file in "$PID_DIR"/zlwebserver_*.pid; do
        [[ -r "$pid_file" ]] || continue
        app_pid=$(tr -d '[:space:]' < "$pid_file")
        [[ "$app_pid" =~ ^[1-9][0-9]*$ && -r "/proc/$app_pid/status" ]] || continue
        app_rss=$(awk '$1 == "VmRSS:" { print $2; exit }' "/proc/$app_pid/status" 2>/dev/null || printf 0)
        break
    done

    # 连接生命周期
    local conn_line
    conn_line=$(grep -a 'CONN_LIFECYCLE:' "$XDP_DIAG_LOG_PATH" 2>/dev/null | tail -1 || true)
    live=$(printf '%s\n' "$conn_line" | grep -oP '\blive=\K[0-9]+' | tail -1 || printf 0)
    pending=$(printf '%s\n' "$conn_line" | grep -oP 'close_pending_gc=\K[0-9]+' | tail -1 || printf 0)

    printf '%s\t%s\t%s\t%s' "$zl_rss" "$app_rss" "${live:-0}" "${pending:-0}"
}

# ---- 在远端启动 wrk 压测（后台） ----
launch_wrk() {
    local host="$1" concurrency="$2" duration="$3" outfile="$4"
    local wall=$((duration + TIMEOUT + 30))
    timeout --signal=TERM --kill-after=10s "${wall}s" \
        ssh $SSH_OPTS "$host" \
        "ulimit -n 1048576 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall}s wrk -t${THREADS} -c${concurrency} -d${duration}s --timeout ${TIMEOUT}s --latency ${SUT_URL}" \
        >"$outfile" 2>&1 &
}

# ---- 每档采样循环：每 SAMPLE_INTERVAL 秒采集一次 ----
sample_loop() {
    local level="$1" concurrency="$2" duration="$3" sample_idx=0
    local deadline=$((SECONDS + duration))

    while (( SECONDS < deadline )); do
        sleep "$SAMPLE_INTERVAL" 2>/dev/null || true
        local now ts qps requests errors rate p50 p99 p99ms p50ms
        now=$(date +%s)
        ts=$(date -u -d "@$now" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ)
        sample_idx=$((sample_idx + 1))

        # 从最新的 wrk 输出文件中解析当前指标
        # 取所有活跃的 wrk 输出做合并
        local total_qps=0 total_requests=0 total_errors=0 worst_p99_ms=0 worst_p50_ms=0
        for host in "${REMOTE_HOSTS[@]}"; do
            local outfile="${OUTPUT_DIR}/level-${level}-${host}-latest.log"
            if [[ -r "$outfile" ]]; then
                local parsed
                parsed=$(parse_wrk_result "$outfile" 2>/dev/null) || continue
                IFS='|' read -r qps requests errors rate p50 p99 <<< "$parsed"
                [[ "$qps" =~ ^[0-9.]+$ ]] || qps=0
                [[ "$requests" =~ ^[0-9]+$ ]] || requests=0
                [[ "$errors" =~ ^[0-9]+$ ]] || errors=0
                total_qps=$(awk -v a="$total_qps" -v b="$qps" 'BEGIN { printf "%.2f", a + b }')
                total_requests=$((total_requests + requests))
                total_errors=$((total_errors + errors))
                p50ms=$(p99_to_ms "$p50" 2>/dev/null || printf '0')
                p99ms=$(p99_to_ms "$p99" 2>/dev/null || printf '0')
                [[ "$p50ms" =~ ^[0-9.]+$ ]] || p50ms=0
                [[ "$p99ms" =~ ^[0-9.]+$ ]] || p99ms=0
                worst_p50_ms=$(awk -v a="$worst_p50_ms" -v b="$p50ms" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
                worst_p99_ms=$(awk -v a="$worst_p99_ms" -v b="$p99ms" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
            fi
        done

        local error_rate="0.000"
        if (( total_requests > 0 )); then
            error_rate=$(awk -v e="$total_errors" -v r="$total_requests" 'BEGIN { printf "%.3f", e*100/r }')
        fi

        # 资源快照
        local resources
        resources=$(collect_resource_snapshot)
        IFS=$'\t' read -r zl_rss app_rss live_conn pending_gc <<< "$resources"

        # 写 TSV
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
            "$level" "$concurrency" "$sample_idx" "$ts" \
            "$total_qps" "$total_requests" "$total_errors" "$error_rate" \
            "$worst_p50_ms" "$worst_p99_ms" "$zl_rss" "$app_rss" "$live_conn" "$pending_gc" \
            >> "$OUTPUT_DIR/nightly_samples.tsv"

        # 追加 JSON（使用 python3 或纯 bash 拼接）
        # 这里用 sed 在最后一个 ] 前插入
        local sample_json
        sample_json=$(cat <<JSON
{"level":${level},"concurrency":${concurrency},"sample_idx":${sample_idx},"timestamp":"${ts}","qps":${total_qps},"requests":${total_requests},"errors":${total_errors},"error_rate":${error_rate},"p50_ms":${worst_p50_ms},"p99_ms":${worst_p99_ms},"zlstackd_rss_kb":${zl_rss},"app_rss_kb":${app_rss},"live_connections":${live_conn},"close_pending_gc":${pending_gc}}
JSON
)
        # 在 JSON 的 "samples": [] 中追加
        sed -i 's/\]\s*$/},\n]/' "$SOAK_JSON" 2>/dev/null || true
        sed -i "0,/},$/{s/},$/},\n    ${sample_json},/}" "$SOAK_JSON" 2>/dev/null || true
    done
}

# ---- 连通性检查 ----
check_connectivity() {
    local code
    code=$(ssh $SSH_OPTS "${REMOTE_HOSTS[0]}" "curl -sS -o /dev/null -w '%{http_code}' -H 'Connection: close' --connect-timeout 5 --max-time 10 ${SUT_URL}" 2>/dev/null || printf 'ERR')
    printf '%s' "$code"
}

# ---- 主流程 ----
log_step "ZLStack 夜间长稳阶梯压测"
echo "  档位:        ${LEVELS[*]}"
echo "  每档时长:    ${LEVEL_DURATION}s ($(( LEVEL_DURATION / 60 ))min)"
echo "  采样间隔:    ${SAMPLE_INTERVAL}s"
echo "  档间冷却:    ${COOLDOWN}s"
echo "  总时长:      ${TOTAL_DURATION}s ($(( TOTAL_DURATION / 3600 ))h $(( TOTAL_DURATION % 3600 / 60 ))m)"
echo "  SUT:         ${SUT_URL}"
echo "  发压机:      ${REMOTE_HOSTS[*]}"
echo "  输出目录:    ${OUTPUT_DIR}"
echo ""

# 初始连通性检查
code=$(check_connectivity)
if [[ "$code" != "200" ]]; then
    log_error "初始连通性失败 (HTTP ${code})"
    printf 'status=FAIL\nreason=initial_connectivity\nhttp_code=%s\n' "$code" >> "$OUTPUT_DIR/run_metadata.txt"
    exit 2
fi
log_info "初始连通性 OK"

# 等待 AF_XDP runtime 就绪
wait_for_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" 4 90 \
    || { log_error "runtime 未就绪: $(gate_reason_or invalid_runtime_sample)"; exit 2; }

# ---- 逐档压测 ----
declare -a LEVEL_RESULTS=()
for level_idx in "${!LEVELS[@]}"; do
    target_conns="${LEVELS[$level_idx]}"
    # 6 个客户端 IP，计算每 IP 并发连接数
    conns_per_ip=$(( (target_conns + 5) / 6 ))
    actual_total=$(( conns_per_ip * 6 ))
    # 每台发生器并发（2 台）
    conns_per_host=$(( (target_conns + 1) / 2 ))

    log_step "档位 ${level_idx}+1/${#LEVELS[@]}: ${target_conns} 并发 (每台 ${conns_per_host} conn, 6 IP × ${conns_per_ip})"

    # 启动远端 wrk（后台运行整个档位时长）
    declare -a wrk_pids=()
    for host in "${REMOTE_HOSTS[@]}"; do
        local outfile="${OUTPUT_DIR}/level-${target_conns}-${host}-latest.log"
        launch_wrk "$host" "$conns_per_host" "$LEVEL_DURATION" "$outfile"
        wrk_pids+=($!)
    done

    # 采样循环（在 wrk 运行期间每分钟采集）
    sample_loop "$target_conns" "$actual_total" "$LEVEL_DURATION"

    # 等待 wrk 结束
    local wrk_failed=0
    for pid in "${wrk_pids[@]}"; do
        wait "$pid" 2>/dev/null || wrk_failed=1
    done

    # 解析最终结果
    local total_qps=0 total_requests=0 total_errors=0 worst_p99_ms=0 worst_p50_ms=0
    for host in "${REMOTE_HOSTS[@]}"; do
        local outfile="${OUTPUT_DIR}/level-${target_conns}-${host}-latest.log"
        if [[ -r "$outfile" ]]; then
            local parsed
            parsed=$(parse_wrk_result "$outfile" 2>/dev/null) || continue
            IFS='|' read -r qps requests errors rate p50 p99 <<< "$parsed"
            [[ "$qps" =~ ^[0-9.]+$ ]] || qps=0
            [[ "$requests" =~ ^[0-9]+$ ]] || requests=0
            [[ "$errors" =~ ^[0-9]+$ ]] || errors=0
            total_qps=$(awk -v a="$total_qps" -v b="$qps" 'BEGIN { printf "%.2f", a + b }')
            total_requests=$((total_requests + requests))
            total_errors=$((total_errors + errors))
            p50ms=$(p99_to_ms "$p50" 2>/dev/null || printf '0')
            p99ms=$(p99_to_ms "$p99" 2>/dev/null || printf '0')
            worst_p50_ms=$(awk -v a="$worst_p50_ms" -v b="$p50ms" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
            worst_p99_ms=$(awk -v a="$worst_p99_ms" -v b="$p99ms" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
        fi
    done
    local error_rate="0.000"
    if (( total_requests > 0 )); then
        error_rate=$(awk -v e="$total_errors" -v r="$total_requests" 'BEGIN { printf "%.3f", e*100/r }')
    fi

    log_info "档位 ${target_conns} 完成: QPS=${total_qps} P99=${worst_p99_ms}ms 错误率=${error_rate}%"
    LEVEL_RESULTS+=("${actual_total}|${total_qps}|${worst_p50_ms}|${worst_p99_ms}|${total_errors}|${error_rate}")

    # 采档末 soak metrics
    "$SOAK_METRICS_SCRIPT" "$OUTPUT_DIR/soak_metrics.tsv" "level_${target_conns}" "$XDP_DIAG_LOG_PATH" "$PID_DIR" \
        2>/dev/null || true

    # 档间冷却（最后一档不需要）
    if (( level_idx < ${#LEVELS[@]} - 1 )); then
        log_info "冷却 ${COOLDOWN}s..."
        sleep "$COOLDOWN"
    fi
done

# ---- 最终验证 ----
log_step "最终验证"

# 静默回收等待
local deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
    local conn_line live pending
    conn_line=$(grep -a 'CONN_LIFECYCLE:' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 || true)
    live=$(printf '%s\n' "$conn_line" | grep -oP '\blive=\K[0-9]+' | tail -1 || printf 0)
    pending=$(printf '%s\n' "$conn_line" | grep -oP 'close_pending_gc=\K[0-9]+' | tail -1 || printf 0)
    if [[ "${live:-1}" == "0" && "${pending:-1}" == "0" ]]; then break; fi
    sleep 3
done

# 最终 soak 采样
"$SOAK_METRICS_SCRIPT" "$OUTPUT_DIR/soak_metrics.tsv" "final" "$XDP_DIAG_LOG_PATH" "$PID_DIR" \
    2>/dev/null || true

# ---- 汇总报表 ----
echo ""
log_step "夜间长稳压测汇总报表"
printf "%-12s | %-14s | %-12s | %-12s | %-8s | %-8s\n" "并发连接数" "聚合 QPS" "P50 延迟" "P99 延迟" "错误数" "错误率"
echo "------------------------------------------------------------------------"
for res in "${LEVEL_RESULTS[@]}"; do
    IFS='|' read -r c q p5 p9 e er <<< "$res"
    printf "%-12s | %-14s | %-12s | %-12s | %-8s | %-8s\n" "$c" "$q" "${p5}ms" "${p9}ms" "$e" "${er}%"
done
echo ""

# 写 run_metadata 完成状态
RUN_FINISHED_AT=$(date +%s)
RUN_ELAPSED=$((RUN_FINISHED_AT - RUN_STARTED_AT))
printf 'status=PASS\nfinished_at=%s\nelapsed_s=%s\n' \
    "$(date -u -d "@$RUN_FINISHED_AT" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ)" \
    "$RUN_ELAPSED" >> "$OUTPUT_DIR/run_metadata.txt"

log_info "产物目录: ${OUTPUT_DIR}"
log_info "JSON 产物: ${SOAK_JSON}"
log_info "TSV 采样: ${OUTPUT_DIR}/nightly_samples.tsv"
log_info "总耗时: ${RUN_ELAPSED}s"

echo ""
echo "运行 regression_gate.sh 进行基线对比门禁:"
echo "  ./scripts/gate/regression_gate.sh --soak-dir ${OUTPUT_DIR}"

exit 0
