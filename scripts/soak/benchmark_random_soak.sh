#!/usr/bin/env bash
# =============================================================================
# ZLStack 随机连续性混合流长稳压测（Random Continuous Soak，P-随机呆）
#
# 目标：连续运行 1-2 天，期间随机交替以下负载，验证"持续随机压测 + 压测后
# 随机普通访问"下系统平稳运行、无泄漏、无资源漂移：
#   stress  高饱和全流量突发（wrk 无速率限制，随机并发）
#   normal  普通访问（wrk2 随机限速，模拟真实用户 QPS 波动）
#   idle    空闲保持（curl 低频探测，验证空闲期不漂移）
# 每档参数（时长/并发/速率）由调用方指定区间随机抽取，档间留随机间隔。
#
# 平稳运行判定（全部为实测证据，不允许合成结果）：
#   1) 每档 wrk/wrk2 结果：QPS/P99/错误率 门禁
#   2) 周期性 collect_soak_metrics 采样：连接生命周期守恒、后端不降级
#   3) 泄漏趋势：zlstackd/app RSS、线程数、FD 数 首末样本漂移门禁
#   4) 期间 SUT 连通性丢失次数（超过阈值即判不稳定）
#   5) 结束后静默回收 + AF_XDP 静止 + 生命周期 live=0
#
# 用法：
#   ./scripts/soak/benchmark_random_soak.sh --days 2 [--duration SEC] \
#     [--phase-min SEC] [--phase-max SEC] \
#     [--concurrency-min N] [--concurrency-max N] \
#     [--rate-min RPS] [--rate-max RPS] [--output DIR]
#
# 退出码：0 = 全部通过；1 = 配置错误；2 = 运行时失败；3 = 门禁未达标
# =============================================================================
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"
PID_DIR="${PID_DIR:-/tmp}"
AF_XDP_DIAG_PATH="${AF_XDP_DIAG_PATH:-/tmp/zlstack.diag}"
SOAK_METRICS_SCRIPT="${ROOT_DIR}/scripts/soak/collect_soak_metrics.sh"
START_SCRIPT="${ROOT_DIR}/scripts/ops/start_af_xdp.sh"

if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${LOADGEN1_IP:-192.168.2.31}" "${LOADGEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi
SSH_BIND_IP="${SSH_BIND_IP:-192.168.2.149}"
SSH_OPTS="-b ${SSH_BIND_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"

# ---- 随机性（bash $RANDOM，可用 SOAK_SEED 覆盖以获得可复现序列）----
RANDOM="${SOAK_SEED:-$RANDOM}"
rand_range() {
    local min="$1" max="$2"
    [[ "$max" -gt "$min" ]] || { printf '%s\n' "$min"; return; }
    awk -v min="$min" -v max="$max" -v sr="$RANDOM" 'BEGIN { srand(sr); printf "%d", min + int(rand() * (max - min + 1)) }'
}
pick_phase() {
    # 权重：stress 45% / normal 45% / idle 10%
    local r=$((RANDOM % 100))
    if (( r < 45 )); then printf 'stress'
    elif (( r < 90 )); then printf 'normal'
    else printf 'idle'; fi
}

# ---- 默认参数 ----
DURATION="${SOAK_DURATION:-86400}"          # 默认 1 天
DAYS=""
PHASE_MIN="${SOAK_PHASE_MIN:-60}"           # 单档最短时长（秒）
PHASE_MAX="${SOAK_PHASE_MAX:-300}"          # 单档最长时长（秒）
CONN_MIN="${SOAK_CONN_MIN:-5000}"           # stress 并发下限（每台发生器）
CONN_MAX="${SOAK_CONN_MAX:-25000}"          # stress 并发上限（每台发生器）
THREADS="${SOAK_THREADS:-8}"
TIMEOUT="${SOAK_TIMEOUT:-15}"
RATE_MIN="${SOAK_RATE_MIN:-100}"            # normal 限速下限（RPS/台）
RATE_MAX="${SOAK_RATE_MAX:-1500}"           # normal 限速上限（RPS/台）
NORMAL_CONN_MAX="${SOAK_NORMAL_CONN_MAX:-1500}"
GAP_MAX="${SOAK_GAP_MAX:-30}"               # 档间随机间隔上限（秒）
SAMPLE_INTERVAL="${SOAK_SAMPLE_INTERVAL:-300}"
RESTART_LIMIT="${SOAK_RESTART_LIMIT:-3}"    # 期间 SUT 自动恢复上限（超过判定不稳定)
ARTIFACT_ROOT="${ARTIFACT_ROOT:-/tmp/zlstack-gates}"
OUTPUT_DIR="${SOAK_OUTPUT_DIR:-${ARTIFACT_ROOT}/random-soak-$(date -u +%Y%m%dT%H%M%SZ)}"

# ---- 门禁阈值 ----
MIN_QPS_STRESS="${SOAK_MIN_QPS_STRESS:-3000}"
MIN_QPS_NORMAL="${SOAK_MIN_QPS_NORMAL:-50}"
MAX_P99_STRESS_MS="${SOAK_MAX_P99_STRESS_MS:-2000}"
MAX_P99_NORMAL_MS="${SOAK_MAX_P99_NORMAL_MS:-1000}"
MAX_ERROR_RATE="${SOAK_MAX_ERROR_RATE:-1}"
RSS_MAX_GROWTH_PCT="${SOAK_RSS_MAX_GROWTH_PCT:-40}"
FD_MAX_DRIFT="${SOAK_FD_MAX_DRIFT:-200}"
THREAD_MAX_DRIFT="${SOAK_THREAD_MAX_DRIFT:-8}"
QUIESCENCE_TIMEOUT="${SOAK_QUIESCENCE_TIMEOUT:-300}"

# ---- 常用命令 ----
log_info()  { echo -e "\033[0;32m[✓]\033[0m $*"; }
log_warn()  { echo -e "\033[1;33m[!]\033[0m $*"; }
log_error() { echo -e "\033[0;31m[✗]\033[0m $*"; }
log_step()  { echo -e "\033[0;36m=== $* ===\033[0m"; }

usage() {
    cat <<'EOF'
用法: benchmark_random_soak.sh [--days N] [--duration SEC]
      [--phase-min SEC] [--phase-max SEC]
      [--concurrency-min N] [--concurrency-max N]
      [--rate-min RPS] [--rate-max RPS]
      [--sample-interval SEC] [--output DIR] [--help]

  --days                      运行天数（默认 1；与 --duration 互斥，优先）
  --duration                  总时长秒数（默认 86400）
  --phase-min / --phase-max   单档时长随机区间（默认 60..300s）
  --concurrency-min/max       stress 档随机并发区间/台（默认 5000..25000）
  --rate-min / --rate-max     normal 档随机限速区间 RPS/台（默认 100..1500）
  --sample-interval           soak 指标采样间隔（默认 300s）
  --output                    输出目录（默认 /tmp/zlstack-gates/random-soak-<ts>）
环境变量: SOAK_SEED 固定随机种子可复现；其余 SOAK_* 覆盖对应默认值。
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --days) shift; DAYS="$1"; shift ;;
        --duration) shift; DURATION="$1"; shift ;;
        --phase-min) shift; PHASE_MIN="$1"; shift ;;
        --phase-max) shift; PHASE_MAX="$1"; shift ;;
        --concurrency-min) shift; CONN_MIN="$1"; shift ;;
        --concurrency-max) shift; CONN_MAX="$1"; shift ;;
        --rate-min) shift; RATE_MIN="$1"; shift ;;
        --rate-max) shift; RATE_MAX="$1"; shift ;;
        --sample-interval) shift; SAMPLE_INTERVAL="$1"; shift ;;
        --output) shift; OUTPUT_DIR="$1"; shift ;;
        --help|-h) usage; exit 0 ;;
        *) printf 'unknown option: %s\n' "$1" >&2; usage >&2; exit 1 ;;
    esac
done

if [[ -n "$DAYS" ]]; then
    [[ "$DAYS" =~ ^[1-9][0-9]*$ ]] || { printf 'invalid days\n' >&2; exit 1; }
    DURATION=$((DAYS * 86400))
fi
for v in "$DURATION" "$PHASE_MIN" "$CONN_MIN" "$THREADS" "$TIMEOUT" "$RATE_MIN" "$SAMPLE_INTERVAL" "$RESTART_LIMIT"; do
    is_positive_integer "$v" || { printf 'invalid positive integer: %s\n' "$v" >&2; exit 1; }
done
for v in "$PHASE_MAX" "$CONN_MAX" "$RATE_MAX" "$NORMAL_CONN_MAX" "$GAP_MAX"; do
    [[ "$v" =~ ^[1-9][0-9]*$ ]] || { printf 'invalid bounds: %s\n' "$v" >&2; exit 1; }
done
# phase-max 上限：单档不得超过总时长一半，避免单档覆盖整个 run
(( PHASE_MAX <= DURATION / 2 )) || { printf 'phase-max too large for duration\n' >&2; exit 1; }
(( PHASE_MAX >= PHASE_MIN && CONN_MAX >= CONN_MIN && RATE_MAX >= RATE_MIN )) || { printf 'invalid range (max < min)\n' >&2; exit 1; }
(( ${#REMOTE_HOSTS[@]} >= 1 )) || { printf 'no remote hosts\n' >&2; exit 1; }
[[ -x "$SOAK_METRICS_SCRIPT" ]] || { printf 'missing soak metrics collector\n' >&2; exit 1; }
{ [[ "$MIN_QPS_STRESS" =~ ^[0-9]+([.][0-9]+)?$ ]] && [[ "$MIN_QPS_NORMAL" =~ ^[0-9]+([.][0-9]+)?$ ]] \
  && [[ "$MAX_ERROR_RATE" =~ ^[0-9]+([.][0-9]+)?$ ]]; } || { printf 'invalid gate threshold\n' >&2; exit 1; }

mkdir -p "$OUTPUT_DIR" || exit 1
declare -i PHASE_INDEX=0 SAMPLE_INDEX=0 SUT_RESTARTS=0 PHASE_FAILS=0
RUN_STARTED_AT=$(date +%s)

printf 'timestamp\tcategory\tdetail\n' > "$OUTPUT_DIR/failure_reasons.tsv"
write_gate_metadata "$OUTPUT_DIR/run_metadata.txt" "random_soak" "${REMOTE_HOSTS[*]}" "$RUN_STARTED_AT"
printf 'phase\ttype\tduration\tconcurrency\trate\tqps\trequests\terrors\terror_rate\tp99_ms\tstatus\n' > "$OUTPUT_DIR/phases.tsv"
printf 'timestamp\tbeat\n' > "$OUTPUT_DIR/connectivity.tsv"
printf 'sample\ttimestamp\tapp_count\tzlstackd_pid\tzlstackd_rss_kb\tzlstackd_threads\tzlstackd_fds\tapp_rss_kb\tapp_threads\tapp_fds\tconn_alloc\tconn_destroy\tlive_connections\tclose_pending_gc\tflow_active\tshm_retry\tshm_pending\tcompletion_backlog\tfree_backlog\tdetached_active\treclaim_active\tbackend_fallback\tbackend_degraded\n' > "$OUTPUT_DIR/soak_metrics.tsv"
printf 'seed=%s\n' "$RANDOM" >> "$OUTPUT_DIR/run_metadata.txt"

record_failure() {
    local category="$1" detail="$2"
    record_gate_failure "$OUTPUT_DIR/failure_reasons.tsv" "$category" "$detail"
    printf 'FAIL: %s: %s\n' "$category" "$detail" >&2
    PHASE_FAILS=$((PHASE_FAILS + 1))
    return 0
}

check_ssh() {
    ssh $SSH_OPTS "$1" 'echo ok' >/dev/null 2>&1
}

# 连通性检验（从 SUT mgmt 网卡执行，带并发限制，避免占用数据面）
check_connectivity() {
    local host="$1" max_retries="${2:-2}" code
    for ((r = 1; r <= max_retries; r++)); do
        code=$(ssh $SSH_OPTS "$host" "curl -sS -o /dev/null -w '%{http_code}' -H 'Connection: close' --connect-timeout 5 --max-time 10 http://${SUT_IP}:${SUT_PORT}/" 2>/dev/null)
        [[ "$code" == "200" ]] && { printf '200'; return 0; }
        [[ $r -lt $max_retries ]] && sleep 2
    done
    printf '%s' "${code:-ERR}"
}

# SUT 自动恢复：stop+start + 邻居刷新，最多 RESTART_LIMIT 次
restart_sut() {
    log_warn "SUT 连通性丢失，尝试自动恢复..."
    (( SUT_RESTARTS < RESTART_LIMIT )) || { log_error "自动恢复次数超限 (${RESTART_LIMIT})"; return 1; }
    [[ -x "$START_SCRIPT" ]] || { log_error "start_af_xdp.sh 不可执行"; return 1; }
    "$START_SCRIPT" stop 2>&1 | grep -v '^$' | sed 's/^/  [stop] /' || true
    for h in "${REMOTE_HOSTS[@]}"; do
        ssh $SSH_OPTS "$h" "ip neigh flush to ${SUT_IP} 2>/dev/null || true; ss -K dport = :${SUT_PORT} 2>/dev/null || true" >/dev/null 2>&1 || true
    done
    sleep 2
    ZLSTACK_OPTIMIZE=ReleaseFast "$START_SCRIPT" start 1 >/dev/null 2>&1 || return 1
    local deadline=$((SECONDS + 90)) code
    while (( SECONDS < deadline )); do
        code=$(check_connectivity "${REMOTE_HOSTS[0]}" 1)
        [[ "$code" == "200" ]] && { SUT_RESTARTS=$((SUT_RESTARTS + 1)); return 0; }
        sleep 3
    done
    return 1
}

# wrk 输出解析（stress 档）
parse_wrk_result() {
    local file="$1" qps requests errors p99_socket rate
    qps=$(awk '/Requests\/sec:/ { printf "%.2f", $2; exit }' "$file" 2>/dev/null); qps=${qps:-0}
    requests=$(awk '$2 == "requests" && $3 == "in" { print $1; exit }' "$file" 2>/dev/null); requests=${requests:-0}
    # Socket errors 行：connect/read/write/timeout 各计数值求和（无该行则为 0）
    errors=$(grep -m1 -E 'Socket errors:' "$file" 2>/dev/null | grep -oE '[0-9]+' | awk '{ s += $1 } END { print s+0 }')
    [[ -z "$errors" ]] && errors=0
    [[ "$errors" =~ ^[0-9]+$ ]] || errors=0
    local non2xx
    non2xx=$(awk '/Non-2xx or 3xx responses:/ { print $NF; exit }' "$file" 2>/dev/null); non2xx=${non2xx:-0}
    [[ "$non2xx" =~ ^[0-9]+$ ]] || non2xx=0
    errors=$((errors + non2xx))
    p99_socket=$(awk '$1 ~ /^99([.][0-9]+)?%$/ { v=$2; if ($3 != "") v=v $3; print v; exit }' "$file" 2>/dev/null)
    [[ -z "$p99_socket" ]] && p99_socket="0ms"
    rate=$(awk -v r="$requests" -v e="$errors" 'BEGIN { if (r <= 0) printf "100.000"; else printf "%.3f", e*100/r }')
    printf '%s|%s|%s|%s|%s\n' "$qps" "$requests" "$errors" "$rate" "$p99_socket"
}

# p99 归一化为毫秒
p99_to_ms() {
    local raw="$1"
    [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)(us|ms|s)$ ]] || { printf '0'; return 1; }
    case "${BASH_REMATCH[3]}" in
        us) awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.2f", v / 1000 }' ;;
        ms) printf '%s\n' "${BASH_REMATCH[1]}" ;;
        s)  awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.2f", v * 1000 }' ;;
    esac
}

# 在远端启动一路负载；stress=wrk 全速，normal=wrk2 限速，idle=空
launch_remote() {
    local host="$1" type="$2" dur="$3" conn="$4" rate="$5" outfile="$6"
    local wall=$((dur + TIMEOUT + 30))
    case "$type" in
        stress)
            timeout --signal=TERM --kill-after=5s "${wall}s" ssh $SSH_OPTS "$host" \
                "ulimit -n 131072 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall}s wrk -t${THREADS} -c${conn} -d${dur}s --timeout ${TIMEOUT}s --latency ${SUT_URL}" \
                >"$outfile" 2>&1 &
            ;;
        normal)
            timeout --signal=TERM --kill-after=5s "${wall}s" ssh $SSH_OPTS "$host" \
                "ulimit -n 131072 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall}s /usr/local/bin/wrk2 -t4 -c${conn} -d${dur}s --rate ${rate} --timeout ${TIMEOUT}s --latency ${SUT_URL}" \
                >"$outfile" 2>&1 &
            ;;
        idle)
            timeout --signal=TERM --kill-after=10s "${wall}s" ssh $SSH_OPTS "$host" \
                "for i in \$(seq 1 ${dur}); do curl -sS -o /dev/null -w 'idle_ping %{http_code}\\n' -H 'Connection: close' --connect-timeout 2 --max-time 5 ${SUT_URL} || true; sleep 1; done" \
                >"$outfile" 2>&1 &
            ;;
    esac
}

# 执行一个随机档位
run_phase() {
    local type="$1" dur="$2"
    local -a pids=()
    local -a outfiles=()
    local conn rate phase_rate phase_rate
    case "$type" in
        stress)
            conn=$(rand_range "$CONN_MIN" "$CONN_MAX")
            rate=0
            ;;
        normal)
            # normal 档低并发限速，区间上限取 min(CONN_MAX, NORMAL_CONN_MAX)
            local nmin nmax
            nmax=$((CONN_MAX < NORMAL_CONN_MAX ? CONN_MAX : NORMAL_CONN_MAX))
            nmin=$((nmax / 8 + 1))
            (( nmin > nmax )) && nmin=$nmax
            conn=$(rand_range "$nmin" "$nmax")
            rate=$(rand_range "$RATE_MIN" "$RATE_MAX")
            ;;
        idle)
            conn=0
            rate=0
            ;;
    esac
    phase_rate="$rate"

    for host in "${REMOTE_HOSTS[@]}"; do
        local outfile="${OUTPUT_DIR}/phase-${PHASE_INDEX}-${type}-${host}.log"
        launch_remote "$host" "$type" "$dur" "$conn" "$rate" "$outfile"
        pids+=($!)
        outfiles+=("$outfile")
    done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done

    # 合并各台结果
    local total_qps=0 total_requests=0 total_errors=0 worst_p99_ms=0 error_rate="100.000"
    local f parsed qps requests errors rate p99 p99ms
    if [[ "$type" == idle ]]; then
        # idle 档：只统计 ping 探测结果（非 200 计为错误）
        for f in "${outfiles[@]}"; do
            local pings bad
            pings=$(grep -c 'idle_ping' "$f" 2>/dev/null || true); pings=${pings:-0}
            bad=$(grep -c 'idle_ping [^2]' "$f" 2>/dev/null || true); bad=${bad:-0}
            [[ "$pings" =~ ^[0-9]+$ ]] || pings=0
            [[ "$bad" =~ ^[0-9]+$ ]] || bad=0
            total_requests=$((total_requests + pings))
            total_errors=$((total_errors + bad))
        done
    else
        for f in "${outfiles[@]}"; do
            parsed=$(parse_wrk_result "$f" 2>/dev/null) || { record_failure "phase_parse" "phase=${PHASE_INDEX},file=$(basename "$f")"; continue; }
            IFS='|' read -r qps requests errors rate p99 <<< "$parsed"
            [[ "$qps" =~ ^[0-9.]+$ ]] || qps=0
            [[ "$requests" =~ ^[0-9]+$ ]] || requests=0
            [[ "$errors" =~ ^[0-9]+$ ]] || errors=0
            total_qps=$(awk -v a="$total_qps" -v b="$qps" 'BEGIN { printf "%.2f", a + b }')
            total_requests=$((total_requests + requests))
            total_errors=$((total_errors + errors))
            p99ms=$(p99_to_ms "$p99" 2>/dev/null || printf '0')
            [[ "$p99ms" =~ ^[0-9.]+$ ]] || p99ms=0
            worst_p99_ms=$(awk -v a="$worst_p99_ms" -v b="$p99ms" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
        done
    fi
    if (( total_requests > 0 )); then
        error_rate=$(awk -v e="$total_errors" -v r="$total_requests" 'BEGIN { printf "%.3f", e*100/r }')
    fi

    # 档位门禁
    local phase_min_qps phase_max_p99 valid=1
    if [[ "$type" == normal ]]; then
        phase_min_qps="$MIN_QPS_NORMAL"; phase_max_p99="$MAX_P99_NORMAL_MS"
    elif [[ "$type" == stress ]]; then
        phase_min_qps="$MIN_QPS_STRESS"; phase_max_p99="$MAX_P99_STRESS_MS"
    else
        phase_min_qps=0; phase_max_p99="$MAX_P99_NORMAL_MS"
    fi
    if ! awk -v q="$total_qps" -v m="$phase_min_qps" 'BEGIN { exit !(q >= m - 0.001) }'; then
        record_failure "phase_qps" "phase=${PHASE_INDEX},type=${type},qps=${total_qps} < ${phase_min_qps}"
        valid=0
    fi
    if ! awk -v p="$worst_p99_ms" -v m="$phase_max_p99" 'BEGIN { exit !(p <= m) }'; then
        record_failure "phase_p99" "phase=${PHASE_INDEX},type=${type},p99=${worst_p99_ms}ms > ${phase_max_p99}ms"
        valid=0
    fi
    if ! awk -v e="$error_rate" -v m="$MAX_ERROR_RATE" 'BEGIN { exit !(e <= m + 0.001) }'; then
        record_failure "phase_error_rate" "phase=${PHASE_INDEX},type=${type},error=${error_rate}% > ${MAX_ERROR_RATE}%"
        valid=0
    fi
    local status=PASS
    (( valid == 1 )) || status=FAIL
    printf '%s\t%s\t%d\t%d\t%d\t%s\t%d\t%d\t%s\t%s\t%s\n' \
        "$PHASE_INDEX" "$type" "$dur" "$conn" "$phase_rate" \
        "$total_qps" "$total_requests" "$total_errors" "$error_rate" "$worst_p99_ms" "$status" \
        >> "$OUTPUT_DIR/phases.tsv"
    return 0
}

# 周期性 soak 采样（生命周期/资源），失败即记
take_soak_sample() {
    local label="$1"
    "$SOAK_METRICS_SCRIPT" "$OUTPUT_DIR/soak_metrics.tsv" "$label" "$XDP_DIAG_LOG_PATH" "$PID_DIR" \
        || { record_failure "soak_metrics" "sample=${label}"; return 1; }
    SAMPLE_INDEX=$((SAMPLE_INDEX + 1))
    return 0
}

# 泄漏趋势检查：对 soak_metrics.tsv 首末样本比较 RSS/线程/FD。
# collect_soak_metrics.sh 输出 `key=value` 制表行，awk 需先剥离 `key=` 前缀。
verify_leak_trend() {
    local file="$1" rows
    rows=$(awk 'NR > 1 && NF > 0 { n++ } END { print n+0 }' "$file")
    (( rows >= 3 )) || { gate_fail "insufficient_soak_samples_leak_trend"; return 1; }
    local zrss0 zrss1 zth0 zth1 zfd0 zfd1 arss0 arss1
    read -r zrss0 zth0 zfd0 arss0 <<< "$(awk -F '\t' 'NR == 2 {
        split($5, a, "="); split($6, b, "="); split($7, c, "="); split($8, d, "=")
        print a[2], b[2], c[2], d[2] }' "$file")"
    read -r zrss1 zth1 zfd1 arss1 <<< "$(awk -F '\t' 'NR > 1 && NF > 0 { line=$0 } END {
        split(line, f, "\t")
        split(f[5], a, "="); split(f[6], b, "="); split(f[7], c, "="); split(f[8], d, "=")
        print a[2], b[2], c[2], d[2] }' "$file")"
    for v in "$zrss0" "$zrss1" "$zth0" "$zth1" "$zfd0" "$zfd1" "$arss0" "$arss1"; do
        [[ "$v" =~ ^[0-9]+$ ]] || { gate_fail "invalid_leak_sample"; return 1; }
    done
    # RSS 相对增长 %：（首尾都取 zlstackd 与 app 各自相对增量，取较大者）
    awk -v a="$zrss0" -v b="$zrss1" -v c="$arss0" -v d="$arss1" \
        -v cap="$RSS_MAX_GROWTH_PCT" \
        'BEGIN {
            g1 = (a > 0) ? (b - a) * 100 / a : 0
            g2 = (c > 0) ? (d - c) * 100 / c : 0
            g = (g1 > g2) ? g1 : g2
            if (g < 0) g = 0
            exit !(g <= cap)
        }' || { gate_fail "rss_drift"; return 1; }
    # 线程数漂移
    (( zth1 - zth0 <= THREAD_MAX_DRIFT && zth1 - zth0 >= 0 )) || { gate_fail "thread_drift"; return 1; }
    # FD 漂移
    (( zfd1 - zfd0 <= FD_MAX_DRIFT && zfd1 - zfd0 >= 0 )) || { gate_fail "fd_drift"; return 1; }
    # 期间任意样本后端降级/回退禁入。
    # 采集器对 backend_fallback/degraded 的输出可能为 "false"（daemon 打印）
    # 或 "0"（daemon 未打印该字段时 fallback），两者都表示"未降级"。
    awk -F '\t' 'NR > 1 { v1=$22; v2=$23; sub(/^[^=]*=/, "", v1); sub(/^[^=]*=/, "", v2); if (v1 != "false" && v1 != "0") exit 1; if (v2 != "false" && v2 != "0") exit 1 }' "$file" \
        || { gate_fail "backend_degraded_during_soak"; return 1; }
    return 0
}

# 运行开始时等待真实 AF_XDP runtime 就绪
wait_for_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" 4 150 \
    || { log_error "runtime 未就绪: $(gate_reason_or invalid_runtime_sample)"; exit 2; }

# 连通性初检
for host in "${REMOTE_HOSTS[@]}"; do
    check_ssh "$host" || { log_error "SSH → ${host} FAIL"; exit 1; }
done
code=$(check_connectivity "${REMOTE_HOSTS[0]}" 5)
if [[ "$code" != "200" ]]; then
    restart_sut || { log_error "初始连通性失败且无法恢复"; exit 2; }
fi
log_step "随机连续性混合流长稳压测"
echo "  时长:          ${DURATION}s（档时长 ${PHASE_MIN}..${PHASE_MAX}s，档间 ≤${GAP_MAX}s）"
echo "  stress 并发:   ${CONN_MIN}..${CONN_MAX}/台"
echo "  normal 速率:   ${RATE_MIN}..${RATE_MAX} RPS/台"
echo "  输出目录:      ${OUTPUT_DIR}"

declare -i LAST_SAMPLE_AT=0
SECONDS=0
while (( SECONDS < DURATION )); do
    # 档间连通性看门狗：任意失败超过 RESTART_LIMIT 即终止
    code=$(check_connectivity "${REMOTE_HOSTS[0]}" 2)
    printf '%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${code:-ERR}" >> "$OUTPUT_DIR/connectivity.tsv"
    if [[ "$code" != "200" ]]; then
        if ! restart_sut; then
            record_failure "connectivity" "sut_unreachable_after_${SUT_RESTARTS}_restarts"
            break
        fi
    fi

    type=$(pick_phase)
    dur=$(rand_range "$PHASE_MIN" "$PHASE_MAX")
    PHASE_INDEX=$((PHASE_INDEX + 1))
    run_phase "$type" "$dur"

    if (( SECONDS - LAST_SAMPLE_AT >= SAMPLE_INTERVAL )); then
        take_soak_sample "$((SAMPLE_INDEX + 1))" || true
        LAST_SAMPLE_AT=$SECONDS
    fi
    gap=$(rand_range 0 "$GAP_MAX")
    (( gap > 0 )) && sleep "$gap"
done

log_step "总时长达到，开始平稳运行判卷..."

# 末次采样 + 静默回收
take_soak_sample final || true
wait_for_quiescence_check() {
    local deadline=$((SECONDS + QUIESCENCE_TIMEOUT)) line live pending
    while (( SECONDS < deadline )); do
        line=$(grep -a 'CONN_LIFECYCLE' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 || true)
        live=$(printf '%s\n' "$line" | grep -oP '\blive=\K[0-9]+' | tail -1 || true)
        pending=$(printf '%s\n' "$line" | grep -oP 'close_pending_gc=\K[0-9]+' | tail -1 || true)
        if [[ "${live:-1}" == "0" && "${pending:-1}" == "0" ]]; then return 0; fi
        sleep 3
    done
    gate_fail "quiescence_timeout"
    return 1
}
wait_for_quiescence_check || record_failure "quiescence" "$(gate_reason_or quiescence_timeout)"

# 最终门禁集合
elapsed=$(( $(date +%s) - RUN_STARTED_AT ))
if (( elapsed < DURATION )); then
    record_failure "duration" "elapsed=${elapsed},required=${DURATION}"
fi
verify_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" || record_failure "final_runtime" "$(gate_reason_or invalid_runtime_sample)"
verify_af_xdp_quiescent "$XDP_DIAG_LOG_PATH" || record_failure "final_tx" "$(gate_reason_or invalid_xdp_quiescent_record)"
verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" 0 || record_failure "final_lifecycle" "$(gate_reason_or invalid_lifecycle_sample)"
verify_leak_trend "$OUTPUT_DIR/soak_metrics.tsv" || record_failure "leak_trend" "$(gate_reason_or invalid_leak_trend)"

# 汇总
nfails=$(tail -n +2 "$OUTPUT_DIR/failure_reasons.tsv" 2>/dev/null | wc -l)
log_info "运行时长: ${elapsed}s，档位数: ${PHASE_INDEX}，SUT 自动恢复: ${SUT_RESTARTS} 次，采样: ${SAMPLE_INDEX} 次"
echo "  各档结果: ${OUTPUT_DIR}/phases.tsv"
echo "  soak 采样: ${OUTPUT_DIR}/soak_metrics.tsv"
echo "  连通性:   ${OUTPUT_DIR}/connectivity.tsv"

if (( PHASE_FAILS > 0 )); then
    log_error "门禁未通过：${nfails} 条失败"
    cat "$OUTPUT_DIR/failure_reasons.tsv"
    exit 3
fi
if (( SUT_RESTARTS > RESTART_LIMIT )); then
    log_error "SUT 重启次数超限（${SUT_RESTARTS} > ${RESTART_LIMIT}）"
    exit 3
fi
log_info "全部平稳运行判定通过 ✅"
printf 'status=PASS\nfinished_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUTPUT_DIR/run_metadata.txt"
exit 0