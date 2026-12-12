#!/usr/bin/env bash
# Real two-generator AF_XDP long-stability executor.  This script never
# fabricates a result: absent or stale runtime artifacts fail the run.
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"
SOAK_METRICS_SCRIPT="${ROOT_DIR}/scripts/soak/collect_soak_metrics.sh"

if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${GEN1_IP:-192.168.2.31}" "${GEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi
SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
AF_XDP_DIAG_PATH="${AF_XDP_DIAG_PATH:-/tmp/zlstack.diag}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"
SSH_OPTS="-b ${MGMT_IP:-192.168.2.149} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"

DURATION="${LONG_STABLE_DURATION:-3600}"
SAMPLES="${LONG_STABLE_SAMPLES:-12}"
PERIOD="${LONG_STABLE_PERIOD:-300}"
RATE="${LONG_STABLE_RATE:-5500}"
CONCURRENCY="${LONG_STABLE_CONCURRENCY:-2500}"
THREADS="${LONG_STABLE_THREADS:-8}"
TIMEOUT="${LONG_STABLE_TIMEOUT:-15}"
QUIESCENCE_TIMEOUT="${LONG_STABLE_QUIESCENCE_TIMEOUT:-120}"
MIN_QPS_PER_HOST="${LONG_STABLE_MIN_QPS_PER_HOST:-5000}"
MAX_P99_MS="${LONG_STABLE_MAX_P99_MS:-500}"
MAX_ERROR_RATE="${LONG_STABLE_MAX_ERROR_RATE:-1}"
DIAGNOSTIC_MODE="${LONG_STABLE_DIAGNOSTIC_MODE:-false}"
if [[ "$DIAGNOSTIC_MODE" != true ]]; then
    DURATION=3600
    SAMPLES=12
    PERIOD=300
    RATE=5500
    CONCURRENCY=2500
    THREADS=8
    TIMEOUT=15
    QUIESCENCE_TIMEOUT=120
    MIN_QPS_PER_HOST=5000
    MAX_P99_MS=500
    MAX_ERROR_RATE=1
fi
ARTIFACT_ROOT="${ARTIFACT_ROOT:-/tmp/zlstack-gates}"
OUTPUT_DIR="${LONG_STABLE_OUTPUT_DIR:-${ARTIFACT_ROOT}/long-stable-$(date -u +%Y%m%dT%H%M%SZ)}"

usage() {
    printf '%s\n' "Usage: $0 [--duration SEC] [--samples N] [--period SEC] [--rate RPS]" \
        "          [--concurrency N] [--threads N] [--output DIR]"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --duration) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; DURATION="$1"; shift ;;
        --samples) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; SAMPLES="$1"; shift ;;
        --period) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; PERIOD="$1"; shift ;;
        --rate) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; RATE="$1"; shift ;;
        --concurrency) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; CONCURRENCY="$1"; shift ;;
        --threads) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; THREADS="$1"; shift ;;
        --output) shift; [[ $# -gt 0 ]] || { usage >&2; exit 2; }; OUTPUT_DIR="$1"; shift ;;
        --help|-h) usage; exit 0 ;;
        *) printf 'unknown option: %s\n' "$1" >&2; usage >&2; exit 2 ;;
    esac
done

if [[ "$DIAGNOSTIC_MODE" != true ]]; then
    DURATION=3600; SAMPLES=12; PERIOD=300; RATE=5500; CONCURRENCY=2500
    THREADS=8; TIMEOUT=15; QUIESCENCE_TIMEOUT=120; MIN_QPS_PER_HOST=5000; MAX_P99_MS=500; MAX_ERROR_RATE=1
fi

failures=""
record_failure() {
    local category="$1" detail="$2"
    failures=1
    record_gate_failure "$OUTPUT_DIR/failure_reasons.tsv" "$category" "$detail"
    printf 'FAIL: %s: %s\n' "$category" "$detail" >&2
}

cleanup() {
    local rc=$?
    if [[ -n "${RUNNING_PIDS:-}" ]]; then
        local pid
        for pid in $RUNNING_PIDS; do kill "$pid" 2>/dev/null || true; done
        for pid in $RUNNING_PIDS; do wait "$pid" 2>/dev/null || true; done
    fi
    if (( rc != 0 || ${failures:-0} != 0 )); then
        printf 'status=FAIL\nfinished_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUTPUT_DIR/run_metadata.txt"
    fi
    exit "$rc"
}
trap cleanup EXIT INT TERM

verify_long_stable_config "$DURATION" "$SAMPLES" "$PERIOD" "$CONCURRENCY" "$RATE" || {
    printf 'invalid configuration: %s\n' "$(gate_reason_or invalid_configuration)" >&2
    exit 2
}
(( ${#REMOTE_HOSTS[@]} == 2 )) || { printf 'exactly two remote hosts are required\n' >&2; exit 2; }
is_positive_integer "$THREADS" || { printf 'invalid_threads\n' >&2; exit 2; }
is_positive_integer "$TIMEOUT" || { printf 'invalid_timeout\n' >&2; exit 2; }
is_positive_integer "$QUIESCENCE_TIMEOUT" || { printf 'invalid_quiescence_timeout\n' >&2; exit 2; }
is_nonnegative_number "$MIN_QPS_PER_HOST" || { printf 'invalid_min_qps\n' >&2; exit 2; }
is_nonnegative_number "$MAX_P99_MS" || { printf 'invalid_max_p99\n' >&2; exit 2; }
is_nonnegative_number "$MAX_ERROR_RATE" || { printf 'invalid_max_error_rate\n' >&2; exit 2; }
(( CONCURRENCY * ${#REMOTE_HOSTS[@]} >= 5000 )) || { printf 'total_concurrency_below_5000\n' >&2; exit 2; }
[[ -x "$SOAK_METRICS_SCRIPT" ]] || { printf 'missing_soak_metrics_collector: %s\n' "$SOAK_METRICS_SCRIPT" >&2; exit 2; }

mkdir -p "$OUTPUT_DIR" || exit 2
printf 'timestamp\tcategory\tdetail\n' > "$OUTPUT_DIR/failure_reasons.tsv"
write_gate_metadata "$OUTPUT_DIR/run_metadata.txt" "long_stable" "${REMOTE_HOSTS[*]}" "$(date +%s)"
printf 'cycle\thost\tqps\trequests\terrors\terror_rate\tp99_ms\tstatus\n' > "$OUTPUT_DIR/samples.tsv"
printf 'sample\ttimestamp\tapp_count\tzlstackd_pid\tzlstackd_rss_kb\tzlstackd_threads\tzlstackd_fds\tapp_rss_kb\tapp_threads\tapp_fds\tconn_alloc\tconn_destroy\tlive_connections\tclose_pending_gc\tflow_active\tshm_retry\tshm_pending\tcompletion_backlog\tfree_backlog\tdetached_active\treclaim_active\tbackend_fallback\tbackend_degraded\n' > "$OUTPUT_DIR/soak_metrics.tsv"

for host in "${REMOTE_HOSTS[@]}"; do
    ssh $SSH_OPTS "$host" 'command -v wrk >/dev/null 2>&1 || command -v wrk2 >/dev/null 2>&1' >/dev/null 2>&1 || { record_failure real_generator "$host"; exit 1; }
    ssh $SSH_OPTS "$host" "curl -fsS --connect-timeout 5 --max-time 10 '$SUT_URL' >/dev/null" >/dev/null 2>&1 || { record_failure connectivity "$host"; exit 1; }
done

RUN_STARTED_AT=$(date +%s)
wait_for_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" 4 90 || { record_failure runtime_gate "$(gate_reason_or invalid_runtime_sample)"; exit 1; }
verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" 0 || { record_failure lifecycle_gate "$(gate_reason_or invalid_lifecycle_sample)"; exit 1; }

extract_field() { awk -v key="$1" '$1 == key { print $2; exit }' "$2"; }
extract_socket_errors() {
    local line="$1"
    line=$(grep -m1 -E '^[[:space:]]*Socket errors:' "$line" 2>/dev/null || true)
    [[ "$line" =~ connect[[:space:]]+([0-9]+),[[:space:]]*read[[:space:]]+([0-9]+),[[:space:]]*write[[:space:]]+([0-9]+),[[:space:]]*timeout[[:space:]]+([0-9]+) ]] || return 1
    printf '%s\n' "$((BASH_REMATCH[1] + BASH_REMATCH[2] + BASH_REMATCH[3] + BASH_REMATCH[4]))"
}
qps_normalize_ms() {
    local raw="$1"
    [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)(us|ms|s)$ ]] || return 1
    case "${BASH_REMATCH[3]}" in
        us) awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.3f", v / 1000 }' ;;
        ms) printf '%s\n' "${BASH_REMATCH[1]}" ;;
        s) awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.3f", v * 1000 }' ;;
    esac
}
run_cycle_host() {
    local cycle="$1" host="$2" outfile="$3" rcfile="$4"
    local wall_timeout=$((PERIOD + TIMEOUT + 10)) rc
    timeout --signal=TERM --kill-after=5s "${wall_timeout}s" \
        ssh $SSH_OPTS "$host" "ulimit -n 1048576 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall_timeout}s wrk -t${THREADS} -c${CONCURRENCY} -d${PERIOD}s --timeout ${TIMEOUT}s --latency ${SUT_URL}" \
        >"$outfile" 2>&1; rc=$?
    printf '%s\n' "$rc" > "$rcfile"
    return "$rc"
}
verify_soak_metrics() {
    local file="$1" rows
    [[ -s "$file" ]] || { gate_fail "missing_soak_metrics"; return 1; }
    rows=$(awk 'NR > 1 && NF > 0 { n++ } END { print n+0 }' "$file")
    (( rows >= SAMPLES )) || { gate_fail "insufficient_soak_metrics"; return 1; }
    awk -F '\t' '
        NR == 1 { next }
        $3 !~ /^[1-9][0-9]*$/ || $4 !~ /^[1-9][0-9]*$/ || $5 !~ /^[1-9][0-9]*$/ || $6 !~ /^[1-9][0-9]*$/ || $7 !~ /^[1-9][0-9]*$/ || $8 !~ /^[1-9][0-9]*$/ || $9 !~ /^[1-9][0-9]*$/ || $10 !~ /^[1-9][0-9]*$/ { exit 1 }
        $11 !~ /^[0-9]+$/ || $12 !~ /^[0-9]+$/ || $13 !~ /^[0-9]+$/ || $14 !~ /^[0-9]+$/ || $15 !~ /^[0-9]+$/ || $16 !~ /^[0-9]+$/ || $17 !~ /^[0-9]+$/ || $18 !~ /^[0-9]+$/ || $19 !~ /^[0-9]+$/ || $20 !~ /^[0-9]+$/ || $21 !~ /^[0-9]+$/ { exit 1 }
        $22 != "false" || $23 != "false" { exit 1 }
    ' "$file" || { gate_fail "soak_resource_or_backend_invariant"; return 1; }
    local final_live final_pending
    final_live=$(awk -F '\t' 'NR > 1 { live=$13; pending=$14 } END { print live+0, pending+0 }' "$file")
    read -r final_live final_pending <<< "$final_live"
    (( final_live == 0 && final_pending == 0 )) || { gate_fail "soak_final_connection_residual"; return 1; }
}

parse_host_result() {
    local file="$1" qps requests p99 non2xx socket_errors errors rate
    qps=$(awk '/Requests\/sec:/ { print $2; exit }' "$file")
    requests=$(awk '$1 ~ /^[0-9]+$/ && $2 == "requests" && $3 == "in" { print $1; exit }' "$file")
    p99=$(awk '$1 ~ /^99([.]0+)?%$/ { v=$2; if ($3 != "") v=v $3; print v; exit }' "$file")
    non2xx=$(awk '/Non-2xx or 3xx responses:/ { print $NF; exit }' "$file"); non2xx=${non2xx:-0}
    socket_errors=$(extract_socket_errors "$file") || return 1
    [[ "$qps" =~ ^[0-9]+([.][0-9]+)?$ && "$requests" =~ ^[0-9]+$ && "$p99" =~ ^[0-9]+([.][0-9]+)?(us|ms|s)$ ]] || return 1
    errors=$((non2xx + socket_errors))
    rate=$(awk -v e="$errors" -v r="$requests" 'BEGIN { if (r == 0) print "100.000"; else printf "%.3f", e*100/r }')
    printf '%s|%s|%s|%s|%s\n' "$qps" "$requests" "$errors" "$rate" "$p99"
}
wait_for_quiescence() {
    local deadline=$((SECONDS + QUIESCENCE_TIMEOUT)) line live pending
    while (( SECONDS < deadline )); do
        line=$(grep -a 'CONN_LIFECYCLE' "$CONN_LIFECYCLE_PATH" 2>/dev/null | tail -1 || true)
        live=$(printf '%s\n' "$line" | grep -oP '(^|[[:space:]|])live=\K[0-9]+' | tail -1 || true)
        pending=$(printf '%s\n' "$line" | grep -oP 'close_pending_gc=\K[0-9]+' | tail -1 || true)
        if [[ "$live" == 0 && "$pending" == 0 ]]; then return 0; fi
        sleep 1
    done
    gate_fail "quiescence_timeout"
    return 1
}

for ((cycle=1; cycle<=SAMPLES; cycle++)); do
    cycle_started=$(date +%s)
    RUNNING_PIDS=""
    for host in "${REMOTE_HOSTS[@]}"; do
        outfile="$OUTPUT_DIR/cycle-${cycle}-${host}.log"
        rcfile="$OUTPUT_DIR/cycle-${cycle}-${host}.rc"
        run_cycle_host "$cycle" "$host" "$outfile" "$rcfile" &
        RUNNING_PIDS+="$! "
    done
    cycle_failed=0
    for pid in $RUNNING_PIDS; do wait "$pid" || cycle_failed=1; done
    RUNNING_PIDS=""
    (( cycle_failed == 0 )) || { record_failure runner "cycle=${cycle}"; exit 1; }
    verify_artifact_set_fresh "$cycle_started" "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" || { record_failure freshness "cycle=${cycle}:$(gate_reason_or stale_runtime_sample)"; exit 1; }
    verify_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$cycle_started" || { record_failure runtime_accounting "cycle=${cycle}:$(gate_reason_or invalid_runtime_sample)"; exit 1; }
    verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$cycle_started" 0 || { record_failure lifecycle_accounting "cycle=${cycle}"; exit 1; }
    "$SOAK_METRICS_SCRIPT" "$OUTPUT_DIR/soak_metrics.tsv" "$cycle" "$XDP_DIAG_LOG_PATH" "${MULTI_APP_PID_DIR:-/tmp}" || { record_failure soak_metrics "cycle=${cycle}"; exit 1; }
    for host in "${REMOTE_HOSTS[@]}"; do
        result=$(parse_host_result "$OUTPUT_DIR/cycle-${cycle}-${host}.log") || { record_failure parse "cycle=${cycle},host=${host}"; exit 1; }
        IFS='|' read -r qps requests errors error_rate p99_raw <<< "$result"
        p99_ms=$(qps_normalize_ms "$p99_raw" 2>/dev/null || printf '')
        verify_qps_sample "$qps" "$requests" "$p99_ms" "$error_rate" "$MIN_QPS_PER_HOST" "$MAX_P99_MS" "$MAX_ERROR_RATE" || { record_failure sample_gate "cycle=${cycle},host=${host}:$(gate_reason_or invalid_sample)"; exit 1; }
        verify_result_accounting "$requests" "$errors" "$error_rate" || { record_failure accounting "cycle=${cycle},host=${host}"; exit 1; }
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\tPASS\n' "$cycle" "$host" "$qps" "$requests" "$errors" "$error_rate" "$p99_ms" >> "$OUTPUT_DIR/samples.tsv"
    done
    printf 'cycle=%s status=PASS\n' "$cycle" >> "$OUTPUT_DIR/summary.tsv"
done

elapsed=$(( $(date +%s) - RUN_STARTED_AT ))
if (( elapsed < DURATION )); then
    sleep "$((DURATION - elapsed))"
    elapsed=$(( $(date +%s) - RUN_STARTED_AT ))
fi
(( elapsed >= DURATION )) || { record_failure duration "elapsed=${elapsed},required=${DURATION}"; exit 1; }
wait_for_quiescence || { record_failure quiescence "$(gate_reason_or quiescence_timeout)"; exit 1; }
verify_real_af_xdp_files "$AF_XDP_DIAG_PATH" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" || { record_failure final_runtime "$(gate_reason_or invalid_runtime_sample)"; exit 1; }
verify_af_xdp_quiescent "$XDP_DIAG_LOG_PATH" || { record_failure final_tx "$(gate_reason_or invalid_xdp_quiescent_record)"; exit 1; }
verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" 0 || { record_failure final_lifecycle "$(gate_reason_or invalid_lifecycle_sample)"; exit 1; }
"$SOAK_METRICS_SCRIPT" "$OUTPUT_DIR/soak_metrics.tsv" final "$XDP_DIAG_LOG_PATH" "${MULTI_APP_PID_DIR:-/tmp}" || { record_failure final_soak_metrics "collector_failed"; exit 1; }
verify_soak_metrics "$OUTPUT_DIR/soak_metrics.tsv" || { record_failure final_soak_gate "$(gate_reason_or invalid_soak_metrics)"; exit 1; }
printf 'status=PASS\nfinished_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUTPUT_DIR/run_metadata.txt"
exit 0
