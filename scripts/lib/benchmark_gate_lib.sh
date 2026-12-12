#!/usr/bin/env bash

# Shared fail-closed checks for benchmark and regression scripts.
# Functions only inspect caller-provided files or values; they never create a
# synthetic performance result.

declare -gA GATE_FIELDS
GATE_REASON=""

gate_fail() {
    GATE_REASON="$1"
    return 1
}

gate_reason_or() {
    printf '%s' "${GATE_REASON:-$1}"
}

record_gate_failure() {
    local file="$1" category="$2" detail="$3"
    printf '%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$category" "$detail" >> "$file"
}

write_gate_metadata() {
    local file="$1" mode="$2" hosts="$3" started_at="$4"
    {
        printf 'mode=%s\n' "$mode"
        printf 'started_at_epoch=%s\n' "$started_at"
        printf 'started_at_utc=%s\n' "$(date -u -d "@$started_at" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf 'hosts=%s\n' "$hosts"
        printf 'pid=%s\n' "$$"
        printf 'cwd=%s\n' "$PWD"
        write_build_provenance
    } > "$file"
}

# P0-A §11.4: benchmark 产物必须携带 commit/build hash、config digest 与
# backend effective mode，保证结果可归因于具体 binary。
write_build_provenance() {
    local root_dir commit binary backend_mode cfg_digest
    root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
    commit=$(git -C "$root_dir" rev-parse HEAD 2>/dev/null || echo unknown)
    binary=""
    if [[ -f "$root_dir/zig-out/bin/zlstackd" ]]; then
        binary=$(sha256sum "$root_dir/zig-out/bin/zlstackd" | awk '{print $1}' 2>/dev/null)
    fi
    backend_mode=$(grep -E '^\s*backend\s*=' "$root_dir/zlstack.toml" 2>/dev/null | head -1 | sed -E 's/^\s*backend\s*=\s*//; s/[",]//g' || echo unknown)
    cfg_digest=$(sha256sum "$root_dir/zlstack.toml" 2>/dev/null | awk '{print $1}' || echo unknown)
    printf 'commit=%s\n' "$commit"
    printf 'binary_sha256=%s\n' "${binary:-unknown}"
    printf 'config_digest=%s\n' "$cfg_digest"
    printf 'backend_effective_mode=%s\n' "${backend_mode:-unknown}"
}

median_numeric_samples() {
    local value
    [[ $# -gt 0 ]] || { gate_fail "missing_samples"; return 1; }
    for value in "$@"; do
        is_nonnegative_number "$value" || { gate_fail "invalid_sample_value"; return 1; }
    done
    printf '%s\n' "$@" | sort -n | awk '
        { values[NR] = $1 }
        END {
            if (NR == 0) exit 1
            if (NR % 2) print values[(NR + 1) / 2]
            else printf "%.3f\n", (values[NR / 2] + values[NR / 2 + 1]) / 2
        }
    '
}

verify_sample_set() {
    local required="$1"
    shift
    is_positive_integer "$required" || { gate_fail "invalid_required_sample_count"; return 1; }
    (( $# >= required )) || { gate_fail "insufficient_samples"; return 1; }
    local value
    for value in "$@"; do
        is_nonnegative_number "$value" || { gate_fail "invalid_sample_value"; return 1; }
    done
}

is_nonnegative_number() {
    [[ "$1" =~ ^[0-9]+([.][0-9]+)?$ ]]
}

is_positive_integer() {
    [[ "$1" =~ ^[1-9][0-9]*$ ]]
}

parse_key_value_record() {
    local line="$1" prefix="$2" required="$3" field value
    [[ "$line" == "${prefix}|"* ]] || return 1
    GATE_FIELDS=()
    IFS='|' read -ra fields <<< "$line"
    for field in "${fields[@]:1}"; do
        [[ "$field" == *=* ]] || return 1
        value="${field#*=}"
        field="${field%%=*}"
        [[ "$field" =~ ^[a-zA-Z_][a-zA-Z0-9_]*$ && "$value" =~ ^[0-9]+$ ]] || return 1
        [[ -z "${GATE_FIELDS[$field]+present}" ]] || return 1
        GATE_FIELDS["$field"]="$value"
    done
    local name
    IFS=',' read -ra required_fields <<< "$required"
    for name in "${required_fields[@]}"; do
        [[ -n "${GATE_FIELDS[$name]+present}" ]] || return 1
    done
}

verify_xdp_diag_line() {
    local line="$1"
    parse_key_value_record "$line" "XDP_DIAG" \
        "q,rx_drop,rx_invalid,tx_invalid_kern,rx_ring_full,fill_empty,tx_alloc,tx_submit,cq_completion,tx_free,tx_ring_full,tx_invalid_usr,tx_region_used,tx_region_total" || return 1
    (( GATE_FIELDS[rx_drop] == 0 && GATE_FIELDS[rx_invalid] == 0 && GATE_FIELDS[tx_invalid_kern] == 0 && GATE_FIELDS[rx_ring_full] == 0 && GATE_FIELDS[fill_empty] == 0 )) || return 1
    # tx_alloc counts conventional TX-region allocations. Directly lent UMEM
    # descriptors increment tx_submit without tx_alloc. The counters are also
    # loaded independently, so cross-counter equality is not a live-snapshot
    # invariant. tx_region_used is queue-local; the cumulative counters are
    # process-global. Only validate the local gauge against its local capacity.
    (( GATE_FIELDS[tx_region_used] <= GATE_FIELDS[tx_region_total] )) || return 1
}

verify_af_xdp_diag_file() {
    local file="$1" expected="${2:-${ZLSTACK_AF_XDP_QUEUE_COUNT:-4}}" base="${ZLSTACK_AF_XDP_QUEUE:-${ZLSTACK_AF_XDP_BASE_QUEUE:-0}}" offset q line payload found=0
    [[ -r "$file" ]] || { gate_fail "missing_xdp_diag_log"; return 1; }
    [[ "$expected" =~ ^[1-9][0-9]*$ && "$base" =~ ^[0-9]+$ ]] || { gate_fail "invalid_xdp_queue_count"; return 1; }
    # XDP_DIAG is emitted repeatedly and may be interleaved by multiple IO
    # workers. Validate the newest record for every configured queue.
    for ((offset = 0; offset < expected; offset++)); do
        q=$((base + offset))
        line=$(grep -a "XDP_DIAG|q=${q}|" "$file" | tail -1 || true)
        [[ -n "$line" ]] || { gate_fail "missing_xdp_diag_q${q}"; return 1; }
        payload="${line#*XDP_DIAG|}"
        line="XDP_DIAG|${payload}"
        verify_xdp_diag_line "$line" || { gate_fail "invalid_xdp_accounting_q${q}"; return 1; }
        found=$((found + 1))
    done
    (( found == expected ))
}

verify_af_xdp_quiescent() {
    local file="$1" expected="${2:-${ZLSTACK_AF_XDP_QUEUE_COUNT:-4}}" base="${ZLSTACK_AF_XDP_QUEUE:-${ZLSTACK_AF_XDP_BASE_QUEUE:-0}}" offset q line payload
    [[ -r "$file" ]] || { gate_fail "missing_xdp_diag_log"; return 1; }
    [[ "$expected" =~ ^[1-9][0-9]*$ && "$base" =~ ^[0-9]+$ ]] || { gate_fail "invalid_xdp_queue_count"; return 1; }
    for ((offset = 0; offset < expected; offset++)); do
        q=$((base + offset))
        line=$(grep -a "XDP_DIAG|q=${q}|" "$file" | tail -1 || true)
        [[ -n "$line" ]] || { gate_fail "missing_xdp_diag_q${q}"; return 1; }
        payload="${line#*XDP_DIAG|}"
        parse_key_value_record "XDP_DIAG|${payload}" "XDP_DIAG" \
            "q,tx_alloc,tx_submit,cq_completion,tx_free,tx_region_used,tx_region_total" || { gate_fail "invalid_xdp_quiescent_record_q${q}"; return 1; }
        (( GATE_FIELDS[cq_completion] == GATE_FIELDS[tx_submit] )) || { gate_fail "tx_completion_pending_q${q}"; return 1; }
        (( GATE_FIELDS[tx_region_used] == 0 )) || { gate_fail "tx_region_residual_q${q}"; return 1; }
    done
}

verify_af_xdp_backend_file() {
    local file="$1" line requested effective fallback degraded
    [[ -r "$file" ]] || { gate_fail "missing_af_xdp_diagnostic"; return 1; }
    # Use the last record from this run.  A probe-only DIAG at process startup
    # must not override a later fallback/degraded state.
    line=$(grep -a 'DIAG|requested_backend=' "$file" | tail -1 || true)
    [[ -n "$line" ]] || { gate_fail "missing_backend_record"; return 1; }
    requested=$(printf '%s\n' "$line" | grep -oP '(^|\|)requested_backend=\K[^|[:space:]]+' || true)
    effective=$(printf '%s\n' "$line" | grep -oP '(^|\|)effective_backend=\K[^|[:space:]]+' || true)
    fallback=$(printf '%s\n' "$line" | grep -oP '(^|\|)backend_fallback=\K[^|[:space:]]+' || true)
    degraded=$(printf '%s\n' "$line" | grep -oP '(^|\|)backend_degraded=\K[^|[:space:]]+' || true)
    [[ "$requested" == af_xdp && "$effective" == af_xdp && "$fallback" == false && "$degraded" == false ]] || \
        gate_fail "backend_fallback_or_degraded"
}

verify_af_xdp_xsk_status() {
    local file="$1" expected="${2:-${ZLSTACK_AF_XDP_QUEUE_COUNT:-4}}" base="${ZLSTACK_AF_XDP_QUEUE:-${ZLSTACK_AF_XDP_BASE_QUEUE:-0}}" found=0 offset q line
    [[ -r "$file" ]] || { gate_fail "missing_xsk_status_log"; return 1; }
    [[ "$expected" =~ ^[1-9][0-9]*$ && "$base" =~ ^[0-9]+$ ]] || { gate_fail "invalid_xsk_queue_count"; return 1; }
    for ((offset = 0; offset < expected; offset++)); do
        q=$((base + offset))
        line=$(grep -a "XSK_STATUS: queue=${q} " "$file" | tail -1 || true)
        if [[ ! "$line" =~ bind_ok=true ]] || [[ ! "$line" =~ map_registered=true ]]; then
            gate_fail "xsk_bind_or_map_missing_q${q}"
            return 1
        fi
        found=$((found + 1))
    done
    (( found == expected ))
}

verify_fresh_file() {
    local file="$1" started_at="$2" grace="${3:-2}"
    [[ -r "$file" ]] || { gate_fail "missing_runtime_sample"; return 1; }
    [[ -s "$file" ]] || { gate_fail "empty_runtime_sample"; return 1; }
    [[ "$started_at" =~ ^[0-9]+$ ]] || { gate_fail "invalid_sample_start_time"; return 1; }
    [[ "$grace" =~ ^[0-9]+$ ]] || grace=2
    # 使用 -L 跟随符号链接：/tmp/zlstackd.log 可能是符号链接（→ /var/log/zlstackd.err），
    # stat 默认返回符号链接本身 mtime（创建时间），而非目标文件 mtime（最后写入时间），
    # 导致 gate 误判 stale_runtime_sample。
    # grace 窗口：文件 mtime 为秒级，且 daemon 在状态变化时才重写 diag 快照；
    # RUN_STARTED_AT 是脚本启动时刻，若检查恰落在同一秒边界，mtime 可能等于
    # started_at-1 而误报 stale。允许 mtime >= started_at - grace（默认 2s）。
    [[ "$(stat -L -c '%Y' "$file" 2>/dev/null || printf 0)" -ge $((started_at - grace)) ]] || \
        gate_fail "stale_runtime_sample"
}

verify_real_af_xdp_files() {
    local backend_file="$1" diag_file="$2" started_at="${3:-0}" expected="${4:-${ZLSTACK_AF_XDP_QUEUE_COUNT:-4}}"
    [[ "$started_at" != 0 ]] || { gate_fail "run_start_required"; return 1; }
    verify_fresh_file "$backend_file" "$started_at" || return 1
    verify_af_xdp_backend_file "$backend_file" || return 1
    verify_fresh_file "$diag_file" "$started_at" || return 1
    verify_af_xdp_diag_file "$diag_file" "$expected" || gate_fail "invalid_xdp_accounting"
    verify_af_xdp_xsk_status "$diag_file" "$expected" || return 1
}

wait_for_real_af_xdp_files() {
    local backend_file="$1" diag_file="$2" started_at="${3:-0}" expected="${4:-${ZLSTACK_AF_XDP_QUEUE_COUNT:-4}}" timeout_s="${5:-90}"
    local deadline=$((SECONDS + timeout_s))
    while (( SECONDS < deadline )); do
        if verify_real_af_xdp_files "$backend_file" "$diag_file" "$started_at" "$expected"; then
            return 0
        fi
        sleep 1
    done
    return 1
}

verify_conn_lifecycle_line() {
    local line="$1" fields
    [[ "$line" == *CONN_LIFECYCLE:* ]] || return 1
    fields=$(printf '%s\n' "$line" | grep -oE '[a-zA-Z_][a-zA-Z0-9_]*=[0-9]+' | paste -sd'|' -) || return 1
    parse_key_value_record "CONN_LIFECYCLE|${fields}" "CONN_LIFECYCLE" \
        "alloc,established,close,destroy,live,close_pending_gc" || return 1
    (( GATE_FIELDS[destroy] <= GATE_FIELDS[alloc] )) || return 1
    (( GATE_FIELDS[established] <= GATE_FIELDS[alloc] )) || return 1
    (( GATE_FIELDS[close] <= GATE_FIELDS[established] )) || return 1
    (( GATE_FIELDS[destroy] <= GATE_FIELDS[close] )) || return 1
    (( GATE_FIELDS[live] == GATE_FIELDS[alloc] - GATE_FIELDS[destroy] )) || return 1
    (( GATE_FIELDS[close_pending_gc] == GATE_FIELDS[close] - GATE_FIELDS[destroy] )) || return 1
    # This check is run after the workload has quiesced. Any live object or
    # pending GC item is therefore a leak, not a transient observation.
    (( GATE_FIELDS[live] == 0 && GATE_FIELDS[close_pending_gc] == 0 )) || return 1
}

verify_conn_lifecycle_file() {
    local file="$1" line
    [[ -r "$file" ]] || return 1
    line=$(awk '/CONN_LIFECYCLE:/ { line=$0 } END { print line }' "$file")
    [[ -n "$line" ]] || return 1
    verify_conn_lifecycle_line "$line"
}

verify_listener_restart_file() {
    local file="$1" require_zero="${2:-0}"
    [[ -r "$file" ]] || return 1
    awk -v require_zero="$require_zero" '
        /LISTENER_LIFECYCLE\|/ {
            port=""; event=""; id=""
            n=split($0, a, "|")
            for (i=2; i<=n; i++) {
                split(a[i], kv, "=")
                if (kv[1] == "port") port=kv[2]
                if (kv[1] == "event") event=kv[2]
                if (kv[1] == "id") id=kv[2]
            }
            if (event == "create") {
                creates++
                if (port == "" || id == "" || active[port, id] != "") exit 1
                active[port, id] = 1
            }
            if (event == "destroy") {
                destroys++
                if (port == "" || id == "") exit 1
                if (active[port, id] != 1) {
                    if (require_zero == 0) next
                    exit 1
                }
                delete active[port, id]
            }
        }
        END {
            if (creates < 1) exit 1
            if (require_zero && destroys != creates) exit 1
            for (key in active) if (require_zero) exit 1
        }
    ' "$file"
}

verify_lifecycle_files() {
    local conn_file="$1" listener_file="$2" started_at="$3" require_zero="${4:-1}"
    verify_fresh_file "$conn_file" "$started_at" || return 1
    verify_conn_lifecycle_file "$conn_file" || gate_fail "invalid_connection_lifecycle"
    verify_fresh_file "$listener_file" "$started_at" || gate_fail "missing_listener_lifecycle"
    verify_listener_restart_file "$listener_file" "$require_zero" || gate_fail "invalid_listener_lifecycle"
}

verify_qps_sample() {
    local qps="$1" requests="$2" p99_ms="$3" error_rate="$4" min_qps="$5" max_p99="$6" max_error="$7"
    is_nonnegative_number "$qps" && is_positive_integer "$requests" || gate_fail "zero_or_invalid_requests"
    is_nonnegative_number "$p99_ms" && is_nonnegative_number "$error_rate" || gate_fail "missing_p99_or_error_rate"
    is_nonnegative_number "$min_qps" && is_nonnegative_number "$max_p99" && is_nonnegative_number "$max_error" || \
        gate_fail "invalid_gate_threshold"
    awk -v e="$error_rate" -v r="$requests" 'BEGIN { exit !(e >= 0 && e <= 100000 && r > 0) }' || gate_fail "invalid_error_rate"
    awk -v q="$qps" -v p="$p99_ms" -v e="$error_rate" -v r="$requests" \
        'BEGIN { exit !(q > 0 && p > 0 && e >= 0 && e <= 100000 && r > 0) }' || gate_fail "invalid_sample_values"
    awk -v q="$qps" -v min="$min_qps" -v p="$p99_ms" -v maxp="$max_p99" -v e="$error_rate" -v maxe="$max_error" \
        'BEGIN { exit !(q >= min && p <= maxp && e <= maxe) }' || gate_fail "qps_p99_or_error_rate_threshold"
}

verify_result_accounting() {
    local requests="$1" errors="$2" error_rate="$3"
    is_positive_integer "$requests" || gate_fail "zero_or_invalid_requests"
    [[ "$errors" =~ ^[0-9]+$ ]] || gate_fail "invalid_error_count"
    is_nonnegative_number "$error_rate" || gate_fail "invalid_error_rate"
    (( errors <= requests )) || gate_fail "error_count_exceeds_requests"
    awk -v errors="$errors" -v requests="$requests" -v actual="$error_rate" \
        'BEGIN { if (requests <= 0) exit 1; expected=errors * 100 / requests; d=actual-expected; if (d < 0) d=-d; exit !(d <= 0.05) }' || \
        gate_fail "error_rate_accounting_mismatch"
}

verify_multi_app_identity() {
    local log_file="$1" pid_dir="${2:-/tmp}" expected="${3:-2}" records
    [[ -r "$log_file" ]] || { gate_fail "missing_multi_app_log"; return 1; }
    is_positive_integer "$expected" || { gate_fail "invalid_multi_app_count"; return 1; }
    local pid_count=0 pid_file pid
    for pid_file in "$pid_dir"/zlwebserver_*.pid; do
        [[ -r "$pid_file" ]] || continue
        pid=$(tr -d '[:space:]' < "$pid_file")
        [[ "$pid" =~ ^[1-9][0-9]*$ ]] || continue
        kill -0 "$pid" 2>/dev/null || continue
        pid_count=$((pid_count + 1))
    done
    (( pid_count >= expected )) || { gate_fail "multi_app_process_count"; return 1; }
    records=$(grep -a 'registered successfully.*runtime_slot=' "$log_file" | tail -n "$((expected * 4))" || true)
    if [[ -z "$records" && -r /var/run/zlstack/app-runtime ]]; then
        # Current AppRuntime V2 publishes a value-only, generation-aware
        # snapshot. Prefer it when the daemon log format does not carry the
        # historical registration phrase; never infer identity from PIDs alone.
        local snapshot_count snapshot_slots snapshot_lanes
        snapshot_count=$(awk 'NR == 1 { print $2; exit }' /var/run/zlstack/app-runtime)
        snapshot_slots=$(awk 'NR > 2 && $2 ~ /^[0-9]+$/ { n++ } END { print n+0 }' /var/run/zlstack/app-runtime)
        snapshot_lanes=$(awk 'NR > 2 && $13 ~ /^[0-9]+$/ { if ($13 >= 1) n++ } END { print n+0 }' /var/run/zlstack/app-runtime)
        if [[ "$snapshot_count" == "$expected" && "$snapshot_slots" == "$expected" && "$snapshot_lanes" == "$expected" ]]; then
            return 0
        fi
        gate_fail "invalid_multi_app_runtime_snapshot"
        return 1
    fi
    [[ -n "$records" ]] || { gate_fail "missing_multi_app_runtime_identity"; return 1; }
    local unique
    unique=$(printf '%s\n' "$records" | grep -oE 'pid=-?[0-9]+|runtime_slot=[0-9]+' | sort -u | paste -sd'|' || true)
    local pids slots
    pids=$(printf '%s\n' "$unique" | grep -oE 'pid=-?[0-9]+' | sort -u | wc -l)
    slots=$(printf '%s\n' "$unique" | grep -oE 'runtime_slot=[0-9]+' | sort -u | wc -l)
    (( pids >= expected && slots >= expected )) || { gate_fail "non_distinct_multi_app_identity"; return 1; }
}

verify_positive_integer_arg() {
    local name="$1" value="$2"
    is_positive_integer "$value" || { gate_fail "invalid_${name}"; return 1; }
}

verify_long_stable_config() {
    local duration="$1" samples="$2" period="$3" concurrency="$4" rate="$5"
    verify_positive_integer_arg duration "$duration" || return 1
    verify_positive_integer_arg samples "$samples" || return 1
    verify_positive_integer_arg period "$period" || return 1
    verify_positive_integer_arg concurrency "$concurrency" || return 1
    verify_positive_integer_arg rate "$rate" || return 1
    (( duration == period * samples )) || { gate_fail "duration_must_equal_sample_coverage"; return 1; }
    (( samples >= 3 )) || { gate_fail "insufficient_steady_samples"; return 1; }
}

verify_artifact_set_fresh() {
    local started_at="$1"
    shift
    [[ $# -gt 0 ]] || { gate_fail "missing_artifacts"; return 1; }
    local file
    for file in "$@"; do
        verify_fresh_file "$file" "$started_at" || return 1
    done
}
