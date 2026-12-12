#!/usr/bin/env bash
# Collect one machine-readable lifecycle/resource sample for long-stability runs.
# This is evidence collection only; the caller still decides the acceptance gate.

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

output=${1:?output TSV path}
sample=${2:?sample number}
log_file=${3:-/tmp/zlstackd.log}
pid_dir=${4:-/tmp}
[[ -r "$log_file" ]] || { printf 'missing_log=%s\n' "$log_file" >&2; exit 1; }

now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
read_metric() {
    local pattern=$1 value
    value=$(grep -aE "$pattern" "$log_file" 2>/dev/null | tail -1 | grep -oE '[0-9]+' | tail -1 || true)
    [[ -n "$value" ]] || { printf 'missing_metric=%s\n' "$pattern" >&2; exit 1; }
    printf '%s' "$value"
}

# Hits are non-fatal: if the daemon does not emit the field (telemetry evolved),
# return 0 so the soak can still verify lifecycle/leak/durability invariants.
read_metric_opt() {
    local pattern=$1 value
    value=$(grep -aE "$pattern" "$log_file" 2>/dev/null | tail -1 | grep -oE '[0-9]+' | tail -1 || true)
    printf '%s' "${value:-0}"
}
proc_metric() {
    local pid=$1 field=$2
    [[ "$pid" =~ ^[1-9][0-9]*$ && -r "/proc/$pid/status" ]] || { printf '0'; return; }
    awk -v f="$field" '$1 == f":" { print $2; exit }' "/proc/$pid/status" 2>/dev/null || printf '0'
}
fd_count() {
    local pid=$1
    [[ "$pid" =~ ^[1-9][0-9]*$ && -d "/proc/$pid/fd" ]] || { printf '0'; return; }
    find "/proc/$pid/fd" -mindepth 1 -maxdepth 1 -printf . 2>/dev/null | wc -c
}

zl_pid=$(cat "$pid_dir/zlstackd.pid" 2>/dev/null || true)
[[ "$zl_pid" =~ ^[1-9][0-9]*$ && -d "/proc/$zl_pid" ]] || { printf 'missing_live_daemon_pid\n' >&2; exit 1; }
app_pids=()
for pid_file in "$pid_dir"/zlwebserver_*.pid; do
    [[ -r "$pid_file" ]] || continue
    pid=$(tr -d '[:space:]' < "$pid_file")
    [[ "$pid" =~ ^[1-9][0-9]*$ && -d "/proc/$pid" ]] && app_pids+=("$pid")
done
(( ${#app_pids[@]} >= 1 )) || { printf 'missing_live_app_pid\n' >&2; exit 1; }

zl_rss=$(proc_metric "$zl_pid" VmRSS)
zl_threads=$(proc_metric "$zl_pid" Threads)
zl_fds=$(fd_count "$zl_pid")
app_rss=0
app_threads=0
app_fds=0
for pid in "${app_pids[@]}"; do
    app_rss=$((app_rss + $(proc_metric "$pid" VmRSS)))
    app_threads=$((app_threads + $(proc_metric "$pid" Threads)))
    app_fds=$((app_fds + $(fd_count "$pid")))
done

conn=$(grep -a 'CONN_LIFECYCLE:' "$log_file" 2>/dev/null | tail -1 || true)
live=$(printf '%s\n' "$conn" | grep -oP '\blive=\K[0-9]+' || printf 0)
close_pending=$(printf '%s\n' "$conn" | grep -oP 'close_pending_gc=\K[0-9]+' || printf 0)
alloc=$(printf '%s\n' "$conn" | grep -oP '\balloc=\K[0-9]+' || printf 0)
destroy=$(printf '%s\n' "$conn" | grep -oP '\bdestroy=\K[0-9]+' || printf 0)

printf 'sample=%s\ttimestamp=%s\tapp_count=%s\tzlstackd_pid=%s\tzlstackd_rss_kb=%s\tzlstackd_threads=%s\tzlstackd_fds=%s\tapp_rss_kb=%s\tapp_threads=%s\tapp_fds=%s\tconn_alloc=%s\tconn_destroy=%s\tlive_connections=%s\tclose_pending_gc=%s\tflow_active=%s\tshm_retry=%s\tshm_pending=%s\tcompletion_backlog=%s\tfree_backlog=%s\tdetached_active=%s\treclaim_active=%s\tbackend_fallback=%s\tbackend_degraded=%s\n' \
    "$sample" "$now" "${#app_pids[@]}" "$zl_pid" "$zl_rss" "$zl_threads" "$zl_fds" "$app_rss" "$app_threads" "$app_fds" "$alloc" "$destroy" "$live" "$close_pending" \
    "$(read_metric_opt 'FLOWS=[0-9]+|flow_active=')" "$(read_metric_opt 'shm_full=|shm_fail=|shm_retry=')" "$(read_metric_opt 'shm_slice=|shm_pending=')" \
    "$(read_metric_opt 'completion_depth=|cq_occ=')" "$(read_metric_opt 'free_overflow=|free_pending=')" "$(read_metric_opt 'detached_pending=|detached_active=')" "$(read_metric_opt 'reclaimed=|reclaim_active=')" \
    "$(grep -a 'backend_fallback=' "$log_file" 2>/dev/null | tail -1 | grep -oP 'backend_fallback=\K[^|[:space:]]+' || printf 0)" \
    "$(grep -a 'backend_degraded=' "$log_file" 2>/dev/null | tail -1 | grep -oP 'backend_degraded=\K[^|[:space:]]+' || printf 0)" >> "$output"
