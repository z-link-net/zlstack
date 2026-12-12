#!/usr/bin/env bash
# Offline self-test for the strict AF_XDP benchmark gate.  This validates
# parser semantics only; it deliberately does not claim hardware readiness.

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=benchmark_gate_lib.sh
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

work_dir=$(mktemp -d "${TMPDIR:-/tmp}/zlstack-gate-test.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
backend_file="$work_dir/backend.log"
diag_file="$work_dir/daemon.log"
listener_file="$work_dir/listener.log"
conn_file="$work_dir/conn.log"

cat >"$backend_file" <<'EOF'
DIAG|requested_backend=af_xdp|effective_backend=af_xdp|backend_fallback=true|backend_degraded=true
DIAG|requested_backend=af_xdp|effective_backend=af_xdp|backend_fallback=false|backend_degraded=false
EOF
{
    for q in 0 1 2 3; do
        printf 'XSK_STATUS: queue=%s bind_ok=true map_registered=true\n' "$q"
        printf '[warning] XDP_DIAG|q=%s|rx_drop=0|rx_invalid=0|tx_invalid_kern=0|rx_ring_full=0|fill_empty=0|fill_lvl=32768|reserve_peak=0|rx_occ=0|tx_occ=0|cq_occ=0|tx_enqueue=4|tx_alloc=4|tx_submit=4|cq_completion=4|tx_region_used=0|tx_region_total=32768|tx_region_peak=4|tx_comp_lag_us=0|tx_comp_max_us=10|tx_free=4|tx_invalid_usr=0|tx_ring_full=0\n' "$q"
    done
} >"$diag_file"
cat >"$listener_file" <<'EOF'
LISTENER_LIFECYCLE|event=create|port=8080|id=101|shard=0
LISTENER_LIFECYCLE|event=destroy|port=8080|id=101|shard=0
EOF
cat >"$conn_file" <<'EOF'
CONN_LIFECYCLE: alloc=4 established=4 close=4 destroy=4 live=0 close_pending_gc=0
EOF

STARTED_AT=$(date +%s)
verify_real_af_xdp_files "$backend_file" "$diag_file" "$STARTED_AT" 4
verify_lifecycle_files "$conn_file" "$listener_file" "$STARTED_AT"

# Lent UMEM submits bypass the conventional tx-region allocator, so alloc may
# trail process-global submit. The queue-local gauge is not submit-completion.
printf 'XDP_DIAG|q=0|rx_drop=0|rx_invalid=0|tx_invalid_kern=0|rx_ring_full=0|fill_empty=0|tx_alloc=4|tx_submit=9|cq_completion=8|tx_free=8|tx_ring_full=0|tx_invalid_usr=0|tx_region_used=1|tx_region_total=32768\n' >>"$diag_file"
verify_af_xdp_diag_file "$diag_file" 4
printf 'XDP_DIAG|q=0|rx_drop=0|rx_invalid=0|tx_invalid_kern=0|rx_ring_full=0|fill_empty=0|tx_alloc=4|tx_submit=9|cq_completion=9|tx_free=9|tx_ring_full=0|tx_invalid_usr=0|tx_region_used=0|tx_region_total=32768\n' >>"$diag_file"
verify_af_xdp_quiescent "$diag_file" 4

# The newest per-queue line is authoritative.  An invalid newest line must
# fail even if an older line was valid.
printf 'XDP_DIAG|q=0|rx_drop=0|rx_invalid=0|tx_invalid_kern=0|rx_ring_full=0|fill_empty=0|tx_alloc=5|tx_submit=4|cq_completion=4|tx_free=4|tx_ring_full=0|tx_invalid_usr=0|tx_region_used=32769|tx_region_total=32768\n' >>"$diag_file"
if verify_af_xdp_diag_file "$diag_file" 4; then
    printf 'expected invalid latest queue record to fail\n' >&2
    exit 1
fi

# Listener lifecycle must use the supplied listener file, not the connection
# file, and a duplicate create for the same identity is invalid.
printf 'LISTENER_LIFECYCLE|event=create|port=8080|id=101|shard=0\n' >>"$listener_file"
if verify_listener_restart_file "$listener_file" 1; then
    printf 'expected duplicate listener create to fail\n' >&2
    exit 1
fi

printf 'benchmark gate self-test: PASS\n'
