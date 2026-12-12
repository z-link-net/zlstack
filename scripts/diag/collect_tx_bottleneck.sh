#!/usr/bin/env bash
# collect_tx_bottleneck.sh — TX/completion 瓶颈只读快照采集
# 用法：./scripts/diag/collect_tx_bottleneck.sh [参数]。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

# Read-only snapshot for the TX/completion bottleneck loop.  It deliberately
# consumes the daemon's existing diagnostics so collection does not add work to
# the packet path.
STACK_LOG="${1:-/tmp/zlstackd.log}"
WEB_LOG="${2:-/tmp/zlwebserver.log}"

if [[ ! -f "$STACK_LOG" ]]; then
    echo "missing stack log: $STACK_LOG" >&2
    exit 1
fi

latest_xdp=$(rg 'XDP_DIAG\\|' "$STACK_LOG" | tail -n 64 || true)
if [[ -z "$latest_xdp" ]]; then
    echo "no XDP_DIAG samples in $STACK_LOG" >&2
else
    printf '%s\n' "$latest_xdp" | awk '
    function val(key, line, n, a) {
        n = split(line, a, "|");
        for (i = 1; i <= n; i++) if (a[i] ~ ("^" key "=")) { sub("^" key "=", "", a[i]); return a[i] }
        return ""
    }
    {
        q = val("q", $0); used = val("tx_region_used", $0) + 0;
        peak = val("tx_region_peak", $0) + 0; lag = val("tx_comp_lag_us", $0) + 0;
        maxlag = val("tx_comp_max_us", $0) + 0; ring = val("tx_ring_full", $0) + 0;
        cq = val("cq_occ", $0) + 0;
        if (!(q in seen) || used > used_q[q]) used_q[q] = used;
        if (!(q in seen) || peak > peak_q[q]) peak_q[q] = peak;
        if (!(q in seen) || lag > lag_q[q]) lag_q[q] = lag;
        if (!(q in seen) || maxlag > maxlag_q[q]) maxlag_q[q] = maxlag;
        if (!(q in seen) || ring > ring_q[q]) ring_q[q] = ring;
        if (!(q in seen) || cq > cq_q[q]) cq_q[q] = cq;
        seen[q] = 1;
    }
    END {
        print "metric\tvalue";
        for (q in seen) {
            print "q" q ".tx_region_used\t" used_q[q];
            print "q" q ".tx_region_peak\t" peak_q[q];
            print "q" q ".tx_comp_lag_us\t" lag_q[q];
            print "q" q ".tx_comp_max_us\t" maxlag_q[q];
            print "q" q ".tx_ring_full\t" ring_q[q];
            print "q" q ".completion_depth\t" cq_q[q];
        }
    }'
fi

echo '--- latest pipeline/mailbox diagnostics ---'
rg 'PIPELINE_STAGES|PIPELINE_FLOW|RETRY_REASON|PIPELINE.*depth|CONN_LIFECYCLE' "$STACK_LOG" | tail -n 40 || true

if [[ -f "$WEB_LOG" ]]; then
    echo '--- latest webserver send diagnostics ---'
    rg 'send_wouldblock|LIFECYCLE_METRICS|APP_PIPELINE' "$WEB_LOG" | tail -n 20 || true
fi
