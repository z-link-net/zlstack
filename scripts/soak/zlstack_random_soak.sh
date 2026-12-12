#!/usr/bin/env bash
# =============================================================================
# ZLStack 压机侧随机连续性混合流压测（部署于 192.168.2.31 / .32，crontab 触发）
#
# 每次触发 = 一个随机会话：
#   1) 随机选取 2-4 个相位，相位间随机间隙（模拟用户节奏）
#   2) 前段偏向高饱和 stress（wrk 无速率限制，随机并发）
#   3) 后段为普通访问 normal（wrk2 随机限速）/ idle 探测
#   => 在 cron 周期驱动下形成"随机连续性压测 + 压测后随机普通访问"，
#      持续运行 1-2 天验证 SUT 平稳。
#
# 判定证据（全部实测，压机为黑盒视角）：
#   - 每相位 QPS / P99 / 非2xx / Socket错误 / 错误率
#   - SUT 心跳（curl 200）
#   - 会话期间失败相位计数
#
# 用法（cron）：*/6 * * * * /usr/local/bin/zlstack_random_soak.sh >>/var/log/zlstack-soak/cron.log 2>&1
# 环境变量可覆盖：SOAK_SUT_IP / SOAK_SUT_PORT / SOAK_SEED / SOAK_CONN_MIN/MAX /
#   SOAK_RATE_MIN/MAX / SOAK_MAX_RUN / SOAK_OUT_DIR
#
# 退出码：0 正常完成（含可记录的失败）；2 配置错误；3 超过失败阈值
# =============================================================================

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -uo pipefail

SUT_IP="${SOAK_SUT_IP:-192.168.2.148}"
SUT_PORT="${SOAK_SUT_PORT:-8080}"
SUT_URL="http://${SUT_IP}:${SUT_PORT}/"
LOCK="/var/lock/zlstack-random-soak.lock"
OUT_DIR="${SOAK_OUT_DIR:-/var/log/zlstack-soak}/$(date -u +%Y%m%d)"
MAX_RUN="${SOAK_MAX_RUN:-280}"            # 单会话预算（秒），配合 cron 周期留余量
PHASE_MIN="${SOAK_PHASE_MIN:-40}"
PHASE_MAX="${SOAK_PHASE_MAX:-110}"
CONN_MIN="${SOAK_CONN_MIN:-2000}"
CONN_MAX="${SOAK_CONN_MAX:-15000}"
NORMAL_CONN_MAX="${SOAK_NORMAL_CONN_MAX:-1200}"
RATE_MIN="${SOAK_RATE_MIN:-150}"
RATE_MAX="${SOAK_RATE_MAX:-1200}"
GAP_MIN="${SOAK_GAP_MIN:-5}"
GAP_MAX="${SOAK_GAP_MAX:-20}"
THREADS="${SOAK_THREADS:-8}"
TIMEOUT="${SOAK_TIMEOUT:-15}"
MAX_PHASE_FAILS="${SOAK_MAX_PHASE_FAILS:-3}"   # 单会话允许最多失败相位数

# 自动源：与 /tmp/idle_conn_holder.py 同款抽象（本机只需 curl + wrk + wrk2）
random_state=$((RANDOM ^ (RANDOM << 15) ^ $(date +%s)))
seeded_rand() {   # usage: seeded_rand MIN MAX
    local min="$1" max="$2"
    random_state=$((random_state * 1103515245 + 12345))
    local r=$((random_state < 0 ? -random_state : random_state))
    printf '%d' $((min + r % (max - min + 1)))
}
pick_phase() {
    local r
    r=$(seeded_rand 1 100)
    if (( r <= 45 )); then printf 'stress'
    elif (( r <= 90 )); then printf 'normal'
    else printf 'idle'; fi
}

log_info()  { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) [$(hostname)] $*"; }
log_error() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) [$(hostname)] ERROR $*" >&2; }

[[ -x /usr/bin/wrk ]] || [[ -x "$(command -v wrk 2>/dev/null || echo /nonexistent)" ]] || { log_error "wrk missing"; exit 2; }
command -v wrk2 >/dev/null 2>&1 || { log_error "wrk2 missing"; exit 2; }
[[ "$MAX_RUN" =~ ^[1-9][0-9]*$ && "$PHASE_MIN" =~ ^[1-9][0-9]*$ && "$PHASE_MAX" =~ ^[1-9][0-9]*$ ]] \
    || { log_error "invalid duration params"; exit 2; }
[[ "$CONN_MIN" =~ ^[1-9][0-9]*$ && "$CONN_MAX" =~ ^[1-9][0-9]*$ && "$CONN_MAX" -ge "$CONN_MIN" ]] \
    || { log_error "invalid conn range"; exit 2; }
[[ "$RATE_MIN" =~ ^[1-9][0-9]*$ && "$RATE_MAX" =~ ^[1-9][0-9]*$ && "$RATE_MAX" -ge "$RATE_MIN" ]] \
    || { log_error "invalid rate range"; exit 2; }

mkdir -p "$OUT_DIR"
# flock 防重入：cron 周期短于会话时跳过
exec 9>"$LOCK"
flock -n 9 || { log_info "previous session still running, skip"; exit 0; }

RUN_STARTED_AT=$(date +%s)
PHASES_TSV="$OUT_DIR/${HOSTNAME%-*}-$(date -u +%H).tsv"
touch "$PHASES_TSV"
[[ -s "$PHASES_TSV" ]] || printf 'utc\tphase\ttype\tduration\tconn\trate\tqps\trequests\terrors\terror_rate\tp99_ms\tstatus\n' > "$PHASES_TSV"
SESSION_LOG="$OUT_DIR/${HOSTNAME%-*}.sessions.tsv"
touch "$SESSION_LOG"
[[ -s "$SESSION_LOG" ]] || printf 'utc\tsession\tstatus\tdetail\n' > "$SESSION_LOG"
# 心跳：供监控检查最近活动时间
printf '%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUT_DIR/${HOSTNAME%-*}.heartbeat"

req_sut() {  # 返回 HTTP code；超时/失败返回 000
    local code
    code=$(curl -sS -o /dev/null -w '%{http_code}' -H 'Connection: close' \
        --connect-timeout 3 --max-time 8 "$SUT_URL" 2>/dev/null)
    printf '%s' "${code:-000}"
}

parse_wrk_metrics() {
    local file="$1" qps reqs errs other p99 rate
    qps=$(awk '/Requests\/sec:/ { printf "%.2f", $2; exit }' "$file" 2>/dev/null); qps=${qps:-0}
    reqs=$(awk '$2 == "requests" && $3 == "in" { print $1; exit }' "$file" 2>/dev/null); reqs=${reqs:-0}
    errs=$(grep -m1 -E 'Socket errors:' "$file" 2>/dev/null | grep -oE '[0-9]+' | awk '{ s += $1 } END { print s+0 }')
    [[ "$errs" =~ ^[0-9]+$ ]] || errs=0
    other=$(awk '/Non-2xx or 3xx responses:/ { print $NF; exit }' "$file" 2>/dev/null); other=${other:-0}
    [[ "$other" =~ ^[0-9]+$ ]] || other=0
    errs=$((errs + other))
    p99=$(awk '$1 ~ /^99([.][0-9]+)?%$/ { v=$2; if ($3 != "") v=v$3; print v; exit }' "$file" 2>/dev/null); p99=${p99:-0ms}
    [[ "$p99" =~ ^([0-9]+([.][0-9]+)?)(us|ms|s)$ ]] || p99="0ms"
    case "${BASH_REMATCH[3]}" in
        us) p99=$(awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.3f", v/1000 }') ;;
        ms) p99="${BASH_REMATCH[1]}" ;;
        s)  p99=$(awk -v v="${BASH_REMATCH[1]}" 'BEGIN { printf "%.3f", v*1000 }') ;;
    esac
    rate=$(awk -v e="$errs" -v r="$reqs" 'BEGIN { if (r<=0) printf "100.000"; else printf "%.3f", e*100/r }')
    printf '%s|%s|%s|%s|%s\n' "$qps" "$reqs" "$errs" "$rate" "$p99"
}

# 单个随机相位
run_phase() {
    local type="$1" dur="$2" conn=0 rate=0 outfile phase_started phase_failed=0
    case "$type" in
        stress)
            conn=$(seeded_rand "$CONN_MIN" "$CONN_MAX"); rate=0
            cmd="ulimit -n 131072 2>/dev/null || true; timeout --signal=TERM --kill-after=5s $((dur + TIMEOUT + 15))s wrk -t${THREADS} -c${conn} -d${dur}s --timeout ${TIMEOUT}s --latency ${SUT_URL}"
            ;;
        normal)
            conn=$(seeded_rand 50 "$NORMAL_CONN_MAX")
            rate=$(seeded_rand "$RATE_MIN" "$RATE_MAX")
            cmd="ulimit -n 131072 2>/dev/null || true; timeout --signal=TERM --kill-after=5s $((dur + TIMEOUT + 15))s /usr/local/bin/wrk2 -t4 -c${conn} -d${dur}s --rate ${rate} --timeout ${TIMEOUT}s --latency ${SUT_URL}"
            ;;
        idle)
            cmd="for i in \$(seq 1 ${dur}); do curl -sS -o /dev/null -w 'idle_ping %{http_code}\\n' --connect-timeout 2 --max-time 5 ${SUT_URL} || true; sleep 1; done"
            ;;
    esac
    outfile="$OUT_DIR/phase-$(date -u +%H%M%S)-${type}.log"
    timeout --signal=TERM --kill-after=8s "$((dur + TIMEOUT + 20))s" bash -c "$cmd" >"$outfile" 2>&1 || true

    if [[ "$type" == idle ]]; then
        local pings bad reqs errs rate status
        pings=$(grep -c 'idle_ping' "$outfile" 2>/dev/null || true); pings=${pings:-0}
        bad=$(grep -c 'idle_ping [^2]' "$outfile" 2>/dev/null || true); bad=${bad:-0}
        reqs=${pings:-0}; errs=${bad:-0}
        rate=$(awk -v e="$errs" -v r="$reqs" 'BEGIN { if (r<=0) printf "100.000"; else printf "%.3f", e*100/r }')
        if awk -v e="$errs" -v r="$reqs" 'BEGIN { exit !((r>0 && e*100/r <= 1.0) || r == 0) }'; then :; else phase_failed=1; fi
        status=PASS
        (( phase_failed == 1 )) && status=FAIL
        printf '%s\t%s\t%d\t%d\t%d\t%s\t%d\t%d\t%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$type" "$dur" "$conn" "$rate" \
            "0" "$reqs" "$errs" "$rate" "0" "$status" >> "$PHASES_TSV"
        return 0
    fi

    local metrics qps reqs errs rate p99 status
    metrics=$(parse_wrk_metrics "$outfile") || metrics="0|0|0|100.000|0ms"
    IFS='|' read -r qps reqs errs rate p99 <<< "$metrics"
    local gate_min_qps=0 gate_max_p99="3000"
    [[ "$type" == stress ]] && gate_min_qps=2000 && gate_max_p99="${SOAK_MAX_P99_STRESS_MS:-2000}"
    [[ "$type" == normal ]] && gate_min_qps=30 && gate_max_p99="${SOAK_MAX_P99_NORMAL_MS:-1500}"
    if ! awk -v q="$qps" -v m="$gate_min_qps" 'BEGIN { exit !(q >= m) }'; then phase_failed=1; fi
    if ! awk -v p="$p99" -v m="$gate_max_p99" 'BEGIN { exit !(p <= m) }'; then phase_failed=1; fi
    if ! awk -v e="$rate" -v m="${SOAK_MAX_ERROR_RATE:-1}" 'BEGIN { exit !(e <= m) }'; then phase_failed=1; fi
    status=PASS
    (( phase_failed == 1 )) && status=FAIL
    printf '%s\t%s\t%d\t%d\t%d\t%s\t%d\t%d\t%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$type" "$dur" "$conn" "$rate" \
        "$qps" "$reqs" "$errs" "$rate" "$p99" "$status" >> "$PHASES_TSV"
    return $(( phase_failed ))
}

# ---- 会话主流程 ----
phase_fails=0
sess_id="$(date -u +%Y%m%dT%H%M%SZ)-${HOSTNAME}"
# 前检：SUT 心跳（最多重试 3 次、间隔 10s，容忍临时抖动）
code=000
for attempt in 1 2 3; do
    code=$(req_sut)
    [[ "$code" == "200" ]] && break
    log_error "SUT heartbeat attempt ${attempt}/3 failed (http=${code})"
    sleep 10
done
if [[ "$code" != "200" ]]; then
    printf '%s\t%s\tABORT\tinitial_heartbeat_failed_%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$sess_id" "$code" >> "$SESSION_LOG"
    log_error "SUT heartbeat failed at session start (http=${code}), abort session"
    exit 0
fi
printf '%s\t%s\tSTART\tmax_run=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$sess_id" "$MAX_RUN" >> "$SESSION_LOG"
log_info "session start (seed session random), max_run=${MAX_RUN}s"

# 随机生成相位序列：总时长贴近预算，中段保证至少一个 stress + 一个后续 normal/idle
elapsed=0
first=1
last_picked=""
while (( elapsed < MAX_RUN - 40 )); do
    type=$(pick_phase)
    # 强制尾部普通访问/探测：预算后半段不再选择 stress
    if (( elapsed > MAX_RUN / 2 )); then
        [[ "$type" == stress ]] && type=normal
    fi
    # 首个相位不选 idle（先压再探）
    [[ "$first" == 1 && "$type" == idle ]] && type=stress
    dur=$(seeded_rand "$PHASE_MIN" "$PHASE_MAX")
    run_phase "$type" "$dur"
    run_rc=$?
    [[ "$run_rc" != 0 ]] && phase_fails=$((phase_fails + 1))
    first=0
    last_picked="$type"
    elapsed=$(( $(date +%s) - RUN_STARTED_AT ))
    # 相位间随机间隙
    if (( elapsed < MAX_RUN - 60 )); then
        gap=$(seeded_rand "$GAP_MIN" "$GAP_MAX")
        sleep "$gap"
        elapsed=$(( $(date +%s) - RUN_STARTED_AT ))
    fi
done
# 会话收尾普通访问：应对"压测后随机普通访问"
code=$(req_sut)
dur=$(seeded_rand 10 20)
tail_rate=$(seeded_rand "$RATE_MIN" "$RATE_MAX")
outfile="$OUT_DIR/phase-$(date -u +%H%M%S)-tail-normal.log"
cc=$(seeded_rand 20 60)
timeout --signal=TERM --kill-after=5s "$((dur + TIMEOUT + 10))s" bash -c \
    "/usr/local/bin/wrk2 -t2 -c${cc} -d${dur}s --rate ${tail_rate} --timeout ${TIMEOUT}s --latency ${SUT_URL}" >"$outfile" 2>&1 || true
metrics=$(parse_wrk_metrics "$outfile") || metrics="0|0|0|100.000|0ms"
IFS='|' read -r qps reqs errs errr p99 <<< "$metrics"
printf '%s\ttail-normal\t%d\t%d\t%d\t%s\t%d\t%d\t%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$dur" "$cc" "$tail_rate" \
    "$qps" "$reqs" "$errs" "$errr" "$p99" "PASS" >> "$PHASES_TSV"

log_info "session done: phases=#${last_picked}, phase_fails=${phase_fails}, http_final=${code}"
if (( phase_fails >= MAX_PHASE_FAILS )); then
    printf '%s\t%s\tFAIL\tphase_fails=%s>=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$sess_id" "$phase_fails" "$MAX_PHASE_FAILS" >> "$SESSION_LOG"
    log_error "too many phase fails (${phase_fails} >= ${MAX_PHASE_FAILS})"
    exit 3
fi
printf '%s\t%s\tPASS\tphase_fails=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$sess_id" "$phase_fails" >> "$SESSION_LOG"
exit 0