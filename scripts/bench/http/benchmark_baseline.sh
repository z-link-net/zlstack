#!/usr/bin/env bash
# =============================================================================
# ZLStack 固定 Benchmark 基线脚本
#
# 用途：在固定负载档位下采集标准化指标，为优化前后对比建立统一基线。
#       任何代码优化后，运行此脚本即可得到可对比的 6 项核心指标。
#
# 设计原则：
#   1. 固定档位：1000 / 5000 / 10000 / 20000 rps（每台发生器）
#   2. 固定指标：QPS / CPU / eventfd_write / avg_batch / queue_full / p99
#   3. 每档之间有冷却期，避免上一档影响下一档
#   4. 手动 wrk2（不依赖脚本内置压测），避免 wrk2 校准问题
#
# 用法：
#   ./scripts/bench/http/benchmark_baseline.sh                      # 全部 4 档
#   ./scripts/bench/http/benchmark_baseline.sh --rates 1000,5000     # 只跑指定档位
#   ./scripts/bench/http/benchmark_baseline.sh --duration 30         # 每档持续时间(默认30s)
#   ./scripts/bench/http/benchmark_baseline.sh --concurrency 200       # 每台并发数(默认200)
#   ./scripts/bench/http/benchmark_baseline.sh --output baseline.csv # 结果输出文件
#
# 输出：
#   1. 终端实时打印每档结果表格
#   2. CSV 文件（可用于电子表格对比）
#   3. 原始 wrk2 日志保存到 /tmp/benchmark_raw/
# =============================================================================
set -uo pipefail

# ---------- 配置区 ----------
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
SUT_PORTS_STR="${SUT_PORTS_STR:-}"
AF_XDP_DIAG_PATH="${AF_XDP_DIAG_PATH:-/tmp/zlstack.diag}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"

# 远程测试主机
if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${GEN1_IP:-192.168.2.31}" "${GEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi
if [[ -n "$SUT_PORTS_STR" ]]; then
    IFS=',' read -r -a SUT_PORTS <<< "$SUT_PORTS_STR"
else
    SUT_PORTS=("$SUT_PORT" "$SUT_PORT")
fi

SSH_OPTS="-b ${MGMT_IP:-192.168.2.149} -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o BatchMode=yes"

# 压测参数
DEFAULT_RATES=(1000 5000 10000 20000)
DURATION=30
CONCURRENCY=200
THREADS=8
TIMEOUT="${BENCHMARK_TIMEOUT:-10}"
COOLDOWN=10  # 每档之间冷却秒数
SAMPLE_COUNT="${BENCHMARK_SAMPLES:-3}"
CLEAN_RESTART=0  # 每次压测前干净重启服务

# 输出文件
TIMESTAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUTPUT_FILE="${OUTPUT_FILE:-/tmp/benchmark_baseline_${TIMESTAMP}.csv}"
RAW_DIR="${BENCHMARK_ARTIFACT_ROOT:-/tmp}/benchmark_raw_${TIMESTAMP}"
RUN_STARTED_AT=$(date +%s)

# 颜色
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

log_info()  { echo -e "${GREEN}[✓]${NC} $*"; }
log_warn()  { echo -e "${YELLOW}[!]${NC} $*"; }
log_error() { echo -e "${RED}[✗]${NC} $*"; }
log_step()  { echo -e "${CYAN}=== $* ===${NC}"; }

# ---------- 参数解析 ----------
RATES=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --rates)
            shift
            IFS=',' read -ra RATES <<< "$1"
            shift
            ;;
        --duration)
            shift
            DURATION="$1"
            shift
            ;;
        --concurrency)
            shift
            CONCURRENCY="$1"
            shift
            ;;
        --output)
            shift
            OUTPUT_FILE="$1"
            shift
            ;;
        --restart)
            CLEAN_RESTART=1
            shift
            ;;
        --help|-h)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "  --rates 1000,5000,10000    comma-separated rate list (default: all 4)"
            echo "  --duration 30              seconds per rate (default: 30)"
            echo "  --concurrency 200          connections per host (default: 200)"
            echo "  --output baseline.csv      CSV output file"
            echo "  --restart                  clean restart zlstack+zlwebserver before each rate"
            echo ""
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

# 如果未指定 --rates，使用默认全部档位
if [[ ${#RATES[@]} -eq 0 ]]; then
    RATES=("${DEFAULT_RATES[@]}")
fi

[[ ${#REMOTE_HOSTS[@]} -eq 2 ]] || { printf '%s\n' "exactly two remote hosts are required" >&2; exit 1; }
[[ ${#SUT_PORTS[@]} -eq ${#REMOTE_HOSTS[@]} ]] || { printf '%s\n' "SUT_PORTS_STR must provide one port per remote host" >&2; exit 1; }
[[ "$DURATION" =~ ^[1-9][0-9]*$ ]] || { printf '%s\n' "--duration must be a positive integer" >&2; exit 1; }
[[ "$CONCURRENCY" =~ ^[1-9][0-9]*$ ]] || { printf '%s\n' "--concurrency must be a positive integer" >&2; exit 1; }
[[ "$SAMPLE_COUNT" =~ ^[1-9][0-9]*$ && "$SAMPLE_COUNT" -ge 1 ]] || { printf '%s\n' "BENCHMARK_SAMPLES must be at least 1" >&2; exit 1; }
for rate in "${RATES[@]}"; do
    [[ "$rate" =~ ^[1-9][0-9]*$ ]] || { printf 'invalid rate: %s\n' "$rate" >&2; exit 1; }
done

mkdir -p "$RAW_DIR"
printf 'timestamp\tcategory\tdetail\n' > "${RAW_DIR}/failure_reasons.tsv"
write_gate_metadata "${RAW_DIR}/run_metadata.txt" "benchmark_baseline" "${REMOTE_HOSTS[*]}" "$RUN_STARTED_AT"

# ---------- 工具函数 ----------

# 从 wrk2 输出中提取 QPS
extract_qps() {
    local file="$1"
    awk '/Requests\/sec:/ { printf "%.2f", $2; found=1; exit } END { if (!found) exit 1 }' "$file" 2>/dev/null
}

# 从 wrk2 输出中提取 p99 (转换为 ms)
extract_p99_ms() {
    local file="$1"
    local raw unit
    raw=$(awk '$1 ~ /^99([.]0+)?%$/ { value = $2; if ($3 != "") value = value $3; print value; exit }' "$file" 2>/dev/null)
    [[ -n "$raw" ]] || { echo "N/A"; return; }
    if [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)(us|µs|μs|ms|s)$ ]]; then
        local value="${BASH_REMATCH[1]}"
        unit="${BASH_REMATCH[3]}"
        case "$unit" in
            us|µs|μs) awk -v v="$value" 'BEGIN { printf "%.2f", v / 1000 }' ;;
            ms)       printf "%.2f" "$value" ;;
            s)        awk -v v="$value" 'BEGIN { printf "%.2f", v * 1000 }' ;;
        esac
    else
        printf "%s" "$raw"
    fi
}

# 从 wrk2 输出中提取总请求数
extract_requests() {
    local file="$1"
    awk '$2 == "requests" && $3 == "in" { print $1; found=1; exit } END { if (!found) exit 1 }' "$file" 2>/dev/null
}

# 从 wrk2 输出中提取非 2xx/3xx 响应数
# 当 wrk2 没有非 2xx/3xx 响应时，该行不存在，返回 0
extract_non2xx_3xx() {
    local file="$1"
    local val
    val=$(awk '/^Non-2xx or 3xx responses:/ { print $5; found=1; exit } END { if (found) exit 0; else exit 1 }' \
        "$file" 2>/dev/null) && printf '%s' "$val" || printf '0'
}

# 从 wrk2 输出中提取 timeout 数
extract_socket_errors() {
    local file="$1"
    local line connect read_err write_err timeout
    line=$(grep -m1 -E '^[[:space:]]*Socket errors:' "$file" 2>/dev/null || true)
    connect=0
    read_err=0
    write_err=0
    timeout=0
    if [[ "$line" =~ connect[[:space:]]+([0-9]+),[[:space:]]*read[[:space:]]+([0-9]+),[[:space:]]*write[[:space:]]+([0-9]+),[[:space:]]*timeout[[:space:]]+([0-9]+) ]]; then
        connect="${BASH_REMATCH[1]}"
        read_err="${BASH_REMATCH[2]}"
        write_err="${BASH_REMATCH[3]}"
        timeout="${BASH_REMATCH[4]}"
    fi
    echo "$((connect + read_err + write_err + timeout))"
}

# 预热阶段：短时低并发请求，让系统稳定（连接池、accept 队列、XSK 等）
run_warmup() {
    log_info "预热阶段 (5s, 10 并发)..."
    local warmup_file="${RAW_DIR}/warmup.log"
    local warmup_ok=0
    # 优先使用标准 wrk（无 rate 限制，避免 wrk2 校准问题）
    if ssh $SSH_OPTS "${REMOTE_HOSTS[0]}" 'which wrk' &>/dev/null; then
            ssh $SSH_OPTS "${REMOTE_HOSTS[0]}" \
            "wrk -t2 -c10 -d5s --timeout 5s --latency http://${SUT_IP}:${SUT_PORTS[0]}/ 2>&1" \
            > "$warmup_file" 2>&1 || true
        warmup_ok=$(grep -cE 'Requests/sec:\s+[1-9]' "$warmup_file" 2>/dev/null || echo 0)
    else
        # 回退 curl 预热
        ssh $SSH_OPTS "${REMOTE_HOSTS[0]}" \
            "for i in \$(seq 1 5); do curl -s -o /dev/null -w '%{http_code}' --connect-timeout 2 --max-time 5 http://${SUT_IP}:${SUT_PORTS[0]}/ & done; wait" \
            > "$warmup_file" 2>&1 || true
        warmup_ok=$(grep -c '200' "$warmup_file" 2>/dev/null || echo 0)
    fi
    if [[ "$warmup_ok" -gt 0 ]]; then
        log_info "预热完成 (${warmup_ok} 成功响应)"
    else
        log_warn "预热无成功响应，继续压测（可能服务异常）"
    fi
}

# 每个远端 wrk2 都有远端和本地两层 wall-clock timeout，并持久化 runner 返回码。
run_remote_wrk() {
    local host="$1"
    local port="$2"
    local outfile="$3"
    local rcfile="$4"
    local wall_timeout=$((DURATION + TIMEOUT + 60))
    # wrk rejects a thread count larger than the connection count. Keep the
    # requested thread fanout for normal runs, but make low-concurrency
    # diagnostic runs valid as well.
    local effective_threads="$THREADS"
    if (( effective_threads > CONCURRENCY )); then
        effective_threads="$CONCURRENCY"
    fi
    local remote_cmd
    if [[ "$WRK_TOOL" == "wrk" ]]; then
        remote_cmd="ulimit -n 65535 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall_timeout}s wrk -t${effective_threads} -c${CONCURRENCY} -d${DURATION}s --timeout ${TIMEOUT}s --latency http://${SUT_IP}:${port}/ 2>&1"
    else
        remote_cmd="ulimit -n 65535 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall_timeout}s wrk2 -t${effective_threads} -c${CONCURRENCY} -d${DURATION}s --timeout ${TIMEOUT}s --rate ${RATE} --latency http://${SUT_IP}:${port}/ 2>&1"
    fi

    local rc
    if timeout --signal=TERM --kill-after=5s "$((wall_timeout + 15))s" \
        ssh $SSH_OPTS "$host" "$remote_cmd" > "$outfile" 2>&1; then
        rc=0
    else
        rc=$?
    fi
    printf '%s\n' "$rc" > "$rcfile"
    return "$rc"
}

write_failed_row() {
    local rate="$1"
    local reason="$2"
    printf '%s,%s,FAIL,FAIL,FAIL,FAIL,0,0,100.00,FAIL,FAIL,FAIL,FAIL,FAIL,FAIL,FAIL,0,0,FAIL(%s)\n' \
        "$rate" "$((rate * ${#REMOTE_HOSTS[@]}))" "$reason" >> "$OUTPUT_FILE"
}

# 从 zlstackd 日志中提取最后一行 TX_DISPATCH_COUNTERS 的各字段
extract_tx_counters() {
    local field="$1"
    local line
    line=$(grep 'TX_DISPATCH_COUNTERS' "$XDP_DIAG_LOG_PATH" 2>/dev/null | tail -1)
    [[ -n "$line" ]] || { echo "N/A"; return; }

    case "$field" in
        descriptors)   echo "$line" | grep -oP 'descriptors=\K\d+' ;;
        eventfd_write) echo "$line" | grep -oP 'eventfd_write=\K\d+' ;;
        queue_full)    echo "$line" | grep -oP 'queue_full=\K\d+' ;;
        avg_batch)     echo "$line" | grep -oP 'avg_batch=\K\d+' ;;
        shards)        echo "$line" | grep -oP 'shards=\[.*?\]' ;;
        wakes)         echo "$line" | grep -oP 'wakes=\[.*?\]' ;;
    esac
}

# 获取基准 counter 值（压测前）
get_counter_baseline() {
    local line
    line=$(grep 'TX_DISPATCH_COUNTERS' "$XDP_DIAG_LOG_PATH" 2>/dev/null | tail -1)
    if [[ -z "$line" ]]; then
        echo "0|0|0"
        return
    fi
    local desc efd qfull
    desc=$(echo "$line" | grep -oP 'descriptors=\K\d+' || echo 0)
    efd=$(echo "$line" | grep -oP 'eventfd_write=\K\d+' || echo 0)
    qfull=$(echo "$line" | grep -oP 'queue_full=\K\d+' || echo 0)
    echo "${desc}|${efd}|${qfull}"
}

# CPU 监控（压测期间采样）
start_cpu_monitor() {
    top -b -d 1 -n $((DURATION + 5)) > "$RAW_DIR/cpu_${RATE}.log" 2>&1 &
    CPU_PID=$!
}

stop_cpu_monitor() {
    sleep 2
    kill "$CPU_PID" 2>/dev/null || true
    wait "$CPU_PID" 2>/dev/null || true
}

get_cpu_avg() {
    local file="$1"
    awk '/^%Cpu/ {user+=$2; sys+=$4; n++} END {
        if(n>0) printf "user=%.1f%% sys=%.1f%% total=%.1f%%", user/n, sys/n, (user+sys)/n;
        else print "N/A"
    }' "$file" 2>/dev/null
}

# ──────────────────────────────────────────────────────────────────────────────
# 压测后状态快照采集
#
# 用途：每档压测结束后，从 zlstackd 日志提取关键状态行，保存到 raw 目录。
#       无论 post-conn 成功或失败都采集——成功时建立基线趋势，失败时立即分析。
#
# 采集 10 类日志（各取最后一行）：
#   V7_TCP_STATE       — TCP 各状态连接数（TIME_WAIT / CLOSE_WAIT / ESTABLISHED ...）
#   CONN_LIFECYCLE     — 连接 alloc / established / close / destroy / live / close_pending_gc
#   ACCEPT_PATH        — accept 全链路计数（rx → listener → syn → socket → accept → http）
#   PIPELINE shard=    — dispatch / tx_agg / completion 队列深度
#   TX_DISPATCH_COUNTERS — descriptors / eventfd_write / avg_batch / queue_full / wakes
#   LATENCY_PROFILE    — Processing Worker 7 阶段延迟百分位
#   SHM_FWD_SUB        — shm_fwd 5 子操作延迟占比
#   LOCK_DIAGNOSTICS   — global_apps_lock 等待 + drainTxTraffic empty ratio
#   SLOW               — 慢路径 trace（ingest/advance/handleTcpRx 超 1ms 的单次调用，取最后 20 条）
#   SCHEDSTAT          — /proc/<pid>/sched + schedstat（run_delay 增长 = 线程被抢占）
#
# post-conn 失败时，额外把 V7_TCP_STATE / CONN_LIFECYCLE / ACCEPT_PATH 打印到终端，
# 便于即时判断是 CLOSE_WAIT 积压 / GC 吞吐不足 / TIME_WAIT 占用 / accept 队列满。
# ──────────────────────────────────────────────────────────────────────────────
capture_post_bench_snapshot() {
    local rate="$1"
    local post_conn_status="$2"
    local snapshot_file="${RAW_DIR}/post_bench_${rate}.log"
    local log_file="$XDP_DIAG_LOG_PATH"

    if [[ ! -f "$log_file" ]]; then
        log_warn "zlstackd.log 不存在，跳过快照采集"
        return
    fi

    # 各标签取最后一行（压测结束时刻的最近一次采样）
    local v7_tcp conn_life syn_trace pipe_check accept_path pipeline tx_disp lat_profile shm_sub slow_trace lock_diag retry_reason
    v7_tcp=$(grep 'V7_TCP_STATE' "$log_file" 2>/dev/null | tail -1)
    conn_life=$(grep 'CONN_LIFECYCLE' "$log_file" 2>/dev/null | tail -1)
    syn_trace=$(grep 'SYN_TRACE' "$log_file" 2>/dev/null | tail -1)
    pipe_check=$(grep 'PIPELINE_CHECK' "$log_file" 2>/dev/null | tail -1)
    accept_path=$(grep 'ACCEPT_PATH' "$log_file" 2>/dev/null | tail -1)
    pipeline=$(grep 'PIPELINE shard=' "$log_file" 2>/dev/null | tail -1)
    tx_disp=$(grep 'TX_DISPATCH_COUNTERS' "$log_file" 2>/dev/null | tail -1)
    lat_profile=$(grep 'LATENCY_PROFILE' "$log_file" 2>/dev/null | tail -1)
    shm_sub=$(grep 'SHM_FWD_SUB' "$log_file" 2>/dev/null | tail -1)
    lock_diag=$(grep 'LOCK_DIAGNOSTICS' "$log_file" 2>/dev/null | tail -1)
    retry_reason=$(grep 'RETRY_REASON' "$log_file" 2>/dev/null | tail -1)
    # SLOW 日志：取最后 20 条（每条代表一次慢调用，可能来自不同 worker）
    slow_trace=$(grep 'SLOW:' "$log_file" 2>/dev/null | tail -20)

    {
        echo "# Post-bench snapshot: rate=${rate} rps/host, post_conn=${post_conn_status}"
        echo "# Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "# Source: ${log_file}"
        echo ""
        echo "===== V7_TCP_STATE (TCP 各状态连接数) ====="
        echo "${v7_tcp:-<none>}"
        echo ""
        echo "===== CONN_LIFECYCLE (连接生命周期: alloc/established/close/destroy/live) ====="
        echo "${conn_life:-<none>}"
        echo ""
        echo "===== SYN_TRACE (连接建立全链路: XDP→AF_XDP→zlink→TCP→accept→HTTP→TX) ====="
        echo "${syn_trace:-<none>}"
        echo ""
        echo "===== PIPELINE_CHECK (守恒检查: sock→accept→http→resp→tx gap) ====="
        echo "${pipe_check:-<none>}"
        echo ""
        echo "===== ACCEPT_PATH (accept 全链路: rx→listener→syn→socket→accept→http) ====="
        echo "${accept_path:-<none>}"
        echo ""
        echo "===== PIPELINE (dispatch/tx_agg/completion 队列深度) ====="
        echo "${pipeline:-<none>}"
        echo ""
        echo "===== TX_DISPATCH_COUNTERS (descriptors/eventfd_write/avg_batch/queue_full/wakes) ====="
        echo "${tx_disp:-<none>}"
        echo ""
        echo "===== LATENCY_PROFILE (Processing Worker 7 阶段延迟) ====="
        echo "${lat_profile:-<none>}"
        echo ""
        echo "===== SHM_FWD_SUB (shm_fwd 5 子操作延迟占比) ====="
        echo "${shm_sub:-<none>}"
        echo ""
        echo "===== LOCK_DIAGNOSTICS (global_apps_lock 等待 + drainTxTraffic empty ratio) ====="
        echo "${lock_diag:-<none>}"
        echo ""
        echo "===== RETRY_REASON (retry 原因分类: delivery_queue_full/no_pending/stale_conn / tx_dispatch_retry) ====="
        echo "${retry_reason:-<none>}"
        echo ""
        echo "===== SLOW (慢路径 trace：ingest/advance/handleTcpRx 超过 1ms 的调用) ====="
        if [[ -n "$slow_trace" ]]; then
            echo "$slow_trace"
        else
            echo "<none>"
        fi
        echo ""
        echo "===== SCHEDSTAT (内核调度统计) ====="
        local zlstackd_pid
        zlstackd_pid=$(pgrep -x zlstackd 2>/dev/null | head -1)
        if [[ -n "$zlstackd_pid" ]]; then
            echo "pid=${zlstackd_pid}"
            echo "--- /proc/<pid>/sched (全文保存，避免遗漏内核版本差异字段) ---"
            # 保存全文而非 grep 提取——不同内核版本字段会变
            cat /proc/${zlstackd_pid}/sched 2>/dev/null || echo "<sched unreadable>"
            echo "--- /proc/<pid>/schedstat (三列 ns: runtime run_delay timeslices) ---"
            # 重点关注 Δruntime / Δrun_delay 比例，而非绝对值
            # run_delay / runtime > 10% → CPU 抢不到（被抢占频繁）
            cat /proc/${zlstackd_pid}/schedstat 2>/dev/null || echo "<schedstat unreadable>"
        else
            echo "<zlstackd not running>"
        fi
    } > "$snapshot_file"

    log_info "压测后快照已保存: ${snapshot_file}"

    # post-conn 失败时，把最关键的三行打印到终端，便于即时判断
    if [[ "$post_conn_status" != "OK" ]]; then
        echo ""
        echo -e "${RED}  ┌─── post-conn 失败，自动快照（完整见 ${snapshot_file}）───${NC}"
        if [[ -n "$v7_tcp" ]]; then
            echo -e "${YELLOW}  [V7_TCP_STATE]${NC} ${v7_tcp}" | sed 's/warn: //' 
        fi
        if [[ -n "$conn_life" ]]; then
            echo -e "${YELLOW}  [CONN_LIFECYCLE]${NC} ${conn_life}" | sed 's/warn: //'
        fi
        if [[ -n "$syn_trace" ]]; then
            echo -e "${YELLOW}  [SYN_TRACE]${NC} ${syn_trace}" | sed 's/warn: //'
        fi
        if [[ -n "$pipe_check" ]]; then
            echo -e "${YELLOW}  [PIPELINE_CHECK]${NC} ${pipe_check}" | sed 's/warn: //'
        fi
        if [[ -n "$accept_path" ]]; then
            echo -e "${YELLOW}  [ACCEPT_PATH]${NC} ${accept_path}" | sed 's/warn: //'
        fi
        echo -e "${RED}  └──────────────────────────────────────────────────────────${NC}"
        echo ""
    fi
}

# 连通性检查（带重试）
check_connectivity() {
    local host="$1"
    local port="$2"
    local max_retries="${3:-1}"
    local code
    for ((r = 1; r <= max_retries; r++)); do
        code=$(ssh $SSH_OPTS "$host" "curl -sS -o /dev/null -w '%{http_code}' -H 'Connection: close' --connect-timeout 5 --max-time 10 http://${SUT_IP}:${port}/" 2>/dev/null)
        [[ "$code" == "200" ]] && echo "200" && return 0
        [[ "$code" == "000" || -z "$code" ]] && code="FAIL"
        [[ $r -lt $max_retries ]] && sleep 3
    done
    echo "$code"
}

verify_real_af_xdp() {
    local diag="$AF_XDP_DIAG_PATH"
    verify_real_af_xdp_files "$diag" "$XDP_DIAG_LOG_PATH" "$RUN_STARTED_AT" || {
        log_error "AF_XDP strict gate rejected: $(gate_reason_or invalid_runtime_sample)"
        return 1
    }
    log_info "真实 AF_XDP diagnostic gate passed"
}

verify_lifecycle_gates() {
    verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" 0 || {
        log_error "连接生命周期 gate 失败（要求 close/destroy/live/close_pending_gc 守恒且已回收）"
        return 1
    }
}

# ---------- 前置检查 ----------
    log_step "固定 Benchmark 基线测试"
echo "  SUT:          ${SUT_URL}"
echo "  远程主机:     ${REMOTE_HOSTS[*]}"
echo "  压测档位:     ${RATES[*]} rps/host"
echo "  每档持续:     ${DURATION}s"
echo "  并发数:       ${CONCURRENCY}/host"
echo "  输出文件:     ${OUTPUT_FILE}"
echo "  原始日志:     ${RAW_DIR}/"
echo ""

# SSH 检查
for host in "${REMOTE_HOSTS[@]}"; do
    if ! ssh $SSH_OPTS "$host" 'echo ok' &>/dev/null; then
        log_error "SSH 免密 → ${host} FAIL"
        exit 1
    fi
done
log_info "SSH 免密检查通过"

# 压测工具检查：默认自动选择；BENCHMARK_TOOL=wrk2 时强制使用 wrk2，
# 使 --rates 真正成为每主机目标速率，而不是仅作为 CSV 标签。
WRK_TOOL=""
BENCHMARK_TOOL="${BENCHMARK_TOOL:-auto}"
if [[ "$BENCHMARK_TOOL" != "auto" && "$BENCHMARK_TOOL" != "wrk" && "$BENCHMARK_TOOL" != "wrk2" ]]; then
    log_error "BENCHMARK_TOOL 必须是 auto、wrk 或 wrk2"
    exit 1
fi
for host in "${REMOTE_HOSTS[@]}"; do
    if [[ "$BENCHMARK_TOOL" == "wrk2" ]]; then
        if ssh $SSH_OPTS "$host" 'command -v wrk2' &>/dev/null; then
            WRK_TOOL="wrk2"
        else
            log_error "${host} 上未找到 wrk2（BENCHMARK_TOOL=wrk2）"
            exit 1
        fi
    elif [[ "$BENCHMARK_TOOL" == "wrk" ]]; then
        if ssh $SSH_OPTS "$host" 'command -v wrk' &>/dev/null; then
            WRK_TOOL="wrk"
        else
            log_error "${host} 上未找到 wrk（BENCHMARK_TOOL=wrk）"
            exit 1
        fi
    elif ssh $SSH_OPTS "$host" 'command -v wrk' &>/dev/null; then
        WRK_TOOL="wrk"
    elif ssh $SSH_OPTS "$host" 'command -v wrk2' &>/dev/null; then
        WRK_TOOL="wrk2"
    else
        log_error "${host} 上未找到 wrk 或 wrk2"
        exit 1
    fi
done
log_info "压测工具: ${WRK_TOOL} (BENCHMARK_TOOL=${BENCHMARK_TOOL})"

# ---------- 干净重启函数 ----------
clean_restart_services() {
    log_info "干净重启服务..."
    local restart_script="${ROOT_DIR}/scripts/ops/start_af_xdp.sh"
    if [[ -x "$restart_script" ]]; then
        bash "$restart_script" stop 2>&1 | sed 's/^/  [restart] /'
        sleep 2
        bash "$restart_script" start 2>&1 | sed 's/^/  [restart] /'
        # 等待服务就绪
        for i in "${!REMOTE_HOSTS[@]}"; do
            host="${REMOTE_HOSTS[$i]}"
            local code
            code=$(check_connectivity "$host" "${SUT_PORTS[$i]}" 10)
            if [[ "$code" != "200" ]]; then
                log_error "重启后 ${host} 不可用 (HTTP ${code})"
                return 1
            fi
        done
        local wait_diag=0
        while ! grep -q 'XDP_DIAG' "$XDP_DIAG_LOG_PATH" 2>/dev/null && [[ $wait_diag -lt 20 ]]; do
            ssh $SSH_OPTS "${REMOTE_HOSTS[0]}" "curl -s http://${SUT_IP}:${SUT_PORTS[0]}/ -m 2" &>/dev/null || true
            sleep 0.5
            wait_diag=$((wait_diag + 1))
        done
        log_info "服务重启完成，所有主机连通"
    else
        log_warn "重启脚本 ${restart_script} 不存在，跳过重启"
    fi
}

if [[ "$CLEAN_RESTART" -eq 1 ]]; then
    if ! clean_restart_services; then
        log_error "初始服务重启失败"
        exit 1
    fi
fi

# 连通性检查
for i in "${!REMOTE_HOSTS[@]}"; do
    host="${REMOTE_HOSTS[$i]}"
    code=$(check_connectivity "$host" "${SUT_PORTS[$i]}" 5)
    if [[ "$code" != "200" ]]; then
        log_error "${host} → HTTP ${code}，服务不可用"
        exit 1
    fi
done
log_info "连通性检查通过"
verify_real_af_xdp || exit 1
echo ""

# CSV 表头
echo "rate_per_host,total_rate,qps_host1,qps_host2,qps_total,p99_ms,requests,socket_errors,error_rate,cpu,descriptors,eventfd_write,avg_batch,queue_full,shards,wakes,non2xx_3xx,total_errors,status" > "$OUTPUT_FILE"

# ---------- 预热 ----------
run_warmup
echo ""

# ---------- 逐档压测 ----------

# ---------- 逐档压测 ----------
RESULTS=()
FAILED=0

for RATE in "${RATES[@]}"; do
    log_step "档位: ${RATE} rps/host ($((RATE * ${#REMOTE_HOSTS[@]})) rps total)"

    # 干净重启
    if [[ "$CLEAN_RESTART" -eq 1 ]]; then
        if ! clean_restart_services; then
            log_error "干净重启失败，停止后续档位"
            FAILED=1
            break
        fi
        # 重启后短时预热
        run_warmup
    fi

    # 压测前连通性验证
    for i in "${!REMOTE_HOSTS[@]}"; do
        host="${REMOTE_HOSTS[$i]}"
        code=$(check_connectivity "$host" "${SUT_PORTS[$i]}" 5)
        if [[ "$code" != "200" ]]; then
            log_error "压测前 ${host} → HTTP ${code}，跳过此档"
            RESULTS+=("${RATE}|SKIP|conn_fail")
            write_failed_row "$RATE" "conn_fail_${host}_${code}"
            FAILED=1
            continue 2
        fi
    done

    # 获取 counter 基线
    BASELINE=$(get_counter_baseline)
    IFS='|' read -r BASE_DESC BASE_EFD BASE_QFULL <<< "$BASELINE"

    # 启动 CPU 监控
    start_cpu_monitor

    echo "  压测进行中... (${SAMPLE_COUNT} samples x ${DURATION}s, ${#REMOTE_HOSTS[@]} 主机并行)"
    status="OK"
    qps_values=()
    host_qps_samples=()
    qps_samples=()
    p99_samples=()
    total_requests=0
    total_non2xx=0
    total_socket_errors=0
    runner_failed=0
    parse_failed=0
    for sample in $(seq 1 "$SAMPLE_COUNT"); do
        local_pids=()
        for i in "${!REMOTE_HOSTS[@]}"; do
            host="${REMOTE_HOSTS[$i]}"
            outfile="${RAW_DIR}/wrk2_${RATE}_s${sample}_${host}.log"
            rcfile="${RAW_DIR}/wrk2_${RATE}_s${sample}_${host}.rc"
            run_remote_wrk "$host" "${SUT_PORTS[$i]}" "$outfile" "$rcfile" &
            local_pids+=($!)
        done
        for i in "${!local_pids[@]}"; do
            wait "${local_pids[$i]}" 2>/dev/null || runner_failed=1
            host="${REMOTE_HOSTS[$i]}"
            rcfile="${RAW_DIR}/wrk2_${RATE}_s${sample}_${host}.rc"
            rc=$(cat "$rcfile" 2>/dev/null || printf 'missing')
            [[ "$rc" == "0" ]] || { log_error "sample ${sample} ${host} wrk2 runner FAIL (rc=${rc})"; runner_failed=1; }
        done
        sample_qps=0
        sample_requests=0
        sample_errors=0
        sample_non2xx=0
        sample_socket_errors=0
        sample_p99=0
        for i in "${!REMOTE_HOSTS[@]}"; do
            host="${REMOTE_HOSTS[$i]}"
            outfile="${RAW_DIR}/wrk2_${RATE}_s${sample}_${host}.log"
            qps=$(extract_qps "$outfile") || parse_failed=1
            requests=$(extract_requests "$outfile") || parse_failed=1
            non2xx=$(extract_non2xx_3xx "$outfile") || parse_failed=1
            socket_errors=$(extract_socket_errors "$outfile") || parse_failed=1
            p99=$(extract_p99_ms "$outfile")
            [[ "$requests" =~ ^[0-9]+$ && "$requests" -gt 0 ]] || parse_failed=1
            [[ "$qps" =~ ^[0-9]+([.][0-9]+)?$ ]] || parse_failed=1
            [[ "$non2xx" =~ ^[0-9]+$ && "$socket_errors" =~ ^[0-9]+$ ]] || parse_failed=1
            [[ "$p99" =~ ^[0-9]+([.][0-9]+)?$ ]] || parse_failed=1
            host_qps_samples[$i]+="${qps:-0} "
            sample_qps=$(awk -v a="$sample_qps" -v b="${qps:-0}" 'BEGIN { printf "%.2f", a + b }')
            sample_requests=$((sample_requests + ${requests:-0}))
            sample_errors=$((sample_errors + ${non2xx:-0} + ${socket_errors:-0}))
            sample_non2xx=$((sample_non2xx + ${non2xx:-0}))
            sample_socket_errors=$((sample_socket_errors + ${socket_errors:-0}))
            sample_p99=$(awk -v a="$sample_p99" -v b="${p99:-0}" 'BEGIN { printf "%.2f", (a>b)?a:b }')
        done
        qps_samples+=("$sample_qps")
        p99_samples+=("$sample_p99")
        total_requests=$((total_requests + sample_requests))
        total_non2xx=$((total_non2xx + sample_errors))
        printf 'rate=%s sample=%s qps=%s requests=%s non2xx=%s socket_errors=%s errors=%s p99_ms=%s\n' \
            "$RATE" "$sample" "$sample_qps" "$sample_requests" "$sample_non2xx" "$sample_socket_errors" "$sample_errors" "$sample_p99" >> "${RAW_DIR}/samples.tsv"
        [[ "$sample" -eq "$SAMPLE_COUNT" ]] || { echo "  样本间冷却 20s..."; sleep 20; }
    done
    stop_cpu_monitor

    stop_cpu_monitor
    if [[ "$runner_failed" -ne 0 || "$parse_failed" -ne 0 ]]; then
        log_error "档位 ${RATE} runner/解析/零请求失败，拒绝生成 baseline 行"
        # 即使失败也采集快照，便于分析根因
        capture_post_bench_snapshot "${RATE}" "FAIL(runner_or_parse)"
        cp -f "$AF_XDP_DIAG_PATH" "$RAW_DIR/af_xdp_diag_${RATE}.log" 2>/dev/null || true
        cp -f "$XDP_DIAG_LOG_PATH" "$RAW_DIR/xdp_diag_${RATE}.log" 2>/dev/null || true
        write_failed_row "$RATE" "runner_or_parse_failure"
        record_gate_failure "${RAW_DIR}/failure_reasons.tsv" "runner_or_parse_failure" "rate=${RATE}"
        # 进程存活检查
        pgrep -x zlstackd >/dev/null && log_info "zlstackd: ALIVE" || log_error "zlstackd: DEAD"
        pgrep -x zlwebserver >/dev/null && log_info "zlwebserver: ALIVE" || log_error "zlwebserver: DEAD"
        FAILED=1
        continue
    fi

    qps_total=$(median_numeric_samples "${qps_samples[@]}") || { write_failed_row "$RATE" "missing_aggregate"; FAILED=1; continue; }
    p99_max=$(printf '%s\n' "${p99_samples[@]}" | sort -n | tail -1)
    for i in "${!REMOTE_HOSTS[@]}"; do
        read -r -a host_samples <<< "${host_qps_samples[$i]:-}"
        qps_values[$i]="$(median_numeric_samples "${host_samples[@]}")"
    done
    total_non2xx=$(awk -v rate="$RATE" '$1 == "rate=" rate { sub(/^non2xx=/, "", $5); sum += $5 } END { print sum + 0 }' "${RAW_DIR}/samples.tsv")
    total_socket_errors=$(awk -v rate="$RATE" '$1 == "rate=" rate { sub(/^socket_errors=/, "", $6); sum += $6 } END { print sum + 0 }' "${RAW_DIR}/samples.tsv")
    total_errors=$(awk -v rate="$RATE" '$1 == "rate=" rate { sub(/^errors=/, "", $7); sum += $7 } END { print sum + 0 }' "${RAW_DIR}/samples.tsv")
    error_rate="100.00"
    if [[ "$total_requests" -gt 0 ]]; then
        error_rate=$(awk -v errors="$total_errors" -v requests="$total_requests" 'BEGIN { printf "%.2f", errors * 100 / requests }')
    fi
    verify_result_accounting "$total_requests" "$total_errors" "$error_rate" || {
        log_error "档位 ${RATE} accounting gate 失败: $(gate_reason_or accounting_failure)"
        status="FAIL(accounting)"
        record_gate_failure "${RAW_DIR}/failure_reasons.tsv" "accounting_failure" "rate=${RATE}:$(gate_reason_or accounting_failure)"
        FAILED=1
    }
    verify_qps_sample "$qps_total" "$total_requests" "$p99_max" "$error_rate" 1 999999999 100 || {
        log_error "档位 ${RATE} QPS/P99/error-rate gate 失败"
        status="FAIL(sample_gate)"
        record_gate_failure "${RAW_DIR}/failure_reasons.tsv" "sample_gate" "rate=${RATE}:$(gate_reason_or invalid_sample)"
        FAILED=1
    }

    # CPU 平均
    cpu_avg=$(get_cpu_avg "${RAW_DIR}/cpu_${RATE}.log")

    # Counter 增量
    AFTER=$(get_counter_baseline)
    IFS='|' read -r AFTER_DESC AFTER_EFD AFTER_QFULL <<< "$AFTER"
    delta_desc=$((AFTER_DESC - BASE_DESC))
    delta_efd=$((AFTER_EFD - BASE_EFD))
    delta_qfull=$((AFTER_QFULL - BASE_QFULL))
    avg_batch="0"
    if [[ "$delta_efd" -gt 0 ]]; then
        avg_batch=$((delta_desc / delta_efd))
    fi

    shards_dist=$(extract_tx_counters "shards")
    wakes_dist=$(extract_tx_counters "wakes")

    # 压测后连通性（冷却 2s，带 5 次重试，每次间隔 3s）
    sleep 2
    post_conn="OK"
    for i in "${!REMOTE_HOSTS[@]}"; do
        host="${REMOTE_HOSTS[$i]}"
        code=$(check_connectivity "$host" "${SUT_PORTS[$i]}" 5)
        if [[ "$code" != "200" ]]; then
            post_conn="FAIL(${host}:${code})"
            break
        fi
    done

    if [[ "$post_conn" != "OK" ]]; then
        status="FAIL(post_conn)"
        FAILED=1
    fi

    # 压测后状态快照（无论成功失败都采集，失败时额外打印关键状态到终端）
    # 采集 V7_TCP_STATE / CONN_LIFECYCLE / ACCEPT_PATH / PIPELINE / TX_DISPATCH_COUNTERS / LATENCY_PROFILE / SHM_FWD_SUB / LOCK_DIAGNOSTICS / SLOW / SCHEDSTAT
    capture_post_bench_snapshot "${RATE}" "${post_conn}"
    cp -f "$AF_XDP_DIAG_PATH" "$RAW_DIR/af_xdp_diag_${RATE}.log" 2>/dev/null || true
    cp -f "$XDP_DIAG_LOG_PATH" "$RAW_DIR/xdp_diag_${RATE}.log" 2>/dev/null || true
    if ! verify_lifecycle_gates; then
        status="FAIL(lifecycle)"
        FAILED=1
    fi

    # 打印结果
    echo ""
    echo "  ┌─────────────────────────────────────────────────────────────┐"
    printf "  │ QPS (total):     %-44s │\n" "$qps_total"
    printf "  │ QPS (per host):  %-44s │\n" "${qps_values[*]}"
    printf "  │ P99:             %-44s ms │\n" "$p99_max"
    printf "  │ Requests:        %-44d │\n" "$total_requests"
     printf "  │ Socket errors:   %-44d │\n" "$total_socket_errors"
    printf "  │ Non-2xx/3xx:     %-44d │\n" "$total_non2xx"
    printf "  │ Total errors:    %-44d │\n" "$total_errors"
    printf "  │ Error rate:      %-44s %% │\n" "$error_rate"
    printf "  │ CPU:             %-44s │\n" "$cpu_avg"
    printf "  │ Descriptors:     %-44d │\n" "$delta_desc"
    printf "  │ eventfd_write:   %-44d │\n" "$delta_efd"
    printf "  │ avg_batch:       %-44d │\n" "$avg_batch"
    printf "  │ queue_full:      %-44d │\n" "$delta_qfull"
    printf "  │ shards:          %-44s │\n" "$shards_dist"
    printf "  │ wakes:           %-44s │\n" "$wakes_dist"
    printf "  │ Post-conn:       %-44s │\n" "$post_conn"
    echo "  └─────────────────────────────────────────────────────────────┘"
    echo ""

    # 写入 CSV
    printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,"%s",%s,%s,%s,%s,"%s","%s",%s,%s,%s\n' \
        "$RATE" "$((RATE * ${#REMOTE_HOSTS[@]}))" "${qps_values[0]:-0}" "${qps_values[1]:-0}" \
        "$qps_total" "$p99_max" "$total_requests" "$total_socket_errors" "$error_rate" "$cpu_avg" \
        "$delta_desc" "$delta_efd" "$avg_batch" "$delta_qfull" "$shards_dist" "$wakes_dist" \
        "$total_non2xx" "$total_errors" "$status" >> "$OUTPUT_FILE"

    # 进程存活检查
    pgrep -x zlstackd >/dev/null && log_info "zlstackd: ALIVE" || log_error "zlstackd: DEAD"
    pgrep -x zlwebserver >/dev/null && log_info "zlwebserver: ALIVE" || log_error "zlwebserver: DEAD"

    # 如果服务挂了，停止后续档位
    if ! pgrep -x zlstackd >/dev/null || ! pgrep -x zlwebserver >/dev/null; then
        log_error "服务进程已崩溃，停止后续档位"
        FAILED=1
        break
    fi

    # 冷却期
    if [[ "$RATE" != "${RATES[-1]}" ]]; then
        echo "  冷却 ${COOLDOWN}s..."
        sleep "$COOLDOWN"
        echo ""
    fi
done

# ---------- 汇总 ----------
echo ""
log_step "Benchmark 完成"
echo "  CSV 结果:   ${OUTPUT_FILE}"
echo "  原始日志:   ${RAW_DIR}/"
echo "  压测后快照: ${RAW_DIR}/post_bench_*.log"
echo ""
echo "  CSV 内容预览:"
cat "$OUTPUT_FILE"
echo ""
echo "  快照文件列表:"
ls -1 "${RAW_DIR}"/post_bench_*.log 2>/dev/null | sed 's/^/    /' || echo "    (无)"
echo ""
log_info "基线数据已保存，可用于后续优化对比"
exit "$FAILED"
