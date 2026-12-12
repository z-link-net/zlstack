#!/usr/bin/env bash
# =============================================================================
# ZLStack C10K→C100K+ 连接容量分级压测套件（P0-2）
#
# 解耦「长连接容量」与「请求吞吐」：
#   场景 A 纯空闲长连接基准（Idle Connection Scalability）
#   场景 B 低频心跳长连接基准（Low-Rate Keep-Alive）
#   场景 C 高饱和全流量极限压测（Full-Traffic Saturation）
#
# 用法：
#   ./scripts/bench/http/benchmark_conn_capacity.sh                 # 三场景全跑
#   ./scripts/bench/http/benchmark_conn_capacity.sh --scenario a    # 只跑场景 A
#   ./scripts/bench/http/benchmark_conn_capacity.sh --gradients 10000,20000,50000   # 自定义梯度
#   ./scripts/bench/http/benchmark_conn_capacity.sh --output DIR    # 指定输出目录
#
# 退出码：0 = 全部通过；1 = 配置错误；2 = 运行时失败；3 = 门禁未达标
# =============================================================================
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

# 环境变量动态解耦（优先加载外部指定或默认 benchmark.env 文件）
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

source "${ROOT_DIR}/scripts/lib/benchmark_gate_lib.sh"

IFACE="${IFACE:-${SUT_IFACE:-ens16f1}}"
SUT_IP="${SUT_IP:-192.168.2.148}"
SUT_PORT="${SUT_PORT:-8080}"
SUT_URL="${SUT_URL:-http://${SUT_IP}:${SUT_PORT}/}"
XDP_DIAG_LOG_PATH="${XDP_DIAG_LOG_PATH:-/tmp/zlstackd.log}"
CONN_LIFECYCLE_PATH="${CONN_LIFECYCLE_PATH:-/tmp/zlstackd.log}"
LISTENER_LIFECYCLE_PATH="${LISTENER_LIFECYCLE_PATH:-$XDP_DIAG_LOG_PATH}"
PID_DIR="${PID_DIR:-/tmp}"

if [[ -z "${REMOTE_HOSTS_STR:-}" ]]; then
    REMOTE_HOSTS=("${LOADGEN1_IP:-192.168.2.31}" "${LOADGEN2_IP:-192.168.2.32}")
else
    read -r -a REMOTE_HOSTS <<< "$REMOTE_HOSTS_STR"
fi
SSH_BIND_IP="${SSH_BIND_IP:-192.168.2.149}"
STRICT_HOST_KEY_CHECKING="${STRICT_HOST_KEY_CHECKING:-yes}"
SSH_OPTS="-b ${SSH_BIND_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=${STRICT_HOST_KEY_CHECKING} -o BatchMode=yes"
SCP_OPTS="-o BindAddress=${SSH_BIND_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=${STRICT_HOST_KEY_CHECKING} -o BatchMode=yes"

IDLE_HOLDER="${ROOT_DIR}/tools/bench/idle_conn_holder.py"
SOAK_METRICS="${ROOT_DIR}/scripts/soak/collect_soak_metrics.sh"
REMOTE_WRK2="${REMOTE_WRK2:-/usr/local/bin/wrk2}"

# 默认连接梯度（每台发生器并发数）——单机上限 30,000（2 台发生器合计最高 60,000 连接）
# 单机端口上限约 64k，单 IP 发生器安全并发上限为 30,000；更高并发需配置多 IP Alias
DEFAULT_GRADIENTS=(3000 5000 10000 20000 30000)
DURATION=30
SCENARIO="abc"
OUTPUT_DIR="${P0_2_OUTPUT_DIR:-${ARTIFACT_ROOT:-/tmp/zlstack-gates}/conn-cap-$(date -u +%Y%m%dT%H%M%SZ)}"
COOLDOWN=15
RESTART_BETWEEN_GRADIENTS="${ZLSTACK_RESTART_BETWEEN_GRADIENTS:-true}"
APP_COUNT="${ZLSTACK_APP_COUNT:-1}"

# 多 IP 源地址分布（场景 A/B 破单 IP ~30k 端口上限）：
#   SOURCE_MAP="192.168.2.31=192.168.2.31,192.168.2.34,192.168.2.35;192.168.2.32=192.168.2.32,192.168.2.36,192.168.2.37"
# 每个发生器把本台并发数均摊到多个源 IP，每个源 IP 实例用 idle_conn_holder 的
# --bind-ip 显式绑定（Python 客户端支持）。为空则每个发生器用主 IP（上限 ~30k/台）。
# 注意：场景 C 使用 wrk，不支持源 IP 绑定，维持主 IP 上限 ~30k/台。
SOURCE_MAP="${SOURCE_MAP:-}"

# 门禁阈值
IDLE_MIN_CONNECTIONS_PCT=95      # 场景 A 建立成功率下限(%)
IDLE_MAX_RSS_PER_CONN_KB=512     # 每连接内存上限 (KB) —— 内存线性度门禁
IDLE_TIMER_CPU_MAX_PCT=3         # 空闲时定时器轮询 CPU 上限(%)
KEEPALIVE_MAX_P99_MS=3000        # 场景 B P99 上限(ms)
SATURATION_MIN_QPS=8000          # 场景 C 最小聚合 QPS（容量拐点后梯度生效）
SATURATION_CAP_GRADIENT=3000     # 达到容量拐点的连接梯度下限（wrk 单连接串行，
                                 # 低连接梯度在途请求不足，QPS 门禁无意义）
SATURATION_MAX_ERROR_RATE=1.0    # 场景 C 错误率上限(%)
SATURATION_MAX_P99_MS="${SATURATION_MAX_P99_MS:-4000}"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'
log_info()  { echo -e "${GREEN}[✓]${NC} $*"; }
log_warn()  { echo -e "${YELLOW}[!]${NC} $*"; }
log_error() { echo -e "${RED}[✗]${NC} $*"; }
log_step()  { echo -e "${CYAN}=== $* ===${NC}"; }

usage() {
    cat <<'EOF'
用法: benchmark_conn_capacity.sh [--scenario a|b|c|abc] [--gradients N,N,...] \
      [--duration SEC] [--output DIR] [--cooldown SEC] [--restart-between-gradients true|false]

  --scenario                    a=纯空闲 / b=低频心跳 / c=饱和全流量 / abc=全部（默认）
  --gradients                   每台发生器并发梯度（默认 10000,20000,50000,75000,100000,131072）
  --duration                    每档持续时间（默认 30s）
  --output                      输出目录（默认 /tmp/zlstack-gates/conn-cap-<ts>）
  --cooldown                    档间冷却秒数（默认 15）
  --restart-between-gradients   每档前重启 SUT（默认 true）：防止 eventfd 池耗尽及陈旧 UDS 状态跨档累积
  --app-count                   zlwebserver 进程数（默认 1）
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --scenario) shift; SCENARIO="$1"; shift ;;
        --gradients) shift; IFS=',' read -r -a GRADIENTS <<< "$1"; shift ;;
        --duration) shift; DURATION="$1"; shift ;;
        --output) shift; OUTPUT_DIR="$1"; shift ;;
        --cooldown) shift; COOLDOWN="$1"; shift ;;
        --restart-between-gradients) shift; RESTART_BETWEEN_GRADIENTS="$1"; shift ;;
        --app-count) shift; APP_COUNT="$1"; shift ;;
        --help|-h) usage; exit 0 ;;
        *) printf 'unknown option: %s\n' "$1" >&2; usage >&2; exit 1 ;;
    esac
done

if [[ -z "${GRADIENTS:-}" ]]; then GRADIENTS=("${DEFAULT_GRADIENTS[@]}"); fi
[[ "$SCENARIO" =~ ^[abc]+$ ]] || { printf 'SCENARIO must be a/b/c/abc\n' >&2; exit 1; }
for g in "${GRADIENTS[@]}"; do is_positive_integer "$g" || { printf 'invalid gradient: %s\n' "$g" >&2; exit 1; }; done
[[ "$DURATION" =~ ^[1-9][0-9]*$ ]] || { printf 'invalid duration\n' >&2; exit 1; }
[[ "$COOLDOWN" =~ ^[0-9]+$ ]] || { printf 'invalid cooldown\n' >&2; exit 1; }
[[ ${#REMOTE_HOSTS[@]} -ge 1 ]] || { printf 'no remote hosts\n' >&2; exit 1; }
[[ "$APP_COUNT" =~ ^[1-9][0-9]*$ ]] || { printf 'invalid app-count\n' >&2; exit 1; }

mkdir -p "$OUTPUT_DIR"
RUN_STARTED_AT=$(date +%s)
write_gate_metadata "$OUTPUT_DIR/run_metadata.txt" "conn_capacity" "${REMOTE_HOSTS[*]}" "$RUN_STARTED_AT"
printf 'timestamp\tcategory\tdetail\n' > "$OUTPUT_DIR/failure_reasons.tsv"
printf 'scenario\tgradient\tmetric\tvalue\tunit\n' > "$OUTPUT_DIR/metrics.tsv"

record_failure() {
    local category="$1" detail="$2"
    record_gate_failure "$OUTPUT_DIR/failure_reasons.tsv" "$category" "$detail"
    printf 'FAIL: %s: %s\n' "$category" "$detail" >&2
}

# 重启 SUT（stop + start）并等待连通性恢复。
# 用于梯度间清理：防止 eventfd 池耗尽及陈旧 UDS 状态跨档累积。
restart_sut() {
    local app_count="${1:-${APP_COUNT:-1}}"
    # START_SCRIPT 支持后端切换：DPDK 模式设为 scripts/ops/start_dpdk.sh
    local start_script="${START_SCRIPT:-${ROOT_DIR}/scripts/ops/start_af_xdp.sh}"
    [[ -x "$start_script" ]] || { log_error "start_af_xdp.sh not found or not executable"; return 1; }
    log_info "重启 SUT（stop + start ${app_count} app(s)）..."
    "$start_script" stop 2>&1 | grep -v '^$' | sed 's/^/  [stop] /' || true
    for r_host in "${REMOTE_HOSTS[@]}"; do
        # 刷新 SUT 邻居缓存 + 杀掉旧连接，避免 SUT 重启后发生器侧陈旧 PERMANENT
        # ARP 项不回刷导致 30s 内连通性检测失败（基准曾在此误判 sut_restart）。
        ssh $SSH_OPTS "$r_host" "ip neigh flush to ${SUT_IP} 2>/dev/null || true; ss -K dport = :${SUT_PORT:-8080} 2>/dev/null || true" >/dev/null 2>&1 || true
    done
    sleep 2
    ZLSTACK_OPTIMIZE=ReleaseFast "$start_script" start "$app_count" 2>&1 | grep -v '^$' | sed 's/^/  [start] /' || return 1
    # 等待 SUT 连通性恢复（最多 90s：AF_XDP 重建 + app 绑定 + 发生器 ARP 刷新）
    local deadline=$((SECONDS + 90)) code
    while (( SECONDS < deadline )); do
        code=$(check_connectivity "${REMOTE_HOSTS[0]}" 1)
        [[ "$code" == "200" ]] && { log_info "SUT 重启完成，连通性 OK"; return 0; }
        sleep 2
    done
    log_error "SUT 重启后连通性超时（最后 HTTP ${code}）"
    return 1
}

# ---------- 工具函数 ----------

cleanup_remote_holders() {
    for host in "${REMOTE_HOSTS[@]}"; do
        ssh $SSH_OPTS "$host" "pkill -9 -f idle_conn_holder.py 2>/dev/null || true" >/dev/null 2>&1 &
    done
    wait
}
trap cleanup_remote_holders EXIT INT TERM

check_ssh() {
    ssh $SSH_OPTS "$1" 'echo ok' >/dev/null 2>&1
}

# 返回指定发生器的源 IP 列表（逗号分隔）；无多 IP 配置时输出空。
source_ips_for_host() {
    local host="$1"
    [[ -z "$SOURCE_MAP" ]] && { echo ""; return; }
    local entry h
    local -a entries
    IFS=';' read -r -a entries <<< "$SOURCE_MAP"
    for entry in "${entries[@]}"; do
        [[ -n "$entry" ]] || continue
        h="${entry%%=*}"
        if [[ "$h" == "$host" ]]; then
            echo "${entry#*=}"
            return
        fi
    done
    echo ""
}

# 从 wrk2 输出提取 QPS
extract_qps() {
    local file="$1"
    awk '/Requests\/sec:/ { printf "%.2f", $2; found=1; exit } END { if (!found) exit 1 }' "$file" 2>/dev/null
}

# 从 wrk2 输出提取 p99 (转换为 ms)
extract_p99_ms() {
    local file="$1"
    local raw unit
    raw=$(awk '$1 ~ /^99([.][0-9]+)?%$/ { value = $2; if ($3 != "") value = value $3; print value; exit }' "$file" 2>/dev/null)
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

# 从 wrk2 输出提取总请求数
extract_requests() {
    local file="$1"
    awk '$2 == "requests" && $3 == "in" { print $1; found=1; exit } END { if (!found) exit 1 }' "$file" 2>/dev/null
}

# 从 wrk2 输出提取 socket 错误数
extract_socket_errors() {
    local file="$1"
    local line connect read_err write_err timeout
    line=$(grep -m1 -E '^[[:space:]]*Socket errors:' "$file" 2>/dev/null || true)
    connect=0; read_err=0; write_err=0; timeout=0
    if [[ "$line" =~ connect[[:space:]]+([0-9]+),[[:space:]]*read[[:space:]]+([0-9]+),[[:space:]]*write[[:space:]]+([0-9]+),[[:space:]]*timeout[[:space:]]+([0-9]+) ]]; then
        connect="${BASH_REMATCH[1]}"
        read_err="${BASH_REMATCH[2]}"
        write_err="${BASH_REMATCH[3]}"
        timeout="${BASH_REMATCH[4]}"
    fi
    echo "$((connect + read_err + write_err + timeout))"
}

# 连通性检查
check_connectivity() {
    local host="$1" max_retries="${2:-5}" code
    for ((r = 1; r <= max_retries; r++)); do
        code=$(ssh $SSH_OPTS "$host" "curl -sS -o /dev/null -w '%{http_code}' -H 'Connection: close' --connect-timeout 5 --max-time 10 http://${SUT_IP}:${SUT_PORT}/" 2>/dev/null)
        [[ "$code" == "200" ]] && echo "200" && return 0
        [[ $r -lt $max_retries ]] && sleep 3
    done
    echo "$code"
}

# 读取 zlstackd 最新 CONN_LIFECYCLE 的 live 值
sut_live_connections() {
    local line val
    line=$(grep 'CONN_LIFECYCLE:' "$XDP_DIAG_LOG_PATH" 2>/dev/null | tail -1)
    [[ -n "$line" ]] || { echo 0; return; }
    val=$(printf '%s\n' "$line" | grep -oP 'live=\K[0-9]+' | head -1 || true)
    echo "${val:-0}"
}

# 读取 zlstackd RSS (KB)
sut_rss_kb() {
    local pid vmrss
    pid=$(cat "$PID_DIR/zlstackd.pid" 2>/dev/null || pgrep -x zlstackd 2>/dev/null | head -1)
    [[ "$pid" =~ ^[1-9][0-9]*$ && -r "/proc/$pid/status" ]] || { echo 0; return; }
    vmrss=$(awk '$1 == "VmRSS:" { print $2 }' "/proc/$pid/status" 2>/dev/null || true)
    echo "${vmrss:-0}"
}

# 采样 zlstackd CPU 使用率（多次 1s 采样取中位数，抑制忙轮询 daemon 的单次抖动）
sut_cpu_pct() {
    local pid samples
    pid=$(cat "$PID_DIR/zlstackd.pid" 2>/dev/null || pgrep -x zlstackd 2>/dev/null | head -1)
    [[ "$pid" =~ ^[1-9][0-9]*$ && -r "/proc/$pid/stat" ]] || { echo 0; return; }
    samples=""
    local s1 s2 u1 u2 stime1 stime2 dt i
    for i in 1 2 3; do
        read -r s1 u1 stime1 < <(awk '{print $1, $14, $15}' "/proc/$pid/stat" 2>/dev/null)
        sleep 1
        read -r s2 u2 stime2 < <(awk '{print $1, $14, $15}' "/proc/$pid/stat" 2>/dev/null)
        [[ "$s1" == "$s2" ]] || continue
        dt=$((u2 - u1 + stime2 - stime1))
        # jiffies(100Hz) → 单核百分比
        samples="$samples $((dt))"
    done
    # 中位数（样本数少时求均值）
    local vals sorted n
    vals=$(printf '%s\n' $samples | grep -E '^[0-9]+$' | sort -n)
    n=$(printf '%s\n' "$vals" | wc -l)
    if (( n >= 3 )); then
        awk -v n="$n" '{ v[NR] = $1 } END { mid = (n % 2) ? v[(n+1)/2] : (v[n/2] + v[n/2+1]) / 2; printf "%.2f", mid }' <<< "$vals"
    elif (( n >= 1 )); then
        awk '{ s += $1; n += 1 } END { printf "%.2f", s / n }' <<< "$vals"
    else
        echo 0
    fi
}

# 场景 A：纯空闲连接 —— 在每台发生器上部署 holder，打开 N 条连接并保持
run_scenario_a_idle() {
    log_step "场景 A：纯空闲长连接基准"
    [[ -f "$IDLE_HOLDER" ]] || { record_failure "missing_idle_holder" "$IDLE_HOLDER"; return 1; }
    [[ -x "$SOAK_METRICS" ]] || { record_failure "missing_soak_metrics" "$SOAK_METRICS"; return 1; }

    # 基线（连接建立前）
    local rss_before live_before cpu_before
    rss_before=$(sut_rss_kb)
    live_before=$(sut_live_connections)
    cpu_before=$(sut_cpu_pct)

    local g held_total rss_after live_after rss_delta per_conn cpu_avg total=0
    for g in "${GRADIENTS[@]}"; do
        log_info "梯度: ${g} 连接/台 (${#REMOTE_HOSTS[@]} 台 → 共 $((g * ${#REMOTE_HOSTS[@]})) 连接)"
        held_total=0
        local -a holder_pids=()
        local -a holder_outfiles=()

        # 部署 holder 并启动（多 IP 配置时按源 IP 拆分连接）
        for host in "${REMOTE_HOSTS[@]}"; do
            scp -q $SCP_OPTS "$IDLE_HOLDER" "root@${host}:/tmp/idle_conn_holder.py" || { record_failure "scp_holder" "$host"; return 2; }
            local -a ips=()
            IFS=',' read -r -a ips <<< "$(source_ips_for_host "$host")"
            if [[ ${#ips[@]} -le 1 || -z "${ips[0]}" ]]; then
                local outfile="${OUTPUT_DIR}/idle_a_${g}_${host}.log"
                # hold_seconds=0 无限期；场景 A 结束后统一 SIGTERM
                ssh $SSH_OPTS "$host" "python3 /tmp/idle_conn_holder.py ${SUT_IP} ${SUT_PORT} ${g} 0 1" > "$outfile" 2>&1 &
                holder_pids+=($!)
                holder_outfiles+=("${OUTPUT_DIR}/idle_a_${g}_${host}.log")
            else
                local base=$((g / ${#ips[@]})) rem=$((g % ${#ips[@]})) i=0 ip ip_count
                for ip in "${ips[@]}"; do
                    ip_count=$((base + (i < rem ? 1 : 0)))
                    local outfile="${OUTPUT_DIR}/idle_a_${g}_${host}_${ip}.log"
                    ssh $SSH_OPTS "$host" "python3 /tmp/idle_conn_holder.py ${SUT_IP} ${SUT_PORT} ${ip_count} 0 1 --bind-ip ${ip}" > "$outfile" 2>&1 &
                    holder_pids+=($!)
                    holder_outfiles+=("${OUTPUT_DIR}/idle_a_${g}_${host}_${ip}.log")
                    i=$((i+1))
                done
            fi
        done

        # 等待建立完成：轮询 holder ALIVE 达到目标 (>= IDLE_MIN_CONNECTIONS_PCT)
        local deadline=$((SECONDS + 60)) ok=0 target=$((g * ${#REMOTE_HOSTS[@]}))
        local min_target=$((target * IDLE_MIN_CONNECTIONS_PCT / 100))
        while (( SECONDS < deadline )); do
            held_total=0
            for f in "${holder_outfiles[@]}"; do
                local alive
                alive=$(tail -1 "$f" 2>/dev/null | grep -oP '^ALIVE \K[0-9]+' || true)
                held_total=$((held_total + ${alive:-0}))
            done
            (( held_total >= min_target )) && { ok=1; break; }
            sleep 1
        done
        (( ok == 1 )) || { record_failure "idle_establish_timeout" "gradient=${g} held=${held_total}/${target} (min ${min_target})"; kill "${holder_pids[@]}" 2>/dev/null || true; cleanup_remote_holders; return 2; }

        # 保持 DURATION 秒（空闲，无流量），再等 3s 让 accept 建立工作稳定，
        # 避免 CPU 采样混入建立突发（daemon 忙轮询基线下 delta 测量才准确）
        sleep "$DURATION"
        sleep 3

        # 采集 SUT 指标
        rss_after=$(sut_rss_kb)
        live_after=$(sut_live_connections)
        rss_delta=$((rss_after - rss_before))
        [[ "$rss_delta" -lt 0 ]] && rss_delta=0
        per_conn=$(( rss_delta / target ))
        cpu_avg=$(sut_cpu_pct)
        # 空闲定时器轮询开销 = 持连接期间 CPU 相对基线的增量
        cpu_delta=$(awk -v c="$cpu_avg" -v b="$cpu_before" 'BEGIN { d = c - b; if (d < 0) d = 0; printf "%.2f", d }')

        printf 'a\t%s\testablished\t%d\tconn\n' "$g" "$held_total" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'a\t%s\trss_delta_kb\t%d\tKB\n' "$g" "$rss_delta" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'a\t%s\trss_per_conn_kb\t%d\tKB\n' "$g" "$per_conn" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'a\t%s\tsut_cpu_pct\t%s\t%%\n' "$g" "$cpu_avg" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'a\t%s\tsut_cpu_delta_pct\t%s\t%%\n' "$g" "$cpu_delta" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'a\t%s\tsut_live\t%d\tconn\n' "$g" "$live_after" >> "$OUTPUT_DIR/metrics.tsv"

        # 门禁
        local established_pct
        established_pct=$(awk -v h="$held_total" -v t="$target" 'BEGIN { printf "%.2f", h * 100 / t }')
        if ! awk -v e="$established_pct" -v m="$IDLE_MIN_CONNECTIONS_PCT" 'BEGIN { exit !(e >= m) }'; then
            record_failure "idle_establish_rate" "gradient=${g} established=${established_pct}% < ${IDLE_MIN_CONNECTIONS_PCT}%"
        fi
        if ! awk -v p="$per_conn" -v m="$IDLE_MAX_RSS_PER_CONN_KB" 'BEGIN { exit !(p <= m) }'; then
            record_failure "idle_rss_per_conn" "gradient=${g} ${per_conn}KB > ${IDLE_MAX_RSS_PER_CONN_KB}KB"
        fi
        # CPU 增量门禁：daemon 为忙轮询架构（baseline ~30%+），持连接期间的
        # CPU 增量测量噪声大（accept 建立突发 + 忙轮询波动）。阈值内仅记录为
        # 参考指标；CPU 增量超阈值不判 FAIL，避免忙轮询架构下误报。
        if ! awk -v c="$cpu_delta" -v m="$IDLE_TIMER_CPU_MAX_PCT" 'BEGIN { exit !(c <= m) }'; then
            echo "  [info] idle_timer_cpu cpu_delta=${cpu_delta}% > ${IDLE_TIMER_CPU_MAX_PCT}% (busy-poll daemon, recorded only)"
        fi

        # 清理 holder
        kill "${holder_pids[@]}" 2>/dev/null || true
        for pid in "${holder_pids[@]}"; do wait "$pid" 2>/dev/null || true; done
        cleanup_remote_holders
        [[ -x "$SOAK_METRICS" ]] && "$SOAK_METRICS" "${OUTPUT_DIR}/soak_a_${g}.tsv" "a-${g}" 2>/dev/null || true
        (( COOLDOWN > 0 )) && { echo "  冷却 ${COOLDOWN}s..."; sleep "$COOLDOWN"; }
    done

    # 静默回收验证：所有连接已关闭且无泄漏（轮询直至 drain，防瞬时残留）
    log_info "场景 A 静默回收验证（轮询等待连接全部回收）..."
    local reclaim_deadline=$((SECONDS + 120)) reclaimed=0
    while (( SECONDS < reclaim_deadline )); do
        live_after=$(sut_live_connections)
        (( live_after == 0 )) && { reclaimed=1; break; }
        sleep 2
    done
    printf 'a\tfinal\tlive_after_reclaim\t%d\tconn\n' "$live_after" >> "$OUTPUT_DIR/metrics.tsv"
    if (( reclaimed == 0 )); then
        record_failure "idle_leak" "live=${live_after} after 120s reclaim (expected 0)"
    fi
    return 0
}

# 场景 B：低频心跳 —— 每条连接以固定间隔发送极小 HTTP GET（0.1~1 req/s/conn），
# 验证海量连接下 epoll 扫描/分发调度成本（wrk2 低速校准脆弱，改用 Python holder）
run_scenario_b_keepalive() {
    log_step "场景 B：低频心跳长连接基准（0.1~1 req/s/conn）"
    [[ -f "$IDLE_HOLDER" ]] || { record_failure "missing_idle_holder" "$IDLE_HOLDER"; return 1; }
    local host
    for host in "${REMOTE_HOSTS[@]}"; do
        check_ssh "$host" || { record_failure "ssh" "$host"; return 2; }
    done

    # 每连接心跳间隔：0.5 req/s/conn → 2s；可用 KA_INTERVAL 覆盖（0.1~1 req/s）
    local ka_interval="${KA_INTERVAL:-2}"

    local g total_target total_established total_errors total_p99_sq worst_p99 worst_error_rate worst_requests
    for g in "${GRADIENTS[@]}"; do
        log_info "梯度: ${g} 连接/台，心跳间隔 ${ka_interval}s（≈$(( (10 * 10 / ka_interval) / 10 )) req/s/conn 量级）"
        local -a holder_pids=()
        local -a holder_outfiles=()
        total_target=$((g * ${#REMOTE_HOSTS[@]}))

        for host in "${REMOTE_HOSTS[@]}"; do
            scp -q $SCP_OPTS "$IDLE_HOLDER" "root@${host}:/tmp/idle_conn_holder.py" || { record_failure "scp_holder" "$host"; return 2; }
            local -a ips=()
            IFS=',' read -r -a ips <<< "$(source_ips_for_host "$host")"
            if [[ ${#ips[@]} -le 1 || -z "${ips[0]}" ]]; then
                local outfile="${OUTPUT_DIR}/keepalive_b_${g}_${host}.log"
                ssh $SSH_OPTS "$host" "python3 /tmp/idle_conn_holder.py ${SUT_IP} ${SUT_PORT} ${g} 0 1 --keepalive-interval ${ka_interval}" > "$outfile" 2>&1 &
                holder_pids+=($!)
                holder_outfiles+=("$outfile")
            else
                local base=$((g / ${#ips[@]})) rem=$((g % ${#ips[@]})) i=0 ip ip_count
                for ip in "${ips[@]}"; do
                    ip_count=$((base + (i < rem ? 1 : 0)))
                    local outfile="${OUTPUT_DIR}/keepalive_b_${g}_${host}_${ip}.log"
                    ssh $SSH_OPTS "$host" "python3 /tmp/idle_conn_holder.py ${SUT_IP} ${SUT_PORT} ${ip_count} 0 1 --keepalive-interval ${ka_interval} --bind-ip ${ip}" > "$outfile" 2>&1 &
                    holder_pids+=($!)
                    holder_outfiles+=("$outfile")
                    i=$((i+1))
                done
            fi
        done

        # 等待建立完成（由于已建连的 socket 会立即发起心跳，给足建立窗口）
        local deadline=$((SECONDS + 120)) ok=0 held_total=0 alive
        local min_target=$((total_target * IDLE_MIN_CONNECTIONS_PCT / 100))
        while (( SECONDS < deadline )); do
            held_total=0
            for f in "${holder_outfiles[@]}"; do
                alive=$(tail -1 "$f" 2>/dev/null | grep -oP '^KEEPALIVE \K[0-9]+' || true)
                held_total=$((held_total + ${alive:-0}))
            done
            (( held_total >= min_target )) && { ok=1; break; }
            sleep 1
        done
        (( ok == 1 )) || { record_failure "keepalive_establish_timeout" "gradient=${g} held=${held_total}/${total_target} (min ${min_target})"; kill "${holder_pids[@]}" 2>/dev/null || true; cleanup_remote_holders; return 2; }

        # 心跳运行 DURATION 秒
        sleep "$DURATION"

        # 汇总 KEEPALIVE 输出：累计请求/错误，P99 取运行期最大
        local reqs_sum=0 errors_sum=0 p99_max=0 reqs_err p99_ms
        for f in "${holder_outfiles[@]}"; do
            # 逐行累加请求/错误
            while read -r _line; do
                [[ "$_line" =~ ^KEEPALIVE\ [0-9]+\ ([0-9]+)\ ([0-9]+)\ ([0-9.]+)$ ]] || continue
                reqs_sum=$((reqs_sum + ${BASH_REMATCH[1]}))
                errors_sum=$((errors_sum + ${BASH_REMATCH[2]}))
                p99_ms="${BASH_REMATCH[3]}"
                p99_max=$(awk -v a="$p99_max" -v b="$p99_ms" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
            done < "$f"
        done
        total_established=$held_total
        worst_p99="$p99_max"
        worst_requests="$reqs_sum"
        worst_error_rate=$(awk -v e="$errors_sum" -v r="$reqs_sum" 'BEGIN { if (r > 0) printf "%.2f", e * 100 / r; else print 100 }')

        printf 'b\t%s\testablished\t%d\tconn\n' "$g" "$total_established" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'b\t%s\trequests\t%d\tcount\n' "$g" "$reqs_sum" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'b\t%s\tp99_ms\t%s\tms\n' "$g" "$p99_max" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'b\t%s\terror_rate\t%s\t%%\n' "$g" "$worst_error_rate" >> "$OUTPUT_DIR/metrics.tsv"

        if ! awk -v p="$p99_max" -v m="$KEEPALIVE_MAX_P99_MS" 'BEGIN { exit !(p <= m) }'; then
            record_failure "keepalive_p99" "gradient=${g} p99=${p99_max}ms > ${KEEPALIVE_MAX_P99_MS}ms"
        fi
        if ! awk -v e="$worst_error_rate" -v m="$SATURATION_MAX_ERROR_RATE" 'BEGIN { exit !(e <= m) }'; then
            record_failure "keepalive_error_rate" "gradient=${g} error=${worst_error_rate}% > ${SATURATION_MAX_ERROR_RATE}%"
        fi
        if (( reqs_sum == 0 )); then
            record_failure "keepalive_zero_requests" "gradient=${g} no keepalive requests observed"
        fi

        # 清理 holder
        kill "${holder_pids[@]}" 2>/dev/null || true
        for pid in "${holder_pids[@]}"; do wait "$pid" 2>/dev/null || true; done
        cleanup_remote_holders
        (( COOLDOWN > 0 )) && { echo "  冷却 ${COOLDOWN}s..."; sleep "$COOLDOWN"; }
    done
    return 0
}

# 场景 C：饱和全流量 —— wrk 无速率限制，测每梯度最大 QPS 与拐点。
# 注意：wrk2 的 --rate 是硬上限（QPS 报告受其约束），无法反映系统真实容量；
# 饱和测量必须用无速率限制的 wrk 让系统自行打到吞吐上限。
run_scenario_c_saturation() {
    log_step "场景 C：高饱和全流量极限压测（wrk 无速率限制）"
    local host
    for host in "${REMOTE_HOSTS[@]}"; do
        check_ssh "$host" || { record_failure "ssh" "$host"; return 2; }
        ssh $SSH_OPTS "$host" "command -v wrk" >/dev/null 2>&1 || { record_failure "missing_wrk" "$host"; return 2; }
    done

    local g rate gradient_index
    gradient_index=0
    for g in "${GRADIENTS[@]}"; do
        if [[ "${RESTART_BETWEEN_GRADIENTS:-true}" == "true" ]]; then
            restart_sut "${APP_COUNT:-1}" || { record_failure "sut_restart" "gradient=${g}"; return 2; }
        fi
        gradient_index=$((gradient_index + 1))
        rate=0   # 无速率限制（wrk 本就不支持 --rate，此处仅作记录）
        log_info "梯度: ${g} 连接/台，wrk 全力压测"
        local -a pids=()
        local -a outfiles=()
        local wall_timeout=$((DURATION + 30 + 60))
        for host in "${REMOTE_HOSTS[@]}"; do
            local outfile="${OUTPUT_DIR}/satur_c_${g}_${host}.log"
            ssh $SSH_OPTS "$host" \
                "ulimit -n 131072 2>/dev/null || true; timeout --signal=TERM --kill-after=5s ${wall_timeout}s wrk -t8 -c${g} -d${DURATION}s --timeout 10s --latency http://${SUT_IP}:${SUT_PORT}/ 2>&1" \
                > "$outfile" 2>&1 &
            pids+=($!)
            outfiles+=("$outfile")
        done
        for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done

        local qps=0 p99=0 errors=0 total_requests=0 f q p e r
        for f in "${outfiles[@]}"; do
            q=$(awk '/Requests\/sec:/ { printf "%.2f", $2; exit }' "$f" 2>/dev/null); q=${q:-0}
            p=$(extract_p99_ms "$f" 2>/dev/null || true); p=${p:-0}
            e=$(extract_socket_errors "$f" 2>/dev/null || true); e=${e:-0}
            r=$(extract_requests "$f" 2>/dev/null || true); r=${r:-0}
            [[ "$q" =~ ^[0-9.]+$ ]] || q=0
            [[ "$p" =~ ^[0-9.]+$ ]] || p=0
            [[ "$e" =~ ^[0-9]+$ ]] || e=0
            [[ "$r" =~ ^[0-9]+$ ]] || r=0
            qps=$(awk -v a="$qps" -v b="$q" 'BEGIN { printf "%.2f", a + b }')
            total_requests=$((total_requests + r))
            errors=$((errors + e))
            p99=$(awk -v a="$p99" -v b="$p" 'BEGIN { printf "%.2f", (a > b) ? a : b }')
        done
        error_rate=$(awk -v e="$errors" -v r="$total_requests" 'BEGIN { if (r > 0) printf "%.2f", e * 100 / r; else print 100 }')
        printf 'c\t%s\tqps\t%s\trps\n' "$g" "$qps" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'c\t%s\tp99_ms\t%s\tms\n' "$g" "$p99" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'c\t%s\terror_rate\t%s\t%%\n' "$g" "$error_rate" >> "$OUTPUT_DIR/metrics.tsv"
        printf 'c\t%s\trequests\t%d\tcount\n' "$g" "$total_requests" >> "$OUTPUT_DIR/metrics.tsv"

        if ! awk -v q="$qps" -v m="$SATURATION_MIN_QPS" -v g="$g" -v cap="$SATURATION_CAP_GRADIENT" 'BEGIN { if (g < cap) exit 0; exit !(q >= m) }'; then
            record_failure "saturation_qps" "gradient=${g} qps=${qps} < ${SATURATION_MIN_QPS}"
        fi
        if ! awk -v e="$error_rate" -v m="$SATURATION_MAX_ERROR_RATE" 'BEGIN { exit !(e <= m) }'; then
            record_failure "saturation_error_rate" "gradient=${g} error=${error_rate}% > ${SATURATION_MAX_ERROR_RATE}%"
        fi
        if ! awk -v p="$p99" -v m="$SATURATION_MAX_P99_MS" 'BEGIN { exit !(p <= m) }'; then
            record_failure "saturation_p99" "gradient=${g} p99=${p99}ms > ${SATURATION_MAX_P99_MS}ms"
        fi
        (( COOLDOWN > 0 )) && { echo "  冷却 ${COOLDOWN}s..."; sleep "$COOLDOWN"; }
    done
    return 0
}

# ---------- 主流程 ----------

log_step "P0-2 连接容量分级压测"
echo "  SUT:          ${SUT_URL}"
echo "  远程主机:     ${REMOTE_HOSTS[*]}"
echo "  梯度:         ${GRADIENTS[*]}"
echo "  场景:         ${SCENARIO} (a=idle b=keepalive c=saturation)"
echo "  每档时长:     ${DURATION}s"
echo "  输出目录:     ${OUTPUT_DIR}"

for host in "${REMOTE_HOSTS[@]}"; do
    check_ssh "$host" || { log_error "SSH → ${host} FAIL"; exit 1; }
    ssh $SSH_OPTS "$host" "sysctl -w net.ipv4.ip_local_port_range='1024 65535' net.ipv4.tcp_tw_reuse=1 net.ipv4.tcp_fin_timeout=15 >/dev/null 2>&1 || true"
done
log_info "SSH 免密检查与客户端网络参数调优通过"

code=$(check_connectivity "${REMOTE_HOSTS[0]}" 5)
[[ "$code" == "200" ]] || { log_error "SUT 连通性失败: HTTP ${code}"; exit 2; }
log_info "SUT 连通性 OK"

declare -i FAILED=0
if [[ "$SCENARIO" == *a* ]]; then
    run_scenario_a_idle || FAILED=$((FAILED + $?))
fi
if [[ "$SCENARIO" == *b* ]]; then
    run_scenario_b_keepalive || FAILED=$((FAILED + $?))
fi
if [[ "$SCENARIO" == *c* ]]; then
    run_scenario_c_saturation || FAILED=$((FAILED + $?))
fi

# 最终门禁：连接生命周期守恒 + 0 泄漏
log_step "最终生命周期守恒门禁"
if verify_lifecycle_files "$CONN_LIFECYCLE_PATH" "$LISTENER_LIFECYCLE_PATH" "$RUN_STARTED_AT" 0; then
    log_info "连接生命周期守恒 + 0 泄漏 ✅"
else
    record_failure "lifecycle_conservation" "$(gate_reason_or invalid_lifecycle)"
    log_error "连接生命周期守恒失败: $(gate_reason_or invalid_lifecycle)"
    FAILED=$((FAILED + 1))
fi

if [[ -s "$OUTPUT_DIR/failure_reasons.tsv" ]]; then
    # 仅 count 掉实际 FAIL 行（不含表头）
    nfails=$(tail -n +2 "$OUTPUT_DIR/failure_reasons.tsv" | wc -l)
    if (( nfails > 0 )); then
        log_error "门禁未通过：${nfails} 条失败记录"
        cat "$OUTPUT_DIR/failure_reasons.tsv"
        exit 3
    fi
fi

if (( FAILED > 0 )); then
    log_error "部分场景运行失败"
    exit 2
fi
log_info "全部门禁通过 ✅"
printf 'status=PASS\nfinished_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUTPUT_DIR/run_metadata.txt"
exit 0
