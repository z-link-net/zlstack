#!/usr/bin/env bash
# =============================================================================
# zlstack 48 小时全协议栈与多语言长稳自动化压测主控 (2 天 / 48 轮 / 每 1 小时)
#
# 核心架构原则（用户战略指导）：
#   1. zlstackd 常驻不重启，zlwebserver 也是常驻基石服务；
#   2. C/Go/Rust/Python/Node.js 示例应用全量常驻运行 (8081~8083, 8444~8445)，
#      启动后全程常驻，不需要每次压测重复启动/停止；
#   3. 每 1 小时自动执行一轮全矩阵压测 (48 小时共 48 轮 Cycle)；
#   4. 专设混沌故障工程 (Chaos Engineering)：故意制造端口冲突与应用 kill -9，
#      检验错误提示精准性与协议栈 CascadeReaper 级联清收自愈能力；
#   5. zlbench 长期压测平台高频发压，zlstack-cli 全维度实时透视与指标对账。
#
# 用法:
#   ./scripts/soak/soak_48h_runner.sh start [--hours 48] [--interval 3600]
#   ./scripts/soak/soak_48h_runner.sh run-single-cycle [--short|--short-full]
#   ./scripts/soak/soak_48h_runner.sh status
#   ./scripts/soak/soak_48h_runner.sh report
#   ./scripts/soak/soak_48h_runner.sh stop
# =============================================================================
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SDK_DIR="${SDK_DIR:-${ROOT_DIR}/../zlstack-sdk}"
OUTPUT_DIR="${SOAK_OUTPUT_DIR:-/tmp/zlstack-soak-48h}"
GLOBAL_LOCK_FILE="${SOAK_GLOBAL_LOCK_FILE:-/tmp/zlstack-soak-48h.global.lock}"
PID_FILE="${OUTPUT_DIR}/soak_runner.pid"
APPS_PID_FILE="${OUTPUT_DIR}/permanent_apps.pid"
STATE_FILE="${OUTPUT_DIR}/state.env"
SUMMARY_MD="${OUTPUT_DIR}/SUMMARY.md"
HISTORY_TSV="${OUTPUT_DIR}/history.tsv"

SUT_IP="${SUT_IP:-192.168.2.148}"
MGMT_IP="${MGMT_IP:-192.168.2.149}"
LOADGEN_IP="${LOADGEN_IP:-192.168.2.31}"
LOADGEN2_IP="${LOADGEN2_IP:-192.168.2.32}"
ZLBENCH_LOCAL="${ZLBENCH_LOCAL:-/usr/local/bin/zlbench}"
SSH_OPTS=(-b "$MGMT_IP" -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2 -o BatchMode=yes)

TOTAL_HOURS=48
CYCLE_INTERVAL=3600 # 1 小时 = 3600 秒
BENCH_DURATION="${BENCH_DURATION:-30}"   # 正常压测持续 30 秒

export LD_LIBRARY_PATH="${SDK_DIR}/zig-out/lib:${LD_LIBRARY_PATH:-}"
mkdir -p "${OUTPUT_DIR}"

log_info()  { printf "[%s] [INFO] %s\n"  "$(date '+%Y-%m-%d %H:%M:%S')" "$*"; }
log_warn()  { printf "[%s] [WARN] %s\n"  "$(date '+%Y-%m-%d %H:%M:%S')" "$*"; }
log_error() { printf "[%s] [ERROR] %s\n" "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >&2; }
log_chaos() { printf "[%s] [CHAOS] %s\n" "$(date '+%Y-%m-%d %H:%M:%S')" "$*"; }

# -----------------------------------------------------------------------------
# 辅助函数: 精准提取 zlbench JSON 报表字段 (qps, p50, p99, requests_failed)
# -----------------------------------------------------------------------------
parse_zlbench_metrics() {
    local tolerate="${2:-0}"
    local expected="${3:-}"
    local args=("$1")
    if (( tolerate == 1 )); then
        args=(--tolerate-client-saturation "${args[@]}")
    fi
    if [[ -n "$expected" ]]; then
        args=(--expected-nodes "$expected" "${args[@]}")
    fi
    python3 "${ROOT_DIR}/scripts/soak/soak_48h_check.py" metrics "${args[@]}"
}

cycle_fail() {
    cycle_failed=1
    log_error "$*"
    printf '%s\n' "$*" >> "${cycle_dir}/failures.txt"
}

is_client_side_jitter() {
    local json_file="$1" rc="$2"
    [[ -f "$json_file" ]] || return 1
    python3 -c '
import sys, json
try:
    with open(sys.argv[1], "r", encoding="utf-8") as f:
        d = json.load(f)
    failed = d.get("requests_failed", 1)
    success = d.get("requests_success", 0)
    reason = str(d.get("validity_reason", ""))
    rc = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    nodes = d.get("nodes")
    has_nodes = isinstance(nodes, list) and len(nodes) > 0
    if has_nodes:
        for node in nodes:
            if not isinstance(node, dict) or node.get("requests_failed", 1) != 0 or node.get("requests_sent", 0) <= 0:
                sys.exit(1)
    elif "remote_node" in reason:
        sys.exit(1)
    is_jitter = (rc == 2) or ("client" in reason) or ("remote_node" in reason and has_nodes)
    if failed == 0 and success > 0 and is_jitter:
        sys.exit(0)
    sys.exit(1)
except Exception:
    sys.exit(1)
' "$json_file" "$rc"
}

# Keep command, exit status and original output together; never synthesize zeroes.
run_bench() {
    local name="$1" command="$2" mode="${3:-remote}" expected_nodes="${4:-}" rc=0 metrics attempt=1 max_attempts=2
    if [[ "${SOAK_SHORT_PROFILE:-0}" == 1 ]]; then
        command="${command//-c 100 /-c 10 }"
        command="${command//-c 50 /-c 5 }"
    fi
    printf '%s\n' "$command" > "${cycle_dir}/${name}.command"

    while (( attempt <= max_attempts )); do
        rc=0
        local attempt_json="${cycle_dir}/${name}.attempt${attempt}.json"
        local attempt_err="${cycle_dir}/${name}.attempt${attempt}.err"
        local attempt_exit="${cycle_dir}/${name}.attempt${attempt}.exit"

        if [[ "$mode" == local ]]; then
            timeout --kill-after=5 "$((BENCH_DURATION + 90))" bash -c "$command" \
                > "$attempt_json" 2> "$attempt_err" || rc=$?
        else
            timeout --kill-after=5 "$((BENCH_DURATION + 30))" ssh "${SSH_OPTS[@]}" "root@${LOADGEN_IP}" \
                "timeout --kill-after=5 $((BENCH_DURATION + 15)) $command" \
                > "$attempt_json" 2> "$attempt_err" || rc=$?
        fi
        printf '%s\n' "$rc" > "$attempt_exit"

        # 同步保留当前最新结果至主文件，且独立保留每一次 attempt 的快照
        cp -f "$attempt_json" "${cycle_dir}/${name}.json"
        cp -f "$attempt_err" "${cycle_dir}/${name}.err"
        cp -f "$attempt_exit" "${cycle_dir}/${name}.exit"

        metrics=""
        if (( rc == 0 )) && metrics=$(parse_zlbench_metrics "${cycle_dir}/${name}.json" 0 "$expected_nodes" 2>> "${cycle_dir}/${name}.err"); then
            BENCH_METRICS="$metrics"
            return 0
        fi

        # 方案 B: 若服务端 0 错误且属于发压机饱和/重传瞬态抖动，允许自动重测 1 次
        if (( attempt < max_attempts )) && is_client_side_jitter "${cycle_dir}/${name}.json" "$rc"; then
            log_warn "$name: client-side saturation/jitter detected (server requests_failed=0, exit=$rc). Retrying once..."
            sleep 2
            attempt=$((attempt + 1))
            continue
        fi

        # 若已重试 1 次后仍因发压机背景瞬态抖动报错(rc=2/valid=false)，但服务端依然保持 100% 成功且 0 错误
        # 正式生产运行严格禁用容忍分支 (SOAK_FORMAL_GATE=1 或非预热)，任何发压端饱和均 fail-closed
        if [[ "${SOAK_FORMAL_GATE:-1}" == 0 ]] && is_client_side_jitter "${cycle_dir}/${name}.json" "$rc" && \
           metrics=$(parse_zlbench_metrics "${cycle_dir}/${name}.json" 1 "$expected_nodes" 2>> "${cycle_dir}/${name}.err"); then
            log_warn "$name: tolerated client-side saturation after retry (server requests_failed=0, exit=$rc)"
            BENCH_METRICS="$metrics"
            return 0
        fi

        # 出现真实服务端失败或无法容忍的错误
        if (( rc != 0 )); then
            cycle_fail "$name: command exited $rc"
        fi
        if [[ -z "$metrics" ]]; then
            cycle_fail "$name: invalid report or request SLA failed"
            metrics='NA NA NA NA'
        fi
        BENCH_METRICS="$metrics"
        return 1
    done
}

run_distributed_bench() {
    local name="$1" proto="$2" connections="$3" streams="$4" url="$5" cluster_cfg_q local_bench_q
    printf -v cluster_cfg_q '%q' "${OUTPUT_DIR}/cluster_two_host.toml"
    printf -v local_bench_q '%q' "$ZLBENCH_LOCAL"
    run_bench "$name" "${local_bench_q} run -D --nodes ${LOADGEN_IP},${LOADGEN2_IP} -C ${cluster_cfg_q} -c ${connections} -s ${streams} -t 4 -p ${proto} -d ${BENCH_DURATION}s --latency --json ${url}" local "${LOADGEN_IP},${LOADGEN2_IP}"
}

capture_cli() {
    local file="$1"; shift
    local rc=0
    timeout --kill-after=2 10 zlstack-cli "$@" > "${cycle_dir}/$file" 2>&1 || rc=$?
    printf '%s\n' "$rc" > "${cycle_dir}/$file.exit"
    if (( rc != 0 )) || [[ ! -s "${cycle_dir}/$file" ]]; then
        cycle_fail "CLI $*: missing output or exit $rc"
        return 1
    fi
}

proc_identity() {
    local stat
    [[ "$1" =~ ^[1-9][0-9]*$ ]] || return 1
    stat=$(cat "/proc/$1/stat" 2>/dev/null) || return 1
    stat="${stat##*) }"
    read -r -a fields <<< "$stat"
    printf '%s\n' "${fields[19]}"
}

record_owned_app() {
    local born
    born=$(proc_identity "$1") || { log_error "unable to record owned application PID=$1"; return 1; }
    printf '%s %s\n' "$1" "$born" >> "$APPS_PID_FILE"
}

# All nine resident processes are checked, including both native H3 servers.
check_residents() {
    local pattern pid rss fd born old_pid old_born old_rss old_fd index=0
    local patterns=(zlstackd zlwebserver go_https_server rust_https_server
        bindings/c/examples/echo_server bindings/python/examples/echo_server.py
        bindings/nodejs/examples/echo_server.js go_quic_server rust_quic_server)
    for pattern in "${patterns[@]}"; do
        index=$((index + 1))
        read -r pid rss fd < <(get_proc_stat "$pattern")
        (( rss > 0 && fd > 0 )) || { cycle_fail "resident has no readable RSS/FD: $pattern"; continue; }
        born=$(proc_identity "$pid") || { cycle_fail "resident missing: $pattern"; continue; }
        local baseline="${OUTPUT_DIR}/resident_${index}.baseline"
        if [[ -f "$baseline" ]]; then
            read -r old_pid old_born old_rss old_fd < "$baseline"
            if [[ "$pid $born" != "$old_pid $old_born" ]]; then
                cycle_fail "resident restarted: $pattern"
                continue
            fi
            if [[ "${WARMUP_CYCLE:-0}" == 1 ]]; then
                # Establish the resource baseline after the warm-up matrix.
                printf '%s %s %s %s\n' "$pid" "$born" "$rss" "$fd" > "$baseline"
            else
                (( fd <= old_fd + 5 )) || cycle_fail "FD growth: $pattern ($old_fd -> $fd)"
                if [[ "$pattern" == zlstackd ]]; then
                    (( rss * 100 <= old_rss * 110 )) || cycle_fail "daemon RSS growth exceeds 10%"
                fi
            fi
        else
            printf '%s %s %s %s\n' "$pid" "$born" "$rss" "$fd" > "$baseline"
        fi
    done
}

get_proc_stat() {
    local pname="$1"
    local pid rss fd
    case "$pname" in
        zlstackd|zlwebserver|go_https_server|go_quic_server) pid=$(pgrep -x "$pname" || true) ;;
        *) pid=$(pgrep -f "(^|/)$pname( |$)" || true) ;;
    esac
    # Multiple matches are ambiguous; do not silently inspect only one process.
    [[ "$pid" != *$'\n'* ]] || pid=""
    if [[ -z "$pid" ]]; then
        echo "0 0 0"
        return
    fi
    rss=$(awk '/VmRSS/{print $2}' "/proc/$pid/status" 2>/dev/null || echo 0)
    rss=$((rss / 1024)) # MB
    fd=$(find "/proc/$pid/fd" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l)
    echo "$pid $rss $fd"
}

ensure_loadgen_arp() {
    local iface="${SUT_IFACE:-ens16f1}"
    local xdp_mac host
    xdp_mac=$(cat "/sys/class/net/${iface}/address") || return 1
    for host in "$LOADGEN_IP" "$LOADGEN2_IP"; do
        timeout --kill-after=2 15 ssh "${SSH_OPTS[@]}" "root@${host}" "dev=\$(ip route get ${SUT_IP} | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -n1); test -n \"\$dev\" && ip neigh replace ${SUT_IP} lladdr ${xdp_mac} nud permanent dev \"\$dev\"" || return 1
    done
}

# -----------------------------------------------------------------------------
# 常驻服务管理: 一键启动与停止多语言示例应用 (Go/Rust/C/Python/Node.js)
# -----------------------------------------------------------------------------
start_permanent_apps() {
    log_info "检查并启动多语言生态常驻应用..."

    # 1. Go HTTPS / H2 Server (Port 8444)
    if ! pgrep -f "go_https_server" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 Go HTTPS/H2 服务 (Port 8444)..."
        PORT=8444 TLS_ENABLED=true setsid nohup "${SDK_DIR}/bindings/go/bin/go_https_server" > "${OUTPUT_DIR}/app_go.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # 2. Rust Tokio HTTPS / H2 Server (Port 8445)
    if ! pgrep -f "rust_https_server" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 Rust Tokio HTTPS/H2 服务 (Port 8445)..."
        PORT=8445 TLS_ENABLED=true setsid nohup "${SDK_DIR}/bindings/rust/crates/zlstack-tokio/target/release/examples/rust_https_server" > "${OUTPUT_DIR}/app_rust.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # 3. C Zero-Copy Echo Server (Port 8081)
    if ! pgrep -f "bindings/c/examples/echo_server" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 C 零拷贝服务 (Port 8081)..."
        PORT=8081 setsid nohup "${SDK_DIR}/bindings/c/examples/echo_server" > "${OUTPUT_DIR}/app_c.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # 4. Python Zero-Copy Server (Port 8082)
    if ! pgrep -f "bindings/python/examples/echo_server.py" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 Python 零拷贝服务 (Port 8082)..."
        PORT=8082 setsid nohup python3 "${SDK_DIR}/bindings/python/examples/echo_server.py" > "${OUTPUT_DIR}/app_py.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # 5. Node.js Zero-Copy Server (Port 8083)
    if ! pgrep -f "bindings/nodejs/examples/echo_server.js" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 Node.js 零拷贝服务 (Port 8083)..."
        PORT=8083 setsid nohup node "${SDK_DIR}/bindings/nodejs/examples/echo_server.js" > "${OUTPUT_DIR}/app_node.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # 6. Go Native QUIC / HTTP/3 Server (Port 9444, quic-go over userspace UDP)
    if ! pgrep -f "go_quic_server" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 Go HTTP/3 服务 (Port 9444, quic-go)..."
        PORT=9444 UDP_PORT=9444 TLS_ENABLED=true setsid nohup "${SDK_DIR}/bindings/go/bin/go_quic_server" > "${OUTPUT_DIR}/app_go_quic.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # 7. Rust Tokio Quinn HTTP/3 Server (Port 9445, quinn over userspace UDP)
    if ! pgrep -f "rust_quic_server" >/dev/null 2>&1; then
        log_info "  -> 启动常驻 Rust Quinn HTTP/3 服务 (Port 9445, quinn)..."
        PORT=9445 UDP_PORT=9445 TLS_ENABLED=true setsid nohup "${SDK_DIR}/bindings/rust/crates/zlstack-tokio/target/release/examples/rust_quic_server" > "${OUTPUT_DIR}/app_rust_quic.log" 2>&1 8>&- 9>&- &
        record_owned_app "$!" || return 1
    fi

    # SDK processes can exist before their UDS registration and port bind
    # complete. Do not establish FD/RSS baselines against half-started apps.
    local snapshot ready port deadline=$((SECONDS + 45))
    while :; do
        snapshot=$(timeout --kill-after=2 10 zlstack-cli ss 2>/dev/null) || snapshot=""
        ready=1
        for port in 8081 8082 8083 8444 8445 9444 9445; do
            grep -Eq ":${port}[[:space:]]" <<< "$snapshot" || { ready=0; break; }
        done
        (( ready == 1 )) && break
        (( SECONDS >= deadline )) && { log_error "SDK listener registration did not complete within 45s"; return 1; }
        sleep 1
    done
    log_info "多语言常驻服务端口已完成注册: 8081-8083, 8444-8445, 9444-9445"
}

stop_permanent_apps() {
    log_info "停止多语言常驻服务..."
    local pid born attempt live
    if [[ -f "$APPS_PID_FILE" ]]; then
        while read -r pid born; do
            [[ "$(proc_identity "$pid")" == "$born" ]] && kill "$pid" 2>/dev/null || true
        done < "$APPS_PID_FILE"
        for ((attempt=0; attempt<5; attempt++)); do
            live=0
            while read -r pid born; do
                [[ "$(proc_identity "$pid")" == "$born" ]] && { live=1; break; }
            done < "$APPS_PID_FILE"
            (( live == 0 )) && break
            sleep 1
        done
        while read -r pid born; do
            if [[ "$(proc_identity "$pid")" == "$born" ]]; then
                log_warn "owned application PID=$pid did not exit after TERM; sending KILL"
                kill -KILL "$pid" 2>/dev/null || true
            fi
        done < "$APPS_PID_FILE"
    fi
    rm -f "${APPS_PID_FILE}"
}

# -----------------------------------------------------------------------------
# 核心流程: 单个 Cycle 执行流水线 (每 1 小时触发一次)
# -----------------------------------------------------------------------------
execute_cycle() {
    local cycle_num="$1"
    local cycle_failed=0 BENCH_METRICS
    local cycle_deadline=${CYCLE_DEADLINE:-$((SECONDS + CYCLE_INTERVAL))}
    local cycle_dir="${OUTPUT_DIR}/cycle_$(printf "%02d" "$cycle_num")"
    mkdir -p "${cycle_dir}" || return 1
    date -u +%Y-%m-%dT%H:%M:%SZ > "${cycle_dir}/started_at_utc"

    local total_cycles=$((CYCLE_INTERVAL > 0 ? (TOTAL_HOURS * 3600 / CYCLE_INTERVAL) : 48))
    log_info "=========================================================================="
    if [[ "${WARMUP_CYCLE:-0}" == 1 ]]; then
        log_info ">>> 开始预热 Cycle 0（验证全矩阵，结束后采集资源基线）<<<"
    else
        local interval_desc="${CYCLE_INTERVAL} 秒"
        if (( CYCLE_INTERVAL >= 60 && CYCLE_INTERVAL % 60 == 0 )); then
            interval_desc="每 $((CYCLE_INTERVAL / 60)) 分钟"
        fi
        log_info ">>> 开始执行 Cycle ${cycle_num} / ${total_cycles} (${interval_desc}全矩阵长稳压测) <<<"
    fi
    log_info "=========================================================================="

    # 确保常驻应用均在线且发压机网络映射精准指向当前 UP 的 XDP 接口
    check_residents
    if (( cycle_failed != 0 )); then
        printf "TEST_GATE_RESULT=FAIL process_exit_code=1\n" > "${cycle_dir}/gate_result.txt"
        return 1
    fi
    ensure_loadgen_arp || cycle_fail "loadgen ARP setup failed"

    # --- Stage 1: 检查 7 大常驻服务健康基线 (zlstack-cli) ---
    log_info "[Stage 1/6] 巡检 7 大常驻基础设施 (zlstackd, zlwebserver & 5 语言)..."
    read -r daemon_pid daemon_rss_init daemon_fd_init < <(get_proc_stat "zlstackd")
    read -r web_pid web_rss_init web_fd_init < <(get_proc_stat "zlwebserver")
    read -r go_pid go_rss_init go_fd_init < <(get_proc_stat "go_https_server")
    read -r rust_pid rust_rss_init rust_fd_init < <(get_proc_stat "rust_https_server")
    read -r c_pid c_rss_init c_fd_init < <(get_proc_stat "bindings/c/examples/echo_server")
    read -r py_pid py_rss_init py_fd_init < <(get_proc_stat "bindings/python/examples/echo_server.py")
    read -r node_pid node_rss_init node_fd_init < <(get_proc_stat "bindings/nodejs/examples/echo_server.js")

    log_info "  [常驻] zlstackd:    PID=${daemon_pid}, RSS=${daemon_rss_init}MB, FD=${daemon_fd_init}"
    log_info "  [常驻] zlwebserver: PID=${web_pid}, RSS=${web_rss_init}MB, FD=${web_fd_init}"
    log_info "  [常驻] Go (8444):   PID=${go_pid}, RSS=${go_rss_init}MB"
    log_info "  [常驻] Rust (8445): PID=${rust_pid}, RSS=${rust_rss_init}MB"
    log_info "  [常驻] C (8081):    PID=${c_pid}, RSS=${c_rss_init}MB"
    log_info "  [常驻] Python(8082):PID=${py_pid}, RSS=${py_rss_init}MB"
    log_info "  [常驻] Node(8083):  PID=${node_pid}, RSS=${node_rss_init}MB"

    capture_cli "pre_bpf_state.txt" bpf-state || true
    capture_cli "pre_ss.txt" ss || true
    capture_cli "pre_conn_stats.txt" conn-stats || true
    capture_cli "pre_ring_depth.txt" ring-depth || true
    local baseline_live=NA
    if capture_cli pre_conn_stats.json --json conn-stats; then
        baseline_live=$(python3 "${ROOT_DIR}/scripts/soak/soak_48h_check.py" live "${cycle_dir}/pre_conn_stats.json") || cycle_fail "invalid pre-cycle connection telemetry"
    fi
    if [[ "$baseline_live" != NA ]]; then
        if [[ -f "${OUTPUT_DIR}/live.baseline" ]]; then
            local initial_live
            initial_live=$(cat "${OUTPUT_DIR}/live.baseline")
            [[ "$baseline_live" == "$initial_live" ]] || cycle_fail "pre-cycle live connection baseline changed: $initial_live -> $baseline_live"
        else
            printf '%s\n' "$baseline_live" > "${OUTPUT_DIR}/live.baseline"
        fi
    fi
    if (( cycle_failed != 0 )); then
        printf "TEST_GATE_RESULT=FAIL process_exit_code=1\n" > "${cycle_dir}/gate_result.txt"
        return 1
    fi

    # --- Stage 2: zlwebserver 常驻 4 协议极限压测 (zlbench 双机分布式) ---
    log_info "[Stage 2/6] zlwebserver 常驻协议栈 4 协议压测 (zlbench 双机分布式)..."

    # 1. HTTP/1.1 Plaintext (8080)
    log_info "  -> [zlwebserver] HTTP/1.1 Plaintext (8080)..."
    run_distributed_bench "bench_h1_plain" h1 100 1 "http://${SUT_IP}:8080/"
    read -r h1_qps h1_p50 h1_p99 h1_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${h1_qps}, P50=${h1_p50}ms, P99=${h1_p99}ms, Errors=${h1_err}"

    # 2. HTTP/1.1 + TLS 1.3 (8443)
    log_info "  -> [zlwebserver] HTTP/1.1 + TLS 1.3 (8443)..."
    run_distributed_bench "bench_h1_tls" h1 100 1 "https://${SUT_IP}:8443/"
    read -r h1tls_qps h1tls_p50 h1tls_p99 h1tls_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${h1tls_qps}, P50=${h1tls_p50}ms, P99=${h1tls_p99}ms, Errors=${h1tls_err}"

    # 3. HTTP/2 + TLS 1.3 (8443, 10 streams)
    log_info "  -> [zlwebserver] HTTP/2 + TLS 1.3 (8443, 10 streams)..."
    run_distributed_bench "bench_h2_tls" h2 100 10 "https://${SUT_IP}:8443/"
    read -r h2_qps h2_p50 h2_p99 h2_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${h2_qps}, P50=${h2_p50}ms, P99=${h2_p99}ms, Errors=${h2_err}"

    # 4. HTTP/3 + TLS 1.3 (9443, QUIC / UDP)
    log_info "  -> [zlwebserver] HTTP/3 + TLS 1.3 (Port 9443, QUIC)..."
    run_distributed_bench "bench_h3_tls" h3 50 4 "https://${SUT_IP}:9443/"
    read -r h3_qps h3_p50 h3_p99 h3_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${h3_qps}, P50=${h3_p50}ms, P99=${h3_p99}ms, Errors=${h3_err}"

    # --- Stage 3: 常驻多语言生态全协议压测 (全服务始终在线，双机分布式) ---
    log_info "[Stage 3/6] 常驻多语言生态服务全协议压测 (HTTP/1.1, HTTP/2 + TLS, HTTP/3)..."

    # 3.1 Go HTTPS 服务 (Port 8444)
    log_info "  -> [Go] HTTP/1.1 + TLS 1.3 (Port 8444)..."
    run_distributed_bench "bench_go_h1" h1 100 1 "https://${SUT_IP}:8444/"
    read -r go_h1_qps go_h1_p50 go_h1_p99 go_h1_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${go_h1_qps}, P99=${go_h1_p99}ms, Errors=${go_h1_err}"

    log_info "  -> [Go] HTTP/2 + TLS 1.3 (Port 8444, 10 streams)..."
    run_distributed_bench "bench_go_h2" h2 100 10 "https://${SUT_IP}:8444/"
    read -r go_h2_qps go_h2_p50 go_h2_p99 go_h2_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${go_h2_qps}, P99=${go_h2_p99}ms, Errors=${go_h2_err}"

    log_info "  -> [Go] HTTP/3 + TLS 1.3 (Port 9444, quic-go over UDP)..."
    run_distributed_bench "bench_go_h3" h3 50 4 "https://${SUT_IP}:9444/"
    read -r go_h3_qps go_h3_p50 go_h3_p99 go_h3_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${go_h3_qps}, P99=${go_h3_p99}ms, Errors=${go_h3_err}"

    # 3.2 Rust Tokio HTTPS 服务 (Port 8445) & Quinn HTTP/3 (Port 9445)
    log_info "  -> [Rust] HTTP/1.1 + TLS 1.3 (Port 8445)..."
    run_distributed_bench "bench_rust_h1" h1 100 1 "https://${SUT_IP}:8445/"
    read -r rust_h1_qps rust_h1_p50 rust_h1_p99 rust_h1_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${rust_h1_qps}, P99=${rust_h1_p99}ms, Errors=${rust_h1_err}"

    log_info "  -> [Rust] HTTP/2 + TLS 1.3 (Port 8445, 5 streams)..."
    run_distributed_bench "bench_rust_h2" h2 100 5 "https://${SUT_IP}:8445/"
    read -r rust_h2_qps rust_h2_p50 rust_h2_p99 rust_h2_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${rust_h2_qps}, P99=${rust_h2_p99}ms, Errors=${rust_h2_err}"

    log_info "  -> [Rust] HTTP/3 + TLS 1.3 (Port 9445, quinn over UDP)..."
    run_distributed_bench "bench_rust_h3" h3 50 4 "https://${SUT_IP}:9445/"
    read -r rust_h3_qps rust_h3_p50 rust_h3_p99 rust_h3_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${rust_h3_qps}, P99=${rust_h3_p99}ms, Errors=${rust_h3_err}"

    # 3.3 C Zero-Copy Echo (8081)
    log_info "  -> [C] HTTP/1.1 零拷贝服务 (Port 8081)..."
    run_distributed_bench "bench_c_h1" h1 100 1 "http://${SUT_IP}:8081/"
    read -r c_qps c_p50 c_p99 c_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${c_qps}, P99=${c_p99}ms, Errors=${c_err}"

    # 3.4 Python Zero-Copy (8082)
    log_info "  -> [Python] HTTP/1.1 零拷贝服务 (Port 8082)..."
    run_distributed_bench "bench_py_h1" h1 50 1 "http://${SUT_IP}:8082/"
    read -r py_qps py_p50 py_p99 py_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${py_qps}, P99=${py_p99}ms, Errors=${py_err}"

    # 3.5 Node.js Zero-Copy (8083)
    log_info "  -> [Node.js] HTTP/1.1 零拷贝服务 (Port 8083)..."
    run_distributed_bench "bench_node_h1" h1 50 1 "http://${SUT_IP}:8083/"
    read -r node_qps node_p50 node_p99 node_err <<< "$BENCH_METRICS"
    log_info "     Result: QPS=${node_qps}, P99=${node_p99}ms, Errors=${node_err}"

    # --- Stage 4: 混沌容灾与冲突检测 (Chaos & Conflict Check) ---
    log_chaos "[Stage 4/6] 注入混沌测试：端口冲突检测与临时应用 kill -9 级联清收..."

    # 4.1 端口冲突混沌测试：尝试绑定已被常驻占用的 8080
    log_chaos "  -> [Chaos 1/2] 故意制造端口冲突 (尝试抢占常驻 8080 端口)..."
    local conflict_log="${cycle_dir}/chaos_conflict_8080.log"
    local conflict_rc=0
    PORT=8080 timeout --kill-after=2 3 "${SDK_DIR}/bindings/c/examples/echo_server" > "${conflict_log}" 2>&1 || conflict_rc=$?

    # ADDR_IN_USE=-10 is the public zlstack-abi error contract; generic init failures are not proof.
    if (( conflict_rc > 0 && conflict_rc < 124 )) && grep -Ei "address.?in.?use|address already in use|EADDRINUSE|port.*busy|ZLCORE listen(OnAllShards)?: bind_port(_all)? resp\.status=-10([^0-9]|$)" "${conflict_log}" >/dev/null 2>&1; then
        log_chaos "     [✓ PASS] 端口冲突被 zlstackd 安全拦截并给出明确拒绝提示，未挂死底层！"
    else
        cycle_fail "port conflict rejection not proven: ${conflict_log}"
    fi

    # 验证常驻 zlwebserver 依然安然无恙正常服务
    local probe_status
    probe_status=$(timeout --kill-after=2 10 ssh "${SSH_OPTS[@]}" "root@${LOADGEN_IP}" "curl -s -m 3 -o /dev/null -w '%{http_code}' --connect-timeout 2 http://${SUT_IP}:8080/ || echo FAIL")
    if [[ "$probe_status" == "200" ]]; then
        log_chaos "     [✓ PASS] 冲突抢占后，常驻 zlwebserver 依然稳健提供服务 (HTTP 200)"
    else
        cycle_fail "post-conflict HTTP probe failed: ${probe_status}"
    fi

    # 4.2 临时应用 kill -9 强杀自愈测试
    log_chaos "  -> [Chaos 2/2] 突发强杀自愈测试 (kill -9 强杀临时应用)..."
    PORT=8099 "${SDK_DIR}/bindings/c/examples/echo_server" >/dev/null 2>&1 &
    local chaos_temp_pid=$!
    sleep 1
    kill -0 "$chaos_temp_pid" 2>/dev/null || cycle_fail "temporary app exited before chaos injection"
    kill -9 "$chaos_temp_pid" 2>/dev/null || cycle_fail "chaos kill failed"
    wait "$chaos_temp_pid" 2>/dev/null || true
    sleep 2 # 等待底层 CascadeReaper 级联清收

    # --- Stage 5: 后置收敛与内存/连接泄漏审计 (zlstack-cli) ---
    log_info "[Stage 5/6] 状态收敛与泄漏审计 (zlstack-cli)..."
    read -r daemon_pid daemon_rss_post daemon_fd_post < <(get_proc_stat "zlstackd")
    local rss_delta=$((daemon_rss_post - daemon_rss_init))
    local fd_delta=$((daemon_fd_post - daemon_fd_init))

    capture_cli "post_all.txt" all || true
    capture_cli "post_conn_stats.txt" conn-stats || true
    capture_cli "post_ring_depth.txt" ring-depth || true
    capture_cli "post_drop.txt" drop || true
    capture_cli "metrics.prom" metrics || true

    local live_conns=NA deadline=$((SECONDS + 30))
    while :; do
        if capture_cli post_conn_stats.json --json conn-stats; then
            live_conns=$(python3 "${ROOT_DIR}/scripts/soak/soak_48h_check.py" live "${cycle_dir}/post_conn_stats.json") || { cycle_fail "invalid connection telemetry"; break; }
        else
            break
        fi
        [[ "$live_conns" == "$baseline_live" ]] && break
        (( SECONDS >= deadline )) && break
        sleep 2
    done
    [[ "$live_conns" == "$baseline_live" ]] || cycle_fail "connections did not return to baseline within 30s: $live_conns (baseline $baseline_live)"
    check_residents
    local verdict=PASS
    (( cycle_failed == 0 )) || verdict=FAIL

    log_info "  Cycle ${cycle_num} 审计结论: RSS=${daemon_rss_post}MB (delta=${rss_delta}MB), FD=${daemon_fd_post} (delta=${fd_delta}), LiveConns=${live_conns}, 裁决=${verdict}"

    # 记录到 history.tsv
    printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
        "$cycle_num" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" \
        "$h1_qps" "$h1tls_qps" "$h2_qps" "$h3_qps" \
        "$go_h1_qps" "$go_h2_qps" "$go_h3_qps" \
        "$rust_h1_qps" "$rust_h2_qps" "$rust_h3_qps" \
        "$c_qps" "$py_qps" "$node_qps" \
        "$daemon_rss_post" "RUNNING" \
        >> "${HISTORY_TSV}"

    generate_summary_markdown

    # 自动导出当前轮次的独立交互式 HTML 图表
    for jf in "${cycle_dir}"/bench_*.json; do
        if [[ -f "$jf" ]]; then
            local hf="${jf%.json}.html"
            timeout --kill-after=2 15 /usr/local/bin/zlbench report --html "$hf" "$jf" >/dev/null 2>&1 || true
        fi
    done

    # --- Stage 6: 空闲维持与低频心跳 (Quiescence & Idle Heartbeat) ---
    local idle_wait=$((cycle_deadline - SECONDS))
    if (( CYCLE_INTERVAL > 0 && idle_wait < 0 )); then
        cycle_fail "cycle exceeded interval by $((-idle_wait)) seconds"
    fi
    # A failed cycle must stop immediately rather than sleeping until the next hour.
    if (( cycle_failed == 0 && idle_wait > 0 )); then
        log_info "[Stage 6/6] idle for ${idle_wait}s (5-minute heartbeat; not a 50-minute silent test)"
        local remaining
        while (( SECONDS < cycle_deadline )); do
            remaining=$((cycle_deadline - SECONDS))
            (( remaining > 300 )) && remaining=300
            sleep "$remaining"
            if ! timeout --kill-after=2 10 ssh "${SSH_OPTS[@]}" "root@${LOADGEN_IP}" \
                "curl --fail -s -m 3 -o /dev/null http://${SUT_IP}:8080/"; then
                cycle_fail "idle heartbeat failed"
                break
            fi
            check_residents
            (( cycle_failed == 0 )) || break
        done
    fi
    (( cycle_failed == 0 )) || verdict=FAIL
    # Update the row after idle checks, so heartbeat failure cannot leave a PASS row.
    local history_verdict="$verdict"
    if [[ "${WARMUP_CYCLE:-0}" == 1 && "$verdict" == PASS ]]; then history_verdict=WARMUP; fi
    sed -i "\$s/[^\t]*\$/${history_verdict}/" "$HISTORY_TSV"
    generate_summary_markdown
    printf 'TEST_GATE_RESULT=%s process_exit_code=%s\n' "$verdict" "$cycle_failed" | tee "${cycle_dir}/gate_result.txt"
    return "$cycle_failed"

}

# -----------------------------------------------------------------------------
# 生成 Markdown 实时汇总报告
# -----------------------------------------------------------------------------
generate_summary_markdown() {
    cat << 'EOF' > "${SUMMARY_MD}"
# 48 小时全协议栈与多语言长稳自动化压测实时看板

> **状态：CURRENT**。仅报告本次执行的检查，不代表完整稳定性目标均已验证。

> **测试模式**：周期负载 + 每5分钟心跳（默认48小时；实际参数见 state.env）
> **常驻基石服务**：`zlstackd` (PID 常驻) & `zlwebserver` (8080/8443/9443 常驻)
> **多语言常驻生态**：Go (8444)、Rust (8445)、C (8081)、Python (8082)、Node.js (8083)
> **协议矩阵覆盖**：HTTP/1.1 明文、HTTP/1.1+TLS、HTTP/2+TLS (多流复用)、HTTP/3+TLS (QUIC)
> **混沌测试工程**：每轮包含端口抢占冲突校验与临时应用 `kill -9` 进程退出与连接清收检查（不证明 SHM/TX 全量守恒）
> **数据采集工具**：`zlbench` (100G 直连压测) + `zlstack-cli` (全维度对账)

---

### 实时时序监控表 (全服务 × 全协议矩阵)

| 轮次 | 时间戳 | SVR H1 | SVR H1-TLS | SVR H2-TLS | SVR H3 | Go H1-TLS | Go H2-TLS | Go H3 | Rust H1-TLS | Rust H2-TLS | Rust H3 | C H1 | Py H1 | Node H1 | RSS(MB) | 裁决 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
EOF

    if [[ -f "${HISTORY_TSV}" ]]; then
        while IFS=$'\t' read -r c t h1 h1t h2 h3 gh1 gh2 gh3 rh1 rh2 rh3 c_q py nd rss vd; do
            printf "| C%02d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | **%s** |\n" \
                "$c" "$t" "$h1" "$h1t" "$h2" "$h3" "$gh1" "$gh2" "$gh3" "$rh1" "$rh2" "$rh3" "$c_q" "$py" "$nd" "$rss" "$vd" \
                >> "${SUMMARY_MD}"
        done < "${HISTORY_TSV}"
    fi

    cat << 'EOF' >> "${SUMMARY_MD}"


---

### 在线可视化与控制台
- **zlbench 交互式 Web 控制台**：`http://192.168.2.31:8091`（发压机）或 `http://192.168.2.149:8091`（SUT 管理网卡） <!-- net-lint: allow -->
- **实时 TUI 综合看板**：在 SUT 终端直接运行 `zlstack-cli top`
- **Prometheus OpenMetrics 时序**：各轮指标存放在 `/tmp/zlstack-soak-48h/cycle_XX/metrics.prom`
- **独立交互式 HTML 报表**：各轮报表保存在 `/tmp/zlstack-soak-48h/cycle_XX/*.html`

---

### 指标正常判定标准 (Fail-Closed SLA)
1. **常驻基础设施零重启**：`zlstackd`、`zlwebserver` 与 5 大语言常驻进程在 48 小时内 PID 严格保持不变。
2. **连接数回归基线**：每轮压测与混沌测试静默后 `live` 必须回到预负载值；常驻 UDP 端点可使此值非零。
3. **遥测可用性**：CLI 采集必须成功；drop/ring 是诊断快照，尚不裁决硬件丢包和 TX 守恒。
4. **内存稳定**：`zlstackd` 进程 48 小时内 RSS 内存累积增长不超过 10%。
5. **全协议覆盖**：HTTP/1.1、HTTP/2、HTTP/3 (QUIC) 与 5 大语言各轮请求失败率低于 0.05%。
EOF
}

# -----------------------------------------------------------------------------
# 子命令分发
# -----------------------------------------------------------------------------
# Sourcing is supported by offline fault-injection tests; it never dispatches work.
[[ "${BASH_SOURCE[0]}" == "$0" ]] || return 0

acquire_lock() {
    exec 8>"${GLOBAL_LOCK_FILE}"
    flock -n 8 || { log_error "another soak run owns the global lock"; return 1; }
    exec 9>"${OUTPUT_DIR}/runner.lock"
    flock -n 9 || { log_error "another soak run owns this output directory"; return 1; }
}

validate_schedule() {
    [[ "$TOTAL_HOURS" =~ ^[1-9][0-9]{0,3}$ && "$CYCLE_INTERVAL" =~ ^[1-9][0-9]{0,7}$ ]] || return 1
    (( CYCLE_INTERVAL <= TOTAL_HOURS * 3600 && (TOTAL_HOURS * 3600) % CYCLE_INTERVAL == 0 ))
}

prepare_run() {
    # Do not mix runs or overwrite evidence. Use SOAK_OUTPUT_DIR for a new run.
    [[ ! -e "$HISTORY_TSV" && ! -e "$OUTPUT_DIR/resident_1.baseline" && ! -e "$OUTPUT_DIR/live.baseline" ]] || {
        log_error "output directory contains a previous run; choose a new SOAK_OUTPUT_DIR"; return 1;
    }
    printf 'TOTAL_HOURS=%s\nCYCLE_INTERVAL=%s\n' "$TOTAL_HOURS" "$CYCLE_INTERVAL" > "$STATE_FILE"
    [[ "$LOADGEN_IP" != "$LOADGEN2_IP" ]] || { log_error "two distinct H3 generators are required"; return 1; }
    cat > "${OUTPUT_DIR}/cluster_two_host.toml" <<EOF
[target]
url = "https://${SUT_IP}:9445/"
ip = "${SUT_IP}"
port = 9445
protocol = "h3"

[cluster]
bind_ip = "${MGMT_IP}"
hosts = ["${LOADGEN_IP}", "${LOADGEN2_IP}"]
sha_check = true
EOF
    local tool pid rss fd
    for tool in python3 timeout ssh flock setsid zlstack-cli; do
        command -v "$tool" >/dev/null || { log_error "missing prerequisite: $tool"; return 1; }
    done
    for tool in zlstackd zlwebserver; do
        read -r pid rss fd < <(get_proc_stat "$tool")
        [[ "$pid" != 0 ]] || { log_error "required resident missing or ambiguous: $tool"; return 1; }
    done
    {
        printf 'started_at_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf 'commit=%s\n' "$(git -C "$ROOT_DIR" rev-parse HEAD)"
        printf 'sut=%s\nloadgen=%s\nloadgen2=%s\nbench_duration=%s\n' "$SUT_IP" "$LOADGEN_IP" "$LOADGEN2_IP" "$BENCH_DURATION"
        git -C "$ROOT_DIR" status --short
    } > "$OUTPUT_DIR/run_metadata.txt"
    start_permanent_apps
}

run_warmup() {
    # The same matrix preallocates connection/SHM resources before the 48h
    # measured window. Every functional check still fails closed.
    local WARMUP_CYCLE=1 CYCLE_INTERVAL=0
    execute_cycle 0
}

cmd="${1:-status}"
case "$cmd" in
    start)
        shift
        while (( $# )); do
            case "$1" in
                --hours|--interval)
                    (( $# >= 2 )) || exit 2
                    if [[ "$1" == --hours ]]; then TOTAL_HOURS="$2"; else CYCLE_INTERVAL="$2"; fi
                    shift 2 ;;
                --short)
                    BENCH_DURATION=10; SOAK_SHORT_PROFILE=1; shift ;;
                --short-full)
                    BENCH_DURATION=10; shift ;;
                *) log_error "unknown option: $1"; exit 2 ;;
            esac
        done
        validate_schedule || { log_error "hours/interval must be positive integers and divide the requested duration"; exit 2; }
        acquire_lock || exit 1
        [[ ! -e "$HISTORY_TSV" && ! -e "$OUTPUT_DIR/resident_1.baseline" && ! -e "$OUTPUT_DIR/live.baseline" ]] || { log_error "choose a fresh SOAK_OUTPUT_DIR"; exit 1; }
        # The lock is inherited by the worker; args are passed without eval/bashed strings.
        setsid nohup env BENCH_DURATION="$BENCH_DURATION" SOAK_SHORT_PROFILE="${SOAK_SHORT_PROFILE:-0}" \
            bash "${ROOT_DIR}/scripts/soak/soak_48h_runner.sh" worker "$TOTAL_HOURS" "$CYCLE_INTERVAL" 8>&8 9>&9 \
            >> "${OUTPUT_DIR}/runner.log" 2>&1 &
        log_info "runner launched; check ${OUTPUT_DIR}/runner.log and gate_result.txt"
        ;;
    worker)
        SOAK_FORMAL_GATE=1
        export SOAK_FORMAL_GATE
        TOTAL_HOURS="${2:-}"; CYCLE_INTERVAL="${3:-}"
        validate_schedule || exit 2
        # The start command passes both locks; direct invocation acquires both.
        if [[ -e /proc/$$/fd/8 && -e /proc/$$/fd/9 ]]; then
            [[ "$(readlink -f /proc/$$/fd/8)" == "$(readlink -f "$GLOBAL_LOCK_FILE")" &&
               "$(readlink -f /proc/$$/fd/9)" == "$(readlink -f "$OUTPUT_DIR/runner.lock")" ]] || exit 1
            flock -n 8 && flock -n 9 || exit 1
        elif [[ -e /proc/$$/fd/8 || -e /proc/$$/fd/9 ]]; then
            log_error "incomplete inherited soak locks"; exit 1
        else
            acquire_lock || exit 1
        fi
        printf '%s %s\n' "$$" "$(proc_identity "$$")" > "$PID_FILE"
        finish_worker() {
            local rc=$? result=FAIL
            trap - EXIT
            (( rc == 0 )) && result=PASS
            printf 'TEST_GATE_RESULT=%s process_exit_code=%s\n' "$result" "$rc" > "$OUTPUT_DIR/gate_result.txt"
            rm -f "$PID_FILE"
            exit "$rc"
        }
        trap finish_worker EXIT
        trap 'exit 143' TERM
        trap 'exit 130' INT
        if [[ "${SOAK_TEST_WORKER_STUB:-0}" == 1 ]]; then
            touch "${OUTPUT_DIR}/worker.ready"
            while true; do sleep 1; done
        fi
        prepare_run || exit 1
        run_warmup || exit 1
        total_cycles=$((TOTAL_HOURS * 3600 / CYCLE_INTERVAL))
        run_started=$SECONDS
        for ((cycle=1; cycle<=total_cycles; cycle++)); do
            CYCLE_DEADLINE=$((run_started + cycle * CYCLE_INTERVAL))
            execute_cycle "$cycle" || exit 1
        done
        ;;
    run-single-cycle)
        [[ $# == 1 || ( $# == 2 && ( "$2" == --short || "$2" == --short-full ) ) ]] || exit 2
        if [[ "${2:-}" == --short ]]; then BENCH_DURATION=10; SOAK_SHORT_PROFILE=1; fi
        if [[ "${2:-}" == --short-full ]]; then BENCH_DURATION=10; fi
        CYCLE_INTERVAL=0
        acquire_lock || exit 1
        prepare_run || exit 1
        run_warmup || exit 1
        execute_cycle 1
        exit $?
        ;;
    status)
        if [[ -f "$PID_FILE" ]] && read -r pid born < "$PID_FILE" && [[ "$(proc_identity "$pid")" == "$born" ]]; then
            log_info "主控状态: [RUNNING] 48h Soak Runner 正在运行 (PID: $(cat "$PID_FILE"))"
        else
            log_info "主控状态: [STOPPED] 当前未在后台运行"
        fi

        log_info "全常驻服务当前存活状态 (9 大基石与生态服务):"
        declare -A proc_patterns=(
            ["zlstackd"]="zlstackd"
            ["zlwebserver"]="zlwebserver"
            ["Go(8444)"]="go_https_server"
            ["Go-H3(9444)"]="go_quic_server"
            ["Rust(8445)"]="rust_https_server"
            ["Rust-H3(9445)"]="rust_quic_server"
            ["C(8081)"]="bindings/c/examples/echo_server"
            ["Python(8082)"]="bindings/python/examples/echo_server.py"
            ["Node(8083)"]="bindings/nodejs/examples/echo_server.js"
        )
        for s in "zlstackd" "zlwebserver" "Go(8444)" "Go-H3(9444)" "Rust(8445)" "Rust-H3(9445)" "C(8081)" "Python(8082)" "Node(8083)"; do
            read -r p r f < <(get_proc_stat "${proc_patterns[$s]}")
            printf "  %-16s %-8s %-10s %-8s\n" "$s" "$p" "$r" "$f"
        done

        if [[ -f "${HISTORY_TSV}" ]]; then
            count=$(wc -l < "${HISTORY_TSV}")
            log_info "已完成测试轮次: ${count} 轮"
            log_info "最新 5 轮记录:"
            tail -n 5 "${HISTORY_TSV}"
        fi
        ;;

    report)
        if [[ -f "${SUMMARY_MD}" ]]; then
            cat "${SUMMARY_MD}"
        else
            log_warn "暂无测试报告，请先启动或执行 run-single-cycle。"
        fi
        ;;

    stop)
        if [[ -f "$PID_FILE" ]]; then
            read -r pid born < "$PID_FILE"
            if [[ "$(proc_identity "$pid")" == "$born" ]] && [[ "$(ps -o pgid= -p "$pid" | tr -d ' ')" == "$pid" ]]; then
                kill -- "-$pid" 2>/dev/null || true
                for ((i=0; i<10; i++)); do
                    [[ "$(proc_identity "$pid")" == "$born" ]] || break
                    sleep 1
                done
                if [[ "$(proc_identity "$pid")" == "$born" ]]; then
                    log_error "runner still stopping; refusing to stop applications underneath it"
                    exit 1
                fi
            else
                log_error "stale or unverifiable runner identity; refusing to signal it"
                exit 1
            fi
        fi
        acquire_lock || exit 1
        stop_permanent_apps
        log_info "stopped owned applications; existing external services preserved"
        ;;
    *)
        echo "Usage: $0 {start [--hours 48] [--interval 3600] [--short|--short-full]|run-single-cycle [--short|--short-full]|status|report|stop}"
        exit 2 ;;
esac
