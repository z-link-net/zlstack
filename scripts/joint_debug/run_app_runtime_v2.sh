#!/usr/bin/env bash
# Run the AppRuntime V2 fresh-process gate with exactly two processes:
# zlstackd and zlwebserver (which contains zlstack, zlink, zlcore, and the App).
set -Eeuo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd -- "$SCRIPT_DIR/../.." && pwd)
WEBSERVER_ROOT=${ZLWEBSERVER_ROOT:-"$REPO_ROOT/../zlwebserver"}
# Reuse the same fail-closed AF_XDP parser as benchmark gates.  This runner
# remains a smoke/integration runner, but it must never label a probe-only or
# partially bound data plane as real AF_XDP acceptance.
# shellcheck source=../benchmark_gate_lib.sh
source "$REPO_ROOT/scripts/lib/benchmark_gate_lib.sh"

backend=af_xdp
scenario=af-xdp-copy
log_dir="$REPO_ROOT/artifacts/app-runtime-v2/$scenario"
zlstackd_bin="$REPO_ROOT/zig-out/bin/zlstackd"
webserver_bin="$WEBSERVER_ROOT/zig-out/bin/zlwebserver"
http_probe=
run_timeout=30
queue_count=${ZLSTACK_AF_XDP_QUEUE_COUNT:-4}
skip_build=false
dry_run=false
failed=0
run_started_at=0
daemon_pid=
web_pid=
config_path=
mgmt_socket=
proc_path=
xdp_mounted=false

usage() {
    cat <<'EOF'
Usage: run_app_runtime_v2.sh [options]

Two-process AppRuntime V2 joint gate. zlstackd is the daemon; zlwebserver
contains zlstack, zlink, zlstack-sdk, zlcore, and the registered App.

Options:
  --backend af_xdp
  --scenario af-xdp-copy|af-xdp-stale-handle|af-xdp-backpressure|af-xdp-long-lived
  --log-dir PATH
  --zlstackd PATH
  --zlwebserver PATH
  --http-probe PATH
  --timeout SECONDS
  --skip-build
  --dry-run
  --help

The HTTP probe is an executable accepting:
  HTTP_PROBE <target-ip> <port> <path> <result-file>

Set APP_RUNTIME_V2_TARGET_IP, APP_RUNTIME_V2_TARGET_PORT, and
APP_RUNTIME_V2_HTTP_PATH to override the probe target (defaults: ${SUT_IP:-192.168.2.148},
8080, /).
EOF
}

fail() {
    local reason=$1
    failed=1
    printf '%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$reason" >> "$log_dir/failure_reasons.tsv"
    printf 'FAIL: %s\n' "$reason" >&2
}

parse_args() {
    while (($#)); do
        case $1 in
            --backend) backend=${2:?missing value for --backend}; shift 2 ;;
            --scenario) scenario=${2:?missing value for --scenario}; shift 2 ;;
            --log-dir) log_dir=${2:?missing value for --log-dir}; shift 2 ;;
            --zlstackd) zlstackd_bin=${2:?missing value for --zlstackd}; shift 2 ;;
            --zlwebserver) webserver_bin=${2:?missing value for --zlwebserver}; shift 2 ;;
            --http-probe) http_probe=${2:?missing value for --http-probe}; shift 2 ;;
            --timeout) run_timeout=${2:?missing value for --timeout}; shift 2 ;;
            --skip-build) skip_build=true; shift ;;
            --dry-run) dry_run=true; shift ;;
            --help|-h) usage; exit 0 ;;
            *) printf 'unknown option: %s\n' "$1" >&2; usage >&2; exit 2 ;;
        esac
    done
}

validate_args() {
    [[ $backend == af_xdp ]] || { fail "af_xdp_only:$backend"; return 1; }
    case $scenario in
        af-xdp-copy|af-xdp-stale-handle|af-xdp-backpressure|af-xdp-long-lived) ;;
        *) fail "invalid_scenario:$scenario"; return 1 ;;
    esac
    [[ $run_timeout =~ ^[0-9]+$ ]] && ((run_timeout > 0)) || { fail "invalid_timeout:$run_timeout"; return 1; }
}

print_plan() {
    cat <<EOF
backend=$backend
scenario=$scenario
log_dir=$log_dir
zlstackd=$zlstackd_bin
zlwebserver=$webserver_bin
http_probe=${http_probe:-<missing>}
timeout=$run_timeout
build: (cd $REPO_ROOT && zig build -Dbackend=$backend -Doptimize=Debug)
build: (cd $WEBSERVER_ROOT && zig build -Denable-zlstack=true -Doptimize=Debug)
start: $zlstackd_bin >$log_dir/zlstackd.log 2>&1
start: $webserver_bin >$log_dir/zlwebserver.log 2>&1
probe: ${http_probe:-<missing>} <target-ip> <port> <path> $log_dir/http.result
EOF
}

wait_for_path() {
    local path=$1 deadline=$((SECONDS + run_timeout))
    while ((SECONDS < deadline)); do
        [[ -S $path ]] && return 0
        sleep 0.1
    done
    return 1
}

wait_for_log() {
    local file=$1 pattern=$2 deadline=$((SECONDS + run_timeout))
    while ((SECONDS < deadline)); do
        [[ -f $file ]] && grep -Eq "$pattern" "$file" && return 0
        sleep 0.1
    done
    return 1
}

wait_for_app_runtime() {
    local deadline=$((SECONDS + run_timeout))
    while ((SECONDS < deadline)); do
        child_running "$web_pid" || return 1
        [[ -S $mgmt_socket ]] && return 0
        sleep 0.1
    done
    return 1
}

wait_for_bind_state() {
    local snapshot="$log_dir/io-plane.wait.json"
    local deadline=$((SECONDS + run_timeout))
    while ((SECONDS < deadline)); do
        if child_running "$web_pid" && query_mgmt 'show io-plane-json' "$snapshot"; then
            if python3 - "$snapshot" <<'PY'
import json, sys
try:
    data = json.load(open(sys.argv[1]))
except Exception:
    raise SystemExit(1)
raise SystemExit(0 if data.get("running") and data.get("listener_route_count", 0) > 0 else 1)
PY
            then
                return 0
            fi
        else
            return 1
        fi
        sleep 0.2
    done
    return 1
}

child_running() {
    local pid=$1 state
    kill -0 "$pid" 2>/dev/null || return 1
    # kill -0 also succeeds for a zombie child. Treat a zombie as exited so
    # wait below can preserve the real exit status instead of timing out.
    state=$(ps -o stat= -p "$pid" 2>/dev/null) || return 1
    [[ $state != Z* ]]
}

wait_for_exit() {
    local pid=$1 deadline=$((SECONDS + 5))
    while child_running "$pid" && ((SECONDS < deadline)); do sleep 0.1; done
    if child_running "$pid"; then return 124; fi
    return 0
}

record_exit() {
    local name=$1 status=$2
    printf '%s=%s\n' "$name" "$status" >> "$log_dir/control.trace"
    if ((status != 0)); then
        if ((status > 128)); then fail "$name:signal:$((status - 128))"; else fail "$name:exit:$status"; fi
    fi
}

finish_child() {
    local name=$1 pid=$2 status poll_status term_sent=false
    if child_running "$pid"; then
        kill -TERM "$pid" 2>/dev/null || true
        term_sent=true
        if wait_for_exit "$pid"; then
            :
        else
            poll_status=$?
            if ((poll_status == 124)); then
                fail "$name:timeout"
                kill -KILL "$pid" 2>/dev/null || true
            fi
        fi
    fi
    if wait "$pid" 2>/dev/null; then status=0; else status=$?; fi
    if $term_sent && ((status == 143)); then
        status=0
    fi
    record_exit "$name" "$status"
}

query_mgmt() {
    local command=$1 output=$2
    printf '>>> %s\n' "$command" >> "$log_dir/control.trace"
    if command -v socat >/dev/null 2>&1; then
        printf '%s\n' "$command" | socat -T 3 - "UNIX-CONNECT:$mgmt_socket" >"$output" 2>>"$log_dir/control.trace" || return 1
    elif command -v nc >/dev/null 2>&1; then
        printf '%s\n' "$command" | nc -U -w 3 "$mgmt_socket" >"$output" 2>>"$log_dir/control.trace" || return 1
    else
        return 127
    fi
    [[ -s $output ]]
}

make_config() {
    config_path="$log_dir/zlstack.toml"
    proc_path="$log_dir/proc"
    mgmt_socket="$log_dir/zlstack-mgmt.sock"
    mkdir -p "$proc_path"
    cp "$REPO_ROOT/zlstack.toml" "$config_path"
    python3 - "$config_path" "$proc_path" "$log_dir/diag" "$mgmt_socket" <<'PY'
from pathlib import Path
import sys
path, proc, diag, mgmt = map(Path, sys.argv[1:])
text = path.read_text()
text = text.replace('mgmt_path = "/var/run/zlstack-mgmt.sock"', f'mgmt_path = "{mgmt}"')
text = text.replace('[global]\n', f'[global]\nproc_path = "{proc}"\ndiag_path = "{diag}"\n', 1)
path.write_text(text)
PY
}

check_environment() {
    if [[ -z $http_probe ]]; then fail missing_http_probe; return 1; fi
    if [[ ! -x $http_probe ]]; then fail "http_probe_not_executable:$http_probe"; return 1; fi
    if ! command -v python3 >/dev/null 2>&1; then fail missing_python3; return 1; fi
    if ! command -v socat >/dev/null 2>&1 && ! command -v nc >/dev/null 2>&1; then fail missing_unix_socket_client; return 1; fi
    if [[ $backend == af_xdp ]]; then
        local iface=${ZLSTACK_INTERFACE:-${SUT_IFACE:-ens16f1}}
        if [[ ! -e /sys/class/net/$iface ]]; then fail "environment_unavailable:interface:$iface"; return 1; fi
        if [[ ! -d /sys/fs/bpf ]]; then fail environment_unavailable:bpf_fs; return 1; fi
        if [[ $(id -u) -ne 0 ]]; then fail environment_unavailable:root_required_for_af_xdp; return 1; fi
        if [[ ! -r /sys/class/net/$iface/ifindex ]]; then fail "environment_unavailable:ifindex:$iface"; return 1; fi
    fi
    return 0
}

prepare_af_xdp() {
    if [[ $backend != af_xdp ]]; then
        return 0
    fi
    local iface=${ZLSTACK_INTERFACE:-${SUT_IFACE:-ens16f1}}
    "$REPO_ROOT/bpf/build_bpf.sh" mount "$iface" plugin >"$log_dir/bpf-mount.log" 2>&1 || {
        fail "af_xdp_bpf_mount_failed:$iface"
        return 1
    }
    xdp_mounted=true
    # The XDP attach can reset the interface route. Install data-plane routes
    # after mount, and fail explicitly if any setup step cannot be applied.
    ip link set dev "$iface" up || { fail "af_xdp_link_up_failed:$iface"; return 1; }
    ip -4 addr add ${SUT_IP:-192.168.2.148}/24 dev "$iface" 2>/dev/null || true
    for _ in 1 2 3 4 5; do
        ip -4 addr show dev "$iface" | grep -q "inet ${SUT_IP:-192.168.2.148}/" && break
        sleep 1
    done
    ip route replace ${GEN1_IP:-192.168.2.31}/32 dev "$iface" src ${SUT_IP:-192.168.2.148} || { fail af_xdp_route_31_failed; return 1; }
    ip route replace ${GEN2_IP:-192.168.2.32}/32 dev "$iface" src ${SUT_IP:-192.168.2.148} || { fail af_xdp_route_32_failed; return 1; }
    ip neigh replace ${GEN1_IP:-192.168.2.31} lladdr bc:24:11:cc:8e:a8 dev "$iface" nud permanent || { fail af_xdp_neigh_31_failed; return 1; }
    ip neigh replace ${GEN2_IP:-192.168.2.32} lladdr bc:24:11:79:53:b8 dev "$iface" nud permanent || { fail af_xdp_neigh_32_failed; return 1; }
}

build_targets() {
    if $skip_build; then return 0; fi
    (cd "$REPO_ROOT" && zig build -Dbackend="$backend" -Doptimize=Debug) >"$log_dir/build-zlstack.log" 2>&1 || { fail build_zlstack; return 1; }
    (cd "$WEBSERVER_ROOT" && zig build -Denable-zlstack=true -Doptimize=Debug) >"$log_dir/build-zlwebserver.log" 2>&1 || { fail build_zlwebserver; return 1; }
}

cleanup() {
    set +e
    if [[ -n ${web_pid:-} ]]; then
        finish_child zlwebserver_cleanup "$web_pid"
        web_pid=
    fi
    if [[ -n ${daemon_pid:-} ]]; then
        finish_child zlstackd_cleanup "$daemon_pid"
        daemon_pid=
    fi
    if $xdp_mounted; then
        "$REPO_ROOT/bpf/build_bpf.sh" unmount "${ZLSTACK_INTERFACE:-${SUT_IFACE:-ens16f1}}" >"$log_dir/bpf-unmount.log" 2>&1 || true
        xdp_mounted=false
    fi
    rm -f /var/run/zlstack.sock "$mgmt_socket"
}

validate_json() {
    local path=$1 kind=$2
    python3 - "$path" "$kind" <<'PY'
import json, sys
path, kind = sys.argv[1:]
try:
    data = json.loads(open(path).read())
except Exception as exc:
    print(f'json_error:{path}:{exc}', file=sys.stderr)
    raise SystemExit(1)
if kind == 'app':
    if data.get('truncated') is True or data.get('app_runtime_count', 0) < 1:
        raise SystemExit(1)
    apps = data.get('app_runtimes', [])
    if not apps or not any(a.get('generation', 0) > 0 and a.get('running') for a in apps):
        raise SystemExit(1)
elif kind == 'io':
    if not data.get('running') or data.get('runtime_count', 0) < 1 or data.get('listener_route_count', 0) < 1:
        raise SystemExit(1)
PY
}

validate_before_bind() {
    local app_file=$1 io_file=$2
    python3 - "$app_file" "$io_file" <<'PY'
import json, sys
app = json.loads(open(sys.argv[1]).read())
io = json.loads(open(sys.argv[2]).read())
# Registration must be visible before the first bind publishes listener/route state.
if app.get('app_runtime_count', 0) < 1: raise SystemExit(1)
if io.get('listener_route_count', 0) != 0 or io.get('runtime_count', 0) != 0: raise SystemExit(1)
apps = app.get('app_runtimes', [])
if not apps or any(a.get('port_count', 0) != 0 for a in apps): raise SystemExit(1)
PY
}

validate_accounting() {
    local snapshot=$1
    grep -Eq '^rx_packets=[0-9]+$' "$snapshot" || return 1
    grep -Eq '^tx_packets=[0-9]+$' "$snapshot" || return 1
    local rx tx errors
    rx=$(awk -F= '/^rx_packets=/{print $2; exit}' "$snapshot")
    tx=$(awk -F= '/^tx_packets=/{print $2; exit}' "$snapshot")
    errors=$(awk -F= '/^errors=/{print $2; exit}' "$snapshot")
    [[ "$rx" =~ ^[0-9]+$ && "$tx" =~ ^[0-9]+$ && "$errors" =~ ^[0-9]+$ ]] || return 1
    (( errors == 0 )) || return 1
    (( rx > 0 || tx > 0 )) || return 1
}

validate_real_af_xdp() {
    local diag_snapshot="$1" daemon_log="$2"
    ZLSTACK_AF_XDP_QUEUE_COUNT="$queue_count" \
        ZLSTACK_AF_XDP_QUEUE="${ZLSTACK_AF_XDP_QUEUE:-0}" \
        verify_real_af_xdp_files "$diag_snapshot" "$daemon_log" "$run_started_at" "$queue_count"
}

validate_process_health() {
    local bad=0 file
    for file in "$log_dir/zlstackd.log" "$log_dir/zlwebserver.log"; do
        [[ -f $file ]] || continue
        if grep -Eqi 'SIGSEGV|SIGABRT|segmentation fault|panic|failed command|BackendUnavailable|fatal error' "$file"; then
            fail "process_failure_marker:$file"
            bad=1
        fi
    done
    if [[ -n ${daemon_pid:-} ]] && ! child_running "$daemon_pid"; then
        fail zlstackd_exited_before_teardown
        bad=1
    fi
    if [[ -n ${web_pid:-} ]] && ! child_running "$web_pid"; then
        fail zlwebserver_exited_before_teardown
        bad=1
    fi
    ((bad == 0))
}

write_summary() {
    local status='FAIL'
    if (( failed == 0 )); then
        if $dry_run; then status='DRY_RUN'; else status='PASS'; fi
    fi
    python3 - "$log_dir/summary.json" "$backend" "$scenario" "$status" "$failed" "$run_started_at" <<'PY'
import json, sys
out, backend, scenario, status, failed, started = sys.argv[1:]
json.dump({'backend': backend, 'scenario': scenario, 'status': status, 'failed': failed != '0', 'run_started_at_epoch': int(started)}, open(out, 'w'), indent=2)
PY
}

main() {
    parse_args "$@"
    mkdir -p "$log_dir"
    rm -f "$log_dir"/runtime.before_bind.json "$log_dir"/io-plane.before_bind.json "$log_dir"/runtime.snapshot.json "$log_dir"/io-plane.json "$log_dir"/runtime.snapshot "$log_dir"/route.snapshot "$log_dir"/lease.snapshot "$log_dir"/diag.snapshot "$log_dir"/runtime.proc "$log_dir"/io-plane.proc "$log_dir"/http.result "$log_dir"/zlstackd.log "$log_dir"/zlwebserver.log "$log_dir"/summary.json
    run_started_at=$(date +%s)
    : > "$log_dir/failure_reasons.tsv"
    : > "$log_dir/control.trace"
    if ! validate_args; then write_summary; return 1; fi
    if $dry_run; then print_plan; write_summary; return 0; fi
    if ! check_environment; then write_summary; return 1; fi
    if ! build_targets; then write_summary; return 1; fi
    if ! prepare_af_xdp; then write_summary; return 1; fi
    [[ -x $zlstackd_bin ]] || { fail "missing_zlstackd:$zlstackd_bin"; write_summary; return 1; }
    [[ -x $webserver_bin ]] || { fail "missing_zlwebserver:$webserver_bin"; write_summary; return 1; }
    make_config

    rm -f /var/run/zlstack.sock "$mgmt_socket"
    ZLSTACK_CONFIG_FILE="$config_path" ZLSTACK_DAEMON=1 \
        ZLSTACK_BACKEND=af_xdp ZLSTACK_AF_XDP_SIM=false \
        "$zlstackd_bin" >"$log_dir/zlstackd.log" 2>&1 & daemon_pid=$!
    if ! wait_for_path /var/run/zlstack.sock; then fail daemon_not_ready; write_summary; return 1; fi

    ZLSTACK_CONFIG_FILE="$config_path" ZLSTACK_BACKEND=af_xdp ZLSTACK_AF_XDP_SIM=false \
        env -u ZLSTACK_DAEMON -u ZLSTACK_DIRECT_MODE \
        ZLWEBSERVER_CONFIG="$WEBSERVER_ROOT/zlwebserver.toml" \
        ZLWEBSERVER_DRIVER="${ZLWEBSERVER_DRIVER:-user}" ZLWEBSERVER_SCENARIO="$scenario" \
        ZLWEBSERVER_BIND_DELAY_MS=5000 \
        "$webserver_bin" >"$log_dir/zlwebserver.log" 2>&1 & web_pid=$!
    if ! wait_for_app_runtime; then fail webserver_runtime_not_ready; write_summary; return 1; fi

    query_mgmt 'show app-runtime-json' "$log_dir/runtime.before_bind.json" || fail prebind_app_runtime_probe_failed
    query_mgmt 'show io-plane-json' "$log_dir/io-plane.before_bind.json" || fail prebind_io_plane_probe_failed
    if [[ -s $log_dir/runtime.before_bind.json && -s $log_dir/io-plane.before_bind.json ]]; then
        validate_before_bind "$log_dir/runtime.before_bind.json" "$log_dir/io-plane.before_bind.json" || fail register_state_gate_failed
    fi

    if ! wait_for_bind_state; then fail bind_not_ready; write_summary; return 1; fi
    query_mgmt 'show app-runtime-json' "$log_dir/runtime.snapshot.json" || fail app_runtime_probe_failed
    query_mgmt 'show io-plane-json' "$log_dir/io-plane.json" || fail io_plane_probe_failed
    query_mgmt 'show stats' "$log_dir/runtime.snapshot" || fail stats_probe_failed
    query_mgmt 'show flow-json' "$log_dir/route.snapshot" || fail route_probe_failed
    query_mgmt 'show queue-json' "$log_dir/lease.snapshot" || fail lease_probe_failed
    cp "$proc_path/app-runtime" "$log_dir/runtime.proc" || { fail runtime_proc_snapshot_missing; return 1; }
    cp "$proc_path/io-plane" "$log_dir/io-plane.proc" || { fail io_plane_proc_snapshot_missing; return 1; }
    cp "$log_dir/diag" "$log_dir/diag.snapshot" || { fail diag_snapshot_missing; return 1; }

    validate_json "$log_dir/runtime.snapshot.json" app || fail app_runtime_state_gate_failed
    validate_json "$log_dir/io-plane.json" io || fail io_plane_state_gate_failed
    [[ -s $log_dir/route.snapshot ]] || fail route_snapshot_empty
    [[ -s $log_dir/lease.snapshot ]] || fail lease_snapshot_empty
    [[ -s $log_dir/diag.snapshot ]] || fail diag_snapshot_missing
    validate_accounting "$log_dir/runtime.snapshot" || fail accounting_evidence_missing

    local target_ip=${APP_RUNTIME_V2_TARGET_IP:-${ZLSTACK_IFACE_IP:-192.168.2.148}}
    local target_port=${APP_RUNTIME_V2_TARGET_PORT:-8080}
    local target_path=${APP_RUNTIME_V2_HTTP_PATH:-/}
    APP_RUNTIME_V2_PROBE_HOST="${APP_RUNTIME_V2_PROBE_HOST:-192.168.2.31}" \
        "$http_probe" "$target_ip" "$target_port" "$target_path" "$log_dir/http.result" || fail http_probe_failed
    [[ -s $log_dir/http.result ]] || fail missing_http_response
    grep -Eq 'status[=:][[:space:]]*2[0-9][0-9]|HTTP/[0-9.]+[[:space:]]+2[0-9][0-9]' "$log_dir/http.result" || fail http_status_not_success
    validate_real_af_xdp "$log_dir/diag.snapshot" "$log_dir/zlstackd.log" || fail strict_real_af_xdp_gate_failed
    validate_process_health || fail process_health_check_failed

    if [[ -n ${web_pid:-} ]]; then
        finish_child zlwebserver "$web_pid"
        web_pid=
    fi
    [[ -s "$log_dir/runtime.proc" ]] || fail teardown_runtime_snapshot_missing
    [[ -s "$log_dir/io-plane.proc" ]] || fail teardown_io_plane_snapshot_missing
    if [[ -n ${daemon_pid:-} ]]; then
        finish_child zlstackd "$daemon_pid"
        daemon_pid=
    fi
    write_summary
    ((failed == 0))
}

parse_args "$@"
mkdir -p "$log_dir"
trap cleanup EXIT INT TERM
main "$@"
