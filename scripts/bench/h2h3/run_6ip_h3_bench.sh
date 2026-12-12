#!/usr/bin/env bash
# run_6ip_h3_bench.sh: 6-IP 分布式真实 HTTP/3 + TLS 1.3 端到端极限并发压测
# CPU_LIST_{31,34,35,32,36,37} 同时设置时，各源按逗号分隔的 CPU ID 一核一线程运行。
# ZLBENCH_BIN 可指定基线或候选的可执行文件。SUT_PID 可记录本机服务进程的可执行文件哈希。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

# 环境变量动态解耦（优先加载外部指定或默认 benchmark.env 文件）
BENCHMARK_ENV_FILE="${BENCHMARK_ENV_FILE:-${ROOT_DIR}/scripts/benchmark.env}"
if [[ -f "${BENCHMARK_ENV_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${BENCHMARK_ENV_FILE}"
fi

STRICT_HOST_KEY_CHECKING="${STRICT_HOST_KEY_CHECKING:-yes}"
MGMT_IP="${MGMT_IP:-${SSH_BIND_IP:-}}"
TARGET_IP="${SUT_IP:-}"
TARGET_PORT="${TARGET_PORT:-multi}"
DURATION="${1:-10}"
CONNS_PER_IP="${2:-2}"
MAX_STREAMS="${3:-15}"
GEN1_IP="${GEN1_IP:-${LOADGEN1_IP:-}}"
GEN1_IP2="${GEN1_IP2:-}"
GEN1_IP3="${GEN1_IP3:-}"
GEN2_IP="${GEN2_IP:-${LOADGEN2_IP:-}}"
GEN2_IP2="${GEN2_IP2:-}"
GEN2_IP3="${GEN2_IP3:-}"

for _req_var in MGMT_IP TARGET_IP GEN1_IP GEN1_IP2 GEN1_IP3 GEN2_IP GEN2_IP2 GEN2_IP3; do
    if [[ -z "${!_req_var}" ]]; then
        echo "[ERROR] 缺少必需环境变量 ${_req_var}。请配置 ${BENCHMARK_ENV_FILE}（参考 scripts/benchmark.env.example）或通过环境变量传入。" >&2
        exit 5
    fi
done

SSH_OPTS="-b ${MGMT_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=${STRICT_HOST_KEY_CHECKING} -o BatchMode=yes"
SCP_OPTS="-o BindAddress=${MGMT_IP} -o ConnectTimeout=5 -o StrictHostKeyChecking=${STRICT_HOST_KEY_CHECKING} -o BatchMode=yes"
export GEN1_IP GEN1_IP2 GEN1_IP3 GEN2_IP GEN2_IP2 GEN2_IP3

# 在连接远端或分发文件前确认六个源地址唯一且格式有效。
python3 - <<'PYCHECK'
import ipaddress
import os
import sys
keys = ("GEN1_IP", "GEN1_IP2", "GEN1_IP3", "GEN2_IP", "GEN2_IP2", "GEN2_IP3")
try:
    addresses = [ipaddress.IPv4Address(os.environ[key]) for key in keys]
    if len(set(addresses)) != len(addresses):
        raise ValueError("source addresses must be unique")
except ValueError as exc:
    print(f"[ERROR] invalid six-source configuration: {exc}", file=sys.stderr)
    sys.exit(3)
PYCHECK

echo "=================================================="
echo "   启动 6-IP 分布式真实 HTTP/3 + TLS 1.3 极限压测"
echo "=================================================="
echo "目标服务端: ${TARGET_IP}:${TARGET_PORT} (QUIC/UDP)"
echo "压测时长: ${DURATION}s"
echo "每 IP 并发连接数: ${CONNS_PER_IP} (6 IP 总 QUIC 连接: $((CONNS_PER_IP * 6)))"
echo "每连接最大在途流数: ${MAX_STREAMS} (总并发 HTTP/3 请求流: $((CONNS_PER_IP * 6 * MAX_STREAMS)))"
echo "--------------------------------------------------"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export SCRIPT_DIR
export TARGET_DESC="${TARGET_IP}:${TARGET_PORT}"
BENCH_RUN_ID="$(python3 -c 'import secrets; print(secrets.token_hex(12))')"
export BENCH_RUN_ID
REMOTE_BENCH="/tmp/zlbench_${BENCH_RUN_ID}"
REMOTE_WORKER="/tmp/h3_tls_worker_${BENCH_RUN_ID}.py"
BENCH_WORKER="${SCRIPT_DIR}/../../../tools/bench/h3_tls_worker.py"
ZLBENCH_BIN="${ZLBENCH_BIN-${SCRIPT_DIR}/../../../../zlbench/zig-out/bin/zlbench}"
USE_ZLBENCH="${USE_ZLBENCH:-1}"
BENCH_EXTRA_ARGS="${BENCH_EXTRA_ARGS:---tolerate-errors}"

if [[ "$USE_ZLBENCH" == "1" && ( ! -f "$ZLBENCH_BIN" || ! -x "$ZLBENCH_BIN" ) ]]; then
    echo "[ERROR] 已选择 zlbench，但文件不可执行: $ZLBENCH_BIN" >&2
    exit 3
fi
declare -A affinity_args bench_prefix
sources=(31 34 35 32 36 37)
explicit=0
for index in "${!sources[@]}"; do
    suffix=${sources[index]}
    key=CPU_LIST_${suffix}
    affinity_args[$suffix]="-t 1 --cpu-offset $((index % 3 + 1))"
    bench_prefix[$suffix]=""
    if [[ -v "$key" ]]; then explicit=1; fi
done
if (( explicit )); then
    [[ "$USE_ZLBENCH" == 1 ]] || { echo "CPU_LIST requires zlbench" >&2; exit 3; }
    [[ "$CONNS_PER_IP" =~ ^[1-9][0-9]*$ ]] || { echo "CPU_LIST requires positive connections per source" >&2; exit 3; }
    for host in "$GEN1_IP" "$GEN2_IP"; do
        group=(31 34 35)
        if [[ "$host" == "$GEN2_IP" ]]; then group=(32 36 37); fi
        unset used
        declare -A used=()
        for suffix in "${group[@]}"; do
            key=CPU_LIST_${suffix}
            cpus=${!key:-}
            [[ "$cpus" =~ ^(0|[1-9][0-9]*)(,(0|[1-9][0-9]*))*$ ]] || { echo "Invalid $key" >&2; exit 3; }
            IFS=, read -ra ids <<< "$cpus"
            if (( ${#ids[@]} > CONNS_PER_IP )); then
                echo "$key contains more CPUs than connections per source" >&2
                exit 3
            fi
            for id in "${ids[@]}"; do
                [[ ! -v "used[$id]" ]] || { echo "Overlapping CPU $id on $host" >&2; exit 3; }
                used[$id]=1
            done
            export "$key"
            affinity_args[$suffix]="-t ${#ids[@]} --cpu-offset 0"
            bench_prefix[$suffix]="taskset -c $cpus"
        done
        ssh $SSH_OPTS "$host" "command -v taskset >/dev/null && python3 -c 'import os,sys; sys.exit(0 if set(map(int,sys.argv[1:])) <= os.sched_getaffinity(0) else 1)' ${!used[*]}" || { echo "Unavailable CPUs on $host" >&2; exit 3; }
    done
fi
SUT_EXE=""
SUT_SHA256=""
if [[ -n "${SUT_PID:-}" ]]; then
    if [[ ! "$SUT_PID" =~ ^[1-9][0-9]*$ ]] ||
       ! SUT_EXE="$(readlink -- "/proc/$SUT_PID/exe")" ||
       ! SUT_SHA256="$(sha256sum -- "/proc/$SUT_PID/exe" | cut -d' ' -f1)"; then
        echo "[ERROR] 无法读取 SUT_PID 的服务进程二进制: $SUT_PID" >&2
        exit 3
    fi
fi
export ZLBENCH_BIN USE_ZLBENCH SUT_PID SUT_EXE SUT_SHA256
if [[ "$USE_ZLBENCH" == "1" ]]; then
    echo "[*] 采用高性能纯 Zig zlbench 压测引擎，分发到 GEN1 (.31) 和 GEN2 (.32)..."
    # 记录分发二进制哈希：归档与远端 /tmp/zlbench 必须是同一份产物，否则基线身份无法追溯
    BENCH_SHA256="$(sha256sum -- "$ZLBENCH_BIN" | cut -d' ' -f1)"
    export BENCH_SHA256
    scp $SCP_OPTS "$ZLBENCH_BIN" root@${GEN1_IP:-192.168.2.31}:${REMOTE_BENCH}
    scp $SCP_OPTS "$ZLBENCH_BIN" root@${GEN2_IP:-192.168.2.32}:${REMOTE_BENCH}
    # 审查分发是否成功
    REMOTE_SHA="$(ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "sha256sum ${REMOTE_BENCH}" | cut -d' ' -f1)"
    if [[ -n "$BENCH_SHA256" && "$REMOTE_SHA" != "$BENCH_SHA256" ]]; then
        echo "[ERROR] zlbench 分发哈希不一致: local=$BENCH_SHA256 gen1=$REMOTE_SHA"
        exit 3
    fi
    REMOTE_SHA2="$(ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "sha256sum ${REMOTE_BENCH}" | cut -d' ' -f1)"
    if [[ "$REMOTE_SHA2" != "$BENCH_SHA256" ]]; then
        echo "[ERROR] zlbench 分发哈希不一致: local=$BENCH_SHA256 gen2=$REMOTE_SHA2"
        exit 3
    fi
else
    USE_ZLBENCH=0
    BENCH_SHA256=""
    echo "[*] 分发 h3_tls_worker.py 到 GEN1 (.31) 和 GEN2 (.32)..."
    scp $SCP_OPTS "$BENCH_WORKER" root@${GEN1_IP:-192.168.2.31}:${REMOTE_WORKER}
    scp $SCP_OPTS "$BENCH_WORKER" root@${GEN2_IP:-192.168.2.32}:${REMOTE_WORKER}
fi

# 仅检查地址，不自动修改生成端的 IP、sysctl 或邻居表。
ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "ip -o -4 addr show dev ens18 | grep -Fq 'inet ${GEN1_IP:-192.168.2.31}/' && ip -o -4 addr show dev ens18 | grep -Fq 'inet ${GEN1_IP2:-192.168.2.34}/' && ip -o -4 addr show dev ens18 | grep -Fq 'inet ${GEN1_IP3:-192.168.2.35}/'" &
CHECK_GEN1=$!
ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "ip -o -4 addr show dev eth0 | grep -Fq 'inet ${GEN2_IP:-192.168.2.32}/' && ip -o -4 addr show dev eth0 | grep -Fq 'inet ${GEN2_IP2:-192.168.2.36}/' && ip -o -4 addr show dev eth0 | grep -Fq 'inet ${GEN2_IP3:-192.168.2.37}/'" &
CHECK_GEN2=$!
wait "$CHECK_GEN1" || { echo "[ERROR] GEN1 源地址缺失；请预先配置"; exit 3; }
wait "$CHECK_GEN2" || { echo "[ERROR] GEN2 源地址缺失；请预先配置"; exit 3; }

# ---- daemon 侧分层诊断快照（立项 20261107）----
# QUIC_SRC/CID_ROUTE/UDP_PUSH 的计数都是「daemon 进程启动以来」的累计值，单看一行
# 会把上一轮流量算进本轮；而 statsCallback 在无连接时会跳过整段诊断（IDLE_HEARTBEAT
# 快速路径），所以「行数」不可靠。改用日志字节偏移切窗：偏移前最后一行 = 基线，
# 偏移后窗口内最后一行 = 本轮末值，两者做差才是本轮增量。
DAEMON_LOG="${DAEMON_LOG:-/tmp/zlstackd.log}"
DAEMON_DIAG_KEYS="QUIC_SRC CID_ROUTE UDP_PUSH"
DAEMON_LOG_OFFSET="$(stat -c %s "$DAEMON_LOG" 2>/dev/null || echo 0)"
SNAP_BEFORE="$(mktemp /tmp/h3_daemon_before.XXXXXX)"
SNAP_AFTER="$(mktemp /tmp/h3_daemon_after.XXXXXX)"
export SNAP_BEFORE SNAP_AFTER DAEMON_LOG DAEMON_LOG_OFFSET

daemon_snap() { # $1=outfile $2=mode(base|window)
    local out="$1" mode="$2" k line
    : > "$out"
    for k in $DAEMON_DIAG_KEYS; do
        if [[ "$mode" == "base" ]]; then
            line="$(head -c "$DAEMON_LOG_OFFSET" "$DAEMON_LOG" 2>/dev/null | grep -aF "${k}|" | tail -1 || true)"
        else
            line="$(tail -c +$((DAEMON_LOG_OFFSET + 1)) "$DAEMON_LOG" 2>/dev/null | grep -aF "${k}|" | tail -1 || true)"
        fi
        printf '%s|%s|%s\n' "$mode" "$k" "${line:-${k}|ABSENT}" >> "$out"
    done
}
daemon_snap "$SNAP_BEFORE" base

echo "[*] 双机 6-IP 同时发起真实的端到端 TLS 1.3 握手与 HTTP/3 流压测..."

# 冷启动直接计时会让握手 + QUIC PTO 退避吃掉测量窗口：6 个进程同时起连接时，
# 总有一个 IP 的 Initial 丢包后进入指数退避（实测单 IP 掉到 200~700 QPS），
# 同一配置三次跑出 25k/29k/20k。预热 3s 让 12 条连接全部握手完成、流跑起来。
WARMUP="${WARMUP:-3}"
export WARMUP
TIMEOUT_SEC=$((DURATION + WARMUP + 30 + CONNS_PER_IP / 40))

P_31="${TARGET_PORT}"; P_34="${TARGET_PORT}"; P_35="${TARGET_PORT}"
P_32="${TARGET_PORT}"; P_36="${TARGET_PORT}"; P_37="${TARGET_PORT}"
if [[ "$TARGET_PORT" == "multi" || "$TARGET_PORT" == "balanced" || "$TARGET_PORT" == "all" ]]; then
    P_31="9443"; P_34="9444"; P_35="9445"
    P_32="9444"; P_36="9445"; P_37="9443"
fi
export P_31 P_34 P_35 P_32 P_36 P_37
GEN1_LAUNCH_OUT="$(mktemp /tmp/h3_gen1_out.XXXXXX)"
GEN1_LAUNCH_ERR="$(mktemp /tmp/h3_gen1_err.XXXXXX)"
GEN2_LAUNCH_OUT="$(mktemp /tmp/h3_gen2_out.XXXXXX)"
GEN2_LAUNCH_ERR="$(mktemp /tmp/h3_gen2_err.XXXXXX)"
export GEN1_LAUNCH_OUT GEN1_LAUNCH_ERR GEN2_LAUNCH_OUT GEN2_LAUNCH_ERR

if [[ "$USE_ZLBENCH" == "1" ]]; then
    # 在 GEN1 (192.168.2.31, .34, .35, 4核心) 上启动 3 个 IP 压测，分散 CPU 亲和绑定避开 CPU 0
    ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "
        ulimit -n 1048576 2>/dev/null || true
        ( timeout --kill-after=10 ${TIMEOUT_SEC} ${bench_prefix[31]} ${REMOTE_BENCH} ${BENCH_EXTRA_ARGS} -c $CONNS_PER_IP -s $MAX_STREAMS ${affinity_args[31]} -d ${DURATION}s --warmup ${WARMUP} --bind ${GEN1_IP:-192.168.2.31} --h3 --json https://$TARGET_IP:${P_31}/ > /tmp/h3_res_${BENCH_RUN_ID}_31.json 2>/tmp/h3_${BENCH_RUN_ID}_31.log; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_31.exit ) &
        sleep 0.3
        ( timeout --kill-after=10 ${TIMEOUT_SEC} ${bench_prefix[34]} ${REMOTE_BENCH} ${BENCH_EXTRA_ARGS} -c $CONNS_PER_IP -s $MAX_STREAMS ${affinity_args[34]} -d ${DURATION}s --warmup ${WARMUP} --bind ${GEN1_IP2:-192.168.2.34} --h3 --json https://$TARGET_IP:${P_34}/ > /tmp/h3_res_${BENCH_RUN_ID}_34.json 2>/tmp/h3_${BENCH_RUN_ID}_34.log; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_34.exit ) &
        sleep 0.3
        ( timeout --kill-after=10 ${TIMEOUT_SEC} ${bench_prefix[35]} ${REMOTE_BENCH} ${BENCH_EXTRA_ARGS} -c $CONNS_PER_IP -s $MAX_STREAMS ${affinity_args[35]} -d ${DURATION}s --warmup ${WARMUP} --bind ${GEN1_IP3:-192.168.2.35} --h3 --json https://$TARGET_IP:${P_35}/ > /tmp/h3_res_${BENCH_RUN_ID}_35.json 2>/tmp/h3_${BENCH_RUN_ID}_35.log; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_35.exit ) &
        wait
    " >"$GEN1_LAUNCH_OUT" 2>"$GEN1_LAUNCH_ERR" &
    PID_GEN1=$!

    # 在 GEN2 (192.168.2.32, .36, .37) 上启动 3 个 IP 压测，按实际核数绑核
    ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "
        ulimit -n 1048576 2>/dev/null || true
        ( timeout --kill-after=10 ${TIMEOUT_SEC} ${bench_prefix[32]} ${REMOTE_BENCH} ${BENCH_EXTRA_ARGS} -c $CONNS_PER_IP -s $MAX_STREAMS ${affinity_args[32]} -d ${DURATION}s --warmup ${WARMUP} --bind ${GEN2_IP:-192.168.2.32} --h3 --json https://$TARGET_IP:${P_32}/ > /tmp/h3_res_${BENCH_RUN_ID}_32.json 2>/tmp/h3_${BENCH_RUN_ID}_32.log; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_32.exit ) &
        sleep 0.3
        ( timeout --kill-after=10 ${TIMEOUT_SEC} ${bench_prefix[36]} ${REMOTE_BENCH} ${BENCH_EXTRA_ARGS} -c $CONNS_PER_IP -s $MAX_STREAMS ${affinity_args[36]} -d ${DURATION}s --warmup ${WARMUP} --bind ${GEN2_IP2:-192.168.2.36} --h3 --json https://$TARGET_IP:${P_36}/ > /tmp/h3_res_${BENCH_RUN_ID}_36.json 2>/tmp/h3_${BENCH_RUN_ID}_36.log; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_36.exit ) &
        sleep 0.3
        ( timeout --kill-after=10 ${TIMEOUT_SEC} ${bench_prefix[37]} ${REMOTE_BENCH} ${BENCH_EXTRA_ARGS} -c $CONNS_PER_IP -s $MAX_STREAMS ${affinity_args[37]} -d ${DURATION}s --warmup ${WARMUP} --bind ${GEN2_IP3:-192.168.2.37} --h3 --json https://$TARGET_IP:${P_37}/ > /tmp/h3_res_${BENCH_RUN_ID}_37.json 2>/tmp/h3_${BENCH_RUN_ID}_37.log; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_37.exit ) &
        wait
    " >"$GEN2_LAUNCH_OUT" 2>"$GEN2_LAUNCH_ERR" &
    PID_GEN2=$!
else
    # 在 GEN1 (192.168.2.31, .34, .35) 上启动 3 个 IP 压测 (Python)
    ssh $SSH_OPTS ${GEN1_IP:-192.168.2.31} "
        ( timeout --kill-after=10 ${TIMEOUT_SEC} python3 ${REMOTE_WORKER} --src-ip ${GEN1_IP:-192.168.2.31} --target-ip $TARGET_IP --target-port ${P_31} --conns $CONNS_PER_IP --max-streams $MAX_STREAMS --procs 1 --duration $DURATION --output /tmp/h3_res_${BENCH_RUN_ID}_31.json > /tmp/h3_${BENCH_RUN_ID}_31.log 2>&1; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_31.exit ) &
        ( timeout --kill-after=10 ${TIMEOUT_SEC} python3 ${REMOTE_WORKER} --src-ip ${GEN1_IP2:-192.168.2.34} --target-ip $TARGET_IP --target-port ${P_34} --conns $CONNS_PER_IP --max-streams $MAX_STREAMS --procs 1 --duration $DURATION --output /tmp/h3_res_${BENCH_RUN_ID}_34.json > /tmp/h3_${BENCH_RUN_ID}_34.log 2>&1; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_34.exit ) &
        ( timeout --kill-after=10 ${TIMEOUT_SEC} python3 ${REMOTE_WORKER} --src-ip ${GEN1_IP3:-192.168.2.35} --target-ip $TARGET_IP --target-port ${P_35} --conns $CONNS_PER_IP --max-streams $MAX_STREAMS --procs 1 --duration $DURATION --output /tmp/h3_res_${BENCH_RUN_ID}_35.json > /tmp/h3_${BENCH_RUN_ID}_35.log 2>&1; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_35.exit ) &
        wait
    " >"$GEN1_LAUNCH_OUT" 2>"$GEN1_LAUNCH_ERR" &
    PID_GEN1=$!

    # 在 GEN2 (192.168.2.32, .36, .37) 上启动 3 个 IP 压测 (Python)
    ssh $SSH_OPTS ${GEN2_IP:-192.168.2.32} "
        ( timeout --kill-after=10 ${TIMEOUT_SEC} python3 ${REMOTE_WORKER} --src-ip ${GEN2_IP:-192.168.2.32} --target-ip $TARGET_IP --target-port ${P_32} --conns $CONNS_PER_IP --max-streams $MAX_STREAMS --procs 1 --duration $DURATION --output /tmp/h3_res_${BENCH_RUN_ID}_32.json > /tmp/h3_${BENCH_RUN_ID}_32.log 2>&1; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_32.exit ) &
        ( timeout --kill-after=10 ${TIMEOUT_SEC} python3 ${REMOTE_WORKER} --src-ip ${GEN2_IP2:-192.168.2.36} --target-ip $TARGET_IP --target-port ${P_36} --conns $CONNS_PER_IP --max-streams $MAX_STREAMS --procs 1 --duration $DURATION --output /tmp/h3_res_${BENCH_RUN_ID}_36.json > /tmp/h3_${BENCH_RUN_ID}_36.log 2>&1; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_36.exit ) &
        ( timeout --kill-after=10 ${TIMEOUT_SEC} python3 ${REMOTE_WORKER} --src-ip ${GEN2_IP3:-192.168.2.37} --target-ip $TARGET_IP --target-port ${P_37} --conns $CONNS_PER_IP --max-streams $MAX_STREAMS --procs 1 --duration $DURATION --output /tmp/h3_res_${BENCH_RUN_ID}_37.json > /tmp/h3_${BENCH_RUN_ID}_37.log 2>&1; printf '%s\n' \$? > /tmp/h3_${BENCH_RUN_ID}_37.exit ) &
        wait
    " >"$GEN2_LAUNCH_OUT" 2>"$GEN2_LAUNCH_ERR" &
    PID_GEN2=$!
fi

if [[ "${PERF_RECORD:-0}" == "1" ]]; then
    echo "[*] Triggering SUT CPU 8-15 perf record during benchmark traffic..."
    (sleep 3; perf record -C 8-15 -F 99 -g -o "${PERF_OUTPUT_DIR:-${REPO_ROOT:-.}}/perf_apps_${BENCH_RUN_ID}.data" -- sleep 6) &
fi

# 等待两个发压机并保留失败状态；即使一台失败，另一台的证据也必须归档。
GEN1_LAUNCH_EXIT=0
GEN2_LAUNCH_EXIT=0
wait "$PID_GEN1" || GEN1_LAUNCH_EXIT=$?
wait "$PID_GEN2" || GEN2_LAUNCH_EXIT=$?
export GEN1_LAUNCH_EXIT GEN2_LAUNCH_EXIT
if (( GEN1_LAUNCH_EXIT != 0 || GEN2_LAUNCH_EXIT != 0 )); then
    echo "[ERROR] 发压机启动会话失败: gen1=$GEN1_LAUNCH_EXIT gen2=$GEN2_LAUNCH_EXIT" >&2
    cat "$GEN1_LAUNCH_ERR" "$GEN2_LAUNCH_ERR" >&2
fi
daemon_snap "$SNAP_AFTER" window

echo "--------------------------------------------------"
echo "压测完成，拉取各节点压测数据并进行汇总统计..."
echo "--------------------------------------------------"

# Hosts are passed as argv because this heredoc is quoted: an unquoted
# heredoc would let the shell expand the f-string braces and $-less
# placeholders below, and inline ${VAR:-default} would reach Python verbatim.
# 退出码契约：0=六源覆盖完整且 SLA PASS；2=覆盖不完整（某源 IP 无结果/零请求）；3=SLA FAIL。
# 测试有效性（covered）与 SLA（sla）分开判定：零请求节点不再被错误计入 PASS。
python3 - "${MGMT_IP:-192.168.2.149}" "${GEN1_IP:-192.168.2.31}" "${GEN2_IP:-192.168.2.32}" "${DURATION}" "${CONNS_PER_IP}" "${MAX_STREAMS}" "$SNAP_BEFORE" "$SNAP_AFTER" "${ZLSTACK_TOML:-${SCRIPT_DIR}/../../../zlstack.toml}" << 'PYEOF'
import datetime
import json
import math
import os
import re
import subprocess
import sys

mgmt_ip, gen1_ip, gen2_ip = sys.argv[1], sys.argv[2], sys.argv[3]
snap_before_path = sys.argv[7] if len(sys.argv) > 7 else ""
snap_after_path = sys.argv[8] if len(sys.argv) > 8 else ""

# 文件后缀是固定节点标识，不代表实际地址的最后一段。
SOURCE_IPS = {
    "31": os.environ.get("GEN1_IP", "192.168.2.31"),
    "34": os.environ.get("GEN1_IP2", "192.168.2.34"),
    "35": os.environ.get("GEN1_IP3", "192.168.2.35"),
    "32": os.environ.get("GEN2_IP", "192.168.2.32"),
    "36": os.environ.get("GEN2_IP2", "192.168.2.36"),
    "37": os.environ.get("GEN2_IP3", "192.168.2.37"),
}

# 本轮配置元数据（归档用）
BENCH_CFG = {
    "duration_s": sys.argv[4] if len(sys.argv) > 4 else "",
    "conns_per_ip": sys.argv[5] if len(sys.argv) > 5 else "",
    "max_streams": sys.argv[6] if len(sys.argv) > 6 else "",
    "warmup_s": os.environ.get("WARMUP", ""),
    "target": os.environ.get("TARGET_DESC", ""),
    "source_ips": SOURCE_IPS,
    "requested_worker_cpus": {key: sorted(map(int, os.environ["CPU_LIST_" + key].split(",")))
                               for key in SOURCE_IPS if "CPU_LIST_" + key in os.environ},
    "generator_launch_exit": {"gen1": os.environ.get("GEN1_LAUNCH_EXIT", ""),
                              "gen2": os.environ.get("GEN2_LAUNCH_EXIT", "")},
    "target_ports": {key: os.environ.get("P_" + key, "") for key in SOURCE_IPS},
    "zlbench_sha256": os.environ.get("BENCH_SHA256", ""),
    "zlbench_bin": os.environ.get("ZLBENCH_BIN", "") if os.environ.get("BENCH_SHA256") else None,
    "sut_pid": os.environ.get("SUT_PID") or None,
    "sut_exe": os.environ.get("SUT_EXE") or None,
    "sut_sha256": os.environ.get("SUT_SHA256") or None,
    "run_id": os.environ.get("BENCH_RUN_ID", ""),
    "engine": "zlbench" if os.environ.get("BENCH_SHA256") else "python_worker",
    "qps_basis": "zlbench_measurement" if os.environ.get("BENCH_SHA256") else "sum_per_connection_measurement_windows",
    "tls_verified": False if not os.environ.get("BENCH_SHA256") else None,
}

ssh_opts = ["ssh", "-b", mgmt_ip, "-o", "StrictHostKeyChecking=no"]

# ---- daemon 分层诊断解析 ----
# 快照行格式（由 bash 侧 daemon_snap 写入）：<mode>|<key>|<原始日志行>
# 计数是累计值，必须用「本轮窗口末值 - 开跑前基线」得到本轮增量。

def load_snap(path):
    out = {}
    if not path or not os.path.exists(path):
        return out
    try:
        with open(path, "r", errors="replace") as f:
            for line in f:
                parts = line.rstrip("\n").split("|", 2)
                if len(parts) < 2:
                    continue
                out[parts[1]] = parts[2] if len(parts) == 3 else ""
    except OSError:
        return {}
    return out


def parse_quic_src(line):
    """'QUIC_SRC|tracked=2|rows=192.168.2.31:i=4  # net-lint: allow,ok=4,rj=0,sh=[0,1,..,] ...' -> {ip: row}

    每行以空格分隔（行内无空格），但 sh 数组内部用逗号，所以必须先按括号提取
    直方图、再拆其余标量字段，不能直接对整串 split(',')。
    """
    rows = {}
    if not line or "ABSENT" in line or "tracked=" not in line:
        return rows
    body = line.split("rows=", 1)[1] if "rows=" in line else ""
    for token in body.split():
        ip_part, sep, rest = token.partition(":")
        if not sep or ip_part.count(".") != 3:
            continue
        sh_match = re.search(r"sh=\[([^\]]*)\]", rest)
        sh = []
        if sh_match:
            for x in sh_match.group(1).split(","):
                x = x.strip()
                if x.lstrip("-").isdigit():
                    sh.append(int(x))
        fields = {}
        for kv in re.sub(r"sh=\[[^\]]*\],?", "", rest).split(","):
            if "=" not in kv:
                continue
            k, v = kv.split("=", 1)
            fields[k] = v

        def num(name):
            try:
                return int(fields.get(name, "0") or 0)
            except ValueError:
                return 0
        rows[ip_part] = {"i": num("i"), "ok": num("ok"), "rj": num("rj"), "sh": sh}
    return rows


def quic_src_delta(before, after):
    """按源 IP 求本轮增量；基线缺失（桶为空/无历史行）时增量即末值。

    daemon 在轮内重启会让计数回退（重启脚本会截断 /tmp/zlstackd.log，但偏移前的
    基线行仍属于上一个进程），此时任何差值都无意义，必须标记 baseline_invalid。
    """
    out = {}
    invalid = False
    for ip, a in after.items():
        b = before.get(ip)
        if b is None:
            d = {"i": a["i"], "ok": a["ok"], "rj": a["rj"], "sh": list(a["sh"])}
        else:
            d = {k: max(0, a[k] - b[k]) for k in ("i", "ok", "rj")}
            if any(a[k] < b[k] for k in ("i", "ok", "rj")):
                invalid = True
            bsh = b["sh"]
            d["sh"] = [max(0, sa - (bsh[si] if si < len(bsh) else 0))
                       for si, sa in enumerate(a["sh"])]
        d["gap"] = d["i"] - d["ok"] - d["rj"]
        out[ip] = d
    return out, invalid


def norm_ip(x):
    """将固定节点标识映射为实际源地址，完整地址原样返回。"""
    return SOURCE_IPS.get(x, x)


# 判据链字段名必须与 ingress_router.zig 的 QuicSrcLadder 枚举顺序一致。
# 真机事实（本仓库客户端 zlbench→zlquic）：Initial 一律带非空 SCID，因此
# initial_scid_empty/nonempty 只是形态子计数，不再是「丢包原因」。
LADDER_NAMES = ["udp_probe_seen", "long_hdr_parse_null", "kind_not_initial",
                "initial_scid_empty", "initial_scid_nonempty", "v4_src_unavailable",
                "bucket_unavailable", "recorded"]


def parse_quic_src_ladder(line):
    """'…|ladder_ok=yes|ladder=[3,1,0,2,0,0,0,2,]|rows=…' -> (末值数组, ladder_ok)。"""
    if not line:
        return None, None
    m = re.search(r"ladder=\[([^\]]*)\]", line)
    if not m:
        return None, None
    vals = []
    for x in m.group(1).split(","):
        x = x.strip()
        if x.isdigit():
            vals.append(int(x))
    ok_m = re.search(r"ladder_ok=(\w+)", line)
    return (vals or None, (ok_m.group(1) == "yes") if ok_m else None)


def ladder_delta(before, after):
    """本轮判据链增量；无基线时取末值，长度不一致则按 0 对齐（旧版本日志）。"""
    if not after:
        return None
    out = list(after)
    if before:
        for i in range(len(out)):
            b = before[i] if i < len(before) else 0
            out[i] = max(0, after[i] - b)
    return out


# CID 路由表的标量计数（entries 是「存活/容量」二元组，不在这张表里差分）
# 20261107：补入出向学习链的四个计数——「placement 开了但学习链没跑」是本轮真机
# 踩过的坑（learn_egress=0 而 placement 已生效，直接拆连接），只看 registered/overwritten
# 永远看不见这一形态，所以四个环都要能差分。
CID_ROUTE_FIELDS = ("registered", "refreshed", "hits", "misses", "expired",
                    "table_full", "overwritten",
                    "long_hdr", "learn_tx_hdr", "learn_egress", "learn_miss_handshake")


def parse_cid_hist(line, key):
    """'placement=[1,2,0,0,]' -> [1,2,0,0]（截尾空项）；字段缺失返回 None。"""
    if not line:
        return None
    m = re.search(rf"{key}=\[([^\]]*)\]", line)
    if not m:
        return None
    return [int(x) for x in m.group(1).split(",") if x.strip()]


def hist_delta(after, base):
    """直方图增量：逐位相减并截负；两侧长度不同按 after 补齐（daemon 重启后位宽可变）。"""
    if not after:
        return None
    out = []
    for i, v in enumerate(after):
        b = base[i] if base and i < len(base) else 0
        out.append(max(0, v - b))
    return out


def parse_cid_route(line):
    """'CID_ROUTE|entries=5/131072|registered=..|overwritten=..' -> (计数字典, 存活元组)。"""
    if not line:
        return None, None
    fields = {}
    for part in line.split("|")[1:]:
        kv = part.split("=", 1)
        if len(kv) == 2 and kv[0] in CID_ROUTE_FIELDS:
            try:
                fields[kv[0]] = int(kv[1])
            except ValueError:
                pass
    ent = re.search(r"entries=(\d+)/(\d+)", line)
    live = (int(ent.group(1)), int(ent.group(2))) if ent else None
    return (fields or None), live


# 解析与判定辅助函数必须先于本节数据装载定义：模块级语句按顺序执行，
# 把 def 留在调用之后会在真实压测汇总阶段直接 NameError。
snap_before_raw = load_snap(snap_before_path)
snap_after_raw = load_snap(snap_after_path)
probe_present = ("QUIC_SRC" in snap_after_raw and "ABSENT" not in snap_after_raw.get("QUIC_SRC", "")
                 and "tracked=" in snap_after_raw.get("QUIC_SRC", ""))
qs_before = parse_quic_src(snap_before_raw.get("QUIC_SRC", ""))
qs_after = parse_quic_src(snap_after_raw.get("QUIC_SRC", ""))
qs_delta, qs_baseline_invalid = quic_src_delta(qs_before, qs_after)
ladder_before, _ = parse_quic_src_ladder(snap_before_raw.get("QUIC_SRC", ""))
ladder_after, ladder_ok_after = parse_quic_src_ladder(snap_after_raw.get("QUIC_SRC", ""))
qs_ladder = ladder_delta(ladder_before, ladder_after)
# CID 路由健康度（本轮增量）：overwritten/registered 是「服务端签发的 SCID 是否
# 全局唯一」的直接观测量。多 App 部署下若 CID 只在进程内唯一，daemon 表里同一个
# key 会被不同 App 反复覆盖，1-RTT 报文就被投给不持有该连接的 App（握手后静默）。
cid_before, _cid_live_before = parse_cid_route(snap_before_raw.get("CID_ROUTE", ""))
cid_after, cid_live_after = parse_cid_route(snap_after_raw.get("CID_ROUTE", ""))
cid_delta = None
if cid_after:
    cid_base = cid_before or {}
    cid_delta = {k: max(0, v - cid_base.get(k, 0)) for k, v in cid_after.items()}
cid_reg_n = cid_delta.get("registered", 0) if cid_delta else 0
cid_ov_n = cid_delta.get("overwritten", 0) if cid_delta else 0
cid_ov_pct = (cid_ov_n * 100.0 / cid_reg_n) if cid_reg_n else 0.0
# 入口 placement 直方图（特性一主验收指标，20261107）：直接读 daemon 侧 CID_ROUTE 的
# placement=[..]，它是「本轮有多少新连接真的被换片、换到了哪片」的唯一可信来。
# （归属判定不得用 events / 线程 CPU 推断——见项目约定。）
place_delta = hist_delta(parse_cid_hist(snap_after_raw.get("CID_ROUTE", ""), "placement"),
                         parse_cid_hist(snap_before_raw.get("CID_ROUTE", ""), "placement"))
# SUT 当前生效的 placement 档位：判定必须知道门控是否开着，否则 learn_tx_hdr=0 既可
# 读成“学习链坏了”也可读成“根本没开门”，两者结论相反。
sut_placement = "unknown"
# 必须用脚本传入的绝对路径：本 python 块是 `python3 - << 'PYEOF'`（从 stdin 执行），
# `__file__` 此时不指向 scripts/，拿它拼路径会多上跳一级而读不到配置。
_toml_path = sys.argv[9] if len(sys.argv) > 9 else os.path.join(os.getcwd(), "zlstack.toml")
try:
    with open(_toml_path) as _f:
        for _ln in _f:
            _c = _ln.split("#", 1)[0].strip()
            if _c.startswith("quic_new_conn_placement"):
                sut_placement = _c.split("=", 1)[1].strip().strip('"').strip("'")
                break
except Exception as _e:
    print(f"[!] 读不到 zlstack.toml 的 placement（不影响判定）: {_e}")
# 窗口内没有任何新诊断行 = 探针不可用于本轮判定（计数无变化无法归因）
diag_stale = probe_present and snap_before_raw.get("QUIC_SRC") == snap_after_raw.get("QUIC_SRC") \
    and snap_before_raw.get("CID_ROUTE") == snap_after_raw.get("CID_ROUTE")


def layer_verdict(ip_key, sent=None):
    """把「某源 IP 整轮零请求」定位到具体层：链路 / 投递 / App 协议面。

    sent 为该源本轮完成的请求数（可为 None）：有流量却无 Initial 增量是探针自身的矛盾，
    必须单独报 MISMATCH，不能当作 LINK 结论拿去定性。
    """
    ip = norm_ip(ip_key)
    if not probe_present:
        return "UNKNOWN", "daemon 无 QUIC_SRC 探针（二进制未含本轮构建，需重建重启）"
    if diag_stale:
        return "UNKNOWN", "窗口内探针未刷新（诊断回调未运行或日志不可读）"
    if qs_baseline_invalid:
        return "UNKNOWN", "基线计数出现回退（daemon 轮内重启或日志被截断，差值不成立）"
    d = qs_delta.get(ip)
    if d is None or d["i"] == 0:
        if sent:
            return "MISMATCH", f"客户端完成 {sent} 请求但探针无 Initial 增量（桶被驱逐或源 IP 归因异常）"
        return "LINK", "该源 IP 的 Initial 未进 daemon：链路/NIC 队列/RSS/发压侧"
    if d["ok"] == 0:
        return "DELIVERY", f"daemon 收到 {d['i']} 个 Initial 但零投递（rj={d['rj']}）：投递/背压侧"
    note = f"已投递 ok={d['ok']}"
    if d["gap"] > 0:
        note += f"，另有 {d['gap']} 个未接终局（探针口径缺口）"
    return "APP", note + "：App/QUIC 协议面"

ips = [
    (gen1_ip, ["31", "34", "35"]),
    (gen2_ip, ["32", "36", "37"]),
]

# 直方图桶边界（与 zlbench metrics.zig 的 bucketIndex/valueFromBucketIndex 同步；
# Zig 侧 BUCKET_COUNT=1536，但 bucketIndex 永不超过 1291，这里取有效区间）
BUCKET_COUNT = 1292

def bucket_lower_ns(idx):
    if idx == 0:
        return 0
    if idx <= 100:
        return (100 + (idx - 1) * 100) * 1_000
    if idx <= 1090:
        return (10 + (idx - 101)) * 1_000_000
    if idx <= 1290:
        return (1_000 + (idx - 1091) * 150) * 1_000_000
    return 30_000_000_000

def value_from_bucket_index(idx):
    # 与 Zig 侧同构的代表值（桶下沿，idx0 取 50us 中点）
    if idx == 0:
        return 50_000
    return bucket_lower_ns(idx)

def merged_percentile(buckets, total_count, p):
    """在合并直方图上估计分位数（桶内线性插值）。"""
    import math
    if total_count == 0:
        return 0.0
    target = math.ceil(total_count * (p / 100.0))
    acc = 0
    for i in range(BUCKET_COUNT):
        prev = acc
        acc += buckets[i]
        if acc >= target:
            bc = buckets[i]
            lo = value_from_bucket_index(i)
            if bc <= 1:
                return float(lo)
            offset = target - prev
            if offset == 0:
                return float(lo)
            hi = value_from_bucket_index(i + 1)
            if hi <= lo:
                return float(lo)
            frac = offset / bc
            return min(lo + frac * (hi - lo), merged_max_ns)
    return float(value_from_bucket_index(BUCKET_COUNT - 1))

def parse_latency_histogram(data):
    text = data.get("latency_buckets")
    stats = data.get("latency_stats")
    if not isinstance(text, str) or not text or not isinstance(stats, dict):
        raise ValueError("missing latency histogram")
    for key in ("count", "sum_ns", "min_ns", "max_ns"):
        if type(stats.get(key)) is not int or stats[key] < 0:
            raise ValueError(f"invalid latency statistic {key}")
    buckets = {}
    for item in text.split(","):
        parts = item.split(":")
        if len(parts) != 2 or not all(part.isascii() and part.isdecimal() for part in parts):
            raise ValueError("invalid latency bucket")
        index, count = map(int, parts)
        if index >= BUCKET_COUNT or not count or index in buckets:
            raise ValueError("invalid or duplicate latency bucket")
        buckets[index] = count
    count = stats["count"]
    if not count or sum(buckets.values()) != count or stats["min_ns"] > stats["max_ns"]:
        raise ValueError("inconsistent latency histogram")
    if not stats["min_ns"] * count <= stats["sum_ns"] <= stats["max_ns"] * count:
        raise ValueError("inconsistent latency sum")
    return buckets, stats


def validate_zlbench_node(data):
    """Reject incomplete or internally inconsistent measurement evidence."""
    fields = ("requests_sent", "requests_completed", "requests_success", "requests_failed",
              "requests_aborted_at_stop", "requests_inflight", "status_2xx", "status_3xx",
              "status_4xx", "status_5xx", "status_other", "latency_samples",
              "failed_latency_samples", "client_samples", "errors_connect", "errors_timeout",
              "errors_read_write", "requests_drained_completed", "requests_drained_failed",
              "requests_drained_non_2xx")
    for key in fields:
        value = data.get(key)
        if type(value) is not int or value < 0:
            raise ValueError(f"invalid or missing {key}")
    valid = data.get("valid")
    reason = data.get("validity_reason", "")
    if not (valid is True or reason == "drain_incomplete") or data.get("aborted") is not False:
        raise ValueError("benchmark marked invalid or aborted")
    if not data["requests_sent"] or not data["requests_completed"] or not data["client_samples"]:
        raise ValueError("empty measurement or client samples")
    if data.get("client_saturation") not in ("none", "warning"):
        raise ValueError("client saturation unknown or present")
    for key in ("qps", "duration_s", "drain_duration_s"):
        value = data.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"invalid or missing {key}")
    if not data["qps"] or not data["duration_s"]:
        raise ValueError("empty rate or duration")
    window_start = data.get("measurement_start_unix_ns")
    window_end = data.get("measurement_end_unix_ns")
    if window_start is not None or window_end is not None:
        if type(window_start) is not int or type(window_end) is not int or not 0 < window_start < window_end:
            raise ValueError("invalid measurement window")
    if reason == "drain_incomplete" and not data["requests_aborted_at_stop"]:
        raise ValueError("drain_incomplete without cutoff aborts")
    terminal = sum(data[k] for k in ("requests_completed", "requests_failed",
                   "requests_drained_completed", "requests_drained_failed", "requests_aborted_at_stop"))
    if terminal + data["requests_inflight"] != data["requests_sent"]:
        raise ValueError("request accounting mismatch")
    if sum(data[k] for k in ("status_2xx", "status_3xx", "status_4xx", "status_5xx", "status_other")) != data["requests_completed"]:
        raise ValueError("status accounting mismatch")
    if data["requests_success"] != data["status_2xx"] or data["requests_drained_non_2xx"] > data["requests_drained_completed"]:
        raise ValueError("success accounting mismatch")
    _, latency_stats = parse_latency_histogram(data)
    if latency_stats["count"] != data["latency_samples"]:
        raise ValueError("latency sample accounting mismatch")

def validate_python_node(data):
    fields = ("conns", "requests_sent", "requests_completed", "requests_drained_completed",
              "requests_drained_non_2xx", "requests_aborted_at_stop", "status_200", "status_other")
    for key in fields:
        if type(data.get(key)) is not int or data[key] < 0:
            raise ValueError(f"invalid or missing {key}")
    if data.get("valid") is not True or data.get("aborted") is not False:
        raise ValueError("python worker marked invalid or aborted")
    if data.get("connection_errors") != [] or not data["conns"] or not data["requests_completed"]:
        raise ValueError("connection failure or empty measurement")
    if data["requests_sent"] != data["requests_completed"] + data["requests_drained_completed"] + data["requests_aborted_at_stop"]:
        raise ValueError("request accounting mismatch")
    if data["status_200"] + data["status_other"] != data["requests_completed"] or data["requests_drained_non_2xx"] > data["requests_drained_completed"]:
        raise ValueError("status accounting mismatch")
    if data["status_other"] or data["requests_drained_non_2xx"] or data["requests_aborted_at_stop"]:
        raise ValueError("failed requests")
    _, latency_stats = parse_latency_histogram(data)
    if latency_stats["count"] != data["requests_completed"]:
        raise ValueError("latency sample accounting mismatch")
    for key in ("qps", "measurement_duration_s"):
        value = data.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"invalid {key}")


all_results = []
node_states = {}  # suffix -> dict(state, data, reason)
for host_index, (host, suffixes) in enumerate(ips, start=1):
    launch_exit = os.environ.get(f"GEN{host_index}_LAUNCH_EXIT", "")
    for s in suffixes:
        run_id = os.environ["BENCH_RUN_ID"]
        result_path = f"/tmp/h3_res_{run_id}_{s}.json"
        log_path = f"/tmp/h3_{run_id}_{s}.log"
        exit_path = f"/tmp/h3_{run_id}_{s}.exit"
        cmd = ssh_opts + [f"root@{host}", f"cat {result_path} 2>/dev/null || cat {log_path}; cat {log_path} >&2 2>/dev/null || true; printf '\n__BENCH_EXIT__='; cat {exit_path}"]
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        except (OSError, subprocess.TimeoutExpired) as e:
            node_states[s] = {"state": "parse_failed", "data": None, "reason": str(e), "stdout": "", "stderr": str(e)}
            continue
        process_exit = None
        try:
            match = re.search(r"(?m)^__BENCH_EXIT__=(\d+)\s*$", res.stdout)
            if match:
                process_exit = int(match.group(1))
            if launch_exit != "0":
                raise ValueError(f"generator launch session exit {launch_exit or 'missing'}")
            if res.returncode != 0:
                raise ValueError(f"retrieval exit {res.returncode}")
            if process_exit is None:
                raise ValueError("missing per-process exit status")
            if process_exit not in (0, 2):
                raise ValueError(f"benchmark process exit {process_exit}")
            # zlbench 的 warmup 看板与 JSON 都写在 stdout，取最后一个完整对象，
            # 避免非 JSON 前缀让整份结果被判为解析失败。
            text = res.stdout
            start = text.find("{")
            end = text.rfind("}")
            if start < 0 or end <= start:
                raise ValueError("no json object in output")
            data = json.loads(text[start:end + 1])
            if BENCH_CFG["engine"] == "zlbench":
                validate_zlbench_node(data)
                expected = BENCH_CFG["requested_worker_cpus"].get(s)
                if expected is not None:
                    observed = data.get("worker_cpu_ids")
                    if observed != expected:
                        raise ValueError(f"worker_cpu_ids {observed} disagrees with configured CPUs {expected}")
                if (process_exit == 0) != (data["valid"] is True):
                    raise ValueError("process exit and sample validity disagree")
            else:
                validate_python_node(data)
                if data["conns"] != int(BENCH_CFG["conns_per_ip"]):
                    raise ValueError("connection count mismatch")
            if "src_ip" in data and data["src_ip"] != SOURCE_IPS[s]:
                raise ValueError(f"source address mismatch: {data['src_ip']} != {SOURCE_IPS[s]}")
            data["src_ip"] = SOURCE_IPS[s]
            all_results.append(data)
            node_states[s] = {"state": "ok", "data": data, "reason": "", "stdout": res.stdout, "stderr": res.stderr,
                              "process_exit": process_exit}
        except Exception as e:
            node_states[s] = {"state": "parse_failed", "data": None, "reason": str(e), "stdout": res.stdout, "stderr": res.stderr,
                              "process_exit": process_exit}
            print(f"[!] Invalid output from {host} node {s}: {e}; stdout={res.stdout.strip()[:200]}")

# 本地归档：每轮独立时间戳目录，不覆盖历史证据（JSON + 元数据 + 汇总）
archive_dir = os.path.join(os.environ["SCRIPT_DIR"], "..",
                           "artifacts", "h3_bench",
                           datetime.datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + BENCH_CFG["run_id"])
os.makedirs(archive_dir, exist_ok=True)
for generator in (1, 2):
    for stream in ("OUT", "ERR"):
        source = os.environ.get(f"GEN{generator}_LAUNCH_{stream}")
        if source:
            with open(source, "rb") as src, open(os.path.join(archive_dir, f"gen{generator}_launch.{stream.lower()}"), "wb") as dst:
                dst.write(src.read())
for s, st in node_states.items():
    with open(os.path.join(archive_dir, f"node_{s}.stdout"), "w") as f:
        f.write(st["stdout"])
    with open(os.path.join(archive_dir, f"node_{s}.stderr"), "w") as f:
        f.write(st["stderr"])
    if st["data"] is not None:
        with open(os.path.join(archive_dir, f"node_{s}.json"), "w") as f:
            json.dump(st["data"], f, indent=2)
with open(os.path.join(archive_dir, "meta.json"), "w") as f:
    BENCH_CFG["nodes"] = {
        SOURCE_IPS[s]: {
            "process_exit": state.get("process_exit"),
            "valid": (state["data"] or {}).get("valid"),
            "measurement_start_unix_ns": (state["data"] or {}).get("measurement_start_unix_ns"),
            "measurement_end_unix_ns": (state["data"] or {}).get("measurement_end_unix_ns"),
            "reason": state["reason"] or (state["data"] or {}).get("validity_reason"),
        }
        for s, state in node_states.items()
    }
    json.dump(BENCH_CFG, f, indent=2)
# daemon 侧证据同步归档：原始快照行（可事后复查）+ 本轮增量（结构化）
with open(os.path.join(archive_dir, "daemon_diag.txt"), "w") as f:
    for label, snap in (("BEFORE", snap_before_raw), ("AFTER", snap_after_raw)):
        for k in ("QUIC_SRC", "CID_ROUTE", "UDP_PUSH"):
            f.write(f"{label}|{k}|{snap.get(k, 'no-snapshot')}\n")
with open(os.path.join(archive_dir, "daemon_quic_src.json"), "w") as f:
    json.dump({"probe_present": probe_present, "stale": diag_stale,
               "baseline_invalid": qs_baseline_invalid, "ladder_names": LADDER_NAMES,
               "ladder_delta": qs_ladder, "ladder_ok": ladder_ok_after,
               "cid_delta": cid_delta, "cid_overwrite_pct": cid_ov_pct,
               "delta": qs_delta}, f, indent=2)

if not all_results:
    print("[ERROR] No valid benchmark results retrieved! Coverage: 0/6")
    print('__BENCH_METRICS__|qps=0.00|errs=n/a|sla=FAIL|coverage=0/6|covered=FAIL|zero_req_ips=unknown')
    sys.exit(2)

# ---- 节点级有效性（覆盖）判定 ----
zero_req_suffixes = []
invalid_suffixes = []
for s, st in node_states.items():
    if st["state"] != "ok":
        invalid_suffixes.append(SOURCE_IPS[s])
        continue
    d = st["data"]
    sent = d.get("requests_sent", 0)
    if sent == 0:
        zero_req_suffixes.append(SOURCE_IPS[s])
    valid_flag = d.get("valid") is True or d.get("validity_reason") == "drain_incomplete"
    if d.get("aborted") or not valid_flag:
        invalid_suffixes.append(f"{SOURCE_IPS[s]}(valid={d.get('validity_reason', '?')},aborted={d.get('aborted')})")

expected = sum(len(suf) for _, suf in ips)
# 覆盖缺口按完整源 IP 去重，避免同一节点同时被零请求和无效判定重复扣除。
uncovered = set(zero_req_suffixes)
uncovered |= {s.split("(")[0] for s in invalid_suffixes}
uncovered &= set(SOURCE_IPS.values())
covered_n = expected - len(uncovered)
coverage_complete = covered_n == expected

# ---- 聚合统计 ----
total_reqs = sum(r.get("total_requests", r.get("requests_completed", 0)) for r in all_results)
total_sent = sum(r.get("requests_sent", 0) for r in all_results)
total_200 = sum(r.get("status_200", r.get("status_2xx", 0)) for r in all_results)
# 错误分类拆开报，不再只给一个模糊的“other”
err_fields = {"errors_connect": 0, "errors_timeout": 0, "errors_read_write": 0,
              "status_3xx": 0, "status_4xx": 0, "status_5xx": 0, "status_other": 0,
              "requests_failed": 0, "requests_aborted_at_stop": 0,
              "requests_inflight": 0, "requests_drained_completed": 0,
              "requests_drained_failed": 0, "requests_drained_non_2xx": 0}
for r in all_results:
    for k in err_fields:
        err_fields[k] += r.get(k, 0)
# total_other 保持旧口径（向下兼容日志抓取），但不重复计数：failed 已含各 errors_*，取保守并集近似
status_err = sum(err_fields[k] for k in ("status_3xx", "status_4xx", "status_5xx", "status_other"))
conn_err = err_fields["errors_connect"] + err_fields["errors_timeout"] + err_fields["errors_read_write"]
total_other = (max(status_err + conn_err, err_fields["requests_failed"])
               + err_fields["requests_drained_failed"] + err_fields["requests_drained_non_2xx"]
               + err_fields["requests_aborted_at_stop"] + err_fields["requests_inflight"])
total_bytes = sum(r.get("total_bytes", int(r.get("throughput_mb_s", 0) * 1024 * 1024 * r.get("duration_s", 1))) for r in all_results)
total_qps = sum(r.get("qps", 0) for r in all_results)
durations = [r.get("duration", r.get("duration_s", 0)) for r in all_results if r.get("duration", r.get("duration_s", 0)) > 0]
avg_duration = sum(durations) / len(durations) if durations else 0

hs_times = [r.get("avg_handshake_ms", r.get("handshake_avg_ms", 0)) for r in all_results if r.get("avg_handshake_ms", r.get("handshake_avg_ms", 0)) > 0]
avg_hs = sum(hs_times) / len(hs_times) if hs_times else 0

# ---- 合并直方图→桶内插值分位数 ----
merged_buckets = [0] * BUCKET_COUNT
merged_count = 0
merged_sum_ns = 0
merged_min_ns = None
merged_max_ns = 0
hist_consistent = bool(all_results)
for r in all_results:
    try:
        buckets, ls = parse_latency_histogram(r)
    except ValueError:
        hist_consistent = False
        break
    for idx, cnt in buckets.items():
        merged_buckets[idx] += cnt
    merged_count += ls["count"]
    merged_sum_ns += ls["sum_ns"]
    merged_min_ns = ls["min_ns"] if merged_min_ns is None else min(merged_min_ns, ls["min_ns"])
    merged_max_ns = max(merged_max_ns, ls["max_ns"])

# 只有全部节点直方图完整且自洽，才能称为合并分位数。
hist_consistent = hist_consistent and merged_count > 0
if hist_consistent:
    agg_mean = merged_sum_ns / merged_count / 1_000_000.0 if merged_count else 0.0
    agg_p50 = merged_percentile(merged_buckets, merged_count, 50.0) / 1_000_000.0
    agg_p90 = merged_percentile(merged_buckets, merged_count, 90.0) / 1_000_000.0
    agg_p99 = merged_percentile(merged_buckets, merged_count, 99.0) / 1_000_000.0
    quantile_mode = "merged_histogram"
else:
    # 回退口径：按各节点 completed 数加权的平均延连（仍不是分位数平均）
    ws = [(r.get("avg_latency_ms", r.get("latency_ms", {}).get("mean", 0)), r.get("requests_completed", 0)) for r in all_results if r.get("requests_completed", 0) > 0]
    tw = sum(w for _, w in ws)
    agg_mean = (sum(v * w for v, w in ws) / tw) if tw else 0.0
    agg_p50 = agg_p90 = agg_p99 = 0.0
    quantile_mode = "weighted_mean_only(分位数不可用：无自洽直方图)"

print(f"{'Source IP':<16} | {'Conns':<6} | {'Sent':<10} | {'Completed':<10} | {'2xx':<10} | {'QPS':<10} | {'Avg Lat':<10} | {'State':<8}")
print("-" * 100)
zero_ips = set(zero_req_suffixes)
invalid_base_ips = {v.split("(")[0] for v in invalid_suffixes}
for r in all_results:
    src = r.get("src_ip", "unknown")
    if src in zero_ips or src in invalid_base_ips:
        continue  # 异常节点只在下方统一呈现，避免重复/双标签
    c = r.get("conns", r.get("connections", 0))
    sent = r.get("requests_sent", 0)
    comp = r.get("requests_completed", 0)
    s200 = r.get("status_200", r.get("status_2xx", 0))
    qps = r.get("qps", 0.0)
    alat = r.get("avg_latency_ms", r.get("latency_ms", {}).get("mean", 0.0))
    is_valid_node = not r.get("aborted") and (r.get("valid") is True or r.get("validity_reason") == "drain_incomplete")
    state = "OK" if sent > 0 and is_valid_node else "INVALID"
    print(f"{src:<16} | {c:<6} | {sent:<10} | {comp:<10} | {s200:<10} | {qps:<10.2f} | {alat:<8.2f}ms | {state:<8}")
for s in zero_req_suffixes:
    print(f"{s:<16} | -      | 0          | 0          | 0          | 0.00       | -          | ZERO_REQ")
for s in invalid_suffixes:
    label = "ABORTED/INVALID" if "(" in s else "PARSE_FAIL"
    print(f"{s:<16} | -      | -          | -          | -          | -          | -          | {label}")

# ---- 零请求分层定位（daemon 侧 QUIC_SRC 探针）----
sent_by_ip = {norm_ip(r.get("src_ip", "")): r.get("requests_sent", 0) for r in all_results}
all_suffixes = [s for _, suf in ips for s in suf]
qs_state = "无探针" if not probe_present else ("探针未刷新" if diag_stale else ("基线失效" if qs_baseline_invalid else "OK"))
print(f"\ndaemon 分层探针（QUIC_SRC）状态: {qs_state}")
# 判据链增量：即使 rows 全空也能回答「首包到底有没有走到 router」。
# 没有这一段，tracked=0 只能说明“没记到”，说不清是链路还是探针本身。
if qs_ladder:
    print("daemon 判据链(本轮增量): " + " ".join(f"{n}={v}" for n, v in zip(LADDER_NAMES, qs_ladder)) +
          (f" ladder_ok={ladder_ok_after}" if ladder_ok_after is not None else ""))
    if len(qs_ladder) != len(LADDER_NAMES):
        print(f"  [!] 判据链长度 {len(qs_ladder)} 与脚本字段名 {len(LADDER_NAMES)} 不符："
              "daemon 二进制与脚本不同版，分环归属不可信")
    la = {n: (qs_ladder[i] if i < len(qs_ladder) else 0) for i, n in enumerate(LADDER_NAMES)}
    initial_seen = la["initial_scid_empty"] + la["initial_scid_nonempty"]
    if la["udp_probe_seen"] == 0:
        print("  [!] 无任何非短头 UDP 包进入 router：断点在判据链上游（链路/RSS/队列/UDP 归属）")
    elif la["long_hdr_parse_null"] == la["udp_probe_seen"]:
        print("  [!] 进入探针的包全部长头解析失败：非 QUIC 长头或 CID 长度/版本越界")
    elif initial_seen == 0:
        print(f"  [!] 到达的长头都不是 Initial（kind_not_initial={la['kind_not_initial']}）：Initial 没走到 router 探针")
    elif la["recorded"] == 0:
        print(f"  [!] Initial 已识别但 recorded=0：v4_src_unavailable={la['v4_src_unavailable']} "
              f"bucket_unavailable={la['bucket_unavailable']}（源 IP 取不到或诊断桶满）")
    elif ladder_ok_after is False:
        print("  [!] 判据链不守恒：有一环没接上出口计数，本轮行级分层结论仅供参考")
if probe_present and not diag_stale and not qs_baseline_invalid:
    print(f"{'Source IP':<16} | {'Init(本轮)':<10} | {'ok':<6} | {'rj':<6} | {'gap':<5} | {'落片直方图':<24} | {'层':<9} | {'客户端':<8}")
    print("-" * 110)
    for s in all_suffixes:
        ip = norm_ip(s)
        d = qs_delta.get(ip, {"i": 0, "ok": 0, "rj": 0, "sh": [], "gap": 0})
        layer, reason = layer_verdict(ip, sent_by_ip.get(ip, 0))
        client = "ZERO_REQ" if ip in zero_ips else ("INVALID" if ip in invalid_base_ips else "OK")
        sh_txt = ",".join(str(v) for v in d["sh"]) if d["sh"] else "-"
        print(f"{ip:<16} | {d['i']:<9} | {d['ok']:<6} | {d['rj']:<6} | {d['gap']:<5} | {sh_txt:<24} | {layer:<9} | {client:<8}")
    for s in zero_req_suffixes:
        layer, reason = layer_verdict(s, 0)
        print(f"  -> {norm_ip(s)} 零请求定位 [{layer}] {reason}")
    mismatch = [norm_ip(s) for s in all_suffixes
                if layer_verdict(s, sent_by_ip.get(norm_ip(s), 0))[0] == "MISMATCH"]
    if mismatch:
        print(f"  [!] 探针与客户端事实矛盾：{','.join(mismatch)}（本轮分层结论不可仅凭探针下定）")
    gap_total = sum(d["gap"] for d in qs_delta.values() if d["gap"] > 0)
    if gap_total > 0:
        print(f"  [!] 探针口径缺口：{gap_total} 个 Initial 未计入 ok+rj（存在未接上终局回写的 return 路径）")
    if not zero_req_suffixes and all(qs_delta.get(SOURCE_IPS[s], {}).get("i", 0) > 0 for s in all_suffixes):
        print("  [*] 六源本轮均有 Initial 入表（无零请求需定位）")

# ---- CID 路由健康度（本轮增量）----
if cid_delta:
    live_txt = f"{cid_live_after[0]}/{cid_live_after[1]}" if cid_live_after else "?"
    print(f"\ndaemon CID 路由(本轮增量): registered={cid_reg_n} overwritten={cid_ov_n} "
          f"覆盖率={cid_ov_pct:.2f}% hits={cid_delta.get('hits', 0)} "
          f"misses={cid_delta.get('misses', 0)} table_full={cid_delta.get('table_full', 0)} entries={live_txt}")
    # 健康形态：随机 56 位尾碰撞几乎不可能，覆盖应计零；registered≈overwritten
    # 则意味着 CID 只在 App 进程内唯一（旧自增计数形态），分层结论会被误归为 APP 侧。
    if cid_reg_n and cid_ov_pct > 1.0:
        print(f"  [!] CID 覆盖率 {cid_ov_pct:.2f}% 偏高：服务端签发的 SCID 跨 App 重复，"
              "1-RTT 会被投给不持有该连接的 App（表现为握手完成后服务端静默）")
    elif cid_delta.get("table_full", 0):
        print(f"  [!] CID 表满丢弃 {cid_delta['table_full']} 次：路由表容量或过期节奏需重新评估")
    # 出向学习链逐环计数（20261107 回归的直接成因）：placement 选了片 X，但客户端
    # Handshake/1-RTT 能否回到 X，全靠“出向长头解出→Dc 反查命中→登记 Ds”这三环。
    # 任何一环断，连接就被拆成“Initial 在 X / 握手在五元组片 S”⇒ 跨片断连、吞吐腰斩。
    _lt = cid_delta.get("learn_tx_hdr", 0)
    _le = cid_delta.get("learn_egress", 0)
    _lmh = cid_delta.get("learn_miss_handshake", 0)
    _lh = cid_delta.get("long_hdr", 0)
    _pn = sum(place_delta) if place_delta else 0
    place_txt = ",".join(str(x) for x in place_delta) if place_delta else "n/a"
    print(f"daemon 入口 placement / 出向学习链(sut={sut_placement}): placement=[{place_txt}] 合计={_pn} "
          f"long_hdr={_lh} learn_tx_hdr={_lt} learn_egress={_le} learn_miss_handshake={_lmh}")
    if sut_placement != "flow_hash":
        if _pn == 0:
            print("  [!] 门控已开但 placement 合计=0：新连接根本没被换片，本轮不能用来判定 placement 效果")
        elif _lt == 0:
            print("  [!] 出向长头一次都没解出（learn_tx_hdr=0）：TX 定位失败，学习链断开——"
                  "此时开 placement 会拆连接，必须先修定位（20261107 回归形态）")
        elif _le < _pn:
            print(f"  [!] 学习回数({_le}) 少于换片数({_pn})：部分新连接的 Ds 没登记，"
                  "握手会落回五元组片（看 learn_miss_handshake 区分“反查 miss”与“无握手 miss”）")
        if _lmh > 0:
            print(f"  [!] learn_miss_handshake={_lmh}：入口直接看到未登记的 Handshake（§4.3 门禁），跨片断连风险仍在")
    elif _pn > 0:
        print("  [!] 门控为 flow_hash 但 placement 非 0：直方图口径与配置不一致（探针或回退路径误计入）")
elif "CID_ROUTE" in snap_after_raw:
    print("\ndaemon CID 路由: 行存在但无可解析计数（daemon 二进制与脚本不同版？）")

# ---- SLA 与覆盖分开判定 ----
sla_ok = (total_other == 0 and total_qps > 0 and not zero_req_suffixes and not invalid_suffixes)
sla_status = "PASS" if sla_ok else "FAIL"
coverage_status = "COMPLETE" if coverage_complete else "INCOMPLETE"

print("=" * 100)
print(f"总聚合 HTTP/3 QPS:         {total_qps:.2f} req/s (口径: {BENCH_CFG['qps_basis']})")
if BENCH_CFG["engine"] == "python_worker":
    print("Python 发压器未验证服务端证书；各连接测量窗口可能不同步。")
print(f"总发送/完成请求:           {total_sent} / {total_reqs}")
print(f"真实 200 OK 成功数:        {total_200} ({total_200/total_reqs*100.0 if total_reqs else 0:.2f}% —— 分母为已完成请求)")
print(f"错误分类: connect={err_fields['errors_connect']} timeout={err_fields['errors_timeout']} rw={err_fields['errors_read_write']} 3xx={err_fields['status_3xx']} 4xx={err_fields['status_4xx']} 5xx={err_fields['status_5xx']} other_status={err_fields['status_other']} failed={err_fields['requests_failed']} aborted={err_fields['requests_aborted_at_stop']} inflight={err_fields['requests_inflight']} drain_completed={err_fields['requests_drained_completed']} drain_failed={err_fields['requests_drained_failed']} drain_non_2xx={err_fields['requests_drained_non_2xx']}")
print(f"平均 TLS 1.3 握手时延:     {avg_hs:.2f} ms")
print(f"合并平均请求时延:         {agg_mean:.2f} ms (口径: {quantile_mode})")
print(f"P50/P90/P99 (合并分布):   {agg_p50:.2f} / {agg_p90:.2f} / {agg_p99:.2f} ms")
print(f"端到端有效传输载荷:         {total_bytes / 1024:.2f} KB ({total_bytes * 8 / avg_duration / 1000.0 if avg_duration else 0:.2f} kbps)")
zero_list = ",".join(zero_req_suffixes) if zero_req_suffixes else "none"
zero_layer_map = "none"
if zero_req_suffixes:
    parts = []
    for s in zero_req_suffixes:
        layer, _ = layer_verdict(s, 0)
        parts.append(f"{norm_ip(s)}:{layer}")
    zero_layer_map = ";".join(parts)
print(f"覆盖判定:                   {coverage_status} ({covered_n}/{expected} 源 IP 有有效流量；零请求节点: {zero_list})")
print(f"SLA 判定:                   {sla_status} (QPS: {total_qps:.2f}, Errors: {total_other})")
print(f"归档目录:                   {archive_dir}")
# 口径登记可回放（20261107）：汇总行里补上 SUT placement 档位与学习链四个关键计数，
# 并同步写盘。否则配对 A/B（同一时间窗口交替两个档位）只能依赖屏幕回滚，跨天
# 事后根本分辨不了“哪个目录是哪个档位、当时学习链是否跑通”（本轮就吃过这个亏）。
_learn_tx_n = cid_delta.get("learn_tx_hdr", 0) if cid_delta else 0
_learn_eg_n = cid_delta.get("learn_egress", 0) if cid_delta else 0
_learn_mh_n = cid_delta.get("learn_miss_handshake", 0) if cid_delta else 0
_place_n = sum(place_delta) if place_delta else 0
metrics_line = (f"__BENCH_METRICS__|qps={total_qps:.2f}|errs={total_other}|sla={sla_status}|coverage={covered_n}/{expected}|zero_req_ips={zero_list}|zero_layer={zero_layer_map}|qdprobe={'yes' if probe_present and not diag_stale else 'no'}|cid_reg={cid_reg_n}|cid_ov={cid_ov_n}|cid_ovpct={cid_ov_pct:.2f}|p50={agg_p50:.2f}ms|p99={agg_p99:.2f}ms|hs={avg_hs:.2f}ms|qmode={quantile_mode}"
                f"|sut_place={sut_placement}|place_n={_place_n}|learn_tx_hdr={_learn_tx_n}|learn_egress={_learn_eg_n}|learn_miss_hs={_learn_mh_n}")
print(metrics_line)
print("=" * 100)
try:
    with open(os.path.join(archive_dir, "metrics.txt"), "w") as f:
        f.write(metrics_line + "\n")
    _agg = {"qps": round(total_qps, 2), "errs": total_other, "sla": sla_status,
            "coverage": f"{covered_n}/{expected}", "p50_ms": round(agg_p50, 2),
            "p99_ms": round(agg_p99, 2), "cid_reg": cid_reg_n, "cid_ov": cid_ov_n,
            "cid_ovpct": round(cid_ov_pct, 2), "sut_placement": sut_placement,
            "place_n": _place_n, "place_hist": place_delta,
            "learn_tx_hdr": _learn_tx_n, "learn_egress": _learn_eg_n,
            "learn_miss_hs": _learn_mh_n, "cfg": BENCH_CFG}
    with open(os.path.join(os.path.dirname(archive_dir), "index.jsonl"), "a") as f:
        f.write(json.dumps({"dir": os.path.basename(archive_dir),
                            "ts": datetime.datetime.now().isoformat(timespec="seconds"),
                            **_agg}) + "\n")
except Exception as e:
    print(f"[!] metrics 归档失败（不影响判定）: {e}")

if not coverage_complete:
    sys.exit(2)
sys.exit(0 if sla_ok else 3)
PYEOF
