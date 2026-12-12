#!/usr/bin/env bash
# =============================================================================
# verify_cgroup_launch.sh — 验证 zlwebserver 是否在 cgroup 隔离分区内启动
#
# 针对 start_af_xdp.sh 的“先入 datapath cgroup，再 taskset 8-15”改动：
#   - 默认只检查当前运行中的 App（不做任何修改）
#   - --setup      创建/复用 /sys/fs/cgroup/datapath isolated 分区
#   - --restart    调用 start_af_xdp.sh restart 4 重启 App
#   - --cleanup    检查结束后停止 App 并移除 datapath 分区
#
# 用法：
#   ./verify_cgroup_launch.sh
#   ./verify_cgroup_launch.sh --setup --restart
#   ./verify_cgroup_launch.sh --setup --restart --cleanup
#
# 退出码：0=全部通过；1=存在 FAIL。
# =============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZLSTACK_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
PART_DIR="/sys/fs/cgroup/datapath"
APP_CPUS="8-15"
EXPECT_APPS="${EXPECT_APPS:-4}"
SETUP=0
RESTART=0
CLEANUP=0

PASS=0
FAIL=0
WARN=0
ok()   { printf '[PASS] %s\n' "$*"; PASS=$((PASS + 1)); }
bad()  { printf '[FAIL] %s\n' "$*"; FAIL=$((FAIL + 1)); }
warn() { printf '[WARN] %s\n' "$*"; WARN=$((WARN + 1)); }

usage() {
    sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --setup) SETUP=1; shift ;;
        --restart) RESTART=1; shift ;;
        --cleanup) CLEANUP=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage; exit 2 ;;
    esac
done

[[ "$(id -u)" -eq 0 ]] || { echo "需要 root 执行" >&2; exit 2; }

cleanup() {
    cd "$ZLSTACK_ROOT" || return 0
    ./scripts/ops/start_af_xdp.sh stop >/dev/null 2>&1 || true
    ./scripts/ops/start_af_xdp.sh start 1 >/dev/null 2>&1 || true
    sleep 3
    pkill -TERM -x zlwebserver 2>/dev/null || true
    sleep 1
    echo "member" > "$PART_DIR/cpuset.cpus.partition" 2>/dev/null || true
    rmdir "$PART_DIR" 2>/dev/null || true
    echo "-cpuset" > /sys/fs/cgroup/cgroup.subtree_control 2>/dev/null || true
}

if ((CLEANUP)); then
    trap cleanup EXIT
fi

setup_partition() {
    if [[ -r "$PART_DIR/cpuset.cpus.partition" && "$(cat "$PART_DIR/cpuset.cpus.partition")" == "isolated" ]]; then
        ok "复用已有 isolated 分区：$PART_DIR"
        return 0
    fi
    echo "+cpuset" > /sys/fs/cgroup/cgroup.subtree_control
    mkdir -p "$PART_DIR"
    echo "$APP_CPUS" > "$PART_DIR/cpuset.cpus"
    echo "1" > "$PART_DIR/cpuset.mems"
    echo "$APP_CPUS" > "$PART_DIR/cpuset.cpus.exclusive" 2>/dev/null || true
    echo "isolated" > "$PART_DIR/cpuset.cpus.partition"
    if [[ "$(cat "$PART_DIR/cpuset.cpus.partition")" == "isolated" ]]; then
        ok "创建 isolated 分区：$PART_DIR（${APP_CPUS}）"
    else
        bad "创建 isolated 分区失败"
        return 1
    fi
}

restart_apps() {
    cd "$ZLSTACK_ROOT" || return 1
    ./scripts/ops/start_af_xdp.sh restart "$EXPECT_APPS" >/tmp/verify_cgroup_launch_start.log 2>&1
    local i
    for i in $(seq 1 20); do
        [[ "$(pgrep -c -x zlwebserver 2>/dev/null || true)" -ge "$EXPECT_APPS" ]] && return 0
        sleep 1
    done
    bad "App 未在 20s 内达到 ${EXPECT_APPS} 个，参见 /tmp/verify_cgroup_launch_start.log"
    return 1
}

# ---------------------------------------------------------------------------
# 准备
# ---------------------------------------------------------------------------
if ((SETUP)); then
    setup_partition || exit 1
fi
if ((RESTART)); then
    restart_apps || exit 1
fi

echo "=== cgroup launch verification ==="
echo "partition=${PART_DIR} app_cpus=${APP_CPUS} expect_apps=${EXPECT_APPS}"
echo

# ---------------------------------------------------------------------------
# 分区状态
# ---------------------------------------------------------------------------
part_mode="$(cat "$PART_DIR/cpuset.cpus.partition" 2>/dev/null || true)"
if [[ "$part_mode" == "isolated" ]]; then
    ok "datapath cpuset.cpus.partition=isolated"
else
    bad "datapath cpuset.cpus.partition=${part_mode:-<missing>}"
fi

root_eff="$(cat /sys/fs/cgroup/cpuset.cpus.effective 2>/dev/null || true)"
if [[ "$root_eff" == "0-7" ]]; then
    ok "root cpuset.cpus.effective=0-7"
else
    bad "root cpuset.cpus.effective=${root_eff:-<empty>}，期望 0-7"
fi

# ---------------------------------------------------------------------------
# App 检查
# ---------------------------------------------------------------------------
mapfile -t app_pids < <(pgrep -x zlwebserver 2>/dev/null || true)
if ((${#app_pids[@]} == EXPECT_APPS)); then
    ok "zlwebserver 进程数=${#app_pids[@]}"
else
    bad "zlwebserver 进程数=${#app_pids[@]}，期望 ${EXPECT_APPS}"
fi

records=()
for pid in "${app_pids[@]}"; do
    aff="$(taskset -pc "$pid" 2>/dev/null | sed 's/.*: //')"
    cg="$(awk -F: '{print $3}' "/proc/$pid/cgroup" 2>/dev/null || true)"

    if [[ "$cg" == "/datapath" ]]; then
        ok "pid=${pid} cgroup=/datapath"
    else
        bad "pid=${pid} cgroup=${cg:-<unknown>}，启动未进入 datapath"
    fi

    records+=("${pid}|${aff}|${cg}")
done

# 亲和性覆盖检查：4 个 App 的 CPU 集合应互不重叠且并集为 8-15
if ((${#records[@]} > 0)); then
    printf '%s\n' "${records[@]}" > /tmp/verify_cgroup_launch_records.txt
    python3 - /tmp/verify_cgroup_launch_records.txt <<'PY'
import sys

def parse(s):
    cpus = set()
    for part in s.strip().split(','):
        if not part:
            continue
        if '-' in part:
            a, b = part.split('-', 1)
            cpus.update(range(int(a), int(b) + 1))
        else:
            cpus.add(int(part))
    return cpus

records = []
for line in open(sys.argv[1]):
    line = line.strip()
    if not line:
        continue
    pid, aff, cg = line.split('|')
    records.append((pid, parse(aff), cg))

allowed = set(range(8, 16))
seen = set()
ok = True
for pid, cpus, cg in records:
    if not cpus or not cpus <= allowed:
        print(f'[FAIL] pid={pid} 亲和性={sorted(cpus)} 超出 8-15')
        ok = False
    if cpus & seen:
        print(f'[FAIL] pid={pid} 亲和性与其他 App 重叠：{sorted(cpus)}')
        ok = False
    seen |= cpus

if seen != allowed:
    print(f'[FAIL] App CPU 并集={sorted(seen)}，未覆盖 8-15')
    ok = False
else:
    print('[PASS] 4 个 App 亲和性互不重叠且覆盖 8-15')

sys.exit(0 if ok else 1)
PY
    if [[ $? -eq 0 ]]; then PASS=$((PASS + 1)); else FAIL=$((FAIL + 1)); fi
fi

# daemon 不应被误放入 datapath
dpid="$(pgrep -x zlstackd 2>/dev/null | head -1 || true)"
if [[ -n "$dpid" ]]; then
    dcg="$(awk -F: '{print $3}' "/proc/$dpid/cgroup" 2>/dev/null || true)"
    if [[ "$dcg" == "/datapath" ]]; then
        bad "zlstackd 被误放入 /datapath"
    else
        ok "zlstackd 未进入 /datapath"
    fi
else
    warn "zlstackd 未运行"
fi

# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------
echo
echo "==================== SUMMARY ===================="
echo "PASS=${PASS} FAIL=${FAIL} WARN=${WARN}"
if ((FAIL > 0)); then
    echo "[RESULT] FAIL"
    exit 1
fi
echo "[RESULT] PASS"
exit 0
