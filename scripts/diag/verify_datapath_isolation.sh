#!/usr/bin/env bash
# =============================================================================
# verify_datapath_isolation.sh — 验证 AF_XDP 数据面 CPU 隔离 / IRQ 亲和性 / RT 优先级
#
# 只读检查，不修改任何系统配置。适用于：
#   - zlstackd 运行在 0-7，zlwebserver 4 个 App 运行在 8-15
#   - cgroup v2 datapath 隔离分区已创建
#
# 用法：
#   ./verify_datapath_isolation.sh
#   EXPECT_APPS=4 APP_RTPRIO=70 DAEMON_RTPRIO=80 ./verify_datapath_isolation.sh
#
# 退出码：0=全部通过（允许 WARN）；1=存在 FAIL。
# =============================================================================
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -uo pipefail

APP_CPUS="${APP_CPUS:-8-15}"
DAEMON_CPUS="${DAEMON_CPUS:-0-7}"
EXPECT_APPS="${EXPECT_APPS:-4}"
APP_RTPRIO="${APP_RTPRIO:-70}"
DAEMON_RTPRIO="${DAEMON_RTPRIO:-80}"
PART_DIR="${PART_DIR:-/sys/fs/cgroup/datapath}"
# 无法迁移的虚拟/遗留 IRQ（本机 2 为级联、31 为虚拟 IRQ），列入后按 WARN 处理
IGNORE_IRQS="${IGNORE_IRQS:-2,31}"

PASS=0
FAIL=0
WARN=0

ok()   { printf '[PASS] %s\n' "$*"; PASS=$((PASS + 1)); }
bad()  { printf '[FAIL] %s\n' "$*"; FAIL=$((FAIL + 1)); }
warn() { printf '[WARN] %s\n' "$*"; WARN=$((WARN + 1)); }

# 解析 CPU 列表并做集合判断：subset / intersect / eq
cpuset_tool() {
    python3 - "$@" <<'PY'
import sys

def parse(s):
    cpus = set()
    for part in s.strip().split(','):
        part = part.strip()
        if not part or part in ('(null)', 'none', '-1'):
            continue
        try:
            if '-' in part:
                a, b = part.split('-', 1)
                cpus.update(range(int(a), int(b) + 1))
            else:
                cpus.add(int(part))
        except ValueError:
            continue
    return cpus

mode = sys.argv[1]
a = parse(sys.argv[2])
b = parse(sys.argv[3]) if len(sys.argv) > 3 else set()

if mode == 'subset':
    sys.exit(0 if a and a <= b else 1)
if mode == 'intersect':
    sys.exit(0 if a & b else 1)
if mode == 'eq':
    sys.exit(0 if a and a == b else 1)
sys.exit(2)
PY
}

aff_of() {
    taskset -pc "$1" 2>/dev/null | sed 's/.*: //'
}

rt_check_pid() {
    local pid="$1" want="$2"
    ps -o cls=,rtprio= -p "$pid" 2>/dev/null | awk -v want="$want" '
        BEGIN { ok = 0 }
        { if ($1 == "FF" && $2 + 0 >= want) ok = 1 }
        END { exit ok ? 0 : 1 }'
}

hexmask_list() {
    python3 -c '
import sys
m = int(sys.argv[1], 16)
print(",".join(str(i) for i in range(64) if (m >> i) & 1))' "$1"
}

echo "=== AF_XDP datapath isolation verification ==="
echo "app_cpus=${APP_CPUS} daemon_cpus=${DAEMON_CPUS} expect_apps=${EXPECT_APPS}"
echo

# ---------------------------------------------------------------------------
# 1. cgroup v2
# ---------------------------------------------------------------------------
if [[ "$(stat -fc %T /sys/fs/cgroup 2>/dev/null)" == "cgroup2fs" ]]; then
    ok "cgroup v2 已挂载"
else
    bad "cgroup 不是 v2（/sys/fs/cgroup 类型不是 cgroup2fs）"
fi

if [[ -d "$PART_DIR" ]]; then
    ok "隔离分区目录存在：$PART_DIR"
else
    bad "隔离分区不存在：$PART_DIR"
fi

if [[ -r "$PART_DIR/cpuset.cpus" ]]; then
    part_cpus="$(cat "$PART_DIR/cpuset.cpus")"
    if cpuset_tool eq "$part_cpus" "$APP_CPUS"; then
        ok "datapath cpuset.cpus=${part_cpus}"
    else
        bad "datapath cpuset.cpus=${part_cpus}，期望 ${APP_CPUS}"
    fi

    part_mode="$(cat "$PART_DIR/cpuset.cpus.partition" 2>/dev/null || true)"
    if [[ "$part_mode" == "isolated" ]]; then
        ok "datapath cpuset.cpus.partition=isolated"
    else
        bad "datapath cpuset.cpus.partition=${part_mode:-<empty>}，期望 isolated"
    fi

    root_eff="$(cat /sys/fs/cgroup/cpuset.cpus.effective 2>/dev/null || true)"
    if [[ -n "$root_eff" ]] && cpuset_tool eq "$root_eff" "$DAEMON_CPUS"; then
        ok "root cpuset.cpus.effective=${root_eff}"
    else
        bad "root cpuset.cpus.effective=${root_eff:-<empty>}，期望 ${DAEMON_CPUS}"
    fi
else
    bad "缺少 $PART_DIR/cpuset.cpus"
fi

# ---------------------------------------------------------------------------
# 2. IRQ 亲和性
# ---------------------------------------------------------------------------
bad_irqs=()
ignored_irqs=()
is_ignored_irq() {
    local irq="$1" item
    IFS=',' read -r -a _ignored <<< "$IGNORE_IRQS"
    for item in "${_ignored[@]}"; do
        [[ "$item" == "$irq" ]] && return 0
    done
    return 1
}

for f in /proc/irq/[0-9]*/smp_affinity_list; do
    [[ -r "$f" ]] || continue
    v="$(cat "$f" 2>/dev/null || true)"
    [[ -n "$v" ]] || continue
    if cpuset_tool intersect "$v" "$APP_CPUS"; then
        irq="$(basename "$(dirname "$f")")"
        if is_ignored_irq "$irq"; then
            ignored_irqs+=("${irq}=${v}")
        else
            bad_irqs+=("${irq}=${v}")
        fi
    fi
done

if ((${#bad_irqs[@]} == 0)); then
    ok "没有可迁移 IRQ 落在 ${APP_CPUS}"
else
    bad "以下 IRQ 落在 ${APP_CPUS}：${bad_irqs[*]:0:8}"
fi
if ((${#ignored_irqs[@]} > 0)); then
    warn "已忽略固定 IRQ（无法迁移）：${ignored_irqs[*]:0:8}"
fi

if [[ -r /proc/irq/default_smp_affinity ]]; then
    def_mask="$(cat /proc/irq/default_smp_affinity)"
    def_cpus="$(hexmask_list "$def_mask")"
    if cpuset_tool subset "$def_cpus" "$DAEMON_CPUS"; then
        ok "default_smp_affinity=${def_mask}（${def_cpus}）"
    else
        bad "default_smp_affinity=${def_mask}（${def_cpus}）超出 ${DAEMON_CPUS}"
    fi
fi

# ---------------------------------------------------------------------------
# 3. RT 节流
# ---------------------------------------------------------------------------
if [[ -r /proc/sys/kernel/sched_rt_runtime_us ]]; then
    rt_runtime="$(cat /proc/sys/kernel/sched_rt_runtime_us)"
    if [[ "$rt_runtime" == "-1" ]]; then
        ok "sched_rt_runtime_us=-1（RT 节流已关闭）"
    else
        warn "sched_rt_runtime_us=${rt_runtime}，忙轮询线程每秒可能被让出"
    fi
fi

# ---------------------------------------------------------------------------
# 4. zlstackd
# ---------------------------------------------------------------------------
dpid="$(pgrep -x zlstackd 2>/dev/null | head -1 || true)"
if [[ -z "$dpid" ]]; then
    bad "zlstackd 未运行"
else
    ok "zlstackd 运行中 pid=${dpid}"

    daff="$(aff_of "$dpid")"
    if cpuset_tool subset "$daff" "$DAEMON_CPUS"; then
        ok "zlstackd 亲和性=${daff}"
    else
        bad "zlstackd 亲和性=${daff}，期望 ⊆ ${DAEMON_CPUS}"
    fi

    if rt_check_pid "$dpid" "$DAEMON_RTPRIO"; then
        ok "zlstackd 主线程 SCHED_FIFO rtprio>=${DAEMON_RTPRIO}"
    else
        bad "zlstackd 主线程非 SCHED_FIFO ${DAEMON_RTPRIO}+"
    fi

    dcg="$(awk -F: '{print $3}' "/proc/$dpid/cgroup" 2>/dev/null || true)"
    if [[ "$dcg" == */datapath ]]; then
        warn "zlstackd 位于 datapath cgroup（通常应留在 root/0-7）"
    else
        ok "zlstackd cgroup=${dcg:-<unknown>}"
    fi
fi

# ---------------------------------------------------------------------------
# 5. zlwebserver Apps
# ---------------------------------------------------------------------------
mapfile -t app_pids < <(pgrep -x zlwebserver 2>/dev/null || true)
if ((${#app_pids[@]} < EXPECT_APPS)); then
    bad "zlwebserver 进程数=${#app_pids[@]}，期望 >= ${EXPECT_APPS}"
    part_mode="$(cat "$PART_DIR/cpuset.cpus.partition" 2>/dev/null || true)"
    if [[ "$part_mode" == "isolated" ]]; then
        warn "隔离分区已生效时，App 必须在启动前进入 datapath cgroup；若先启动再 taskset 到 8-15，会因 root 仅允许 0-7 而启动失败"
    fi
else
    ok "zlwebserver 进程数=${#app_pids[@]}"
fi

for pid in "${app_pids[@]}"; do
    aff="$(aff_of "$pid")"
    if cpuset_tool subset "$aff" "$APP_CPUS"; then
        ok "app pid=${pid} 亲和性=${aff}"
    else
        bad "app pid=${pid} 亲和性=${aff}，期望 ⊆ ${APP_CPUS}"
    fi

    if rt_check_pid "$pid" "$APP_RTPRIO"; then
        ok "app pid=${pid} 主线程 SCHED_FIFO rtprio>=${APP_RTPRIO}"
    else
        bad "app pid=${pid} 主线程非 SCHED_FIFO ${APP_RTPRIO}+"
    fi

    cg="$(awk -F: '{print $3}' "/proc/$pid/cgroup" 2>/dev/null || true)"
    if [[ "$cg" == */datapath ]]; then
        ok "app pid=${pid} 位于 cgroup datapath"
    else
        bad "app pid=${pid} cgroup=${cg:-<unknown>}，期望 /datapath"
    fi

    nonrt="$(ps -L -o cls=,rtprio= -p "$pid" 2>/dev/null | awk -v want="$APP_RTPRIO" '$1 != "FF" || $2 + 0 < want { n++ } END { print n + 0 }')"
    if [[ "$nonrt" != "0" ]]; then
        warn "app pid=${pid} 有 ${nonrt} 个线程不是 SCHED_FIFO ${APP_RTPRIO}+"
    fi
done

# ---------------------------------------------------------------------------
# 6. 可选：tickless / hugepages / systemd
# ---------------------------------------------------------------------------
if [[ -r /sys/devices/system/cpu/nohz_full ]]; then
    nohz="$(cat /sys/devices/system/cpu/nohz_full)"
    if [[ -n "$nohz" && "$nohz" != "(null)" ]] && cpuset_tool subset "$nohz" "$APP_CPUS"; then
        ok "nohz_full=${nohz}"
    else
        warn "nohz_full 未覆盖 ${APP_CPUS}（可选，需启动参数）"
    fi
fi

if [[ -r /proc/cmdline ]] && grep -q 'rcu_nocbs=' /proc/cmdline; then
    ok "rcu_nocbs 已配置：$(tr ' ' '\n' < /proc/cmdline | grep '^rcu_nocbs=')"
else
    warn "rcu_nocbs 未配置（可选，需启动参数）"
fi

if [[ -r /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages ]]; then
    hp="$(cat /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages)"
    if ((hp >= 1024)); then
        ok "2M hugepages=${hp}"
    else
        warn "2M hugepages=${hp} (<1024)"
    fi
fi

for unit in zlstack-cpuset-init zlstack-afxdp zlstack-rt-tuning; do
    if [[ -f "/etc/systemd/system/${unit}.service" ]]; then
        if systemctl is-enabled --quiet "$unit.service" 2>/dev/null; then
            ok "systemd ${unit} 已 enable"
        else
            warn "systemd ${unit} 未 enable"
        fi
        if systemctl is-active --quiet "$unit.service" 2>/dev/null; then
            ok "systemd ${unit} 处于 active"
        else
            warn "systemd ${unit} 非 active"
        fi
    else
        warn "未安装 /etc/systemd/system/${unit}.service"
    fi
done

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
