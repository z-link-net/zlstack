#!/usr/bin/env bash
# test_start_guard.sh — start_af_xdp.sh 启动 guard 的离线自测（stub pgrep/ip/pkill）
#
# 用法：./scripts/ops/test_start_guard.sh    # 无参数；FAIL>0 则退出非零
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
python3 - <<'PY'
import os
from pathlib import Path
import subprocess

lines = Path("scripts/ops/start_af_xdp.sh").read_text().splitlines()
assignments = [line.strip() for line in lines if '"ZLWEBSERVER_ENABLE_HTTP3=' in line]
assert len(assignments) == 1, "H3 app environment wiring missing or duplicated"
for value in (None, "false", "true", "0"):
    env = dict(os.environ)
    env.pop("ZLWEBSERVER_ENABLE_HTTP3", None)
    if value is not None:
        env["ZLWEBSERVER_ENABLE_HTTP3"] = value
    result = subprocess.run(["bash", "-c", 'printf "%s" ' + assignments[0]],
                            env=env, check=True, capture_output=True, text=True)
    assert result.stdout == "ZLWEBSERVER_ENABLE_HTTP3=" + (value or "true"), result.stdout
print("PASS start_af_xdp H3 explicit override and unchanged default")
PY
work=$(mktemp -d /tmp/zlstack-guard.XXXXXX)
trap '/bin/rm -rf "$work"' EXIT
mkdir "$work/bin"
cat > "$work/bin/pgrep" <<'MOCK'
#!/bin/bash
case "$PROBE_CASE:$2" in
 daemon:zlstackd|app:zlwebserver) exit 0 ;;
 error:zlstackd) exit 2 ;;
 *) exit 1 ;;
esac
MOCK
cat > "$work/bin/ip" <<'MOCK'
#!/bin/bash
printf 'ip\n' >> "$SIDE_EFFECTS"
exit 99
MOCK
cat > "$work/bin/pkill" <<'MOCK'
#!/bin/bash
printf 'pkill\n' >> "$SIDE_EFFECTS"
exit 99
MOCK
cat > "$work/bin/sleep" <<'MOCK'
#!/bin/bash
exit 0
MOCK
for name in rm iptables; do
 cat > "$work/bin/$name" <<'MOCK'
#!/bin/bash
printf '%s\n' "${0##*/}" >> "$SIDE_EFFECTS"
exit 99
MOCK
done
chmod +x "$work/bin/pgrep" "$work/bin/ip" "$work/bin/pkill" "$work/bin/sleep" "$work/bin/rm" "$work/bin/iptables"
export PATH="$work/bin:$PATH" SIDE_EFFECTS="$work/effects"
for item in 'start_af_xdp.sh daemon' 'start_af_xdp.sh error' 'start_dpdk.sh daemon' 'start_dpdk.sh app' 'start_dpdk.sh error'; do
 read -r script scenario <<< "$item"
 /bin/rm -f "$SIDE_EFFECTS"
 export PROBE_CASE="$scenario"
 if bash "scripts/$script" start > "$work/out" 2>&1; then
  echo "unexpected success: $item"; exit 1
 fi
 if [[ -e "$SIDE_EFFECTS" ]]; then
  echo "unexpected network/process action: $item"; exit 1
 fi
 printf 'PASS %s %s\n' "$script" "$scenario"
done

/bin/rm -f "$SIDE_EFFECTS"
export PROBE_CASE=none
if bash scripts/ops/start_dpdk.sh start > "$work/out" 2>&1; then
 echo 'unexpected success with injected ip failure'; exit 1
fi
if grep -q '^pkill$' "$SIDE_EFFECTS"; then
 echo 'DPDK start attempted global process cleanup'; exit 1
fi
if ! grep -q '^ip$' "$SIDE_EFFECTS"; then
 echo 'DPDK start did not reach the injected network failure'; exit 1
fi
echo 'PASS start_dpdk.sh no implicit stop'

for item in 'start_af_xdp.sh daemon' 'start_af_xdp.sh app' 'start_af_xdp.sh error' 'start_dpdk.sh daemon' 'start_dpdk.sh app' 'start_dpdk.sh error'; do
 read -r script scenario <<< "$item"
 /bin/rm -f "$SIDE_EFFECTS"
 export PROBE_CASE="$scenario"
 if bash "scripts/$script" stop > "$work/out" 2>&1; then
  echo "unexpected stop success: $item"; exit 1
 fi
 if grep -Eq '^(ip|iptables|rm)$' "$SIDE_EFFECTS"; then
  echo "unexpected resource cleanup after failed stop: $item"; exit 1
 fi
 printf 'PASS %s stop %s
' "$script" "$scenario"
done
