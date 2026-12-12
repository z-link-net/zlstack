#!/usr/bin/env bash
# http_probe.sh — 用户态 HTTP 探测器（绕过内核，验证 AF_XDP 收发）
# 用法：./scripts/joint_debug/http_probe.sh [参数]。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -euo pipefail

if [[ $# -ne 4 ]]; then
    echo "usage: $0 <target-ip> <port> <path> <result-file>" >&2
    exit 2
fi

target_ip=$1
port=$2
path=$3
result_file=$4

mkdir -p "$(dirname -- "$result_file")"

if [[ -n ${APP_RUNTIME_V2_PROBE_HOST:-} ]]; then
    ssh -o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=5 \
        "${APP_RUNTIME_V2_PROBE_HOST}" \
        "curl --fail --silent --show-error --connect-timeout 3 --max-time 10 -o /dev/null -w 'HTTP/%{http_version} %{http_code}\\n' 'http://${target_ip}:${port}${path}'" \
        >"$result_file"
else
    curl --fail-with-body --silent --show-error \
        --connect-timeout 3 --max-time 10 \
        -o /dev/null \
        -w 'HTTP/%{http_version} %{http_code}\n' \
        "http://${target_ip}:${port}${path}" >"$result_file"
fi
