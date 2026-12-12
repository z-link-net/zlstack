#!/usr/bin/env bash
# =============================================================================
# clean_artifacts.sh — 回收构建产物占用的磁盘（默认只报告，不删除）
#
# 背景：Debug 构建的 libzlstack.so 约 370MB，zig-out 与 .zig-cache 会累积到
#       十几 GB；历史构建残留的二进制（例如哈希命名的旧产物）不会被
#       zig build 自动清理。
#
# 用法：
#   ./scripts/diag/clean_artifacts.sh                     # 只报告
#   ./scripts/diag/clean_artifacts.sh --apply             # 删除陈旧产物（默认 7 天前）
#   ./scripts/diag/clean_artifacts.sh --apply --keep-days 1
#   ./scripts/diag/clean_artifacts.sh --apply --cache     # 额外删除 .zig-cache
#
# 保留清单只覆盖 zig build 的常规产物；benchmark 二进制仅在显式
# -Dbenchmarks=true 时生成，同样按保留天数判定。删除后重新 zig build 即可恢复。
# =============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
APPLY=0
CLEAN_CACHE=0
KEEP_DAYS=7

usage() {
    sed -n '2,20p' "$0"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --apply) APPLY=1 ;;
        --cache) CLEAN_CACHE=1 ;;
        --keep-days)
            [[ $# -ge 2 ]] || { echo "--keep-days requires a value" >&2; exit 64; }
            KEEP_DAYS="$2"
            shift
            ;;
        --help | -h)
            usage
            exit 0
            ;;
        *)
            echo "unknown option: $1 (see --help)" >&2
            exit 64
            ;;
    esac
    shift
done

[[ "$KEEP_DAYS" =~ ^[0-9]+$ ]] || { echo "--keep-days must be an integer" >&2; exit 64; }

# 常规 zig build 产物名：即使超龄也保留，避免误删正在使用的 daemon/so。
KEEP_NAMES=(zlstackd dpdk_connectivity_check zlstat-bin libzlstack.so)

is_kept() {
    local name="$1" kept
    for kept in "${KEEP_NAMES[@]}"; do
        [[ "$name" == "$kept" ]] && return 0
    done
    return 1
}

echo "== zlstack artifact report =="
du -sh "${ROOT_DIR}/zig-out" "${ROOT_DIR}/.zig-cache" 2>/dev/null || true

stale=()
if [[ -d "${ROOT_DIR}/zig-out" ]]; then
    while IFS= read -r -d '' path; do
        name="$(basename "$path")"
        is_kept "$name" && continue
        stale+=("$path")
    done < <(find "${ROOT_DIR}/zig-out" -type f -mtime "+${KEEP_DAYS}" -print0 2>/dev/null)
fi

if [[ ${#stale[@]} -eq 0 ]]; then
    echo "no stale artifacts older than ${KEEP_DAYS} day(s)."
else
    echo "stale artifacts (> ${KEEP_DAYS} day(s), excluding keep list):"
    du -h "${stale[@]}" 2>/dev/null | sort -h | tail -n 20
fi

if [[ $APPLY -eq 0 ]]; then
    echo "dry-run: pass --apply to delete ${#stale[@]} file(s)."
    if [[ $CLEAN_CACHE -eq 1 ]]; then
        echo "dry-run: .zig-cache would also be removed (next build becomes a full rebuild)."
    fi
    exit 0
fi

for path in "${stale[@]}"; do
    rm -f -- "$path"
done
echo "removed ${#stale[@]} stale artifact(s)."

if [[ $CLEAN_CACHE -eq 1 ]]; then
    rm -rf -- "${ROOT_DIR}/.zig-cache"
    echo "removed .zig-cache (next build becomes a full rebuild)."
fi
