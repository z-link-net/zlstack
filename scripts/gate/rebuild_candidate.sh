#!/usr/bin/env bash
# =============================================================================
# rebuild_candidate.sh — 候选独立重建脚本：在干净空目录不复用旧 cache 独立构建
#
# 用法：
#   ./scripts/gate/rebuild_candidate.sh <archive_dir> [output_dir]
#
# 严禁复用任何已有 .zig-cache 或 zig-out。任一编译或校验失败立即非零退出。
# =============================================================================
set -Eeuo pipefail

if [[ $# -lt 1 || "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    echo "Usage: $0 <archive_dir> [output_dir]" >&2
    exit 1
fi

ARCHIVE_DIR="$(cd "$1" && pwd)"
OUT_DIR="${2:-}"
[[ -n "$OUT_DIR" ]] && mkdir -p "$OUT_DIR"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZLSTACK_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
WORKSPACE_ROOT="$(cd "$ZLSTACK_ROOT/.." && pwd)"

echo "=== [REBUILD] Rebuilding candidate from $ARCHIVE_DIR ==="

# 1. 校验归档清单完整性
if [[ ! -f "$ARCHIVE_DIR/manifest.sha256" ]]; then
    echo "ERROR: Missing manifest.sha256 in $ARCHIVE_DIR" >&2
    exit 1
fi
(
    cd "$ARCHIVE_DIR"
    sha256sum -c "manifest.sha256" >/dev/null 2>&1 || {
        echo "ERROR: manifest.sha256 integrity verification failed" >&2
        exit 1
    }
)
echo "[✓] Archive integrity verified"

# 2. 创建空临时重建目录
REBUILD_ROOT="$(mktemp -d /tmp/zl_rebuild_candidate_XXXXXX)"
cleanup() {
    local rc=$?
    if [[ "${KEEP_REBUILD_DIR:-0}" != "1" ]]; then
        rm -rf "$REBUILD_ROOT"
    else
        echo "[INFO] Kept rebuild root at $REBUILD_ROOT"
    fi
    exit "$rc"
}
trap cleanup EXIT INT TERM

# 3. 恢复九仓及根构建文件
REPOS=(zlstack-abi zlink zlcore zlquic zlstack zlstack-sdk zlwebserver zlbench zlstack-cli)
for repo in "${REPOS[@]}"; do
    bundle_file="$ARCHIVE_DIR/bundles/$repo.bundle"
    if [[ ! -f "$bundle_file" ]]; then
        echo "ERROR: Missing bundle: $bundle_file" >&2
        exit 1
    fi
    git clone --quiet "$bundle_file" "$REBUILD_ROOT/$repo"
    patch_file="$ARCHIVE_DIR/patches/$repo.patch"
    if [[ -s "$patch_file" ]]; then
        patch -p1 -d "$REBUILD_ROOT/$repo" < "$patch_file" >/dev/null 2>&1 || {
            echo "ERROR: Failed to apply patch for $repo" >&2
            exit 1
        }
    fi
    if [[ -d "$ARCHIVE_DIR/untracked/$repo" ]]; then
        cp -rp "$ARCHIVE_DIR/untracked/$repo"/* "$REBUILD_ROOT/$repo/" 2>/dev/null || true
    fi
done

# 复制根文件
if [[ -d "$ARCHIVE_DIR/root_files" ]]; then
    cp -rp "$ARCHIVE_DIR/root_files"/* "$REBUILD_ROOT/"
fi

# 断言：干净重建目录绝对不能含有 .zig-cache 或 zig-out
leaked_caches="$(find "$REBUILD_ROOT" -type d \( -name ".zig-cache" -o -name "zig-out" \) | head -n 5)"
if [[ -n "$leaked_caches" ]]; then
    echo "ERROR: Detected stale build cache in clean rebuild root:" >&2
    echo "$leaked_caches" >&2
    exit 1
fi
echo "[✓] Clean isolated workspace established (0 cache reuse)"

# 4. 解析构建参数
OPTIMIZE="Debug"
if [[ -f "$ARCHIVE_DIR/env/build_config.txt" ]]; then
    parsed_opt="$(grep '^OPTIMIZE=' "$ARCHIVE_DIR/env/build_config.txt" | cut -d= -f2 || true)"
    [[ -n "$parsed_opt" ]] && OPTIMIZE="$parsed_opt"
fi

# 5. 编译 BPF
echo "=== Building BPF: xdp_af_xdp.o ==="
mkdir -p "$REBUILD_ROOT/zlstack/bpf/xdp_af_xdp"
clang -O2 -g -target bpf -D__TARGET_ARCH_x86 \
    -c "$REBUILD_ROOT/zlstack/bpf/xdp_af_xdp/xdp_af_xdp.c" \
    -o "$REBUILD_ROOT/zlstack/bpf/xdp_af_xdp/xdp_af_xdp.o"

# 6. 依次构建各个组件
echo "=== Building zlstack (-Dbackend=af_xdp -Doptimize=$OPTIMIZE) ==="
(cd "$REBUILD_ROOT/zlstack" && zig build -Dbackend=af_xdp -Doptimize="$OPTIMIZE")

echo "=== Building zlstack-sdk (-Doptimize=$OPTIMIZE) ==="
(cd "$REBUILD_ROOT/zlstack-sdk" && zig build -Doptimize="$OPTIMIZE")

echo "=== Building zlwebserver (-Denable-zlstack=true -Dhttp3=true -Dhttp2=true -Doptimize=$OPTIMIZE) ==="
(cd "$REBUILD_ROOT/zlwebserver" && zig build -Denable-zlstack=true -Dhttp3=true -Dhttp2=true -Doptimize="$OPTIMIZE")

echo "=== Building zlbench (-Doptimize=$OPTIMIZE) ==="
(cd "$REBUILD_ROOT/zlbench" && zig build -Doptimize="$OPTIMIZE")

echo "=== Building zlstack-cli (-Doptimize=$OPTIMIZE) ==="
(cd "$REBUILD_ROOT/zlstack-cli" && zig build -Doptimize="$OPTIMIZE")

# 7. 检验产物存在性并计算哈希
REQUIRED_ARTIFACTS=(
    "zlstack/zig-out/bin/zlstackd"
    "zlstack/zig-out/lib/libzlstack.so"
    "zlstack-sdk/zig-out/lib/libzlstack_sdk.so"
    "zlwebserver/zig-out/bin/zlwebserver"
    "zlwebserver/zig-out/bin/verify_proxy_dns"
    "zlbench/zig-out/bin/zlbench"
    "zlstack-cli/zig-out/bin/zlstack-cli"
    "zlstack/bpf/xdp_af_xdp/xdp_af_xdp.o"
)

REBUILT_HASHES="$REBUILD_ROOT/rebuilt_hashes.txt"
: > "$REBUILT_HASHES"

for rel_path in "${REQUIRED_ARTIFACTS[@]}"; do
    full_path="$REBUILD_ROOT/$rel_path"
    if [[ ! -f "$full_path" ]]; then
        echo "ERROR: Rebuilt artifact missing: $rel_path" >&2
        exit 1
    fi
    sha256sum "$full_path" | sed "s|$REBUILD_ROOT/||" >> "$REBUILT_HASHES"
done

echo "[✓] All 8 rebuilt artifacts exist"

# 8. 与参考基线比对并分析规范化差异
COMPARISON_REPORT="$REBUILD_ROOT/rebuild_comparison.txt"
: > "$COMPARISON_REPORT"

echo "=== Artifact Comparison against Archived Reference ===" >> "$COMPARISON_REPORT"
has_unexplained_diff=0

while IFS=' ' read -r ref_hash ref_path; do
    [[ -z "$ref_hash" || -z "$ref_path" ]] && continue
    ref_full="$ARCHIVE_DIR/reference_artifacts/$ref_path"
    new_full="$REBUILD_ROOT/$ref_path"
    if ! "$SCRIPT_DIR/compare_artifact.sh" "$ref_full" "$new_full" "$ref_path" >> "$COMPARISON_REPORT"; then
        has_unexplained_diff=1
    fi
done < "$ARCHIVE_DIR/source_reference_hashes.txt"

cat "$COMPARISON_REPORT"

# 9. 导出结果至 output_dir（若提供）
if [[ -n "$OUT_DIR" ]]; then
    cp "$REBUILT_HASHES" "$OUT_DIR/rebuilt_hashes.txt"
    cp "$COMPARISON_REPORT" "$OUT_DIR/rebuild_comparison.txt"
    mkdir -p "$OUT_DIR/bin" "$OUT_DIR/lib" "$OUT_DIR/bpf"
    cp "$REBUILD_ROOT/zlstack/zig-out/bin/zlstackd" "$OUT_DIR/bin/"
    cp "$REBUILD_ROOT/zlwebserver/zig-out/bin/zlwebserver" "$OUT_DIR/bin/"
    cp "$REBUILD_ROOT/zlwebserver/zig-out/bin/verify_proxy_dns" "$OUT_DIR/bin/"
    cp "$REBUILD_ROOT/zlbench/zig-out/bin/zlbench" "$OUT_DIR/bin/"
    cp "$REBUILD_ROOT/zlstack-cli/zig-out/bin/zlstack-cli" "$OUT_DIR/bin/"
    cp "$REBUILD_ROOT/zlstack/zig-out/lib/libzlstack.so" "$OUT_DIR/lib/"
    cp "$REBUILD_ROOT/zlstack-sdk/zig-out/lib/libzlstack_sdk.so" "$OUT_DIR/lib/"
    cp "$REBUILD_ROOT/zlstack/bpf/xdp_af_xdp/xdp_af_xdp.o" "$OUT_DIR/bpf/"
fi

if (( has_unexplained_diff != 0 )); then
    echo "ERROR: Candidate rebuild verification failed due to unexplained or functional diffs" >&2
    echo "REBUILD_CANDIDATE_RESULT=FAIL"
    exit 1
fi

echo "REBUILD_CANDIDATE_RESULT=PASS"
