#!/usr/bin/env bash
# =============================================================================
# archive_candidate.sh — 候选归档脚本：完整归档九仓源码、补丁、未跟踪构建输入、编译器元数据与配置
#
# 用法：
#   ./scripts/gate/archive_candidate.sh [output_dir]
#
# 任何步骤失败（git 抽取、diff 生成、哈希计算）均 fail-closed 退出非零。
# =============================================================================
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZLSTACK_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
WORKSPACE_ROOT="$(cd "$ZLSTACK_ROOT/.." && pwd)"

ARCHIVE_DIR="${1:-/tmp/candidate_archive_$(date -u +%Y%m%dT%H%M%SZ)_$$}"
mkdir -p "$ARCHIVE_DIR/bundles" "$ARCHIVE_DIR/patches" "$ARCHIVE_DIR/status" "$ARCHIVE_DIR/untracked" "$ARCHIVE_DIR/root_files" "$ARCHIVE_DIR/env"

echo "=== [ARCHIVE] Archiving candidate into $ARCHIVE_DIR ==="

# 1. 记录环境元数据
{
    printf 'zig_version=%s\n' "$(zig version 2>&1 || true)"
    printf 'gcc_version=%s\n' "$(gcc --version 2>&1 | head -n 1 || true)"
    printf 'clang_version=%s\n' "$(clang --version 2>&1 | head -n 1 || true)"
    printf 'bpftool_version=%s\n' "$(bpftool version 2>&1 | head -n 1 || true)"
    printf 'uname=%s\n' "$(uname -a)"
    printf 'archived_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} > "$ARCHIVE_DIR/env/environment.txt"

# 2. 记录构建配置与命令
{
    printf 'OPTIMIZE=%s\n' "${ZLSTACK_OPTIMIZE:-Debug}"
    printf 'BACKEND=%s\n' "af_xdp"
    printf 'BPF_ARCH=%s\n' "x86"
} > "$ARCHIVE_DIR/env/build_config.txt"

{
    echo "clang -O2 -g -target bpf -D__TARGET_ARCH_x86 -c zlstack/bpf/xdp_af_xdp/xdp_af_xdp.c -o zlstack/bpf/xdp_af_xdp/xdp_af_xdp.o"
    echo "cd zlstack && zig build -Dbackend=af_xdp -Doptimize=\${OPTIMIZE}"
    echo "cd zlstack-sdk && zig build -Doptimize=\${OPTIMIZE}"
    echo "cd zlwebserver && zig build -Denable-zlstack=true -Dhttp3=true -Dhttp2=true -Doptimize=\${OPTIMIZE}"
    echo "cd zlbench && zig build -Doptimize=\${OPTIMIZE}"
    echo "cd zlstack-cli && zig build -Doptimize=\${OPTIMIZE}"
} > "$ARCHIVE_DIR/env/build_commands.txt"

# 3. 归档九仓
REPOS=(zlstack-abi zlink zlcore zlquic zlstack zlstack-sdk zlwebserver zlbench zlstack-cli)
: > "$ARCHIVE_DIR/git-heads.txt"

for repo in "${REPOS[@]}"; do
    repo_path="$WORKSPACE_ROOT/$repo"
    if [[ ! -d "$repo_path/.git" ]]; then
        echo "ERROR: Repo missing .git: $repo_path" >&2
        exit 1
    fi
    head_sha="$(git -C "$repo_path" rev-parse HEAD)"
    printf '%s %s\n' "$repo" "$head_sha" >> "$ARCHIVE_DIR/git-heads.txt"

    # git bundle 归档 HEAD
    git -C "$repo_path" bundle create "$ARCHIVE_DIR/bundles/$repo.bundle" HEAD >/dev/null 2>&1 || {
        echo "ERROR: Failed to bundle $repo" >&2
        exit 1
    }

    # 导出 tracked diff
    git -C "$repo_path" diff HEAD > "$ARCHIVE_DIR/patches/$repo.patch"

    # 导出 git status
    git -C "$repo_path" status --porcelain > "$ARCHIVE_DIR/status/$repo-status.txt"

    # 抽取未跟踪文件（排除 .zig-cache 与 zig-out）
    mkdir -p "$ARCHIVE_DIR/untracked/$repo"
    while IFS= read -r f; do
        [[ -z "$f" ]] && continue
        [[ "$f" == .zig-cache* || "$f" == zig-out* ]] && continue
        src_f="$repo_path/$f"
        if [[ -f "$src_f" ]]; then
            dst_f="$ARCHIVE_DIR/untracked/$repo/$f"
            mkdir -p "$(dirname "$dst_f")"
            cp -p "$src_f" "$dst_f"
        fi
    done < <(git -C "$repo_path" ls-files --others --exclude-standard)
done

# 4. 归档根构建文件
ROOT_FILES=(build.zig build.zig.zon build_options_test.zig)
for rf in "${ROOT_FILES[@]}"; do
    if [[ -f "$WORKSPACE_ROOT/$rf" ]]; then
        cp -p "$WORKSPACE_ROOT/$rf" "$ARCHIVE_DIR/root_files/$rf"
    fi
done
if [[ -d "$WORKSPACE_ROOT/scripts" ]]; then
    cp -rp "$WORKSPACE_ROOT/scripts" "$ARCHIVE_DIR/root_files/"
fi
if [[ -d "$WORKSPACE_ROOT/docs" ]]; then
    cp -rp "$WORKSPACE_ROOT/docs" "$ARCHIVE_DIR/root_files/"
fi

# 5. 归档实际参考产物并记录哈希（作为参考基线，缺必需产物立即 fail-closed）
mkdir -p "$ARCHIVE_DIR/reference_artifacts"
: > "$ARCHIVE_DIR/source_reference_hashes.txt"
ARTIFACTS=(
    "zlstack/zig-out/bin/zlstackd"
    "zlstack/zig-out/lib/libzlstack.so"
    "zlstack-sdk/zig-out/lib/libzlstack_sdk.so"
    "zlwebserver/zig-out/bin/zlwebserver"
    "zlwebserver/zig-out/bin/verify_proxy_dns"
    "zlbench/zig-out/bin/zlbench"
    "zlstack-cli/zig-out/bin/zlstack-cli"
    "zlstack/bpf/xdp_af_xdp/xdp_af_xdp.o"
)
for art in "${ARTIFACTS[@]}"; do
    art_path="$WORKSPACE_ROOT/$art"
    if [[ ! -f "$art_path" ]]; then
        echo "ERROR: Required candidate artifact missing from workspace: $art" >&2
        exit 1
    fi
    dst_path="$ARCHIVE_DIR/reference_artifacts/$art"
    mkdir -p "$(dirname "$dst_path")"
    cp -p "$art_path" "$dst_path"
    (
        cd "$ARCHIVE_DIR/reference_artifacts"
        sha256sum "$art" >> "$ARCHIVE_DIR/source_reference_hashes.txt"
    )
done

# 6. 计算归档清单 SHA256
(
    cd "$ARCHIVE_DIR"
    find . -type f ! -name "manifest.sha256" | sort | xargs sha256sum > "manifest.sha256"
)

echo "ARCHIVE_CANDIDATE_RESULT=PASS path=$ARCHIVE_DIR"
printf '%s\n' "$ARCHIVE_DIR"
