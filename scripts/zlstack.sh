#!/usr/bin/env bash
# zlstack.sh — scripts/ 统一入口（发现、说明、执行）
#
# 背景：scripts/ 下已有 50+ 脚本，入口分散且部分脚本缺少 --help。本脚本提供
# 统一发现与执行通道，脚本说明直接取自 scripts/README.md 的索引表，避免第二份
# 文档漂移；`list --check` 可 fail-closed 校验「磁盘有脚本但 README 未登记」。
#
# 用法:
#   ./scripts/zlstack.sh list              # 按 README 分类分组列出全部脚本
#   ./scripts/zlstack.sh list --flat       # 平铺列出全部脚本
#   ./scripts/zlstack.sh list --check      # 校验 README 索引与磁盘一致（CI 可用）
#   ./scripts/zlstack.sh describe <name>   # 查看说明 + 文件头注释
#   ./scripts/zlstack.sh run <name> [args] # 执行脚本（透传参数、退出码）
#
# 约束: 本脚本只做分发，不改变任何脚本的默认行为；所有实际执行都发生在子进程。
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
README="${SCRIPT_DIR}/README.md"

usage() {
    # 只输出文件头的连续注释块，不依赖行号（避免编辑后错位）。
    awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "${BASH_SOURCE[0]}"
}

die() {
    echo "zlstack.sh: $*" >&2
    exit 1
}

# 从 README 索引表提取「脚本名<TAB>说明」。表格首列形如 `ci_gate.sh` 或
# **`run_stepped_bench.sh`**，仅收录以 .sh/.py 结尾的行。
readme_entries() {
    [[ -f "${README}" ]] || die "缺少索引导航文件: ${README}"
    awk -F'|' '
        {
            name = $2; desc = $3
            gsub(/\*\*/, "", name); gsub(/`/, "", name)
            gsub(/^[ \t]+|[ \t]+$/, "", name)
            if (name ~ /\.(sh|py)$/) {
                gsub(/\*\*/, "", desc)
                gsub(/^[ \t]+|[ \t]+$/, "", desc)
                printf "%s\t%s\n", name, desc
            }
        }
    ' "${README}"
}

# 从 README 提取「分类<TAB>脚本名<TAB>说明」。分类即 README 的 `##` 章节标题，
# 是脚本归类的唯一事实来源；不维护第二份分类表。
readme_categorized() {
    [[ -f "${README}" ]] || die "缺少索引导航文件: ${README}"
    awk -F'|' '
        /^## / {
            category = $0
            sub(/^## +/, "", category)
            next
        }
        {
            name = $2; desc = $3
            gsub(/\*\*/, "", name); gsub(/`/, "", name)
            gsub(/^[ \t]+|[ \t]+$/, "", name)
            if (name ~ /\.(sh|py)$/) {
                gsub(/\*\*/, "", desc)
                gsub(/^[ \t]+|[ \t]+$/, "", desc)
                printf "%s\t%s\t%s\n", category, name, desc
            }
        }
    ' "${README}"
}

# 脚本实际位置：优先完整相对路径（含分类子目录），其次短名唯一匹配，最后 tools/bench/。
resolve_path() {
    local name="$1"
    if [[ -f "${SCRIPT_DIR}/${name}" ]]; then
        printf '%s\n' "${SCRIPT_DIR}/${name}"
        return 0
    fi
    local matches
    matches="$(cd "${SCRIPT_DIR}" && find . -type f -name "${name}" | sed 's|^\./||' | sort)"
    if [[ -n "${matches}" ]]; then
        if [[ "$(wc -l <<<"${matches}")" -gt 1 ]]; then
            echo "zlstack.sh: 短名 '${name}' 匹配到多个脚本：" >&2
            sed 's/^/  /' <<<"${matches}" >&2
            return 1
        fi
        printf '%s\n' "${SCRIPT_DIR}/${matches}"
        return 0
    fi
    if [[ -f "${SCRIPT_DIR}/../tools/bench/${name}" ]]; then
        printf '%s\n' "${SCRIPT_DIR}/../tools/bench/${name}"
        return 0
    fi
    return 1
}

cmd_list() {
    local check=0 flat=0
    while (($# > 0)); do
        case "$1" in
            --check) check=1 ;;
            --flat) flat=1 ;;
            *) die "list: 未知选项 $1（支持 --flat / --check）" ;;
        esac
        shift
    done

    if (( check == 0 )); then
        if (( flat )); then
            readme_entries | while IFS=$'\t' read -r name desc; do
                printf '%-34s %s\n' "${name}" "${desc}"
            done
        else
            readme_categorized | awk -F'\t' '
                $1 != category {
                    if (category != "") print ""
                    printf "【%s】\n", $1
                    category = $1
                }
                { printf "  %-34s %s\n", $2, $3 }
            '
        fi
        return 0
    fi

    # 入库脚本清单：git 仓库内只统计已跟踪 + 未忽略文件（本机保留的废弃脚本
    # 不应出现在索引校验里）；非 git 环境回退为磁盘全量扫描。
    disk_scripts() {
        if git -C "${SCRIPT_DIR}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
            git -C "${SCRIPT_DIR}" ls-files --cached --others --exclude-standard -- . \
                | grep -E '\.(sh|py)$' | sort
        else
            (cd "${SCRIPT_DIR}" && find . -type f \( -name '*.sh' -o -name '*.py' \) \
                | sed 's|^\./||' | sort)
        fi
    }

    local missing_entries undocumented rc=0
    # 用进程替换做集合比对，不落临时文件（兼容只读 /tmp 的受限环境）。
    # README 索引里的 tools/bench 条目不存在于 scripts/，比对时剔除。
    undocumented="$(comm -13 \
        <(readme_entries | cut -f1 | while IFS= read -r name; do
            [[ -f "${SCRIPT_DIR}/${name}" ]] && printf '%s\n' "${name}"
        done | sort) \
        <(disk_scripts))"
    missing_entries="$(comm -23 \
        <(readme_entries | cut -f1 | while IFS= read -r name; do
            [[ -f "${SCRIPT_DIR}/${name}" ]] && printf '%s\n' "${name}"
        done | sort) \
        <(disk_scripts))"

    if [[ -n "${undocumented}" ]]; then
        echo "" >&2
        echo "ERROR: 以下脚本未登记到 scripts/README.md 索引:" >&2
        echo "${undocumented}" >&2
        rc=1
    fi
    if [[ -n "${missing_entries}" ]]; then
        echo "" >&2
        echo "ERROR: README 索引已经失效（磁盘上找不到）:" >&2
        echo "${missing_entries}" >&2
        rc=1
    fi
    if (( rc == 0 )); then
        echo "" >&2
        echo "OK: README 索引与 scripts/ 磁盘内容一致"
    fi
    return "${rc}"
}

cmd_describe() {
    local name="${1:-}"
    [[ -n "${name}" ]] || die "用法: zlstack.sh describe <name>"

    local desc
    desc="$(readme_entries | awk -F'\t' -v n="${name}" '$1 == n { print $2 }')"
    if [[ -z "${desc}" ]]; then
        # 支持短名：按 README 中路径的 basename 匹配
        desc="$(readme_entries | awk -F'\t' -v n="${name}" '{ c=$1; sub(/^.*\//,"",c); if (c == n) { print $2 } }')"
    fi
    local path
    path="$(resolve_path "${name}")" || {
        echo "zlstack.sh: 未找到脚本 '${name}'" >&2
        echo "提示: 运行 ./scripts/zlstack.sh list 查看可用的脚本名" >&2
        exit 2
    }

    echo "脚本: ${name}"
    echo "路径: ${path}"
    if [[ -n "${desc}" ]]; then
        echo "说明: ${desc}"
    else
        echo "说明: (README 未登记)"
    fi
    echo ""
    echo "文件头注释:"
    # 首个非 shebang 行起的连续注释块，最多 20 行。
    awk 'NR == 1 && /^#!/ { next }
         /^#/ { sub(/^# ?/, ""); print "  " $0; n++; if (n >= 20) exit; next }
         { exit }' "${path}"
}

cmd_run() {
    local name="${1:-}"
    [[ -n "${name}" ]] || die "用法: zlstack.sh run <name> [args...]"
    shift || true

    local path
    path="$(resolve_path "${name}")" || {
        echo "zlstack.sh: 未找到脚本 '${name}'" >&2
        exit 2
    }
    case "${path}" in
        *.py) exec python3 "${path}" "$@" ;;
        *.sh) exec bash "${path}" "$@" ;;
        *) die "不支持的文件类型: ${path}" ;;
    esac
}

main() {
    local sub="${1:-help}"
    shift || true
    case "${sub}" in
        list) cmd_list "$@" ;;
        describe) cmd_describe "$@" ;;
        run) cmd_run "$@" ;;
        help | -h | --help) usage ;;
        *)
            echo "zlstack.sh: 未知子命令 '${sub}'" >&2
            usage >&2
            exit 2
            ;;
    esac
}

main "$@"
