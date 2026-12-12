#!/usr/bin/env bash
# lib/build_common.sh
# 构建参数收敛：optimize 模式的唯一解析入口。
# 优先级：ZLSTACK_OPTIMIZE 环境变量 > zlstack.toml [global].optimize > ReleaseFast。
# 供 start_af_xdp.sh / start_af_xdp_multi.sh source 使用。

# 解析并校验 Zig optimize 模式；非法值返回非零，避免拼写错误静默落回默认。

# 标准 --help：打印文件头说明后退出；详细用法见 scripts/zlstack.sh describe <name>。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
resolve_optimize_mode() {
    local root_dir="${1:?root_dir required}"
    local mode="${ZLSTACK_OPTIMIZE:-}"

    if [[ -z "${mode}" && -f "${root_dir}/zlstack.toml" ]]; then
        mode="$(awk -F'=' '
            /^[[:space:]]*optimize[[:space:]]*=/ {
                v = $2
                gsub(/[[:space:]"\x27]/, "", v)
                print v
                exit
            }' "${root_dir}/zlstack.toml")"
    fi

    mode="${mode:-ReleaseFast}"
    case "${mode}" in
        Debug|ReleaseSafe|ReleaseFast|ReleaseSmall) ;;
        *)
            echo "resolve_optimize_mode: invalid optimize mode '${mode}' (expect Debug|ReleaseSafe|ReleaseFast|ReleaseSmall)" >&2
            return 2
            ;;
    esac
    printf '%s\n' "${mode}"
}
