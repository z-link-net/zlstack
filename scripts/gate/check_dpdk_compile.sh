#!/usr/bin/env bash
# DPDK 后端编译门禁（check_dpdk_compile.sh）
#
# 背景：`-Dbackend=dpdk` 是编译期开关（`src/backend/dpdk.zig` 的 is_dpdk 分支）。
# 默认 backend=tap 时，DPDK 全部源文件（14 个，约 2.2k 行）不进入编译图；而 Zig 的
# 惰性语义分析又会让「只有 dpdk 后端才可达」的代码在 tap 路径下永不参与编译。
# 两者叠加的结果是：这类代码可以在**零门禁**状态下腐烂。
#
# 实证（2026-10-26）：zlink 一处 `pending_free` thunk 的类型引用错误，
# `zig build`（tap）、`zig build test`（tap）、边界审计、ReleaseSafe 构建全部通过，
# 仅 `zig build -Dbackend=dpdk` 会失败 —— 即"只有 DPDK 能发现的编译错误"确实存在。
#
# 本脚本把「DPDK 后端必须能编译」固化为 fail-closed 门禁：
#   - 探测到 libdpdk：必须编译通过，否则非零退出
#   - 未探测到 libdpdk：默认 SKIP（打印显式 SKIP 契约行，不静默通过）；
#     加了 --require-dpdk 则视为 FAIL，供 CI 环境（已装 dpdk-dev）当硬门禁使用
#
# 用法:
#   scripts/gate/check_dpdk_compile.sh                    # 自动探测依赖；无 libdpdk 则 SKIP
#   scripts/gate/check_dpdk_compile.sh --require-dpdk     # 无 libdpdk 即失败（CI 用）
#   scripts/gate/check_dpdk_compile.sh --release-safe     # 追加 ReleaseSafe 编译验证
#   scripts/gate/check_dpdk_compile.sh --workspace        # 追加父工作区 -Dstack-backend=dpdk 全量编译
#   scripts/gate/check_dpdk_compile.sh --self-test        # 离线自测判定逻辑（不依赖 libdpdk）
#
# 输出契约（便于在门禁归档里对账）:
#   DPDK_COMPILE_GATE=PASS|SKIP|FAIL
#   reason=<探测方式或失败原因>
#   log=<编译日志路径（PASS/FAIL 时）>
#
# 环境变量:
#   ZIG_BIN                   zig 可执行文件（默认 zig；自测用桩替代）
#   ZLSTACK_DPDK_GATE_LOG_DIR 日志目录（默认 /tmp/zlstack-dpdk-gate）
#   ZLSTACK_GATE_FORCE_LIBDPDK  yes|no|auto 强制覆盖 libdpdk 探测结果（自测/矩阵用）
#   ZLSTACK_DPDK_INCLUDE_DIRS  头文件回退探测目录（默认 /usr/include /usr/local/include /opt/dpdk/include）
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
SELF_PATH="${SCRIPT_DIR}/$(basename "${BASH_SOURCE[0]}")"
ZIG_BIN="${ZIG_BIN:-zig}"
LOG_DIR="${ZLSTACK_DPDK_GATE_LOG_DIR:-/tmp/zlstack-dpdk-gate}"

REQUIRE_DPDK=false
WITH_RELEASE_SAFE=false
WITH_WORKSPACE=false
SELF_TEST=false
LAST_LOG=""

usage() {
    # 只输出文件头的连续注释块，不依赖行号（与 zlstack.sh describe 一致）。
    awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "${BASH_SOURCE[0]}"
}

die() {
    printf 'error: %s\n' "$1" >&2
    exit 2
}

contract() {
    # $1=PASS|SKIP|FAIL  $2=reason  $3=log（可空）
    printf 'DPDK_COMPILE_GATE=%s\n' "$1"
    printf 'reason=%s\n' "$2"
    if [[ -n "${3:-}" ]]; then
        printf 'log=%s\n' "$3"
    fi
    return 0
}

# 校验 FORCE 覆盖值的合法性。放在子 shell 之外，确保非法值能真正终止脚本。
validate_force_env() {
    case "${ZLSTACK_GATE_FORCE_LIBDPDK:-}" in
        '' | yes | no | auto) : ;;
        *) die "ZLSTACK_GATE_FORCE_LIBDPDK 只接受 yes|no|auto" ;;
    esac
}

# 探测本机是否具备 libdpdk（pkg-config 优先，回退头文件存在性）。
# 命中时输出探测方式到 stdout；未命中返回 1。
detect_libdpdk() {
    case "${ZLSTACK_GATE_FORCE_LIBDPDK:-}" in
        yes) printf 'forced-yes'; return 0 ;;
        no) printf 'forced-no'; return 1 ;;
        '' | auto) : ;;
    esac

    if command -v pkg-config >/dev/null 2>&1 && pkg-config --exists libdpdk 2>/dev/null; then
        printf 'pkg-config:%s' "$(pkg-config --modversion libdpdk 2>/dev/null || echo unknown)"
        return 0
    fi

    local includes=(/usr/include /usr/local/include /opt/dpdk/include)
    if [[ -n "${ZLSTACK_DPDK_INCLUDE_DIRS:-}" ]]; then
        read -r -a includes <<<"${ZLSTACK_DPDK_INCLUDE_DIRS}"
    fi
    local inc
    for inc in "${includes[@]}"; do
        if [[ -f "${inc}/rte_eal.h" ]]; then
            printf 'header:%s' "${inc}"
            return 0
        fi
    done

    printf 'absent'
    return 1
}

# 执行一次编译；日志落到 LOG_DIR。返回 zig 退出码。
# 注意：不能用 `if ! cmd; then rc=$?`，`!` 会把 $? 归一成 0。
run_build() {
    local name="$1"; shift
    local log="${LOG_DIR}/${name}.log"
    mkdir -p "${LOG_DIR}"
    local prefix_dir="${LOG_DIR}/prefix_${name}"
    mkdir -p "${prefix_dir}"
    set +e
    ( cd "${ROOT_DIR}" && "${ZIG_BIN}" build --prefix "${prefix_dir}" "$@" ) >"${log}" 2>&1
    local rc=$?
    set -e
    LAST_LOG="${log}"
    return "${rc}"
}

fail_with_log() {
    local reason="$1"
    printf -- '--- log tail (%s) ---\n' "${LAST_LOG}" >&2
    tail -40 "${LAST_LOG}" >&2 || true
    contract FAIL "${reason}" "${LAST_LOG}"
    exit 1
}

main_gate() {
    validate_force_env

    local detect_reason
    if ! detect_reason="$(detect_libdpdk)"; then
        if [[ "${REQUIRE_DPDK}" == true ]]; then
            contract FAIL "libdpdk_not_found(--require-dpdk)"
            exit 1
        fi
        printf 'SKIP: 本机未探测到 libdpdk (%s)，跳过 DPDK 编译门禁\n' "${detect_reason}" >&2
        printf 'SKIP: CI 环境请用 --require-dpdk 把它提升为硬门禁\n' >&2
        contract SKIP "libdpdk_not_found:${detect_reason}"
        exit 0
    fi
    printf '[dpdk-gate] libdpdk 探测: %s\n' "${detect_reason}"

    if ! run_build dpdk-debug -Dbackend=dpdk; then
        fail_with_log "dpdk_debug_build_failed"
    fi
    printf '[dpdk-gate] PASS: zig build -Dbackend=dpdk\n'

    if [[ "${WITH_RELEASE_SAFE}" == true ]]; then
        if ! run_build dpdk-release-safe -Dbackend=dpdk -Doptimize=ReleaseSafe; then
            fail_with_log "dpdk_release_safe_build_failed"
        fi
        printf '[dpdk-gate] PASS: zig build -Dbackend=dpdk -Doptimize=ReleaseSafe\n'
    fi

    if [[ "${WITH_WORKSPACE}" == true ]]; then
        local ws_log="${LOG_DIR}/dpdk-workspace.log"
        mkdir -p "${LOG_DIR}"
        set +e
        ( cd "${ROOT_DIR}/.." && "${ZIG_BIN}" build build-all -Dstack-backend=dpdk ) >"${ws_log}" 2>&1
        local rc=$?
        set -e
        if [[ "${rc}" -ne 0 ]]; then
            LAST_LOG="${ws_log}"
            fail_with_log "dpdk_workspace_build_failed"
        fi
        printf '[dpdk-gate] PASS: 工作区 zig build build-all -Dstack-backend=dpdk\n'
    fi

    contract PASS "libdpdk:${detect_reason}" "${LAST_LOG}"
}

# 离线自测：只验证「判定逻辑 + 契约行 + 探测回退」，不跑真实编译（ZIG_BIN 用桩）。
self_test() {
    local tmp
    tmp="$(mktemp -d)"
    trap 'rm -rf "${tmp}"' EXIT
    # 子进程会重新计算 LOG_DIR 默认值，必须通过环境变量传递，否则日志会落到默认目录。
    export ZLSTACK_DPDK_GATE_LOG_DIR="${tmp}/logs"
    mkdir -p "${tmp}/no-include"

    # 桩：永远成功的 zig / 永远失败的 zig
    printf '#!/usr/bin/env bash\nexit 0\n' > "${tmp}/zig-ok"
    printf '#!/usr/bin/env bash\necho "stub: error: boom" >&2\nexit 1\n' > "${tmp}/zig-bad"
    chmod +x "${tmp}/zig-ok" "${tmp}/zig-bad"

    local pass_count=0 fail_count=0

    assert() {
        local desc="$1" expect_rc="$2" expect_contract="$3" actual_rc="$4" actual_out="$5"
        if [[ "${actual_rc}" -ne "${expect_rc}" ]]; then
            printf 'FAIL: %s —— 期望退出码 %s，实际 %s\n' "${desc}" "${expect_rc}" "${actual_rc}" >&2
            fail_count=$((fail_count + 1))
            return 0
        fi
        if [[ -n "${expect_contract}" ]] && ! grep -q "^DPDK_COMPILE_GATE=${expect_contract}$" <<<"${actual_out}"; then
            printf 'FAIL: %s —— 期望契约 %s，实际:\n%s\n' "${desc}" "${expect_contract}" "${actual_out}" >&2
            fail_count=$((fail_count + 1))
            return 0
        fi
        pass_count=$((pass_count + 1))
        printf 'ok: %s\n' "${desc}"
    }

    local out rc

    # 1) 无 libdpdk + 默认模式 → SKIP，退出 0
    out="$(ZLSTACK_GATE_FORCE_LIBDPDK=no ZIG_BIN="${tmp}/zig-bad" "${SELF_PATH}" 2>/dev/null)" && rc=0 || rc=$?
    assert "无 libdpdk 默认 SKIP" 0 "SKIP" "${rc}" "${out}"

    # 2) 无 libdpdk + --require-dpdk → FAIL，退出 1（不得静默跳过）
    out="$(ZLSTACK_GATE_FORCE_LIBDPDK=no ZIG_BIN="${tmp}/zig-bad" "${SELF_PATH}" --require-dpdk 2>/dev/null)" && rc=0 || rc=$?
    assert "无 libdpdk + --require-dpdk 必须 FAIL" 1 "FAIL" "${rc}" "${out}"

    # 3) 有 libdpdk + 编译成功 → PASS
    out="$(ZLSTACK_GATE_FORCE_LIBDPDK=yes ZIG_BIN="${tmp}/zig-ok" "${SELF_PATH}" 2>/dev/null)" && rc=0 || rc=$?
    assert "有 libdpdk + 编译成功 PASS" 0 "PASS" "${rc}" "${out}"

    # 4) 有 libdpdk + 编译失败 → FAIL，且编译日志按契约归档
    out="$(ZLSTACK_GATE_FORCE_LIBDPDK=yes ZIG_BIN="${tmp}/zig-bad" "${SELF_PATH}" 2>/dev/null)" && rc=0 || rc=$?
    assert "有 libdpdk + 编译失败 FAIL" 1 "FAIL" "${rc}" "${out}"
    if grep -q "^log=${tmp}/logs/dpdk-debug.log$" <<<"${out}" && grep -q "boom" "${tmp}/logs/dpdk-debug.log"; then
        pass_count=$((pass_count + 1))
        printf 'ok: 失败时归档编译日志\n'
    else
        fail_count=$((fail_count + 1))
        printf 'FAIL: 失败时未按约定归档编译日志\n' >&2
    fi

    # 5) pkg-config 不可用 + 头文件目录不存在 → 回退探测为 absent → SKIP
    mkdir -p "${tmp}/bin"
    printf '#!/usr/bin/env bash\nexit 1\n' > "${tmp}/bin/pkg-config"
    chmod +x "${tmp}/bin/pkg-config"
    out="$(PATH="${tmp}/bin:${PATH}" ZLSTACK_GATE_FORCE_LIBDPDK=auto \
        ZLSTACK_DPDK_INCLUDE_DIRS="${tmp}/no-include" ZIG_BIN="${tmp}/zig-bad" "${SELF_PATH}" 2>/dev/null)" && rc=0 || rc=$?
    assert "pkg-config 与头文件均缺失时回退为 SKIP" 0 "SKIP" "${rc}" "${out}"

    # 6) 头文件回退命中 → 走真实编译判定（此处用成功桩，期望 PASS）
    mkdir -p "${tmp}/inc"
    : > "${tmp}/inc/rte_eal.h"
    out="$(PATH="${tmp}/bin:${PATH}" ZLSTACK_GATE_FORCE_LIBDPDK=auto \
        ZLSTACK_DPDK_INCLUDE_DIRS="${tmp}/inc" ZIG_BIN="${tmp}/zig-ok" "${SELF_PATH}" 2>/dev/null)" && rc=0 || rc=$?
    assert "头文件回退命中后按编译结果裁决" 0 "PASS" "${rc}" "${out}"

    # 7) 非法 FORCE 值必须硬失败（防止门禁被误配置成静默通过）
    out="$(ZLSTACK_GATE_FORCE_LIBDPDK=maybe "${SELF_PATH}" 2>/dev/null)" && rc=0 || rc=$?
    assert "非法 FORCE 值硬失败" 2 "" "${rc}" "${out}"

    printf '\nself-test: %s passed, %s failed\n' "${pass_count}" "${fail_count}"
    if [[ "${fail_count}" -ne 0 ]]; then
        exit 1
    fi
    exit 0
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --require-dpdk) REQUIRE_DPDK=true ;;
        --release-safe) WITH_RELEASE_SAFE=true ;;
        --workspace) WITH_WORKSPACE=true ;;
        --self-test) SELF_TEST=true ;;
        --help | -h) usage; exit 0 ;;
        *) usage >&2; die "unknown option: $1" ;;
    esac
    shift
done

if [[ "${SELF_TEST}" == true ]]; then
    self_test
fi
main_gate