#!/usr/bin/env bash
set -euo pipefail

# Static migration audit for the legacy App ABI/SHM/eventfd data path.
# This script reports dependencies; their presence is expected before migration.

SCRIPT_PATH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

usage() {
    cat <<'EOF'
Usage: scripts/gate/audit_app_ipc_deps.sh [--strict|--self-test]

Static source dependency audit. Run it from the repository root.
  --strict     also require this script path to exist and be executable
  --self-test  run offline fixture tests instead of auditing the repository
EOF
}

die() {
    printf 'error: %s\n' "$1" >&2
    exit 1
}

require_root_cwd() {
    [[ "$PWD" == "$ROOT_DIR" ]] || die "run this script from repository root: $ROOT_DIR"
}

strict_checks() {
    [[ -f "$SCRIPT_PATH" ]] || die "script path does not exist: $SCRIPT_PATH"
    [[ -x "$SCRIPT_PATH" ]] || die "script is not executable: $SCRIPT_PATH"
}

declare -a CATEGORY_NAMES=(
    "App ABI"
    "SHM"
    "eventfd"
    "forwardShmTraffic"
    "processing_workers"
)

declare -a CATEGORY_SYMBOLS=(
    "zlstack_abi"
    "shm_forward"
    "eventfd"
    "forwardShmTraffic"
    "processing_workers"
)

# ── zlstack/zlink 边界（Task 7）──
# zlink 是协议引擎实现。应用层/控制层/ABI 层不得直接 @import("zlink")；
# 仅允许 adapter、backend（AF_XDP 包类型）与 runtime 协议 owner 引用。
# 新违反此边界的文件会让 audit 以非零退出（fail-closed）。
ALLOWED_ZLINK_DIRS=(
    "src/adapter"
    "src/backend"
    "src/runtime"
    "src/io"
    "src/core"
    "src/dispatch"
    "src/observability"
)

# build.zig 与测试代码合法直接引用 zlink（引擎测试/模块图），不算边界违反。
ALLOWED_ZLINK_PATHS=(
    "build.zig"
    "src/tests"
    "test"
    # config/config_types 引用 zlink OooMode 枚举（配置解析需要引擎类型），
    # 属核心类型导入，非应用层/控制层泄漏。
    "src/config.zig"
    "src/config_types.zig"
)

zlink_boundary_violations() {
    local root="$1" file rel
    while IFS= read -r file; do
        [[ "$file" == "$SCRIPT_PATH" ]] && continue
        if grep -F -- '@import("zlink")' "$file" >/dev/null 2>&1; then
            rel="${file#"$root"/}"
            local allowed=false d p
            for d in "${ALLOWED_ZLINK_DIRS[@]}"; do
                case "$rel" in
                    "$d"/*) allowed=true ;;
                esac
            done
            for p in "${ALLOWED_ZLINK_PATHS[@]}"; do
                case "$rel" in
                    "$p") allowed=true ;;
                    "$p"/*) allowed=true ;;
                esac
            done
            if [[ "$allowed" != true ]]; then
                printf '%s\n' "$rel"
            fi
        fi
    done < <(source_files "$root")
}

# 反向黑名单：绝对禁止引入 @import("zlink") 的核心应用/控制模块
declare -a STRICT_DENYLIST_FILES=(
    "src/ipc/uds/app.zig"
    "src/ipc/uds/shm_forward.zig"
    "src/ipc/uds/tx_drain.zig"
    "src/ipc/uds/epoll_register.zig"
    "src/observability/mgmt_server.zig"
    "src/observability/trace.zig"
)

# 已跟踪的既有边界违反（收敛前放行，避免阻塞 CI 主线）。
# 每收敛一个文件即从此表移除；新增违反不在表中 → fail-closed。
# 长期目标：收敛到单一 adapter 文件后本表清空。
# 白名单有效期截止日：2026-12-31，到期强制 fail-closed 推动重构。
WHITELIST_EXPIRATION_DATE="2026-12-31"

declare -a KNOWN_BOUNDARY_VIOLATIONS=(
    # 已全部收敛（长期目标达成）：src/abi、src/ipc 改经 src/adapter/zlink_types.zig
    # 门面访问 zlink 类型；最后一个 tracked 例外 src/udp_joint_perf_main.zig（基准
    # 主程序报文构造面）于本轮也纳入门面（补齐 Proto/MacAddr/Ipv4Addr/Port 类型与
    # udp/ipv4/ethernet 命名空间透传），已移出本表。
    # 本表为空：任何新增 @import("zlink") 落在 ALLOWED_ZLINK_DIRS 之外即 fail-closed。
)

audit_zlink_boundary() {
    local root="$1" violations="" file known=false

    # 1. 严格反向黑名单检查（立即拦截，决不豁免）
    for d in "${STRICT_DENYLIST_FILES[@]}"; do
        if [[ -f "$root/$d" ]] && grep -F -- '@import("zlink")' "$root/$d" >/dev/null 2>&1; then
            printf '\n[zlstack/zlink boundary] STRICT DENYLIST VIOLATION: %s must NEVER import zlink!\n' "$d" >&2
            return 1
        fi
    done

    # 2. 白名单到期检查
    local today
    today=$(date +%Y-%m-%d)
    if [[ "$today" > "$WHITELIST_EXPIRATION_DATE" ]]; then
        printf '\n[zlstack/zlink boundary] ERROR: KNOWN_BOUNDARY_VIOLATIONS expired on %s (current: %s). Refactoring overdue!\n' "$WHITELIST_EXPIRATION_DATE" "$today" >&2
        return 1
    fi

    # 3. 棘轮机制（Ratchet down）：若既有文件已移除 @import("zlink")，强制移出白名单防止回退
    for k in "${KNOWN_BOUNDARY_VIOLATIONS[@]}"; do
        if [[ -f "$root/$k" ]] && ! grep -F -- '@import("zlink")' "$root/$k" >/dev/null 2>&1; then
            printf '\n[zlstack/zlink boundary] ERROR: %s in KNOWN_BOUNDARY_VIOLATIONS no longer imports zlink! Remove it from whitelist to prevent regression.\n' "$k" >&2
            return 1
        fi
    done

    violations="$(zlink_boundary_violations "$root")"
    printf '\n[zlstack/zlink boundary] @import("zlink") outside allowed dirs (expires %s)\n' "$WHITELIST_EXPIRATION_DATE"
    if [[ -z "$violations" ]]; then
        printf '  status: clean\n'
        return 0
    fi
    local new_found=false
    while IFS= read -r file; do
        [[ -n "$file" ]] || continue
        known=false
        for k in "${KNOWN_BOUNDARY_VIOLATIONS[@]}"; do
            [[ "$file" == "$k" ]] && { known=true; break; }
        done
        if [[ "$known" == true ]]; then
            printf '  - %s (known, tracked, allowed until %s)\n' "$file" "$WHITELIST_EXPIRATION_DATE"
        else
            printf '  - %s (NEW → VIOLATION)\n' "$file"
            new_found=true
        fi
    done <<< "$violations"
    if [[ "$new_found" == true ]]; then
        printf '  status: VIOLATION (new file, fail-closed)\n'
        return 1
    fi
    printf '  status: known-only (tracked convergence, allowed)\n'
    return 0
}

source_files() {
    local root="$1"
    find "$root" \( -name '.git' -o -name '.kilo' -o -name '.zig-cache' -o -name 'zig-out' \) -prune -o -type f \( \
        -name '*.zig' -o -name '*.h' -o -name '*.c' -o -name '*.cc' -o \
        -name '*.cpp' -o -name '*.rs' -o -name '*.go' -o -name '*.sh' \
    \) -print
}

# ─── 数据面禁 std.Io.Future 断言（双层并发模型，Task 4）───
# 数据面（AF_XDP / XSK / SPSC / per-core 收发路径）禁止引入 std.Io.Future/
# Group/Evented：其固定 CPU ownership + 无锁 SPSC + zero-copy 语义与 async
# Future 的执行上下文/取消语义冲突。控制面（src/controlplane、UDS 低频 timer、
# observability sampler）才使用 std.Io 原语。本断言 fail-closed 固化该边界，
# 防止未来有人把 Future 带进数据面而 CI 静默放行。
#
# 注意：UDS 事件循环本身是 reactive epoll 派发器（非周期性任务），其 3 处
# nanosleep 为 worker 自有协作式退避 / teardown 阻塞屏障 / 有界 teardown 线程，
# 不可安全异步化；因此 src/ipc 不纳入本 denylist，仅数据面目录受约束。
DATA_PLANE_DIRS=(
    "src/backend"
    "src/io"
    "src/dispatch"
    "src/core"
    "src/shared"
    "src/abi"
)

DATA_PLANE_IO_SYMBOLS=(
    "std.Io.Future"
    "std.Io.Group"
    "std.Io.Evented"
)

audit_data_plane_no_future() {
    local root="$1" dir sym found=false
    local violations=""
    for dir in "${DATA_PLANE_DIRS[@]}"; do
        [[ -d "$root/$dir" ]] || continue
        for sym in "${DATA_PLANE_IO_SYMBOLS[@]}"; do
            while IFS= read -r hit; do
                violations+="$hit"$'\n'
                found=true
            done < <(grep -rnF -- "$sym" "$root/$dir" --include='*.zig' 2>/dev/null | sed "s|^$root/||")
        done
    done
    local dirs_joined
    dirs_joined=$(IFS=' '; echo "${DATA_PLANE_DIRS[*]}")
    printf '\n[data_plane_no_future] std.Io.Future/Group/Evented in data plane dirs: %s\n' "$dirs_joined"
    if [[ "$found" != true ]]; then
        printf '  status: clean (data plane stays Future-free)\n'
        return 0
    fi
    printf '%s' "$violations"
    printf '  status: VIOLATION -> data plane must not use std.Io.Future (control plane only)\n' >&2
    return 1
}

matching_files() {
    local root="$1"
    local symbol="$2"
    local file
    while IFS= read -r file; do
        [[ "$file" == "$SCRIPT_PATH" ]] && continue
        if grep -F -l -- "$symbol" "$file" >/dev/null 2>&1; then
            printf '%s\n' "${file#"$root"/}"
        fi
    done < <(source_files "$root")
}

audit_root() {
    local root="$1"
    local index symbol matches
    printf 'App IPC dependency audit (report-only)\n'
    printf 'repository: %s\n' "$root"
    printf 'note: present symbols are not failures; this is a migration-before audit.\n'

    for index in "${!CATEGORY_NAMES[@]}"; do
        symbol="${CATEGORY_SYMBOLS[$index]}"
        matches="$(matching_files "$root" "$symbol")"
        printf '\n[%s] symbol: %s\n' "${CATEGORY_NAMES[$index]}" "$symbol"
        if [[ -n "$matches" ]]; then
            printf '  status: present\n'
            while IFS= read -r file; do
                printf '  - %s\n' "$file"
            done <<< "$matches"
        else
            printf '  status: absent\n'
            printf '  - no matching source file\n'
        fi
    done
}

self_test() {
    local fixture
    fixture="$(mktemp -d)"
    trap "rm -rf '$fixture'" RETURN

    mkdir -p "$fixture/src"
    cat > "$fixture/src/fixture.zig" <<'EOF'
const zlstack_abi = true;
const shm_forward = true;
const eventfd = true;
fn forwardShmTraffic() void {}
const processing_workers = true;
EOF

    [[ "$(matching_files "$fixture" "forwardShmTraffic")" == "src/fixture.zig" ]]
    [[ "$(matching_files "$fixture" "not_present")" == "" ]]
    [[ "$(matching_files "$fixture" "zlstack_abi")" == "src/fixture.zig" ]]

    printf 'audit_app_ipc_deps self-test passed\n'
}


# ─── 配置直读边界（ServerContext 阶段 4 收尾）───
# 数据面/控制面/ABI/可观测性不得直接调用 bootstrap.config()/configMut()/
# serverContext()；统一经 src/config_access.zig（或 UDS 的 cfg_injection 转发）
# 读取注入配置。仅允许 bootstrap.zig 定义与测试文件例外（fail-closed）。
audit_config_boundary() {
    local root="$1" violations="" file scan
    while IFS= read -r file; do
        [[ "$file" == "$SCRIPT_PATH" ]] && continue
        scan="${file#"$root"/}"
        case "$scan" in
            src/runtime/core/bootstrap.zig|src/config_access.zig|src/ipc/uds/cfg_injection.zig|*_test.zig|src/tests/*) continue ;;
        esac
        while IFS= read -r hit; do
            [[ -z "$hit" ]] && continue
            # 跳过纯注释行（注释中的说明不算直读）
            local body
            body="${hit#*:*:}"
            body="${body#"${body%%[![:space:]]*}"}"
            case "$body" in
                //*|*"///"*|"*"*) continue ;;
            esac
            violations+="${hit}"$'\n'
        done < <(grep -nE 'bootstrap\.config\(\)|bootstrap\.configMut\(\)|serverContext\(\)' "$file" 2>/dev/null || true)
    done < <(find "$root/src" -type f -name '*.zig' -print | sort)
    printf '\n[config_boundary] direct bootstrap.config/configMut/serverContext in non-boundary files\n'
    if [[ -z "$violations" ]]; then
        printf '  status: clean (all config reads go through config_access / cfg_injection)\n'
        return 0
    fi
    printf '%s' "$violations" | sed "s|^$root/||"
    printf '  status: VIOLATION -> inject cfg or use config_access.get()/getMut()\n' >&2
    return 1
}

main() {
    local strict=false
    case "${1:-}" in
        '') ;;
        --strict) strict=true ;;
        --self-test)
            [[ $# -eq 1 ]] || die "--self-test does not accept additional arguments"
            self_test
            return
            ;;
        --help|-h)
            usage
            return
            ;;
        *)
            usage >&2
            die "unknown option: $1"
            ;;
    esac

    [[ $# -le 1 ]] || die "too many arguments"
    require_root_cwd
    if "$strict"; then
        strict_checks
    fi
    audit_root "$ROOT_DIR"
    # zlstack/zlink 边界为 fail-closed：违反即非零退出（CI 用 --strict）。
    audit_zlink_boundary "$ROOT_DIR"
    # 数据面禁 std.Io.Future：fail-closed 固化双层并发模型边界。
    audit_data_plane_no_future "$ROOT_DIR"
    # 配置直读边界（ServerContext 阶段 4）：非边界文件不得直读 bootstrap 配置。
    audit_config_boundary "$ROOT_DIR"
}

main "$@"
