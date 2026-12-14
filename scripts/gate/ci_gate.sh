#!/usr/bin/env bash
# Offline by default. Optional regression/benchmark switches may access SUTs.
# ZLSTACK_REQUIRE_DPDK=1 时 DPDK 编译门禁无 libdpdk 即失败（CI 环境用）。
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

RED='\033[0;31m'; GREEN='\033[0;32m'; CYAN='\033[0;36m'; NC='\033[0m'
pass() { echo -e "${GREEN}[✓]${NC} $*"; }
fail() { echo -e "${RED}[✗]${NC} $*" >&2; }
step() { echo -e "${CYAN}=== $* ===${NC}"; }

DO_REGRESSION=false
DO_CONN_CAP=false
DO_RATE_1000=false
DO_MULTI_APP=false
DO_REBUILD_CANDIDATE=false
for arg in "$@"; do
    case "$arg" in
        --regression) DO_REGRESSION=true ;;
        --conn-cap) DO_CONN_CAP=true ;;
        --rate-1000) DO_RATE_1000=true ;;
        --multi-app) DO_MULTI_APP=true ;;
        --rebuild-candidate) DO_REBUILD_CANDIDATE=true ;;
        --all) DO_REGRESSION=true; DO_CONN_CAP=true; DO_MULTI_APP=true; DO_RATE_1000=true ;;
        --help|-h) sed -n '1,36p' "$0"; exit 0 ;;
        *) echo "unknown option: $arg" >&2; exit 1 ;;
    esac
done

LOG_ROOT="${CI_GATE_LOG_ROOT:-/tmp/ci_gate_runs}"
mkdir -p "$LOG_ROOT"
RUN_DIR="$(mktemp -d "$LOG_ROOT/run-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
STARTED_AT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
FINISHED=false
finish() {
    local rc=$?
    local status=FAIL
    [[ "$FINISHED" == true && "$rc" -eq 0 ]] && status=PASS
    {
        printf 'TEST_GATE_RESULT=%s\n' "$status"
        printf 'status=%s\n' "$status"
        printf 'process_exit_code=%s\n' "$rc"
        printf 'started_at=%s\n' "$STARTED_AT"
        printf 'finished_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    } > "$RUN_DIR/ci_gate_metadata.txt"
    printf 'TEST_GATE_RESULT=%s process_exit_code=%s run_dir=%s\n' "$status" "$rc" "$RUN_DIR"
    exit "$rc"
}
trap finish EXIT
printf '%s\n' "$RUN_DIR" > "$LOG_ROOT/latest-run-path"

run_stage() {
    local name="$1"; shift
    local rc
    set +e
    "$@" > "$RUN_DIR/$name.log" 2>&1
    rc=$?
    set -e
    printf '%s\n' "$rc" > "$RUN_DIR/$name.exit"
    return "$rc"
}

step "Fail-closed CI gate (offline default)"
# 全工作区门禁需要九仓及根构建入口；独立 CI 使用单仓 build test 门禁。
# 检查器与全零基线唯一版本由 zlstack-abi 管理。
step "style ratchet (cross-repo)"
STYLE_GATE="$ROOT_DIR/../zlstack-abi/tools/workspace/check_style.py"
if [[ ! -f "$STYLE_GATE" ]]; then
    fail "cross-repo style gate missing: $STYLE_GATE"
    exit 1
fi
if ! run_stage style-ratchet python3 "$STYLE_GATE" --workspace-root "$ROOT_DIR/.."; then
    fail "style ratchet regressed (log: $RUN_DIR/style-ratchet.log)"
    cat "$RUN_DIR/style-ratchet.log" >&2
    exit 1
fi
pass "cross-repo style ratchet passed"
# Shrink guard: fail closed if the discovered/executed test count drops below
# a tracked floor (catches a test file silently stopping being discovered).
# Bump this alongside the suite when tests are intentionally added.
CI_GATE_MIN_TESTS="${CI_GATE_MIN_TESTS:-660}"
step "1/12 zig build test + complete runner summary contract"
set +e
# Capture the two streams separately: the gate record contract is written to
# stdout by src/tests/test_gate_runner.zig, while test std.log traffic goes to
# stderr. Merging them into one file let a log fragment prefix a
# TEST_GATE_RUN line and made the validator count 665 runs for 666 tests.
zig build test > "$RUN_DIR/zig-build-test.stdout.log" 2> "$RUN_DIR/zig-build-test.stderr.log"
TEST_RC=$?
set -e
cat "$RUN_DIR/zig-build-test.stdout.log" "$RUN_DIR/zig-build-test.stderr.log" > "$RUN_DIR/zig-build-test.log"
printf '%s\n' "$TEST_RC" > "$RUN_DIR/zig-build-test.exit"
if ! python3 scripts/gate/validate_ci_test_summary.py "$RUN_DIR/zig-build-test.stdout.log" "$TEST_RC" "$CI_GATE_MIN_TESTS" > "$RUN_DIR/zig-build-test-contract.log" 2>&1; then
    fail "zig build test contract rejected (log: $RUN_DIR/zig-build-test.log; rc: $TEST_RC)"
    cat "$RUN_DIR/zig-build-test-contract.log" >&2
    exit 1
fi
pass "zig build test + strict summary contract passed"

step "2/12 CI test-summary contract fixtures"
if ! run_stage contract-selftest python3 scripts/gate/test_ci_gate_contract.py; then
    fail "CI summary contract fixtures failed (log: $RUN_DIR/contract-selftest.log)"
    cat "$RUN_DIR/contract-selftest.log" >&2
    exit 2
fi
pass "summary contract fixtures passed"

step "3/12 workspace typed build-option assertion"
WORKSPACE_DIR="$(cd "$ROOT_DIR/.." && pwd)"
if ! run_stage workspace-build-options bash -c 'cd "$1" && zig build test-build-options' _ "$WORKSPACE_DIR"; then
    fail "workspace build-option assertion failed (log: $RUN_DIR/workspace-build-options.log)"
    tail -40 "$RUN_DIR/workspace-build-options.log" >&2
    exit 3
fi
pass "root options match generated zlstack/zlwebserver options"
if run_stage workspace-invalid-backend bash -c 'cd "$1" && zig build test-build-options -Dstack-backend=invalid' _ "$WORKSPACE_DIR"; then
    fail "invalid root stack-backend was accepted (log: $RUN_DIR/workspace-invalid-backend.log)"
    exit 3
fi
pass "invalid root stack-backend rejected with nonzero exit"

# DPDK 后端是编译期开关，默认 tap 路径下其源码不进入编译图；本阶段保证
# 「只有 DPDK 才能发现的编译错误」不会再无声溜过（含 --self-test 契约自测）。
# 本地无 libdpdk 时脚本显式 SKIP；CI 用 ZLSTACK_REQUIRE_DPDK=1 提升为硬门禁。
step "4/12 DPDK backend compile gate"
if ! run_stage dpdk-gate-selftest scripts/gate/check_dpdk_compile.sh --self-test; then
    fail "DPDK gate self-test failed (log: $RUN_DIR/dpdk-gate-selftest.log)"
    tail -30 "$RUN_DIR/dpdk-gate-selftest.log" >&2
    exit 14
fi
pass "DPDK gate self-test passed"
dpdk_gate_args=()
if [[ "${ZLSTACK_REQUIRE_DPDK:-0}" == "1" ]]; then
    dpdk_gate_args+=(--require-dpdk)
fi
if ! run_stage dpdk-compile scripts/gate/check_dpdk_compile.sh "${dpdk_gate_args[@]}"; then
    fail "DPDK backend compile gate failed (log: $RUN_DIR/dpdk-compile.log)"
    tail -40 "$RUN_DIR/dpdk-compile.log" >&2
    exit 14
fi
# 显式回显契约行，保证 SKIP 不是"静默通过"而是可对账的记录。
grep '^DPDK_COMPILE_GATE=' "$RUN_DIR/dpdk-compile.log" || true

step "5/12 benchmark gate self-test"
if ! run_stage benchmark-gate-selftest scripts/gate/test_benchmark_gate.sh; then
    fail "benchmark gate self-test failed (log: $RUN_DIR/benchmark-gate-selftest.log)"
    tail -30 "$RUN_DIR/benchmark-gate-selftest.log" >&2
    exit 4
fi
pass "benchmark gate self-test passed"
# 3.11+ 的 discover 只递归可导入包；scripts/ 与 scripts/soak/ 均无 __init__.py，
# 必须把 start/top-level 都指向测试所在目录，否则会 NO TESTS RAN 静默空跑。
if ! run_stage soak-contract-selftest python3 -m unittest discover -s scripts/soak -t scripts/soak -p 'test_soak_48h*.py'; then
    fail "soak fault-injection tests failed (log: $RUN_DIR/soak-contract-selftest.log)"
    cat "$RUN_DIR/soak-contract-selftest.log" >&2
    exit 4
fi
pass "soak runner and JSON fault-injection tests passed"
if ! run_stage soak-resource-selftest python3 -m unittest discover -s scripts/gate -t scripts/gate -p 'test_*conservation.py'; then
    fail "conservation sampler tests failed (log: $RUN_DIR/soak-resource-selftest.log)"
    cat "$RUN_DIR/soak-resource-selftest.log" >&2
    exit 4
fi
if ! run_stage soak-reclaim-selftest python3 scripts/chaos/test_chaos_app_reclaim_gate.py; then
    fail "reclaim gate tests failed (log: $RUN_DIR/soak-reclaim-selftest.log)"
    cat "$RUN_DIR/soak-reclaim-selftest.log" >&2
    exit 4
fi
if ! run_stage soak-cq-selftest python3 scripts/gate/test_sample_cq_pipeline.py; then
    fail "CQ sampler tests failed (log: $RUN_DIR/soak-cq-selftest.log)"
    cat "$RUN_DIR/soak-cq-selftest.log" >&2
    exit 4
fi
if ! run_stage soak-shm-selftest python3 scripts/gate/test_sample_shm_rx_ring.py; then
    fail "SHM sampler tests failed (log: $RUN_DIR/soak-shm-selftest.log)"
    cat "$RUN_DIR/soak-shm-selftest.log" >&2
    exit 4
fi
pass "conservation and reclaim gate tests passed"

step "6/12 zlstack/zlink boundary audit"
if ! run_stage boundary-audit scripts/gate/audit_app_ipc_deps.sh --strict; then
    fail "boundary audit failed (log: $RUN_DIR/boundary-audit.log)"
    cat "$RUN_DIR/boundary-audit.log" >&2
    exit 5
fi
pass "boundary audit passed"

step "7/12 git diff --check"
if ! run_stage diff-check git diff --check HEAD; then
    fail "diff --check failed (log: $RUN_DIR/diff-check.log)"
    cat "$RUN_DIR/diff-check.log" >&2
    exit 6
fi
pass "diff --check passed"

step "8/12 scripts README index consistency"
if ! run_stage scripts-index scripts/zlstack.sh list --check; then
    fail "scripts index drift detected (log: $RUN_DIR/scripts-index.log)"
    cat "$RUN_DIR/scripts-index.log" >&2
    exit 10
fi
pass "every script under scripts/ is indexed in scripts/README.md"
if ! run_stage start-guard bash scripts/ops/test_start_guard.sh; then
    fail "startup guard regression failed (log: $RUN_DIR/start-guard.log)"
    cat "$RUN_DIR/start-guard.log" >&2
    exit 10
fi
pass "startup guard regression passed"
if ! run_stage owned-process python3 scripts/ops/test_owned_process.py; then
    fail "owned process regression failed (log: $RUN_DIR/owned-process.log)"
    cat "$RUN_DIR/owned-process.log" >&2
    exit 10
fi
pass "owned process regression passed"
# HTTP/3 回退 worker 集成测试依赖 aioquic；CI 基础镜像默认没有该依赖，
# 缺失时显式 SKIP（写入 exit 记录，避免静默通过）。
if python3 -c 'import aioquic' >/dev/null 2>&1; then
    if ! run_stage h3-tls-worker python3 scripts/bench/h2h3/test_h3_tls_worker.py; then
        fail "HTTP/3 TLS worker integration tests failed (log: $RUN_DIR/h3-tls-worker.log)"
        cat "$RUN_DIR/h3-tls-worker.log" >&2
        exit 10
    fi
    pass "HTTP/3 TLS worker integration tests passed"
else
    printf '%s\n' 0 > "$RUN_DIR/h3-tls-worker.exit"
    printf 'SKIP: aioquic 未安装，跳过 HTTP/3 worker 集成测试\n'
fi
if ! run_stage lend-audit-validator python3 scripts/chaos/test_lend_audit_validator.py; then
    fail "lend-audit validator tests failed (log: $RUN_DIR/lend-audit-validator.log)"
    cat "$RUN_DIR/lend-audit-validator.log" >&2
    exit 10
fi
pass "lend-audit validator tests passed"
if ! run_stage sync-zlbench bash scripts/gate/test_sync_zlbench.sh; then
    fail "zlbench sync tests failed (log: $RUN_DIR/sync-zlbench.log)"
    cat "$RUN_DIR/sync-zlbench.log" >&2
    exit 10
fi
pass "zlbench sync tests passed"

step "9/12 config reference freshness"
if ! run_stage config-reference python3 scripts/lib/gen_config_reference.py --check; then
    fail "docs/CONFIG_REFERENCE.md is stale (log: $RUN_DIR/config-reference.log)"
    cat "$RUN_DIR/config-reference.log" >&2
    exit 11
fi
pass "docs/CONFIG_REFERENCE.md matches src/config.zig"

step "10/12 documentation relative links"
if ! run_stage doc-links python3 scripts/gate/check_doc_links.py; then
    fail "broken relative documentation links (log: $RUN_DIR/doc-links.log)"
    cat "$RUN_DIR/doc-links.log" >&2
    exit 12
fi
pass "all relative Markdown links resolve"

step "11/12 hardcoded private-network literals"
if ! run_stage hardcoded-nets python3 scripts/gate/check_hardcoded_nets.py; then
    fail "hardcoded private-network literals found (log: $RUN_DIR/hardcoded-nets.log)"
    cat "$RUN_DIR/hardcoded-nets.log" >&2
    exit 13
fi
pass "every RFC1918 literal is env-overridable"

step "12/12 zlstack-cli 静态契约（跨仓键名 + 渲染缓冲区）"
# CLI 解析但 daemon 从未输出的键会静默读成 0（并让健康判定报 HEALTHY），
# 运行时看不出来。同一条 print 里复用格式化缓冲区则把计数显示成残值。
# 两者都是纯静态可判定的跨仓/渲染契约，此处 fail-closed。
# 并列 checkout 不存在时降级为 skip（不阻断单仓 CI）。
if [[ -d "${ZLSTACK_CLI_DIR:-../zlstack-cli}/src" ]]; then
    if ! run_stage cli-key-contract python3 scripts/gate/check_cli_daemon_key_contract.py \
            --cli-src "${ZLSTACK_CLI_DIR:-../zlstack-cli}/src" --daemon-src src; then
        fail "zlstack-cli 与 daemon 出现跨仓键名漂移（log: $RUN_DIR/cli-key-contract.log）"
        cat "$RUN_DIR/cli-key-contract.log" >&2
        exit 15
    fi
    pass "CLI 解析的每一个键在 daemon 侧都有出处"
    if [[ -f "${ZLSTACK_CLI_DIR:-../zlstack-cli}/scripts/check_render_alias.py" ]]; then
        if ! run_stage cli-render-alias python3 "${ZLSTACK_CLI_DIR:-../zlstack-cli}/scripts/check_render_alias.py" \
                "${ZLSTACK_CLI_DIR:-../zlstack-cli}/src"; then
            fail "zlstack-cli 渲染调用复用缓冲区，计数会被后来者覆写（log: $RUN_DIR/cli-render-alias.log）"
            cat "$RUN_DIR/cli-render-alias.log" >&2
            exit 16
        fi
        pass "CLI 渲染调用的计数缓冲区互不重叠"
    else
        printf '%s\n' 0 > "$RUN_DIR/cli-render-alias.exit"
        printf '[\xe2\x8a\x85] zlstack-cli 未提供 check_render_alias.py，跳过渲染缓冲区检查\n'
    fi
else
    printf '%s\n' 0 > "$RUN_DIR/cli-key-contract.exit"
    printf '%s\n' 0 > "$RUN_DIR/cli-render-alias.exit"
    printf '[\xe2\x8a\x85] zlstack-cli 未并列 checkout，跳过 CLI 静态契约检查\n'
fi

if [[ "$DO_REGRESSION" == true ]]; then
    step "Optional regression_test.sh (network/SUT)"
    if ! run_stage regression scripts/gate/regression_test.sh; then
        fail "regression failed (log: $RUN_DIR/regression.log)"
        tail -40 "$RUN_DIR/regression.log" >&2
        exit 7
    fi
    pass "regression passed"
fi
if [[ "$DO_CONN_CAP" == true ]]; then
    step "Optional conn-capacity benchmark (network/SUT)"
    if ! run_stage conn-capacity scripts/bench/http/benchmark_conn_capacity.sh --scenario c --gradients 10000,20000 --duration 20 --restart-between-gradients true; then
        fail "conn-capacity failed (log: $RUN_DIR/conn-capacity.log)"
        tail -30 "$RUN_DIR/conn-capacity.log" >&2
        exit 7
    fi
    pass "conn-capacity passed"
fi
if [[ "$DO_RATE_1000" == true || "$DO_CONN_CAP" == true ]]; then
    step "Optional 1000 RPS benchmark (network/SUT)"
    if ! run_stage rate-1000 scripts/gate/test_rate_1000.sh; then
        fail "1000 RPS benchmark failed (log: $RUN_DIR/rate-1000.log)"
        tail -30 "$RUN_DIR/rate-1000.log" >&2
        exit 8
    fi
    pass "1000 RPS benchmark passed"
fi
if [[ "$DO_MULTI_APP" == true ]]; then
    step "Optional multi-App benchmark (network/SUT)"
    if ! run_stage multi-app scripts/bench/http/benchmark_multi_app.sh; then
        fail "multi-App benchmark failed (log: $RUN_DIR/multi-app.log)"
        tail -30 "$RUN_DIR/multi-app.log" >&2
        exit 9
    fi
    pass "multi-App benchmark passed"
fi
if [[ "$DO_REBUILD_CANDIDATE" == true ]]; then
    step "Optional candidate archive and independent clean rebuild verification"
    if ! run_stage candidate-archive scripts/gate/archive_candidate.sh "$RUN_DIR/candidate_archive"; then
        fail "candidate archive failed (log: $RUN_DIR/candidate-archive.log)"
        tail -30 "$RUN_DIR/candidate-archive.log" >&2
        exit 17
    fi
    if ! run_stage candidate-rebuild scripts/gate/rebuild_candidate.sh "$RUN_DIR/candidate_archive" "$RUN_DIR/rebuilt_artifacts"; then
        fail "candidate independent rebuild failed (log: $RUN_DIR/candidate-rebuild.log)"
        tail -30 "$RUN_DIR/candidate-rebuild.log" >&2
        exit 18
    fi
    if ! run_stage candidate-rebuild-tests scripts/gate/test_rebuild_candidate.sh; then
        fail "candidate rebuild tests failed (log: $RUN_DIR/candidate-rebuild-tests.log)"
        tail -30 "$RUN_DIR/candidate-rebuild-tests.log" >&2
        exit 19
    fi
    pass "candidate archive, independent clean rebuild, and contract tests verified"
fi

FINISHED=true
pass "CI gate all requested stages passed (artifacts: $RUN_DIR)"
exit 0
