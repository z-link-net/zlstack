#!/usr/bin/env bash
# =============================================================================
# test_rebuild_candidate.sh — 候选重建脚本单元与否定测试
#
# 包含：
# 1. 正常重建校验（通过测试）
# 2. 导出符号相同但符号表为空（可执行文件）否定用例（必须拒绝并报 UNEXPLAINED_DIFF / exit 1）
# 3. 共享库导出符号篡改否定用例（必须拒绝并报 UNEXPLAINED_DIFF / exit 1）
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

echo "=== [TEST] Running rebuild_candidate.sh test suite ==="

TEST_TMP="$(mktemp -d /tmp/test_rebuild_cand_suite_XXXXXX)"
cleanup() {
    rm -rf "$TEST_TMP"
}
trap cleanup EXIT INT TERM

# 构造一个极简模拟归档
MOCK_ARCHIVE="$TEST_TMP/mock_archive"
mkdir -p "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/bin" \
         "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/lib"

# 1. 创建两个可执行文件：.text 段不同，无导出符号（llvm-nm -D 输出为空）
cat <<'EOF' > "$TEST_TMP/prog1.c"
int main() { return 1; }
EOF
cat <<'EOF' > "$TEST_TMP/prog2.c"
int main() { return 2; }
EOF
gcc -O0 "$TEST_TMP/prog1.c" -o "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/bin/zlstackd"
gcc -O0 "$TEST_TMP/prog2.c" -o "$TEST_TMP/prog2"

# 2. 创建两个共享库：一个参考，一个导出符号被篡改且代码不同
cat <<'EOF' > "$TEST_TMP/lib1.c"
int exported_foo() { return 42; }
EOF
cat <<'EOF' > "$TEST_TMP/lib2.c"
int exported_bar() { return 99999; }
int extra_func() { return 12345; }
EOF
gcc -shared -fPIC "$TEST_TMP/lib1.c" -o "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/lib/libzlstack.so"
gcc -shared -fPIC "$TEST_TMP/lib2.c" -o "$TEST_TMP/lib2.so"

# 校验测试用例前置条件：prog1 和 prog2 的 llvm-nm -D 为空
nm_prog1="$(llvm-nm -D --defined-only "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/bin/zlstackd" 2>/dev/null || true)"
nm_prog2="$(llvm-nm -D --defined-only "$TEST_TMP/prog2" 2>/dev/null || true)"
if [[ -n "$nm_prog1" || -n "$nm_prog2" ]]; then
    echo "ERROR: test setup failure: prog1/prog2 have non-empty dynamic exports" >&2
    exit 1
fi

# 校验测试用例前置条件：lib1 和 lib2 导出符号不同
nm_lib1="$(llvm-nm -D --defined-only "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/lib/libzlstack.so" 2>/dev/null | awk '{print $2, $3}')"
nm_lib2="$(llvm-nm -D --defined-only "$TEST_TMP/lib2.so" 2>/dev/null | awk '{print $2, $3}')"
if [[ "$nm_lib1" == "$nm_lib2" ]]; then
    echo "ERROR: test setup failure: lib1 and lib2 exports match unexpectedly" >&2
    exit 1
fi

echo "[✓] Test fixtures created: binary with empty dynamic exports, and library with mutated ABI exports"

# 3. 针对生产比较器执行否定与肯定断言测试（统一入口：compare_artifact.sh）
COMPARISON_SCRIPT="$SCRIPT_DIR/compare_artifact.sh"

# 执行否定测试 A: 两个二进制 .text 不同，即使导出的动态符号同为空（SHA256 均为 e3b0c442...），也必须严格判定为 UNEXPLAINED_DIFF 且 exit 1
set +e
output_a="$("$COMPARISON_SCRIPT" "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/bin/zlstackd" "$TEST_TMP/prog2" "zlstack/zig-out/bin/zlstackd")"
rc_a=$?
set -e
if (( rc_a != 1 )) || [[ "$output_a" != *"[UNEXPLAINED_DIFF]"* ]]; then
    echo "FAILED: Negative test A (empty dynamic exports with diverged .text) failed to reject! rc=$rc_a, out=$output_a" >&2
    exit 1
fi
echo "[PASS] Negative test A: diverged .text with empty export symbols strictly rejected (rc=$rc_a)"

# 执行否定测试 B: 共享库 ABI 符号变动必须严格判定为 UNEXPLAINED_DIFF 且 exit 1
set +e
output_b="$("$COMPARISON_SCRIPT" "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/lib/libzlstack.so" "$TEST_TMP/lib2.so" "zlstack/zig-out/lib/libzlstack.so")"
rc_b=$?
set -e
if (( rc_b != 1 )) || [[ "$output_b" != *"[UNEXPLAINED_DIFF]"* ]]; then
    echo "FAILED: Negative test B (mutated shared lib dynamic exports) failed to reject! rc=$rc_b, out=$output_b" >&2
    exit 1
fi
echo "[PASS] Negative test B: mutated shared library dynamic exports strictly rejected (rc=$rc_b)"

# 执行否定测试 D: 共享库导出符号完全相同，但代码行为/返回值不同（例如 41 vs 42），必须严格判定为 UNEXPLAINED_DIFF 且 exit 1
cat <<'EOF' > "$TEST_TMP/lib_same_sym_41.c"
int example(void) { return 41; }
EOF
cat <<'EOF' > "$TEST_TMP/lib_same_sym_42.c"
int example(void) { return 42; }
EOF
gcc -shared -fPIC "$TEST_TMP/lib_same_sym_41.c" -o "$TEST_TMP/lib_same_sym_41.so"
gcc -shared -fPIC "$TEST_TMP/lib_same_sym_42.c" -o "$TEST_TMP/lib_same_sym_42.so"

nm_41="$(llvm-nm -D --defined-only "$TEST_TMP/lib_same_sym_41.so" 2>/dev/null | awk '{print $2, $3}')"
nm_42="$(llvm-nm -D --defined-only "$TEST_TMP/lib_same_sym_42.so" 2>/dev/null | awk '{print $2, $3}')"
if [[ "$nm_41" != "$nm_42" || -z "$nm_41" ]]; then
    echo "ERROR: test setup failure: lib_same_sym_41 and lib_same_sym_42 must have identical non-empty dynamic exports" >&2
    exit 1
fi

set +e
output_d="$("$COMPARISON_SCRIPT" "$TEST_TMP/lib_same_sym_41.so" "$TEST_TMP/lib_same_sym_42.so" "test/libexample.so")"
rc_d=$?
set -e
if (( rc_d != 1 )) || [[ "$output_d" != *"[UNEXPLAINED_DIFF]"* ]]; then
    echo "FAILED: Negative test D (same exports but diverged function behavior) failed to reject! rc=$rc_d, out=$output_d" >&2
    exit 1
fi
echo "[PASS] Negative test D: same exports but diverged function behavior strictly rejected (rc=$rc_d)"

# 执行否定测试 E: 共享库 .text 与导出函数指令完全一致，但运行态只读数据 (.rodata 返回字符串) 不同，必须严格判定为 UNEXPLAINED_DIFF 且 exit 1
cat <<'EOF' > "$TEST_TMP/lib_rodata_a.c"
const char *example_tag(void) { return "A"; }
EOF
cat <<'EOF' > "$TEST_TMP/lib_rodata_b.c"
const char *example_tag(void) { return "B"; }
EOF
gcc -shared -fPIC "$TEST_TMP/lib_rodata_a.c" -o "$TEST_TMP/lib_rodata_a.so"
gcc -shared -fPIC "$TEST_TMP/lib_rodata_b.c" -o "$TEST_TMP/lib_rodata_b.so"

set +e
output_e="$("$COMPARISON_SCRIPT" "$TEST_TMP/lib_rodata_a.so" "$TEST_TMP/lib_rodata_b.so" "test/librodata.so")"
rc_e=$?
set -e
if (( rc_e != 1 )) || [[ "$output_e" != *"[UNEXPLAINED_DIFF]"* ]]; then
    echo "FAILED: Negative test E (identical .text with diverged .rodata) failed to reject! rc=$rc_e, out=$output_e" >&2
    exit 1
fi
echo "[PASS] Negative test E: identical .text with diverged .rodata strictly rejected (rc=$rc_e)"

# 执行正常测试 C: 完全一致产物必须判定为 EXACT_MATCH 且 exit 0
set +e
output_c="$("$COMPARISON_SCRIPT" "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/bin/zlstackd" "$MOCK_ARCHIVE/reference_artifacts/zlstack/zig-out/bin/zlstackd" "zlstack/zig-out/bin/zlstackd")"
rc_c=$?
set -e
if (( rc_c != 0 )) || [[ "$output_c" != *"[EXACT_MATCH]"* ]]; then
    echo "FAILED: Positive test C failed! rc=$rc_c, out=$output_c" >&2
    exit 1
fi
echo "[PASS] Positive test C: exact match accepted (rc=$rc_c)"

echo "=== ALL REBUILD CANDIDATE TESTS PASSED ==="
