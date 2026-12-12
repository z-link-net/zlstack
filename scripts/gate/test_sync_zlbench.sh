#!/usr/bin/env bash
# test_sync_zlbench.sh
# lib/sync_zlbench.sh 的离线自测：用桩 ssh/scp 模拟发压机，覆盖六个同步分支 + 参数保护 + 调用方接线。
#
# 为什么需要桩：发压机（GEN1/GEN2）不在网上时无法端到端验证，而“存在即跳过”这类缺陷恰好只在
# 远端已有旧引擎时暴露，必须能离线构造该状态。桩把 ssh 远端命令与 scp 目标重定向到临时目录。
#
# 用法：./scripts/gate/test_sync_zlbench.sh          # 全量断言，FAIL>0 则退出非零
# 退出码：0=全部通过；1=有断言失败。
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LIB="${SCRIPT_DIR}/../lib/sync_zlbench.sh"
MULTI="${SCRIPT_DIR}/../bench/http/run_6ip_multi_bench.sh"
H2="${SCRIPT_DIR}/../bench/h2h3/run_6ip_h2_bench.sh"
[[ -f "$LIB" ]] || { echo "FAIL: 找不到 $LIB"; exit 1; }

WORK="$(mktemp -d /tmp/synczl.XXXXXX)"
trap 'rm -rf "$WORK"' EXIT
STUB="$WORK/stub"; FAKE="$WORK/remote"
mkdir -p "$STUB" "$FAKE/usr/local/bin" "$WORK/local"
export FAKE

# 桩 ssh：调用形态固定为 `ssh <选项...> root@HOST "命令"`，取最后两个参数；
# 把远端路径映射进 FAKE 后在本地执行，等价于“在那台发压机上跑这条命令”。
cat > "$STUB/ssh" <<'STUB'
#!/usr/bin/env bash
host="${@: -2:1}"
cmd="${@: -1}"
[[ "$host" != *"@"* ]] && exit 2
sed 's#/usr/local/bin/#'$FAKE'/usr/local/bin/#g' <<<"$cmd" | bash
STUB

# 桩 scp：FAIL_COPY=1 模拟传输失败；CORRUPT=1 模拟“传输报成功但落盘内容不对”。
# 两者都必须 export，否则看不见于子进程。每次拷贝追加到 FAKE/copies 供断言。
cat > "$STUB/scp" <<'STUB'
#!/usr/bin/env bash
[[ "${FAIL_COPY:-0}" == "1" ]] && exit 1
last="${@: -1}"
src="${@: -2:1}"
dst="${last#*:}"
mkdir -p "$(dirname "$FAKE$dst")"
if [[ "${CORRUPT:-0}" == "1" ]]; then printf 'stale-on-write\n' > "$FAKE$dst"; else cp "$src" "$FAKE$dst"; fi
echo "COPY" >> "$FAKE/copies"
exit 0
STUB
chmod +x "$STUB/ssh" "$STUB/scp"
export PATH="$STUB:$PATH"

# 桩主机地址用 TEST-NET-1（192.0.2.0/24，文档专用段）：既不命中私有网段静态检查，
# 也保证不会被当成真实发压机地址误读。
STUB_HOST="192.0.2.9"

pass=0; fail=0
check() { # <描述> <期望 rc> <期望是否发生拷贝 yes/no>
    local desc="$1" want_rc="$2" want_cp="$3" got_cp rc
    sync_zlbench_to "$STUB_HOST" >/dev/null 2>&1; rc=$?
    got_cp=$([[ -f "$FAKE/copies" ]] && echo yes || echo no)
    rm -f "$FAKE/copies"
    if [[ "$rc" == "$want_rc" && "$got_cp" == "$want_cp" ]]; then
        echo "  PASS  $desc (rc=$rc, copy=$got_cp)"; pass=$((pass+1))
    else
        echo "  FAIL  $desc: rc=$rc(want $want_rc) copy=$got_cp(want $want_cp)"; fail=$((fail+1))
    fi
}

printf 'engine-v1\n' > "$WORK/local/zlbench"
export ZLBENCH_BIN="$WORK/local/zlbench"
export SSH_CMD="ssh -b 1.2.3.4 -o StrictHostKeyChecking=no"
export SSH_BIND_IP="1.2.3.4"
# shellcheck disable=SC1090
source "$LIB"

echo "== sync_zlbench_to 分支 =="
rm -f "$FAKE/usr/local/bin/zlbench";                  check "远端缺失 → 安装并对齐"                 0 yes
printf 'engine-v1\n'  > "$FAKE/usr/local/bin/zlbench"; check "远端已一致 → 不重复拷贝"               0 no
printf 'OLD-ENGINE\n' > "$FAKE/usr/local/bin/zlbench"; check "远端旧版 → 重装并对齐（核心场景）"      0 yes
export FAIL_COPY=1;  printf 'OLD-ENGINE\n' > "$FAKE/usr/local/bin/zlbench"; check "scp 失败 → 返回 1，调用方回退备选引擎" 1 no;  export FAIL_COPY=0
export CORRUPT=1;    printf 'OLD-ENGINE\n' > "$FAKE/usr/local/bin/zlbench"; check "拷成功但内容不符 → 回读校验拦下"      1 yes; export CORRUPT=0
ZLBENCH_BIN="$WORK/local/nonexistent";                 check "本地未构建 → 返回 1"                   1 no
ZLBENCH_BIN="$WORK/local/zlbench"

echo "-- 参数缺失保护 --"
( unset ZLBENCH_BIN; sync_zlbench_to "$STUB_HOST" ) >/dev/null 2>&1
[[ $? -ne 0 ]] && { echo "  PASS  缺 ZLBENCH_BIN 时报错退出"; pass=$((pass+1)); } || { echo "  FAIL  缺 ZLBENCH_BIN 未拦住"; fail=$((fail+1)); }
( sync_zlbench_to ) >/dev/null 2>&1
[[ $? -ne 0 ]] && { echo "  PASS  缺 host 时报错退出"; pass=$((pass+1)); } || { echo "  FAIL  缺 host 未拦住"; fail=$((fail+1)); }

echo "== 调用方接线 =="
for p in "$MULTI" "$H2"; do
    f="$(basename "$p")"
    if bash -n "$p"; then echo "  PASS  bash -n $f"; pass=$((pass+1)); else echo "  FAIL  bash -n $f"; fail=$((fail+1)); fi
    if grep -q 'source "${ROOT_DIR}/scripts/lib/sync_zlbench.sh"' "$p" && grep -q 'sync_zlbench_to "${GEN1}"' "$p"; then
        echo "  PASS  $f 已接哈希同步"; pass=$((pass+1))
    else
        echo "  FAIL  $f 未接哈希同步"; fail=$((fail+1))
    fi
    # 存在性判定必须彻底移除：留着就等于“装过就永不更新”的老行为复活
    if grep -q 'test -x /usr/local/bin/zlbench' "$p"; then
        echo "  FAIL  $f 仍残留存在性判定"; fail=$((fail+1))
    else
        echo "  PASS  $f 旧存在性判定已移除"; pass=$((pass+1))
    fi
done
if bash -n "$LIB"; then echo "  PASS  bash -n lib/sync_zlbench.sh"; pass=$((pass+1)); else echo "  FAIL  库语法"; fail=$((fail+1)); fi

echo "SYNC_TEST_RESULT: PASS=$pass FAIL=$fail"
[[ $fail -eq 0 ]]
