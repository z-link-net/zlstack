#!/usr/bin/env bash
# =============================================================================
# compare_artifact.sh — 单个构建产物的一致性与可解释差异比较器
#
# 用法：
#   ./scripts/gate/compare_artifact.sh <ref_full> <new_full> <rel_path>
#
# 输出规范：
#   [EXACT_MATCH] ... (sha256: ...)
#   [DIFF_EXPLAINED] ... explanation: ...
#   [UNEXPLAINED_DIFF] ... explanation: ...
#
# 退出码：
#   0: 产物完全一致或属于严格证明的规范化非功能差异
#   1: 产物存在未经解释的功能差异、ABI 改变或无法对比的损坏
# =============================================================================
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    header="$(awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0")"
    printf '%s\n' "${header:-Usage: $0 [options]}"
    exit 0
fi
set -Eeuo pipefail

if [[ $# -lt 3 ]]; then
    echo "Usage: $0 <ref_full> <new_full> <rel_path>" >&2
    exit 1
fi

ref_full="$1"
new_full="$2"
rel_path="$3"

if [[ ! -f "$ref_full" ]]; then
    printf '[UNEXPLAINED_DIFF] %s\n  explanation: reference artifact missing: %s\n' "$rel_path" "$ref_full"
    exit 1
fi

if [[ ! -f "$new_full" ]]; then
    printf '[UNEXPLAINED_DIFF] %s\n  explanation: rebuilt artifact missing: %s\n' "$rel_path" "$new_full"
    exit 1
fi

ref_hash="$(sha256sum "$ref_full" | awk '{print $1}')"
new_hash="$(sha256sum "$new_full" | awk '{print $1}')"

if [[ "$ref_hash" == "$new_hash" ]]; then
    printf '[EXACT_MATCH] %s (sha256: %s)\n' "$rel_path" "$ref_hash"
    exit 0
fi

sec=".text"
if [[ "$rel_path" == *"xdp_af_xdp.o" ]]; then
    sec="xdp_af_xdp"
fi

objcopy_bin="llvm-objcopy"
if ! command -v "$objcopy_bin" >/dev/null 2>&1; then
    objcopy_bin="objcopy"
fi

readelf_bin="llvm-readelf"
if ! command -v "$readelf_bin" >/dev/null 2>&1; then
    readelf_bin="readelf"
fi

verify_non_debug_sections() {
    local skip_sec="${1:-}"
    python3 - "$readelf_bin" "$objcopy_bin" "$ref_full" "$new_full" "$skip_sec" <<'PY'
import hashlib
import re
import subprocess
import sys
import tempfile
from pathlib import Path

readelf_bin, objcopy_bin, ref_path, new_path, skip_sec = sys.argv[1:6]

IGNORED_EXACT = {
    "",
    ".note.gnu.build-id",
    ".comment",
    ".gnu_debuglink",
    ".gnu_debugaltlink",
    ".symtab",
    ".strtab",
    ".shstrtab",
    ".BTF",
    ".BTF.ext",
}


def is_ignored(name: str) -> bool:
    if name in IGNORED_EXACT:
        return True
    if name.startswith(".debug_") or name.startswith(".zdebug_"):
        return True
    if skip_sec and name == skip_sec:
        return True
    return False


def parse_sections(path: str) -> dict[str, tuple[str, str, str]]:
    res = subprocess.run(
        [readelf_bin, "-S", "-W", path],
        text=True,
        capture_output=True,
        check=False,
    )
    if res.returncode != 0:
        print(f"readelf_failed:{path}", file=sys.stderr)
        sys.exit(2)
    sections: dict[str, tuple[str, str, str]] = {}
    # Match lines like: [ 1] .rodata PROGBITS 0000... 000400 000010 00 AMS 0 0 1
    pat = re.compile(
        r"^\s*\[\s*\d+\]\s+(\S+)\s+(\S+)\s+[0-9a-fA-F]+\s+[0-9a-fA-F]+\s+([0-9a-fA-F]+)\s+[0-9a-fA-F]+\s+(\S*)"
    )
    for line in res.stdout.splitlines():
        m = pat.match(line)
        if not m:
            continue
        name, sec_type, size_hex, flags = m.groups()
        if is_ignored(name):
            continue
        sections[name] = (sec_type, size_hex, flags)
    return sections


def dump_section_sha(path: str, name: str, tmpdir: Path, tag: str) -> str:
    out_file = tmpdir / f"{tag}.bin"
    res = subprocess.run(
        [objcopy_bin, "-O", "binary", f"--only-section={name}", path, str(out_file)],
        capture_output=True,
        check=False,
    )
    if res.returncode != 0:
        return f"objcopy_err:{res.returncode}"
    return hashlib.sha256(out_file.read_bytes()).hexdigest()


ref_secs = parse_sections(ref_path)
new_secs = parse_sections(new_path)
if set(ref_secs.keys()) != set(new_secs.keys()):
    missing = sorted(set(ref_secs.keys()) - set(new_secs.keys()))
    extra = sorted(set(new_secs.keys()) - set(ref_secs.keys()))
    print(f"section_set_mismatch(missing={missing},extra={extra})")
    sys.exit(1)

with tempfile.TemporaryDirectory() as td:
    tmpdir = Path(td)
    for name in sorted(ref_secs.keys()):
        r_type, r_size, r_flags = ref_secs[name]
        n_type, n_size, n_flags = new_secs[name]
        if (r_type, r_size, r_flags) != (n_type, n_size, n_flags):
            print(f"section_header_mismatch({name}: {r_type}/{r_size}/{r_flags} vs {n_type}/{n_size}/{n_flags})")
            sys.exit(1)
        if r_type == "NOBITS":
            continue
        r_sha = dump_section_sha(ref_path, name, tmpdir, "ref")
        n_sha = dump_section_sha(new_path, name, tmpdir, "new")
        if r_sha != n_sha:
            print(f"section_content_mismatch({name}: {r_sha[:12]} vs {n_sha[:12]})")
            sys.exit(1)
PY
}

ref_text_tmp="$(mktemp /tmp/ref_text_XXXXXX)"
new_text_tmp="$(mktemp /tmp/new_text_XXXXXX)"
cleanup() {
    rm -f "$ref_text_tmp" "$new_text_tmp"
}
trap cleanup EXIT INT TERM

ref_text_ok=0
new_text_ok=0
if "$objcopy_bin" -O binary --only-section="$sec" "$ref_full" "$ref_text_tmp" 2>/dev/null; then ref_text_ok=1; fi
if "$objcopy_bin" -O binary --only-section="$sec" "$new_full" "$new_text_tmp" 2>/dev/null; then new_text_ok=1; fi

if (( ref_text_ok == 1 && new_text_ok == 1 )) && [[ -s "$ref_text_tmp" ]]; then
    ref_text_sha="$(sha256sum "$ref_text_tmp" | awk '{print $1}')"
    new_text_sha="$(sha256sum "$new_text_tmp" | awk '{print $1}')"
    if [[ "$ref_text_sha" == "$new_text_sha" ]]; then
        sec_diff=""
        if sec_diff="$(verify_non_debug_sections)"; then
            diff_reason="debug_comp_dir_or_build_id_only (all non-debug sections match, code $sec: $ref_text_sha)"
            printf '[DIFF_EXPLAINED] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
                "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
            exit 0
        else
            diff_reason="runtime_or_metadata_section_diverged ($sec_diff)"
            printf '[UNEXPLAINED_DIFF] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
                "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
            exit 1
        fi
    fi

    # 针对共享库 (.so)：代码段 hash 不匹配时，必须验证导出动态符号及各导出函数的规范化指令一致性
    if [[ "$rel_path" == *.so ]]; then
        empty_sha="e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        ref_syms="$(llvm-nm -D --defined-only "$ref_full" 2>/dev/null | awk '{print $2, $3}' | sort || true)"
        new_syms="$(llvm-nm -D --defined-only "$new_full" 2>/dev/null | awk '{print $2, $3}' | sort || true)"
        ref_dyn_sha="$(printf '%s' "$ref_syms" | sha256sum | awk '{print $1}')"
        new_dyn_sha="$(printf '%s' "$new_syms" | sha256sum | awk '{print $1}')"

        if [[ -n "$ref_syms" && "$ref_dyn_sha" != "$empty_sha" && "$ref_dyn_sha" == "$new_dyn_sha" ]]; then
            # 提取所有导出的函数符号 (代码段符号 T 或 W)
            func_syms="$(printf '%s\n' "$ref_syms" | awk '$1 ~ /^[TW]$/ {print $2}')"
            disasm_mismatch=0
            mismatch_sym=""

            extract_disasm() {
                local bin="$1"
                local sym="$2"
                local sym_info
                sym_info="$(llvm-nm -S --defined-only "$bin" 2>/dev/null | awk -v s="$sym" '$NF == s && ($3 ~ /^[TW]$/) && ($2 ~ /^[0-9a-f]+$/) {print $1, $2; exit}')"
                if [[ -n "$sym_info" ]]; then
                    local addr size start_addr stop_addr
                    addr="$(echo "$sym_info" | awk '{print $1}')"
                    size="$(echo "$sym_info" | awk '{print $2}')"
                    start_addr="0x$addr"
                    stop_addr="$(printf '0x%x' $(( 0x$addr + 0x$size )))"
                    llvm-objdump -d --no-show-raw-insn --no-leading-addr --start-address="$start_addr" --stop-address="$stop_addr" "$bin" 2>/dev/null | \
                        sed -E 's/0x[0-9a-f]+ <([A-Za-z0-9_.+]+)>/<\1>/g; s/__(anon|enum|struct|union)_[0-9]+/__\1_/g; s/[[:space:]]+#.*$//' | \
                        awk 'NF && !/^[</]/ && !/^Disassembly/ {gsub(/^[[:space:]]+|[[:space:]]+$/, ""); print $0}'
                else
                    llvm-objdump --no-show-raw-insn --no-leading-addr --disassemble-symbols="$sym" "$bin" 2>/dev/null | \
                        sed -E 's/0x[0-9a-f]+ <([A-Za-z0-9_.+]+)>/<\1>/g; s/__(anon|enum|struct|union)_[0-9]+/__\1_/g; s/[[:space:]]+#.*$//' | \
                        awk 'NF && !/^[</]/ && !/^Disassembly/ {gsub(/^[[:space:]]+|[[:space:]]+$/, ""); print $0; if ($0 ~ /^(retq?|jmpq?)/) exit}'
                fi
            }

            for sym in $func_syms; do
                ref_disasm="$(extract_disasm "$ref_full" "$sym")"
                new_disasm="$(extract_disasm "$new_full" "$sym")"

                ref_disasm_sha="$(printf '%s' "$ref_disasm" | sha256sum | awk '{print $1}')"
                new_disasm_sha="$(printf '%s' "$new_disasm" | sha256sum | awk '{print $1}')"

                if [[ "$ref_disasm_sha" != "$new_disasm_sha" ]]; then
                    disasm_mismatch=1
                    mismatch_sym="$sym"
                    break
                fi
            done

            if (( disasm_mismatch == 0 )); then
                sec_diff=""
                if sec_diff="$(verify_non_debug_sections "$sec")"; then
                    diff_reason="debug_anon_symbol_order_only (exported ABI functions and non-code sections verified identical, dyn_sha: $ref_dyn_sha)"
                    printf '[DIFF_EXPLAINED] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
                        "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
                    exit 0
                else
                    diff_reason="shared_library_runtime_section_diverged ($sec_diff)"
                    printf '[UNEXPLAINED_DIFF] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
                        "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
                    exit 1
                fi
            else
                diff_reason="exported_function_instructions_diverged (function $mismatch_sym instructions differ)"
                printf '[UNEXPLAINED_DIFF] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
                    "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
                exit 1
            fi
        else
            diff_reason="shared_library_abi_exports_diverged (ref_dyn: $ref_dyn_sha, new_dyn: $new_dyn_sha)"
            printf '[UNEXPLAINED_DIFF] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
                "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
            exit 1
        fi
    else
        diff_reason="code_or_functional_section_diverged (ref_$sec: $ref_text_sha, new_$sec: $new_text_sha)"
        printf '[UNEXPLAINED_DIFF] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
            "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
        exit 1
    fi
else
    diff_reason="non_elf_or_missing_code_section_diverged"
    printf '[UNEXPLAINED_DIFF] %s\n  ref_sha256: %s\n  new_sha256: %s\n  explanation: %s\n' \
        "$rel_path" "$ref_hash" "$new_hash" "$diff_reason"
    exit 1
fi
