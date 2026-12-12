#!/usr/bin/env python3
"""跨仓键名契约门禁：CLI 解析的每个键必须能在 daemon 侧找到出处。

背景（二次评估 P1）：CLI 曾长期解析 daemon 从不输出的键（`lend_hit` /
`lend_spill` / `show conn-stats`），命中率恒 0 却报 HEALTHY —— 静默失真比崩溃更贵。
本脚本把这类漂移变成 fail-closed 的门禁，而不是等运行时发现。

判定口径（两级）：
  strict  —— daemon **字符串字面量**里出现的键（`k=v` / `"k":` / 纯标识符字面量）。
             这是 daemon 真能打印出来的集合，缺失即为幽灵键（默认 fail-closed）。
  loose   —— daemon 源码任意标识符（含结构体字段名）。用于给 strict 的
             已知误报兜底，仅在 --loose-ok 时把 strict 缺失降为告警。

用法：
  python3 scripts/gate/check_cli_daemon_key_contract.py \
      --cli-src ../zlstack-cli/src --daemon-src src \
      --allowlist scripts/cli_daemon_key_allowlist.txt
  python3 scripts/gate/check_cli_daemon_key_contract.py --self-test   # 只验取键器
"""

from __future__ import annotations

import argparse
import os
import re
import sys

# CLI 侧“按键取值”的统一入口：第一个参数是数据文本，最后一个字符串字面量是键名。
#
# 为什么这里只列函数名、不靠“前缀匹配”：`extractJsonInt` 会抢在 `extractJsonIntOpt`
# 前面命中，而后续 `(` 对不上——旧正则因此把全部 `extractJsonIntOpt(...)` 静默丢弃
# （容量/环占用这类关键键从没进过门禁）。长名字必须排在短名字前面。
#
# 未纳入：renderStageLatencyLine / renderFullLatencyLine ——它们的最后一个字面量是
# 展示名而非 daemon 键名，强行纳入会把“显示文案”当成契约键，误报多于真阳性。
CALL_NAME_RE = re.compile(
    r"\b(parseKvIntOpt|parseKvString|parseKvInt|parseKv|findValInLine"
    r"|extractJsonIntOpt|extractJsonFloatOpt|extractJsonInt|extractJsonFloat"
    r"|intOrNa|qtyOrNa|kvValueInTokens|kvBoolInTokens)\s*\("
)
# 从实参里取键：取“最后一个长得像键名的字面量”，而不是“必须以字面量结尾”。
# 旧口径（末尾锚定）会漏掉 `qtyOrNa(&na[0], src, "rx_bytes", false)` 这类“键后面还跟着
# 开关参数”的包裹器：尾巴上的 `false` 不是字面量，整条调用被当成无键丢弃。
#
# 必须允许空字面量（`[^"\n]*` 而非 `+`）：`else ""` 后的那个收引号若不被当成
# 一个完整空串吃掉，下一个匹配就会把 `"tx_capacity"` 的开引号当收尾，整个键丢失。
KEY_LIT_RE = re.compile(r'"([^"\n]*)"')
KEY_SHAPE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# 字面量里的键：`key=`、`key:`、`"key":`（JSON 形式），以及整串就是标识符
#（daemon 用 writePipelineField(writer, "rx_packets", …) 这种形式逐个输出）。
KEY_EQ_COL_RE = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)"?\s*[:=]')
BARE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
STR_LIT_RE = re.compile(r'"((?:[^"\\]|\\.)*)"')
RAW_LINE_RE = re.compile(r"^\s*\\\\(.*)$")
IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def zig_files(root: str, skip_tests: bool):
    for dirpath, dirnames, names in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in (".zig-cache", "zig-out", "__pycache__")]
        for n in sorted(names):
            if not n.endswith(".zig"):
                continue
            if skip_tests and (n.endswith("_test.zig") or os.sep + "tests" + os.sep in os.path.join(dirpath, n)):
                continue
            yield os.path.join(dirpath, n)


def strip_test_tail(text: str) -> str:
    """CLI 各文件把测试放在尾部；测试里的样例键不参与契约（它们不是真实数据源）。"""
    idx = text.find("\ntest ")
    return text[:idx] if idx > 0 else text


def unescape(content: str) -> str:
    """把源码里的 \\n \\t \\" 还原成分隔符，避免 `a\\nb=` 被当成键 `nb`。"""
    return content.replace("\\n", " ").replace("\\t", " ").replace('\\"', '"')


def _paren_safe(src: str) -> str:
    """屏蔽字符串字面量与注释里的**括号**（其余字符原样保留，行号不变）。

    为什么不能直接把字符串内容抹成空格：要取的键就是字符串内容，抹掉后整扇门空转。
    只屏蔽 `(`/`)`：格式串里的 `(ALLOC -> CLOSE)` 不再干扰括号配平，而 `"rx_packets"`
    依旧可读。`\\` 行字符串与 `//` 注释同样只去掉括号/整段。
    """
    out = []
    i = 0
    n = len(src)
    while i < n:
        ch = src[i]
        if ch == "\\" and i + 1 < n and src[i + 1] == "\\":
            j = src.find("\n", i)
            j = n if j < 0 else j
            out.append(src[i:j].replace("(", " ").replace(")", " "))
            i = j
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            j = src.find("\n", i)
            j = n if j < 0 else j
            out.append(" " * (j - i))
            i = j
            continue
        if ch == '"':
            j = i + 1
            while j < n:
                if src[j] == "\\":
                    j += 2
                    continue
                if src[j] == '"':
                    break
                j += 1
            j = min(j + 1, n)
            out.append(src[i:j].replace("(", " ").replace(")", " "))
            i = j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def args_span(text: str, open_idx: int):
    r"""从左括号位置起按括号配平截取实参文本，返回 (实参文本, 结束偏移)。

    旧实现用 `\(([^)]*)\)` 取实参：嵌套括号（`parseKvInt(getX(a, "y"), "k")`、
    `if (...) .. else ..`）会在第一个 `)` 处断开，整条调用被静默丢弃。
    配平失败（字符串未屏蔽等奇异写法）返回 None，由调用方跳过而非误报。
    """
    depth = 0
    i = open_idx
    n = len(text)
    while i < n:
        c = text[i]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return text[open_idx + 1 : i], i + 1
        i += 1
    return None


def pick_key(args: str):
    """实参文本里最后一个“像键名”的字符串字面量（倒序取，排除展示文案）。"""
    for m in reversed(list(KEY_LIT_RE.finditer(args))):
        k = m.group(1)
        if "=" in k or " " in k or ":" in k:
            continue
        if KEY_SHAPE_RE.match(k):
            return k
    return None


def extract_keys(body: str):
    """从一段 CLI 源码里取出所有“按键取值”调用中的键名（带行号）。"""
    found = []
    # 先屏蔽字符串/注释里的括号：不屏蔽会被格式串带偏配平（取键仍能看到字面量）。
    masked = _paren_safe(body)
    for m in CALL_NAME_RE.finditer(masked):
        span = args_span(masked, m.end() - 1)
        if span is None:
            continue
        key = pick_key(span[0])
        if not key:
            continue
        found.append((key, masked[: m.start()].count("\n") + 1))
    return found


def cli_keys(cli_src: str):
    out = {}
    for path in zig_files(cli_src, skip_tests=False):
        body = strip_test_tail(open(path, encoding="utf-8").read())
        for key, line_no in extract_keys(body):
            out.setdefault(key, []).append((path, line_no))
    return out


# 取键器自身的用例：全是历史上真发生过的“静默漏提”。
# 这里不拦的话，“扫了 N 个键”其实可能是扫了 0 个，门禁看上去比实际绿。
_KEYS_MUST_HAVE = [
    # 长名字必须先匹配：旧正则把 extractJsonIntOpt 整个丢了
    ('extractJsonIntOpt(tx_json, "completion_ring_occupancy")', "completion_ring_occupancy"),
    ('const v = extractJsonIntOpt(queue_json, "rx_capacity") orelse 0;', "rx_capacity"),
    # nic 的 n/a 包裹器：键名藏在第三个参数
    ('out.print("{s}", .{ intOrNa(&na[2], stats_opt, "errors") });', "errors"),
    # top 的 pressure token 解析
    ('kvBoolInTokens(pressure, "production_enabled")', "production_enabled"),
    # 带后缀开关的包裹器：键不在实参末尾也得取到（旧“末尾锚定”口径会漏）
    ('qtyOrNa(&na[3], stats_opt, "tx_packets", false)', "tx_packets"),
    # 嵌套括号（含 `else ""` 这种空字面量）：旧 `[^)]*` 在第一个 `)` 就断，整条调用静默丢弃
    ('parseKvInt(if (multi) |m| m[0] else "", "tx_capacity")', "tx_capacity"),
    # 格式串里的括号不得带偏配平
    ('out.print("(ALLOC -> CLOSE) {s}\\n", .{x});\nparseKvInt(buf, "rx_packets")', "rx_packets"),
]

_KEYS_MUST_NOT = [
    # 函数定义自它自己的名字不是调用
    "pub fn parseKvInt(text: []const u8, key: []const u8) u64 {",
    # 没字面量键的调用（参数全是变量）不得凭空造键
    'intOrNa(buf, src, key);',
    # 展示名不是 daemon 键（这两类函数有意不纳入）
    'renderStageLatencyLine(content, "handler", "App HTTP Handler");',
]


def self_test() -> int:
    bad = []
    for src, want in _KEYS_MUST_HAVE:
        got = [k for k, _ in extract_keys(src)]
        if want not in got:
            bad.append(f"漏提键 {want!r} <- {src[:56]!r}（实际得到 {got}）")
    for src in _KEYS_MUST_NOT:
        got = [k for k, _ in extract_keys(src)]
        if got:
            bad.append(f"误提键 {got} <- {src[:56]!r}")

    # 布局解析器自身：拿不字段序列时，“布局一致”是假话。
    _DAEMON_SNAP = (
        "pub const StatsSnapshot = extern struct {\n"
        "    rx_packets: u64 = 0,\n"
        "    tx_packets: u64 = 0,\n"
        "    rx_bytes: u64 = 0,\n"
        "    tx_bytes: u64 = 0,\n"
        "    errors: u64 = 0,\n"
        "    session_lookup_hits: u64 = 0, // 后面的字段 CLI 不读\n"
        "};\n"
    )
    got = struct_fields_from_text(_DAEMON_SNAP, "StatsSnapshot")
    if got is None or len(got) != 6 or got[0] != ("rx_packets", "u64"):
        bad.append(f"布局解析失败（默认值/注释行被错吃）：{got}")
    if struct_fields_from_text(_DAEMON_SNAP, "NoSuchStruct") is not None:
        bad.append("布局解析：不存在的结构体名必须返回 None")

    cli_pre = [("rx_packets", "u64"), ("tx_bytes", "u64"), ("rx_bytes", "u64")]
    dm = got
    swapped = _diff_fields("t", cli_pre, dm, prefix=True)
    if not swapped:
        bad.append("同类型字段互换（rx_bytes/tx_bytes）没被拦下——这正是要防的那一类")
    ok_prefix = [("rx_packets", "u64"), ("tx_packets", "u64"), ("rx_bytes", "u64")]
    if _diff_fields("t", ok_prefix, dm, prefix=True):
        bad.append("前缀完全对齐却被报成不一致（误报会让门禁被关掉）")

    if bad:
        print("[FAIL] 取键器/布局解析器自检不通过（差集与布局对账结果不可信）:", file=sys.stderr)
        for b in bad:
            print(f"  {b}", file=sys.stderr)
        return 1
    print(f"[OK] 取键器与布局解析器自检通过（{len(_KEYS_MUST_HAVE)} 个必命中 / "
          f"{len(_KEYS_MUST_NOT)} 个不误提 / 4 项布局解析断言）")
    return 0


def daemon_literal_keys(daemon_src: str):
    keys = set()
    for path in zig_files(daemon_src, skip_tests=True):
        for line in open(path, encoding="utf-8"):
            code = line.split("//", 1)[0]
            chunks = [unescape(c) for c in STR_LIT_RE.findall(code)]
            raw = RAW_LINE_RE.match(line)
            if raw:
                chunks.append(unescape(raw.group(1)))
            for chunk in chunks:
                for tok in KEY_EQ_COL_RE.findall(chunk):
                    keys.add(tok)
                if BARE_IDENT_RE.match(chunk.strip()):
                    keys.add(chunk.strip())
    return keys


def daemon_all_tokens(daemon_src: str):
    toks = set()
    for path in zig_files(daemon_src, skip_tests=True):
        for line in open(path, encoding="utf-8"):
            code = line.split("//", 1)[0]
            for tok in IDENT_RE.findall(code):
                toks.add(tok)
    return toks


def load_allowlist(path: str):
    entries = {}
    if not path or not os.path.exists(path):
        return entries
    for line in open(path, encoding="utf-8"):
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        key = s.split()[0]
        entries[key] = s
    return entries


# ──────────────────────────────────────────────────────────────────────────
# stats.bin 字节布局跨仓校验
#
# 为什么放在本脚本：CLI 读 stats.bin 时靠一份镜像的 extern struct（不能跨仓 import）。
# 字段顺序变了而尺寸不变（同为 u64 的 rx_bytes/tx_bytes 互换）时，两侧都编译得过、
# 跑起来也不报错，只是读出一对“看上去合理”的错值——只有逐字段对账能拦。
# ─────────────────────────────────────────────────────────────────────────
STRUCT_DEF_RE = re.compile(r"pub const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*extern struct\s*\{")
FIELD_RE = re.compile(r"^([a-z_][a-z0-9_]*)\s*:\s*([A-Za-z_][A-Za-z0-9_.]*)(?:\s*=\s*[^,]+)?,?$")


def _match_block(text: str, open_idx: int):
    """从 `{` 位置起按花括号配平截取结构体体（失败返回 None）。"""
    depth = 0
    i = open_idx
    n = len(text)
    while i < n:
        c = text[i]
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return text[open_idx + 1 : i]
        i += 1
    return None


def struct_fields_from_text(text: str, name: str):
    """从源码文本里抽取指定 `extern struct` 的字段序列 [(名, 类型)]；找不到返回 None。"""
    for m in STRUCT_DEF_RE.finditer(text):
        if m.group(1) != name:
            continue
        body = _match_block(text, m.end() - 1)
        if body is None:
            return None
        fields = []
        for raw in body.split("\n"):
            line = raw.split("//", 1)[0].strip()
            if not line:
                continue
            fm = FIELD_RE.match(line)
            if not fm:
                continue
            fields.append((fm.group(1), fm.group(2)))
        return fields
    return None


def extern_struct_fields(path: str, name: str):
    """同上，从文件读。读不到文件返回 None（当漂移处理，而不是静默 skip）：
    字段镜像被删/改名意味着另一侧已在裸读。"""
    try:
        text = open(path, encoding="utf-8").read()
    except OSError:
        return None
    return struct_fields_from_text(text, name)


def _diff_fields(label: str, cli, dm, prefix: bool = False):
    """返回人可读的布局差异描述（prefix=True 时 CLI 只需对齐 daemon 前 N 个字段）。"""
    if cli is None or dm is None:
        return [f"{label}: 字段定义缺失（cli={cli is not None} daemon={dm is not None}）"]
    if prefix:
        dm = dm[: len(cli)]
    if len(cli) != len(dm):
        return [f"{label}: 字段个数不同 CLI={len(cli)} daemon={len(dm)}"]
    out = []
    for i, (c, d) in enumerate(zip(cli, dm)):
        if c != d:
            out.append(f"{label}: 第 {i} 个字段不一致 CLI={c[0]}:{c[1]} daemon={d[0]}:{d[1]}")
    return out


def shm_layout_problems(cli_shm: str, daemon_stats: str):
    """两侧都不存在时返回 None（单仓 CI，降级为 skip）；否则返回问题列表（可能为空）。"""
    if not (os.path.isfile(cli_shm) and os.path.isfile(daemon_stats)):
        return None
    cli_hdr = extern_struct_fields(cli_shm, "FileHeader")
    dm_hdr = extern_struct_fields(daemon_stats, "StatsFileHeader")
    cli_pre = extern_struct_fields(cli_shm, "SnapshotPrefix")
    dm_snap = extern_struct_fields(daemon_stats, "StatsSnapshot")
    problems = []
    problems += _diff_fields("stats.bin 文件头", cli_hdr, dm_hdr)
    problems += _diff_fields("stats.bin 快照前缀", cli_pre, dm_snap, prefix=True)
    return problems


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--self-test":
        return self_test()

    # 自检先行（fail-closed）：取键器漏提时，差集只会“少报错”，永远显绿。
    # 旧版本就是因为正则前缀顺序与末尾锚定，静默丢了 extractJsonIntOpt 与
    # qtyOrNa 整类调用，而门禁依旧输出 [OK]。
    rc = self_test()
    if rc != 0:
        return rc

    ap = argparse.ArgumentParser()
    ap.add_argument("--cli-src", default="../zlstack-cli/src")
    ap.add_argument("--daemon-src", default="src")
    ap.add_argument("--allowlist", default="scripts/cli_daemon_key_allowlist.txt")
    ap.add_argument("--cli-shm", default="../zlstack-cli/src/shm_stats.zig",
                    help="CLI 侧 stats.bin 布局镜像（跨仓字节布局校验）")
    ap.add_argument("--daemon-stats", default="src/observability/stats_reader.zig",
                    help="daemon 侧 stats.bin 布局权威定义")
    ap.add_argument("--loose-ok", action="store_true",
                    help="strict 缺失但 daemon 源码存在同名标识符时降为告警")
    args = ap.parse_args()

    layout = shm_layout_problems(args.cli_shm, args.daemon_stats)
    if layout is None:
        print(f"[skip] stats.bin 布局校验未执行（缺 {args.cli_shm} 或 {args.daemon_stats}）")
    elif layout:
        print("[FAIL] stats.bin 字节布局跨仓不一致（同为 u64 的字段互换不会编译失败，但读出错值）:")
        for p in layout:
            print(f"  {p}")
        return 1
    else:
        print("[OK] stats.bin 字节布局与 daemon 逐字段一致")

    for d in (args.cli_src, args.daemon_src):
        if not os.path.isdir(d):
            print(f"[skip] 目录不存在：{d}（跨仓契约检查需要 zlstack-cli 与 zlstack 并列 checkout）")
            return 0

    keys = cli_keys(args.cli_src)
    lit = daemon_literal_keys(args.daemon_src)
    loose = daemon_all_tokens(args.daemon_src) if args.loose_ok else set()
    allowed = load_allowlist(args.allowlist)

    missing = sorted(k for k in keys if k not in lit and k not in allowed)
    demoted = [k for k in missing if k in loose]
    hard = [k for k in missing if k not in demoted]
    stale = sorted(k for k in allowed if k not in keys)

    print(f"CLI 解析键 {len(keys)} 个；daemon 字面量键 {len(lit)} 个；"
          f"allowlist {len(allowed)} 条")
    if demoted:
        print(f"[warn] {len(demoted)} 个键只匹配到 daemon 标识符、未出现在字面量里："
              + ", ".join(demoted))
    if stale:
        print(f"[warn] allowlist 有 {len(stale)} 个已失效条目（CLI 不再解析）：" + ", ".join(stale))
    if hard:
        print(f"[FAIL] {len(hard)} 个 CLI 键在 daemon 侧查无出处（幽灵键会静默读成 0/HEALTHY）：")
        for k in hard:
            path, ln = keys[k][0]
            print(f"  {k:34s} <- {path}:{ln}")
        print("修复：改指真实数据源，或在 allowlist 中登记该键的来源（shm/latency/CLI 自算）。")
        return 1
    print("[OK] 跨仓键名契约一致")
    return 0


if __name__ == "__main__":
    sys.exit(main())
