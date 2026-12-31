#!/usr/bin/env python3
"""Generate docs/CONFIG_REFERENCE.md from src/config_types.zig (Config struct).

Usage:
  gen_config_reference.py            # regenerate docs/CONFIG_REFERENCE.md
  gen_config_reference.py --check    # fail if the committed file is stale
  gen_config_reference.py --stdout   # print to stdout

The extractor is deliberately strict: every field line inside `pub const
Config` must match `<name>: <type> = <default>,`. If the field count does not
match, the script fails instead of silently dropping entries.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONFIG_ZIG = ROOT / "src" / "config_types.zig"
OUTPUT = ROOT / "docs" / "CONFIG_REFERENCE.md"

FIELD_RE = re.compile(r"^    ([a-z0-9_]+): (.+?) = (.+),$")
DOC_RE = re.compile(r"^    /// ?(.*)$")
# src/config.zig 的显式历史名称并非字段名的大写拼接。
ENV_NAMES = {
    "lent_async_tx": "ZLSTACK_LENT_TX_ASYNC",
    "shard_direct_enabled": "ZLSTACK_SHARD_DIRECT",
}


def parse_fields(text: str):
    lines = text.splitlines()
    try:
        start = next(i for i, line in enumerate(lines)
                     if line.startswith("pub const Config = struct {"))
    except StopIteration:
        raise SystemExit("cannot find `pub const Config = struct {`")
    end = next((i for i in range(start + 1, len(lines))
               if lines[i] == "};"), None)
    if end is None:
        raise SystemExit("cannot find end of Config struct")

    fields = []
    doc: list[str] = []
    field_lines = 0
    for line in lines[start + 1: end]:
        if m := DOC_RE.match(line):
            doc.append(m.group(1).strip())
            continue
        if not line.strip() or line.strip().startswith("//"):
            doc = []
            continue
        if re.match(r"^    [a-z0-9_]+:", line):
            field_lines += 1
            m = FIELD_RE.match(line)
            if not m:
                raise SystemExit(f"unparsable Config field: {line!r}")
            name, typ, default = m.groups()
            description = " ".join(part for part in doc if part).strip()
            fields.append((name, typ.strip(), default.strip(), description))
            doc = []
        else:
            doc = []
    if field_lines != len(fields):
        raise SystemExit(
            f"field count mismatch: {field_lines} declared vs {len(fields)} parsed")
    return fields


def render(fields) -> str:
    out = [
        "# zlstack 配置字段参考（自动生成）",
        "",
        "> **AUTO-GENERATED** by `scripts/lib/gen_config_reference.py` from `src/config_types.zig`.",
        "> 不要手工编辑；改字段后运行 `python3 scripts/lib/gen_config_reference.py`，",
        "> `scripts/gate/ci_gate.sh` 会用 `--check` 校验是否过期。",
        "",
        f"当前共 **{len(fields)}** 个 `Config` 字段。标量和枚举字段可用",
        "`ZLSTACK_<字段名大写>` 环境变量覆盖（优先级：环境变量 > TOML > 默认值）；`dns` 使用 TOML。",
        "",
        "| 字段 | 类型 | 默认值 | 环境变量 | 说明 |",
        "| :--- | :--- | :--- | :--- | :--- |",
    ]
    for name, typ, default, description in fields:
        desc = description.replace("|", "\\|")
        default = default.replace("|", "\\|")
        env_name = ENV_NAMES.get(name, f"ZLSTACK_{name.upper()}")
        env = "TOML `[dns]`" if name == "dns" else f"`{env_name}`"
        out.append(
            f"| `{name}` | `{typ.replace('|', chr(92) + '|')}` | `{default}` | "
            f"{env} | {desc} |"
        )
    out.extend([
        "",
        "### 运行时诊断",
        "",
        "`ZLSTACK_SHM_RX_BATCH_STATS=1` 在 App 注册时开启 TCP 直达 SHM 的批量统计。"
        "每个 `SHM_RX_BATCH` 记录按 App 代次及物理 RX Sub-Ring 汇报批次数、提交描述符、"
        "满环、锁争用、延后和丢弃。默认关闭。",
        "",
        "`diag_path` 写入的 `af_xdp_socket_mode` 取自已绑定 XSK 的内核选项。"
        "值为 `copy`、`zero_copy`、`mixed`、`unknown` 或 `unavailable`。"
        "当后端未就绪、启动失败或进入关闭时，模式为 `unavailable`。",
        "",
    ])
    return "\n".join(out)


def main() -> int:
    if "-h" in sys.argv[1:] or "--help" in sys.argv[1:]:
        print(__doc__.strip())
        return 0
    fields = parse_fields(CONFIG_ZIG.read_text())
    rendered = render(fields)
    if "--stdout" in sys.argv[1:]:
        sys.stdout.write(rendered)
        return 0
    if "--check" in sys.argv[1:]:
        if not OUTPUT.exists():
            print(f"missing {OUTPUT}; run scripts/lib/gen_config_reference.py")
            return 1
        if OUTPUT.read_text() != rendered:
            print(f"{OUTPUT} is stale; run scripts/lib/gen_config_reference.py")
            return 1
        print(f"config reference up to date ({len(fields)} fields)")
        return 0
    OUTPUT.write_text(rendered)
    print(f"wrote {OUTPUT} ({len(fields)} fields)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
