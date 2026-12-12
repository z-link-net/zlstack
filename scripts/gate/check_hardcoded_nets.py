#!/usr/bin/env python3
"""Fail-closed lint: no bare RFC1918 literals in operational scripts.

实验室默认 /24 私网段允许出现，但必须以 ``${VAR:-default}``
（shell）或 ``os.environ.get("VAR", "default")``（Python）形式给出，
保证换网段时只需改环境变量或 ``scripts/benchmark.env``，而不是改脚本。
注释与数据文件（.env）不扫描。

用法：
    python3 scripts/gate/check_hardcoded_nets.py [--list]
退出码：0 = 干净；1 = 发现硬编码；2 = 用法错误。
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCAN_DIRS = ["scripts", "tools"]
SUFFIXES = {".sh", ".py"}

PRIVATE_NET = re.compile(
    r"(?<![0-9.])("
    r"(?:192\.168|10\.(?:[0-9]{1,3})|172\.(?:1[6-9]|2[0-9]|3[01]))"
    r"\.[0-9]{1,3}\.[0-9]{1,3}"
    r")(?![0-9])"
)
ENV_DEFAULT = re.compile(
    r"\$\{[A-Za-z_][A-Za-z0-9_]*:-[^}]*\}"  # shell: ${VAR:-default}
    # python
    r"|os\.environ\.get\(\s*[\"'][A-Za-z_][A-Za-z0-9_]*[\"']\s*,\s*[\"'][^\"']*[\"']\s*\)"
)


def env_default_spans(line: str) -> list[tuple[int, int]]:
    return [(m.start(), m.end()) for m in ENV_DEFAULT.finditer(line)]


def check_file(path: Path) -> list[tuple[int, str]]:
    problems: list[tuple[int, str]] = []
    for lineno, line in enumerate(path.read_text(errors="replace").splitlines(), 1):
        stripped = line.lstrip()
        if stripped.startswith("#"):
            continue
        if "net-lint: allow" in line:
            continue
        spans = env_default_spans(line)
        for match in PRIVATE_NET.finditer(line):
            if any(start <= match.start() < end for start, end in spans):
                continue
            problems.append((lineno, line.strip()))
            break
    return problems


def main(argv: list[str]) -> int:
    if any(arg in ("-h", "--help") for arg in argv):
        print(__doc__)
        return 0
    list_only = "--list" in argv
    total = 0
    for dirname in SCAN_DIRS:
        base = ROOT / dirname
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*")):
            if path.suffix not in SUFFIXES or not path.is_file():
                continue
            problems = check_file(path)
            for lineno, text in problems:
                total += 1
                if list_only:
                    print(f"{path.relative_to(ROOT)}:{lineno}: {text}")
                else:
                    print(
                        f"HARDCODED_NET {path.relative_to(ROOT)}:{lineno}: {text}")
    if total:
        print(
            f"FAIL: {total} 处私有网段字面量未通过 env 覆盖。"
            " 改为 ${VAR:-默认值} 或在行尾标注 net-lint: allow。",
            file=sys.stderr,
        )
        return 1
    print("hardcoded-net lint: OK (all RFC1918 literals are env-overridable)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
