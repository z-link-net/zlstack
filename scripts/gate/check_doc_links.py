#!/usr/bin/env python3
"""Check relative Markdown links in docs/ (and root README/AGENTS).

Usage:
  check_doc_links.py            # check links; exit 1 on broken targets
  check_doc_links.py --status   # additionally report docs without a status marker

Rules:
  - External links (http/https/mailto) and pure anchors are ignored.
  - Links inside fenced code blocks are ignored.
  - A target ending in '/' must resolve to a directory; otherwise to a file.
  - Status marker = CURRENT / TARGET / RUNBOOK / HISTORICAL within the first
    20 lines (advisory only; docs/README.md and INDEX.md are exempt).
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOC_DIR = ROOT / "docs"
LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
STATUSES = ("CURRENT", "TARGET", "RUNBOOK", "HISTORICAL")
EXEMPT_STATUS = {"README.md", "INDEX.md"}


def iter_markdown():
    yield ROOT / "README.md"
    yield ROOT / "AGENTS.md"
    yield from sorted(DOC_DIR.rglob("*.md"))


def strip_code_fences(text: str) -> str:
    out, in_fence = [], False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            out.append("")
            continue
        out.append("" if in_fence else line)
    return "\n".join(out)


def check_links() -> list[str]:
    problems = []
    for path in iter_markdown():
        if not path.exists():
            continue
        text = strip_code_fences(path.read_text(
            encoding="utf-8", errors="replace"))
        for match in LINK_RE.finditer(text):
            target = match.group(1).strip()
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target = target.split("#", 1)[0].split("?", 1)[0]
            if not target:
                continue
            resolved = (path.parent / target).resolve()
            if target.endswith("/"):
                ok = resolved.is_dir()
            else:
                ok = resolved.exists()
            if not ok:
                problems.append(f"{path.relative_to(ROOT)} -> {target}")
    return problems


def status_report() -> list[str]:
    missing = []
    for path in sorted(DOC_DIR.glob("*.md")):
        if path.name in EXEMPT_STATUS:
            continue
        head = "\n".join(path.read_text(encoding="utf-8",
                         errors="replace").splitlines()[:20])
        if not any(marker in head for marker in STATUSES):
            missing.append(str(path.relative_to(ROOT)))
    return missing


def main() -> int:
    if "-h" in sys.argv[1:] or "--help" in sys.argv[1:]:
        print(__doc__.strip())
        return 0
    problems = check_links()
    if problems:
        print("broken relative links:")
        for item in problems:
            print(f"  {item}")
    else:
        print("all relative Markdown links resolve")

    if "--status" in sys.argv[1:]:
        missing = status_report()
        if missing:
            print("docs without CURRENT/TARGET/RUNBOOK/HISTORICAL marker (advisory):")
            for item in missing:
                print(f"  {item}")

    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
