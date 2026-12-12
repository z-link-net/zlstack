#!/usr/bin/env python3
"""Fail-closed validation for the zlstack TEST_GATE_RESULT contract."""
from __future__ import annotations
import re
import sys
from pathlib import Path

SUMMARY_RE = re.compile(r"^TEST_GATE_RESULT(?:\s|$)")
SET_RE = re.compile(r"^TEST_GATE_SET total=(\d+) filter=(.+?) hits=(\d+)$")
TEST_RE = re.compile(r"^TEST_GATE_TEST (.+)$")
RUN_RE = re.compile(r"^TEST_GATE_RUN (\d+)/(\d+) (.+)$")
FIELDS = {"passed", "skipped", "failed", "leaks",
          "log_errors", "strict_skips", "executed"}


class ContractError(Exception):
    pass


def reject(message: str) -> None:
    raise ContractError(message)


def validate(path: Path, process_rc: int, min_executed: int = 0) -> None:
    if process_rc != 0:
        reject(f"zig build test exit code is {process_rc}")
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        reject(f"cannot read complete test log: {exc}")
    lines = text.splitlines()
    summary_lines = [line for line in lines if SUMMARY_RE.match(line)]
    if len(summary_lines) != 1:
        reject(
            f"expected exactly one complete TEST_GATE_RESULT, found {len(summary_lines)}")
    summary = summary_lines[0].split()
    if summary[0] != "TEST_GATE_RESULT" or len(summary) != 8:
        reject("TEST_GATE_RESULT is truncated or has unexpected fields")
    values: dict[str, str] = {}
    for token in summary[1:]:
        if "=" not in token:
            reject("malformed TEST_GATE_RESULT field")
        key, value = token.split("=", 1)
        if key in values:
            reject(f"duplicate summary field: {key}")
        values[key] = value
    if set(values) != FIELDS:
        reject(f"summary fields differ from contract: {sorted(values)}")
    for key in FIELDS - {"strict_skips"}:
        if not re.fullmatch(r"0|[1-9][0-9]*", values[key]):
            reject(f"invalid non-negative integer for {key}")
    if values["strict_skips"] != "true":
        reject("strict_skips must be true")
    counts = {key: int(values[key]) for key in FIELDS - {"strict_skips"}}

    set_lines = [line for line in lines if line.startswith("TEST_GATE_SET ")]
    if len(set_lines) != 1:
        reject(
            f"expected exactly one TEST_GATE_SET discovery record, found {len(set_lines)}")
    match = SET_RE.fullmatch(set_lines[0])
    if not match:
        reject("TEST_GATE_SET is malformed or truncated")
    discovered, filter_value, filter_hits = int(
        match.group(1)), match.group(2), int(match.group(3))
    # The runner counts substring hits only when a filter is present. In the
    # full-suite mode hits=0 is expected; every discovered test is selected.
    if filter_value == "<none>" and filter_hits != 0:
        reject("unfiltered discovery record must report zero filter hits")
    selected = discovered if filter_value == "<none>" else filter_hits
    test_names = [m.group(1)
                  for line in lines if (m := TEST_RE.fullmatch(line))]
    if discovered == 0 or selected == 0:
        reject("discovered and selected test counts must be greater than zero")
    if discovered != len(test_names):
        reject(
            f"discovery count mismatch: set={discovered}, listed={len(test_names)}")
    selected_names = test_names if filter_value == "<none>" else [
        name for name in test_names if filter_value in name]
    calculated_selected = len(selected_names)
    if selected != calculated_selected:
        reject(
            f"selected count mismatch: set={selected}, calculated={calculated_selected}")
    if counts["executed"] != selected:
        reject(
            f"executed count mismatch: summary={counts['executed']}, selected={selected}")

    run_lines = [line for line in lines if line.startswith("TEST_GATE_RUN ")]
    if len(run_lines) != counts["executed"]:
        reject(
            f"run record count mismatch: runs={len(run_lines)}, executed={counts['executed']}")
    for index, line in enumerate(run_lines, start=1):
        run = RUN_RE.fullmatch(line)
        if (not run or int(run.group(1)) != index or int(run.group(2)) != selected
                or run.group(3) != selected_names[index - 1]):
            reject(f"incomplete or inconsistent run record at index {index}")

    if counts["passed"] + counts["skipped"] + counts["failed"] != counts["executed"]:
        reject("passed + skipped + failed does not equal executed")
    for key in ("failed", "leaks", "log_errors", "skipped"):
        if counts[key] != 0:
            reject(f"{key} must be zero (got {counts[key]})")
    if counts["passed"] != counts["executed"]:
        reject("all selected tests must pass")
    # Absolute shrink guard: an internally-consistent but silently smaller suite
    # (e.g. a test file that stops being discovered) must fail closed. The floor
    # is supplied by the caller (ci gate) from a tracked baseline; the default 0
    # keeps offline contract fixtures independent of the live suite size.
    if counts["executed"] < min_executed:
        reject(
            f"executed count {counts['executed']} is below the CI floor {min_executed}")


def main(argv: list[str]) -> int:
    if "-h" in argv or "--help" in argv:
        print(__doc__.strip())
        return 0
    if len(argv) not in (3, 4):
        print(
            "usage: validate_ci_test_summary.py LOG_PATH PROCESS_EXIT_CODE [MIN_EXECUTED]", file=sys.stderr)
        return 2
    try:
        rc = int(argv[2], 10)
        min_executed = int(argv[3], 10) if len(argv) == 4 else 0
        validate(Path(argv[1]), rc, min_executed)
    except (ValueError, ContractError) as exc:
        print(f"CI_TEST_CONTRACT_FAIL: {exc}", file=sys.stderr)
        return 1
    print("CI_TEST_CONTRACT_PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
