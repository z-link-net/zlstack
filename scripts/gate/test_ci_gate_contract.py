#!/usr/bin/env python3
"""Offline contract fixtures for validate_ci_test_summary.py."""
from pathlib import Path
import subprocess
import sys
import tempfile

PARSER = Path(__file__).with_name("validate_ci_test_summary.py")


def log(summary: str, *, total: int = 2, hits: int = 0, filter_: str = "<none>", names: int = 2) -> str:
    rows = [f"TEST_GATE_TEST fixture_{i}" for i in range(names)]
    rows.append(f"TEST_GATE_SET total={total} filter={filter_} hits={hits}")
    rows += ["TEST_GATE_RUN 1/2 fixture_0",
             "TEST_GATE_RUN 2/2 fixture_1", summary]
    return "\n".join(rows) + "\n"


def run_case(text: str, rc: int = 0, min_executed: int = 0) -> subprocess.CompletedProcess[str]:
    with tempfile.TemporaryDirectory(prefix="ci-gate-contract-") as tmp:
        p = Path(tmp) / "run.log"
        p.write_text(text, encoding="utf-8")
        cmd = [sys.executable, str(PARSER), str(p), str(rc)]
        if min_executed:
            cmd.append(str(min_executed))
        return subprocess.run(cmd, text=True, capture_output=True)


def expect_reject(label: str, text: str, rc: int = 0) -> None:
    result = run_case(text, rc)
    if result.returncode == 0:
        raise AssertionError(
            f"{label}: invalid summary accepted: {result.stdout}")


def main() -> None:
    good = "TEST_GATE_RESULT passed=2 skipped=0 failed=0 leaks=0 log_errors=0 strict_skips=true executed=2"
    result = run_case(log(good))
    assert result.returncode == 0, result.stderr

    filtered = run_case(log(good, hits=2, filter_="fixture"))
    assert filtered.returncode == 0, filtered.stderr
    spaced = "TEST_GATE_TEST UDS close first\nTEST_GATE_SET total=1 filter=UDS close hits=1\nTEST_GATE_RUN 1/1 UDS close first\nTEST_GATE_RESULT passed=1 skipped=0 failed=0 leaks=0 log_errors=0 strict_skips=true executed=1\n"
    assert run_case(spaced).returncode == 0
    expect_reject("nonzero hits without a filter", log(good, hits=2))
    expect_reject("filtered hit mismatch", log(
        good, hits=1, filter_="fixture"))

    # Regression fixtures: every one must fail closed.
    full_648 = [f"TEST_GATE_TEST fixture_{i}" for i in range(648)]
    full_648.append("TEST_GATE_SET total=648 filter=<none> hits=0")
    full_648.extend(
        f"TEST_GATE_RUN {i}/648 fixture_{i - 1}" for i in range(1, 649))
    full_648.append(
        "TEST_GATE_RESULT passed=648 skipped=0 failed=0 leaks=0 log_errors=0 strict_skips=true executed=648")
    complete = "\n".join(full_648) + "\n"
    assert run_case(complete).returncode == 0
    expect_reject("nonzero process with 648 passing", complete, 1)
    expect_reject("missing summary",
                  "TEST_GATE_TEST a\nTEST_GATE_SET total=1 filter=<none> hits=0\n")
    expect_reject("duplicate summary", log(good) + good + "\n")
    expect_reject("truncated summary", log(
        "TEST_GATE_RESULT passed=2 skipped=0 failed=0"))
    for field in ("failed=1", "leaks=1", "log_errors=1", "skipped=1"):
        values = {"passed": 2, "skipped": 0, "failed": 0,
                  "leaks": 0, "log_errors": 0, "executed": 2}
        if field.startswith("skipped="):
            values["skipped"] = 1
            values["passed"] = 1
        else:
            values[field.split("=")[0]] = 1
            if field.startswith("failed="):
                values["passed"] = 1
        candidate = "TEST_GATE_RESULT " + \
            " ".join(f"{k}={v}" for k, v in values.items()) + \
            " strict_skips=true"
        expect_reject(field, log(candidate))
    expect_reject("strict false", log(
        "TEST_GATE_RESULT passed=2 skipped=0 failed=0 leaks=0 log_errors=0 strict_skips=false executed=2"))
    expect_reject("zero executed", "TEST_GATE_SET total=0 filter=<none> hits=0\nTEST_GATE_RESULT passed=0 skipped=0 failed=0 leaks=0 log_errors=0 strict_skips=true executed=0\n")
    expect_reject("set/test count mismatch",
                  log(good, total=3, hits=0, names=2))
    expect_reject("executed/selected mismatch", log(
        "TEST_GATE_RESULT passed=1 skipped=0 failed=0 leaks=0 log_errors=0 strict_skips=true executed=1"))
    expect_reject("duplicate set", log(good) +
                  "TEST_GATE_SET total=2 filter=<none> hits=2\n")

    # Floor (shrink guard) fixtures: same internally-consistent log is accepted
    # when executed >= floor and rejected when executed < floor.
    assert run_case(log(good), min_executed=2).returncode == 0
    assert run_case(log(good), min_executed=1).returncode == 0
    # executed=2 < floor 3
    assert run_case(log(good), min_executed=3).returncode != 0
    print("ci gate contract fixtures: PASS")


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/gate/test_ci_gate_contract.py  # 运行测试，无参数")
        raise SystemExit(0)
    main()
