#!/usr/bin/env python3
"""Offline contract tests for sample_cq_pipeline.py."""

import tempfile
import json
import unittest
from pathlib import Path
from unittest.mock import patch

import sample_cq_pipeline as sampler


def row(queue: int, comp_desc: int, tx_inflight: int = 0,
        free_pending: int = 0, free_overflow: int = 0) -> str:
    return (
        f"CQ_PIPELINE|q={queue}|comp_polls={comp_desc}|comp_desc={comp_desc} "
        f"comp_avg=1 comp_max=4|free_used=0 free_pending={free_pending} "
        f"free_overflow={free_overflow}|tx_inflight={tx_inflight} "
        "tx_peak=8 tx_entries=1024\n"
    )


def proc_stat(proc_root: Path, pid: int, starttime: int) -> None:
    proc_dir = proc_root / str(pid)
    proc_dir.mkdir(parents=True, exist_ok=True)
    fields = ["S", *(["0"] * 18), str(starttime)]
    (proc_dir / "stat").write_text(f"{pid} (daemon name) {' '.join(fields)}\n")


class CqPipelineTests(unittest.TestCase):
    def test_parse_record_and_report_pending_overflow_as_gauges(self):
        parsed = sampler.parse_record("[warn] " + row(2, 17, 0, 3, 1).strip())
        self.assertEqual(parsed[0], 2)
        self.assertEqual(parsed[1]["comp_desc"], 17)
        self.assertEqual(parsed[1]["free_pending"], 3)
        self.assertEqual(parsed[1]["free_overflow"], 1)
        sampler.validate_window({2: parsed[1]}, (2,))

    def test_missing_fields_and_duplicate_fields_fail_closed(self):
        with self.assertRaisesRegex(sampler.SampleError, "missing_fields"):
            sampler.parse_record("CQ_PIPELINE|q=0|comp_desc=1")
        with self.assertRaisesRegex(sampler.SampleError, "duplicate_field_comp_desc"):
            sampler.parse_record(row(0, 1).replace("comp_desc=1 ", "comp_desc=1 comp_desc=2 "))

    def test_comp_desc_must_be_monotonic_per_queue(self):
        previous = {0: {"comp_desc": 20}, 1: {"comp_desc": 9}}
        with self.assertRaisesRegex(sampler.SampleError, "comp_desc_decreased_q1"):
            sampler.validate_window(
                {0: {"comp_desc": 21}, 1: {"comp_desc": 8}}, (0, 1), previous
            )

    def test_each_window_requires_fresh_record_for_every_queue(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "daemon.log"
            proc_root = root / "proc"
            proc_stat(proc_root, 123, 777)
            log.write_text("startup\n")
            ticks = 0

            def append_only_first_window(_interval):
                nonlocal ticks
                ticks += 1
                if ticks == 1:
                    with log.open("a") as target:
                        target.write(row(0, 1) + row(1, 1))

            with patch.object(sampler.time, "sleep", side_effect=append_only_first_window):
                with self.assertRaisesRegex(sampler.SampleError, "missing_queues"):
                    sampler.sample(log, 123, (0, 1), 2, 0.001, 0.02, None, proc_root)

    def test_two_final_windows_must_be_quiescent_and_gauges_are_not_gates(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "daemon.log"
            output = root / "samples.jsonl"
            proc_root = root / "proc"
            proc_stat(proc_root, 123, 777)
            log.write_text("startup\n")
            index = 0

            def append_window(_interval):
                nonlocal index
                index += 1
                with log.open("a") as target:
                    target.write(
                        row(0, index, 0, free_pending=2, free_overflow=1)
                        + row(1, index, 0, free_pending=1, free_overflow=3)
                    )

            with patch.object(sampler.time, "sleep", side_effect=append_window):
                sampler.sample(log, 123, (0, 1), 3, 0.001, 0.02, output, proc_root)
            lines = output.read_text().splitlines()
            self.assertEqual(len(lines), 4)
            self.assertIn('"free_pending": 2', lines[0])
            self.assertIn('"free_overflow": 3', lines[1])
            self.assertIn("TX region only; excludes lent chunks", lines[0])
            self.assertTrue(lines[-1].startswith("CQ_PIPELINE_SAMPLE_RESULT=PASS"))

    def test_nonzero_tx_inflight_in_either_last_window_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "daemon.log"
            proc_root = root / "proc"
            proc_stat(proc_root, 123, 777)
            log.write_text("startup\n")
            index = 0

            def append_window(_interval):
                nonlocal index
                index += 1
                inflight = 1 if index == 2 else 0
                with log.open("a") as target:
                    target.write(row(0, index, inflight))

            with patch.object(sampler.time, "sleep", side_effect=append_window):
                with self.assertRaisesRegex(sampler.SampleError, "tx_inflight_not_zero_for_two_windows"):
                    sampler.sample(log, 123, (0,), 3, 0.001, 0.02, None, proc_root)

    def test_pid_change_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "daemon.log"
            proc_root = root / "proc"
            proc_stat(proc_root, 123, 777)
            log.write_text("startup\n")

            def restart(_interval):
                proc_stat(proc_root, 123, 778)
                with log.open("a") as target:
                    target.write(row(0, 1))

            with patch.object(sampler.time, "sleep", side_effect=restart):
                with self.assertRaisesRegex(sampler.SampleError, "daemon_restart_detected_pid123"):
                    sampler.sample(log, 123, (0,), 2, 0.001, 0.02, None, proc_root)

    def test_rotation_truncation_and_same_inode_overwrite_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "daemon.log"
            log.write_text("old bytes\n")
            identity, offset, checkpoint = sampler.snapshot_log(log)
            rotated = log.with_suffix(".old")
            log.rename(rotated)
            log.write_text("new bytes\n")
            with self.assertRaisesRegex(sampler.SampleError, "rotated_or_truncated"):
                sampler.read_new_records(log, offset, identity, b"", checkpoint)

        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "daemon.log"
            log.write_text("x" * 300)
            identity, offset, checkpoint = sampler.snapshot_log(log)
            with log.open("r+b") as target:
                target.seek(offset - 1)
                target.write(b"y")
            with log.open("ab") as target:
                target.write(b"tail\n")
            with self.assertRaisesRegex(sampler.SampleError, "overwritten_or_truncated"):
                sampler.read_new_records(log, offset, identity, b"", checkpoint)

    def test_start_at_eof_ignores_preexisting_records(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / "daemon.log"
            output = root / "samples.jsonl"
            proc_root = root / "proc"
            proc_stat(proc_root, 123, 777)
            log.write_text(row(0, 99))
            calls = 0

            def append_after_eof(_interval):
                nonlocal calls
                calls += 1
                with log.open("a") as target:
                    target.write(row(0, 99 + calls))

            with patch.object(sampler.time, "sleep", side_effect=append_after_eof):
                sampler.sample(log, 123, (0,), 2, 0.001, 0.02, output, proc_root)
            first = json.loads(output.read_text().splitlines()[0])
            self.assertEqual(first["queues"]["0"]["comp_desc"], 100)


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/gate/test_sample_cq_pipeline.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
