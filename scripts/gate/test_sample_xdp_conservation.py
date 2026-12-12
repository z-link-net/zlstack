#!/usr/bin/env python3
"""Offline contract tests for sample_xdp_conservation.py."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import sample_xdp_conservation as gate


def record(queue: int, alloc: int, submit: int, complete: int) -> str:
    used = submit - complete
    return (f"XDP_DIAG|q={queue}|tx_alloc={alloc}|tx_submit={submit}|"
            f"cq_completion={complete}|tx_region_used={used}\n")


def proc_stat(proc_root: Path, pid: int, starttime: int) -> None:
    proc_dir = proc_root / str(pid)
    proc_dir.mkdir(parents=True, exist_ok=True)
    # Fields after comm start at field 3 (state); starttime is field 22.
    fields = ["S", *(["0"] * 18), str(starttime)]
    (proc_dir / "stat").write_text(f"{pid} (daemon name) {' '.join(fields)}\n")
    (proc_dir / "status").write_text("Name:\tdaemon\nVmRSS:\t123 kB\n")
    fd_dir = proc_dir / "fd"
    fd_dir.mkdir(exist_ok=True)
    for index in range(3):
        (fd_dir / str(index)).touch()


class ConservationTests(unittest.TestCase):
    def test_single_sample_cannot_claim_conservation_pass(self):
        with self.assertRaisesRegex(gate.SampleError, "at_least_two_samples_required"):
            gate.sample(Path("/missing.log"), 1, (0,), 1, 1, None, False)

    def test_real_fields_parse_and_validate_quiescence(self):
        parsed = gate.parse_record("[warn] " + record(2, 8, 8, 8).strip())
        self.assertEqual(parsed, (2, {"tx_alloc": 8, "tx_submit": 8,
                                     "cq_completion": 8, "tx_region_used": 0}))
        gate.validate_queues({2: parsed[1]}, (2,), quiescent=True)

    def test_missing_queue_fails_closed(self):
        with self.assertRaisesRegex(gate.SampleError, "missing_queues=1"):
            gate.validate_queues({0: {"tx_alloc": 0, "tx_submit": 0,
                                      "cq_completion": 0, "tx_region_used": 0}}, (0, 1))

    def test_cross_counter_snapshot_mismatch_is_allowed_as_transient(self):
        # alloc is incremented before submit and the diagnostics load separate
        # atomics, so this can be a valid asynchronous snapshot.
        row = {"tx_alloc": 2, "tx_submit": 1, "cq_completion": 2, "tx_region_used": 1}
        gate.validate_queues({0: row}, (0,))

    def test_cross_counter_gaps_are_estimates_not_hard_failures(self):
        previous = {0: {"tx_alloc": 10, "tx_submit": 9, "cq_completion": 9, "tx_region_used": 0}}
        current = {0: {"tx_alloc": 20, "tx_submit": 19, "cq_completion": 19, "tx_region_used": 0}}
        gate.validate_queues(current, (0,), previous)
        # A stable negative gap means lent descriptors submitted without
        # consuming the conventional TX-region allocation counter.
        previous = {0: {"tx_alloc": 4, "tx_submit": 8, "cq_completion": 6, "tx_region_used": 0}}
        current = {0: {"tx_alloc": 8, "tx_submit": 12, "cq_completion": 10, "tx_region_used": 0}}
        gate.validate_queues(current, (0,), previous)
        previous = {0: {"tx_alloc": 9, "tx_submit": 9, "cq_completion": 10, "tx_region_used": 0}}
        current = {0: {"tx_alloc": 19, "tx_submit": 19, "cq_completion": 20, "tx_region_used": 0}}
        gate.validate_queues(current, (0,), previous)

    def test_counter_decrease_and_non_quiescent_final_fail(self):
        prev = {0: {"tx_alloc": 10, "tx_submit": 10, "cq_completion": 10, "tx_region_used": 0}}
        reset = {0: {"tx_alloc": 1, "tx_submit": 1, "cq_completion": 1, "tx_region_used": 0}}
        with self.assertRaisesRegex(gate.SampleError, "counter_reset_or_daemon_restart"):
            gate.validate_queues(reset, (0,), prev)
        inflight = {0: {"tx_alloc": 11, "tx_submit": 11, "cq_completion": 10, "tx_region_used": 1}}
        with self.assertRaisesRegex(gate.SampleError, "tx_not_quiescent"):
            gate.validate_queues(inflight, (0,), prev, quiescent=True)

    def test_global_cumulative_counts_are_not_mistaken_for_queue_local_gauge(self):
        # The real diagnostic prints process-wide cumulative counters and a
        # queue-local region gauge; a single queue's gauge need not equal the
        # process-wide completion gap.
        row = {"tx_alloc": 20, "tx_submit": 20, "cq_completion": 18, "tx_region_used": 0}
        gate.validate_queues({0: row}, (0,))
        lent_quiescent = {"tx_alloc": 20, "tx_submit": 24, "cq_completion": 24, "tx_region_used": 0}
        gate.validate_queues({0: lent_quiescent}, (0,), quiescent=True)

    def test_each_window_requires_fresh_records_and_rejects_restart_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "daemon.log"
            path.write_text("startup\n")
            st = path.stat()
            records, _, _, checkpoint = gate.read_new_records(path, st.st_size, (st.st_dev, st.st_ino))
            with self.assertRaisesRegex(gate.SampleError, "missing_queues=0"):
                gate.validate_queues(records, (0,))
            with path.open("a") as out:
                out.write("Initializing zlstackd runtime (workers=4)...\n")
                out.write(record(0, 0, 0, 0))
            with self.assertRaisesRegex(gate.SampleError, "daemon_restart_detected"):
                gate.read_new_records(path, st.st_size, (st.st_dev, st.st_ino))

    def test_rotation_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "daemon.log"
            path.write_text("old\n")
            st = path.stat()
            path.rename(path.with_suffix(".old"))
            path.write_text("new\n")
            with self.assertRaisesRegex(gate.SampleError, "rotated_or_truncated"):
                gate.read_new_records(path, st.st_size, (st.st_dev, st.st_ino))

    def test_partial_record_is_buffered_until_newline(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "daemon.log"
            path.write_text("initial\n")
            st = path.stat()
            partial = "XDP_DIAG|q=0|tx_alloc=3|tx_submit=3|cq_completion=3|tx_region_used=0"
            with path.open("a") as out:
                out.write(partial)
            records, offset, pending, checkpoint = gate.read_new_records(
                path, st.st_size, (st.st_dev, st.st_ino)
            )
            self.assertEqual(records, {})
            self.assertTrue(pending.endswith(partial.encode()))
            with path.open("a") as out:
                out.write("\n")
            records, _, pending, _ = gate.read_new_records(
                path, offset, (st.st_dev, st.st_ino), pending, checkpoint
            )
            self.assertEqual(records[0]["tx_submit"], 3)
            self.assertEqual(pending, b"")

    def test_continuous_sampling_writes_timed_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "daemon.log"
            output = Path(directory) / "samples.jsonl"
            proc_root = Path(directory) / "proc"
            proc_stat(proc_root, 123, 777)
            path.write_text("initial\n")
            samples = iter([record(0, 1, 0, 0), record(0, 2, 2, 2), record(0, 2, 2, 2)])

            def tick(_interval):
                with path.open("a") as out:
                    out.write(next(samples))

            with patch.object(gate.time, "sleep", side_effect=tick):
                gate.sample(path, 123, (0,), 3, 0.01, output, True, proc_root)
            lines = output.read_text().splitlines()
            self.assertEqual(len(lines), 4)  # three JSONL samples plus PASS contract
            self.assertIn('"sample": 1', lines[0])
            self.assertIn('"sample_elapsed_seconds"', lines[0])
            self.assertIn('"sample_lag_seconds"', lines[0])
            self.assertIn("not a strong consistency proof", lines[0])
            self.assertIn('"tx_region_used": 0', lines[2])
            self.assertEqual(lines[-1], "TX_SAMPLE_RESULT=PASS samples=3 queues=1 conservation_scope=observational")

    def test_pid_starttime_change_fails_and_output_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "daemon.log"
            path.write_text("initial\n")
            proc_root = root / "proc"
            proc_stat(proc_root, 123, 777)
            output = root / "samples.jsonl"

            def restart(_interval):
                proc_stat(proc_root, 123, 778)
                with path.open("a") as out:
                    out.write(record(0, 1, 1, 1))

            with patch.object(gate.time, "sleep", side_effect=restart):
                with self.assertRaisesRegex(gate.SampleError, "daemon_restart_detected_pid123"):
                    gate.sample(path, 123, (0,), 2, 0.01, output, False, proc_root)
            output.write_text("existing evidence\n")
            with self.assertRaisesRegex(gate.SampleError, "output_exists_refusing_overwrite"):
                gate.sample(path, 123, (0,), 2, 0.01, output, False, proc_root)


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/gate/test_sample_xdp_conservation.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
