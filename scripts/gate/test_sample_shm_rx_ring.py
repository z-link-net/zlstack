#!/usr/bin/env python3
"""Offline tests for per-subring SHM RX index sampling."""

import io
import json
import io
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import sample_shm_rx_ring as gate
from sample_xdp_conservation import SampleError


def proc_identity(root: Path, pid: int, starttime: int) -> None:
    process = root / str(pid)
    process.mkdir(parents=True, exist_ok=True)
    fields = ["S", *( ["0"] * 18), str(starttime)]
    (process / "stat").write_text(f"{pid} (test daemon app) {' '.join(fields)}\n")


def app_sample(write: int, read: int, app_pid: int = 200, app_id: int = 7):
    return {
        "app_present": True,
        "app_pid": app_pid,
        "app_id": app_id,
        "connections": 1,
        "rx_subrings_consistency": "independent_atomic_reads",
        "rx_subrings_interpretation": "ring_push_pop_including_cleanup_not_app_processing_or_buffer_lease",
        "rx_subrings": [
            {"shard_id": shard, "write_index": write + shard * 100,
             "read_index": read + shard * 100, "capacity": 64}
            for shard in range(4)
        ],
    }


class ShmRxRingTests(unittest.TestCase):
    def test_parse_identity_and_indices(self):
        parsed = gate.parse_app_resource(json.dumps(app_sample(100, 95)).encode(), 200, 7)
        self.assertEqual(parsed[2], {"shard_id": 2, "write_index": 300,
                                     "read_index": 295, "capacity": 64})

    def test_extended_tx_snapshot_remains_compatible_and_validated(self):
        obj = {**app_sample(100, 95), "drain_shard": 2, "tx_scheduled": False,
               "tx_work_pending": True, "tx_write_index": 12, "tx_read_index": 10}
        self.assertEqual(gate.parse_app_resource(json.dumps(obj).encode(), 200, 7)[0]["write_index"], 100)
        obj["tx_scheduled"] = 0
        with self.assertRaisesRegex(SampleError, "invalid_app_resource_tx_flags"):
            gate.parse_app_resource(json.dumps(obj).encode(), 200, 7)

    def test_missing_or_wrong_app_identity_and_missing_subrings_fail(self):
        for payload, reason in [
            (app_sample(1, 1, app_pid=201), "app_identity_mismatch_app_pid"),
            (app_sample(1, 1, app_id=8), "app_identity_mismatch_app_id"),
            ({**app_sample(1, 1), "rx_subrings": []}, "missing_or_incomplete_rx_subrings"),
            ({**app_sample(1, 1), "app_present": False}, "app_not_present"),
        ]:
            with self.subTest(reason=reason), self.assertRaisesRegex(SampleError, reason):
                gate.parse_app_resource(json.dumps(payload).encode(), 200, 7)

    def test_subring_duplicate_capacity_and_u64_contract_fail_closed(self):
        base = app_sample(1, 1)
        for mutate, reason in [
            (lambda obj: obj["rx_subrings"].__setitem__(1, obj["rx_subrings"][0]), "duplicate_rx_subring"),
            (lambda obj: obj["rx_subrings"][0].update(capacity=0), "zero_rx_subring_capacity"),
            (lambda obj: obj["rx_subrings"][0].update(write_index=True), "invalid_rx_subring_write_index"),
            (lambda obj: obj["rx_subrings"][0].update(read_index=1 << 64), "invalid_rx_subring_read_index"),
        ]:
            obj = json.loads(json.dumps(base))
            mutate(obj)
            with self.subTest(reason=reason), self.assertRaisesRegex(SampleError, reason):
                gate.parse_app_resource(json.dumps(obj).encode(), 200, 7)

    def test_indices_need_only_be_monotonic_during_load(self):
        # Because write/read are read separately, a transient read > write is
        # permitted; the collector checks progress and no-wrap monotonicity.
        current = gate.parse_app_resource(json.dumps(app_sample(10, 20)).encode(), 200, 7)
        deltas = gate.compare_subrings(current, None)
        following = gate.parse_app_resource(json.dumps(app_sample(15, 23)).encode(), 200, 7)
        deltas = gate.compare_subrings(following, current)
        self.assertEqual(deltas[2], {"publish_delta": 5, "pop_delta": 3})
        wrapped = gate.parse_app_resource(json.dumps(app_sample(2, 24)).encode(), 200, 7)
        with self.assertRaisesRegex(SampleError, "decreased_or_wrapped"):
            gate.compare_subrings(wrapped, following)

    def test_interval_balance_rejects_mismatched_publish_pop_totals(self):
        initial = {0: {"write_index": 100, "read_index": 100}}
        final = {0: {"write_index": 120, "read_index": 119}}
        with self.assertRaisesRegex(SampleError, "rx_subring_pop_interval_mismatch"):
            gate.validate_interval_balance(
                initial, final,
                {0: {"publish_delta": 20, "pop_delta": 18}},
            )

    def test_daemon_pid_is_required_and_must_match(self):
        gate.parse_info_pid(b"Version: x\nPid: 100\n", 100)
        with self.assertRaisesRegex(SampleError, "daemon_pid_mismatch"):
            gate.parse_info_pid(b"Pid: 101\n", 100)
        with self.assertRaisesRegex(SampleError, "missing_or_duplicate_info_pid"):
            gate.parse_info_pid(b"Backend: af_xdp\n", 100)

    def test_app_process_starttime_change_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            socket_path = root / "mgmt.sock"
            socket_path.touch()
            proc_root = root / "proc"
            proc_identity(proc_root, 100, 1001)
            proc_identity(proc_root, 200, 2001)
            responses = {
                "show info": b"Pid: 100\n",
                "show app-resource-json 200": (json.dumps(app_sample(10, 10)) + "\n").encode(),
            }

            def query(_path, command, _timeout):
                if command == "show app-resource-json 200":
                    proc_identity(proc_root, 200, 2002)
                return responses[command], 0.001

            with patch.object(gate, "exchange", side_effect=query), \
                 patch.object(gate.time, "sleep", return_value=None):
                with self.assertRaisesRegex(SampleError, "app_restart_detected_pid200"):
                    gate.sample(socket_path, 100, 200, 7, 2, 1, 1, None, False, proc_root)

    def test_live_two_window_growth_and_two_quiet_snapshots(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sock_path = root / "mgmt.sock"
            proc_root = root / "proc"
            proc_identity(proc_root, 100, 1001)
            proc_identity(proc_root, 200, 2001)
            states = [app_sample(10, 10), app_sample(10, 10), app_sample(20, 15),
                      app_sample(20, 20), app_sample(20, 20)]
            requests = []
            stop = threading.Event()
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(str(sock_path))
            server.listen()
            server.settimeout(0.05)

            def serve():
                while not stop.is_set():
                    try:
                        conn, _ = server.accept()
                    except TimeoutError:
                        continue
                    with conn:
                        data = b""
                        while chunk := conn.recv(4096):
                            data += chunk
                        command = data.decode().strip()
                        requests.append(command)
                        if command == "show info":
                            response = b"Pid: 100\n"
                        elif command == "show app-resource-json 200":
                            index = sum(item == command for item in requests) - 1
                            response = (json.dumps(states[index]) + "\n").encode()
                        else:
                            response = b"unknown command\n"
                        conn.sendall(response)
                server.close()

            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            output = root / "ring.jsonl"
            try:
                with patch.object(gate.time, "sleep", return_value=None):
                    gate.sample(sock_path, 100, 200, 7, 5, 5, 1, output, True, proc_root)
            finally:
                stop.set()
                thread.join(timeout=2)
            rows = output.read_text().splitlines()
            self.assertEqual(len(rows), 7)
            first, second = json.loads(rows[0]), json.loads(rows[1])
            third = json.loads(rows[2])
            self.assertEqual(third["subrings"][0]["publish_delta"], 10)
            self.assertEqual(third["subrings"][0]["pop_delta"], 5)
            self.assertEqual(third["subrings"][0]["initial_depth"], 0)
            self.assertEqual(third["subrings"][0]["interval_publish_delta"], 10)
            self.assertEqual(first["daemon_starttime_ticks"], 1001)
            self.assertEqual(first["app_starttime_ticks"], 2001)
            self.assertIn("does not prove lease return", first["scope"])
            balance = json.loads(rows[-2])
            self.assertEqual(balance["interval_balance_by_shard"]["0"], {
                "initial_depth": 0, "final_depth": 0,
                "interval_publish_delta": 10, "interval_pop_delta": 10,
                "depth_change": 0,
            })
            self.assertEqual(rows[-1], "SHM_RX_RING_OBSERVATION_RESULT=PASS samples=5 publish_delta=40 pop_delta=40 scope=indices_only interval_balance=1")
            self.assertEqual(requests[1], "show app-resource-json 200")

    def test_no_publish_or_pop_progress_cannot_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sock_path = root / "mgmt.sock"
            sock_path.touch()
            proc_root = root / "proc"
            proc_identity(proc_root, 100, 1001)
            proc_identity(proc_root, 200, 2001)
            response = app_sample(20, 20)
            replies = {"show info": b"Pid: 100\n",
                       "show app-resource-json 200": json.dumps(response).encode()}
            out = io.StringIO()
            with patch.object(gate, "exchange", side_effect=lambda _path, cmd, _timeout: (replies[cmd], 0.001)), \
                 patch.object(gate.time, "sleep", return_value=None), \
                 patch.object(gate.sys, "stdout", out):
                with self.assertRaisesRegex(SampleError, "missing_nonzero_publish_or_pop_delta"):
                    gate.sample(sock_path, 100, 200, 7, 2, 1, 1, None, False, proc_root)
            self.assertNotIn("SHM_RX_RING_OBSERVATION_RESULT=PASS", out.getvalue())

    def test_quiescent_mode_fails_when_last_two_subrings_are_not_drained(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sock_path = root / "mgmt.sock"
            sock_path.touch()
            proc_root = root / "proc"
            proc_identity(proc_root, 100, 1001)
            proc_identity(proc_root, 200, 2001)
            states = iter([app_sample(10, 10), app_sample(10, 10),
                           app_sample(20, 15), app_sample(25, 20)])

            def query(_path, command, _timeout):
                if command == "show info":
                    return b"Pid: 100\n", 0.001
                return (json.dumps(next(states)) + "\n").encode(), 0.001

            output = io.StringIO()
            with patch.object(gate, "exchange", side_effect=query), \
                 patch.object(gate.time, "sleep", return_value=None), \
                 patch.object(gate.sys, "stdout", output):
                with self.assertRaisesRegex(SampleError, "rx_subrings_not_quiescent_for_two_samples"):
                    gate.sample(sock_path, 100, 200, 7, 4, 1, 1, None, True, proc_root)
            self.assertNotIn("SHM_RX_RING_OBSERVATION_RESULT=PASS", output.getvalue())

    def test_quiescent_mode_rejects_nonzero_initial_depth(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sock_path = root / "mgmt.sock"
            sock_path.touch()
            proc_root = root / "proc"
            proc_identity(proc_root, 100, 1001)
            proc_identity(proc_root, 200, 2001)
            states = iter([app_sample(10, 5), app_sample(10, 5),
                           app_sample(20, 15), app_sample(20, 20), app_sample(20, 20)])

            def query(_path, command, _timeout):
                if command == "show info":
                    return b"Pid: 100\n", 0.001
                return (json.dumps(next(states)) + "\n").encode(), 0.001

            output = io.StringIO()
            with patch.object(gate, "exchange", side_effect=query), \
                 patch.object(gate.time, "sleep", return_value=None), \
                 patch.object(gate.sys, "stdout", output):
                with self.assertRaisesRegex(SampleError, "rx_subring_initial_not_empty"):
                    gate.sample(sock_path, 100, 200, 7, 5, 1, 1, None, True, proc_root)
            self.assertNotIn("SHM_RX_RING_OBSERVATION_RESULT=PASS", output.getvalue())

    def test_quiescent_mode_rejects_unstable_initial_cursor_pair(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sock_path = root / "mgmt.sock"
            sock_path.touch()
            proc_root = root / "proc"
            proc_identity(proc_root, 100, 1001)
            proc_identity(proc_root, 200, 2001)
            states = iter([app_sample(10, 10), app_sample(11, 11),
                           app_sample(20, 20), app_sample(20, 20)])

            def query(_path, command, _timeout):
                if command == "show info":
                    return b"Pid: 100\n", 0.001
                return (json.dumps(next(states)) + "\n").encode(), 0.001

            output = io.StringIO()
            with patch.object(gate, "exchange", side_effect=query), \
                 patch.object(gate.time, "sleep", return_value=None), \
                 patch.object(gate.sys, "stdout", output):
                with self.assertRaisesRegex(SampleError, "rx_subring_initial_snapshot_unstable"):
                    gate.sample(sock_path, 100, 200, 7, 4, 1, 1, None, True, proc_root)
            self.assertNotIn("SHM_RX_RING_OBSERVATION_RESULT=PASS", output.getvalue())


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/gate/test_sample_shm_rx_ring.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
