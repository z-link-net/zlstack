#!/usr/bin/env python3
"""Offline contract tests for live management-UDS TX sampling."""

import json
import io
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import sample_mgmt_tx_conservation as gate
from test_sample_xdp_conservation import proc_stat


QUEUE = {
    "schema_version": 1, "view": "queue",
    "rx_ring_occupancy": 0, "tx_ring_occupancy": 0,
    "fill_ring_occupancy": 0, "completion_ring_occupancy": 0,
    "mirror_ring_occupancy": 0, "free_ring_occupancy": 0,
    "rx_capacity": 2048, "tx_capacity": 2048,
    "fill_capacity": 4096, "comp_capacity": 2048,
}


def pipeline(alloc=0, submit=0, completion=0):
    return (f"tx_alloc={alloc}\ntx_submit={submit}\n"
            f"cq_completion={completion}\nconn_alloc=100\nconn_destroy=90\n").encode()


class MgmtSamplerTests(unittest.TestCase):
    def test_pipeline_text_has_required_fields_and_json_pipeline_is_not_accepted(self):
        self.assertEqual(gate.parse_pipeline_text(pipeline(4, 4, 3)),
                         {"tx_alloc": 4, "tx_submit": 4, "cq_completion": 3,
                          "conn_alloc": 100, "conn_destroy": 90})
        with self.assertRaisesRegex(gate.SampleError, "missing_pipeline_fields"):
            gate.parse_pipeline_text(b"tx_alloc=4\ntx_submit=4\ncq_completion=4\nconn_alloc=1\n")

    def test_queue_json_requires_schema_view_all_gauges_and_capacities(self):
        self.assertEqual(gate.parse_queue_json(json.dumps(QUEUE).encode())["tx_capacity"], 2048)
        for modified in [
            {**QUEUE, "view": "other"},
            {key: value for key, value in QUEUE.items() if key != "free_ring_occupancy"},
            {**QUEUE, "tx_capacity": 0},
        ]:
            with self.subTest(modified=modified), self.assertRaises(gate.SampleError):
                gate.parse_queue_json(json.dumps(modified).encode())

    def test_backend_must_be_explicit_af_xdp(self):
        gate.validate_backend_info(b"Backend: af_xdp\nPid: 501\nWorkers: 8\n", 501)
        with self.assertRaisesRegex(gate.SampleError, "backend_not_af_xdp"):
            gate.validate_backend_info(b"Backend: tap\nPid: 501\n", 501)
        with self.assertRaisesRegex(gate.SampleError, "mgmt_pid_mismatch"):
            gate.validate_backend_info(b"Backend: af_xdp\nPid: 502\n", 501)

    def test_cross_counter_gaps_are_estimates_not_hard_failures(self):
        previous = {"tx_alloc": 4, "tx_submit": 8, "cq_completion": 6,
                    "conn_alloc": 100, "conn_destroy": 90}
        current = {"tx_alloc": 8, "tx_submit": 12, "cq_completion": 13,
                   "conn_alloc": 110, "conn_destroy": 100}
        gate.validate_counters(current, previous)
        estimates = gate.counter_relation_estimates(current)
        self.assertEqual(estimates["tx_alloc_minus_tx_submit"], -4)
        self.assertEqual(estimates["tx_submit_minus_cq_completion"], -1)
        self.assertIn("inferred only", estimates["interpretation"])
        with self.assertRaisesRegex(gate.SampleError, "counter_reset_or_daemon_restart"):
            gate.validate_counters({**current, "cq_completion": 5}, current)

    def test_process_resources_require_real_rss_and_fd_data(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            proc_stat(root, 501, 2001)
            self.assertEqual(gate.read_process_resources(501, root), {"rss_kb": 123, "fd_count": 3})
            (root / "501" / "status").write_text("Name:\tno_rss\n")
            with self.assertRaisesRegex(gate.SampleError, "missing_or_invalid_VmRSS"):
                gate.read_process_resources(501, root)

    def test_live_sample_queries_uds_each_window_and_writes_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            socket_path = root / "mgmt.sock"
            proc_root = root / "proc"
            proc_stat(proc_root, 501, 2001)
            stop = threading.Event()
            requests = []
            pipeline_reads = 0
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(str(socket_path))
            server.listen()
            server.settimeout(0.05)

            def serve():
                nonlocal pipeline_reads
                while not stop.is_set():
                    try:
                        conn, _ = server.accept()
                    except TimeoutError:
                        continue
                    with conn:
                        data = b""
                        while True:
                            chunk = conn.recv(4096)
                            if not chunk:
                                break
                            data += chunk
                        command = data.decode().strip()
                        requests.append(command)
                        if command == "show info":
                            response = b"Backend: af_xdp\nPid: 501\n"
                        elif command == "show pipeline":
                            pipeline_reads += 1
                            response = pipeline(4 + pipeline_reads, 8 + pipeline_reads,
                                                8 + pipeline_reads)
                        elif command == "show queue-json":
                            response = (json.dumps(QUEUE) + "\n").encode()
                        else:
                            response = b"unknown command\n"
                        conn.sendall(response)
                server.close()

            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            output = root / "samples.jsonl"
            try:
                with patch.object(gate.time, "sleep", return_value=None):
                    gate.sample(socket_path, 501, 3, 2, 5, 1, output, True, proc_root)
            finally:
                stop.set()
                thread.join(timeout=2)
            rows = output.read_text().splitlines()
            self.assertEqual(len(rows), 3)
            self.assertEqual(requests, [
                "show info", "show pipeline", "show queue-json",
                "show info", "show pipeline", "show queue-json",
            ])
            first = json.loads(rows[0])
            self.assertEqual(first["source"], "management_uds_live")
            self.assertEqual(first["queue_id_asserted_by_operator"], 3)
            self.assertIn("no tx_region_used", first["scope"])
            self.assertIn("not a strong", first["counter_delta_semantics"])
            self.assertEqual(json.loads(rows[1])["tx_counter_delta"]["tx_submit"], 1)
            self.assertEqual(first["connection_counters"], {"conn_alloc": 100, "conn_destroy": 90})
            self.assertEqual(first["daemon_resources"], {"rss_kb": 123, "fd_count": 3})
            self.assertEqual(first["resource_delta"], None)
            self.assertEqual(json.loads(rows[1])["resource_delta"], {"rss_kb": 0, "fd_count": 0})
            self.assertIn("collection_elapsed_seconds", first)
            self.assertIn("sample_lag_seconds", first)
            self.assertEqual(rows[-1], "MGMT_TX_SAMPLE_RESULT=PASS samples=2 queue=3 conservation_scope=observational")

    def test_missing_uds_socket_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(gate.SampleError, "mgmt_socket_missing"):
                gate.sample(Path(directory) / "absent.sock", 1, 0, 2, 1, 1, None, False)

    def test_single_sample_cannot_claim_conservation_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(gate.SampleError, "at_least_two_samples_required"):
                gate.sample(Path(directory) / "absent.sock", 1, 0, 1, 1, 1, None, False)

    def test_unchanged_live_snapshots_do_not_claim_conservation_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            socket_path = root / "mgmt.sock"
            socket_path.touch()
            proc_root = root / "proc"
            proc_stat(proc_root, 1, 42)
            responses = {
                "show info": b"Backend: af_xdp\nPid: 1\n",
                "show pipeline": pipeline(4, 8, 8),
                "show queue-json": (json.dumps(QUEUE) + "\n").encode(),
            }
            output = io.StringIO()
            with patch.object(gate, "exchange", side_effect=lambda _path, cmd, _timeout: (responses[cmd], 0.001)), \
                 patch.object(gate.time, "sleep", return_value=None), \
                 patch.object(gate.sys, "stdout", output):
                with self.assertRaisesRegex(gate.SampleError, "no_tx_submit_progress"):
                    gate.sample(socket_path, 1, 0, 2, 1, 1, None, False, proc_root)
            self.assertNotIn("MGMT_TX_CONSERVATION_RESULT=PASS", output.getvalue())


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/gate/test_sample_mgmt_tx_conservation.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
