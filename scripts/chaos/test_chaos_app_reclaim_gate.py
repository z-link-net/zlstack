#!/usr/bin/env python3
"""Offline contract tests; no daemon, AF_XDP traffic, or process signals."""
import importlib.util
import json
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest import mock

MODULE_PATH = Path(__file__).with_name("chaos_app_reclaim_gate.py")
SPEC = importlib.util.spec_from_file_location("chaos_app_reclaim_gate", MODULE_PATH)
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


def live_sample(pid=123, app_id=7, connections=1, depth=0, ring_write=None, ring_read=None):
    rings = []
    for shard_id in range(gate.RX_RING_SHARDS):
        write_index = depth if shard_id == 0 else 0
        read_index = 0
        if shard_id == 0 and ring_write is not None:
            write_index, read_index = ring_write, ring_read
        rings.append({"shard_id": shard_id, "capacity": 8,
                      "write_index": write_index, "read_index": read_index})
    return {"app_present": True, "app_pid": pid, "app_id": app_id,
            "connections": connections,
            "rx_subrings_consistency": "independent_atomic_reads",
            "rx_subrings_interpretation": "ring_push_pop_including_cleanup_not_app_processing_or_buffer_lease",
            "rx_subrings": rings}


class ReclaimGateContractTests(unittest.TestCase):
    def test_direct_uds_probe_sends_read_only_pid_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "mgmt.sock")
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(path)
            server.listen(1)
            seen = []

            def serve():
                client, _ = server.accept()
                with client:
                    seen.append(client.recv(256))
                    client.sendall((json.dumps(live_sample(connections=2, depth=1)) + "\n").encode())
                server.close()

            worker = threading.Thread(target=serve)
            worker.start()
            sample = gate.probe_uds(path, 123, 1)
            worker.join(timeout=2)
            self.assertEqual([b"show app-resource-json 123\n"], seen)
            self.assertEqual(1, gate.rx_subring_depths(gate.validate_live_sample(sample, 123))[0])
            self.assertNotIn("leases", sample)
            self.assertNotIn("lend_inflight", sample)

    def test_live_snapshot_requires_exact_pid_and_nonnegative_real_fields(self):
        good = live_sample(depth=2)
        self.assertEqual(good, gate.validate_live_sample(good, 123))
        for bad in (
            {**good, "app_pid": 124},
            {**good, "app_present": False},
            {**good, "connections": True},
            {**good, "rx_subrings_consistency": "synchronized"},
            {**good, "rx_subrings": good["rx_subrings"][:-1]},
            {**good, "rx_subrings": [good["rx_subrings"][0], good["rx_subrings"][0], *good["rx_subrings"][2:]]},
            {**good, "rx_subrings": [{**good["rx_subrings"][0], "write_index": 9}, *good["rx_subrings"][1:]]},
        ):
            with self.subTest(bad=bad), self.assertRaises(gate.GateError):
                gate.validate_live_sample(bad, 123)
        extended = {**good, "future_optional_counter": 12,
                    "rx_subrings": [{**ring, "future_field": "ignored"} for ring in good["rx_subrings"]]}
        self.assertEqual(extended, gate.validate_live_sample(extended, 123))

    def test_raw_u64_ring_indices_use_individual_modular_depth_without_summing(self):
        sample = live_sample(depth=0, ring_write=1, ring_read=2**64 - 1)
        valid = gate.validate_live_sample(sample, 123)
        self.assertEqual({0: 2, 1: 0, 2: 0, 3: 0}, gate.rx_subring_depths(valid))

    def test_absent_snapshot_is_exact_pid_and_contains_no_invented_counts(self):
        absent = {"app_present": False, "app_pid": 123}
        self.assertEqual(absent, gate.validate_absent_sample(absent, 123))
        self.assertNotIn("connections", absent)
        with self.assertRaises(gate.GateError):
            gate.validate_absent_sample({"app_present": False, "app_pid": 124}, 123)
        with self.assertRaises(gate.GateError):
            gate.validate_absent_sample({**absent, "rx_ring_occupancy": 0}, 123)

    def test_reclaim_record_must_be_fresh_exact_pid_crash_and_nonzero_conns_rx_bufs(self):
        marker = "APP_LIFECYCLE|event=cascade_reclaim|"
        base = marker + "app_id=7|pid=123|is_crash=true|conns=2|conn_failures=0|leases=0|rx_bufs=1|tx_bufs=0|duration_us=8"
        parsed = gate.parse_reclaim_line(base, 123)
        self.assertEqual("1", gate.validate_reclaim(parsed, 123)["rx_bufs"])
        self.assertIsNone(gate.parse_reclaim_line(base.replace("pid=123", "pid=124"), 123))
        self.assertIsNone(gate.parse_reclaim_line(base.replace("is_crash=true", "is_crash=false"), 123))
        for bad_line in (base.replace("conns=2", "conns=0"),
                         base.replace("conn_failures=0", "conn_failures=1"),
                         base.replace("conn_failures=0|", ""),
                         base.replace("conn_failures=0", "conn_failures=bad")):
            with self.subTest(line=bad_line), self.assertRaises(gate.GateError):
                gate.validate_reclaim(gate.parse_reclaim_line(bad_line, 123), 123)

    def test_rx_reclaim_requires_its_own_fresh_pid_crash_and_nonzero_count(self):
        line = "APP_LIFECYCLE|event=rx_reclaim|app_id=7|pid=123|is_crash=true|rx_bufs=2"
        parsed = gate.parse_rx_reclaim_line(line, 123)
        self.assertEqual("2", gate.validate_rx_reclaim(parsed, 123)["rx_bufs"])
        self.assertIsNone(gate.parse_rx_reclaim_line(line.replace("pid=123", "pid=124"), 123))
        self.assertIsNone(gate.parse_rx_reclaim_line(line.replace("is_crash=true", "is_crash=false"), 123))
        zero = line.replace("rx_bufs=2", "rx_bufs=0")
        with self.assertRaises(gate.GateError):
            gate.validate_rx_reclaim(gate.parse_rx_reclaim_line(zero, 123), 123)

    def test_second_get_helper_uses_existing_connection_without_waiting(self):
        class FakeConn:
            host = "sut.example"
            port = 8080
            sock = object()
            def __init__(self): self.calls = []
            def putrequest(self, *args, **kwargs): self.calls.append(("request", args, kwargs))
            def putheader(self, *args): self.calls.append(("header", args))
            def endheaders(self): self.calls.append(("endheaders",))

        conn = FakeConn()
        gate.send_keepalive_get_without_waiting(conn, "/healthz")
        self.assertEqual(("request", ("GET", "/healthz"),
                          {"skip_accept_encoding": True, "skip_host": True}), conn.calls[0])
        self.assertEqual(("endheaders",), conn.calls[-1])
        self.assertFalse(any("response" in str(call).lower() for call in conn.calls))

    def test_process_identity_ignores_exec_cmdline_change_but_checks_starttime(self):
        started = {"pid": 123, "starttime_ticks": "77", "cmdline": "/bin/sh wrapper"}
        execed = {"pid": 123, "starttime_ticks": "77", "cmdline": "/opt/app"}
        reused = {"pid": 123, "starttime_ticks": "78", "cmdline": "/opt/app"}
        self.assertTrue(gate.same_process_identity(execed, started))
        self.assertFalse(gate.same_process_identity(reused, started))

    def test_startup_retries_http_until_same_live_child_is_registered(self):
        class FakeApp:
            def poll(self): return None
        class FakeConn:
            def close(self): pass

        identity = {"pid": 321, "starttime_ticks": "99", "cmdline": "wrapper"}
        http_result = {"status": 200, "body_bytes": 3, "target": "/healthz"}
        sample = live_sample(pid=321, app_id=4, connections=1)
        with mock.patch.object(gate, "proc_identity", return_value=identity), \
             mock.patch.object(gate, "http_open_keepalive",
                               side_effect=[OSError("not listening yet"), (FakeConn(), http_result)]) as http, \
             mock.patch.object(gate, "probe_uds", return_value=sample), \
             mock.patch.object(gate.time, "sleep"):
            conn, first_http, observed = gate.wait_for_initial_live_connection(
                "http://sut:8080/healthz", "/tmp/mgmt.sock", FakeApp(), 321, identity, 0, 1,
                gate.time.monotonic() + 1)
        self.assertIsInstance(conn, FakeConn)
        self.assertEqual(http_result, first_http)
        self.assertEqual(sample, observed)
        self.assertEqual(2, http.call_count)

    def test_registration_captures_existing_udp_connection_baseline_before_http(self):
        class FakeApp:
            def poll(self): return None

        identity = {"pid": 321, "starttime_ticks": "99", "cmdline": "wrapper"}
        baseline = live_sample(pid=321, app_id=4, connections=3)
        with mock.patch.object(gate, "proc_identity", return_value=identity), \
             mock.patch.object(gate, "probe_uds", return_value=baseline):
            captured = gate.wait_for_app_registration(
                "/tmp/mgmt.sock", FakeApp(), 321, identity, 1, gate.time.monotonic() + 1)
        self.assertEqual(3, captured["connections"])

    def test_registration_fails_if_temporary_child_exits_before_registering(self):
        class DeadApp:
            def poll(self): return 17

        identity = {"pid": 321, "starttime_ticks": "99", "cmdline": "wrapper"}
        with mock.patch.object(gate, "proc_identity", return_value=identity), \
             mock.patch.object(gate, "probe_uds") as probe:
            with self.assertRaisesRegex(gate.GateError, "exited during startup"):
                gate.wait_for_app_registration(
                    "/tmp/mgmt.sock", DeadApp(), 321, identity, 1, gate.time.monotonic() + 1)
        probe.assert_not_called()

    def test_http_endpoint_port_must_be_the_declared_exclusive_app_port(self):
        self.assertEqual(8080, gate.validate_url_port("http://sut:8080/healthz", 8080))
        self.assertEqual(443, gate.validate_url_port("https://sut/healthz", 443))
        with self.assertRaisesRegex(gate.GateError, "does not match"):
            gate.validate_url_port("http://sut:8081/healthz", 8080)

    def test_daemon_log_guard_rejects_truncate_and_rotation_and_accepts_append(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "daemon.log"
            path.write_bytes(b"old lifecycle tail")
            initial = gate.log_identity(path)
            marker = gate.capture_log_marker(path, initial["size"])
            with path.open("ab") as stream:
                stream.write(b"new record\n")
            self.assertGreaterEqual(gate.log_prefix_guard(path, initial, marker)["size"], initial["size"])
            path.write_bytes(b"short")
            with self.assertRaisesRegex(gate.GateError, "truncated"):
                gate.log_prefix_guard(path, initial, marker)
            path.write_bytes(b"replacement content longer than original")
            with self.assertRaisesRegex(gate.GateError, "tail changed"):
                gate.log_prefix_guard(path, initial, marker)
            replacement = Path(tmp) / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            with self.assertRaisesRegex(gate.GateError, "rotated"):
                gate.log_prefix_guard(path, initial, marker)


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/chaos/test_chaos_app_reclaim_gate.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
