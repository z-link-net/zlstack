#!/usr/bin/env python3
"""Fault-injection tests for soak_48h_check.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
HELPER = HERE / "soak_48h_check.py"
sys.path.insert(0, str(HERE))
import soak_48h_check as check


def valid_metrics() -> dict:
    return {
        "requests_sent": 10001,
        "requests_completed": 10000,
        "requests_success": 9999,
        "requests_failed": 1,
        "requests_aborted_at_stop": 0,
        "requests_inflight": 0,
        "valid": True,
        "aborted": False,
        "latency_samples": 10000,
        "failed_latency_samples": 1,
        "qps": 1234.56,
        "latency_ms": {"p50": 1.25, "p99": 9.75},
    }


def valid_live() -> dict:
    return {
        "schema": "zlstack.cli/v1",
        "command": "conn-stats",
        "sample_mode": "snapshot",
        "truncated": False,
        "instance": None,
        "ts_ms": 123,
        "data": {"conn_lifecycle": {"live": 7}},
    }


class FileFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "input.json"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def write_json(self, value: object) -> Path:
        self.path.write_text(json.dumps(value), encoding="utf-8")
        return self.path

    def write_raw(self, value: str) -> Path:
        self.path.write_text(value, encoding="utf-8")
        return self.path


class MetricsTests(FileFixture):
    def test_accepts_actual_zlbench_contract_and_fractional_qps(self) -> None:
        got = check.parse_metrics(self.write_json(valid_metrics()))
        self.assertEqual(got, (1234.56, 1.25, 9.75, 1))

    def test_missing_required_fields_fail_closed(self) -> None:
        for key in (
            "qps", "requests_sent", "requests_completed", "requests_success",
            "requests_failed", "requests_aborted_at_stop", "requests_inflight",
            "valid", "aborted", "latency_samples", "failed_latency_samples", "latency_ms",
        ):
            with self.subTest(key=key):
                data = valid_metrics()
                del data[key]
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_missing_latency_percentile_fails_closed(self) -> None:
        for key in ("p50", "p99"):
            with self.subTest(key=key):
                data = valid_metrics()
                del data["latency_ms"][key]
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_invalid_json_and_non_object_fail_closed(self) -> None:
        for raw in ("", "{bad", "[]", "NaN"):
            with self.subTest(raw=raw):
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_raw(raw))

    def test_non_finite_qps_and_latency_fail_closed(self) -> None:
        for field, value in (("qps", float("inf")), ("qps", float("nan")),
                             ("p50", float("inf")), ("p99", float("nan"))):
            with self.subTest(field=field, value=value):
                data = valid_metrics()
                if field == "qps":
                    data[field] = value
                else:
                    data["latency_ms"][field] = value
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_extremely_large_integer_qps_fails_closed(self) -> None:
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_raw(
                '{"qps":' + "9" * 400 +
                ',"requests_sent":1,"requests_completed":1,"requests_success":1,'
                '"requests_failed":0,"requests_aborted_at_stop":0,"requests_inflight":0,'
                '"valid":true,"aborted":false,"latency_samples":1,"failed_latency_samples":0,'
                '"latency_ms":{"p50":1,"p99":2}}'
            ))

    def test_zero_or_negative_qps_and_latency_fail(self) -> None:
        for field, value in (("qps", 0), ("qps", -1), ("p50", -0.1), ("p99", -1)):
            with self.subTest(field=field, value=value):
                data = valid_metrics()
                if field == "qps":
                    data[field] = value
                else:
                    data["latency_ms"][field] = value
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_zero_requests_fail(self) -> None:
        data = valid_metrics()
        data["requests_sent"] = 0
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_error_rate_at_boundary_fails(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=2000, requests_completed=1999, requests_success=1999,
            requests_failed=1, latency_samples=1999, failed_latency_samples=1,
        )
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_error_rate_below_boundary_passes(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=2001, requests_completed=2000, requests_success=2000,
            requests_failed=1, latency_samples=2000, failed_latency_samples=1,
        )
        self.assertEqual(check.parse_metrics(self.write_json(data))[3], 1)

    def test_non_2xx_completed_responses_count_toward_error_rate(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=2000, requests_completed=2000, requests_success=1999,
            requests_failed=0, latency_samples=2000, failed_latency_samples=0,
        )
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_aborted_at_stop_is_allowed_when_conserved(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=10002, requests_completed=10000, requests_success=10000,
            requests_failed=0, requests_aborted_at_stop=2,
            latency_samples=10000, failed_latency_samples=0,
        )
        self.assertEqual(check.parse_metrics(self.write_json(data))[3], 0)

    def test_drained_responses_are_conserved_without_changing_window_latency(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=10009, requests_drained_completed=8,
            requests_drained_failed=0, requests_drained_non_2xx=0, drain_duration_s=0.015,
        )
        self.assertEqual(check.parse_metrics(self.write_json(data)), (1234.56, 1.25, 9.75, 1))

    def test_incomplete_or_invalid_drain_schema_fails_closed(self) -> None:
        base = valid_metrics()
        base.update(requests_sent=10009, requests_drained_completed=8,
                    requests_drained_failed=0, requests_drained_non_2xx=0, drain_duration_s=0.01)
        for key in ("requests_drained_completed", "requests_drained_failed",
                    "requests_drained_non_2xx", "drain_duration_s"):
            with self.subTest(missing=key):
                data = base.copy()
                del data[key]
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))
        for mutation in ({"requests_drained_completed": True},
                         {"requests_drained_non_2xx": 9},
                         {"requests_drained_failed": -1},
                         {"drain_duration_s": -0.1},
                         {"requests_sent": 10008}):
            with self.subTest(mutation=mutation):
                data = base.copy()
                data.update(mutation)
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_drain_failures_and_non_2xx_count_toward_error_rate(self) -> None:
        for drained_completed, drained_failed, non_2xx in ((0, 6, 0), (6, 0, 6)):
            with self.subTest(drained_failed=drained_failed, non_2xx=non_2xx):
                data = valid_metrics()
                data.update(requests_sent=10006, requests_completed=10000,
                            requests_success=10000, requests_failed=0,
                            failed_latency_samples=0, requests_drained_completed=drained_completed,
                            requests_drained_failed=drained_failed,
                            requests_drained_non_2xx=non_2xx, drain_duration_s=0.01)
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_metrics_contract_invariants_fail_closed(self) -> None:
        mutations = (
            {"valid": False}, {"aborted": True}, {"requests_success": 0},
            {"requests_inflight": 1}, {"requests_sent": 10002},
            {"latency_samples": 9999}, {"failed_latency_samples": 0},
            {"latency_ms": {"p50": 3, "p99": 2}},
        )
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                data = valid_metrics()
                data.update(mutation)
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_bad_counts_and_boolean_numbers_fail(self) -> None:
        for key, value in (("requests_sent", -1), ("requests_sent", True),
                           ("requests_failed", 1.0), ("requests_success", "9999"),
                           ("requests_failed", 10001), ("requests_success", 10001)):
            with self.subTest(key=key, value=value):
                data = valid_metrics()
                data[key] = value
                with self.assertRaises(check.CheckError):
                    check.parse_metrics(self.write_json(data))

    def test_distributed_nodes_all_succeed(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 5000, "requests_completed": 5000, "requests_failed": 0},
            {"host": "198.51.100.32", "success": True, "client_samples": 10, "requests_sent": 5001, "requests_completed": 5000, "requests_failed": 1},
        ]
        self.assertEqual(check.parse_metrics(self.write_json(data))[3], 1)

    def test_distributed_single_node_failed_fails_strictly_and_under_tolerance(self) -> None:
        data = valid_metrics()
        data.update(valid=False, validity_reason="remote_node_failed")
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 5000, "requests_completed": 5000, "requests_failed": 0},
            {"host": "198.51.100.32", "success": False, "client_samples": 10, "requests_sent": 0, "error_msg": "远端进程非零退出 (exit=2)"},
        ]
        # Strict mode
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data), tolerate_client_saturation=False)
        # Tolerant mode must also fail closed
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data), tolerate_client_saturation=True)

    def test_distributed_duplicate_node_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 5000, "requests_completed": 5000, "requests_failed": 0},
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 5001, "requests_completed": 5000, "requests_failed": 1},
        ]
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data))
        self.assertIn("duplicate", str(ctx.exception))

    def test_distributed_node_zero_requests_sent_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 10001, "requests_completed": 10000, "requests_failed": 1},
            {"host": "198.51.100.32", "success": True, "client_samples": 10, "requests_sent": 0},
        ]
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data))
        self.assertIn("must have positive requests_sent", str(ctx.exception))

    def test_distributed_expected_nodes_contract(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 5000, "requests_completed": 5000, "requests_failed": 0},
            {"host": "198.51.100.32", "success": True, "client_samples": 10, "requests_sent": 5001, "requests_completed": 5000, "requests_failed": 1},
        ]
        # Exact match succeeds
        self.assertEqual(
            check.parse_metrics(self.write_json(data), expected_nodes=["198.51.100.31", "198.51.100.32"])[3],
            1,
        )
        # Missing node fails
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data), expected_nodes=["198.51.100.31", "198.51.100.33"])
        self.assertIn("missing", str(ctx.exception))

        # Extra node fails
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data), expected_nodes=["198.51.100.31"])
        self.assertIn("extra", str(ctx.exception))

        # Nodes absent when expected fails
        data_no_nodes = valid_metrics()
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data_no_nodes), expected_nodes=["198.51.100.31"])
        self.assertIn("absent", str(ctx.exception))

    def test_remote_node_failed_never_tolerated_even_without_nodes_array(self) -> None:
        data = valid_metrics()
        data.update(valid=False, validity_reason="remote_node_failed", requests_failed=0)
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data), tolerate_client_saturation=True)

    def test_distributed_node_drained_non_2xx_mismatch_fails(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=14001,
            requests_completed=10000,
            requests_failed=1,
            requests_drained_completed=4000,
            requests_drained_failed=0,
            requests_drained_non_2xx=0,
            drain_duration_s=0.1,
        )
        data["nodes"] = [
            {
                "host": "198.51.100.31",
                "success": True,
                "client_samples": 10,
                "requests_sent": 7000,
                "requests_completed": 5000,
                "requests_failed": 0,
                "requests_drained_completed": 2000,
                "requests_drained_failed": 0,
                "requests_drained_non_2xx": 2000,
            },
            {
                "host": "198.51.100.32",
                "success": True,
                "client_samples": 10,
                "requests_sent": 7001,
                "requests_completed": 5000,
                "requests_failed": 1,
                "requests_drained_completed": 2000,
                "requests_drained_failed": 0,
                "requests_drained_non_2xx": 0,
            },
        ]
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_distributed_node_drained_non_2xx_exceeds_completed_fails(self) -> None:
        data = valid_metrics()
        data.update(
            requests_sent=10011,
            requests_completed=10000,
            requests_failed=1,
            requests_drained_completed=10,
            requests_drained_failed=0,
            requests_drained_non_2xx=11,
            drain_duration_s=0.1,
        )
        data["nodes"] = [
            {
                "host": "198.51.100.31",
                "success": True,
                "client_samples": 10,
                "requests_sent": 10011,
                "requests_completed": 10000,
                "requests_failed": 1,
                "requests_drained_completed": 10,
                "requests_drained_failed": 0,
                "requests_drained_non_2xx": 11,
            },
        ]
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_distributed_empty_nodes_list_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = []
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_distributed_node_missing_samples_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 0, "requests_sent": 5000},
        ]
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data))

    def test_distributed_node_missing_completed_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 10001},
        ]
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data))
        self.assertIn("missing required field requests_completed", str(ctx.exception))

    def test_distributed_node_boolean_samples_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": True, "requests_sent": 10001, "requests_completed": 10000, "requests_failed": 1},
        ]
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data))
        self.assertIn("missing valid positive client_samples", str(ctx.exception))

    def test_distributed_node_aggregated_mismatch_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 5000, "requests_completed": 5000, "requests_failed": 0},
            {"host": "198.51.100.32", "success": True, "client_samples": 10, "requests_sent": 5000, "requests_completed": 5000, "requests_failed": 0},
        ]
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data))
        self.assertIn("aggregated node metrics do not match root metrics", str(ctx.exception))

    def test_distributed_node_conservation_violation_fails(self) -> None:
        data = valid_metrics()
        data["nodes"] = [
            {"host": "198.51.100.31", "success": True, "client_samples": 10, "requests_sent": 10001, "requests_completed": 9990, "requests_failed": 1},
        ]
        with self.assertRaises(check.CheckError) as ctx:
            check.parse_metrics(self.write_json(data))
        self.assertIn("violate requests_sent conservation", str(ctx.exception))

    def test_client_saturation_tolerated_only_when_server_errors_zero(self) -> None:
        data = valid_metrics()
        data.update(
            valid=False, validity_reason="client_saturation",
            requests_sent=10000, requests_completed=10000, requests_success=10000,
            requests_failed=0, failed_latency_samples=0,
        )
        # Strict fails
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data), tolerate_client_saturation=False)
        # Tolerated succeeds when server error is 0
        qps, _, _, failed = check.parse_metrics(self.write_json(data), tolerate_client_saturation=True)
        self.assertEqual(failed, 0)
        # But fails if server errors > 0
        data["requests_failed"] = 1
        data["requests_sent"] = 10001
        data["failed_latency_samples"] = 1
        with self.assertRaises(check.CheckError):
            check.parse_metrics(self.write_json(data), tolerate_client_saturation=True)


class LiveTests(FileFixture):
    def test_reads_live_from_actual_cli_envelope(self) -> None:
        self.assertEqual(check.parse_live(self.write_json(valid_live())), 7)

    def test_zero_live_is_valid(self) -> None:
        data = valid_live()
        data["data"]["conn_lifecycle"]["live"] = 0
        self.assertEqual(check.parse_live(self.write_json(data)), 0)

    def test_bad_envelope_fails_closed(self) -> None:
        mutations = (
            ("schema", "wrong"),
            ("command", "pipeline"),
            ("truncated", True),
            ("data", {"error": "unreachable"}),
            ("data", {"conn_lifecycle": {}}),
            ("data", {"conn_lifecycle": {"live": -1}}),
            ("data", {"conn_lifecycle": {"live": True}}),
        )
        for key, value in mutations:
            with self.subTest(key=key, value=value):
                data = valid_live()
                data[key] = value
                with self.assertRaises(check.CheckError):
                    check.parse_live(self.write_json(data))

    def test_missing_file_fails_closed(self) -> None:
        with self.assertRaises(check.CheckError):
            check.parse_live(self.path)


class CliTests(FileFixture):
    def run_helper(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(HELPER), *args],
            text=True,
            capture_output=True,
            check=False,
        )

    def test_metrics_cli_prints_four_columns_and_keeps_qps_precision(self) -> None:
        result = self.run_helper("metrics", str(self.write_json(valid_metrics())))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "1234.56 1.25 9.75 1")

    def test_invalid_metrics_cli_returns_nonzero_without_zero_fallback(self) -> None:
        data = valid_metrics()
        data["requests_sent"] = 0
        result = self.run_helper("metrics", str(self.write_json(data)))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertIn("requests_sent", result.stderr)

    def test_live_cli_prints_count(self) -> None:
        result = self.run_helper("live", str(self.write_json(valid_live())))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "7")


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/soak/test_soak_48h_check.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
