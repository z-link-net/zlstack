#!/usr/bin/env python3
"""Local HTTP/3 integration tests for the fallback benchmark worker."""
import asyncio
import json
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3_ALPN, H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration

WORKER = Path(__file__).resolve().parents[3] / "tools/bench/h3_tls_worker.py"


class HistogramTests(unittest.TestCase):
    def test_bucket_boundaries_and_bounded_storage(self):
        spec = importlib.util.spec_from_file_location("h3_worker", WORKER)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        histogram = module.LatencyHistogram()
        samples = ((99_999, 0), (100_000, 1), (9_999_999, 99),
                   (10_000_000, 101), (999_999_999, 1090),
                   (1_000_000_000, 1091), (29_999_999_999, 1284),
                   (30_000_000_000, 1291))
        for value, expected in samples:
            self.assertEqual(histogram.bucket_index(value), expected)
            histogram.record(value)
        for _ in range(100_000):
            histogram.record(120_000)
        self.assertEqual(histogram.count, 100_008)
        self.assertLessEqual(len(histogram.buckets), 1292)
        self.assertLess(histogram.percentile_ns(50), 1_000_000)
        other = module.LatencyHistogram()
        other.record(150_000)
        histogram.merge(other)
        self.assertEqual(sum(histogram.buckets.values()), histogram.count)
        self.assertEqual(histogram.sum_ns, sum(v for v, _ in samples) + 100_000 * 120_000 + 150_000)

    def test_worker_and_report_percentile_match(self):
        spec = importlib.util.spec_from_file_location("h3_worker", WORKER)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        report = (WORKER.parents[1] / "../scripts/bench/h2h3/run_6ip_h3_bench.sh").resolve().read_text()
        start = report.index("def bucket_lower_ns(idx):")
        end = report.index("def parse_latency_histogram(data):", start)
        for samples in ((120_000, 130_000, 140_000), (31_000_000_000, 40_000_000_000)):
            histogram = module.LatencyHistogram()
            for value in samples:
                histogram.record(value)
            scope = {"BUCKET_COUNT": 1292, "merged_max_ns": histogram.max_ns}
            exec(compile(report[start:end], "report", "exec"), scope)
            buckets = [histogram.buckets.get(i, 0) for i in range(1292)]
            for percentile in (50, 95, 99):
                self.assertEqual(histogram.percentile_ns(percentile),
                                 scope["merged_percentile"](buckets, histogram.count, percentile))


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.cert = Path(cls.tmp.name) / "cert.pem"
        cls.key = Path(cls.tmp.name) / "key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", str(cls.key), "-out", str(cls.cert), "-days", "1",
                        "-subj", "/CN=localhost"], check=True, capture_output=True)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    async def run_case(self, status, delay):
        tasks = set()
        observed = []

        class Server(QuicConnectionProtocol):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.http = H3Connection(self._quic)

            def quic_event_received(self, event):
                for item in self.http.handle_event(event):
                    if isinstance(item, HeadersReceived):
                        observed.append(item.stream_id)
                        async def reply(stream):
                            await asyncio.sleep(delay)
                            if status is not None:
                                self.http.send_headers(stream, [(b":status", str(status).encode())], end_stream=True)
                                self.transmit()
                        task = asyncio.create_task(reply(item.stream_id))
                        tasks.add(task)
                        task.add_done_callback(tasks.discard)

        config = QuicConfiguration(is_client=False, alpn_protocols=H3_ALPN)
        config.load_cert_chain(str(self.cert), str(self.key))
        server = await serve("127.0.0.1", 0, configuration=config, create_protocol=Server)
        port = server._transport.get_extra_info("sockname")[1]
        try:
            proc = await asyncio.create_subprocess_exec(
                "python3", str(WORKER), "--src-ip", "127.0.0.1", "--target-ip", "127.0.0.1",
                "--target-port", str(port), "--conns", "1", "--max-streams", "1", "--procs", "1",
                "--duration", "0.25", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            out, err = await asyncio.wait_for(proc.communicate(), timeout=9)
            data = json.loads(out)
            self.assertEqual(data["requests_sent"], len(observed))
            self.assertEqual(data["requests_sent"], data["requests_completed"] +
                             data["requests_drained_completed"] + data["requests_aborted_at_stop"])
            return proc.returncode, data, err.decode()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            server.close()

    async def test_bind_failure_is_reported(self):
        proc = await asyncio.create_subprocess_exec(
            "python3", str(WORKER), "--src-ip", "203.0.113.123", "--target-ip", "127.0.0.1",
            "--conns", "1", "--max-streams", "1", "--procs", "1", "--duration", "0.1",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await asyncio.wait_for(proc.communicate(), timeout=5)
        data = json.loads(out)
        self.assertEqual(proc.returncode, 2, err.decode())
        self.assertTrue(data["connection_errors"])
        self.assertFalse(data["valid"])

    async def test_header_only_200(self):
        code, data, err = await self.run_case(200, 0.01)
        self.assertEqual(code, 0, err)
        self.assertTrue(data["valid"])
        self.assertGreater(data["requests_completed"], 0)
        self.assertEqual(data["status_200"], data["requests_completed"])
        self.assertFalse(data["tls_verified"])
        self.assertEqual(data["latency_stats"]["count"], data["requests_completed"])
        self.assertEqual(sum(int(item.split(":")[1]) for item in data["latency_buckets"].split(",")), data["requests_completed"])
        self.assertEqual(data["latency_mode"], "bucket_interpolated")

    async def test_non_200_fails(self):
        code, data, _ = await self.run_case(500, 0.01)
        self.assertEqual(code, 2)
        self.assertGreater(data["status_other"], 0)
        self.assertFalse(data["valid"])

    async def test_response_after_deadline_is_drained(self):
        code, data, _ = await self.run_case(200, 0.4)
        self.assertEqual(code, 2)
        self.assertEqual(data["requests_completed"], 0)
        self.assertEqual(data["requests_drained_completed"], 1)
        self.assertEqual(data["requests_aborted_at_stop"], 0)

    async def test_missing_response_is_aborted(self):
        code, data, _ = await self.run_case(None, 0)
        self.assertEqual(code, 2)
        self.assertEqual(data["requests_aborted_at_stop"], 1)
        self.assertFalse(data["valid"])


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/bench/h2h3/test_h3_tls_worker.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
