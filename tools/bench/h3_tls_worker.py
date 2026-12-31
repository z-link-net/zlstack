#!/usr/bin/env python3
"""
h3_tls_worker.py - Real HTTP/3 + TLS 1.3 Stress Testing Client Worker
Performs authentic TLS 1.3 handshakes, opens concurrent HTTP/3 streams,
and measures request/sec, status 200 OK delivery, and end-to-end latency.
"""
import argparse
import asyncio
import json
import math
import os
import socket
import sys
import time

from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection
from aioquic.h3.connection import H3Connection, H3_ALPN
from aioquic.h3.events import HeadersReceived, DataReceived

class LatencyHistogram:
    """Bounded histogram using the zlbench latency bucket boundaries."""
    def __init__(self):
        self.buckets = {}
        self.count = 0
        self.sum_ns = 0
        self.min_ns = 0
        self.max_ns = 0

    @staticmethod
    def bucket_index(ns):
        us = ns // 1_000
        if us < 100:
            return 0
        if us < 10_000:
            return min(1 + (us - 100) // 100, 100)
        if us < 1_000_000:
            return min(101 + (us // 1_000 - 10), 1090)
        if us < 30_000_000:
            return min(1091 + (us // 1_000 - 1000) // 150, 1290)
        return 1291

    @staticmethod
    def lower_bound(index):
        if index == 0:
            return 50_000
        if index <= 100:
            return (100 + (index - 1) * 100) * 1_000
        if index <= 1090:
            return (10 + index - 101) * 1_000_000
        if index <= 1290:
            return (1000 + (index - 1091) * 150) * 1_000_000
        return 30_000_000_000

    def record(self, ns):
        index = self.bucket_index(ns)
        self.buckets[index] = self.buckets.get(index, 0) + 1
        self.count += 1
        self.sum_ns += ns
        self.min_ns = min(self.min_ns, ns) if self.count > 1 else ns
        self.max_ns = max(self.max_ns, ns)

    def merge(self, other):
        if not other.count:
            return
        self.min_ns = min(self.min_ns, other.min_ns) if self.count else other.min_ns
        self.max_ns = max(self.max_ns, other.max_ns)
        self.count += other.count
        self.sum_ns += other.sum_ns
        for index, count in other.buckets.items():
            self.buckets[index] = self.buckets.get(index, 0) + count

    def percentile_ns(self, percentile):
        if not self.count:
            return 0
        target = math.ceil(self.count * percentile / 100)
        acc = 0
        for index, count in sorted(self.buckets.items()):
            previous = acc
            acc += count
            if acc >= target:
                lower = self.lower_bound(index)
                if count <= 1:
                    return lower
                upper = self.lower_bound(index + 1)
                if upper <= lower:
                    return lower
                return min(lower + (target - previous) / count * (upper - lower), self.max_ns)
        return self.max_ns

    def sparse(self):
        return ",".join(f"{index}:{count}" for index, count in sorted(self.buckets.items()))

    def stats(self):
        return {"count": self.count, "sum_ns": self.sum_ns,
                "min_ns": self.min_ns, "max_ns": self.max_ns}


class H3BenchProtocol(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = None
        self.active_streams = {}  # stream_id -> (start_time, status)
        self.requests_sent = 0
        self.deadline = 0.0
        self.drained_completed = 0
        self.drained_non_200 = 0
        self.completed_reqs = 0
        self.status_200_count = 0
        self.status_other_count = 0
        self.total_bytes = 0
        self.latency = LatencyHistogram()
        self.stream_futures = {}

    def quic_event_received(self, event):
        if self.http is not None:
            for http_event in self.http.handle_event(event):
                self.handle_http_event(http_event)
        super().quic_event_received(event)

    def handle_http_event(self, event):
        if isinstance(event, HeadersReceived):
            status = 0
            for key, value in event.headers:
                if key == b":status":
                    try:
                        status = int(value.decode())
                    except ValueError:
                        status = 0
            if event.stream_id in self.active_streams and status >= 200:
                start_t, _ = self.active_streams[event.stream_id]
                self.active_streams[event.stream_id] = (start_t, status)
        elif isinstance(event, DataReceived):
            self.total_bytes += len(event.data)
        else:
            return

        if not event.stream_ended or event.stream_id not in self.active_streams:
            return
        now = time.perf_counter()
        start_t, status = self.active_streams.pop(event.stream_id)
        if now <= self.deadline:
            self.latency.record(int((now - start_t) * 1_000_000_000))
            self.completed_reqs += 1
            if status == 200:
                self.status_200_count += 1
            else:
                self.status_other_count += 1
        else:
            self.drained_completed += 1
            if status != 200:
                self.drained_non_200 += 1
        fut = self.stream_futures.pop(event.stream_id, None)
        if fut is not None and not fut.done():
            fut.set_result(True)

async def run_connection_pipeline(src_ip, target_ip, target_port, duration, max_in_flight, results_list, conns_count=1):
    cfg = QuicConfiguration(
        is_client=True,
        alpn_protocols=H3_ALPN,
        verify_mode=0,
        max_data=100 * 1024 * 1024,
        max_stream_data=10 * 1024 * 1024,
    )
    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    transport = None
    protocol = None
    try:
        sock.bind((src_ip, 0))
        t_start_hs = time.perf_counter()
        conn = QuicConnection(configuration=cfg)
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: H3BenchProtocol(conn), sock=sock
        )
        hs_timeout = max(15.0, min(60.0, conns_count * 0.025))
        protocol.connect((target_ip, target_port))
        await asyncio.wait_for(protocol.wait_connected(), timeout=hs_timeout)
        handshake_time = time.perf_counter() - t_start_hs
        protocol.http = H3Connection(protocol._quic)
        authority = f"{target_ip}:{target_port}".encode()
        end_time = time.perf_counter() + duration
        protocol.deadline = end_time
        in_flight_futs = set()

        while time.perf_counter() < end_time:
            while len(in_flight_futs) >= max_in_flight and time.perf_counter() < end_time:
                _, in_flight_futs = await asyncio.wait(in_flight_futs, return_when=asyncio.FIRST_COMPLETED, timeout=0.01)
                protocol.transmit()
            if time.perf_counter() >= end_time:
                break
            stream_id = protocol._quic.get_next_available_stream_id()
            fut = loop.create_future()
            protocol.stream_futures[stream_id] = fut
            protocol.active_streams[stream_id] = (time.perf_counter(), 0)
            in_flight_futs.add(fut)
            protocol.http.send_headers(
                stream_id=stream_id,
                headers=[(b":method", b"GET"), (b":scheme", b"https"),
                         (b":authority", authority), (b":path", b"/")],
                end_stream=True,
            )
            protocol.requests_sent += 1
            protocol.transmit()

        if in_flight_futs:
            await asyncio.wait(in_flight_futs, timeout=2.0)
        results_list.append({
            "handshake_time": handshake_time,
            "sent": protocol.requests_sent,
            "completed": protocol.completed_reqs,
            "status_200": protocol.status_200_count,
            "status_other": protocol.status_other_count,
            "drained_completed": protocol.drained_completed,
            "drained_non_200": protocol.drained_non_200,
            "aborted": len(protocol.active_streams),
            "latency": protocol.latency,
            "bytes": protocol.total_bytes,
        })
    finally:
        if protocol is not None:
            protocol.close()
            try:
                await asyncio.wait_for(protocol.wait_closed(), timeout=1.0)
            except (asyncio.TimeoutError, ConnectionError):
                pass
        if transport is not None:
            transport.close()
        else:
            sock.close()

async def run_proc_batch(src_ip, target_ip, target_port, duration, max_streams, conns_count):
    results = []
    async def staggered_run(idx):
        if idx > 0:
            await asyncio.sleep(min(idx * 0.001, 3.0))
        await run_connection_pipeline(
            src_ip, target_ip, target_port,
            duration, max_streams, results, conns_count
        )

    tasks = [staggered_run(i) for i in range(conns_count)]
    t0 = time.perf_counter()
    outcomes = await asyncio.gather(*tasks, return_exceptions=True)
    for outcome in outcomes:
        if isinstance(outcome, BaseException):
            results.append({"error": f"{type(outcome).__name__}: {outcome}"})
    bench_duration = time.perf_counter() - t0
    return results, bench_duration

def subproc_entry(args_tuple):
    src_ip, target_ip, target_port, duration, max_streams, conns_count = args_tuple
    return asyncio.run(run_proc_batch(src_ip, target_ip, target_port, duration, max_streams, conns_count))

def main():
    parser = argparse.ArgumentParser(description="Real HTTP/3 TLS Benchmark Worker")
    parser.add_argument("--src-ip", required=True, help="Local IP address to bind")
    parser.add_argument("--target-ip", default=os.environ.get("SUT_IP", "192.168.2.148"), help="Target server IP")
    parser.add_argument("--target-port", type=int, default=8443, help="Target QUIC port")
    parser.add_argument("--conns", type=int, default=4, help="Number of concurrent QUIC connections")
    parser.add_argument("--max-streams", type=int, default=10, help="Max in-flight streams per connection")
    parser.add_argument("--duration", type=float, default=10.0, help="Test duration in seconds")
    parser.add_argument("--procs", type=int, default=0, help="Number of worker processes (0 = auto)")
    parser.add_argument("--output", default="", help="Path to write JSON output")
    args = parser.parse_args()
    if args.conns < 1 or args.max_streams < 1 or args.duration <= 0 or args.procs < 0:
        parser.error("conns, max-streams and duration must be positive; procs must be nonnegative")

    if args.procs > 0:
        num_procs = args.procs
    else:
        num_procs = min(4, max(1, args.conns))
    conns_per_proc = [args.conns // num_procs] * num_procs
    for i in range(args.conns % num_procs):
        conns_per_proc[i] += 1
    conns_per_proc = [c for c in conns_per_proc if c > 0]

    all_results = []
    bench_duration = 0.0

    if len(conns_per_proc) == 1:
        results, dur = asyncio.run(run_proc_batch(args.src_ip, args.target_ip, args.target_port, args.duration, args.max_streams, conns_per_proc[0]))
        all_results = results
        bench_duration = dur
    else:
        import multiprocessing
        tasks_args = [
            (args.src_ip, args.target_ip, args.target_port, args.duration, args.max_streams, c)
            for c in conns_per_proc
        ]
        with multiprocessing.Pool(processes=len(conns_per_proc)) as pool:
            proc_outputs = pool.map(subproc_entry, tasks_args)
        for res, dur in proc_outputs:
            all_results.extend(res)
            if dur > bench_duration:
                bench_duration = dur

    total_sent = sum(r.get("sent", 0) for r in all_results)
    total_drained = sum(r.get("drained_completed", 0) for r in all_results)
    total_drained_non_200 = sum(r.get("drained_non_200", 0) for r in all_results)
    total_aborted = sum(r.get("aborted", 0) for r in all_results)
    errors = [r["error"] for r in all_results if "error" in r]
    total_completed = sum(r.get("completed", 0) for r in all_results)
    total_200 = sum(r.get("status_200", 0) for r in all_results)
    total_other = sum(r.get("status_other", 0) for r in all_results)
    total_bytes = sum(r.get("bytes", 0) for r in all_results)
    hs_times = [r["handshake_time"] for r in all_results if r.get("handshake_time", 0) > 0]
    avg_hs_ms = (sum(hs_times) / len(hs_times) * 1000.0) if hs_times else 0.0

    latency = LatencyHistogram()
    for result in all_results:
        if "latency" in result:
            latency.merge(result["latency"])
    p50 = latency.percentile_ns(50) / 1_000_000
    p95 = latency.percentile_ns(95) / 1_000_000
    p99 = latency.percentile_ns(99) / 1_000_000
    avg_lat = latency.sum_ns / latency.count / 1_000_000 if latency.count else 0.0
    # 每个连接独立测量 duration 秒；不将握手和排空计入 QPS 分母。
    rps = total_completed / args.duration
    valid = (len(all_results) == args.conns and not errors and total_sent > 0 and
             total_completed > 0 and total_other == 0 and total_drained_non_200 == 0 and
             total_aborted == 0 and latency.count == total_completed and
             total_sent == total_completed + total_drained + total_aborted)

    out_data = {
        "src_ip": args.src_ip,
        "conns": args.conns,
        "duration": bench_duration,
        "total_requests": total_completed,
        "requests_sent": total_sent,
        "requests_completed": total_completed,
        "requests_drained_completed": total_drained,
        "requests_drained_non_2xx": total_drained_non_200,
        "requests_aborted_at_stop": total_aborted,
        "connection_errors": errors,
        "valid": valid,
        "aborted": False,
        "tls_verified": False,
        "measurement_duration_s": args.duration,
        "qps_basis": "sum_per_connection_measurement_windows",
        "status_200": total_200,
        "status_other": total_other,
        "qps": rps,
        "avg_handshake_ms": avg_hs_ms,
        "avg_latency_ms": avg_lat,
        "p50_latency_ms": p50,
        "p95_latency_ms": p95,
        "p99_latency_ms": p99,
        "latency_mode": "bucket_interpolated",
        "latency_buckets": latency.sparse(),
        "latency_stats": latency.stats(),
        "total_bytes": total_bytes,
    }

    if args.output:
        with open(args.output, "w") as f:
            json.dump(out_data, f, indent=2)
    print(json.dumps(out_data))
    return 0 if valid else 2

if __name__ == "__main__":
    sys.exit(main())
