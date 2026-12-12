#!/usr/bin/env python3
"""Sample live TX counters and one configured AF_XDP queue via management UDS.

The pipeline counters are process-global. ``queue-json`` exposes only the
daemon's configured ``af_xdp_queue``; ``--queue`` records the operator's
asserted queue id and does not claim that the UDS response carries an id.
"""

from __future__ import annotations

import argparse
import json
import re
import socket
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from sample_xdp_conservation import SampleError, read_process_starttime


TX_FIELDS = ("tx_alloc", "tx_submit", "cq_completion")
PIPELINE_FIELDS = (*TX_FIELDS, "conn_alloc", "conn_destroy")
QUEUE_FIELDS = (
    "rx_ring_occupancy", "tx_ring_occupancy", "fill_ring_occupancy",
    "completion_ring_occupancy", "mirror_ring_occupancy", "free_ring_occupancy",
    "rx_capacity", "tx_capacity", "fill_capacity", "comp_capacity",
)


def exchange(socket_path: Path, command: str, timeout: float) -> tuple[bytes, float]:
    started = time.monotonic()
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(timeout)
            client.connect(str(socket_path))
            client.sendall(command.encode("ascii") + b"\n")
            client.shutdown(socket.SHUT_WR)
            chunks = []
            total = 0
            while True:
                chunk = client.recv(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > 1_048_576:
                    raise SampleError(f"mgmt_response_too_large:{command}")
                chunks.append(chunk)
    except (OSError, TimeoutError) as exc:
        raise SampleError(f"mgmt_query_failed:{command}:{exc}") from exc
    return b"".join(chunks), time.monotonic() - started


def parse_pipeline_text(data: bytes) -> dict[str, int]:
    text = data.decode("utf-8", errors="strict")
    values: dict[str, int] = {}
    for line in text.splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key in PIPELINE_FIELDS:
            if not value.isdecimal():
                raise SampleError(f"invalid_pipeline_{key}={value!r}")
            if key in values:
                raise SampleError(f"duplicate_pipeline_field:{key}")
            values[key] = int(value)
    missing = set(PIPELINE_FIELDS) - values.keys()
    if missing:
        raise SampleError("missing_pipeline_fields=" + ",".join(sorted(missing)))
    return values


def read_process_resources(pid: int, proc_root: Path = Path("/proc")) -> dict[str, int]:
    process_dir = proc_root / str(pid)
    try:
        status = (process_dir / "status").read_text(encoding="utf-8")
        fd_count = sum(1 for _ in (process_dir / "fd").iterdir())
    except OSError as exc:
        raise SampleError(f"process_resources_unavailable_pid{pid}:{exc}") from exc
    rss = re.findall(r"^VmRSS:\s*([0-9]+)\s+kB\s*$", status, re.MULTILINE)
    if len(rss) != 1:
        raise SampleError(f"missing_or_invalid_VmRSS_pid{pid}")
    return {"rss_kb": int(rss[0]), "fd_count": fd_count}


def parse_queue_json(data: bytes) -> dict[str, int]:
    try:
        obj = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SampleError(f"invalid_queue_json:{exc}") from exc
    schema = obj.get("schema_version") if isinstance(obj, dict) else None
    if (not isinstance(obj, dict) or isinstance(schema, bool) or schema != 1
            or obj.get("view") != "queue"):
        raise SampleError("invalid_queue_json_schema_or_view")
    values: dict[str, int] = {}
    for field in QUEUE_FIELDS:
        value = obj.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise SampleError(f"missing_or_invalid_queue_field:{field}")
        values[field] = value
    for field in ("rx_capacity", "tx_capacity", "fill_capacity", "comp_capacity"):
        if values[field] == 0:
            raise SampleError(f"zero_queue_capacity:{field}")
    return values


def validate_backend_info(data: bytes, expected_pid: int) -> None:
    text = data.decode("utf-8", errors="strict")
    backend = re.findall(r"^Backend:\s*(\S+)\s*$", text, re.MULTILINE)
    pids = re.findall(r"^Pid:\s*([0-9]+)\s*$", text, re.MULTILINE)
    if len(backend) != 1:
        raise SampleError("missing_or_duplicate_backend_info")
    if backend[0] != "af_xdp":
        raise SampleError(f"backend_not_af_xdp:{backend[0]}")
    if len(pids) != 1:
        raise SampleError("missing_or_duplicate_info_pid")
    info_pid = int(pids[0])
    if info_pid != expected_pid:
        raise SampleError(f"mgmt_pid_mismatch_expected{expected_pid}_got{info_pid}")


def validate_counters(current: dict[str, int], previous: dict[str, int] | None) -> None:
    if previous is None:
        return
    for field in PIPELINE_FIELDS:
        if current[field] < previous[field]:
            raise SampleError(f"counter_reset_or_daemon_restart_{field}")


def counter_relation_estimates(counters: dict[str, int]) -> dict[str, int | str]:
    return {
        "tx_alloc_minus_tx_submit": counters["tx_alloc"] - counters["tx_submit"],
        "tx_submit_minus_cq_completion": counters["tx_submit"] - counters["cq_completion"],
        "interpretation": "inferred only: independent atomic loads and lent TX make cross-counter gaps non-linearizable",
    }


def sample(socket_path: Path, pid: int, queue: int, count: int, interval: float,
           timeout: float, output: Path | None, quiescent_last: bool,
           proc_root: Path = Path("/proc")) -> None:
    if count < 2:
        raise SampleError("at_least_two_samples_required")
    if not socket_path.exists():
        raise SampleError("mgmt_socket_missing")
    starttime = read_process_starttime(pid, proc_root)
    if output:
        try:
            out = output.open("x", encoding="utf-8")
        except FileExistsError as exc:
            raise SampleError(f"output_exists_refusing_overwrite:{output}") from exc
    else:
        out = sys.stdout

    previous_start = time.monotonic()
    previous_counters = None
    previous_resources = None
    recent: list[dict] = []
    tx_progress_seen = False
    try:
        for index in range(1, count + 1):
            time.sleep(interval)
            sample_started = time.monotonic()
            if read_process_starttime(pid, proc_root) != starttime:
                raise SampleError(f"daemon_restart_detected_pid{pid}")

            info_data, info_rtt = exchange(socket_path, "show info", timeout)
            validate_backend_info(info_data, pid)
            pipeline_data, pipeline_rtt = exchange(socket_path, "show pipeline", timeout)
            counters = parse_pipeline_text(pipeline_data)
            queue_data, queue_rtt = exchange(socket_path, "show queue-json", timeout)
            gauges = parse_queue_json(queue_data)
            validate_counters(counters, previous_counters)
            resources = read_process_resources(pid, proc_root)
            if read_process_starttime(pid, proc_root) != starttime:
                raise SampleError(f"daemon_restart_detected_pid{pid}")

            counter_delta = None
            if previous_counters is not None:
                counter_delta = {
                    field: counters[field] - previous_counters[field]
                    for field in PIPELINE_FIELDS
                }
                tx_progress_seen = tx_progress_seen or counter_delta["tx_submit"] > 0
            resource_delta = None
            if previous_resources is not None:
                resource_delta = {
                    field: resources[field] - previous_resources[field]
                    for field in resources
                }
            previous_counters = counters
            previous_resources = resources

            actual_elapsed = sample_started - previous_start
            previous_start = sample_started
            collection_elapsed = time.monotonic() - sample_started
            payload = {
                "sample": index,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "sample_elapsed_seconds": round(actual_elapsed, 6),
                "sample_lag_seconds": round(max(0.0, actual_elapsed - interval), 6),
                "collection_elapsed_seconds": round(collection_elapsed, 6),
                "daemon_pid": pid,
                "daemon_starttime_ticks": starttime,
                "backend": "af_xdp",
                "queue_id_asserted_by_operator": queue,
                "scope": "process-global TX counters; one configured queue-json view; no tx_region_used gauge",
                "source": "management_uds_live",
                "query_rtt_seconds": {
                    "info": round(info_rtt, 6),
                    "pipeline": round(pipeline_rtt, 6),
                    "queue": round(queue_rtt, 6),
                },
                "tx_counters_process_global": counters,
                "tx_counter_delta": counter_delta,
                "daemon_resources": resources,
                "resource_delta": resource_delta,
                "connection_counters": {
                    "conn_alloc": counters["conn_alloc"],
                    "conn_destroy": counters["conn_destroy"],
                },
                "counter_relation_estimates": counter_relation_estimates(counters),
                "counter_delta_semantics": "observed differences between separate snapshots; not a strong cross-counter consistency proof",
                "queue_gauges": gauges,
            }
            recent.append(payload)
            recent = recent[-2:]
            out.write(json.dumps(payload, sort_keys=True) + "\n")
            out.flush()

        if quiescent_last:
            if count < 2 or any(
                not (
                    row["tx_counters_process_global"]["tx_submit"]
                    == row["tx_counters_process_global"]["cq_completion"]
                    and row["queue_gauges"]["tx_ring_occupancy"] == 0
                    and row["queue_gauges"]["completion_ring_occupancy"] == 0
                )
                for row in recent
            ):
                raise SampleError("tx_not_quiescent_for_two_samples")
        if not tx_progress_seen:
            raise SampleError("no_tx_submit_progress_no_conservation_claim")
        print(f"MGMT_TX_SAMPLE_RESULT=PASS samples={count} queue={queue} conservation_scope=observational", file=out)
    finally:
        if output:
            out.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True, help="management UDS path")
    parser.add_argument("--pid", type=int, required=True, help="zlstackd PID for /proc starttime checks")
    parser.add_argument("--queue", type=int, required=True,
                        help="operator-asserted id selected by daemon af_xdp_queue config; queue-json exposes only that configured queue")
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--timeout", type=float, default=2.0, help="per UDS request timeout seconds")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--quiescent-last", action="store_true",
                        help="require final two samples to have drained process TX counters and selected queue rings")
    args = parser.parse_args()
    if args.pid < 1 or args.queue < 0 or args.samples < 2 or args.interval <= 0 or args.timeout <= 0:
        parser.error("pid must be positive, samples >= 2, queue nonnegative, interval/timeout > 0")
    try:
        sample(args.socket, args.pid, args.queue, args.samples, args.interval,
               args.timeout, args.output, args.quiescent_last)
    except (SampleError, OSError, UnicodeError) as exc:
        print(f"MGMT_TX_CONSERVATION_RESULT=FAIL reason={exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
