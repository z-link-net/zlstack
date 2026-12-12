#!/usr/bin/env python3
"""Sample fresh CQ_PIPELINE log records and check queue-local TX-region settling.

The sampler starts at the current EOF and requires a new record for every
selected queue in every window. It performs no requests and generates no load.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from sample_xdp_conservation import SampleError, read_process_starttime


FIELDS = (
    "comp_polls",
    "comp_desc",
    "comp_avg",
    "comp_max",
    "free_used",
    "free_pending",
    "free_overflow",
    "tx_inflight",
    "tx_peak",
    "tx_entries",
)
RECORD = re.compile(r"CQ_PIPELINE\|([^\r\n]*)")
CHECKPOINT_BYTES = 256


def parse_record(line: str) -> tuple[int, dict[str, int]] | None:
    match = RECORD.search(line)
    if not match:
        return None
    values: dict[str, int] = {}
    for part in re.split(r"[| ]+", match.group(1).strip()):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        if key in ("q", *FIELDS):
            if not value.isdecimal():
                raise SampleError(f"invalid_{key}={value!r}")
            if key in values:
                raise SampleError(f"duplicate_field_{key}")
            values[key] = int(value)
    missing = {"q", *FIELDS} - values.keys()
    if missing:
        raise SampleError("missing_fields=" + ",".join(sorted(missing)))
    return values.pop("q"), values


def validate_window(
    records: dict[int, dict[str, int]],
    queues: tuple[int, ...],
    previous: dict[int, dict[str, int]] | None = None,
) -> None:
    missing = set(queues) - records.keys()
    if missing:
        raise SampleError("missing_queues=" + ",".join(map(str, sorted(missing))))
    if previous is None:
        return
    for queue in queues:
        if records[queue]["comp_desc"] < previous[queue]["comp_desc"]:
            raise SampleError(f"comp_desc_decreased_q{queue}")


def read_new_records(
    path: Path,
    offset: int,
    identity: tuple[int, int],
    pending: bytes = b"",
    checkpoint: bytes = b"",
) -> tuple[list[tuple[int, dict[str, int]]], int, bytes, bytes]:
    try:
        stat = path.stat()
    except OSError as exc:
        raise SampleError(f"diagnostic_file_unavailable:{exc}") from exc
    current_identity = (stat.st_dev, stat.st_ino)
    if current_identity != identity or stat.st_size < offset:
        raise SampleError("diagnostic_file_rotated_or_truncated")
    try:
        with path.open("rb") as source:
            opened_stat = os.fstat(source.fileno())
            if (opened_stat.st_dev, opened_stat.st_ino) != identity:
                raise SampleError("diagnostic_file_rotated_or_truncated")
            if checkpoint:
                source.seek(offset - len(checkpoint))
                if source.read(len(checkpoint)) != checkpoint:
                    raise SampleError("diagnostic_file_overwritten_or_truncated")
            source.seek(offset)
            chunk = source.read()
            new_offset = source.tell()
            checkpoint_size = min(CHECKPOINT_BYTES, new_offset)
            source.seek(new_offset - checkpoint_size)
            new_checkpoint = source.read(checkpoint_size)
        final_stat = path.stat()
        if (final_stat.st_dev, final_stat.st_ino) != identity or final_stat.st_size < new_offset:
            raise SampleError("diagnostic_file_rotated_or_truncated")
    except OSError as exc:
        raise SampleError(f"diagnostic_read_failed:{exc}") from exc

    complete, separator, remainder = (pending + chunk).rpartition(b"\n")
    if not separator:
        return [], new_offset, pending + chunk, new_checkpoint
    records: list[tuple[int, dict[str, int]]] = []
    for raw_bytes in complete.split(b"\n"):
        raw = raw_bytes.decode("utf-8", errors="replace")
        if "Initializing zlstackd runtime" in raw or "zlstackd is fully operational" in raw:
            raise SampleError("daemon_restart_marker_detected")
        parsed = parse_record(raw)
        if parsed is not None:
            records.append(parsed)
    return records, new_offset, remainder, new_checkpoint


def snapshot_log(path: Path) -> tuple[tuple[int, int], int, bytes]:
    try:
        stat = path.stat()
        if stat.st_size == 0:
            raise SampleError("diagnostic_file_empty")
        with path.open("rb") as source:
            opened_stat = os.fstat(source.fileno())
            if (opened_stat.st_dev, opened_stat.st_ino) != (stat.st_dev, stat.st_ino):
                raise SampleError("diagnostic_file_rotated_or_truncated")
            checkpoint_size = min(CHECKPOINT_BYTES, stat.st_size)
            source.seek(stat.st_size - checkpoint_size)
            checkpoint = source.read(checkpoint_size)
        final_stat = path.stat()
        if ((final_stat.st_dev, final_stat.st_ino) != (stat.st_dev, stat.st_ino)
                or final_stat.st_size < stat.st_size):
            raise SampleError("diagnostic_file_rotated_or_truncated")
    except OSError as exc:
        raise SampleError(f"diagnostic_file_unavailable:{exc}") from exc
    return (stat.st_dev, stat.st_ino), stat.st_size, checkpoint


def sample(
    path: Path,
    pid: int,
    queues: tuple[int, ...],
    count: int,
    interval: float,
    timeout: float,
    output: Path | None,
    proc_root: Path = Path("/proc"),
) -> None:
    if count < 2:
        raise SampleError("at_least_two_samples_required")
    if not queues or len(set(queues)) != len(queues) or min(queues) < 0:
        raise SampleError("invalid_queue_selection")

    process_starttime = read_process_starttime(pid, proc_root)
    identity, offset, checkpoint = snapshot_log(path)
    pending = b""
    previous: dict[int, dict[str, int]] | None = None
    recent: list[dict[int, dict[str, int]]] = []

    if output:
        try:
            out = output.open("x", encoding="utf-8")
        except FileExistsError as exc:
            raise SampleError(f"output_exists_refusing_overwrite:{output}") from exc
    else:
        out = sys.stdout

    previous_window_end = time.monotonic()
    try:
        for index in range(1, count + 1):
            time.sleep(interval)
            deadline = time.monotonic() + timeout
            window: dict[int, dict[str, int]] = {}
            last_seen = previous
            while set(queues) - window.keys():
                if read_process_starttime(pid, proc_root) != process_starttime:
                    raise SampleError(f"daemon_restart_detected_pid{pid}")
                rows, offset, pending, checkpoint = read_new_records(
                    path, offset, identity, pending, checkpoint
                )
                for queue, row in rows:
                    if queue not in queues:
                        continue
                    if last_seen is not None and row["comp_desc"] < last_seen.get(queue, {}).get("comp_desc", 0):
                        raise SampleError(f"comp_desc_decreased_q{queue}")
                    last_seen = last_seen.copy() if last_seen is not None else {}
                    last_seen[queue] = row
                    window[queue] = row
                if set(queues) - window.keys():
                    if time.monotonic() >= deadline:
                        validate_window(window, queues)
                    time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))

            validate_window(window, queues, previous)
            if read_process_starttime(pid, proc_root) != process_starttime:
                raise SampleError(f"daemon_restart_detected_pid{pid}")
            previous = {queue: window[queue].copy() for queue in queues}
            recent.append(previous)
            recent = recent[-2:]

            now = time.monotonic()
            payload = {
                "sample": index,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "sample_elapsed_seconds": round(now - previous_window_end, 6),
                "daemon_pid": pid,
                "daemon_starttime_ticks": process_starttime,
                "queues": {str(queue): window[queue] for queue in queues},
                "counter_semantics": {
                    "comp_desc": "per-queue cumulative completion descriptors; required monotonic",
                    "free_pending": "reported gauge; not asserted zero or treated as failure",
                    "free_overflow": "reported gauge; not asserted zero or treated as failure",
                    "tx_inflight": "TX region only; excludes lent chunks",
                },
            }
            out.write(json.dumps(payload, sort_keys=True) + "\n")
            out.flush()
            previous_window_end = now

        if len(recent) != 2 or any(
            row[queue]["tx_inflight"] != 0
            for row in recent
            for queue in queues
        ):
            raise SampleError("tx_inflight_not_zero_for_two_windows")
        print(
            f"CQ_PIPELINE_SAMPLE_RESULT=PASS samples={count} queues={len(queues)} "
            "quiescence=last_two_windows tx_inflight_scope=tx_region_only_excludes_lent",
            file=out,
        )
    finally:
        if output:
            out.close()


def parse_queues(raw: str) -> tuple[int, ...]:
    try:
        values = tuple(int(part, 10) for part in raw.split(","))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("queues must be comma-separated non-negative integers") from exc
    if not values or any(value < 0 for value in values) or len(set(values)) != len(values):
        raise argparse.ArgumentTypeError("queues must be unique non-negative integers")
    return values


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path, help="zlstackd log containing CQ_PIPELINE records")
    parser.add_argument("--pid", type=int, required=True, help="zlstackd PID checked via /proc starttime")
    parser.add_argument("--queues", type=parse_queues, default=(0, 1, 2, 3),
                        help="queue ids to require in every fresh window (default: 0,1,2,3)")
    parser.add_argument("--samples", type=int, default=4, help="number of fresh windows (minimum 2)")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between sample windows")
    parser.add_argument("--timeout", type=float, default=3.0,
                        help="extra seconds to wait for all queue records in each window")
    parser.add_argument("--output", type=Path, help="JSONL evidence path; refuses overwrite")
    args = parser.parse_args()
    if args.pid <= 0 or args.samples < 2 or args.interval <= 0 or args.timeout <= 0:
        parser.error("pid > 0, samples >= 2, interval > 0, and timeout > 0 are required")
    try:
        sample(args.log, args.pid, args.queues, args.samples, args.interval, args.timeout, args.output)
    except (SampleError, OSError) as exc:
        print(f"CQ_PIPELINE_SAMPLE_RESULT=FAIL reason={exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
