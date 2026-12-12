#!/usr/bin/env python3
"""Continuously sample real XDP_DIAG records and fail closed on TX/CQ gaps.

This tool validates AF_XDP queue diagnostics only. It does not infer SHM RX
push/pop conservation from accept or other pipeline counters.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


FIELDS = ("tx_alloc", "tx_submit", "cq_completion", "tx_region_used")
RECORD = re.compile(r"XDP_DIAG\|([^\r\n]*)")
CHECKPOINT_BYTES = 256


class SampleError(Exception):
    pass


def parse_record(line: str) -> tuple[int, dict[str, int]] | None:
    match = RECORD.search(line)
    if not match:
        return None
    values: dict[str, int] = {}
    for part in match.group(1).split("|"):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        if key in ("q", *FIELDS):
            if not value.isdecimal():
                raise SampleError(f"invalid_{key}={value!r}")
            values[key] = int(value)
    missing = {"q", *FIELDS} - values.keys()
    if missing:
        raise SampleError("missing_fields=" + ",".join(sorted(missing)))
    return values.pop("q"), values


def validate_queues(records: dict[int, dict[str, int]], queues: tuple[int, ...],
                    previous: dict[int, dict[str, int]] | None = None,
                    quiescent: bool = False) -> None:
    missing = set(queues) - records.keys()
    if missing:
        raise SampleError("missing_queues=" + ",".join(map(str, sorted(missing))))
    for queue in queues:
        row = records[queue]
        # main.zig emits process-wide cumulative alloc/submit/completion
        # counters beside a queue-local tx_region_used gauge. They are not
        # arithmetically comparable per record or per queue. The individual
        # counters are atomic but loaded separately, so cross-counter equality
        # may also be transiently inconsistent under concurrent TX activity.
        if previous is not None:
            for key in ("tx_alloc", "tx_submit", "cq_completion"):
                if row[key] < previous[queue][key]:
                    raise SampleError(f"counter_reset_or_daemon_restart_q{queue}_{key}")
        if quiescent and not (
            row["tx_submit"] == row["cq_completion"]
            and row["tx_region_used"] == 0
        ):
            raise SampleError(f"tx_not_quiescent_q{queue}")


def read_new_records(path: Path, offset: int, identity: tuple[int, int],
                     pending: bytes = b"", checkpoint: bytes = b""):
    try:
        stat = path.stat()
    except OSError as exc:
        raise SampleError(f"diagnostic_file_unavailable: {exc}") from exc
    current_identity = (stat.st_dev, stat.st_ino)
    if current_identity != identity or stat.st_size < offset:
        raise SampleError("diagnostic_file_rotated_or_truncated")
    try:
        with path.open("rb") as source:
            if checkpoint:
                source.seek(offset - len(checkpoint))
                if source.read(len(checkpoint)) != checkpoint:
                    raise SampleError("diagnostic_file_overwritten_or_truncated")
            source.seek(offset)
            chunk = source.read()
            new_offset = source.tell()
            new_checkpoint_size = min(CHECKPOINT_BYTES, new_offset)
            source.seek(new_offset - new_checkpoint_size)
            new_checkpoint = source.read(new_checkpoint_size)
    except OSError as exc:
        raise SampleError(f"diagnostic_read_failed: {exc}") from exc
    records: dict[int, dict[str, int]] = {}
    complete, separator, remainder = (pending + chunk).rpartition(b"\n")
    if not separator:
        return records, new_offset, pending + chunk, new_checkpoint
    for raw_bytes in complete.split(b"\n"):
        raw = raw_bytes.decode("utf-8", errors="replace")
        if "Initializing zlstackd runtime" in raw or "zlstackd is fully operational" in raw:
            raise SampleError("daemon_restart_detected")
        parsed = parse_record(raw)
        if parsed is not None:
            queue, values = parsed
            records[queue] = values
    return records, new_offset, remainder, new_checkpoint


def read_process_starttime(pid: int, proc_root: Path = Path("/proc")) -> int:
    stat_path = proc_root / str(pid) / "stat"
    try:
        stat_line = stat_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise SampleError(f"process_unavailable_pid{pid}: {exc}") from exc
    # comm (field 2) can contain spaces and parentheses; the final ')' ends it.
    close = stat_line.rfind(")")
    if close < 0:
        raise SampleError("invalid_process_stat")
    fields_from_state = stat_line[close + 1 :].split()  # starts at field 3
    if len(fields_from_state) <= 19 or not fields_from_state[19].isdecimal():
        raise SampleError("missing_process_starttime")
    return int(fields_from_state[19])


def sample(path: Path, pid: int, queues: tuple[int, ...], count: int, interval: float,
           output: Path | None, quiescent_last: bool,
           proc_root: Path = Path("/proc")) -> None:
    if count < 2:
        raise SampleError("at_least_two_samples_required")
    if not path.is_file():
        raise SampleError("diagnostic_file_missing")
    process_starttime = read_process_starttime(pid, proc_root)
    stat = path.stat()
    identity = (stat.st_dev, stat.st_ino)
    offset = stat.st_size
    with path.open("rb") as source:
        checkpoint_size = min(CHECKPOINT_BYTES, offset)
        source.seek(offset - checkpoint_size)
        checkpoint = source.read(checkpoint_size)
    pending = b""
    previous = None
    recent: list[dict[int, dict[str, int]]] = []
    tx_progress_seen = False
    if output:
        try:
            out = output.open("x", encoding="utf-8")
        except FileExistsError as exc:
            raise SampleError(f"output_exists_refusing_overwrite: {output}") from exc
    else:
        out = sys.stdout
    previous_sample_start = time.monotonic()
    try:
        for index in range(1, count + 1):
            time.sleep(interval)
            sample_started = time.monotonic()
            current_starttime = read_process_starttime(pid, proc_root)
            if current_starttime != process_starttime:
                raise SampleError(f"daemon_restart_detected_pid{pid}")
            records, offset, pending, checkpoint = read_new_records(
                path, offset, identity, pending, checkpoint
            )
            if set(queues) - records.keys() and pending:
                # A log write may split one diagnostic row across reads. Give
                # the writer a short flush grace, retaining the incomplete tail.
                deadline = time.monotonic() + 0.25
                while set(queues) - records.keys() and pending and time.monotonic() < deadline:
                    time.sleep(0.01)
                    records, offset, pending, checkpoint = read_new_records(
                        path, offset, identity, pending, checkpoint
                    )
            validate_queues(records, queues, previous)
            if previous is not None:
                tx_progress_seen = tx_progress_seen or any(
                    records[q]["tx_submit"] > previous[q]["tx_submit"] for q in queues
                )
            previous = {q: records[q].copy() for q in queues}
            recent.append(previous)
            recent = recent[-2:]
            actual_elapsed = sample_started - previous_sample_start
            sample_lag = max(0.0, actual_elapsed - interval)
            previous_sample_start = sample_started
            payload = {
                "sample": index,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "sample_elapsed_seconds": round(actual_elapsed, 6),
                "sample_lag_seconds": round(sample_lag, 6),
                "queues": {str(q): records[q] for q in queues},
                "counter_relation_estimates": {
                    str(q): {
                        "tx_alloc_minus_tx_submit": records[q]["tx_alloc"] - records[q]["tx_submit"],
                        "tx_submit_minus_cq_completion": records[q]["tx_submit"] - records[q]["cq_completion"],
                    }
                    for q in queues
                },
                "counter_relation_semantics": "inferred only: independent atomic loads, process-global counters, and lent TX; not a strong consistency proof",
            }
            out.write(json.dumps(payload, sort_keys=True) + "\n")
            out.flush()
        if quiescent_last:
            # A single asynchronous snapshot can straddle atomic counter updates.
            # Require the final two interval snapshots to settle at zero TX in-flight.
            if count < 2 or any(
                any(row["cq_completion"] != row["tx_submit"]
                    or row["tx_region_used"] != 0
                    for row in snapshot.values())
                for snapshot in recent
            ):
                raise SampleError("tx_not_quiescent_for_two_samples")
        if not tx_progress_seen:
            raise SampleError("no_tx_submit_progress_no_conservation_claim")
        print(f"TX_SAMPLE_RESULT=PASS samples={count} queues={len(queues)} conservation_scope=observational", file=out)
    finally:
        if output:
            out.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path, help="zlstackd log receiving XDP_DIAG records")
    parser.add_argument("--pid", type=int, required=True, help="zlstackd PID to identity-check via /proc starttime")
    parser.add_argument("--base-queue", type=int, default=0)
    parser.add_argument("--queue-count", type=int, default=4)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between snapshots")
    parser.add_argument("--output", type=Path, help="JSONL evidence file; defaults to stdout")
    parser.add_argument("--quiescent-last", action="store_true",
                        help="require last per-queue sample to have zero TX in-flight")
    args = parser.parse_args()
    if args.base_queue < 0 or args.queue_count < 1 or args.samples < 2 or args.interval <= 0:
        parser.error("queue count positive, samples >= 2, interval > 0")
    try:
        sample(args.log, args.pid, tuple(range(args.base_queue, args.base_queue + args.queue_count)),
               args.samples, args.interval, args.output, args.quiescent_last)
    except (SampleError, OSError) as exc:
        print(f"TX_CONSERVATION_RESULT=FAIL reason={exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
