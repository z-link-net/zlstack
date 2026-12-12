#!/usr/bin/env python3
"""Fail-closed validator for `show lend-audit-json` full-pool accounting."""

import argparse
import json
import sys
from pathlib import Path


REQUIRED_IDENTITY_FIELDS = ("app_id", "instance_id", "app_generation", "app_state")
REQUIRED_NUMERIC_FIELDS = (
    "queue_id",
    "app_id",
    "instance_id",
    "app_generation",
    "epoch",
    "chunk_base",
    "chunk_count",
    "free",
    "app_borrowed",
    "retry_queued",
    "protocol_owned",
    "tx_submitted",
    "cq_completed",
    "quarantined",
    "total_accounted",
    "unique_identities",
    "duplicate_returns",
    "cross_gen_returns",
    "unknown_queue_returns",
    "out_of_bounds_chunks",
    "late_cq_completions",
    "cycles_detected",
)
VALID_APP_STATES = {"active", "quarantined", "hardware"}
STATE_BUCKET_FIELDS = (
    "free",
    "app_borrowed",
    "retry_queued",
    "protocol_owned",
    "tx_submitted",
    "cq_completed",
    "quarantined",
)
ANOMALY_FIELDS = (
    "duplicate_returns",
    "cross_gen_returns",
    "unknown_queue_returns",
    "out_of_bounds_chunks",
    "cycles_detected",
)


class LendAuditError(Exception):
    """Raised when lend-audit accounting or partition invariants fail."""


def is_nonneg_int(val: object) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def parse_expected_queues(spec: str) -> set[int]:
    queues: set[int] = set()
    for part in spec.split(","):
        item = part.strip()
        if not item:
            continue
        if "-" in item:
            bounds = item.split("-", 1)
            start = int(bounds[0].strip())
            end = int(bounds[1].strip())
            if start < 0 or end < start:
                raise LendAuditError(f"Invalid queue range specification: {item}")
            queues.update(range(start, end + 1))
        else:
            q = int(item)
            if q < 0:
                raise LendAuditError(f"Invalid negative queue id: {q}")
            queues.add(q)
    if not queues:
        raise LendAuditError("Expected queues set cannot be empty")
    return queues


def validate_entry_schema(entry: object) -> None:
    if not isinstance(entry, dict):
        raise LendAuditError("Queue partition entry must be a JSON object")
    missing_id = [k for k in REQUIRED_IDENTITY_FIELDS if k not in entry]
    if missing_id:
        raise LendAuditError(f"Partition missing required identity fields: {sorted(missing_id)}")
    for field in REQUIRED_NUMERIC_FIELDS:
        if field not in entry:
            raise LendAuditError(f"Partition missing required numeric field: {field}")
        if not is_nonneg_int(entry[field]):
            raise LendAuditError(f"Field {field} must be a non-negative integer")
    if entry["app_state"] not in VALID_APP_STATES:
        raise LendAuditError(f"Invalid app_state: {entry['app_state']!r}")
    if entry["chunk_count"] == 0:
        raise LendAuditError(f"Partition on queue {entry['queue_id']} has zero chunk_count")


def validate_entry_conservation(entry: dict) -> None:
    bucket_sum = sum(entry[k] for k in STATE_BUCKET_FIELDS)
    if bucket_sum != entry["chunk_count"]:
        raise LendAuditError(
            f"Queue {entry['queue_id']} partition app_id={entry['app_id']} bucket sum {bucket_sum} != chunk_count {entry['chunk_count']}"
        )
    if entry["total_accounted"] != entry["chunk_count"]:
        raise LendAuditError(
            f"Queue {entry['queue_id']} partition app_id={entry['app_id']} total_accounted {entry['total_accounted']} != chunk_count {entry['chunk_count']}"
        )
    if entry["unique_identities"] != entry["chunk_count"]:
        raise LendAuditError(
            f"Queue {entry['queue_id']} partition app_id={entry['app_id']} unique_identities {entry['unique_identities']} != chunk_count {entry['chunk_count']}"
        )
    for field in ANOMALY_FIELDS:
        if entry[field] != 0:
            raise LendAuditError(
                f"Queue {entry['queue_id']} partition app_id={entry['app_id']} non-zero anomaly {field}={entry[field]}"
            )


def validate_lend_audit(
    payload: object,
    expected_queues: set[int] | None = None,
    require_quiescent: bool = False,
) -> dict:
    if not isinstance(payload, dict) or payload.get("view") != "lend-audit":
        raise LendAuditError("Payload must be a JSON object with view='lend-audit'")
    entries = payload.get("queues")
    if not isinstance(entries, list) or not entries:
        raise LendAuditError("Payload queues list must be non-empty")

    seen_exact: set[tuple[int, int, int, int, str]] = set()
    partition_states: dict[tuple[int, int, int, int], set[str]] = {}
    ranges_by_queue: dict[int, list[tuple[int, int, int, int, int, str]]] = {}
    observed_queues: set[int] = set()

    for entry in entries:
        validate_entry_schema(entry)
        validate_entry_conservation(entry)

        qid = entry["queue_id"]
        observed_queues.add(qid)
        if expected_queues is not None and qid not in expected_queues:
            raise LendAuditError(
                f"Unexpected queue_id {qid} found in partitions (expected: {sorted(expected_queues)})"
            )

        exact_key = (qid, entry["app_id"], entry["instance_id"], entry["app_generation"], entry["app_state"])
        if exact_key in seen_exact:
            raise LendAuditError(f"Duplicate App partition detected in lend-audit: {exact_key}")
        seen_exact.add(exact_key)

        part_key = (qid, entry["app_id"], entry["instance_id"], entry["app_generation"])
        states = partition_states.setdefault(part_key, set())
        states.add(entry["app_state"])
        if len(states) > 1:
            raise LendAuditError(
                f"Partition {entry['app_id']} on queue {qid} appears with conflicting states: {sorted(states)}"
            )

        start = entry["chunk_base"]
        end = start + entry["chunk_count"]
        ranges_by_queue.setdefault(qid, []).append(
            (start, end, entry["app_id"], entry["instance_id"], entry["app_generation"], entry["app_state"])
        )

        if require_quiescent:
            if (
                entry["app_borrowed"] != 0
                or entry["retry_queued"] != 0
                or entry["protocol_owned"] != 0
                or entry["tx_submitted"] != 0
                or entry["cq_completed"] != 0
                or entry["quarantined"] != 0
                or entry["free"] != entry["chunk_count"]
            ):
                raise LendAuditError(
                    f"Queue {qid} partition app_id={entry['app_id']} did not recover to baseline free state"
                )

    if expected_queues is not None:
        missing = expected_queues - observed_queues
        if missing:
            raise LendAuditError(f"Missing expected queue_ids in lend-audit: {sorted(missing)}")

    for qid, spans in ranges_by_queue.items():
        spans.sort(key=lambda s: (s[0], s[1]))
        for idx in range(1, len(spans)):
            prev_start, prev_end = spans[idx - 1][0], spans[idx - 1][1]
            cur_start, cur_end = spans[idx][0], spans[idx][1]
            if cur_start < prev_end:
                raise LendAuditError(
                    f"Overlapping chunk ranges detected on queue {qid} between partitions: "
                    f"[{prev_start}, {prev_end}) and [{cur_start}, {cur_end})"
                )

    return {
        "queues_observed": sorted(observed_queues),
        "partition_count": len(entries),
        "total_chunks": sum(e["chunk_count"] for e in entries),
        "total_free": sum(e["free"] for e in entries),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate zlstack lend-audit JSON")
    parser.add_argument("input", help="Path to lend-audit JSON file (or '-' for stdin)")
    parser.add_argument("--expected-queues", help="Comma/range list of expected physical queue IDs (e.g. '4,5' or '4-5')")
    parser.add_argument("--quiescent", action="store_true", help="Require all pools to have recovered to 100%% free")
    args = parser.parse_args(argv)

    raw = sys.stdin.read() if args.input == "-" else Path(args.input).read_text(encoding="utf-8")
    try:
        payload = json.loads(raw)
        expected = parse_expected_queues(args.expected_queues) if args.expected_queues else None
        summary = validate_lend_audit(payload, expected_queues=expected, require_quiescent=args.quiescent)
    except (json.JSONDecodeError, LendAuditError) as exc:
        print(f"REJECTED: {exc}", file=sys.stderr)
        return 1

    print(
        f"ACCEPTED queues={summary['queues_observed']} partitions={summary['partition_count']} "
        f"total_chunks={summary['total_chunks']} total_free={summary['total_free']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
