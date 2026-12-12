#!/usr/bin/env python3
"""Fail-closed validators for soak_48h_runner JSON snapshots.

Usage:
  soak_48h_check.py metrics FILE  # prints qps p50_ms p99_ms failed
  soak_48h_check.py live FILE     # prints live connection count
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any


ERROR_RATE_LIMIT = 0.0005


class CheckError(ValueError):
    """Input is missing, malformed, or fails a soak gate."""


def _load_json(path: str | Path) -> Any:
    try:
        with open(path, "r", encoding="utf-8") as stream:
            return json.load(stream, parse_constant=_reject_json_constant)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CheckError(f"cannot read valid JSON from {path}: {exc}") from exc


def _reject_json_constant(value: str) -> None:
    raise CheckError(f"non-standard JSON number {value} is not allowed")


def _object(value: Any, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise CheckError(f"{where} must be a JSON object")
    return value


def _number(obj: dict[str, Any], key: str, where: str) -> float:
    value = obj.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CheckError(f"{where}.{key} must be a JSON number")
    try:
        number = float(value)
    except (OverflowError, ValueError) as exc:
        raise CheckError(f"{where}.{key} is outside the supported numeric range") from exc
    if not math.isfinite(number):
        raise CheckError(f"{where}.{key} must be finite")
    return number


def _count(obj: dict[str, Any], key: str, where: str) -> int:
    value = obj.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise CheckError(f"{where}.{key} must be a non-negative integer")
    return value


def _node_count(node: dict[str, Any], key: str, host: str, default: int | None = None) -> int:
    if key not in node:
        if default is not None:
            return default
        raise CheckError(f"distributed node {host} missing required field {key}")
    val = node[key]
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        raise CheckError(f"distributed node {host}.{key} must be a non-negative integer")
    return val


def _node_positive(node: dict[str, Any], key: str, host: str) -> int:
    val = _node_count(node, key, host)
    if val <= 0:
        raise CheckError(f"distributed node {host} must have positive {key}")
    return val


def parse_metrics(
    path: str | Path,
    tolerate_client_saturation: bool = False,
    expected_nodes: list[str] | set[str] | None = None,
) -> tuple[float, float, float, int]:
    """Validate zlbench stats/metrics.zig JSON and return qps, p50, p99, failed.

    The current zlbench contract calls total attempted requests ``requests_sent``;
    successful 2xx requests are ``requests_success`` and failures are
    ``requests_failed``. Drain terminals are separate from measured latency.
    Older reports without any drain fields retain their legacy interpretation.
    """
    root = _object(_load_json(path), "root")
    qps = _number(root, "qps", "root")
    if qps <= 0:
        raise CheckError("qps must be greater than zero")

    total = _count(root, "requests_sent", "root")
    completed = _count(root, "requests_completed", "root")
    success = _count(root, "requests_success", "root")
    failed = _count(root, "requests_failed", "root")
    aborted_at_stop = _count(root, "requests_aborted_at_stop", "root")
    inflight = _count(root, "requests_inflight", "root")
    drain_keys = ("requests_drained_completed", "requests_drained_failed", "requests_drained_non_2xx")
    if any(key in root for key in (*drain_keys, "drain_duration_s")):
        drained_completed, drained_failed, drained_non_2xx = (
            _count(root, key, "root") for key in drain_keys
        )
        if _number(root, "drain_duration_s", "root") < 0:
            raise CheckError("drain_duration_s must be non-negative")
    else:
        drained_completed = drained_failed = drained_non_2xx = 0
    latency_samples = _count(root, "latency_samples", "root")
    failed_latency_samples = _count(root, "failed_latency_samples", "root")
    valid = root.get("valid")
    aborted = root.get("aborted")
    reason = str(root.get("validity_reason", ""))
    # 远端节点失败绝不能视为发压端饱和/抖动
    is_client_issue = ("client" in reason) and ("remote_node" not in reason)
    error_count = failed + (completed - success) + drained_failed + drained_non_2xx

    nodes = root.get("nodes")
    if nodes is not None:
        if not isinstance(nodes, list) or len(nodes) == 0:
            raise CheckError("nodes must be a non-empty list when present")
        seen_hosts: set[str] = set()
        agg_sent = 0
        agg_completed = 0
        agg_failed = 0
        agg_drained_completed = 0
        agg_drained_failed = 0
        agg_drained_non_2xx = 0
        agg_aborted_at_stop = 0

        for idx, node in enumerate(nodes):
            if not isinstance(node, dict):
                raise CheckError(f"nodes[{idx}] must be a JSON object")
            node_host = str(node.get("host", f"node_{idx}")).strip()
            if not node_host:
                raise CheckError(f"nodes[{idx}] must have non-empty host")
            if node_host in seen_hosts:
                raise CheckError(f"duplicate distributed node {node_host} in nodes list")
            seen_hosts.add(node_host)

            if node.get("success") is not True:
                err = node.get("error_msg", "unspecified remote error")
                raise CheckError(f"distributed node {node_host} failed: {err}")

            node_samples = node.get("client_samples")
            if isinstance(node_samples, bool) or not isinstance(node_samples, int) or node_samples <= 0:
                raise CheckError(f"distributed node {node_host} missing valid positive client_samples")

            node_sent = _node_positive(node, "requests_sent", node_host)
            node_completed = _node_count(node, "requests_completed", node_host)
            node_failed = _node_count(node, "requests_failed", node_host, default=0)
            node_aborted_at_stop = _node_count(node, "requests_aborted_at_stop", node_host, default=0)
            node_drained_completed = _node_count(node, "requests_drained_completed", node_host, default=0)
            node_drained_failed = _node_count(node, "requests_drained_failed", node_host, default=0)
            node_drained_non_2xx = _node_count(node, "requests_drained_non_2xx", node_host, default=0)
            if node_drained_non_2xx > node_drained_completed:
                raise CheckError(
                    f"distributed node {node_host} requests_drained_non_2xx exceeds requests_drained_completed"
                )

            node_accounted = (
                node_completed
                + node_failed
                + node_drained_completed
                + node_drained_failed
                + node_aborted_at_stop
            )
            if node_accounted != node_sent:
                raise CheckError(
                    f"distributed node {node_host} request counts violate requests_sent conservation"
                )

            agg_sent += node_sent
            agg_completed += node_completed
            agg_failed += node_failed
            agg_drained_completed += node_drained_completed
            agg_drained_failed += node_drained_failed
            agg_drained_non_2xx += node_drained_non_2xx
            agg_aborted_at_stop += node_aborted_at_stop

        if (
            agg_sent != total
            or agg_completed != completed
            or agg_failed != failed
            or agg_drained_completed != drained_completed
            or agg_drained_failed != drained_failed
            or agg_drained_non_2xx != drained_non_2xx
            or agg_aborted_at_stop != aborted_at_stop
        ):
            raise CheckError("aggregated node metrics do not match root metrics")

    if expected_nodes is not None:
        expected_set = {n.strip() for n in expected_nodes if n.strip()}
        if expected_set:
            if nodes is None or not isinstance(nodes, list):
                raise CheckError("expected distributed nodes but nodes list is absent")
            actual_set = {str(node.get("host", "")) for node in nodes if isinstance(node, dict)}
            if actual_set != expected_set:
                missing = expected_set - actual_set
                extra = actual_set - expected_set
                parts = []
                if missing:
                    parts.append(f"missing: {sorted(missing)}")
                if extra:
                    parts.append(f"extra: {sorted(extra)}")
                raise CheckError(f"distributed nodes mismatch ({', '.join(parts)})")

    if valid is not True:
        if not (tolerate_client_saturation and is_client_issue and error_count == 0):
            raise CheckError("valid must be true")
    if aborted is not False:
        raise CheckError("aborted must be false")
    if total == 0:
        raise CheckError("requests_sent must be greater than zero")
    if success == 0:
        raise CheckError("requests_success must be greater than zero")
    if (success > completed or drained_non_2xx > drained_completed or
            completed + failed + drained_completed + drained_failed + aborted_at_stop != total):
        raise CheckError("request counts violate requests_sent conservation")
    if inflight != 0:
        raise CheckError("requests_inflight must be zero")
    if latency_samples != completed or failed_latency_samples != failed:
        raise CheckError("latency sample counts do not match completed/failed requests")
    error_denominator = completed + failed + drained_completed + drained_failed
    if error_denominator == 0:
        raise CheckError("completed and failed request count must be greater than zero")
    # Non-2xx completed responses are request errors for this soak gate.
    if error_count / error_denominator >= ERROR_RATE_LIMIT:
        raise CheckError(
            f"request error rate {error_count / error_denominator:.8%} is at or above "
            f"{ERROR_RATE_LIMIT:.4%}"
        )

    latency = _object(root.get("latency_ms"), "latency_ms")
    p50 = _number(latency, "p50", "latency_ms")
    p99 = _number(latency, "p99", "latency_ms")
    if p50 < 0 or p99 < 0:
        raise CheckError("latency_ms percentiles must be non-negative")
    if p99 < p50:
        raise CheckError("latency_ms.p99 must be greater than or equal to p50")
    return qps, p50, p99, failed + drained_failed
    return qps, p50, p99, failed + drained_failed


def parse_live(path: str | Path) -> int:
    """Read the live count from the zlstack-cli conn-stats JSON envelope."""
    root = _object(_load_json(path), "root")
    if root.get("schema") != "zlstack.cli/v1":
        raise CheckError("schema must be 'zlstack.cli/v1'")
    if root.get("command") != "conn-stats":
        raise CheckError("command must be 'conn-stats'")
    if root.get("truncated") is not False:
        raise CheckError("truncated must be false")
    data = _object(root.get("data"), "data")
    if "error" in data:
        raise CheckError(f"conn-stats returned error: {data['error']}")
    lifecycle = _object(data.get("conn_lifecycle"), "data.conn_lifecycle")
    return _count(lifecycle, "live", "data.conn_lifecycle")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="kind", required=True)
    metrics_parser = subparsers.add_parser("metrics", help="validate zlbench JSON")
    metrics_parser.add_argument("file")
    metrics_parser.add_argument(
        "--tolerate-client-saturation",
        action="store_true",
        help="tolerate client-side saturation if server errors are zero",
    )
    metrics_parser.add_argument(
        "--expected-nodes",
        help="comma-separated list of expected distributed nodes",
    )
    live_parser = subparsers.add_parser("live", help="validate conn-stats JSON")
    live_parser.add_argument("file")
    args = parser.parse_args(argv)

    try:
        if args.kind == "metrics":
            expected_nodes = [n.strip() for n in args.expected_nodes.split(",") if n.strip()] if args.expected_nodes else None
            qps, p50, p99, failed = parse_metrics(args.file, args.tolerate_client_saturation, expected_nodes)
            print(f"{qps:g} {p50:.2f} {p99:.2f} {failed}")
        else:
            print(parse_live(args.file))
    except CheckError as exc:
        print(f"soak_48h_check: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
