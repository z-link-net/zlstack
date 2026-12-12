#!/usr/bin/env python3
"""Observe per-subring SHM RX publish/pop indices through management UDS.

This observes ring indices only. It does not prove lease return or that the
application processed the received descriptors.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from sample_mgmt_tx_conservation import exchange
from sample_xdp_conservation import SampleError, read_process_starttime


U64_MAX = (1 << 64) - 1
RX_RING_SHARDS = 4
SUBRING_FIELDS = ("shard_id", "capacity", "write_index", "read_index")
SUBRING_CONSISTENCY = "independent_atomic_reads"
SUBRING_INTERPRETATION = "ring_push_pop_including_cleanup_not_app_processing_or_buffer_lease"


def parse_info_pid(data: bytes, expected_pid: int) -> None:
    try:
        text = data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise SampleError(f"invalid_info_utf8:{exc}") from exc
    pids = []
    for line in text.splitlines():
        if line.startswith("Pid:"):
            value = line.split(":", 1)[1].strip()
            if not value.isdecimal():
                raise SampleError("invalid_info_pid")
            pids.append(int(value))
    if len(pids) != 1:
        raise SampleError("missing_or_duplicate_info_pid")
    if pids[0] != expected_pid:
        raise SampleError(f"daemon_pid_mismatch_expected{expected_pid}_got{pids[0]}")


def parse_app_resource(data: bytes, expected_pid: int, expected_app_id: int) -> dict[int, dict[str, int]]:
    try:
        obj = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SampleError(f"invalid_app_resource_json:{exc}") from exc
    if not isinstance(obj, dict):
        raise SampleError("app_resource_not_object")
    expected_fields = {
        "app_present", "app_pid", "app_id", "connections",
        "rx_subrings_consistency", "rx_subrings_interpretation", "rx_subrings",
    }
    tx_fields = {"drain_shard", "tx_scheduled", "tx_work_pending", "tx_write_index", "tx_read_index"}
    if set(obj) not in (expected_fields, expected_fields | tx_fields):
        raise SampleError("app_resource_fields_do_not_match_endpoint_contract")
    if tx_fields.issubset(obj):
        if any(type(obj[field]) is not bool for field in ("tx_scheduled", "tx_work_pending")):
            raise SampleError("invalid_app_resource_tx_flags")
        if any(type(obj[field]) is not int or not 0 <= obj[field] <= U64_MAX
               for field in ("drain_shard", "tx_write_index", "tx_read_index")):
            raise SampleError("invalid_app_resource_tx_indices")
    if obj.get("rx_subrings_consistency") != SUBRING_CONSISTENCY:
        raise SampleError("missing_or_invalid_rx_subrings_consistency")
    if obj.get("rx_subrings_interpretation") != SUBRING_INTERPRETATION:
        raise SampleError("missing_or_invalid_rx_subrings_interpretation")
    if obj.get("app_present") is not True:
        raise SampleError("app_not_present")
    for field in ("connections",):
        value = obj.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise SampleError(f"invalid_app_resource_{field}")
    for field, expected in (("app_pid", expected_pid), ("app_id", expected_app_id)):
        value = obj.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value != expected:
            raise SampleError(f"app_identity_mismatch_{field}_expected{expected}_got{value}")
    raw = obj.get("rx_subrings")
    if not isinstance(raw, list) or len(raw) != RX_RING_SHARDS:
        raise SampleError(f"missing_or_incomplete_rx_subrings_expected{RX_RING_SHARDS}")
    subrings: dict[int, dict[str, int]] = {}
    for item in raw:
        if not isinstance(item, dict):
            raise SampleError("invalid_rx_subring_entry")
        if set(item) != set(SUBRING_FIELDS):
            raise SampleError("rx_subring_fields_do_not_match_endpoint_contract")
        row: dict[str, int] = {}
        for field in SUBRING_FIELDS:
            value = item.get(field)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > U64_MAX:
                raise SampleError(f"missing_or_invalid_rx_subring_{field}")
            row[field] = value
        shard = row["shard_id"]
        if shard >= RX_RING_SHARDS:
            raise SampleError(f"invalid_rx_subring_shard_id:{shard}")
        if row["capacity"] == 0:
            raise SampleError(f"zero_rx_subring_capacity_shard{shard}")
        if shard in subrings:
            raise SampleError(f"duplicate_rx_subring_shard{shard}")
        subrings[shard] = row
    if subrings.keys() != set(range(RX_RING_SHARDS)):
        raise SampleError("rx_subring_shards_incomplete")
    return subrings


def compare_subrings(current: dict[int, dict[str, int]],
                     previous: dict[int, dict[str, int]] | None) -> dict[int, dict[str, int]]:
    if previous is None:
        return {
            shard: {"publish_delta": 0, "pop_delta": 0}
            for shard in current
        }
    if current.keys() != previous.keys():
        raise SampleError("rx_subring_set_changed")
    deltas = {}
    for shard, row in current.items():
        old = previous[shard]
        if row["capacity"] != old["capacity"]:
            raise SampleError(f"rx_subring_capacity_changed_shard{shard}")
        for field in ("write_index", "read_index"):
            if row[field] < old[field]:
                raise SampleError(f"rx_subring_index_decreased_or_wrapped_shard{shard}_{field}")
        deltas[shard] = {
            "publish_delta": row["write_index"] - old["write_index"],
            "pop_delta": row["read_index"] - old["read_index"],
        }
    return deltas


def validate_interval_balance(initial: dict[int, dict[str, int]],
                              final: dict[int, dict[str, int]],
                              interval_deltas: dict[int, dict[str, int]]) -> dict[int, dict[str, int]]:
    if initial.keys() != final.keys() or initial.keys() != interval_deltas.keys():
        raise SampleError("rx_subring_interval_set_changed")
    accounting = {}
    for shard in initial:
        initial_depth = initial[shard]["write_index"] - initial[shard]["read_index"]
        final_depth = final[shard]["write_index"] - final[shard]["read_index"]
        publish_delta = interval_deltas[shard]["publish_delta"]
        pop_delta = interval_deltas[shard]["pop_delta"]
        if publish_delta != final[shard]["write_index"] - initial[shard]["write_index"]:
            raise SampleError(f"rx_subring_publish_interval_mismatch_shard{shard}")
        if pop_delta != final[shard]["read_index"] - initial[shard]["read_index"]:
            raise SampleError(f"rx_subring_pop_interval_mismatch_shard{shard}")
        if publish_delta - pop_delta != final_depth - initial_depth:
            raise SampleError(f"rx_subring_depth_balance_mismatch_shard{shard}")
        accounting[shard] = {
            "initial_depth": initial_depth,
            "final_depth": final_depth,
            "interval_publish_delta": publish_delta,
            "interval_pop_delta": pop_delta,
            "depth_change": final_depth - initial_depth,
        }
    return accounting


def sample(socket_path: Path, daemon_pid: int, app_pid: int, app_id: int,
           count: int, interval: float, timeout: float, output: Path | None,
           quiescent_last: bool, proc_root: Path = Path("/proc")) -> None:
    minimum = 4 if quiescent_last else 2
    if count < minimum:
        raise SampleError(f"at_least_{minimum}_samples_required")
    if not socket_path.exists():
        raise SampleError("mgmt_socket_missing")
    daemon_start = read_process_starttime(daemon_pid, proc_root)
    app_start = read_process_starttime(app_pid, proc_root)
    if output:
        try:
            out = output.open("x", encoding="utf-8")
        except FileExistsError as exc:
            raise SampleError(f"output_exists_refusing_overwrite:{output}") from exc
    else:
        out = sys.stdout

    previous_start = time.monotonic()
    previous_subrings = None
    initial_subrings = None
    recent: list[dict[int, dict[str, int]]] = []
    snapshots: list[dict[int, dict[str, int]]] = []
    interval_deltas: dict[int, dict[str, int]] = {}
    total_publish = 0
    total_pop = 0
    try:
        for index in range(1, count + 1):
            time.sleep(interval)
            sample_started = time.monotonic()
            if read_process_starttime(daemon_pid, proc_root) != daemon_start:
                raise SampleError(f"daemon_restart_detected_pid{daemon_pid}")
            if read_process_starttime(app_pid, proc_root) != app_start:
                raise SampleError(f"app_restart_detected_pid{app_pid}")

            info_data, info_rtt = exchange(socket_path, "show info", timeout)
            parse_info_pid(info_data, daemon_pid)
            app_data, app_rtt = exchange(
                socket_path, f"show app-resource-json {app_pid}", timeout
            )
            subrings = parse_app_resource(app_data, app_pid, app_id)
            deltas = compare_subrings(subrings, previous_subrings)
            if initial_subrings is None:
                initial_subrings = {shard: row.copy() for shard, row in subrings.items()}
                interval_deltas = {
                    shard: {"publish_delta": 0, "pop_delta": 0}
                    for shard in subrings
                }
            else:
                for shard, row_delta in deltas.items():
                    interval_deltas[shard]["publish_delta"] += row_delta["publish_delta"]
                    interval_deltas[shard]["pop_delta"] += row_delta["pop_delta"]
            if read_process_starttime(daemon_pid, proc_root) != daemon_start:
                raise SampleError(f"daemon_restart_detected_pid{daemon_pid}")
            if read_process_starttime(app_pid, proc_root) != app_start:
                raise SampleError(f"app_restart_detected_pid{app_pid}")

            total_publish += sum(row["publish_delta"] for row in deltas.values())
            total_pop += sum(row["pop_delta"] for row in deltas.values())
            previous_subrings = subrings
            recent.append(subrings)
            recent = recent[-2:]
            snapshots.append({shard: row.copy() for shard, row in subrings.items()})
            actual_elapsed = sample_started - previous_start
            previous_start = sample_started
            payload = {
                "sample": index,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "sample_elapsed_seconds": round(actual_elapsed, 6),
                "sample_lag_seconds": round(max(0.0, actual_elapsed - interval), 6),
                "collection_elapsed_seconds": round(time.monotonic() - sample_started, 6),
                "daemon_pid": daemon_pid,
                "daemon_starttime_ticks": daemon_start,
                "app_pid": app_pid,
                "app_starttime_ticks": app_start,
                "app_id": app_id,
                "source": "management_uds_live_app_resource",
                "query_rtt_seconds": {"info": round(info_rtt, 6), "app_resource": round(app_rtt, 6)},
                "subrings": [
                    {
                        **subrings[shard],
                        **deltas[shard],
                        "initial_depth": initial_subrings[shard]["write_index"] - initial_subrings[shard]["read_index"],
                        "current_depth": subrings[shard]["write_index"] - subrings[shard]["read_index"],
                        "interval_publish_delta": interval_deltas[shard]["publish_delta"],
                        "interval_pop_delta": interval_deltas[shard]["pop_delta"],
                    }
                    for shard in sorted(subrings)
                ],
                "scope": "RX ring publish/pop indices only; does not prove lease return or application processing",
            }
            out.write(json.dumps(payload, sort_keys=True) + "\n")
            out.flush()

        if total_publish == 0 or total_pop == 0:
            raise SampleError("missing_nonzero_publish_or_pop_delta")
        if quiescent_last and any(
            any(row["write_index"] != row["read_index"] for row in snapshot.values())
            for snapshot in recent
        ):
            raise SampleError("rx_subrings_not_quiescent_for_two_samples")
        accounting = None
        if quiescent_last:
            first_two = snapshots[:2]
            for idx, snapshot in enumerate(first_two):
                for shard, row in snapshot.items():
                    if row["write_index"] != row["read_index"]:
                        raise SampleError(f"rx_subring_initial_not_empty_sample{idx + 1}_shard{shard}")
            for shard in first_two[0]:
                for index_field in ("write_index", "read_index"):
                    if first_two[0][shard][index_field] != first_two[1][shard][index_field]:
                        raise SampleError(f"rx_subring_initial_snapshot_unstable_shard{shard}_{index_field}")
            accounting = validate_interval_balance(
                initial_subrings, recent[-1], interval_deltas
            )
            out.write(json.dumps({
                "interval_balance_by_shard": {str(shard): row for shard, row in accounting.items()},
                "interval_balance_semantics": "raw u64 cursor deltas; no wrap; initial and final snapshots independently acquired",
            }, sort_keys=True) + "\n")
        print(
            f"SHM_RX_RING_OBSERVATION_RESULT=PASS samples={count} publish_delta={total_publish} pop_delta={total_pop} scope=indices_only interval_balance={int(accounting is not None)}",
            file=out,
        )
    finally:
        if output:
            out.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True, help="management UDS path")
    parser.add_argument("--daemon-pid", type=int, required=True)
    parser.add_argument("--app-pid", type=int, required=True)
    parser.add_argument("--app-id", type=int, required=True)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--timeout", type=float, default=2.0)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--quiescent-last", action="store_true",
                        help="require final two index snapshots to have write_index == read_index; stop load before those windows")
    args = parser.parse_args()
    if (args.daemon_pid < 1 or args.app_pid < 1 or args.app_id < 1
            or args.samples < 2 or args.interval <= 0 or args.timeout <= 0):
        parser.error("PIDs/app-id positive, samples >= 2, interval/timeout > 0")
    try:
        sample(args.socket, args.daemon_pid, args.app_pid, args.app_id,
               args.samples, args.interval, args.timeout, args.output,
               args.quiescent_last)
    except (SampleError, OSError) as exc:
        print(f"SHM_RX_RING_OBSERVATION_RESULT=FAIL reason={exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
