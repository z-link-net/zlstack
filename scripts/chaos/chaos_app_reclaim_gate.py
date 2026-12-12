#!/usr/bin/env python3
"""Fail-closed kill/reclaim gate for an exclusively launched temporary App.

This tool is intentionally opt-in: it creates one child process, sends HTTP
requests to the supplied URL, SIGSTOP/SIGKILLs only that child after /proc
identity checks, and reads only the daemon's app-resource-json UDS view.
"""
import argparse
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
from urllib.parse import urlsplit


class GateError(Exception):
    pass


RX_RING_SHARDS = 4
U64_MODULUS = 1 << 64


def proc_identity(pid):
    stat = Path(f"/proc/{pid}/stat").read_text()
    tail = stat[stat.rfind(")") + 2 :].split()
    start_time = tail[19]
    cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace").strip()
    return {"pid": pid, "starttime_ticks": start_time, "cmdline": cmdline}


def same_process_identity(current, expected):
    """PID reuse is detected by starttime; cmdline can change during exec."""
    return (current.get("pid"), current.get("starttime_ticks")) == (
        expected.get("pid"), expected.get("starttime_ticks"))


def proc_state(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("State:"):
            return line.split()[1]
    raise GateError(f"cannot read process state for pid {pid}")


def log_identity(path):
    st = Path(path).stat()
    return {"device": st.st_dev, "inode": st.st_ino, "size": st.st_size}


def log_prefix_guard(path, identity, marker):
    """Detect inode rotation, truncation below the original end, and tail rewrite."""
    current = log_identity(path)
    if (current["device"], current["inode"]) != (identity["device"], identity["inode"]):
        raise GateError("daemon log rotated during gate")
    if current["size"] < identity["size"]:
        raise GateError("daemon log truncated during gate")
    if marker:
        start, expected = marker
        with open(path, "rb") as stream:
            stream.seek(start)
            actual = stream.read(len(expected))
        if actual != expected:
            raise GateError("daemon log original tail changed; possible truncate/rewrite")
    return current


def capture_log_marker(path, size):
    start = max(0, size - 4096)
    with open(path, "rb") as stream:
        stream.seek(start)
        marker = stream.read(size - start)
    if len(marker) != size - start:
        raise GateError("daemon log changed while its initial identity was captured")
    return start, marker


def probe_uds(socket_path, pid, timeout):
    """Issue the management's read-only `show app-resource-json PID` command."""
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(timeout)
    try:
        client.connect(socket_path)
        client.sendall(f"show app-resource-json {pid}\n".encode("ascii"))
        data = bytearray()
        while b"\n" not in data:
            part = client.recv(4096)
            if not part:
                break
            data.extend(part)
        if not data:
            raise GateError("management UDS returned no app-resource-json response")
        line = bytes(data).split(b"\n", 1)[0]
        try:
            sample = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise GateError(f"invalid app-resource-json response: {exc}") from exc
        if not isinstance(sample, dict):
            raise GateError("app-resource-json response must be an object")
        return sample
    finally:
        client.close()


def validate_live_sample(sample, pid):
    expected = {"app_present", "app_pid", "app_id", "connections",
                "rx_subrings_consistency", "rx_subrings_interpretation", "rx_subrings"}
    if not expected.issubset(sample):
        raise GateError("live app-resource-json fields do not match the read-only endpoint contract")
    if sample.get("app_present") is not True or type(sample.get("app_pid")) is not int or sample["app_pid"] != pid:
        raise GateError("resource probe did not confirm exact app PID is present")
    for key in ("app_id", "connections"):
        if type(sample.get(key)) is not int or sample[key] < 0:
            raise GateError(f"resource probe missing non-negative integer {key}")
    if sample.get("rx_subrings_consistency") != "independent_atomic_reads":
        raise GateError("RX subring indices are not marked as independent atomic reads")
    if sample.get("rx_subrings_interpretation") != "ring_push_pop_including_cleanup_not_app_processing_or_buffer_lease":
        raise GateError("RX subring interpretation disclaimer is missing or changed")
    rings = sample.get("rx_subrings")
    if not isinstance(rings, list) or len(rings) != RX_RING_SHARDS:
        raise GateError(f"expected exactly {RX_RING_SHARDS} RX subring snapshots")
    shard_ids = set()
    for ring in rings:
        if not isinstance(ring, dict) or not {"shard_id", "capacity", "write_index", "read_index"}.issubset(ring):
            raise GateError("invalid RX subring snapshot shape")
        shard_id = ring["shard_id"]
        capacity = ring["capacity"]
        write_index = ring["write_index"]
        read_index = ring["read_index"]
        if type(shard_id) is not int or not 0 <= shard_id < RX_RING_SHARDS:
            raise GateError("invalid RX subring shard_id")
        if shard_id in shard_ids:
            raise GateError("duplicate RX subring shard_id")
        shard_ids.add(shard_id)
        if type(capacity) is not int or capacity <= 0:
            raise GateError("RX subring capacity must be a positive integer")
        if any(type(index) is not int or not 0 <= index < U64_MODULUS for index in (write_index, read_index)):
            raise GateError("RX subring indices must be raw u64 integers")
        depth = (write_index - read_index) % U64_MODULUS
        if depth > capacity:
            raise GateError(f"RX subring {shard_id} raw index delta exceeds capacity")
    if shard_ids != set(range(RX_RING_SHARDS)):
        raise GateError("RX subring shard ids are incomplete")
    return sample


def rx_subring_depths(sample):
    """Return per-shard modular write-read deltas; never sum across rings."""
    return {ring["shard_id"]: (ring["write_index"] - ring["read_index"]) % U64_MODULUS
            for ring in sample["rx_subrings"]}


def validate_absent_sample(sample, pid):
    if set(sample) != {"app_present", "app_pid"}:
        raise GateError("absent app-resource-json fields do not match the endpoint contract")
    if sample.get("app_present") is not False or type(sample.get("app_pid")) is not int or sample["app_pid"] != pid:
        raise GateError("resource probe did not confirm exact app PID is absent")
    return sample


def parse_reclaim_line(line, pid):
    marker = "APP_LIFECYCLE|event=cascade_reclaim|"
    if marker not in line:
        return None
    fields = {}
    for item in line.split(marker, 1)[1].split("|"):
        if "=" in item:
            key, value = item.split("=", 1)
            fields[key] = value
    if fields.get("pid") != str(pid) or fields.get("is_crash") != "true":
        return None
    return fields


def parse_rx_reclaim_line(line, pid):
    marker = "APP_LIFECYCLE|event=rx_reclaim|"
    if marker not in line:
        return None
    fields = {}
    for item in line.split(marker, 1)[1].split("|"):
        if "=" in item:
            key, value = item.split("=", 1)
            fields[key] = value
    if fields.get("pid") != str(pid) or fields.get("is_crash") != "true":
        return None
    return fields


def validate_reclaim(fields, pid):
    if not fields or fields.get("pid") != str(pid) or fields.get("is_crash") != "true":
        raise GateError("missing fresh crash reclaim record for exact temporary app PID")
    try:
        conns = int(fields["conns"])
        failures = int(fields["conn_failures"])
    except (KeyError, ValueError) as exc:
        raise GateError("cascade record missing valid connection counts") from exc
    if conns <= 0:
        raise GateError("INVALID: cascade record has zero conns")
    if failures != 0:
        raise GateError("INVALID: cascade record has connection cleanup failures")
    return fields


def validate_rx_reclaim(fields, pid):
    if not fields or fields.get("pid") != str(pid) or fields.get("is_crash") != "true":
        raise GateError("missing fresh RX reclaim record for exact temporary app PID")
    try:
        rx_bufs = int(fields["rx_bufs"])
    except (KeyError, ValueError) as exc:
        raise GateError("RX reclaim record missing valid rx_bufs") from exc
    if rx_bufs <= 0:
        raise GateError("INVALID: RX reclaim record has zero rx_bufs")
    return fields


def http_open_keepalive(url, timeout):
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise GateError("--url must be an absolute http(s) URL")
    target = (parsed.path or "/") + (("?" + parsed.query) if parsed.query else "")
    cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
    conn = cls(parsed.hostname, parsed.port, timeout=timeout)
    conn.request("GET", target, headers={"Connection": "keep-alive"})
    response = conn.getresponse()
    body = response.read()
    if not 200 <= response.status < 300:
        conn.close()
        raise GateError(f"initial HTTP request failed with status {response.status}")
    if conn.sock is None:
        conn.close()
        raise GateError("server closed initial HTTP connection; cannot reuse same keepalive")
    return conn, {"status": response.status, "body_bytes": len(body), "target": target}


def validate_url_port(url, expected_port):
    parsed = urlsplit(url)
    effective_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if effective_port != expected_port:
        raise GateError(f"URL port {effective_port} does not match temporary App exclusive port {expected_port}")
    return effective_port


def send_keepalive_get_without_waiting(conn, target):
    """Send a second GET on the same connection after child SIGSTOP."""
    conn.putrequest("GET", target, skip_accept_encoding=True, skip_host=True)
    conn.putheader("Host", conn.host if conn.port is None else f"{conn.host}:{conn.port}")
    conn.putheader("Connection", "keep-alive")
    conn.endheaders()
    # Ensure the request is handed to the socket; deliberately do not wait for
    # a response while the only App child is stopped.
    if conn.sock is None:
        raise GateError("keepalive socket disappeared before trigger GET")


def ensure_same_live_child(app, pid, child_identity):
    if app.poll() is not None:
        raise GateError("temporary app exited during startup")
    if not same_process_identity(proc_identity(pid), child_identity):
        raise GateError("temporary app PID/start-time changed during startup")


def wait_for_app_registration(socket_path, app, pid, child_identity, timeout, deadline):
    """Wait for this exact PID to register, then capture its connection baseline."""
    last_error = "app registration deadline expired"
    while time.monotonic() < deadline:
        ensure_same_live_child(app, pid, child_identity)
        try:
            remaining = max(0.05, deadline - time.monotonic())
            sample = probe_uds(socket_path, pid, min(timeout, remaining))
            if sample.get("app_present") is True:
                return validate_live_sample(sample, pid)
            last_error = "PID is not registered yet"
        except (OSError, TimeoutError, GateError) as exc:
            last_error = str(exc)
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise GateError(f"temporary app registration timed out: {last_error}")


def wait_for_initial_live_connection(url, socket_path, app, pid, child_identity,
                                     baseline_connections, timeout, deadline):
    """Retry startup HTTP/UDS observations until TCP adds a PID-owned conn."""
    conn = None
    first_http = None
    last_error = "startup deadline expired"
    while time.monotonic() < deadline:
        ensure_same_live_child(app, pid, child_identity)
        if conn is None:
            try:
                conn, first_http = http_open_keepalive(url, min(timeout, max(0.05, deadline - time.monotonic())))
            except (OSError, TimeoutError, GateError) as exc:
                last_error = str(exc)
                time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                continue
        try:
            remaining = max(0.05, deadline - time.monotonic())
            sample = validate_live_sample(probe_uds(socket_path, pid, min(timeout, remaining)), pid)
            if sample["connections"] > baseline_connections:
                return conn, first_http, sample
            last_error = "HTTP has not increased this PID's connection count above its registered baseline"
        except (OSError, TimeoutError, GateError) as exc:
            last_error = str(exc)
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    if conn is not None:
        conn.close()
    raise GateError(f"temporary app startup/registration timed out: {last_error}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="HTTP endpoint served by temporary App")
    parser.add_argument("--app-port", required=True, type=int,
                        help="exclusive port assigned to this temporary App; must match --url port")
    parser.add_argument("--app-log", required=True, help="exclusive log path for this app")
    parser.add_argument("--daemon-log", required=True, help="append-only daemon lifecycle log")
    parser.add_argument("--daemon-pid", required=True, type=int, help="exact zlstackd PID whose identity must remain stable")
    parser.add_argument("--mgmt-socket", required=True, help="daemon management Unix socket")
    parser.add_argument("--artifact", required=True, help="result JSON path; must not exist")
    parser.add_argument("--timeout", type=float, default=3)
    parser.add_argument("--startup-timeout", type=float, default=30,
                        help="bounded retry window for temporary App HTTP startup and PID registration")
    parser.add_argument("--resource-timeout", type=float, default=8)
    parser.add_argument("--reclaim-timeout", type=float, default=10)
    parser.add_argument("app", nargs=argparse.REMAINDER, help="temporary app command after --")
    args = parser.parse_args()
    result = {"status": "INVALID", "reason": "not_started"}
    app = None
    stream = None
    conn = None
    child_identity = None
    child_stopped = False
    try:
        if min(args.timeout, args.startup_timeout, args.resource_timeout, args.reclaim_timeout) <= 0:
            raise GateError("timeouts must be positive")
        if not 1 <= args.app_port <= 65535:
            raise GateError("--app-port must be in 1..65535")
        validate_url_port(args.url, args.app_port)
        command = args.app[1:] if args.app[:1] == ["--"] else args.app
        if not command or not os.path.isabs(command[0]) or not os.access(command[0], os.X_OK):
            raise GateError("provide an executable absolute app command after --")
        artifact = Path(args.artifact)
        app_log = Path(args.app_log)
        daemon_log = Path(args.daemon_log)
        if artifact.exists() or app_log.exists():
            raise GateError("artifact/app log already exists; refusing overwrite")
        if not daemon_log.is_file():
            raise GateError("daemon log does not exist")
        daemon_identity = proc_identity(args.daemon_pid)
        daemon_log_id = log_identity(daemon_log)
        if daemon_log_id["size"] == 0:
            raise GateError("daemon log is empty; cannot establish a truncation/fresh-record baseline")
        daemon_log_marker = capture_log_marker(daemon_log, daemon_log_id["size"])
        offset = daemon_log_id["size"]
        result.update({"daemon_identity_before": daemon_identity, "daemon_log_identity_before": daemon_log_id,
                       "daemon_log_prefix_guard_bytes": len(daemon_log_marker[1]),
                       "url": args.url, "app_exclusive_port": args.app_port})

        app_log.parent.mkdir(parents=True, exist_ok=True)
        stream = app_log.open("xb")
        app = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                               start_new_session=True, close_fds=True)
        child_identity = proc_identity(app.pid)
        result["app_pid"] = app.pid
        result["app_identity_started"] = child_identity
        startup_deadline = time.monotonic() + args.startup_timeout
        baseline = wait_for_app_registration(args.mgmt_socket, app, app.pid, child_identity,
                                             args.timeout, startup_deadline)
        result["resources_registered_baseline"] = baseline
        conn, first_http, before = wait_for_initial_live_connection(
            args.url, args.mgmt_socket, app, app.pid, child_identity,
            baseline["connections"], args.timeout, startup_deadline)
        result["initial_http"] = first_http
        result["resources_before_stop"] = before
        # Require first real request to have registered a connection. This
        # endpoint intentionally makes no claim about lease/lend ownership.
        if app.poll() is not None or not same_process_identity(proc_identity(app.pid), child_identity):
            raise GateError("temporary app exited or identity changed before SIGSTOP")
        os.kill(app.pid, signal.SIGSTOP)
        child_stopped = True
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline and proc_state(app.pid) not in ("T", "t"):
            time.sleep(0.02)
        state_after_stop = proc_state(app.pid)
        if state_after_stop not in ("T", "t"):
            raise GateError("could not verify temporary app entered stopped state")
        result["app_identity_stopped"] = proc_identity(app.pid)
        result["app_state_stopped"] = state_after_stop
        if not same_process_identity(proc_identity(app.pid), child_identity):
            raise GateError("temporary app identity changed after SIGSTOP")
        stopped_sample = validate_live_sample(probe_uds(args.mgmt_socket, app.pid, args.timeout), app.pid)
        result["resources_while_stopped_before_trigger"] = stopped_sample
        if stopped_sample["connections"] <= baseline["connections"]:
            raise GateError("INVALID: registered HTTP connection did not remain above baseline while App was stopped")

        parsed = urlsplit(args.url)
        target = (parsed.path or "/") + (("?" + parsed.query) if parsed.query else "")
        send_keepalive_get_without_waiting(conn, target)
        result["trigger_http"] = {"method": "GET", "same_keepalive": True, "response_waited": False}

        deadline = time.monotonic() + args.resource_timeout
        before_kill = None
        last_probe = None
        while time.monotonic() < deadline:
            if proc_identity(args.daemon_pid) != daemon_identity:
                raise GateError("daemon identity changed during resource probe")
            sample = validate_live_sample(probe_uds(args.mgmt_socket, app.pid, args.timeout), app.pid)
            last_probe = sample
            per_shard_depth = rx_subring_depths(sample)
            if sample["connections"] > baseline["connections"] and any(depth > 0 for depth in per_shard_depth.values()):
                before_kill = sample
                break
            time.sleep(0.05)
        result["resources_after_trigger"] = last_probe
        after_trigger_depths = rx_subring_depths(last_probe) if last_probe is not None else {}
        result["rx_subring_depths_after_trigger"] = {str(shard): depth for shard, depth in after_trigger_depths.items()}
        if before_kill is None:
            raise GateError("INVALID: stopped app never showed connections above baseline and non-zero per-subring RX depth; SIGKILL withheld")

        # Revalidate exact PID/start-time and stopped state immediately before SIGKILL.
        if not same_process_identity(proc_identity(app.pid), child_identity) or proc_state(app.pid) not in ("T", "t"):
            raise GateError("temporary app PID/start-time/state mismatch before SIGKILL")
        current_log_id = log_prefix_guard(daemon_log, daemon_log_id, daemon_log_marker)
        result["daemon_log_identity_before_kill"] = current_log_id
        os.kill(app.pid, signal.SIGKILL)
        exit_code = app.wait(timeout=args.timeout)
        child_stopped = False
        result["app_exit_code"] = exit_code
        if exit_code != -signal.SIGKILL:
            raise GateError(f"temporary app did not exit from SIGKILL: {exit_code}")

        deadline = time.monotonic() + args.reclaim_timeout
        reclaim = None
        rx_reclaim = None
        while time.monotonic() < deadline:
            if proc_identity(args.daemon_pid) != daemon_identity:
                raise GateError("daemon identity changed while waiting for cascade reclaim")
            log_prefix_guard(daemon_log, daemon_log_id, daemon_log_marker)
            with daemon_log.open("rb") as log_stream:
                log_stream.seek(offset)
                lines = log_stream.read().decode(errors="replace").splitlines()
            for line in lines:
                if reclaim is None:
                    reclaim = parse_reclaim_line(line, app.pid)
                if rx_reclaim is None:
                    rx_reclaim = parse_rx_reclaim_line(line, app.pid)
            if reclaim and rx_reclaim:
                break
            time.sleep(0.1)
        if not reclaim or not rx_reclaim:
            raise GateError("missing fresh cascade_reclaim and/or rx_reclaim for exact temporary app PID")
        result["cascade_reclaim"] = validate_reclaim(reclaim, app.pid)
        result["rx_reclaim"] = validate_rx_reclaim(rx_reclaim, app.pid)
        result["daemon_log_identity_after"] = log_prefix_guard(daemon_log, daemon_log_id, daemon_log_marker)
        result["daemon_identity_after"] = proc_identity(args.daemon_pid)
        absent = validate_absent_sample(probe_uds(args.mgmt_socket, app.pid, args.timeout), app.pid)
        result["resources_after_kill"] = absent
        result["status"] = "PASS"
        result["reason"] = "same-keepalive RX ring occupancy reclaimed for exact stopped temporary App PID"
    except Exception as exc:
        result["status"] = "FAIL" if result.get("app_pid") else "INVALID"
        result["reason"] = str(exc)
    finally:
        if conn is not None:
            conn.close()
        if app is not None and app.poll() is None:
            try:
                if child_identity is not None and same_process_identity(proc_identity(app.pid), child_identity):
                    if child_stopped:
                        os.kill(app.pid, signal.SIGCONT)
                        result["cleanup_sigcont"] = True
                        child_stopped = False
                    app.terminate()
                    try:
                        app.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        if same_process_identity(proc_identity(app.pid), child_identity):
                            os.kill(app.pid, signal.SIGKILL)
                        app.wait()
                    result["cleanup_exit_code"] = app.returncode
            except (FileNotFoundError, ProcessLookupError):
                pass
        if stream is not None:
            stream.close()
        artifact = Path(args.artifact)
        if not artifact.exists():
            try:
                artifact.parent.mkdir(parents=True, exist_ok=True)
                with artifact.open("x", encoding="utf-8") as out:
                    out.write(json.dumps(result, indent=2, sort_keys=True) + "\n")
            except OSError as exc:
                result["artifact_write_error"] = str(exc)
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
