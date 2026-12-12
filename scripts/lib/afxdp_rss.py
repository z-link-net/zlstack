#!/usr/bin/env python3
"""Post-bind RSS readiness and reversible equal-table experiment."""
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path


STATE_DIR = Path("/run")


def run(*args):
    return subprocess.check_output(args, text=True, env=dict(os.environ, LC_ALL="C"))


def rss_settings(iface):
    output = run("ethtool", "-x", iface)
    values = []
    for offset, row in re.findall(r"^[ \t]*(\d+):[ \t]+([\d \t]+)$", output, re.M):
        if int(offset) != len(values):
            raise ValueError("incomplete RSS table")
        values.extend(map(int, row.split()))
    if not values:
        raise ValueError("empty RSS table")
    match = re.search(r"^RSS hash key:\n[ \t]*((?:[0-9a-fA-F]{2}:)*[0-9a-fA-F]{2})$", output, re.M)
    return values, match[1].lower() if match else None


def fields(iface):
    lines = run("ethtool", "-n", iface, "rx-flow-hash", "udp4").strip().splitlines()
    names = {"IP SA": "s", "IP DA": "d", "L4 bytes 0 & 1 [TCP/UDP src port]": "f",
             "L4 bytes 2 & 3 [TCP/UDP dst port]": "n"}
    return "".join(names[line.strip()] for line in lines[1:] if line.strip())


def owned_queues(iface, pid):
    sockets = run("ss", "--xdp", "-a", "-p")
    return {int(q) for line in sockets.splitlines() if f"pid={pid}," in line
            for q in re.findall(r"\s" + re.escape(iface) + r":q(\d+)\s", line)}


def main(action, iface, *args):
    if not re.fullmatch(r"[\w.:-]{1,15}", iface):
        raise ValueError("invalid interface name")
    state = STATE_DIR / ("zlstack-rss-" + iface + ".json")
    if action == "save":
        old, key = rss_settings(iface)
        n = max(old) + 1
        original = fields(iface)
        if key is None or original not in ("sd", "sdfn") or any(q != i % n for i, q in enumerate(old)):
            raise ValueError("experiment requires a readable key, reversible round-robin table and known UDP fields")
        with state.open("x") as out:
            json.dump([old, key, original], out)
    elif action == "restore":
        if state.exists():
            old, key, original = json.loads(state.read_text())
            run("ethtool", "-N", iface, "rx-flow-hash", "udp4", original)
            run("ethtool", "-X", iface, "equal", str(max(old) + 1), "hkey", key)
            if rss_settings(iface) != (old, key) or fields(iface) != original:
                raise ValueError("RSS restoration verification failed")
            state.unlink()
    elif action in ("check", "apply"):
        pid, base, count = args
        start, queues = int(base), int(count)
        if not 0 <= start < 64 or not 1 <= queues <= 64 - start:
            raise ValueError("invalid XSK queue range")
        expected = set(range(start, start + queues))
        for _ in range(50):
            owned = owned_queues(iface, pid)
            if owned == expected:
                break
            time.sleep(0.2)
        else:
            raise ValueError(f"XSK ownership mismatch expected={expected} observed={owned}")
        if action == "apply":
            if start != 0:
                raise ValueError("equal RSS requires XSK queues starting at zero")
            _, key, _ = json.loads(state.read_text())
            run("ethtool", "-N", iface, "rx-flow-hash", "udp4", "sdfn")
            run("ethtool", "-X", iface, "equal", count, "hkey", key)
            if fields(iface) != "sdfn":
                raise ValueError("UDPv4 four-tuple verification failed")
        table, key_readback = rss_settings(iface)
        if set(table) != owned:
            raise ValueError(f"RSS queue coverage differs from XSKs: RSS={sorted(set(table))}, XSK={sorted(owned)}")
        if action == "apply" and key_readback != key:
            raise ValueError("RSS hash key verification failed")
        if action == "apply" and owned_queues(iface, pid) != owned:
            raise ValueError("XSK bindings changed during RSS setup")
        print(f"AF_XDP_RSS_READY iface={iface} pid={pid} queues={sorted(owned)} mode={action}")
    else:
        raise ValueError(f"invalid RSS action: {action}")


if __name__ == "__main__":
    if "-h" in sys.argv[1:] or "--help" in sys.argv[1:]:
        print(__doc__.strip())
        raise SystemExit(0)
    main(*sys.argv[1:])
