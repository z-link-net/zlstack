#!/usr/bin/env python3
"""XDP BPF 统计快照与差分（xdp_stats 是 PERCPU_ARRAY，必须跨 CPU 求和）。

用法：
  xdp_stats.py dump                打印当前值，并把快照写到 --state 文件
  xdp_stats.py diff [state]        与上次快照做差分（默认用 --state 文件）
  xdp_stats.py config              打印 xdp_config（queue_count/base_queue/software_rss）

历史踩坑：map id 会随 daemon 重启变化，早期版本硬编码 id=142，重启后
读到的就是别的 map（甚至不存在）→ 全部计数看似"冻结"。这里改为按名字解析。
"""
import json
import subprocess
import sys

STATE = "/tmp/xdp_stats_snap.json"

NAMES = {0: "PASS", 1: "PORT_HIT", 2: "REDIRECT", 3: "REDIRECT_FAIL", 4: "ARP_REDIRECT"}
REASONS = {69: "pass_arp", 70: "pass_non_ipv4", 71: "pass_frag", 72: "pass_non_tcp",
           73: "pass_port_miss", 74: "pass_qid_oob", 75: "pass_redir_fallback"}
CONFIG = {0: "target_port", 1: "queue_count", 2: "base_queue", 3: "software_rss"}
QUEUE_BASE, REASON_BASE = 5, 69


def _u(b):
    return int.from_bytes(bytes(int(x, 16) for x in b), "little")


def map_id(name):
    for m in json.loads(subprocess.run(["bpftool", "-j", "map", "list"],
                                       capture_output=True, text=True, check=True).stdout):
        if m.get("name") == name:
            return m["id"]
    raise SystemExit("BPF map %s not found (daemon/XDP not loaded?)" % name)


def dump(mapname):
    out = subprocess.run(["bpftool", "-j", "map", "dump", "id", str(map_id(mapname))],
                         capture_output=True, text=True, check=True).stdout
    acc = {}
    for item in json.loads(out):
        key = _u(item["key"]) if isinstance(item["key"], list) else item["key"]
        if "values" in item:
            acc[key] = sum(_u(v["value"]) if isinstance(v["value"], list) else v["value"]
                           for v in item["values"])
        else:
            v = item["value"]
            acc[key] = _u(v) if isinstance(v, list) else v
    return acc


def label(key):
    if key in NAMES:
        return NAMES[key]
    if key in REASONS:
        return REASONS[key]
    if QUEUE_BASE <= key < REASON_BASE:
        return "queue_hit_%d" % (key - QUEUE_BASE)
    return "k%d" % key


def show(cur, base=None):
    for key in sorted(cur):
        delta = "" if base is None else "  delta=%+d" % (cur[key] - base.get(key, 0))
        if base is not None and cur[key] == base.get(key, 0):
            continue
        print("  %-18s %14d%s" % (label(key), cur[key], delta))


if __name__ == "__main__":
    if "-h" in sys.argv[1:] or "--help" in sys.argv[1:]:
        print(__doc__.strip())
        sys.exit(0)
    if "--state" in sys.argv:
        i = sys.argv.index("--state")
        STATE = sys.argv[i + 1]
        del sys.argv[i:i + 2]
    cmd = sys.argv[1] if len(sys.argv) > 1 else "dump"

    if cmd == "config":
        for k, v in sorted(dump("xdp_config").items()):
            print("  %-14s = %d" % (CONFIG.get(k, "k%d" % k), v))
        sys.exit(0)

    cur = dump("xdp_stats")
    if cmd == "diff":
        base = {int(k): v for k, v in json.load(open(sys.argv[2] if len(sys.argv) > 2 else STATE)).items()}
        print("=== XDP stats 增量 ===")
        show(cur, base)
    else:
        print("=== XDP stats 当前值 ===")
        show(cur)
    json.dump(cur, open(STATE, "w"))
