#!/usr/bin/env python3
"""AF_XDP RSS 覆盖断言。

读取 xdp_stats 中 [base, base+count) 队列的 queue_hit 计数，校验：
  1. 总命中数 >= min_hits（确保冒烟流量已产生）；
  2. 每个队列命中数 > 0（不存在完全未覆盖的队列）；
  3. 各队列相对均值的最大偏差 <= max_deviation_pct（默认 35%）。

退出码：0 通过；1 覆盖不达标；2 参数或读取错误。
"""
import argparse
import json
import sys
from pathlib import Path

QUEUE_BASE = 5  # xdp_stats: 5..68 -> queue_hit_0..63


def load_stats(path):
    if path:
        raw = json.loads(Path(path).read_text())
        return {int(k): int(v) for k, v in raw.items()}
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import sample_xdp_stats as stats
    return stats.dump("xdp_stats")


def main():
    parser = argparse.ArgumentParser(description="Assert AF_XDP RSS queue coverage")
    parser.add_argument("--base", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--max-deviation-pct", type=float, default=35.0)
    parser.add_argument("--min-hits", type=int, default=1000)
    parser.add_argument("--stats-file", default=None, help="离线 xdp_stats JSON（测试用）")
    args = parser.parse_args()

    if args.count < 1 or args.base < 0 or args.base + args.count > 64:
        print(f"RSS_COVERAGE ERROR: invalid queue range base={args.base} count={args.count}", file=sys.stderr)
        return 2
    if args.max_deviation_pct <= 0 or args.min_hits < 0:
        print("RSS_COVERAGE ERROR: max-deviation-pct must be > 0 and min-hits >= 0", file=sys.stderr)
        return 2

    try:
        acc = load_stats(args.stats_file)
    except (Exception, SystemExit) as err:  # bpftool/map 缺失时 sample 脚本会 SystemExit
        print(f"RSS_COVERAGE ERROR: cannot read xdp_stats: {err}", file=sys.stderr)
        return 2

    hits = [acc.get(QUEUE_BASE + args.base + i, 0) for i in range(args.count)]
    total = sum(hits)
    detail = " ".join(
        f"q{args.base + i}={hits[i]}({100.0 * hits[i] / total:.1f}%)" if total else f"q{args.base + i}=0"
        for i in range(args.count)
    )

    if total < args.min_hits:
        print(f"RSS_COVERAGE FAIL: total hits {total} < min_hits {args.min_hits} (insufficient warmup traffic?) | {detail}", file=sys.stderr)
        return 1

    zero_queues = [f"q{args.base + i}" for i, h in enumerate(hits) if h == 0]
    if zero_queues:
        print(f"RSS_COVERAGE FAIL: zero hits on {','.join(zero_queues)} | {detail}", file=sys.stderr)
        return 1

    mean = total / args.count
    max_dev = max(abs(h - mean) / mean * 100.0 for h in hits)
    if max_dev > args.max_deviation_pct:
        print(
            f"RSS_COVERAGE FAIL: max deviation {max_dev:.1f}% > {args.max_deviation_pct:.1f}% | {detail}",
            file=sys.stderr,
        )
        return 1

    print(
        f"RSS_COVERAGE PASS: total={total} max_dev={max_dev:.1f}% "
        f"threshold={args.max_deviation_pct:.1f}% | {detail}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
