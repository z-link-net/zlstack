#!/usr/bin/env python3
import socket
import os
import sys
import time
import threading
import argparse

def worker(bind_ip, target_ip, target_port, payload, duration, stats, worker_id):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.bind((bind_ip, 0))
    except Exception as e:
        print(f"[{bind_ip} worker-{worker_id}] Bind error: {e}", file=sys.stderr)
        return

    end_time = time.time() + duration
    pkts = 0
    bytes_sent = 0
    payload_len = len(payload)
    target = (target_ip, target_port)

    # Tight loop for maximum throughput
    try:
        while time.time() < end_time:
            # Batch send
            for _ in range(32):
                s.sendto(payload, target)
            pkts += 32
            bytes_sent += 32 * payload_len
    except Exception as e:
        pass
    finally:
        s.close()
        stats[worker_id] = (pkts, bytes_sent)

def main():
    parser = argparse.ArgumentParser(description="High performance multi-thread UDP benchmarker")
    parser.add_argument("--bind", default="0.0.0.0", help="Source IP to bind")
    parser.add_argument("--target", default=os.environ.get("SUT_IP", "192.168.2.148"), help="Target IP")
    parser.add_argument("--port", type=int, default=8080, help="Target Port")
    parser.add_argument("--threads", type=int, default=4, help="Threads per source IP")
    parser.add_argument("--duration", type=float, default=10.0, help="Duration in seconds")
    parser.add_argument("--size", type=int, default=1200, help="Packet payload size in bytes")
    args = parser.parse_args()

    payload = b"X" * args.size
    threads = []
    stats = [ (0, 0) for _ in range(args.threads) ]

    start_t = time.time()
    for i in range(args.threads):
        t = threading.Thread(target=worker, args=(args.bind, args.target, args.port, payload, args.duration, stats, i))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()
    actual_duration = time.time() - start_t

    total_pkts = sum(s[0] for s in stats)
    total_bytes = sum(s[1] for s in stats)
    pps = total_pkts / actual_duration if actual_duration > 0 else 0
    mbps = (total_bytes * 8) / (actual_duration * 1_000_000) if actual_duration > 0 else 0

    print(f"[{args.bind}] Sent: {total_pkts} packets, {total_bytes / (1024*1024):.2f} MB, Duration: {actual_duration:.2f}s | PPS: {pps:.0f} pkts/s, Throughput: {mbps:.2f} Mbps")

if __name__ == "__main__":
    main()
