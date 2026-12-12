#!/usr/bin/env python3
import socket
import sys
import time
import os
import threading
import argparse

def build_quic_packet(conn_idx, size=1200):
    # Construct a valid QUIC v1 Initial/Short packet
    first_byte = bytes([0xC0 | 0x00]) # Long header, Initial packet
    version = (1).to_bytes(4, "big")
    # 8-byte DCID unique to conn_idx to stress QUIC session table
    dcid = conn_idx.to_bytes(8, "big")
    scid = os.urandom(8)
    dcid_len = bytes([len(dcid)])
    scid_len = bytes([len(scid)])
    token_len = bytes([0]) # No token

    hdr = first_byte + version + dcid_len + dcid + scid_len + scid + token_len
    payload_len = max(size - len(hdr) - 4, 64)
    len_bytes = (0x4000 | (payload_len + 2)).to_bytes(2, "big")
    pkt_num = bytes([0, 1])
    payload = b"Q" * payload_len

    quic_pkt = hdr + len_bytes + pkt_num + payload
    if len(quic_pkt) < size:
        quic_pkt += b"\x00" * (size - len(quic_pkt))
    elif len(quic_pkt) > size:
        quic_pkt = quic_pkt[:size]
    return quic_pkt

def worker(bind_ip, target_ip, target_port, duration, size, stats, worker_id, conns_per_thread):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.bind((bind_ip, 0))
    except Exception as e:
        print(f"[{bind_ip} worker-{worker_id}] Bind error: {e}", file=sys.stderr)
        return

    # Pre-generate QUIC packets for different simulated connections
    packets = [build_quic_packet(worker_id * 10000 + i, size) for i in range(conns_per_thread)]
    num_pkts = len(packets)
    target = (target_ip, target_port)

    end_time = time.time() + duration
    pkts_sent = 0
    bytes_sent = 0
    idx = 0

    try:
        while time.time() < end_time:
            # Send batch
            for _ in range(32):
                pkt = packets[idx % num_pkts]
                s.sendto(pkt, target)
                idx += 1
            pkts_sent += 32
            bytes_sent += 32 * size
    except Exception as e:
        pass
    finally:
        s.close()
        stats[worker_id] = (pkts_sent, bytes_sent)

def main():
    parser = argparse.ArgumentParser(description="Multi-IP QUIC Stress Benchmarker")
    parser.add_argument("--bind", default="0.0.0.0", help="Source IP to bind")
    parser.add_argument("--target", default=os.environ.get("SUT_IP", "192.168.2.148"), help="Target IP")
    parser.add_argument("--port", type=int, default=8080, help="Target Port")
    parser.add_argument("--threads", type=int, default=4, help="Threads per IP")
    parser.add_argument("--duration", type=float, default=10.0, help="Duration in seconds")
    parser.add_argument("--size", type=int, default=1200, help="QUIC packet size (bytes)")
    parser.add_argument("--conns", type=int, default=100, help="Simulated connections per thread")
    args = parser.parse_args()

    threads = []
    stats = [(0, 0) for _ in range(args.threads)]

    start_t = time.time()
    for i in range(args.threads):
        t = threading.Thread(target=worker, args=(args.bind, args.target, args.port, args.duration, args.size, stats, i, args.conns))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()
    actual_duration = time.time() - start_t

    total_pkts = sum(s[0] for s in stats)
    total_bytes = sum(s[1] for s in stats)
    pps = total_pkts / actual_duration if actual_duration > 0 else 0
    mbps = (total_bytes * 8) / (actual_duration * 1_000_000) if actual_duration > 0 else 0

    print(f"[{args.bind}] QUIC Sent: {total_pkts} pkts, {total_bytes / (1024*1024):.2f} MB, {actual_duration:.2f}s | PPS: {pps:.0f} pkts/s, Bandwidth: {mbps:.2f} Mbps")

if __name__ == "__main__":
    main()
