#!/usr/bin/env python3
"""Router-like NetFlow v5 probe for the R7 failover measurement.

One UDP socket bound to a fixed source port (a router keeps its source port), unconnected, so ICMP errors
never stop it; sends RATE packets/s of FLOWS records each to TARGET:2055 for DURATION seconds.
Every record of packet n carries src_as=64999 and src_port=n (sequence), so the stored rows say which
packets arrived. Writes <out>: one line per packet "n unix_time_sent".
Usage: probe.py TARGET DURATION OUT [RATE] [FLOWS] [SPORT]
"""
import socket
import struct
import sys
import time

target, duration, out = sys.argv[1], float(sys.argv[2]), sys.argv[3]
rate = int(sys.argv[4]) if len(sys.argv) > 4 else 20
flows = int(sys.argv[5]) if len(sys.argv) > 5 else 8
sport = int(sys.argv[6]) if len(sys.argv) > 6 else 40555

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("0.0.0.0", sport))
src, dst = socket.inet_aton("198.51.100.7"), socket.inet_aton("203.0.113.9")
t0 = time.time()
boot = t0 - 3600
seq_flows = 0
errors = 0
with open(out, "w") as log:
    n = 0
    while True:
        due = t0 + n / rate
        now = time.time()
        if now - t0 >= duration:
            break
        if due > now:
            time.sleep(due - now)
        now = time.time()
        up = int((now - boot) * 1000) & 0xFFFFFFFF
        hdr = struct.pack("!HHIIIIBBH", 5, flows, up, int(now), int((now % 1) * 1e9), seq_flows, 0, 0, 0)
        rec = b"".join(
            struct.pack("!4s4s4sHHIIIIHHBBBBHHBBH", src, dst, b"\0\0\0\0", 1, 2, 1, 100 + i, up - 1000, up,
                        n & 0xFFFF, 9, 0, 0, 17, 0, 64999, 64998, 24, 24, 0)
            for i in range(flows))
        try:
            s.sendto(hdr + rec, (target, 2055))
        except OSError:
            errors += 1
        log.write(f"{n} {now:.3f}\n")
        seq_flows += flows
        n += 1
print(f"sent {n} packets x {flows} flows = {n * flows} flows, send errors {errors}, from :{sport}, {t0:.3f}-{time.time():.3f}")
