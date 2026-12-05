#!/usr/bin/env python3
"""Demo sFlow v5 agents for the Docker stack (service `sflow-demo`, deploy/docker/demo.yaml).

nflow-generator (service `generator`) sends NetFlow v5 with ifIndex 0 and sampling rate 0
from container IPs that change on every start, so no inventory row can describe it and the
dashboards' default Count ("Entering at the edge": in_if_boundary = external) shows none of
its traffic. This sender fills that gap: sFlow carries the agent address inside the datagram
(goflow2 records it as sampler_address, whatever the UDP source), so it can speak for the
sample exporters in connect/data/exporters.csv and use the ifIndexes of
connect/data/interfaces.csv:

  agent 192.0.2.1 (edge-2)  ifIndex 1 ge-0/0/0 external, 2 ge-0/0/1 internal, 1-in-1000
  agent 192.0.2.2 (edge-3)  ifIndex 1 ge-0/0/0 external, 2 ge-0/0/1 internal, 1-in-512

Each agent sends one datagram per second with SAMPLES flow samples (default 8): about two
thirds enter on ifIndex 1 (external -> internal, internet hosts to own servers), the rest
leave on it (internal -> external). Every sample is one raw Ethernet/IPv4/TCP-or-UDP header.

Standard library only. Env: TARGET (goflow2), PORT (6343), SAMPLES (8), INTERVAL (1.0 s).
`--selftest` encodes one datagram and checks it without sending anything.
"""
import ipaddress
import os
import random
import socket
import struct
import sys
import time

AGENTS = [  # agent address, sampling rate, external ifIndex, internal ifIndex
    ("192.0.2.1", 1000, 1, 2),
    ("192.0.2.2", 512, 1, 2),
]
# Internet hosts: TEST-NET-2/3 (GeoIP test data: US AS64496, AU AS64497) and 8.8.0.0/16
# (inside the synthetic public-v4 networks of connect/data/geoip/test-networks.csv).
OUTSIDE = ["198.51.100.0/24", "203.0.113.0/24", "8.8.0.0/16"]
# Own hosts: prefixes from connect/data/prefixes.csv.
INSIDE = ["192.0.2.0/25", "10.0.0.0/24", "10.0.1.0/24", "10.20.0.0/22"]
SERVICES = [(6, 443), (6, 443), (6, 443), (6, 80), (17, 53), (6, 22), (17, 443), (6, 3306)]


def rand_host(rng, cidrs):
    net = ipaddress.ip_network(rng.choice(cidrs))
    return str(net[rng.randrange(1, net.num_addresses - 1)])


def packet_header(src, dst, proto, sport, dport, frame_len):
    """Ethernet + IPv4 + TCP/UDP header of a frame of frame_len bytes."""
    eth = bytes.fromhex("020000000002" "020000000001") + struct.pack("!H", 0x0800)
    ip_len = frame_len - 14
    ip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, ip_len, 0, 0x4000, 64, proto, 0,
                     socket.inet_aton(src), socket.inet_aton(dst))
    if proto == 6:
        l4 = struct.pack("!HHIIBBHHH", sport, dport, 0, 0, 5 << 4, 0x18, 65535, 0, 0)
    else:
        l4 = struct.pack("!HHHH", sport, dport, ip_len - 20, 0)
    return eth + ip + l4


def flow_sample(seq, rate, in_if, out_if, header, frame_len):
    """sFlow v5 flow_sample (enterprise 0, format 1) with one raw packet header record."""
    pad = (-len(header)) % 4
    raw = struct.pack("!IIII", 1, frame_len, 4, len(header)) + header + b"\0" * pad
    record = struct.pack("!II", 1, len(raw)) + raw
    body = struct.pack("!IIIIIIII", seq, in_if, rate, seq * rate, 0, in_if, out_if, 1) + record
    return struct.pack("!II", 1, len(body)) + body


def datagram(agent, seq, uptime_ms, samples):
    return struct.pack("!II4sIIII", 5, 1, socket.inet_aton(agent), 0, seq, uptime_ms,
                       len(samples)) + b"".join(samples)


def make_samples(rng, rate, ext_if, int_if, n, seq0):
    out = []
    for i in range(n):
        proto, port = rng.choice(SERVICES)
        client_port = rng.randrange(32768, 61000)
        frame_len = rng.choice([64, 66, 90, 576, 1066, 1514, 1514, 1514])
        if rng.random() < 2 / 3:  # enters on the external port: internet client -> own server
            src, dst, sport, dport = rand_host(rng, OUTSIDE), rand_host(rng, INSIDE), client_port, port
            in_if, out_if = ext_if, int_if
        else:  # leaves on it: own client -> internet server
            src, dst, sport, dport = rand_host(rng, INSIDE), rand_host(rng, OUTSIDE), client_port, port
            in_if, out_if = int_if, ext_if
        hdr = packet_header(src, dst, proto, sport, dport, frame_len)
        out.append(flow_sample(seq0 + i, rate, in_if, out_if, hdr, frame_len))
    return out


def selftest():
    rng = random.Random(1)
    samples = make_samples(rng, 1000, 1, 2, 3, 1)
    d = datagram("192.0.2.1", 7, 1000, samples)
    version, atype, agent, _, seq, _, n = struct.unpack_from("!II4sIIII", d)
    assert (version, atype, socket.inet_ntoa(agent), seq, n) == (5, 1, "192.0.2.1", 7, 3)
    off = 28
    for _ in range(n):
        fmt, length = struct.unpack_from("!II", d, off)
        assert fmt == 1
        _, _, rate, _, _, in_if, out_if, nrec = struct.unpack_from("!IIIIIIII", d, off + 8)
        assert rate == 1000 and {in_if, out_if} == {1, 2} and nrec == 1
        _, rlen, hproto, frame_len, _, hlen = struct.unpack_from("!IIIIII", d, off + 40)
        assert hproto == 1 and hlen in (54, 42) and rlen == 16 + hlen + (-hlen) % 4
        ip_total = struct.unpack_from("!H", d, off + 64 + 16)[0]
        assert ip_total == frame_len - 14
        off += 8 + length
    assert off == len(d)
    # quiet on success (make test)


def main():
    if "--selftest" in sys.argv:
        selftest()
        return
    target = os.environ.get("TARGET", "goflow2")
    port = int(os.environ.get("PORT", "6343"))
    n = int(os.environ.get("SAMPLES", "8"))
    interval = float(os.environ.get("INTERVAL", "1.0"))
    rng = random.Random()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    start = time.monotonic()
    seqs = {a[0]: [0, 0] for a in AGENTS}  # datagram, sample sequence per agent
    print(f"sflow_demo: {len(AGENTS)} agents -> {target}:{port}, {n} samples/s each", flush=True)
    while True:
        uptime = int((time.monotonic() - start) * 1000)
        for agent, rate, ext_if, int_if in AGENTS:
            s = seqs[agent]
            s[0] += 1
            samples = make_samples(rng, rate, ext_if, int_if, n, s[1] + 1)
            s[1] += n
            try:
                sock.sendto(datagram(agent, s[0], uptime, samples), (target, port))
            except OSError as e:  # goflow2 restarting or name not resolvable yet: try next tick
                print(f"sflow_demo: send failed: {e}", file=sys.stderr, flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    main()
