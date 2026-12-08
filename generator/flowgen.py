#!/usr/bin/env python3
"""Demo flow exporters for the Docker stack (service `flowgen`, deploy/docker/demo.yaml).

nflow-generator (service `generator`) sends NetFlow v5 with ifIndex 0 and sampling rate 0
from container IPs that change on every start, so no inventory row can describe it. This
sender covers the other formats goflow2 decodes, as the sample exporters in
connect/data/exporters.csv, on the ifIndexes of connect/data/interfaces.csv
(ifIndex 1 external, 2 internal on every exporter):

  sflow     192.0.2.1 (edge-2) 1-in-1000, 192.0.2.2 (edge-3) 1-in-512   -> SFLOW_PORT
  netflow9  192.0.2.3 (edge-4) 1-in-100                                 -> NETFLOW_PORT
  ipfix     192.0.2.4 (edge-5) 1-in-2000                                -> NETFLOW_PORT

sFlow carries the agent address inside the datagram. For NetFlow v9 and IPFIX goflow2 takes
the exporter address from the UDP source, so those are sent from a raw socket with that
source address (needs CAP_NET_RAW; without it a normal socket is used and the exporter is
this host's address). Their sampling rate travels in an options data record
(samplingInterval, field 34), sent with the templates in the first packet and then every
TEMPLATE_INTERVAL seconds.

Every tick (INTERVAL) each exporter sends one packet with SAMPLES records: about two thirds
enter on ifIndex 1 (internet hosts to own servers), the rest leave on it. Nothing about sent
packets is kept (only sequence counters), so memory stays flat.

Standard library only. Env: FORMATS (sflow,netflow9,ipfix), TARGET (goflow2),
NETFLOW_PORT (2055), SFLOW_PORT (6343), SAMPLES (8), INTERVAL (1.0 s),
TEMPLATE_INTERVAL (10 s). `--selftest` encodes and checks every format without sending.
"""
import ipaddress
import os
import random
import socket
import struct
import sys
import time

FORMATS = ("sflow", "netflow9", "ipfix")
EXPORTERS = [  # format, exporter address, sampling rate
    ("sflow", "192.0.2.1", 1000),
    ("sflow", "192.0.2.2", 512),
    ("netflow9", "192.0.2.3", 100),
    ("ipfix", "192.0.2.4", 2000),
]
EXT_IF, INT_IF = 1, 2
# Internet hosts: TEST-NET-2/3 (GeoIP test data: US AS64496, AU AS64497) and 8.8.0.0/16
# (inside the synthetic public-v4 networks of connect/data/geoip/test-networks.csv).
OUTSIDE = [ipaddress.ip_network(n) for n in ("198.51.100.0/24", "203.0.113.0/24", "8.8.0.0/16")]
# Own hosts: prefixes from connect/data/prefixes.csv.
INSIDE = [ipaddress.ip_network(n) for n in ("192.0.2.0/25", "10.0.0.0/24", "10.0.1.0/24", "10.20.0.0/22")]
SERVICES = [(6, 443), (6, 443), (6, 443), (6, 80), (17, 53), (6, 22), (17, 443), (6, 3306)]
FRAME_LENS = [64, 66, 90, 576, 1066, 1514, 1514, 1514]

# NetFlow v9 / IPFIX. One fixed source id / observation domain; goflow2 keys templates and
# sampling rates by (exporter address, version, this id).
DOMAIN_ID = 256
DATA_TEMPLATE_ID = 256
OPTIONS_TEMPLATE_ID = 257
SAMPLING_ALGORITHM_RANDOM = 2
COMMON_FIELDS = [  # (information element, length)
    (8, 4), (12, 4),   # source / destination IPv4 address
    (7, 2), (11, 2),   # source / destination port
    (4, 1), (6, 1),    # protocol, TCP flags
    (1, 4), (2, 4),    # bytes, packets
    (10, 4), (14, 4),  # input / output ifIndex
]
V9_FIELDS = COMMON_FIELDS + [(22, 4), (21, 4)]      # first / last switched (sysUptime, ms)
IPFIX_FIELDS = COMMON_FIELDS + [(152, 8), (153, 8)]  # flowStart / flowEndMilliseconds
SAMPLING_FIELDS = [(34, 4), (35, 1)]                # samplingInterval, samplingAlgorithm
MAX_RECORDS = 25  # per v9/IPFIX packet: a raw socket cannot fragment, stay under the MTU
V9_BOOT_MS = 3_600_000  # pretend the v9 "router" booted an hour before we started


def rand_host(rng, nets):
    net = rng.choice(nets)
    return str(net[rng.randrange(1, net.num_addresses - 1)])


def rand_flow(rng):
    """(src, dst, proto, sport, dport, in_if, out_if) of one demo flow."""
    proto, port = rng.choice(SERVICES)
    client_port = rng.randrange(32768, 61000)
    if rng.random() < 2 / 3:  # enters on the external port: internet client -> own server
        return rand_host(rng, OUTSIDE), rand_host(rng, INSIDE), proto, client_port, port, EXT_IF, INT_IF
    # leaves on it: own client -> internet server
    return rand_host(rng, INSIDE), rand_host(rng, OUTSIDE), proto, client_port, port, INT_IF, EXT_IF


# --- sFlow v5 ---------------------------------------------------------------------------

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
    body = struct.pack("!IIIIIIII", seq & 0xFFFFFFFF, in_if, rate, (seq * rate) & 0xFFFFFFFF,
                       0, in_if, out_if, 1) + record
    return struct.pack("!II", 1, len(body)) + body


def sflow_datagram(agent, seq, uptime_ms, samples):
    return struct.pack("!II4sIIII", 5, 1, socket.inet_aton(agent), 0, seq & 0xFFFFFFFF,
                       uptime_ms & 0xFFFFFFFF, len(samples)) + b"".join(samples)


def make_samples(rng, rate, n, seq0):
    out = []
    for i in range(n):
        src, dst, proto, sport, dport, in_if, out_if = rand_flow(rng)
        frame_len = rng.choice(FRAME_LENS)
        hdr = packet_header(src, dst, proto, sport, dport, frame_len)
        out.append(flow_sample(seq0 + i, rate, in_if, out_if, hdr, frame_len))
    return out


# --- NetFlow v9 (RFC 3954) and IPFIX (RFC 7011) -----------------------------------------

def flow_set(set_id, body):
    """FlowSet / Set: id, length, body, padded to 4 bytes."""
    body += b"\0" * ((-len(body)) % 4)
    return struct.pack("!HH", set_id, 4 + len(body)) + body


def field_specs(fields):
    return b"".join(struct.pack("!HH", t, length) for t, length in fields)


def data_record(rng, start, end, time_fmt):
    src, dst, proto, sport, dport, in_if, out_if = rand_flow(rng)
    packets = rng.randrange(1, 40)
    octets = packets * (rng.choice(FRAME_LENS) - 14)
    flags = 0x1B if proto == 6 else 0
    return struct.pack("!4s4sHHBBIIII" + time_fmt, socket.inet_aton(src), socket.inet_aton(dst),
                       sport, dport, proto, flags, octets, packets, in_if, out_if, start, end)


def v9_template_sets(rate):
    """Template, options template and options data FlowSets (3 records)."""
    template = struct.pack("!HH", DATA_TEMPLATE_ID, len(V9_FIELDS)) + field_specs(V9_FIELDS)
    # v9 options template: scope and option lengths are in bytes; scope type 1 = System.
    scope = [(1, 4)]
    options = struct.pack("!HHH", OPTIONS_TEMPLATE_ID, 4 * len(scope), 4 * len(SAMPLING_FIELDS)) \
        + field_specs(scope) + field_specs(SAMPLING_FIELDS)
    values = struct.pack("!IIB", 0, rate, SAMPLING_ALGORITHM_RANDOM)
    return flow_set(0, template) + flow_set(1, options) + flow_set(OPTIONS_TEMPLATE_ID, values)


def v9_packet(rng, rate, n, seq, uptime_ms, unix_secs, with_templates):
    records = []
    for _ in range(n):
        end = uptime_ms - rng.randrange(0, 1000)
        start = end - rng.randrange(0, 10000)
        records.append(data_record(rng, start & 0xFFFFFFFF, end & 0xFFFFFFFF, "II"))
    sets = v9_template_sets(rate) if with_templates else b""
    sets += flow_set(DATA_TEMPLATE_ID, b"".join(records))
    count = n + (3 if with_templates else 0)  # template and data records in this packet
    return struct.pack("!HHIIII", 9, count, uptime_ms & 0xFFFFFFFF, unix_secs,
                       seq & 0xFFFFFFFF, DOMAIN_ID) + sets


def ipfix_template_sets(rate):
    """Template, options template and options data Sets (1 data record)."""
    template = struct.pack("!HH", DATA_TEMPLATE_ID, len(IPFIX_FIELDS)) + field_specs(IPFIX_FIELDS)
    # IPFIX options template: total field count, scope field count; scope observationDomainId.
    scope = [(149, 4)]
    options = struct.pack("!HHH", OPTIONS_TEMPLATE_ID, len(scope) + len(SAMPLING_FIELDS), len(scope)) \
        + field_specs(scope) + field_specs(SAMPLING_FIELDS)
    values = struct.pack("!IIB", DOMAIN_ID, rate, SAMPLING_ALGORITHM_RANDOM)
    return flow_set(2, template) + flow_set(3, options) + flow_set(OPTIONS_TEMPLATE_ID, values)


def ipfix_packet(rng, rate, n, seq, now_ms, with_templates):
    """seq: data records (options data included) sent before this message."""
    records = []
    for _ in range(n):
        end = now_ms - rng.randrange(0, 1000)
        records.append(data_record(rng, end - rng.randrange(0, 10000), end, "QQ"))
    sets = ipfix_template_sets(rate) if with_templates else b""
    sets += flow_set(DATA_TEMPLATE_ID, b"".join(records))
    return struct.pack("!HHIII", 10, 16 + len(sets), now_ms // 1000, seq & 0xFFFFFFFF,
                       DOMAIN_ID) + sets


def ipv4_udp(src, dst, sport, dport, payload):
    """IPv4 + UDP headers for a raw socket. Linux fills the IP checksum and ID; UDP checksum 0
    means none."""
    udp = struct.pack("!HHHH", sport, dport, 8 + len(payload), 0) + payload
    return struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + len(udp), 0, 0, 64, socket.IPPROTO_UDP, 0,
                       socket.inet_aton(src), socket.inet_aton(dst)) + udp


# --- selftest ---------------------------------------------------------------------------

def check(cond, what):
    if not cond:  # not assert: must also fail under python -O
        sys.exit(f"flowgen selftest: {what}")


def check_sflow():
    d = sflow_datagram("192.0.2.1", 7, 1000, make_samples(random.Random(1), 1000, 3, 1))
    version, atype, agent, _, seq, _, n = struct.unpack_from("!II4sIIII", d)
    check((version, atype, socket.inet_ntoa(agent), seq, n) == (5, 1, "192.0.2.1", 7, 3), "sflow header")
    off = 28
    for _ in range(n):
        fmt, length = struct.unpack_from("!II", d, off)
        check(fmt == 1, "sflow sample format")
        _, _, rate, _, _, in_if, out_if, nrec = struct.unpack_from("!IIIIIIII", d, off + 8)
        check(rate == 1000 and {in_if, out_if} == {1, 2} and nrec == 1, "sflow sample")
        _, rlen, hproto, frame_len, _, hlen = struct.unpack_from("!IIIIII", d, off + 40)
        check(hproto == 1 and hlen in (54, 42) and rlen == 16 + hlen + (-hlen) % 4, "sflow record")
        ip_total = struct.unpack_from("!H", d, off + 64 + 16)[0]
        check(ip_total == frame_len - 14, "sflow IP length")
        off += 8 + length
    check(off == len(d), "sflow datagram length")


def split_sets(buf):
    out, off = [], 0
    while off < len(buf):
        set_id, length = struct.unpack_from("!HH", buf, off)
        check(length >= 4 and length % 4 == 0 and off + length <= len(buf), "set length")
        out.append((set_id, buf[off + 4:off + length]))
        off += length
    return out


def unpack_specs(buf, off, n):
    return [struct.unpack_from("!HH", buf, off + 4 * i) for i in range(n)]


def check_records(body, fields, n, ts_max):
    size = sum(length for _, length in fields)
    check(n * size <= len(body) < n * size + 4, "data set size")
    for i in range(n):
        values, off = {}, i * size
        for ie, length in fields:
            values[ie] = int.from_bytes(body[off:off + length], "big")
            off += length
        check({values[10], values[14]} == {1, 2}, "record ifIndex")
        check(values[1] > 0 and values[2] > 0 and values[4] in (6, 17), "record counters")
        start, end = (values[22], values[21]) if 22 in values else (values[152], values[153])
        check(start <= end <= ts_max, "record times")


def check_netflow9():
    p = v9_packet(random.Random(1), 100, 3, 5, 3_600_000, 1_700_000_000, True)
    version, count, uptime, secs, seq, domain = struct.unpack_from("!HHIIII", p)
    check((version, count, uptime, secs, seq, domain) == (9, 6, 3_600_000, 1_700_000_000, 5, DOMAIN_ID),
          "v9 header")
    sets = split_sets(p[20:])
    check([s[0] for s in sets] == [0, 1, OPTIONS_TEMPLATE_ID, DATA_TEMPLATE_ID], "v9 flowset ids")
    tid, n = struct.unpack_from("!HH", sets[0][1])
    check(tid == DATA_TEMPLATE_ID and unpack_specs(sets[0][1], 4, n) == V9_FIELDS, "v9 template")
    tid, scope_len, opt_len = struct.unpack_from("!HHH", sets[1][1])
    check((tid, scope_len, opt_len) == (OPTIONS_TEMPLATE_ID, 4, 8)
          and unpack_specs(sets[1][1], 6, 3) == [(1, 4)] + SAMPLING_FIELDS, "v9 options template")
    check(struct.unpack_from("!IIB", sets[2][1]) == (0, 100, 2), "v9 options data")
    check_records(sets[3][1], V9_FIELDS, 3, uptime)
    plain = v9_packet(random.Random(1), 100, 3, 6, 3_600_000, 1_700_000_000, False)
    check(struct.unpack_from("!HH", plain) == (9, 3) and
          [s[0] for s in split_sets(plain[20:])] == [DATA_TEMPLATE_ID], "v9 data-only packet")


def check_ipfix():
    now_ms = 1_700_000_000_123
    p = ipfix_packet(random.Random(1), 2000, 3, 9, now_ms, True)
    version, length, secs, seq, domain = struct.unpack_from("!HHIII", p)
    check((version, length, secs, seq, domain) == (10, len(p), now_ms // 1000, 9, DOMAIN_ID), "ipfix header")
    sets = split_sets(p[16:])
    check([s[0] for s in sets] == [2, 3, OPTIONS_TEMPLATE_ID, DATA_TEMPLATE_ID], "ipfix set ids")
    tid, n = struct.unpack_from("!HH", sets[0][1])
    check(tid == DATA_TEMPLATE_ID and unpack_specs(sets[0][1], 4, n) == IPFIX_FIELDS, "ipfix template")
    check(struct.unpack_from("!HHH", sets[1][1]) == (OPTIONS_TEMPLATE_ID, 3, 1)
          and unpack_specs(sets[1][1], 6, 3) == [(149, 4)] + SAMPLING_FIELDS, "ipfix options template")
    check(struct.unpack_from("!IIB", sets[2][1]) == (DOMAIN_ID, 2000, 2), "ipfix options data")
    check_records(sets[3][1], IPFIX_FIELDS, 3, now_ms)
    raw = ipv4_udp("192.0.2.4", "10.0.0.1", 40004, 2055, p)
    check(len(raw) == 28 + len(p) and socket.inet_ntoa(raw[12:16]) == "192.0.2.4"
          and struct.unpack_from("!HHH", raw, 20) == (40004, 2055, 8 + len(p)), "raw IPv4/UDP headers")
    full = ipfix_packet(random.Random(1), 2000, MAX_RECORDS, 0, now_ms, True)
    check(28 + len(full) <= 1500, "largest packet exceeds the MTU")


def selftest():
    check_sflow()
    check_netflow9()
    check_ipfix()
    # quiet on success (make test)


# --- sender -----------------------------------------------------------------------------

def main():
    if "--selftest" in sys.argv:
        selftest()
        return
    formats = [f.strip() for f in os.environ.get("FORMATS", ",".join(FORMATS)).split(",") if f.strip()]
    if not formats or set(formats) - set(FORMATS):
        sys.exit(f"flowgen: FORMATS must be a comma list of {', '.join(FORMATS)}; got {formats}")
    target = os.environ.get("TARGET", "goflow2")
    netflow_port = int(os.environ.get("NETFLOW_PORT", "2055"))
    sflow_port = int(os.environ.get("SFLOW_PORT", "6343"))
    n = max(1, int(os.environ.get("SAMPLES", "8")))
    n_nf = min(n, MAX_RECORDS)
    interval = float(os.environ.get("INTERVAL", "1.0"))
    template_interval = float(os.environ.get("TEMPLATE_INTERVAL", "10"))
    exporters = [e for e in EXPORTERS if e[0] in formats]

    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    raw = None
    if {"netflow9", "ipfix"} & set(formats):
        try:
            raw = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_RAW)
        except PermissionError:
            print("flowgen: warning: no CAP_NET_RAW, sending NetFlow v9/IPFIX from this host's "
                  "address instead of 192.0.2.3/4", file=sys.stderr, flush=True)

    rng = random.Random()
    start = time.monotonic()
    # Per exporter, fixed size: packet sequence, record sequence, last template send.
    state = {addr: [0, 0, None] for _, addr, _ in exporters}
    print(f"flowgen: {','.join(formats)} -> {target} (netflow {netflow_port}, sflow {sflow_port}), "
          f"{n} records per packet every {interval}s", flush=True)
    while True:
        now = time.monotonic()
        uptime = int((now - start) * 1000)
        for fmt, addr, rate in exporters:
            s = state[addr]
            try:
                if fmt == "sflow":
                    s[0] += 1
                    samples = make_samples(rng, rate, n, s[1] + 1)
                    s[1] += n
                    udp.sendto(sflow_datagram(addr, s[0], uptime, samples), (target, sflow_port))
                    continue
                templates = s[2] is None or now - s[2] >= template_interval
                if fmt == "netflow9":
                    s[0] += 1  # v9 sequence: export packets sent
                    packet = v9_packet(rng, rate, n_nf, s[0], V9_BOOT_MS + uptime, int(time.time()),
                                       templates)
                else:
                    packet = ipfix_packet(rng, rate, n_nf, s[1], int(time.time() * 1000), templates)
                    s[1] += n_nf + (1 if templates else 0)  # IPFIX sequence: data records sent
                if raw is None:
                    udp.sendto(packet, (target, netflow_port))
                else:
                    dst = socket.gethostbyname(target)
                    source_port = 40000 + int(addr.rsplit(".", 1)[1])
                    raw.sendto(ipv4_udp(addr, dst, source_port, netflow_port, packet), (dst, 0))
                if templates:
                    s[2] = now
            except OSError as e:  # goflow2 restarting or name not resolvable yet: try next tick
                print(f"flowgen: {fmt} send failed: {e}", file=sys.stderr, flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    main()
