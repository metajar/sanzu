"""H10 proof sender: one sFlow exporter per node IP (agent address inside the datagram = distinct sampler_address).
One packet (8 samples) per second per exporter. Connected UDP sockets so an ICMP port-unreachable shows up as
ConnectionRefusedError on the next send. Writes a JSON line log: every second per exporter sent/refused cumulative."""
import json, random, socket, sys, time  # usage: sender.py <repo>/generator <log> <agent-offset: agents are 192.0.2.<offset+1..3>>
sys.path.insert(0, sys.argv[1])
import flowgen
targets = [("w1", "192.168.1.115", "192.0.2.%d" % (int(sys.argv[3]) + 1)), ("w2", "192.168.1.180", "192.0.2.%d" % (int(sys.argv[3]) + 2)), ("cp", "192.168.1.24", "192.0.2.%d" % (int(sys.argv[3]) + 3))]
logf = open(sys.argv[2], "a", buffering=1)
rng = random.Random()
st = {}
for name, ip, agent in targets:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.connect((ip, 6343))
    st[name] = dict(sock=s, agent=agent, ip=ip, seq=0, recs=0, sent=0, refused=0, firstrefuse=None)
start = time.monotonic()
while True:
    t0 = time.time(); up = int((time.monotonic() - start) * 1000)
    rec = {"t": round(t0, 3)}
    for name, x in st.items():
        x["seq"] += 1
        samples = flowgen.make_samples(rng, 1000, 8, x["recs"] + 1); x["recs"] += 8
        try:
            x["sock"].send(flowgen.sflow_datagram(x["agent"], x["seq"], up, samples))
            x["sent"] += 1
        except ConnectionRefusedError:
            x["refused"] += 1
            if x["firstrefuse"] is None: x["firstrefuse"] = round(t0, 3)
        except OSError as e:
            x["refused"] += 1
        rec[name] = [x["sent"], x["refused"]]
    logf.write(json.dumps(rec) + "\n")
    time.sleep(max(0, 1.0 - (time.time() - t0)))
