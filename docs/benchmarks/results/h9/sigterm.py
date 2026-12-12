#!/usr/bin/env python3
"""SIGTERM of the goflow2 pod that receives the traffic, with the generators paused ~0.4 s before it, so the
pod holds up to one flush interval of flows when the signal arrives. Compares the pod's own counter (read after the
pause, before the signal) with Kafka's end offsets afterwards."""
import subprocess, re, time, json, sys
GEN = ["sanzu-k3s-gen-1", "sanzu-k3s-gen-2"]
def sh(*a, t=60):
    return subprocess.run(a, capture_output=True, text=True, timeout=t).stdout
def metrics(pod, port=8080):
    return sh("kubectl", "get", "--raw", f"/api/v1/namespaces/sanzu/pods/{pod}:{port}/proxy/metrics")
def num(m, n):
    return sum(float(x) for x in re.findall(r"^" + n + r"(?:\{[^}]*\})? ([0-9.e+-]+)$", m, re.M))
def kafka_total():
    ex = sh("kubectl", "-n", "sanzu", "get", "pod", "-l", "strimzi.io/name=sanzu-kafka-kafka-exporter", "-o", "jsonpath={.items[0].metadata.name}")
    m = metrics(ex, 9404)
    return sum(float(v) for p, v in re.findall(r'^kafka_topic_partition_current_offset\{[^}]*partition="(\d+)"[^}]*topic="flows-raw"[^}]*\} ([0-9.e+]+)$', m, re.M)) or \
           sum(float(v) for v in re.findall(r'^kafka_topic_partition_current_offset\{[^}]*topic="flows-raw"[^}]*\} ([0-9.e+]+)$', m, re.M))
def pods():
    return sh("kubectl", "-n", "sanzu", "get", "pods", "-l", "app.kubernetes.io/component=goflow2", "-o", "jsonpath={.items[*].metadata.name}").split()
def busiest():
    best = None
    for p in pods():
        c = num(metrics(p), "goflow2_flow_process_nf_flowset_total")
        if best is None or c > best[1]:
            best = (p, c)
    return best[0]
pod = busiest()
print("target pod", pod, flush=True)
log = open(f"/tmp/claude-1000/s/785030395936/scratchpad/h9/sigterm-{pod}.log", "w")
lp = subprocess.Popen(["kubectl", "-n", "sanzu", "logs", "-f", pod, "-c", "goflow2", "--tail=0"], stdout=log, stderr=subprocess.STDOUT)
time.sleep(3)
def total_flows():
    return sum(num(metrics(p), "goflow2_flow_process_nf_flowset_total") for p in pods())
# baseline at rest: generators paused, producers flushed, exporter refreshed
sh("docker", "pause", *GEN)
time.sleep(50)
k0, ca = kafka_total(), total_flows()
print(f"baseline at rest: Kafka {k0}, goflow2 flows (both pods) {ca}", flush=True)
sh("docker", "unpause", *GEN)
time.sleep(20)  # normal traffic
sh("docker", "pause", *GEN)
t_pause = time.time()
time.sleep(0.4)
cb_all = total_flows()
m = metrics(pod)
c_before, d_before, buf = num(m, "goflow2_flow_process_nf_flowset_total"), num(m, "goflow2_kafka_dropped_flows_total"), num(m, "goflow2_kafka_buffered_messages")
print(f"after pause: flows counted {c_before}, dropped_counter {d_before}, buffered {buf}", flush=True)
# SIGTERM exactly as kubelet sends it: PID 1 of the container
t_term = time.time()
subprocess.run(["kubectl", "-n", "sanzu", "delete", "pod", pod, "--wait=false"], capture_output=True, text=True)  # kubelet sends SIGTERM
print(f"pod delete (SIGTERM) sent {t_term - t_pause:.2f}s after the pause", flush=True)
time.sleep(1)
last = None
for _ in range(10):
    try:
        m = metrics(pod); last = (num(m, "goflow2_flow_process_nf_flowset_total"), num(m, "goflow2_kafka_dropped_flows_total"))
    except Exception:
        break
    time.sleep(0.3)
print("last scrape after SIGTERM:", last, flush=True)
time.sleep(5)
st = sh("kubectl", "-n", "sanzu", "get", "pods", "-l", "app.kubernetes.io/component=goflow2", "--no-headers")
print("container restartCount/reason/exit:", st, flush=True)
time.sleep(45)  # exporter refresh
k1 = kafka_total()
sh("docker", "unpause", *GEN)
lp.terminate()
print(f"RESULT goflow2 counted {cb_all - ca:.0f} flows in the window (read 0.4 s after the pause, before SIGTERM); Kafka gained {k1 - k0:.0f}; Kafka - goflow2 = {k1 - k0 - (cb_all - ca):.0f}")
json.dump({"pod": pod, "k0": k0, "k1": k1, "counted": cb_all - ca, "kafka_gain": k1 - k0, "c_before": c_before, "dropped_before": d_before, "buffered_before": buf, "last": last, "restart": st}, open("/tmp/claude-1000/s/785030395936/scratchpad/h9/sigterm-result.json", "a")); open("/tmp/claude-1000/s/785030395936/scratchpad/h9/sigterm-result.json", "a").write("\n")
