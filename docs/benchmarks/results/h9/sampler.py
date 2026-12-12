#!/usr/bin/env python3
"""Sample goflow2 producer metrics from every goflow2 pod every 2 s: t, pod, dropped, buffered, flowsets."""
import subprocess, json, time, sys, re
out = open(sys.argv[1], "a", buffering=1)
def sh(*a):
    return subprocess.run(a, capture_output=True, text=True, timeout=20).stdout
while True:
    try:
        pods = [p for p in sh("kubectl","-n","sanzu","get","pods","-l","app.kubernetes.io/component=goflow2","-o","jsonpath={.items[*].metadata.name}").split()]
        for p in pods:
            m = sh("kubectl","get","--raw",f"/api/v1/namespaces/sanzu/pods/{p}:8080/proxy/metrics")
            g = lambda n: sum(float(x) for x in re.findall(r"^"+n+r"(?:\{[^}]*\})? ([0-9.e+-]+)$", m, re.M))
            out.write(json.dumps({"t":time.time(),"pod":p,"dropped":g("goflow2_kafka_dropped_flows_total"),"buffered":g("goflow2_kafka_buffered_messages"),"flowsets":g("goflow2_flow_process_nf_flowset_total"),"udp_dropped":g("goflow2_flow_dropped_packets_total")})+"\n")
    except Exception as e:
        out.write(json.dumps({"t":time.time(),"err":str(e)[:100]})+"\n")
    time.sleep(2)
