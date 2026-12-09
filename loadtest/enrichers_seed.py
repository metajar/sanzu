#!/usr/bin/env python3
"""Load test with enrichers (LOADTEST_ENRICHERS=1): give the sources the bench fleet.

  enrichers_seed.py customers SRC OUT     bench own prefixes -> a customer CSV (one per prefix)
  enrichers_seed.py netbox URL SRC TOKEN  bench exporters and interfaces -> the NetBox test double

SRC is loadtest/data/src (gen_data.py).
"""
import csv, json, os, sys, urllib.request


def rows(src, name):
    with open(os.path.join(src, name + ".csv"), newline="") as f:
        return list(csv.DictReader(f))


def customers(src, out):
    with open(out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["prefix", "customer_id", "customer_name"])
        for i, p in enumerate(rows(src, "prefixes")):
            w.writerow([p["prefix"], "C-%04d" % i, "customer-%02d" % i])


def netbox(url, src, token):
    def call(path, body=None):
        req = urllib.request.Request(url + path, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": "Token " + token})
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.read()

    exporters = rows(src, "exporters")
    for e in exporters:
        v6 = ":" in e["address"]
        call("/_mutate", {"add_device": {"name": e["name"], "site": e["site"], "role": e["role"], "tenant": "bench",
                                         "platform": "bench", "ip6" if v6 else "ip4": e["address"] + ("/128" if v6 else "/32")}})
    ids, page = {}, "/api/dcim/devices/?limit=1000"
    while page:
        body = json.loads(call(page))
        ids.update({d["name"]: d["id"] for d in body["results"]})
        page = body["next"] and "/api/" + body["next"].split("/api/", 1)[1]
    names = {e["address"]: e["name"] for e in exporters}
    interfaces = rows(src, "interfaces")
    for i in interfaces:
        call("/_mutate", {"add_interface": {
            "device_id": ids[names[i["exporter_address"]]], "name": i["name"], "description": i["description"],
            "type": "10gbase-x-sfpp", "speed_kbps": int(i["speed"]) // 1000, "if_index": int(i["if_index"]),
            "tags": [i["boundary"]] if i["boundary"] else []}})
    print("seeded %d devices, %d interfaces" % (len(exporters), len(interfaces)))


if __name__ == "__main__":
    {"customers": customers, "netbox": netbox}[sys.argv[1]](*sys.argv[2:])
