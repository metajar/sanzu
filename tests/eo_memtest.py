#!/usr/bin/env python3
"""Connect's memory and drain time for a catch-up backlog, per configuration (not part of the matrix).

For each config: let Connect catch up (lag < 5000), stop it, produce RECORDS records (24 partitions) with
Connect stopped, start Connect with the config, and sample the container's memory.peak (cgroup) until the
group has committed past the produced records. Prints one line per config and writes MEMTEST_JSON.

  python3 tests/eo_memtest.py            # configs (a) (b) (c)
  CONFIGS="a c" RECORDS=100000 python3 tests/eo_memtest.py
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import insert_faults as H  # noqa: E402

CONFIGS = {
    "a": ("exactly-once", {}, "EO defaults (checkpoint_limit 60000, count 10000, max_rows 50000)"),
    "b": ("exactly-once", {"CONNECT_CHECKPOINT_LIMIT": "20000", "CONNECT_SINK_MAX_ROWS": "20000"},
          "EO checkpoint_limit 20000, max_rows 20000"),
    "c": ("at-least-once", {"CONNECT_CHECKPOINT_LIMIT": "20000"}, "at-least-once, checkpoint_limit 20000"),
}


def lag():
    ends, committed = H.end_offsets("flows-raw"), H.committed_offsets()
    return sum(max(0, e - committed.get(p, 0)) for p, e in ends.items())


def peak(cid):
    full = H.run(["docker", "inspect", "-f", "{{.Id}}", cid]).decode().strip()
    try:
        return int(open("/sys/fs/cgroup/system.slice/docker-%s.scope/memory.peak" % full).read())
    except OSError:
        return -1


def recreate(mode, env):
    H.eo_lib.set_mode(H.run, H.COMPOSE, mode, env)
    H.wait_healthy("connect")


def main():
    records = int(os.environ.get("RECORDS", "100000"))
    H.HOUR = int(H.ch("SELECT toUnixTimestamp(toStartOfHour(now() - INTERVAL 10 MINUTE)) - 7200"))
    out = {}
    for k, name in enumerate(os.environ.get("CONFIGS", "a b c").split()):
        mode, env, what = CONFIGS[name]
        # 1. catch up with whatever is pending, in this mode, under the 2g override
        recreate(mode, env)
        H.wait_group_stable(1)
        H.wait("lag %d" % lag(), lambda: lag() < 5000, 1800, every=5)
        # 2. backlog with Connect stopped
        H.run(["docker", "stop", "-t", "60", H.container("connect")], timeout=120)
        ds = H.Dataset(int(time.time()), 200 + k, records)
        ds.produce()
        # 3. start with the config; sample memory until committed past the records
        t0 = time.time()
        recreate(mode, env)
        cid = H.container("connect")
        samples, drained = [], None
        while time.time() - t0 < 1800:
            time.sleep(2)
            samples.append(peak(cid))
            c = H.committed_offsets()
            if all(c.get(p, 0) >= ds.next_offset[p] for p in ds.partitions):
                drained = round(time.time() - t0)
                break
        stored = ds.stored()
        out[name] = {"config": what, "records": records, "partitions": len(ds.partitions),
                     "peak_rss_mib": round(max(samples) / 2**20) if samples else None,
                     "drain_seconds": drained, "stored_rows": stored,
                     "load": os.getloadavg()[0]}
        print("memtest %s: %s" % (name, json.dumps(out[name])), flush=True)
    if os.environ.get("MEMTEST_JSON"):
        json.dump(out, open(os.environ["MEMTEST_JSON"], "w"), indent=1)


if __name__ == "__main__":
    try:
        main()
    finally:
        try:
            H.after_fault("memtest", H.eo_lib.Meter())
        except Exception as e:
            print("restore: %s" % e)
        if H.DATASETS:
            try:
                H.delete_datasets()
            except Exception as e:
                print("cleanup: %s" % e)
