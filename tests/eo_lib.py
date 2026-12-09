"""Helpers for the exactly-once fault matrix (tests/insert_faults.py).

No test logic lives here, only mechanisms:

  failpoints   SYSTEM ENABLE/DISABLE FAILPOINT on one replica (ClickHouse 26.8, system.fail_points)
  Toxi         a toxiproxy container on the stack's network, in front of clickhouse-01's HTTP port,
               for latency, dropped replies and resets
  sink_metrics Connect's sanzu_sink_* series, summed over label sets
  clone_connect a second Connect container with the first one's image, environment and mounts
               (consumer-group join / leave), no published port
  set_mode     recreate Connect in exactly-once or at-least-once delivery

Findings that fix how the faults are built (ClickHouse 26.8.55.16, measured on the U3 stack):
  * smt_* failpoints are for SharedMergeTree and do nothing on ReplicatedMergeTree.
  * `replicated_merge_tree_commit_zk_fail_after_op` (once) alone: the INSERT is retried inside
    ClickHouse and returns OK.
  * `..._after_op` + `replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault` (regular):
    the part is committed, the recovery check then fails and the client gets Code 319
    UNKNOWN_STATUS_OF_INSERT after the Keeper operation timeout (~minutes of wall time on a loaded
    host). That pair is `keeper-unknown`; the regular one is disabled again by the caller.
"""
import json
import re
import subprocess
import time
import urllib.request


class Toxi:
    """toxiproxy in front of one ClickHouse HTTP port. Connect talks to http://<name>:18123."""

    IMAGE = "ghcr.io/shopify/toxiproxy:2.12.0"

    def __init__(self, run, network, project, upstream="clickhouse-01:8123"):
        self.run, self.network, self.name = run, network, "%s-toxi" % project
        self.upstream = upstream
        self.url = "http://%s:18123" % self.name

    def up(self):
        self.down()
        self.run(["docker", "run", "-d", "--rm", "--name", self.name, "--network", self.network,
                  self.IMAGE])
        end = time.time() + 30
        while time.time() < end:
            try:
                self.cli("list")
                break
            except Exception:
                time.sleep(0.5)
        self.cli("create", "-l", "0.0.0.0:18123", "-u", self.upstream, "ch")
        return self

    def cli(self, *args):
        return self.run(["docker", "exec", self.name, "/toxiproxy-cli"] + list(args)).decode()

    def toxic(self, kind, stream="downstream", **attrs):
        """Add a toxic: latency (latency=ms), limit_data (bytes=N: closes after N bytes; 0 = the
        reply never arrives), reset_peer (timeout=ms), timeout (timeout=ms; 0 = hold forever)."""
        args = ["toxic", "add", "-t", kind, "-n", "%s-%s" % (kind, stream)]
        args += ["-d"] if stream == "downstream" else ["-u"] if stream == "upstream" else []
        for k, v in attrs.items():
            args += ["-a", "%s=%s" % (k, v)]
        self.cli(*(args + ["ch"]))

    def clear(self):
        for t in ("downstream", "upstream"):
            for kind in ("latency", "limit_data", "reset_peer", "timeout"):
                try:
                    self.cli("toxic", "remove", "-n", "%s-%s" % (kind, t), "ch")
                except Exception:
                    pass

    def down(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)


def failpoint(system_on, replica, name, on=True):
    system_on(replica, "SYSTEM %s FAILPOINT %s" % ("ENABLE" if on else "DISABLE", name))


def sink_metrics(url):
    """{series: value} for every sanzu_sink_* line of Connect's /metrics (label sets kept in the key)."""
    with urllib.request.urlopen(url + "/metrics", timeout=5) as r:
        text = r.read().decode()
    out = {}
    for line in text.splitlines():
        if line.startswith("sanzu_sink_"):
            key, _, val = line.rpartition(" ")
            out[key] = float(val)
    return out


def metric_sum(series, name, **labels):
    """Sum of the series `name` whose labels include all of `labels` (exact match on the pair)."""
    total = 0.0
    for key, v in series.items():
        base, _, rest = key.partition("{")
        if base != name:
            continue
        if all(('%s="%s"' % kv) in rest for kv in labels.items()):
            total += v
    return total


def delta(after, before):
    return {k: v - before.get(k, 0.0) for k, v in after.items() if v != before.get(k, 0.0)}


def clone_connect(run, source_cid, name, env=None):
    """Start another Connect like `source_cid` (same image, environment, mounts, network, command),
    without ports. `env` overrides variables. Returns the container id."""
    info = json.loads(run(["docker", "inspect", source_cid]))[0]
    cfg, host = info["Config"], info["HostConfig"]
    envs = dict(e.split("=", 1) for e in cfg["Env"])
    envs.update(env or {})
    cmd = ["docker", "run", "-d", "--name", name, "--network", list(info["NetworkSettings"]["Networks"])[0]]
    for e in envs.items():
        cmd += ["-e", "%s=%s" % e]
    for b in host.get("Binds") or []:
        cmd += ["-v", b]
    cmd += [cfg["Image"]] + (cfg.get("Entrypoint") or [])[:0] + (cfg.get("Cmd") or [])
    return run(cmd).decode().strip()


def remove_container(name):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def set_mode(run, compose, mode, env=None):
    """Recreate the stack's Connect in `mode` (exactly-once | at-least-once)."""
    e = dict(env or {}, SANZU_DELIVERY=mode)
    run(["env"] + ["%s=%s" % kv for kv in e.items()] + compose +
        ["up", "-d", "--no-deps", "--force-recreate", "connect"], timeout=300)
    return mode


def parse_codes(text):
    return [int(m) for m in re.findall(r"Code: (\d+)", text)]
