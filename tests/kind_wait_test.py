#!/usr/bin/env python3
"""tests/helm/kind/wait.sh and the image step of tests/helm_kind.sh against doubles (no kind, no Docker). A pod that cannot
start ends the wait at once with pod, container, image and message; a missing or half-ready workload fails. Each check is
removed once (mutant) and its case must then fail."""
import json, os, re, subprocess, sys, tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAIT = open(os.path.join(ROOT, "tests/helm/kind/wait.sh")).read()

KUBECTL = r'''#!/usr/bin/env python3
import json, os, sys
a = sys.argv[1:]
if a[:1] == ["-n"]:
    a = a[2:]
st = json.load(open(os.environ["FAKE_STATE"]))
n = os.environ["FAKE_STATE"] + ".reads"          # "later": the workloads from the fourth read on
if a[:2] == ["get", "deployments,statefulsets,daemonsets"]:
    open(n, "a").write("x")
    if st.get("later") and os.path.getsize(n) > 3:
        st["workloads"] = st["later"]
if a[:2] == ["get", "pods"]:
    print(json.dumps({"items": st["pods"]}))
elif a[:2] == ["get", "deployments,statefulsets,daemonsets"]:
    print(json.dumps({"items": st["workloads"]}))
elif a[0] == "wait":
    pass
else:
    sys.exit("fake kubectl: " + " ".join(a))
'''
HELM = '#!/bin/sh\ncat "$FAKE_MANIFEST"\n'

MANIFEST = """---
# Source: sanzu/templates/goflow2.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  labels:
    a: b
  name: sanzu-goflow2
spec:
  replicas: 1
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: "sanzu-connect"
spec: {}
---
kind: Service
metadata:
  name: sanzu-goflow2
"""


def dep(name, want=1, ready=1, kind="Deployment"):
    return {"kind": kind, "metadata": {"name": name, "generation": 1}, "spec": {"replicas": want},
            "status": {"readyReplicas": ready, "updatedReplicas": want, "observedGeneration": 1}}


def pod(name, state, ready=False):
    return {"metadata": {"name": name}, "status": {"containerStatuses": [
        {"name": "c", "image": "ghcr.io/x/img:1", "ready": ready, "state": state}]}}


def waiting(reason):
    return {"waiting": {"reason": reason, "message": "no such image here"}}


BROKEN = [dep("sanzu-goflow2", 1, 0), dep("sanzu-connect")]
GOOD = [dep("sanzu-goflow2"), dep("sanzu-connect"), dep("sanzu-kafka-kafka-exporter")]
RUNNING = [pod("p-0", {"running": {}}, True)]

# name, pods, workloads, env, expected status, text that must appear, check it guards
CASES = [
    ("all ready", RUNNING, GOOD, {}, 0, "ready/wanted", None),
    ("image pull error", [pod("sanzu-goflow2-1", waiting("ImagePullBackOff"))], BROKEN, {"STUCK_IMAGE_S": "0"}, 1,
     "sanzu-goflow2-1 container c: ImagePullBackOff", "image"),
    ("bad image name", [pod("p", waiting("InvalidImageName"))], BROKEN, {"STUCK_IMAGE_S": "0"}, 1, "ghcr.io/x/img:1: no such image here", "image"),
    ("a young image error is not fatal yet", [pod("p", waiting("ErrImagePull"))], BROKEN, {"STUCK_IMAGE_S": "600"}, 1, "timed out", None),
    ("crash loop for too long", [pod("sanzu-connect-1", waiting("CrashLoopBackOff"))], BROKEN, {"STUCK_CRASH_S": "0"}, 1,
     "CrashLoopBackOff", "crash"),
    ("a short crash loop is allowed", [pod("p", waiting("CrashLoopBackOff"))], BROKEN, {"STUCK_CRASH_S": "600", "STUCK_IMAGE_S": "0"}, 1, "timed out", None),
    ("a chart Deployment is missing", RUNNING, [dep("sanzu-connect")], {}, 1, "do not exist: Deployment/sanzu-goflow2", "missing"),
    ("1 of 2 ready", RUNNING, GOOD + [dep("sanzu-x", 2, 1)], {}, 1, "timed out", "ready"),
    ("an operator's StatefulSet not ready", RUNNING, GOOD + [dep("chi-0", 1, 0, "StatefulSet")], {}, 1, "timed out", "ready"),
    ("nothing there at all", RUNNING, [], {}, 1, "no Deployment", None),
]

MUTANTS = {  # check -> (text in wait.sh, replacement)
    "image": ('if reason in IMAGE:', 'if False:'),
    "crash": ('if reason == "CrashLoopBackOff":', 'if False:'),
    "missing": ('[ -z "$missing" ] || die', 'true || die'),
    "ready": ("awk '$2 != $3 { bad = 1 } END { exit bad }' <<<\"$w\"", "true"),
}


def run_wait(src, pods, workloads, env, later=None, call="wait_tiers", limit=1):
    with tempfile.TemporaryDirectory() as d:
        for n, t in (("kubectl", KUBECTL), ("helm", HELM)):
            with open(os.path.join(d, n), "w") as f:
                f.write(t)
            os.chmod(os.path.join(d, n), 0o755)
        json.dump({"pods": pods, "workloads": workloads, "later": later}, open(os.path.join(d, "state.json"), "w"))
        open(os.path.join(d, "manifest"), "w").write(MANIFEST)
        open(os.path.join(d, "wait.sh"), "w").write(src)
        script = '''set -Eeuo pipefail
log() { echo "$*" >&2; }; die() { log "FAIL: $*"; exit 1; }
declare -a SUMMARY=(); work=$1; REL=sanzu NS=sanzu KAFKA=sanzu-kafka CHI=sanzu
k() { kubectl -n "$NS" "$@"; }
kafka_ready() { true; }; chi_completed() { true; }; admin_pw() { echo pw; }; chq() { true; }
. "$1/wait.sh"
# the real tier_wait, with $LIMIT s (1) instead of the 600 and 900 s of wait_tiers
eval "$(declare -f tier_wait | sed '1s/tier_wait/real_tier_wait/')"
tier_wait() { local d=$1; shift 2; real_tier_wait "$d" "$LIMIT" "$@"; }
$2
printf '%s\\n' "${SUMMARY[@]}"
'''
        e = dict(os.environ, PATH=d + os.pathsep + os.environ["PATH"], FAKE_STATE=os.path.join(d, "state.json"),
                 FAKE_MANIFEST=os.path.join(d, "manifest"), WAIT_POLL="0.1", LIMIT=str(limit), **env)
        p = subprocess.run(["bash", "-c", script, "x", d, call], env=e, capture_output=True, text=True, timeout=60)
        return p.returncode, p.stdout + p.stderr


def image_step(env):
    """the image step of helm_kind.sh with a docker that only records"""
    s = open(os.path.join(ROOT, "tests/helm_kind.sh")).read()
    head = s[s.index("CONNECT_IMAGE_KIND="):s.index("REL=sanzu NS=sanzu")]
    step = s[s.index('if [ "${SANZU_KIND_PUBLISHED:-}" = 1 ]; then'):s.index('phase "operators"')]
    with tempfile.TemporaryDirectory() as d:
        calls = os.path.join(d, "calls")
        with open(os.path.join(d, "docker"), "w") as f:
            f.write('#!/bin/sh\necho "$*" >> "%s"\n[ "$1" != exec ] || cat >/dev/null\n' % calls)
        os.chmod(os.path.join(d, "docker"), 0o755)
        # a git of its own: the tag comes from `git rev-parse`, and a copy of the tree without .git (make test-enrichers-newcomer) has none
        with open(os.path.join(d, "git"), "w") as f:
            f.write('#!/bin/sh\necho abc1234\n')
        os.chmod(os.path.join(d, "git"), 0o755)
        script = 'set -Eeuo pipefail\nphase() { :; }; die() { echo "$*"; exit 1; }; work=$1; name=n\n' + head + step
        p = subprocess.run(["bash", "-c", script, "x", d], cwd=ROOT, env=dict(os.environ, PATH=d + os.pathsep + os.environ["PATH"], **env),
                           capture_output=True, text=True)
        images = open(os.path.join(d, "images.yaml")).read() if os.path.exists(os.path.join(d, "images.yaml")) else None
        return p.returncode, images, open(calls).read() if os.path.exists(calls) else ""


def main():
    bad = []

    def check(ok, msg):
        if not ok:
            bad.append(msg)

    for name, pods, wl, env, want, text, _ in CASES:
        rc, out = run_wait(WAIT, pods, wl, env)
        check(rc == want and text in out, "%s: exit %d (want %d), output %s" % (name, rc, want, out[-600:]))
    for m, (old, new) in MUTANTS.items():
        assert WAIT.count(old) == 1, old
        caught = False   # a case fails on the status or on the message: a mutant may still end by timeout with the same status
        for _, p, w, e, want, text, r in CASES:
            if r == m:
                rc, out = run_wait(WAIT.replace(old, new), p, w, e)
                caught = caught or rc != want or text not in out
        print("mutant without %-8s %s" % (m, "caught" if caught else "SURVIVED"))
        check(caught, "mutant %s survived" % m)

    # a timeout names what is not ready THEN, not at the start of the wait
    rc, out = run_wait(WAIT, RUNNING, GOOD + [dep("sanzu-early", 2, 1)], {}, later=GOOD + [dep("sanzu-late", 2, 1)],
                       limit=5)   # it needs four reads: 1 s was too short on a busy host
    check(rc == 1 and "sanzu-late 1/2" in out and "sanzu-early" not in out, "timeout names the state at its end: %s" % out[-300:])
    # after a failed helm command: named at once, whatever the limits; silent when nothing is stuck
    bad_pod = [pod("sanzu-migrate-x", waiting("ErrImagePull"))]
    rc, out = run_wait(WAIT, bad_pod, GOOD, {"STUCK_IMAGE_S": "600"}, call="stuck_now")
    check(rc == 1 and "sanzu-migrate-x container c: ErrImagePull" in out, "stuck_now names the pod: %s" % out[-300:])
    rc, out = run_wait(WAIT, RUNNING, GOOD, {}, call="stuck_now")
    check(rc == 0, "stuck_now is silent when nothing is stuck: %s" % out[-300:])
    # every function that storage_check.sh calls by these names exists once (ce6065e had lost them)
    sc = open(os.path.join(ROOT, "tests/helm/kind/storage_check.sh")).read()
    for f in ("migrations_recorded", "upgrade_block", "sink_checks"):
        check(len(re.findall(r"(?m)^%s\(\) \{" % f, sc)) == 1, "storage_check.sh does not define %s" % f)

    rc, images, calls = image_step({})
    check(rc == 0 and "goflow2: sanzu-goflow2:kind-" in images and "connect: sanzu-connect:kind-" in images, "default: images.yaml: %r rc %d" % (images, rc))
    check("goflow2/build" in calls and "netsampler" not in calls and "redpandadata" not in calls, "default: builds goflow2, loads no stock image: " + calls)
    rc, images, calls = image_step({"SANZU_KIND_FROM": "v0.1.1"})
    check("netsampler/goflow2:v2.2.7" in calls and "redpandadata/connect:4.121.0" in calls, "upgrade run loads the stock images for the old chart")
    rc, images, calls = image_step({"SANZU_KIND_PUBLISHED": "1"})
    check(rc == 0 and images == "" and calls == "", "published: nothing built or loaded, no images: %r %r" % (images, calls))
    for b in bad:
        print("FAIL:", b)
    print("kind_wait_test: %s" % ("FAILED" if bad else "ok"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
