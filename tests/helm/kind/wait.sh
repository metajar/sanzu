# shellcheck shell=bash disable=SC2154,SC2034
# The waits of the kind runs (sourced by tests/helm_kind.sh; self-test: tests/kind_wait_test.py). A pod that cannot start ends
# the run at once, with the pod, container, image and message, and not after a 600 s timeout that names nothing.
# Uses helm_kind.sh's k, log, die, SUMMARY, work, REL, NS, KAFKA, CHI, kafka_ready, chi_completed, admin_pw, chq.
STUCK_IMAGE_S=${STUCK_IMAGE_S:-60}    # ErrImagePull, ImagePullBackOff, InvalidImageName, CreateContainer(Config)Error
STUCK_CRASH_S=${STUCK_CRASH_S:-180}   # CrashLoopBackOff: longer, Connect may restart while ClickHouse is not up
WAIT_POLL=${WAIT_POLL:-5}

# stuck_check: look at every pod of the namespace; die when a container has been stuck for too long (since first seen).
stuck_check() {
    local json out rc=0
    json=$(k get pods -o json 2>/dev/null) || return 0   # a failed read is no finding; the wait has its own timeout
    out=$(printf '%s' "$json" | python3 -c '
import json, os, sys, time
path, image_s, crash_s = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
IMAGE = {"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError"}
seen = json.load(open(path)) if os.path.exists(path) else {}
now, fatal = time.time(), []
for pod in json.load(sys.stdin).get("items", []):
    st = pod.get("status", {})
    for c in st.get("initContainerStatuses", []) + st.get("containerStatuses", []):
        key = pod["metadata"]["name"] + "/" + c["name"]
        state = c.get("state", {})
        w = state.get("waiting", {})
        reason = w.get("reason", "")
        image = seen.get(key + "#image")
        crash = seen.get(key + "#crash")
        if reason in IMAGE:
            image = image or {"since": now}
        elif "running" in state or "terminated" in state:
            image = None
        if reason == "CrashLoopBackOff":
            crash = crash or {"since": now}
        elif c.get("ready") or state.get("terminated", {}).get("exitCode") == 0:
            crash = None
        for kind, rec, limit in (("image", image, image_s), ("crash", crash, crash_s)):
            if rec is None:
                seen.pop(key + "#" + kind, None)
                continue
            if reason:
                rec["reason"], rec["message"] = reason, w.get("message", "")
            seen[key + "#" + kind] = rec
            if now - rec["since"] >= limit:
                fatal.append("pod %s container %s: %s for %ds, image %s: %s" % (pod["metadata"]["name"], c["name"],
                             rec.get("reason"), now - rec["since"], c.get("image"), rec.get("message", "")[:400]))
json.dump(seen, open(path, "w"))
print("\n".join(fatal))
sys.exit(3 if fatal else 0)
' "$work/stuck.json" "$STUCK_IMAGE_S" "$STUCK_CRASH_S") || rc=$?
    [ "$rc" != 3 ] || die "a pod cannot start:
$out"
}
# stuck_now: after a helm command that failed (it can wait 20 minutes for its hook): name what cannot start, at any age.
stuck_now() { STUCK_IMAGE_S=0 STUCK_CRASH_S=0 stuck_check; }
# not_ready: the workloads that are not ready now, for the message of a timeout.
not_ready() { local w; w=$(workloads | awk '$2 != $3 { printf " %s %s/%s", $1, $2, $3 }'); [ -z "$w" ] || printf ' (not ready:%s)' "$w"; }
# tier_wait DESC TIMEOUT_S CMD...: like wait_for, and looks for stuck pods while it waits.
tier_wait() {
    local desc=$1 t=$2 end; shift 2
    end=$(( $(date +%s) + t ))
    until "$@" >/dev/null 2>&1; do
        stuck_check
        [ "$(date +%s)" -lt "$end" ] || die "timed out after ${t}s: $desc$(not_ready)"
        sleep "$WAIT_POLL"
    done
}
# workloads: "Kind/name ready wanted" of every Deployment, StatefulSet and DaemonSet there is (the operators' ones too).
workloads() {
    k get deployments,statefulsets,daemonsets -o json 2>/dev/null | python3 -c '
import json, sys
for o in json.load(sys.stdin)["items"]:
    s, st = o.get("spec", {}), o.get("status", {})
    if o["kind"] == "DaemonSet":
        want, ready = st.get("desiredNumberScheduled", 0), st.get("numberReady", 0)
    else:
        want, ready = s.get("replicas", 1), st.get("readyReplicas", 0)
    if o["kind"] == "Deployment" and (st.get("observedGeneration", 0) < o["metadata"].get("generation", 0) or st.get("updatedReplicas", 0) < want):
        ready = min(ready, want - 1)   # a rollout that is not through yet
    print("%s/%s %d %d" % (o["kind"], o["metadata"]["name"], ready, want))
'
}
workloads_ready() {
    local w
    w=$(workloads) && [ -n "$w" ] && awk '$2 != $3 { bad = 1 } END { exit bad }' <<<"$w"
}
# chart_workloads_exist: every Deployment, StatefulSet and DaemonSet of the release's manifest is there.
chart_workloads_exist() {
    local want have missing
    want=$(helm get manifest "$REL" -n "$NS" | python3 -c '
import re, sys
for doc in re.split(r"(?m)^---.*$", sys.stdin.read()):
    kind = re.search(r"(?m)^kind: (Deployment|StatefulSet|DaemonSet)\s*$", doc)
    name = re.search(r"(?m)^metadata:\n(?:(?:  .*)?\n)*?  name: \"?([^\"\s]+)", doc)
    if kind and name:
        print("%s/%s" % (kind.group(1), name.group(1)))
') || die "cannot read the manifest of release $REL"
    [ -n "$want" ] || die "the manifest of release $REL names no Deployment"
    have=$(workloads | cut -d' ' -f1)
    [ -n "$have" ] || die "no Deployment, StatefulSet or DaemonSet in namespace $NS"
    missing=$(grep -vxF -f <(printf '%s\n' "$have") <<<"$want" || true)
    [ -z "$missing" ] || die "workloads of the chart that do not exist: $(tr '\n' ' ' <<<"$missing")"
}
wait_tiers() {
    tier_wait "Kafka $KAFKA Ready" 900 kafka_ready
    k wait kafkatopic --all --for=condition=Ready --timeout=15m >/dev/null
    k wait kafkauser --all --for=condition=Ready --timeout=15m >/dev/null
    tier_wait "CHI $CHI Completed" 900 chi_completed
    chart_workloads_exist
    tier_wait "every Deployment, StatefulSet and DaemonSet ready" 600 workloads_ready
    SUMMARY+=("workloads ready/wanted: $(workloads | awk '{ printf "%s %s/%s; ", $1, $2, $3 }')")
    ADMIN_PW=$(admin_pw)
    [ -n "$ADMIN_PW" ] || die "no admin-password in secret $REL-clickhouse-users"
    chq "SELECT 1" >/dev/null || die "cannot query ClickHouse as sanzu_admin"
}
