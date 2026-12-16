#!/bin/sh
# make test-release: the release record is consistent (no stack, no network).
#  1. VERSION holds one semver; Chart.yaml version and appVersion equal it
#  2. CHANGELOG.md has a "## [<VERSION>]" section, and docs/release-checklist.md exists
#  3. .woodpecker.yaml is valid YAML whose steps run ci/run.sh, and ci/run.sh's `check`
#     targets exist in the Makefile
# Quiet on success.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
fail() { echo "test-release: FAIL: $*" >&2; exit 1; }

v=$(cat VERSION)
echo "$v" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$' || fail "VERSION '$v' is not semver"
cv=$(sed -n 's/^version:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' deploy/helm/sanzu/Chart.yaml)
av=$(sed -n 's/^appVersion:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' deploy/helm/sanzu/Chart.yaml)
[ "$cv" = "$v" ] || fail "Chart.yaml version '$cv' != VERSION '$v'"
[ "$av" = "$v" ] || fail "Chart.yaml appVersion '$av' != VERSION '$v'"
grep -Eq "^## \[$v\]" CHANGELOG.md || fail "CHANGELOG.md has no '## [$v]' section"
[ -f docs/release-checklist.md ] || fail "docs/release-checklist.md missing"
# /licenses/README.txt in the published images names the release tag of their source.
for f in enrichers/build/Dockerfile goflow2/build/Dockerfile; do
  grep -qx "ARG SANZU_RELEASE=v$v" "$f" || fail "$f: ARG SANZU_RELEASE is not v$v"
done

python3 - <<'PY' || fail ".woodpecker.yaml / ci/run.sh check"
import re, sys
text = open(".woodpecker.yaml").read()
try:
    import yaml
    doc = yaml.safe_load(text)
    steps = doc["steps"]
    cmds = [c for s in steps for c in s["commands"]]
except ImportError:  # no PyYAML: structural check only
    if "\t" in text:
        sys.exit("tab in .woodpecker.yaml")
    cmds = re.findall(r"^\s+- (ci/run\.sh \w+)", text, re.M)
    if not re.search(r"^steps:", text, re.M):
        sys.exit("no steps: in .woodpecker.yaml")
modes = {c.split()[1] for c in cmds if isinstance(c, str) and c.startswith("ci/run.sh")}
if modes != {"check", "suite"}:
    sys.exit(f".woodpecker.yaml runs ci/run.sh {sorted(modes)}, want check and suite")
mk = set(re.findall(r"^([a-z0-9-]+):", open("Makefile").read(), re.M))
run = open("ci/run.sh").read()
check = re.search(r'check\) targets="([^"]+)"', run).group(1).split()
missing = [t for t in check if t not in mk]
if missing:
    sys.exit(f"ci/run.sh check targets not in Makefile: {missing}")
PY
