#!/usr/bin/env python3
"""Render manifests/loadgen-job.yaml.tmpl: every @@NAME@@ is replaced from the environment
variables render.sh exports (a missing one is an error, so nothing ships half rendered).

  render.py TEMPLATE OUT
"""
import os
import re
import sys

AFFINITY = '''      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
              - matchExpressions:
                  - {key: node-role.kubernetes.io/control-plane, operator: DoesNotExist}
                  - {key: node-role.kubernetes.io/master, operator: DoesNotExist}
'''


def main(tmpl, out):
    env = dict(os.environ)
    env["NODE_AFFINITY"] = AFFINITY if env.get("LOADGEN_EXCLUDE_CONTROL_PLANE") == "1" else "      # (generators may use any node)\n"
    missing = []

    def sub(m):
        k = m.group(1)
        if k not in env:
            missing.append(k)
            return m.group(0)
        return env[k]

    text = re.sub(r"@@([A-Z0-9_]+)@@", sub, open(tmpl).read())
    if missing:
        sys.exit("render: no value for " + ", ".join(sorted(set(missing))))
    with open(out, "w") as f:
        f.write(text)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(*sys.argv[1:])
