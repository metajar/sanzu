#!/usr/bin/env python3
"""crd2schema.py CRDS.json OUTDIR : turn CustomResourceDefinitions (JSON from yaml2json.sh) into
kubeconform JSON schemas at OUTDIR/<group>/<kind lowercase>_<version>.json.

Strict like kubeconform's standalone-strict schemas: an object that lists properties and does not
preserve unknown fields gets additionalProperties: false. int-or-string becomes oneOf string|integer.
"""
import json, os, sys


def strictify(node):
    if isinstance(node, list):
        return [strictify(n) for n in node]
    if not isinstance(node, dict):
        return node
    out = {k: strictify(v) for k, v in node.items()}
    if out.pop("x-kubernetes-int-or-string", False):
        out.pop("type", None)
        out["oneOf"] = [{"type": "string"}, {"type": "integer"}]
    if out.get("x-kubernetes-preserve-unknown-fields"):
        out.setdefault("additionalProperties", True)
    elif "properties" in out and "additionalProperties" not in out:
        out["additionalProperties"] = False
    for k in [k for k in out if k.startswith("x-kubernetes-")]:
        del out[k]
    return out


def main():
    src, outdir = sys.argv[1], sys.argv[2]
    docs = json.load(open(src))["docs"]
    n = 0
    for d in docs:
        if d.get("kind") != "CustomResourceDefinition":
            continue
        group = d["spec"]["group"]
        kind = d["spec"]["names"]["kind"].lower()
        for v in d["spec"]["versions"]:
            schema = (v.get("schema") or {}).get("openAPIV3Schema")
            if not schema:
                continue
            s = strictify(schema)
            props = s.setdefault("properties", {})
            props.setdefault("apiVersion", {"type": "string"})
            props.setdefault("kind", {"type": "string"})
            props["metadata"] = {"type": "object"}
            os.makedirs(os.path.join(outdir, group), exist_ok=True)
            with open(os.path.join(outdir, group, f"{kind}_{v['name']}.json"), "w") as f:
                json.dump(s, f)
            n += 1
    if not n:
        sys.exit(f"crd2schema: no CRD schemas in {src}")


if __name__ == "__main__":
    main()
