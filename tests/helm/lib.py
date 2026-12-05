"""Helpers for tests/helm/assert_*.py. Usage:

    import lib
    t = lib.Checks()                       # argv[1] = render dir from tests/helm/run.sh
    docs = t.load("default")               # rendered objects of values case tests/helm/values/default.yaml
    kafka = t.one(docs, "Kafka")
    t.eq(kafka["spec"]["kafka"]["listeners"][0]["port"], 9093, "tls listener port")
    t.done()                               # prints failures, exits non-zero if any
"""
import json, os, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class Checks:
    def __init__(self):
        self.dir = sys.argv[1]
        self.name = os.path.basename(sys.argv[0])
        self.failures = []

    def cases(self):
        return sorted(f[:-5] for f in os.listdir(self.dir) if f.endswith(".json"))

    def load(self, case):
        with open(os.path.join(self.dir, case + ".json")) as f:
            return json.load(f)["docs"]

    def all(self, docs, kind, name=None):
        return [d for d in docs if d.get("kind") == kind
                and (name is None or d.get("metadata", {}).get("name") == name)]

    def one(self, docs, kind, name=None):
        found = self.all(docs, kind, name)
        if len(found) != 1:
            self.fail(f"expected exactly one {kind}{' ' + name if name else ''}, found {len(found)}")
            return {}
        return found[0]

    def ok(self, cond, msg):
        if not cond:
            self.fail(msg)
        return bool(cond)

    def eq(self, got, want, msg):
        return self.ok(got == want, f"{msg}: got {got!r}, want {want!r}")

    def fail(self, msg):
        self.failures.append(msg)

    def done(self):
        for m in self.failures:
            print(f"{self.name}: {m}", file=sys.stderr)
        sys.exit(1 if self.failures else 0)


def dig(obj, *path, default=None):
    """dig(d, "spec", "template", "spec", "containers", 0, "env") -> value or default."""
    for p in path:
        try:
            obj = obj[p]
        except (KeyError, IndexError, TypeError):
            return default
    return obj


def repo_file(rel):
    with open(os.path.join(ROOT, rel), "rb") as f:
        return f.read()
