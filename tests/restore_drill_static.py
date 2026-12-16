#!/usr/bin/env python3
"""tests/k8s/restore_drill.py without a cluster: the generation is raised after the rollup rows were deleted and before
Connect starts again, also when the drill fails, and Connect stays at 0 when the raise fails. Quiet on success."""
import importlib.util
import io
import os
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stdout

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location("restore_drill", os.path.join(ROOT, "tests", "k8s", "restore_drill.py"))
rd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rd)
JOB_LOG = "backup -> sanzu_backup/20261216T100000Z/\nBACKUP_CREATED\nbackup: done\n"


class FakeCluster:
    ns = "ns"
    kube = ["kubectl"]

    def __init__(self, calls):
        self.calls = calls

    def k(self, *args, **kw):
        self.calls.append(" ".join(args))
        return JOB_LOG if "logs" in args else ""

    def pods(self, selector):
        return []

    def prom(self, q):
        return []


def drill(tmpdir, raise_rc=0, context="", fail_at=None):
    calls = []
    script = os.path.join(tmpdir, "raise.sh")
    with open(script, "w") as f:
        f.write("#!/bin/sh\necho \"$*\" >>%s/raise.args\necho \"${KUBECONFIG:-none}\" >%s/raise.cfg\n"
                "echo refused >&2\necho 1800000000\nexit %d\n" % (tmpdir, tmpdir, raise_rc))
    os.chmod(script, 0o755)
    rd.RAISE = script
    a = types.SimpleNamespace(namespace="ns", release="rel", users_secret="sec", connect_deploy="rel-connect", context=context,
                              connect_selector="x", backup_cronjob="b", backup_timeout=1, margin=300, tmpdir=tmpdir, settle_timeout=1)
    real = rd.chaos.Lab
    rd.chaos.Lab = lambda _a: types.SimpleNamespace(cl=FakeCluster(calls))
    try:
        d = rd.Drill(a)
    finally:
        rd.chaos.Lab = real
    d.cluster, d.connect_replicas, d.blocks = "c", 3, {}
    d.buckets = lambda: {"time": 0, "replicas": {}}
    d.compare_raw = d.compare_before = lambda *_: (1, [])
    d.replicas = lambda: {(0, 0): "pod"}
    d.ch = lambda *_, **__: []
    d.wait_queues = d.wait_backlog = lambda: None
    d.audit = lambda *_, **__: {}

    def admin(pod, sql, **kw):
        calls.append("SQL " + sql.split()[0])
        if fail_at == "truncate":
            raise rd.RunError("TRUNCATE failed half-way")
        return ""
    d.admin = admin
    made = d.raise_generation

    def raising():
        calls.append("RAISE")
        made()
    d.raise_generation = raising
    return d, calls


def scale_ups(calls):
    return [i for i, c in enumerate(calls) if "--replicas=3" in c]


class RestoreDrill(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.addCleanup(setattr, rd, "RAISE", rd.RAISE)

    def quiet(self, f, *args):
        with redirect_stdout(io.StringIO()):
            return f(*args)

    def test_raise_after_the_truncate_and_before_connect(self):
        d, calls = drill(self.dir.name)
        self.quiet(d.drill, None)
        self.assertLess(calls.index("SQL TRUNCATE"), calls.index("RAISE"))
        self.assertEqual(len(scale_ups(calls)), 1)
        self.assertLess(calls.index("RAISE"), scale_ups(calls)[0])
        args = open(os.path.join(self.dir.name, "raise.args")).read()
        self.assertIn("--helm --namespace ns --release rel --secret sec --reason ", args)
        self.quiet(d.resume_connect)  # main's finally: nothing more to do
        self.assertEqual(calls.count("RAISE"), 1)

    def test_connect_stays_at_0_when_the_raise_fails(self):
        for rc in (3, 5, 6):
            d, calls = drill(self.dir.name, raise_rc=rc)
            with self.assertRaisesRegex(rd.RunError, "ended with %d: refused" % rc):
                self.quiet(d.drill, None)
            with self.assertRaises(rd.RunError):  # the second try, from main's finally
                self.quiet(d.resume_connect)
            self.assertEqual(scale_ups(calls), [])
            self.assertTrue(d.raise_due and d.scaled_down)

    def test_a_truncate_that_fails_needs_the_raise_too(self):
        d, calls = drill(self.dir.name, fail_at="truncate")
        with self.assertRaisesRegex(rd.RunError, "half-way"):
            self.quiet(d.drill, None)
        self.assertEqual(scale_ups(calls), [])
        self.quiet(d.resume_connect)
        self.assertLess(calls.index("RAISE"), scale_ups(calls)[0])

    def test_no_raise_when_nothing_was_deleted(self):
        d, calls = drill(self.dir.name)
        d.scaled_down = True
        self.quiet(d.resume_connect)
        self.assertEqual((calls.count("RAISE"), len(scale_ups(calls))), (0, 1))

    def test_the_context_goes_to_the_script_in_a_file_that_is_removed(self):
        d, _ = drill(self.dir.name, context="lab")
        real, rd.chaos.run = rd.chaos.run, lambda args, **kw: " ".join(args)
        self.addCleanup(setattr, rd.chaos, "run", real)
        self.quiet(d.raise_generation)
        cfg = open(os.path.join(self.dir.name, "raise.cfg")).read().strip()
        self.assertTrue(cfg.startswith(self.dir.name))
        self.assertFalse(os.path.exists(cfg))

    def test_only_the_hold_of_the_raise_is_no_fault(self):
        d, _ = drill(self.dir.name)
        log = os.path.join(self.dir.name, "connect.log")
        with open(log, "w") as f:
            f.write('level=warning msg="claim is waiting" reason=generation partition=3\n')
        for raised, ok in ((None, False), (1.0, True)):
            d.raised_at = raised
            self.quiet(d.claims, [log])
            self.assertEqual(d.checks[-1][1], ok)
        with open(log, "a") as f:
            f.write('level=warning msg="claim is waiting" reason=visibility why="an older generation"\n')
        self.quiet(d.claims, [log])
        self.assertFalse(d.checks[-1][1])


if __name__ == "__main__":
    out = io.StringIO()
    result = unittest.TextTestRunner(stream=out).run(unittest.defaultTestLoader.loadTestsFromTestCase(RestoreDrill))
    if not result.wasSuccessful():
        sys.exit("restore_drill_static: FAIL\n" + out.getvalue())
