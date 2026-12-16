"""Backup docs and the lab S3 manifest (H5). The CronJob render itself is checked in assert_clickhouse.py.

- deploy/helm/examples/lab/seaweedfs-s3.yaml: the S3 store image is pinned to a version tag (not latest /
  untagged) and the Service and port match the endpoint its header tells to use as backup.s3Endpoint.
- The restore-verification recipe found on the k3s lab (docs/benchmarks/k8s-backup.md) stays documented in
  both the README "Backups" section and the comment of templates/clickhouse/backup.yaml: RESTORE ... AS
  into a scratch database needs its own Keeper path and allow_different_table_def=1, otherwise the
  restore fails (REPLICA_ALREADY_EXISTS / CANNOT_RESTORE_TABLE), and the scratch database is dropped SYNC.
"""
import re

import lib

t = lib.Checks()
lab = lib.repo_file("deploy/helm/examples/lab/seaweedfs-s3.yaml").decode()
readme = lib.repo_file("deploy/helm/README.md").decode()
tpl = lib.repo_file("deploy/helm/sanzu/templates/clickhouse/backup.yaml").decode()

imgs = re.findall(r"^\s*image:\s*(\S+)", lab, re.M)
t.ok(imgs, "lab manifest: no image")
for i in imgs:
    t.ok(re.fullmatch(r"[\w./-]+:\d+(\.\d+)+", i), f"lab manifest: image {i} is not pinned to a version tag")

m = re.search(r"backup\.s3Endpoint:\s*http://(\S+?)\.(\S+?)\.svc:(\d+)/(\S+?)/", lab)
if t.ok(m, "lab manifest header: backup.s3Endpoint not documented"):
    svc, ns, port, bucket = m.groups()
    t.ok(re.search(rf"kind: Service\nmetadata: \{{name: {svc}, namespace: {ns}\}}", lab), f"lab manifest: no Service {svc}.{ns}")
    t.ok(re.search(rf"name: s3, port: {port},", lab), f"lab manifest: Service has no port {port}")

for what, text in (("README Backups", readme[readme.index("## Backups (PRD S10)"):readme.index("## Monitoring hooks")]),
                   ("templates/clickhouse/backup.yaml", tpl)):
    t.ok("allow_different_table_def" in text, f"{what}: scratch restore must document allow_different_table_def=1")
    t.ok("scratch" in text, f"{what}: scratch-database restore not documented")
# A backup from before an upgrade has another table definition. Without the setting RESTORE refuses it, after the TRUNCATEs.
for f in ("deploy/helm/README.md", "pubhtml/architecture/kubernetes.html", "tests/k8s/restore_drill.py"):
    stmts = re.findall(r"RESTORE TABLE sanzu\.flows_5m_local.*?FROM S3\(sanzu_backup, [^)]*\)([^\n]*)", lib.repo_file(f).decode(), re.S)
    t.ok(stmts and all("SETTINGS allow_different_table_def=1" in x for x in stmts), f"{f}: a RESTORE without allow_different_table_def=1")
t.ok("DROP DATABASE scratch_restore ON CLUSTER" in readme and "SYNC" in readme[readme.index("DROP DATABASE scratch_restore"):][:90],
     "README Backups: scratch cleanup (DROP DATABASE ... ON CLUSTER ... SYNC) not documented")
t.done()
