"""Schema-drift check after Bronze landing (the on-prem stand-in for the Cloud Function).

For each resource it samples the newest non-empty page the extract landed, infers
field -> type, and compares it with the approved reference schema:
  additive  (new field)                 -> auto-approve, bump the reference version, log
  breaking  (field removed or retyped)  -> quarantine files, pause the source, roll the watermark back, alert
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone

from extract.control import make_control

SOURCE = "credit-api"
RESOURCES = ["accounts", "statements", "payments", "financing-plans"]
now = lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- pure logic (unit-tested)
def type_of(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "integer"
    if isinstance(v, float):
        return "number"
    return "string"


def infer_schema(records):
    """field -> set of non-null types seen. A field that is always null is recorded as {'null'}."""
    seen = {}
    for r in records:
        for k, v in r.items():
            seen.setdefault(k, set()).add(type_of(v))
    return {k: (t - {"null"}) or {"null"} for k, t in seen.items()}


def compare(reference, observed):
    """reference: field -> type string. observed: field -> set of types. Returns (additive, removed, retyped)."""
    additive = sorted(f for f in observed if f not in reference)
    removed = sorted(f for f in reference if f not in observed)
    retyped = sorted(f for f in reference if f in observed and observed[f] != {"null"} and observed[f] != {reference[f]})
    return additive, removed, retyped


# ---------------------------------------------------------------- registry (reference schema + drift log)
class Registry:
    def __init__(self, control):
        self.control, self.ph = control, control.ph
        pg = control.ph == "%s"
        self.t_ref = "control.schema_reference" if pg else "schema_reference"
        self.t_log = "control.schema_drift_log" if pg else "schema_drift_log"
        cur = control.con.cursor()
        cur.execute(f"CREATE TABLE IF NOT EXISTS {self.t_ref}(resource TEXT, field TEXT, type TEXT, version INTEGER, approved_at TEXT, PRIMARY KEY(resource, field))")
        cur.execute(f"CREATE TABLE IF NOT EXISTS {self.t_log}(ts TEXT, resource TEXT, kind TEXT, detail TEXT, action TEXT)")
        control.con.commit()

    def _q(self, sql):
        return sql.replace("%s", self.ph)

    def reference(self, resource):
        cur = self.control.con.cursor()
        cur.execute(self._q(f"SELECT field, type, version FROM {self.t_ref} WHERE resource=%s"), (resource,))
        rows = cur.fetchall()
        return {f: t for f, t, _ in rows}, (max(v for _, _, v in rows) if rows else 0)

    def approve(self, resource, fields, version):
        cur = self.control.con.cursor()
        for f, t in fields.items():
            cur.execute(self._q(f"""INSERT INTO {self.t_ref}(resource, field, type, version, approved_at) VALUES(%s,%s,%s,%s,%s)
              ON CONFLICT(resource, field) DO UPDATE SET type=excluded.type, version=excluded.version, approved_at=excluded.approved_at"""),
                        (resource, f, t, version, now()))
        self.control.con.commit()

    def log(self, resource, kind, detail, action):
        cur = self.control.con.cursor()
        cur.execute(self._q(f"INSERT INTO {self.t_log} VALUES(%s,%s,%s,%s,%s)"), (now(), resource, kind, detail, action))
        self.control.con.commit()
        
    def replace(self, resource, fields, version):
        """Make `fields` the whole approved schema (used when a reviewer accepts a removal)."""
        cur = self.control.con.cursor()
        cur.execute(self._q(f"DELETE FROM {self.t_ref} WHERE resource=%s"), (resource,))
        self.control.con.commit()
        self.approve(resource, fields, version)


# ---------------------------------------------------------------- file systems
class HdfsFs:
    def pages(self, root):
        """Newest-first list of page files under root."""
        out = subprocess.run(["hdfs", "dfs", "-ls", "-R", root], capture_output=True, text=True)
        rows = []
        for line in out.stdout.splitlines():
            p = line.split()
            if len(p) >= 8 and p[-1].endswith(".json"):
                rows.append((p[5] + " " + p[6], p[-1]))
        return [path for _, path in sorted(rows, reverse=True)]

    def read(self, path):
        out = subprocess.run(["hdfs", "dfs", "-cat", path], capture_output=True, text=True, check=True).stdout
        for line in out.splitlines():
            if line.startswith("{"):
                _, end = json.JSONDecoder().raw_decode(line)   # stop at the end of the first JSON object
                return line[:end]                               # ignore any log text glued after it
        raise ValueError(f"no JSON found in {path}")

    def move(self, src_dir, dst_dir):
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", dst_dir], check=True, capture_output=True)
        subprocess.run(["hdfs", "dfs", "-mv", src_dir, dst_dir], check=True, capture_output=True)


class LocalFs:
    def pages(self, root):
        found = []
        for d, _, files in os.walk(root):
            for f in files:
                if f.endswith(".json"):
                    p = os.path.join(d, f)
                    found.append((os.path.getmtime(p), p))
        return [p for _, p in sorted(found, reverse=True)]

    def read(self, path):
        return open(path).read()

    def move(self, src_dir, dst_dir):
        os.makedirs(dst_dir, exist_ok=True)
        shutil.move(src_dir, os.path.join(dst_dir, os.path.basename(src_dir)))


def make_fs(root):
    return HdfsFs() if root.startswith(("hdfs://", "/bronze", "/quarantine")) else LocalFs()


# ---------------------------------------------------------------- the check
def newest_nonempty(fs, resource_root, limit=5):
    for path in fs.pages(resource_root)[:limit]:
        env = json.loads(fs.read(path))
        if env["payload"]["data"]:
            return path, env
    return None, None


def check_resource(fs, registry, control, bronze, quarantine, resource):
    path, env = newest_nonempty(fs, f"{bronze}/{resource}")
    if env is None:
        print(f"[{resource}] no data landed, nothing to check")
        return "EMPTY"
    observed = infer_schema(env["payload"]["data"])
    reference, version = registry.reference(resource)
    if not reference:                                           # first time: bootstrap the reference
        registry.approve(resource, {f: sorted(t)[0] for f, t in observed.items()}, 1)
        registry.log(resource, "BOOTSTRAP", f"{len(observed)} fields", "reference v1 created")
        print(f"[{resource}] reference schema created (v1, {len(observed)} fields)")
        return "BOOTSTRAP"
    additive, removed, retyped = compare(reference, observed)
    if removed or retyped:                                      # breaking
        detail = f"removed={removed} retyped={ {f: (reference[f], sorted(observed[f])) for f in retyped} }"
        wm_back = env["_meta"]["watermark_in"]
        batch_dir = os.path.dirname(path)
        fs.move(batch_dir, f"{quarantine}/{resource}/{env['_meta']['batch_run_id']}")
        control.quarantine(SOURCE, resource, wm_back)
        registry.log(resource, "BREAKING", detail, f"quarantined {batch_dir}; watermark rolled back to {wm_back}")
        print(f"[{resource}] BREAKING CHANGE: {detail}\n   -> files quarantined, source paused, watermark back to {wm_back}")
        return "BREAKING"
    if additive:
        new = {f: sorted(observed[f])[0] for f in additive}
        registry.approve(resource, new, version + 1)
        registry.log(resource, "ADDITIVE", f"new fields {additive}", f"auto-approved, reference v{version + 1}")
        print(f"[{resource}] additive change {additive}: auto-approved (reference v{version + 1})")
        return "ADDITIVE"
    print(f"[{resource}] schema unchanged (v{version})")
    return "OK"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", default=os.getenv("BRONZE_ROOT", "/bronze"))
    p.add_argument("--quarantine", default=os.getenv("QUARANTINE_ROOT", "/quarantine"))
    p.add_argument("--control", default=os.getenv("CONTROL_DSN", "/tmp/control.db"))
    p.add_argument("--resources", default=",".join(RESOURCES))
    p.add_argument("--release", help="release a paused resource after its schema was reviewed")
    p.add_argument("--accept", help="accept the observed schema of a quarantined resource as the new reference, then release it")
    a = p.parse_args()
    control = make_control(a.control)
    if a.release:
        control.release(SOURCE, a.release)
        print(f"[{a.release}] released")
        return 0
    if a.accept:
        fs, registry = make_fs(a.quarantine), Registry(control)
        path, env = newest_nonempty(fs, f"{a.quarantine}/{a.accept}")
        if env is None:
            print(f"[{a.accept}] nothing in quarantine to accept")
            return 1
        observed = infer_schema(env["payload"]["data"])
        _, version = registry.reference(a.accept)
        registry.replace(a.accept, {f: sorted(t)[0] for f, t in observed.items()}, version + 1)
        registry.log(a.accept, "ACCEPTED", f"{len(observed)} fields", f"reference v{version + 1}; source released")
        control.release(SOURCE, a.accept)
        print(f"[{a.accept}] accepted new schema (reference v{version + 1}) and released")
        return 0
    fs, registry = make_fs(a.bronze), Registry(control)
    results = {r: check_resource(fs, registry, control, a.bronze, a.quarantine, r) for r in a.resources.split(",")}
    return 2 if "BREAKING" in results.values() else 0           # non-zero exit lets Airflow raise the alert


if __name__ == "__main__":
    sys.exit(main())
