"""Print one sample record from the newest non-empty Bronze page of each resource."""
import json

from quality.schema_drift import HdfsFs, newest_nonempty, RESOURCES

fs = HdfsFs()
for r in RESOURCES:
    path, env = newest_nonempty(fs, f"/bronze/{r}", limit=200)
    print(f"== {r}")
    if env is None:
        print("(no data found)")
        continue
    print(json.dumps(env["payload"]["data"][0], indent=1))
