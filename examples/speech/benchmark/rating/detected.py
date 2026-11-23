"""Writes the checks the benchmark fails each take of the rating page on, which the page marks by default.

`python -m examples.speech.benchmark.rating.detected SITE` (with `FG_CLUSTER`, `FG_TOKEN`, `FG_CA`) reads
`stage_checks` and writes `SITE/rating/detected.json`: for every take of the page's pair files
(`SITE/rating/takes/`) that fails a check, the checks it fails.
"""

import json
import os
import sys
from pathlib import Path


def detected(rows, takes):
    out = {}
    for r in rows:
        if r["take"] in takes:
            out.setdefault(r["take"], []).append(r["failure"])
    return {take: sorted(checks) for take, checks in sorted(out.items())}


if __name__ == "__main__":
    import fieldgraph as fg

    project = fg.project(os.environ.get("FG_PROJECT", "tts-benchmark"), cluster=os.environ["FG_CLUSTER"])
    rating = Path(sys.argv[1]) / "rating"
    takes = {t["id"] for f in (rating / "takes").glob("*.json") for t in json.loads(f.read_text())["takes"]}
    rows = project.sql("SELECT take, failure FROM stage_checks WHERE verdict = -1").to_pylist()
    out = detected(rows, takes)
    (rating / "detected.json").write_text(json.dumps(out, separators=(",", ":")))
    print(f"{len(out)} of {len(takes)} takes fail a check")
