"""Weights from the checkpoints table that metrics-viewer shows.

A checkpoint is one row of the Fieldgraph table `mv_checkpoints` (metrics-viewer's
`telemetry/README.md`): `_id`, `run_id`, `name`, `step`, `created_ms`, `ancestor_id`,
`size_bytes`, `format` and `blob`, one file stored by hash. `spec["checkpoint"]` names a row:

    {"project": "tts", "store": "/data/store", "id": "run-a-step-1000"}   # or "cluster": "fg://host:port"

A row holds one file, so an adapter loads it in place of its one weights file; every other
file comes from the published revision.
"""

import json
from functools import cache


def checkpoint_file(spec):
    """The local file of the checkpoint row a spec names; None when it names none."""
    row = spec.get("checkpoint")
    return None if row is None else _fetch(json.dumps(row, sort_keys=True))


@cache
def _fetch(row):
    import fieldgraph as fg

    row = json.loads(row)
    project = fg.project(row["project"], store=row.get("store"), cluster=row.get("cluster"))
    record = str(row["id"]).replace("'", "''")
    blobs = project.sql(f"SELECT blob FROM mv_checkpoints WHERE _id = '{record}'").to_pylist()
    if len(blobs) != 1:
        raise LookupError(f"mv_checkpoints holds {len(blobs)} rows with id {row['id']!r}")
    return project.get(blobs[0]["blob"])
