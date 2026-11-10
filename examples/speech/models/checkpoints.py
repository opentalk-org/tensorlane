"""Weights from the checkpoints table that metrics-viewer shows.

A checkpoint is one row of the Fieldgraph table `mv_checkpoints` (metrics-viewer's
`telemetry/README.md`): `_id`, `run_id`, `name`, `step`, `created_ms`, `ancestor_id`,
`size_bytes`, `format` and `blob`, one file stored by hash. The benchmark joins each take to
its row (`run_benchmark(..., checkpoints={<row id>: Checkpoint()})`), Fieldgraph hands the
synthesis op that row's file, and it reaches the adapter as `spec["checkpoint"]`.

A row holds one file, so an adapter loads it in place of its one weights file; every other
file comes from the published revision.
"""


def checkpoint_file(spec):
    """The local file of the take's checkpoint row; None when the take names none."""
    return spec.get("checkpoint")
