"""Stores other than a local directory (docs/tests.md MVP 2, `test_stores.py`)."""

import os
import re
from pathlib import Path

from conftest import run_script

CONFORMANCE = Path(__file__).resolve().parent.parent / "docs/contract/conformance.md"


def test_s3_store_round_trips_the_conformance_example(s3, tmp_path):
    example = re.search(r"```python\n(.*?)```", CONFORMANCE.read_text(), re.DOTALL).group(1)
    assert "store=store" in example
    example = example.replace("store=store", f"store={s3.bucket('fg-stores') + '/example'!r}")
    run_script(example, tmp_path / "example", env=dict(os.environ))
