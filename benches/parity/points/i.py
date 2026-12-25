"""I: external inputs read straight from object storage. Tensorlane reads a Parquet file over
HTTP from the stub (an authorized loopback origin) while the script reads the same object. A
warm rerun with an unchanged file must not re-read more than its version check."""

from .base import Point, add
from .common import flow

LEAF = '''def shift(x: int, salt: int) -> int:
    return x + salt
'''

URL = "{stub}/pybench/i/input.parquet"
BODY = (f'from "ops/leaf.py" import shift\nlet input: Fact = parquet("{URL}")\n'
        "let out = shift(input.v, salt = {salt})\n")
COMMON = dict(family="I", files=flow(BODY, {"ops/leaf.py": LEAF}), deps=False, target="flow.tlane:out",
              table="flow.tlane:out", columns={"value": "num"}, py_setup=("i", "setup", {"rows": 1_000_000}),
              py_job=("i", "shift", {}))

add(
    Point(id="I1", title="external Parquet (1M rows) over HTTP, map", seeds=["flow.tlane:out"], **COMMON),
    Point(id="I2", title="external Parquet unchanged: warm rerun checks the version only", mode="warm",
          seeds=["flow.tlane:out"], budget={"HEAD": 1},
          budget_source="docs/requirements.md:112,143: one version check per external input, footers "
                        "refreshed only on version change (no GET while unchanged)", **COMMON),
    Point(id="I3", family="I", title="signed r2:// external input",
          unsupported="product gap: external inputs accept https, s3 (public AWS), hf and loopback http only; "
                      "signed r2:// fails at run time (tl-storage external.rs endpoint())"),
)
