"""The point model: one workload at one grid point, with a Tensorlane side and a Python side.

A point declares its files, seed targets, timed target and fingerprint for Tensorlane, the jobs
for the Python baseline, the network profile, request budgets and pair limits. Trial `i` of both
contenders uses the same salt, so their outputs are comparable and every cold trial computes
new values (equal values may legitimately never be uploaded again)."""

from dataclasses import dataclass, field

MIB = 1 << 20


@dataclass
class Point:
    id: str
    family: str
    title: str
    profile: str = "200ms"
    # Tensorlane side
    files: object = None  # callable(salt) -> {path: text}
    seeds: list[str] = field(default_factory=list)
    deps: bool = True  # third-party worker imports (numpy, pyarrow) from prepare.py's lock
    target: str = ""
    table: str = ""  # SQL name of the fingerprinted output
    columns: dict = field(default_factory=dict)  # fingerprint spec
    mode: str = "cold"  # cold: new salt per trial; warm: unchanged; client: cold client read
    query: str = ""  # client mode: the timed SQL read
    # Python side
    py_setup: tuple | None = None  # (module, name, params) run once
    py_job: tuple | None = None  # (module, name, params); params get "salt"
    guarantees_job: tuple | None = None  # equivalent-guarantees script, reported only
    # Acceptance
    budget: dict | None = None  # max requests by method per tl trial; other methods must be 0
    budget_source: str = ""  # where the documented budget comes from
    rtt_pair: str = ""  # id of the same point at 0 ms, for added RTTs
    payload_bytes: int = 0  # bytes moved per trial, for goodput
    input_rows: int | None = None  # rows consumed per trial, for rows/s (output rows when unset)
    floor: dict | None = None  # floor client parameters for the goodput bar
    series: str = ""  # memory-flatness series name; points in a series vary only size
    min_pairs: int = 6
    max_pairs: int = 10
    unsupported: str = ""  # product gap: reported, never silently skipped
    deployment: str = "local"
    tune: dict = field(default_factory=dict)  # extra knobs a point's hooks read
    hook: object = None  # callable(lab, point, trial) run before each tl trial (untimed)
    py_hook: object = None  # callable(lab, point, trial) run before each py trial (untimed)
    action: object = None  # callable(lab, point, salt) -> (result, wall): the timed tl action instead of run
    check: object = None  # callable(records, row) -> [failure]: assertions on one tl trial's raw requests


REGISTRY: dict[str, Point] = {}


def add(*points: Point) -> None:
    for p in points:
        if p.id in REGISTRY:
            raise ValueError(f"duplicate point {p.id}")
        REGISTRY[p.id] = p
