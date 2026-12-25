"""B: tables. Map, vectorized map, column projection, stored chains, SQL operators, the streamed
small `tl sql` read and the Rust worker, each over a seeded stored table at 200 ms. Budgets come
from docs/requirements.md "Local case" table where it names the case; elsewhere the measured
request counts are recorded as the baseline."""

from .base import Point, add
from .common import flow

ROWS = 1_000_000
KEYS = 1000

# About 10 µs per row of pure Python: a fixed integer recurrence.
LEAF = '''import numpy as np

ROUNDS = 64


def work(x: int, salt: int) -> int:
    h = x + salt
    for _ in range(ROUNDS):
        h = (h * 1103515245 + 12345) & 0xFFFFFFFF
    return h


def work_v(xs: list[int], salt: int) -> list[int]:
    h = np.asarray(xs, dtype=np.uint64) + np.uint64(salt)
    for _ in range(ROUNDS):
        h = (h * np.uint64(1103515245) + np.uint64(12345)) & np.uint64(0xFFFFFFFF)
    return h.astype(np.int64).tolist()


def shift(x: int, salt: int) -> int:
    return x + salt
'''

RUST = '''pub fn work(x: i64, salt: i64) -> i64 {
    let mut h = (x + salt) as u64;
    for _ in 0..64 {
        h = (h.wrapping_mul(1103515245).wrapping_add(12345)) & 0xFFFF_FFFF;
    }
    h as i64
}
'''

OPS = {"ops/leaf.py": LEAF}
HEAD = 'from "ops/gen.py" import numbers, facts, wide\nfrom "ops/leaf.py" import work, work_v, shift\n'
NUM = {"value": "num"}


def race(id, title, template, columns, job, setup=("numbers", {}), modules=OPS, seeds=("input",), **extra):
    name, params = setup
    extra.setdefault("input_rows", params.get("rows", ROWS))
    return Point(id=id, family="B", title=title, files=flow(template, modules),
                 seeds=[f"flow.tlane:{s}" for s in seeds], target="flow.tlane:out", table="flow.tlane:out",
                 columns=columns, py_setup=("b", name, {"rows": ROWS, "keys": KEYS, **params}),
                 py_job=("b",) + job, **extra)


def chain(depth: int) -> str:
    lines = [f"store let s1 = shift(input.value, salt = {{salt}})"]
    lines += [f"store let s{i} = shift(s{i - 1}.value, salt = 1)" for i in range(2, depth)]
    lines.append(f"let out = shift(s{depth - 1}.value, salt = 1)")
    return "\n".join(lines) + "\n"


def sql(query: str) -> str:
    return HEAD + f"store let input = facts({ROWS}, {KEYS})\nlet out = sql`{query}`\n"


add(
    race("B1", "map 1M rows at ~10 us/row (Python worker)",
         HEAD + f"store let input = numbers({ROWS})\nlet out = work(input.value, salt = {{salt}})\ntune * {{ replicas = 4 }}\n",
         NUM, ("work", {}), min_pairs=4, max_pairs=8),
    race("B2", "same map vectorized with @batch<=4096",
         HEAD + f"store let input = numbers({ROWS})\nlet out = work_v(input.value, salt = {{salt}}, @batch<=4096)\n",
         NUM, ("work_v", {})),
    race("B3", "1 of 50 columns at 1M rows",
         HEAD + f"store let input = wide({ROWS})\nlet out = shift(input.c7, salt = {{salt}})\n",
         NUM, ("project", {}), setup=("wide", {}), min_pairs=4, max_pairs=8),
    race("B4", "stored chain depth 3 (persist per stage)",
         HEAD + f"store let input = numbers(100000)\n" + chain(3), NUM, ("chain", {"depth": 3, "rows": 100000}), setup=("numbers", {"rows": 100000})),
    race("B5", "stored chain depth 10 (persist per stage)",
         HEAD + f"store let input = numbers(100000)\n" + chain(10), NUM, ("chain", {"depth": 10, "rows": 100000}), setup=("numbers", {"rows": 100000})),
    race("B6", "SQL GROUP BY over 1M rows, 1,000 keys",
         sql("SELECT k, COUNT(*) AS n, SUM(v + {salt}) AS s FROM ${input} GROUP BY k"),
         {"n": "num", "s": "num", "k": "num"}, ("group", {}), setup=("facts", {})),
    race("B7", "SQL broadcast join 1M x 1,000-row dimension",
         HEAD + f"store let input = facts({ROWS}, {KEYS})\nstore let dim = facts({KEYS}, {KEYS})\n"
         "let out = sql`SELECT f.k, f.v + d.v + {salt} AS s FROM ${input} f JOIN ${dim} d ON f.k = d.k`\n",
         {"s": "num", "k": "num"}, ("join", {}), setup=("facts", {}), seeds=("input", "dim")),
    race("B8", "SQL ORDER BY ... LIMIT 10 over 1M rows",
         sql("SELECT v + {salt} AS v FROM ${input} ORDER BY v DESC LIMIT 10"), {"v": "num"}, ("top", {}),
         setup=("facts", {})),
    race("B9", "SQL COUNT(DISTINCT) over 1M rows (two-stage)",
         sql("SELECT k % 7 AS g, COUNT(DISTINCT v + {salt}) AS d FROM ${input} GROUP BY k % 7"),
         {"g": "num", "d": "num"}, ("distinct", {}), setup=("facts", {})),
    Point(id="B10", family="B", title="streamed small `tl sql` read by a cold client",
          files=flow(HEAD + "store let out = numbers(1000)\n", OPS), seeds=["flow.tlane:out"], mode="client",
          query='SELECT value FROM "flow.tlane:out"', py_setup=("b", "numbers", {"rows": 1000, "keys": 1}),
          py_job=("b", "read", {}), budget={"GET": 2}, budget_source="docs/requirements.md:254 sql.small"),
    race("B11", "map 1M rows in the Rust worker",
         'from "ops/gen.py" import numbers\nfrom "src/lib.rs" import work\n'
         f"store let input = numbers({ROWS})\nlet out = work(input.value, salt = {{salt}})\n",
         NUM, ("work_v", {}),
         modules={**OPS, "src/lib.rs": RUST, "tl.toml": '[project]\nbranch = "main"\n\n[rust]\n',
                  "Cargo.toml": "[package]\nname = 'bench'\nversion = '0.1.0'\nedition = '2024'\n"}),
)
