"""C: expansion, reduction and fan-in at 200 ms: 1->N with @key (N = 0/1, 10, 10k), fan-in of
10k x 1 KiB rows into `group all`, a keyed cogroup and @batch=N windows with a short tail."""

from .base import Point, add
from .common import flow

LEAF = '''from ops._types import Item


def explode(x: int, n: int, salt: int) -> list[Item]:
    return [Item(pos=j, v=x * n + j + salt) for j in range(n)]


def keep_odd(x: int, salt: int) -> list[int]:
    return [x + salt] if (x + salt) % 2 else []


def total(values: list[bytes], salt: int) -> int:
    return sum(sum(v[:8]) for v in values) + len(values) * salt


def reconcile(a: list[int], b: list[int], salt: int) -> int:
    return sum(a) - sum(b) + salt


def window(xs: list[int], salt: int) -> int:
    return sum(xs) + salt
'''

HEAD = ('type Item { pos: int, v: int }\nfrom "ops/gen.py" import numbers, facts, payloads\n'
        'from "ops/leaf.py" import explode, keep_odd, total, reconcile, window\n')


def race(id, title, body, columns, job, setup, seeds=("input",), **extra):
    extra.setdefault("input_rows", setup[1].get("rows"))
    return Point(id=id, family="C", title=title, files=flow(HEAD + body, {"ops/leaf.py": LEAF}),
                 seeds=[f"flow.tlane:{s}" for s in seeds], target="flow.tlane:out", table="flow.tlane:out",
                 columns=columns, py_setup=("c",) + setup, py_job=("c",) + job, **extra)


add(
    race("C1", "1->10 expansion with @key over 10k rows",
         'store let input = numbers(10000)\nlet out = explode(input.value, n = 10, salt = {salt}, @key="pos")\n',
         {"v": "num", "pos": "num"}, ("explode", {"n": 10}), ("numbers", {"rows": 10000})),
    race("C2", "1->0/1 expansion (filter) over 100k rows",
         "store let input = numbers(100000)\nlet out = keep_odd(input.value, salt = {salt})\n",
         {"value": "num"}, ("keep_odd", {}), ("numbers", {"rows": 100000})),
    race("C3", "1->10k expansion with @key from 10 rows",
         'store let input = numbers(10)\nlet out = explode(input.value, n = 10000, salt = {salt}, @key="pos")\n',
         {"v": "num", "pos": "num"}, ("explode", {"n": 10000}), ("numbers", {"rows": 10})),
    race("C4", "fan-in of 10k x 1 KiB rows into group all",
         "store let input = payloads(10000, 1024)\nlet out = total(input.value, salt = {salt} group all)\n",
         {"value": "num"}, ("total", {}), ("payloads", {"rows": 10000, "size": 1024})),
    race("C5", "keyed cogroup of 100k and 10k rows over 1,000 keys",
         "store let input = facts(100000, 1000)\nstore let other = facts(10000, 1000)\n"
         "let out = reconcile(input.v, other.v, salt = {salt} cogroup by input.k == other.k)\n",
         {"value": "num"}, ("reconcile", {}), ("facts2", {}), seeds=("input", "other"),
         input_rows=110_000),
    race("C6", "@batch=100 windows over 10,001 rows (short tail)",
         "store let input = numbers(10001)\nlet out = window(input.value, salt = {salt}, @batch=100)\n",
         {"value": "num"}, ("window", {"size": 100}), ("numbers", {"rows": 10001})),
)
