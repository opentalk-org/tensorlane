"""Fresh-catalog and plain Python oracles for multirow projected cache predicates."""
import os
import shutil
import subprocess

import tensorlane as tl
from sdk_project import finish, kill_isolated_host, pipeline, repo


def test_projected_predicate_clean_history(repo):
    name = "flow.tlane:chosen"
    out = f'"{name}"'
    allowed = '"flow.tlane:allowed"'
    blank = '"flow.tlane:blank"'
    read = f"SELECT _id, _pos, code, stamp FROM {out} ORDER BY _pos"
    inputs = [0, 1, 2, 2, 3, 5, 6, 6]
    lookup = [2, None, 2, 5]

    def source(root, refresh):
        ops = root / "ops"
        ops.mkdir(exist_ok=True)
        (ops / "leaf.py").write_text(f"""
from ._types import Item

def split(x: int, revision:int) -> list[Item]:
    change = {1 if refresh else 'revision'}
    return [
        Item(code=None if x == 3 else x, stamp=change*1000 + x*10 + i, dropped=-1)
        for i in range((x + change) % 4)
    ]
""")
        pipeline(root, """
from "ops/leaf.py" import split
type Item { code:int?, dropped:int, stamp:int }
external rows: { key id:int, x:int, revision:int }
external flags: { key id:int, flag:int? }
let allowed = flags pick { flag }
let blank: int = []
let children = split(rows.x, rows.revision)
let chosen = children pick { stamp, code }
""")

    def initialize(root, changed):
        source(root, False)
        tl.connect(root).table("flow.tlane:rows").append([
            dict(id=i, x=x, revision=int(i in changed)) for i, x in enumerate(inputs)
        ])
        tl.connect(root).table("flow.tlane:flags").append([
            dict(id=i, flag=x) for i, x in enumerate(lookup)
        ])
        db = tl.connect(root)
        return db, finish(db.run([f"flow.tlane:{table}" for table in ("chosen", "blank", "allowed")]))

    def model(changed):
        return [
            (i, None if x == 3 else x, (1000 if i in changed else 0) + x * 10 + k)
            for i, x in enumerate(inputs)
            for k in range((x + int(i in changed)) % 4)
        ]

    def check(db, changed):
        rows = db.sql(read).all()
        assert [r["_pos"] for r in rows] == list(range(len(rows)))
        assert len({r["_id"] for r in rows}) == len(rows)
        assert [(r["code"], r["stamp"]) for r in rows] == [
            (c, y) for _, c, y in model(changed)
        ]
        return rows

    db, seed = initialize(repo, set())
    original = check(db, set())
    kill_isolated_host(repo)
    source(repo, True)

    def member(value, options):
        if not options:
            return False
        if value is None:
            return None
        if value in options:
            return True
        return None if None in options else False

    nonnull = [v for v in lookup if v is not None]
    rules = [
        (f"code IN (SELECT flag FROM {allowed})", lambda x: member(x, lookup) is True),
        (f"code NOT IN (SELECT flag FROM {allowed})", lambda x: member(x, lookup) is False),
        (f"code NOT IN (SELECT flag FROM {allowed} WHERE flag IS NOT NULL)", lambda x: member(x, nonnull) is False),
        (f"(code IN (SELECT flag FROM {allowed})) IS NULL", lambda x: member(x, lookup) is None),
        (f"EXISTS (SELECT 1 FROM {allowed} a WHERE a.flag = {out}.code)", lambda x: x in nonnull),
        (f"code = (SELECT max(flag) FROM {allowed})", lambda x: x == max(nonnull)),
        (f"code = (SELECT value FROM {blank})", lambda x: False),
        (f"code NOT IN (SELECT value FROM {blank})", lambda x: member(x, []) is False),
        (f"code IN (SELECT * FROM {blank})", lambda x: member(x, []) is True),
        (f"code IN (SELECT a.* FROM {allowed} AS a)", lambda x: member(x, lookup) is True),
        (f"code IN (WITH picked AS (SELECT flag FROM {allowed}) SELECT flag FROM picked)", lambda x: x in nonnull),
    ]
    for index, (expr, matches) in enumerate(rules):
        selected = {i for i, code, _ in model(set()) if matches(code)}
        expected = sum(1 for i, _, _ in model(selected) if i in selected)
        clean = repo.parent / f"fresh_{index}"
        subprocess.run(["git", "init", "-q", clean], check=True)
        subprocess.run([os.environ["TL_BIN"], "init"], cwd=clean, check=True)
        # Root identity lives in tl.lock (docs/cli.md): the clean history is
        # the same project, so it keeps the same external root IDs.
        shutil.copy(repo / "tl.lock", clean / "tl.lock")
        full, event = initialize(clean, selected)
        reference = check(full, selected)
        assert event["completed_rows"] == len(reference)
        kill_isolated_host(clean)
        opts = dict(cache=f"KEEP {name}; REFRESH {name} WHERE {expr}", from_=seed["commit"])
        preview = db.plan(name, **opts)
        result = finish(db.run(name, plan=preview["plan_hash"], **opts))
        assert result["completed_rows"] == expected, (expr, result["completed_rows"], expected)
        assert check(db, selected) == reference, expr
        assert finish(db.run(name))["leases"] == 0
        assert finish(db.run(name, cache="UNREFRESH *"))["completed_rows"] == 0
        assert check(db, set()) == original
    kill_isolated_host(repo)
