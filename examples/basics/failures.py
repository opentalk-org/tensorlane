"""Failures stay failures: a row that raises is retried, recorded in fg.errors and left out
of the cache while the others commit; a fix recomputes only the rows it selects."""

import tempfile
from pathlib import Path

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

HERE = Path(__file__).resolve().parent
TRUN_PATH = str(HERE / "failures.trun")


def half(x: int) -> float:
    """Half of x; x = 3 is bad input."""
    if x == 3:
        raise ValueError(f"bad x: {x}")
    return x / 2


def half_fixed(x: int) -> float:
    """Half of x."""
    return x / 2


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_ex_failures_") as tmp:
        p = fg.project("examples", store=str(Path(tmp) / "store"))
        p.replace(_LANE, "examples.failures.numbers", [{"id": str(x), "x": x} for x in range(6)])

        job = p.run_lane(TRUN_PATH, target="compute").wait()
        assert job.status == "partial", job.status
        errs = p.sql(
            _LANE, "SELECT _id, error_type, message FROM fg.errors WHERE job = $1", [job.id]
        ).to_pylist()
        assert len(errs) == 1 and errs[0]["_id"] == "3", errs
        print(errs)

        fixed_tlane = Path(tmp) / "failures_fixed.tlane"
        fixed_tlane.write_text(
            "namespace failures\n"
            f'from python("{HERE / "failures.py"}") import (half_fixed as half)\n'
            "type Number { id: str\n x: int }\n"
            "let numbers $~= Number { half $= half(numbers.x) }\n"
            "let bad_numbers = sql`SELECT _id FROM ${numbers} WHERE x = 3`\n"
        )
        fixed_trun = Path(tmp) / "failures_fixed.trun"
        fixed_trun.write_text(
            f"import {fixed_tlane}\n"
            'project("examples")\n'
            "tune half(retries = 1)\n"
            "run fix_bad(numbers.half, keep = [half], refresh = { half = bad_numbers })\n"
        )

        job = p.run_lane(str(fixed_trun), target="fix_bad", keep=["half"]).wait()
        assert job.status == "succeeded", job.status
        done = p.sql(
            _LANE, "SELECT sum(rows_in) AS rows FROM fg.calls WHERE job = $1 AND op = 'half'", [job.id]
        ).to_pylist()
        rows = p.sql(
            str(fixed_trun), "SELECT x, half FROM examples.failures.numbers ORDER BY _pos"
        ).to_pylist()
        assert done == [{"rows": 1}], done
        assert [r["half"] for r in rows] == [x / 2 for x in range(6)], rows
        print("recomputed", done, rows)


if __name__ == "__main__":
    main()
