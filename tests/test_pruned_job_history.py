"""End-to-end test for pruned run-history snapshots stored in fg.jobs.{tlane, trun, tvar}."""

from __future__ import annotations

import textwrap
from pathlib import Path

import fieldgraph as fg


def test_pruned_job_history_stored_in_fg_jobs_and_replays_with_zero_worker_calls(tmp_path: Path) -> None:
    store = tmp_path / "store"
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    counter = tmp_path / "calls.txt"

    (src_dir / "ops.py").write_text(
        textwrap.dedent(f"""\
        from pathlib import Path

        def upper_text(text: str) -> str:
            with Path({str(counter)!r}).open("a") as f:
                f.write("call\\n")
            return text.upper()

        def dead_lower(text: str) -> str:
            return text.lower()
        """)
    )

    (src_dir / "pipeline.tlane").write_text(
        textwrap.dedent("""\
        namespace demo
        from python("./ops.py") import upper_text, dead_lower

        let unused_root $= {
            id: str
            junk: str
        } = [
            { id: "0", junk: "drop me" }
        ]

        let docs $= {
            id: str
            text: str
        } = [
            { id: "1", text: "alpha" },
            { id: "2", text: "beta" }
        ]

        let out $= {
            from docs
            up $= upper_text(docs.text)
            unused_col $= dead_lower(docs.text)
        }
        """)
    )

    trun_path = src_dir / "pipeline.trun"
    trun_path.write_text(
        textwrap.dedent(f"""\
        project("hist", store = "{store}")
        import "./pipeline.tlane"

        tune upper_text(batch = 2)
        tune dead_lower(batch = 4)
        worker w_main(ops = [upper_text], cpu = 1)
        worker w_dead(ops = [dead_lower], cpu = 1)

        run only_up(out.up)
        """)
    )

    p = fg.project("hist", store=str(store))
    job = p.run_lane(str(trun_path), target="only_up")
    job.wait()
    assert counter.read_text().splitlines() == ["call", "call"]

    rows = p.sql(None, "SELECT id, tlane, trun, tvar FROM fg.jobs ORDER BY submitted").to_pylist()
    assert len(rows) == 1
    row = rows[0]
    assert row["id"] == job.id
    tlane_sql = row["tlane"]
    trun_sql = row["trun"]
    tvar_sql = row["tvar"]
    assert isinstance(tlane_sql, str) and isinstance(trun_sql, str)
    assert tvar_sql is None

    # Verify pruning removed dead items from the stored snapshot.
    assert "namespace demo" in tlane_sql
    assert "upper_text" in tlane_sql
    assert "dead_lower" not in tlane_sql
    assert "unused_root" not in tlane_sql
    assert "unused_col" not in tlane_sql
    assert "tune upper_text" in trun_sql
    assert "tune dead_lower" not in trun_sql
    assert "worker w_main" in trun_sql
    assert "worker w_dead" not in trun_sql

    # Write stored snapshot to a completely separate folder, strict-check it, and re-run it:
    # must achieve 0 new Python worker calls (100% Value-Edge cache reuse!).
    replay_dir = tmp_path / "replay"
    replay_dir.mkdir()
    (replay_dir / "pipeline.tlane").write_text(tlane_sql)
    replay_trun = replay_dir / "pipeline.trun"
    replay_trun.write_text(trun_sql)

    chk = p.check_lane(str(replay_trun), strict=True)
    assert chk["ok"], f"emitted snapshot failed strict check: {chk}"

    calls_before = len(counter.read_text().splitlines())
    job2 = p.run_lane(str(replay_trun), target="only_up")
    job2.wait()
    calls_after = len(counter.read_text().splitlines())
    assert calls_after == calls_before, (
        f"replaying stored pruned snapshot should hit cache with 0 worker calls "
        f"(before={calls_before}, after={calls_after})"
    )
