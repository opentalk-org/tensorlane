"""TDD integration tests for the Browser Run IDE Cache Manager & Dollar-Priced GC API."""

from __future__ import annotations

import json
import sys
import textwrap
import threading
import urllib.error
import urllib.request
from pathlib import Path

import fieldgraph as fg

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import run_ide


def _post_json(url: str, body: dict, content_type: str = "application/json") -> tuple[int, dict]:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": content_type},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def test_ide_cache_summary_simulate_pin_unpin_drop_and_csrf(tmp_path: Path) -> None:
    """End-to-end test of /api/cache/{summary,simulate,pin,unpin,drop,gc} with real store."""
    store = tmp_path / "store"
    mod = tmp_path / "ops_cache.py"
    mod.write_text("def double_x(x: int) -> int:\n    return x * 2\n", encoding="utf-8")
    (tmp_path / "pipe.tlane").write_text(
        textwrap.dedent(f"""\
        from python("{mod}") import double_x
        let src $= {{
            id: str
            x: int
        }} = [
            {{ id: "1", x: 10 }},
            {{ id: "2", x: 20 }}
        ]
        let out $= {{
            from src
            y $= double_x(src.x)
        }}
        """),
        encoding="utf-8",
    )
    trun = tmp_path / "pipe.trun"
    trun.write_text(
        f'project("ide_cache_demo", store = "{store}")\nimport "./pipe.tlane"\nrun main(out.y)\n',
        encoding="utf-8",
    )
    p = fg.project("ide_cache_demo", store=str(store))
    job = p.run_lane(str(trun), target="main")
    job.wait()
    assert job.status == "succeeded"

    srv = run_ide.RunIdeServer(("127.0.0.1", 0), p, store_label=str(store), project_name="ide_cache_demo")
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert "FG_CACHE" in urllib.request.urlopen(f"{base}/assets/cache.js").read().decode("utf-8")

        # 1. Summary with dollar metrics
        summ = json.loads(urllib.request.urlopen(f"{base}/api/cache/summary").read())
        assert summ["total_bytes"] > 0
        assert "total_storage_usd_mo" in summ and "protected_recompute_usd" in summ
        edge_items = [it for it in summ["items"] if it["kind"] == "edge"]
        assert len(edge_items) >= 1
        first_edge = edge_items[0]
        assert "breakeven_days" in first_edge and "keep_ratio" in first_edge

        # 2. Simulate R2 ($0.015) vs NVMe ($0.10) pricing
        code, sim_r2 = _post_json(
            f"{base}/api/cache/simulate",
            {"mode": "budget", "max_gb": 0.0, "pricing": {"storage_usd_per_gb_month": 0.015}},
        )
        assert code == 200 and sim_r2["freed_bytes"] >= first_edge["bytes"]
        code, sim_nvme = _post_json(
            f"{base}/api/cache/simulate",
            {"mode": "budget", "max_gb": 0.0, "pricing": {"storage_usd_per_gb_month": 0.10}},
        )
        assert code == 200 and sim_nvme["freed_usd_mo"] > sim_r2["freed_usd_mo"] * 5.0

        # 3. Pin & Unpin edge + job
        pin_key = first_edge["key"]
        code, _ = _post_json(f"{base}/api/cache/pin", {"kind": "edge", "key": pin_key, "label": "out.y"})
        assert code == 200
        summ2 = json.loads(urllib.request.urlopen(f"{base}/api/cache/summary").read())
        pinned_item = next(it for it in summ2["items"] if it["key"] == pin_key)
        assert pinned_item["status"] == "pinned"

        # Protected edge cannot be dropped without force
        code, drop_prot = _post_json(
            f"{base}/api/cache/drop", {"target": pin_key, "dry_run": False, "force": False}
        )
        assert code == 200 and len(drop_prot["protected_skipped"]) == 1

        # Unpin edge, then dry_run drop -> real drop
        code, _ = _post_json(f"{base}/api/cache/unpin", {"kind": "edge", "key": pin_key})
        assert code == 200
        code, drop_dry = _post_json(
            f"{base}/api/cache/drop", {"target": pin_key, "dry_run": True, "force": False}
        )
        assert code == 200 and drop_dry["bytes_freed"] > 0
        code, drop_real = _post_json(
            f"{base}/api/cache/drop", {"target": pin_key, "dry_run": False, "force": False}
        )
        assert code == 200 and drop_real["bytes_freed"] == drop_dry["bytes_freed"]

        # Job pin/unpin + history preserved after drop
        code, _ = _post_json(f"{base}/api/cache/pin", {"kind": "job", "key": job.id})
        assert code == 200
        code, _ = _post_json(f"{base}/api/cache/unpin", {"kind": "job", "key": job.id})
        assert code == 200
        jobs = json.loads(urllib.request.urlopen(f"{base}/api/jobs").read())["jobs"]
        assert len(jobs) == 1 and jobs[0]["id"] == job.id and jobs[0]["tlane"]

        # 4. CSRF guard on cache POST endpoints
        for ep in ("/api/cache/pin", "/api/cache/drop", "/api/cache/gc"):
            code, _ = _post_json(f"{base}{ep}", {}, content_type="text/plain")
            assert code == 400

        # 5. Direct SDK APIs: fg.inspect_lane, job:<id> lane, Result.take, Job.unpin, p.cache, p.trace
        insp = fg.inspect_lane(jobs[0]["tlane"], jobs[0].get("tvar"))
        assert "out" in insp["tables"] and "double_x" in insp["ops"]
        cols, sliced, total, trunc = p.sql(f"job:{job.id}", "SELECT id, x FROM src ORDER BY id").take(1)
        assert cols == ["id", "x"] and len(sliced) == 1 and total >= 2 and trunc is True
        tr = p.trace(f"job:{job.id}", "src", id="1")
        assert tr["row"] is not None and "errors" in tr and "logs" in tr
        job.pin()
        job.unpin()
        assert p.cache.summary()["total_bytes"] >= 0
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2)


def test_telemetry_persists_across_store_reopen(tmp_path: Path) -> None:
    """fg.calls telemetry must survive store reopen and feed non-zero dollar/compute stats."""
    store = tmp_path / "store"
    mod = tmp_path / "ops_tel.py"
    mod.write_text(
        "import time\ndef slow_double(x: int) -> int:\n    time.sleep(0.02)\n    return x * 2\n",
        encoding="utf-8",
    )
    (tmp_path / "pipe.tlane").write_text(
        textwrap.dedent(f"""\
        from python("{mod}") import slow_double
        let src $= {{
            id: str
            x: int
        }} = [
            {{ id: "1", x: 10 }},
            {{ id: "2", x: 20 }}
        ]
        let out $= {{
            from src
            y $= slow_double(src.x)
        }}
        """),
        encoding="utf-8",
    )
    trun = tmp_path / "pipe.trun"
    trun.write_text(
        f'project("tel_demo", store = "{store}")\nimport "./pipe.tlane"\nrun main(out.y)\n',
        encoding="utf-8",
    )
    p1 = fg.project("tel_demo", store=str(store))
    job = p1.run_lane(str(trun), target="main")
    job.wait()
    assert job.status == "succeeded"
    del job
    del p1

    # Reopen store in a brand-new Project instance (simulating process restart)
    p2 = fg.project("tel_demo", store=str(store))
    _, calls, _, _ = p2.sql(str(trun), "SELECT op, worker_s, rows_out, rows_cached FROM fg.calls").take(50)
    assert len(calls) > 0, "fg.calls must persist across store reopen"
    assert any((r.get("worker_s") or 0.0) > 0.0 for r in calls)

    # fg.calls must remain a System table (never listed in fg.tables)
    _, tbl_rows, _, _ = p2.sql(str(trun), "SELECT name FROM fg.tables").take(50)
    tbl_names = {r["name"] for r in tbl_rows}
    assert "fg.calls" not in tbl_names and "fg.errors" not in tbl_names and "fg.logs" not in tbl_names

    # Cache summary must report non-zero compute/recompute value and exclude fg.* system groups
    summ = p2.cache.summary()
    assert summ["compute_saved_usd"] > 0.0, f"expected non-zero compute_saved_usd, got {summ}"
    edge_items = [it for it in summ["items"] if it["kind"] == "edge"]
    assert len(edge_items) >= 1
    assert any(it["cpu_s"] > 0.0 and it["recompute_usd"] > 0.0 for it in edge_items)
    assert not any(it["label"].startswith("fg.") for it in summ["items"])
