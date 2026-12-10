"""End-to-end HTTP test for the Fieldgraph Run History Browser IDE (`tools/run_ide.py`)."""

from __future__ import annotations

import io
import json
import sys
import textwrap
import threading
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

import fieldgraph as fg

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(ROOT / "tools"))

import run_ide


def test_run_ide_serves_jobs_inspect_sample_and_bundle(tmp_path: Path) -> None:
    store = tmp_path / "store"
    src = tmp_path / "src"
    src.mkdir()

    (src / "ops.py").write_text(
        textwrap.dedent("""\
        def upper_text(text: str) -> str:
            \"\"\"Convert text to uppercase.\"\"\"
            return text.upper()

        def dead_op(text: str) -> str:
            return text.lower()
        """)
    )
    (src / "pipe.tlane").write_text(
        textwrap.dedent("""\
        namespace demo
        from python("./ops.py") import upper_text, dead_op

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
            unused $= dead_op(docs.text)
        }
        """)
    )
    trun = src / "pipe.trun"
    trun.write_text(
        textwrap.dedent(f"""\
        project("ide_demo", store = "{store}")
        import "./pipe.tlane"
        run only_up(out.up)
        """)
    )

    p = fg.project("ide_demo", store=str(store))
    job = p.run_lane(str(trun), target="only_up")
    job.wait()

    srv = run_ide.RunIdeServer(("127.0.0.1", 0), p, store_label=str(store), project_name="ide_demo")
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{port}"
        html = urllib.request.urlopen(f"{base}/").read().decode("utf-8")
        assert "Fieldgraph Run IDE" in html and "/assets/editor.js" in html
        js = urllib.request.urlopen(f"{base}/assets/editor.js").read().decode("utf-8")
        assert "tokenizePythonLine" in js

        jobs = json.loads(urllib.request.urlopen(f"{base}/api/jobs").read())["jobs"]
        assert len(jobs) == 1 and jobs[0]["id"] == job.id
        assert "upper_text" in jobs[0]["tlane"] and "dead_op" not in jobs[0]["tlane"]

        insp = json.loads(urllib.request.urlopen(f"{base}/api/jobs/{job.id}/inspect").read())
        assert "docs" in insp["tables"] and "out" in insp["tables"]
        assert insp["tables"]["out"]["line"] >= 1
        op_info = insp["ops"]["upper_text"]
        assert "def upper_text(text: str) -> str" in op_info["signature"]
        assert "uppercase" in op_info["doc"] and op_info["py_line"] == 1

        py_src = json.loads(
            urllib.request.urlopen(f"{base}/api/jobs/{job.id}/py_source?path={op_info['source']}").read()
        )
        assert py_src["name"] == "ops.py" and "def upper_text" in py_src["content"]
        # Path outside job imports must be refused (404).
        try:
            urllib.request.urlopen(f"{base}/api/jobs/{job.id}/py_source?path=/etc/passwd")
            raise AssertionError("unimported file must be blocked")
        except urllib.error.HTTPError as err:
            assert err.code == 404

        samp_tbl = json.loads(
            urllib.request.urlopen(f"{base}/api/jobs/{job.id}/sample?table=out&limit=5").read()
        )
        assert samp_tbl["total_rows"] == 2
        flat_vals = [v for row in samp_tbl["rows"] for v in row]
        assert "ALPHA" in flat_vals and "BETA" in flat_vals

        samp_col = json.loads(
            urllib.request.urlopen(
                f"{base}/api/jobs/{job.id}/sample?table=out&column=up&limit=5&sort_by=up&sort_dir=desc"
            ).read()
        )
        assert samp_col["columns"] == ["_id", "up"]
        assert [r[1] for r in samp_col["rows"]] == ["BETA", "ALPHA"]
        assert samp_col["stats"] == {"nulls": 0, "distinct": 2}
        assert {"from": "docs", "to": "out", "label": "from"} in insp["dag"]["edges"]

        # Bad integer param must return 400 JSON (not crash).
        try:
            urllib.request.urlopen(f"{base}/api/jobs/{job.id}/sample?table=out&limit=abc")
            raise AssertionError("bad limit must return 400")
        except urllib.error.HTTPError as err:
            assert err.code == 400

        assert "updateLive" in urllib.request.urlopen(f"{base}/assets/dag.js").read().decode("utf-8")
        assert "FG_EXPLORER" in urllib.request.urlopen(f"{base}/assets/explorer.js").read().decode("utf-8")
        assert "openTraceModal" in urllib.request.urlopen(f"{base}/assets/sql.js").read().decode("utf-8")

        # Live lane-scoped SQL via POST /api/jobs/<id>/sql
        sql_req = urllib.request.Request(
            f"{base}/api/jobs/{job.id}/sql",
            data=json.dumps({"query": 'SELECT _id, up FROM "out" ORDER BY up ASC', "scope": "lane"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        sql_res = json.loads(urllib.request.urlopen(sql_req).read())
        assert sql_res["columns"] == ["_id", "up"]
        assert [r[1] for r in sql_res["rows"]] == ["ALPHA", "BETA"]

        # Live system SQL via POST /api/sql
        sys_req = urllib.request.Request(
            f"{base}/api/sql",
            data=json.dumps({"query": "SELECT id FROM fg.jobs"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        sys_res = json.loads(urllib.request.urlopen(sys_req).read())
        assert sys_res["row_count"] == 1

        # Row Provenance Tracer via GET /api/jobs/<id>/trace
        first_id = sql_res["rows"][0][0]
        tr = json.loads(
            urllib.request.urlopen(
                f"{base}/api/jobs/{job.id}/trace?table=out&id={urllib.parse.quote(first_id, safe='')}"
            ).read()
        )
        assert tr["id"] == first_id and tr["row"] is not None

        # Diagnostics, Plan overlay, Telemetry, Pin, Tag, and Error paths
        diag = json.loads(urllib.request.urlopen(f"{base}/api/jobs/{job.id}/diagnostics").read())
        assert diag["ok"] is True and diag["diagnostics"] == []
        plan = json.loads(urllib.request.urlopen(f"{base}/api/jobs/{job.id}/plan").read())
        assert "entries" in plan
        tel = json.loads(urllib.request.urlopen(f"{base}/api/jobs/{job.id}/telemetry").read())
        assert tel["job_id"] == job.id and len(tel["calls"]) >= 1 and "worker_s" in tel["calls"][0]
        assert "FG_PANEL" in urllib.request.urlopen(f"{base}/assets/panel.js").read().decode("utf-8")
        assert "FG_SANDBOX" in urllib.request.urlopen(f"{base}/assets/sandbox.js").read().decode("utf-8")
        assert "FG_GRAPH_BUILD" in urllib.request.urlopen(f"{base}/assets/graph_build.js").read().decode(
            "utf-8"
        )
        assert "FG_FLEET" in urllib.request.urlopen(f"{base}/assets/fleet.js").read().decode("utf-8")
        assert "FG_LIVE" in urllib.request.urlopen(f"{base}/assets/live.js").read().decode("utf-8")
        assert ".cg-node" in urllib.request.urlopen(f"{base}/assets/graph_fleet.css").read().decode("utf-8")

        # Live fleet, workers, edges & per-op stats via GET /api/live
        live = json.loads(urllib.request.urlopen(f"{base}/api/live?job_id={job.id}").read())
        assert isinstance(live["server_ts_ms"], int) and live["server_ts_ms"] > 0
        for key in (
            "nodes",
            "workers",
            "leases",
            "jobs",
            "edges",
            "op_stats",
            "error_counts",
            "active_job_ids",
        ):
            assert key in live
        assert any(j["id"] == job.id for j in live["jobs"])
        assert job.id in live["op_stats"] and len(live["op_stats"][job.id]) >= 1

        # Cancel validation: empty job_id -> 400
        bad_cancel = urllib.request.Request(
            f"{base}/api/live/cancel",
            data=b'{"job_id": ""}',
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            urllib.request.urlopen(bad_cancel)
            raise AssertionError("empty job_id cancel must return 400")
        except urllib.error.HTTPError as err:
            assert err.code == 400

        pin_req = urllib.request.Request(
            f"{base}/api/jobs/{job.id}/pin",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        assert json.loads(urllib.request.urlopen(pin_req).read())["pinned"] is True

        tag_req = urllib.request.Request(
            f"{base}/api/jobs/{job.id}/tag",
            data=json.dumps({"tag": "v1_release"}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        assert json.loads(urllib.request.urlopen(tag_req).read())["tag"] == "v1_release"

        # Sandbox check + plan + async run
        sbx_body = json.dumps({"tlane": jobs[0]["tlane"], "trun": jobs[0]["trun"], "mode": "check"}).encode()
        sbx_req = urllib.request.Request(
            f"{base}/api/sandbox", data=sbx_body, headers={"Content-Type": "application/json"}, method="POST"
        )
        assert json.loads(urllib.request.urlopen(sbx_req).read())["ok"] is True

        # CSRF guard: text/plain POST must be rejected with 400
        csrf_req = urllib.request.Request(
            f"{base}/api/sandbox", data=sbx_body, headers={"Content-Type": "text/plain"}, method="POST"
        )
        try:
            urllib.request.urlopen(csrf_req)
            raise AssertionError("text/plain POST must be rejected")
        except urllib.error.HTTPError as err:
            assert err.code == 400

        # Error paths: invalid SQL -> 400, missing trace params -> 400, unknown job -> 404
        for url, payload, method, want in [
            (f"{base}/api/sql", b'{"query": ""}', "POST", 400),
            (f"{base}/api/sql", b"not-json", "POST", 400),
            (f"{base}/api/jobs/{job.id}/trace?table=out", None, "GET", 400),
            (f"{base}/api/jobs/nonexistent-999/inspect", None, "GET", 404),
        ]:
            req = urllib.request.Request(url, data=payload, method=method)
            if payload is not None:
                req.add_header("Content-Type", "application/json")
            try:
                urllib.request.urlopen(req)
                raise AssertionError(f"expected HTTP {want} for {url}")
            except urllib.error.HTTPError as err:
                assert err.code == want

        zbytes = urllib.request.urlopen(f"{base}/api/jobs/{job.id}/bundle").read()
        with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
            assert set(zf.namelist()) == {"pipeline.tlane", "pipeline.trun"}
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2)


def test_run_ide_scalar_value_sample(tmp_path: Path) -> None:
    """Hovering a scalar `$=` value binding (`let stats_val $= op(...)`) returns live data."""
    store = tmp_path / "store"
    mod = tmp_path / "ops_val.py"
    mod.write_text(
        "from typing import TypedDict\n"
        "class Stats(TypedDict):\n"
        "    mean: float\n"
        "    n: int\n"
        "def summarize(xs: list[int]) -> Stats:\n"
        "    vals = list(xs)\n"
        "    return {'mean': sum(vals) / len(vals), 'n': len(vals)}\n",
        encoding="utf-8",
    )
    (tmp_path / "pipeline.tlane").write_text(
        f'from python("{mod}") import summarize\n'
        "type Stats {\n  mean: float\n  n: int\n}\n"
        'let src $= {\n  id: str\n  x: int\n} = [\n  { id: "a", x: 10 },\n  { id: "b", x: 20 }\n]\n'
        "let stats_val $= summarize(stream(src.x))\n",
        encoding="utf-8",
    )
    trun = tmp_path / "pipeline.trun"
    trun.write_text(
        f'project("ide_val_test", store = "{store}")\nimport "./pipeline.tlane"\nrun main(stats_val)\n',
        encoding="utf-8",
    )
    p = fg.project("ide_val_test", store=str(store))
    job = p.run_lane(str(trun), target="main")
    job.wait()
    assert job.status == "succeeded"

    srv = run_ide.RunIdeServer(("127.0.0.1", 0), p, store_label=str(store), project_name="ide_val_test")
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{port}"
        val_samp = json.loads(
            urllib.request.urlopen(f"{base}/api/jobs/{job.id}/sample?table=stats_val&limit=5").read()
        )
        assert val_samp["total_rows"] == 1 and not val_samp.get("note")
        assert set(val_samp["columns"]) == {"mean", "n"}
        row_map = dict(zip(val_samp["columns"], val_samp["rows"][0], strict=True))
        assert float(row_map["mean"]) == 15.0 and row_map["n"] == "2"

        fld_samp = json.loads(
            urllib.request.urlopen(
                f"{base}/api/jobs/{job.id}/sample?table=stats_val&column=mean&limit=5"
            ).read()
        )
        assert fld_samp["total_rows"] == 1 and fld_samp["columns"] == ["field", "value"]
        assert fld_samp["rows"][0][0] == "mean" and float(fld_samp["rows"][0][1]) == 15.0
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2)
