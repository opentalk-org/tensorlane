"""Pipeline 3: Multi-Process Cold-Restart, Operational Lifecycle & CLI Inspection.

Stress-tests:
- Process A: builds full lakehouse (editable table with Path blobs, 3 chained computed columns
  including 1 failing row, 1->N expansion table, stored view, store=False view, Value reduce),
  pins Job 1, runs Job 2, exits completely.
- Process B (brand new Python process, ZERO pipeline op code imported!):
  - Cold-reopens exact same store
  - Verifies fg.tables, fg.ops, fg.recipes, fg.jobs, fg.calls, fg.edges, fg.errors, fg.versions, fg.logs
  - Verifies p.sql() on stored table, stored view, store=False view, FOR VERSION AS OF time-travel
  - Verifies p.get(column) and p.get(blob_hash)
  - Appends new rows with new Path blobs and runs stored columns WITHOUT importing their code!
  - Verifies incremental cache hits on old rows + accurate computation on new rows
  - Calls p.diagram() on reopened table
  - Mutates table via update() (fixing toxic row) and delete(), reruns stored columns -> succeeded!
  - Tests p.rename(), p.drop('cache:...'), p.gc() with FG_RETENTION=0, and pinned-job protection
- CLI (`target/debug/fg`):
  - fg sql (json, csv, table formats) + FOR VERSION AS OF
  - fg graph (current and specific job)
  - fg wait (verifies exit code 3 for partial, exit code 0 for succeeded)
  - fg status, fg errors, fg gc
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path("/home/coder/projects/fieldgraph")
FG_BIN = REPO_ROOT / "target/debug/fg"

PHASE_A_CODE = r'''
from __future__ import annotations
from collections.abc import Iterator
import hashlib
import json
import os
from pathlib import Path
import sys

import fieldgraph as fg


def compute_risk(weight_kg: float, distance_km: float) -> float:
    """Risk score from shipment weight and distance."""
    if weight_kg < 0:
        raise ValueError(f"invalid negative weight: {weight_kg}")
    return round((weight_kg * 0.15) + (distance_km * 0.002), 4)


def summarize_manifest(manifest: Path) -> str:
    """Read uploaded manifest blob and return line count + sha256 prefix."""
    data = manifest.read_bytes()
    lines = len(data.splitlines())
    digest = hashlib.sha256(data).hexdigest()[:12]
    print(f"MANIFEST_OK lines={lines} sha={digest}")
    return f"lines={lines}|sha={digest}"


def assign_tier(risk_score: float) -> str:
    """Chained computed column over risk_score."""
    if risk_score >= 20.0:
        return "CRITICAL"
    if risk_score >= 10.0:
        return "ELEVATED"
    return "STANDARD"


def expand_legs(ship_id: str, weight_kg: float) -> Iterator[dict]:
    """1->N expansion into origin and destination legs."""
    w = max(0.0, weight_kg)
    yield {"id": f"{ship_id}_orig", "ship_id": ship_id, "leg": "origin", "alloc_kg": round(w * 0.4, 2)}
    yield {"id": f"{ship_id}_dest", "ship_id": ship_id, "leg": "dest", "alloc_kg": round(w * 0.6, 2)}


def total_fleet_weight(rows: Iterator[dict]) -> float:
    """Stream reduction returning a Value."""
    return round(sum(max(0.0, r["weight_kg"]) for r in rows), 2)


risk_op = fg.op(compute_risk, name="compute_risk", retries=1)
manifest_op = fg.op(summarize_manifest, name="summarize_manifest", retries=1)
tier_op = fg.op(assign_tier, name="assign_tier", retries=1)
legs_op = fg.op(expand_legs, name="expand_legs")
total_op = fg.op(total_fleet_weight, name="total_fleet_weight")


def make_manifest(blob_dir: Path, ship_id: str, extra: str = "") -> Path:
    fp = blob_dir / f"{ship_id}.txt"
    fp.write_text(f"MANIFEST:{ship_id}\nCARRIER:FG-FREIGHT\n{extra}\n")
    return fp


def main():
    store_dir = sys.argv[1]
    blob_dir = Path(sys.argv[2])
    handoff_path = Path(sys.argv[3])

    p = fg.project("enterprise_lakehouse", store=store_dir)
    rows = []
    for i in range(29):
        sid = f"ship_{i}"
        rows.append({
            "id": sid,
            "weight_kg": float(10 + i * 5),
            "distance_km": float(100 + i * 50),
            "manifest": make_manifest(blob_dir, sid),
        })
    # Add 1 intentionally failing row for fg.errors
    rows.append({
        "id": "ship_bad",
        "weight_kg": -5.0,
        "distance_km": 200.0,
        "manifest": make_manifest(blob_dir, "ship_bad"),
    })

    shipments = p.table("shipments", rows, doc="Core enterprise shipments")
    shipments["risk_score"] = risk_op(shipments.weight_kg, shipments.distance_km)
    shipments["manifest_summary"] = manifest_op(shipments.manifest)
    shipments["priority_tier"] = tier_op(shipments.risk_score)

    shipment_legs = p.table("shipment_legs", legs_op(shipments.id, shipments.weight_kg))
    high_risk = p.view(
        "high_risk_shipments",
        "SELECT _id, weight_kg, risk_score, priority_tier FROM shipments WHERE risk_score >= 10.0",
        store=True,
    )
    fleet_total = total_op(shipments)

    j1 = p.run(
        shipments, shipment_legs, high_risk, fleet_total,
        name="initial_ingest",
    ).wait()
    assert j1.status == "partial", f"Expected partial for j1, got {j1.status}"
    j1.pin()

    # Define store=False live view AFTER shipments has computed columns
    live_tiers = p.view(
        "live_tier_counts",
        "SELECT COALESCE(priority_tier, 'FAILED') AS _id, COALESCE(priority_tier, 'FAILED') AS tier, COUNT(*) AS n FROM shipments GROUP BY COALESCE(priority_tier, 'FAILED')",
        store=False,
    )
    live_rows = p.sql("SELECT tier, n FROM live_tier_counts ORDER BY tier").to_pylist()
    assert sum(r["n"] for r in live_rows) == 30, live_rows

    # Record a blob hash and original bytes for Process B to verify p.get(blob_hash)
    s0 = p.sql("SELECT _id, manifest, manifest_summary FROM shipments WHERE _id = 'ship_0'").to_pylist()[0]
    fleet_val = p.get(fleet_total)

    # Append 5 more rows and run Job 2 (unpinned)
    extra_rows = []
    for i in range(29, 34):
        sid = f"ship_{i}"
        extra_rows.append({
            "id": sid,
            "weight_kg": float(10 + i * 5),
            "distance_km": float(100 + i * 50),
            "manifest": make_manifest(blob_dir, sid, "PHASE=A2"),
        })
    shipments.append(extra_rows)
    j2 = p.run(shipments.risk_score, name="second_batch").wait()
    assert j2.status == "partial", f"Expected partial for j2 (ship_bad still negative), got {j2.status}"

    handoff = {
        "job1_id": j1.id,
        "job2_id": j2.id,
        "ship0_blob_hash": s0["manifest"],
        "ship0_manifest_summary": s0["manifest_summary"],
        "ship0_bytes": (blob_dir / "ship_0.txt").read_text(),
        "fleet_total": fleet_val,
    }
    handoff_path.write_text(json.dumps(handoff))
    print(f"[PHASE A] Done: j1={j1.id} (pinned, {j1.status}), j2={j2.id} ({j2.status}), fleet_total={fleet_val}")


if __name__ == "__main__":
    main()
'''

PHASE_B_CODE = r'''
from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import sys

import fieldgraph as fg


def main():
    store_dir = sys.argv[1]
    blob_dir = Path(sys.argv[2])
    handoff = json.loads(Path(sys.argv[3]).read_text())
    out_path = Path(sys.argv[4])

    findings: list[str] = []

    p = fg.project("enterprise_lakehouse", store=store_dir)

    # ── 1. Verify ALL system tables survived cold restart ──
    tables = p.sql("SELECT name, kind, doc, rows, columns FROM fg.tables ORDER BY name").to_pylist()
    tmap = {t["name"]: t for t in tables}
    print("[PHASE B] fg.tables:", [(t["name"], t["kind"], t["rows"]) for t in tables])
    for expected in ("shipments", "shipment_legs", "high_risk_shipments", "live_tier_counts"):
        if expected not in tmap:
            findings.append(f"Missing table/view in fg.tables after cold restart: {expected}")

    ops = p.sql("SELECT name, op_key, current, defined_in_job FROM fg.ops WHERE current ORDER BY name").to_pylist()
    op_names = {o["name"] for o in ops}
    print("[PHASE B] fg.ops WHERE current:", sorted(op_names))
    for expected in ("compute_risk", "summarize_manifest", "assign_tier", "expand_legs", "total_fleet_weight"):
        if expected not in op_names:
            findings.append(f"Missing current op after cold restart: {expected}")

    recipes = p.sql("SELECT table_name, column, current FROM fg.recipes WHERE current ORDER BY column").to_pylist()
    print("[PHASE B] fg.recipes WHERE current:", recipes)
    rec_cols = {(r["table_name"], r["column"]) for r in recipes}
    for col in ("risk_score", "manifest_summary", "priority_tier"):
        if ("shipments", col) not in rec_cols:
            findings.append(f"Missing current recipe after cold restart: shipments.{col}")

    jobs = p.sql("SELECT id, name, status, pinned, bundle, targets FROM fg.jobs ORDER BY id").to_pylist()
    print("[PHASE B] fg.jobs:", [(j["id"], j["name"], j["status"], j["pinned"]) for j in jobs])
    jmap = {j["id"]: j for j in jobs}
    if not jmap.get(handoff["job1_id"], {}).get("pinned"):
        findings.append(f"Job 1 pin flag lost after cold restart: {jmap.get(handoff['job1_id'])}")

    calls_n = p.sql("SELECT count(*) AS n FROM fg.calls").to_pylist()[0]["n"]
    edges_n = p.sql("SELECT count(*) AS n FROM fg.edges").to_pylist()[0]["n"]
    errs = p.sql("SELECT job, op, _id, error_type, message FROM fg.errors ORDER BY job").to_pylist()
    vers = p.sql("SELECT table_name, version, job, rows FROM fg.versions ORDER BY table_name, version").to_pylist()
    logs_n = p.sql("SELECT count(*) AS n FROM fg.logs").to_pylist()[0]["n"]
    print(f"[PHASE B] counts: calls={calls_n}, edges={edges_n}, errors={len(errs)}, versions={len(vers)}, logs={logs_n}")
    if calls_n == 0:
        findings.append("fg.calls empty after cold restart")
    if edges_n == 0:
        findings.append("fg.edges empty after cold restart")
    if len(errs) == 0:
        findings.append("fg.errors empty after cold restart")
    if len(vers) == 0:
        findings.append("fg.versions empty after cold restart")
    if logs_n == 0:
        findings.append("fg.logs empty after cold restart")

    # ── 2. Verify SQL reads, store=False view, time travel, and p.get() ──
    live_rows = p.sql("SELECT tier, n FROM live_tier_counts ORDER BY tier").to_pylist()
    print("[PHASE B] live_tier_counts (store=False view after cold restart):", live_rows)
    if sum(r["n"] for r in live_rows) != 35:
        findings.append(f"store=False view live_tier_counts wrong count after cold restart: {live_rows}")

    tt_rows = p.sql(f"SELECT count(*) AS n FROM shipments FOR VERSION AS OF '{handoff['job1_id']}'").to_pylist()
    print("[PHASE B] FOR VERSION AS OF job1 count:", tt_rows)
    if tt_rows[0]["n"] != 30:
        findings.append(f"Time travel FOR VERSION AS OF job1 expected 30 rows, got {tt_rows}")

    # p.get(blob_hash)
    blob_path = p.get(handoff["ship0_blob_hash"])
    got_bytes = blob_path.read_text()
    if got_bytes != handoff["ship0_bytes"]:
        findings.append(f"p.get(blob_hash) mismatch: {got_bytes!r} != {handoff['ship0_bytes']!r}")
    else:
        print("[PHASE B] [PASS] p.get(blob_hash) exact match!")

    # Reopen shipments WITHOUT defining any ops!
    shipments = p.table("shipments")
    risk_col_vals = p.get(shipments.risk_score)
    print(f"[PHASE B] p.get(shipments.risk_score): len={len(risk_col_vals)}, first3={risk_col_vals[:3]}")
    if len(risk_col_vals) != 35:
        findings.append(f"p.get(shipments.risk_score) expected 35 items, got {len(risk_col_vals)}")

    # ── 3. Test p.diagram(shipments) on reopened table in fresh process ──
    try:
        diag = p.diagram(shipments)
        print(f"[PHASE B] p.diagram(shipments) on cold-reopened table: boxes={len(diag.get('boxes', []))}, edges={len(diag.get('edges', []))}")
    except Exception as exc:
        findings.append(f"p.diagram(shipments) failed on cold-reopened table: {type(exc).__name__}: {exc}")
        print(f"[PHASE B] [BUG] p.diagram(shipments) raised: {type(exc).__name__}: {exc}")

    # ── 4. Run stored column on NEW rows WITHOUT importing its code! ──
    new_rows = []
    for i in range(100, 105):
        sid = f"cold_{i}"
        fp = blob_dir / f"{sid}.txt"
        fp.write_text(f"MANIFEST:{sid}\nCOLD_RESTART=YES\nEXTRA_LINE\n")
        new_rows.append({
            "id": sid,
            "weight_kg": float(i),
            "distance_km": 500.0,
            "manifest": fp,
        })
    shipments.append(new_rows)

    j3 = p.run(shipments.risk_score, name="cold_single_col").wait()
    print(f"[PHASE B] j3 (cold single col risk_score): id={j3.id} status={j3.status}")
    j3_calls = p.sql("SELECT op, status, rows_in, rows_out, rows_cached FROM fg.calls WHERE job = $1", [j3.id]).to_pylist()
    print("[PHASE B] j3 calls:", j3_calls)
    cold_risks = p.sql("SELECT _id, risk_score FROM shipments WHERE _id LIKE 'cold_%' ORDER BY _id").to_pylist()
    print("[PHASE B] cold_risks:", cold_risks)
    expected_cold_100 = round(100.0 * 0.15 + 500.0 * 0.002, 4)
    if len(cold_risks) != 5 or any(r["risk_score"] is None for r in cold_risks):
        findings.append(f"Cold single-col run failed to compute new rows: {cold_risks}")
    elif abs(cold_risks[0]["risk_score"] - expected_cold_100) > 1e-4:
        findings.append(f"Cold risk_score wrong value: {cold_risks[0]} expected {expected_cold_100}")
    # Verify old 34 good rows were cache hits (not recomputed)!
    recomputed_rows = sum(c["rows_out"] for c in j3_calls if c["op"] == "compute_risk" and c["status"] == "succeeded")
    cached_rows = sum(c["rows_cached"] for c in j3_calls if c["op"] == "compute_risk")
    print(f"[PHASE B] j3 compute_risk: recomputed_rows={recomputed_rows}, cached_rows={cached_rows}")
    if recomputed_rows != 5:
        findings.append(f"Expected exactly 5 newly computed rows in j3, got {recomputed_rows} (calls={j3_calls})")

    # Now run ALL stored columns on shipments (`p.run(shipments)`) from cold process!
    j4 = p.run(shipments, name="cold_all_cols").wait()
    print(f"[PHASE B] j4 (cold all cols): id={j4.id} status={j4.status}")
    cold_all = p.sql(
        "SELECT _id, risk_score, manifest_summary, priority_tier FROM shipments WHERE _id LIKE 'cold_%' ORDER BY _id"
    ).to_pylist()
    print("[PHASE B] cold_all:", cold_all)
    for r in cold_all:
        if r["manifest_summary"] is None or not r["manifest_summary"].startswith("lines=3|sha="):
            findings.append(f"Cold manifest_summary wrong for {r['_id']}: {r}")
        if r["priority_tier"] not in ("ELEVATED", "CRITICAL"):
            findings.append(f"Cold priority_tier wrong for {r['_id']}: {r}")

    # ── 5. Update (fix ship_bad) & delete (ship_0) in cold process, rerun shipments -> succeeded! ──
    shipments.update("ship_bad", weight_kg=50.0)
    shipments.delete("ship_0")
    j5 = p.run(shipments, name="cold_after_fix").wait()
    print(f"[PHASE B] j5 (after fix + delete): id={j5.id} status={j5.status}")
    if j5.status != "succeeded":
        errs5 = p.sql("SELECT op, _id, message FROM fg.errors WHERE job = $1", [j5.id]).to_pylist()
        findings.append(f"Expected j5 status='succeeded' after fixing ship_bad, got {j5.status}: {errs5}")
    fixed_row = p.sql("SELECT _id, risk_score, priority_tier FROM shipments WHERE _id = 'ship_bad'").to_pylist()
    deleted_row = p.sql("SELECT _id FROM shipments WHERE _id = 'ship_0'").to_pylist()
    print(f"[PHASE B] fixed ship_bad={fixed_row}, deleted ship_0={deleted_row}")
    if not fixed_row or fixed_row[0]["risk_score"] is None or fixed_row[0]["priority_tier"] is None:
        findings.append(f"Fixed ship_bad did not compute cleanly: {fixed_row}")
    if deleted_row:
        findings.append(f"Deleted ship_0 still present: {deleted_row}")

    # ── 6. Test p.rename, p.drop('cache:...'), p.gc() + pinned job protection ──
    renamed = p.rename("shipment_legs", "shipment_legs_v2")
    legs_count = p.sql("SELECT count(*) AS n FROM shipment_legs_v2").to_pylist()[0]["n"]
    print(f"[PHASE B] renamed shipment_legs -> shipment_legs_v2: rows={legs_count}")
    if legs_count != 60:
        findings.append(f"Expected 60 rows in renamed shipment_legs_v2, got {legs_count}")

    # Test cache drop
    p.drop("cache:compute_risk")
    j6 = p.run(shipments.risk_score, name="after_cache_drop").wait()
    j6_calls = p.sql("SELECT op, status, rows_in, rows_out, rows_cached FROM fg.calls WHERE job = $1", [j6.id]).to_pylist()
    j6_recomp = sum(c["rows_out"] for c in j6_calls if c["op"] == "compute_risk" and c["status"] == "succeeded")
    print(f"[PHASE B] after p.drop('cache:compute_risk'): j6={j6.status}, recomputed={j6_recomp}, calls={j6_calls}")
    if j6_recomp != 39:
        findings.append(f"Expected all 39 rows recomputed after cache drop, got {j6_recomp}")

    # Test GC with FG_RETENTION=0 -> pinned job 1 MUST remain time-travel readable!
    os.environ["FG_RETENTION"] = "0"
    gc_report = p.gc()
    print("[PHASE B] p.gc() report:", gc_report)
    tt_after_gc = p.sql(f"SELECT count(*) AS n FROM shipments FOR VERSION AS OF '{handoff['job1_id']}'").to_pylist()
    print("[PHASE B] Pinned job1 FOR VERSION AS OF after GC:", tt_after_gc)
    if tt_after_gc[0]["n"] != 30:
        findings.append(f"Pinned job1 version damaged by GC: {tt_after_gc}")

    out_path.write_text(json.dumps({
        "job3_id": j3.id,
        "job4_id": j4.id,
        "job5_id": j5.id,
        "job6_id": j6.id,
        "findings": findings,
    }))
    print(f"[PHASE B] Completed with {len(findings)} findings")


if __name__ == "__main__":
    main()
'''


def run_cli(args: list[str], env: dict[str, str], check: bool = False) -> subprocess.CompletedProcess:
    cmd = [str(FG_BIN), *args]
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)


def main():
    t0 = time.monotonic()
    findings: list[str] = []

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        store_dir = str(tmp_path / "store")
        blob_dir = tmp_path / "blobs"
        blob_dir.mkdir()
        handoff_path = tmp_path / "handoff.json"
        phase_b_out = tmp_path / "phase_b_out.json"

        script_a = tmp_path / "p3_phase_a.py"
        script_b = tmp_path / "p3_phase_b.py"
        script_a.write_text(PHASE_A_CODE)
        script_b.write_text(PHASE_B_CODE)

        # ── Run Process A ──
        ta = time.monotonic()
        res_a = subprocess.run(
            [sys.executable, str(script_a), store_dir, str(blob_dir), str(handoff_path)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        print(f"=== PROCESS A ({time.monotonic() - ta:.2f}s, rc={res_a.returncode}) ===")
        print(res_a.stdout.strip())
        if res_a.stderr.strip():
            print("STDERR A:", res_a.stderr.strip())
        if res_a.returncode != 0:
            raise AssertionError(f"Process A failed with rc={res_a.returncode}")

        handoff = json.loads(handoff_path.read_text())

        # ── Run Process B (Cold Restart, NO Phase A imports) ──
        tb = time.monotonic()
        res_b = subprocess.run(
            [sys.executable, str(script_b), store_dir, str(blob_dir), str(handoff_path), str(phase_b_out)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        print(f"\n=== PROCESS B COLD RESTART ({time.monotonic() - tb:.2f}s, rc={res_b.returncode}) ===")
        print(res_b.stdout.strip())
        if res_b.stderr.strip():
            print("STDERR B:", res_b.stderr.strip())
        if res_b.returncode != 0:
            raise AssertionError(f"Process B failed with rc={res_b.returncode}")

        b_info = json.loads(phase_b_out.read_text())
        findings.extend(b_info["findings"])

        # ── Run CLI Inspection (`target/debug/fg`) ──
        tc = time.monotonic()
        cli_env = {
            **os.environ,
            "FG_PROJECT": "enterprise_lakehouse",
            "FG_STORE": store_dir,
        }
        print("\n=== CLI INSPECTION ===")

        # 1. fg sql JSON
        r_sql_json = run_cli(
            ["sql", "SELECT name, kind, rows FROM fg.tables ORDER BY name"],
            {**cli_env, "FG_SQL_FORMAT": "json"},
        )
        print(f"fg sql (json) rc={r_sql_json.returncode}")
        if r_sql_json.returncode != 0:
            findings.append(f"fg sql (json) failed: rc={r_sql_json.returncode} stderr={r_sql_json.stderr}")
        else:
            parsed = [json.loads(line) for line in r_sql_json.stdout.strip().splitlines() if line.strip()]
            print("  fg sql json rows:", parsed)
            if len(parsed) < 4:
                findings.append(f"fg sql json returned too few tables: {parsed}")

        # 2. fg sql CSV + time travel
        r_sql_csv = run_cli(
            ["sql", f"SELECT count(*) AS n FROM shipments FOR VERSION AS OF '{handoff['job1_id']}'"],
            {**cli_env, "FG_SQL_FORMAT": "csv"},
        )
        print(f"fg sql (csv time-travel) rc={r_sql_csv.returncode} out={r_sql_csv.stdout.strip()!r}")
        if r_sql_csv.returncode != 0 or "30" not in r_sql_csv.stdout:
            findings.append(f"fg sql csv time-travel failed: rc={r_sql_csv.returncode} out={r_sql_csv.stdout!r} err={r_sql_csv.stderr!r}")

        # 3. fg graph (current and specific job)
        r_graph_cur = run_cli(
            ["graph", "--store", store_dir, "--project", "enterprise_lakehouse"],
            os.environ.copy(),
        )
        print(f"fg graph (current) rc={r_graph_cur.returncode} len={len(r_graph_cur.stdout)}")
        if r_graph_cur.returncode != 0:
            findings.append(f"fg graph (current) failed: rc={r_graph_cur.returncode} stderr={r_graph_cur.stderr!r}")

        r_graph_j1 = run_cli(
            ["graph", handoff["job1_id"], "--store", store_dir, "--project", "enterprise_lakehouse"],
            os.environ.copy(),
        )
        print(f"fg graph ({handoff['job1_id']}) rc={r_graph_j1.returncode} len={len(r_graph_j1.stdout)}")
        if r_graph_j1.returncode != 0:
            findings.append(f"fg graph (job1) failed: rc={r_graph_j1.returncode} stderr={r_graph_j1.stderr!r}")

        # 4. fg wait exit codes: partial -> 3, succeeded -> 0
        r_wait_j1 = run_cli(
            ["wait", handoff["job1_id"], "--store", store_dir, "--project", "enterprise_lakehouse"],
            os.environ.copy(),
        )
        print(f"fg wait ({handoff['job1_id']} partial) rc={r_wait_j1.returncode} out={r_wait_j1.stdout.strip()!r}")
        if r_wait_j1.returncode != 3:
            findings.append(f"fg wait on partial job expected exit code 3, got {r_wait_j1.returncode}: out={r_wait_j1.stdout!r} err={r_wait_j1.stderr!r}")

        r_wait_j5 = run_cli(
            ["wait", b_info["job5_id"], "--store", store_dir, "--project", "enterprise_lakehouse"],
            os.environ.copy(),
        )
        print(f"fg wait ({b_info['job5_id']} succeeded) rc={r_wait_j5.returncode} out={r_wait_j5.stdout.strip()!r}")
        if r_wait_j5.returncode != 0:
            findings.append(f"fg wait on succeeded job expected exit code 0, got {r_wait_j5.returncode}: out={r_wait_j5.stdout!r} err={r_wait_j5.stderr!r}")

        # 5. fg status, fg errors, fg gc
        r_status = run_cli(["status", handoff["job1_id"]], cli_env)
        print(f"fg status rc={r_status.returncode} out={r_status.stdout.strip()[:120]!r}")
        if r_status.returncode != 0:
            findings.append(f"fg status failed: rc={r_status.returncode} stderr={r_status.stderr!r}")

        r_errors = run_cli(["errors", handoff["job1_id"]], cli_env)
        print(f"fg errors rc={r_errors.returncode} out={r_errors.stdout.strip()[:120]!r}")
        if r_errors.returncode != 0:
            findings.append(f"fg errors failed: rc={r_errors.returncode} stderr={r_errors.stderr!r}")

        r_gc = run_cli(["gc"], {**cli_env, "FG_RETENTION": "0"})
        print(f"fg gc rc={r_gc.returncode} out={r_gc.stdout.strip()[:120]!r}")
        if r_gc.returncode != 0:
            findings.append(f"fg gc failed: rc={r_gc.returncode} stderr={r_gc.stderr!r}")

        print(f"\n=== CLI done ({time.monotonic() - tc:.2f}s) ===")
        print(f"\nPipeline 3 finished in {time.monotonic() - t0:.2f}s; findings={len(findings)}")
        for f in findings:
            print("  [FINDING]", f)
        if findings:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
