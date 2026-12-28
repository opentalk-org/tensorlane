"""Run finite workloads in isolated projects without writing to the source trees."""
import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import traceback

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "py/tests"))
import tensorlane as tl  # noqa: E402
from sdk_project import finish  # noqa: E402

from rust import stop


SOURCE = Path(__file__).resolve().parents[4]
REFERENCE = Path("pipelines/reference")
# Every listed table is published by its project's demo preset. For
# partitioned outputs the sum must equal the full population.
PORTS = {
    "iot": ("data_ops/p1_iot_telemetry_20k", "readings rejected", 20000),
    "crawler": ("data_ops/p2_resilient_crawler_etl", "pages error_diagnosis", 1000),
    "tickets": ("data_ops/p3_live_ticket_triage", "tickets", 30),
    "logs": ("data_ops/p3_multisource_logs_merge", "events rejected", 3300),
    "knowledge": ("data_ops/pipeline1_kg_crud_evolution", "docs", 3),
    "supply": ("data_ops/pipeline2_supply_chain_chaos", "parcels", 30),
    "quant": ("finance/p1_quant_signal_research", "bars", 10000),
    "orders": ("finance/p1_small_order_proto", "summary", 200),
    "fraud": ("finance/p2_fraud_triage_14ops", "orders", 3000),
    "montecarlo": ("finance/p2_montecarlo_stress_test", "portfolios", 80),
    "customs": ("finance/pipeline1_customs", "shipments", 120),
    "clearing": ("finance/pipeline1_sql_clearing", "ranked_postings", 28),
    "scenes": ("geospatial_robotics/p2_eo_satellite", "damaged_tiles", 1),
    "satellite": ("geospatial_robotics/p2_satellite_wip", "tiles rejected", 60),
    "aviation": ("geospatial_robotics/p3_aviation_streaming", "flight_events", 180),
    "maritime": ("geospatial_robotics/p3_maritime_routing_and_dispatch", "vessels", 240),
    "robotics": ("geospatial_robotics/p3_robotics_fleet", "fleet_events", 3000),
    "earth": ("geospatial_robotics/pipeline2_earth_obs", "header", 80),
    "rag": ("ml/p1_rag_doc_ingestion", "docs", 260),
    "features": ("ml/p3_feature_dag_100ops", "orders", 600),
    "notebook": ("ml/p3_ml_notebook_churn", "samples", 2000),
    "active": ("ml/pipeline1_active_learning_loop", "final_loss", 1),
    "adtech": ("ml/pipeline1_adtech_graph_composition", "us_staged eu_staged", 140),
    "checkpoint": ("ml/pipeline2_checkpoint_blobs_gc", "ckpts", 3),
    "media": ("ml/pipeline2_multimodal_blobs", "rinfo", 6),
    "incidents": ("runtime/p2_incident_actors_workflow", "parsed_alerts", 2000),
    "live": ("runtime/pipeline2_live_follow", "enriched_orders", 4),
    "actors": ("runtime/pipeline3_actors_concurrency", "quotes errors", 4),
    "async": ("runtime/pipeline3_async_chaos", "docs", 32),
    "multiprocess": ("runtime/pipeline3_multiprocess_ops", "shipments", 12),
    "reducers": ("runtime/pipeline3_reducers_keep_refresh_actor", "pulls", 3),
}
ACTORS = {
    "aviation": (1, "assignments"),
    "maritime": (1, "allocations"),
    "robotics": (1, "allocations"),
    "incidents": (1, "incidents"),
    "actors": (5, "snapshots balances parallel_balances quotes errors audit"),
    "reducers": (1, "pulls"),
}


def published(db, tables, expression="COUNT(*)"):
    count = 0
    for table in tables.split():
        row, = db.sql(f'SELECT {expression} AS result FROM "pipeline.tlane:{table}"').all()
        count += row["result"]
    return count


@contextmanager
def project():
    previous = os.environ.get("HOME")
    with tempfile.TemporaryDirectory(prefix="tl-workload-") as home:
        os.environ["HOME"] = home
        root = Path(home) / "project"
        root.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        try:
            yield root
        finally:
            if previous is None:
                del os.environ["HOME"]
            else:
                os.environ["HOME"] = previous
            stop(root / ".tensorlane" / "host.sock")


def run(project, target, actors=(0, "")):
    db = tl.connect(project)
    subprocess.run([os.environ.get("TL_BIN", "tl"), "check", "--codegen", "--update-lock"], cwd=project, check=True)
    cold = finish(db.run(target, locked=True))
    print(target, cold["leases"], "leases", flush=True)
    # Non-deterministic actors must replay on every run.
    leases, outputs = actors
    actor_rows = published(db, outputs)
    stop(project / ".tensorlane" / "host.sock")
    cached = finish(db.run(target, locked=True))
    assert cached["leases"] == leases and cached["completed_rows"] == actor_rows, cached
    return db


def port(root, name):
    """Use the installed ports verbatim, including the workload's demo preset."""
    folder, tables, expected = PORTS[name]
    source = SOURCE / "testing_pipelines" / folder
    for pattern in ("*.toml", "uv.lock", "*.tlane", "ops/*.py"):
        for path in source.glob(pattern):
            dest = root / path.relative_to(source)
            dest.parent.mkdir(exist_ok=True)
            shutil.copyfile(path, dest)
    db = run(root, "demo", ACTORS.get(name, (0, "")))
    actual = published(db, tables, "orders" if name == "orders" else "COUNT(*)")
    print(name, actual)
    assert actual == expected


SCENARIOS = {
    "ops": {"artifacts": 3, "checks": 3, "exceptions": 2, "progression": 2, "squares": 0},
    "residual": {"positive": 3, "negative": 3, "score": 3},
    "state": {"policies": 4, "first_player": 4, "equity": 7, "activity": 5, "alarms": 2, "temperatures": 2,
              "normalized": 8},
    "compute": {"pixels": 8, "pi": 1, "pagerank": 4, "posterior": 5, "audio": 8},
    "retrieval": {"accepted": 2, "passages": 2, "subjects": 11, "search": 2, "clusters": 4},
    "training": {"supervised": 1, "preferred": 1, "optimized": 1, "student": 1, "uncertain": 1,
                 "examples": 3, "best": 1, "validation": 1, "updates": 4, "vision": 1, "responses": 3},
    "speech": {"tts": 2, "asr": 2, "speakers": 6, "boundaries": 6, "assistant": 6,
               "enhanced": 6, "translated": 6},
    "corpus": {"collected": 5, "crawl_pages": 3, "prose": 3, "unique_documents": 3,
               "differences": 3, "labels": 2, "current_titles": 1, "audio": 3},
}


def reference(root, name):
    (root / "tl.toml").touch()
    target = REFERENCE / f"{name}.tlane"
    folder = root / REFERENCE
    folder.mkdir(parents=True)
    for path in (target, target.with_suffix(".py")):
        shutil.copyfile(SOURCE / path, root / path)
    db = run(root, str(target))
    for table, expected in SCENARIOS[name].items():
        query = f'SELECT count(*) AS n FROM "{target}:{table}"'
        row, = db.sql(query).all()
        assert row["n"] == expected, (name, table, row)
    def values(table, column="value"):
        rows = db.sql(f'SELECT {column} AS result FROM "{target}:{table}" ORDER BY _pos').all()
        return [r["result"] for r in rows]

    match name:
        case "speech":
            assert values("translated") == ["tak", "nie"] * 3
            assert values("speakers") == [0, 1] * 3
        case "corpus":
            assert values("current_titles") == ["stream"]
            assert values("unique_documents") == ["cloud radar", "echo", "storm"]
        case "training":
            assert values("uncertain") == ["tepid"]
            assert values("preferred")[0] > values("supervised")[0] > 0
            assert values("best", "rate") == [0.1]
        case "retrieval":
            assert values("accepted") == [True, True]
            assert values("search", "document") == [1, 2]
            db.table(f"{target}:edits").upsert(dict(id=5, body="fox fox fruit"))
            finish(db.run(str(target), locked=True))
            assert values("search", "document") == [5, 1, 2]
        case "state":
            assert values("alarms") == [1, 0]
            assert values("temperatures") == [10, 30]
            normalized = values("normalized")
            assert normalized[0] == 1.0 and normalized[3] > 1.3 > max(normalized[4:])
        case "compute":
            assert 3.0 < values("pi")[0] < 3.3
            assert abs(sum(values("pagerank")) - 1) < 1e-8
        case "ops":
            assert all(values("checks"))
            assert values("exceptions", "difference") == [50, -15]
            assert values("progression") == [1, 32], values("progression")
            timed_jobs(root, target)
        case "residual":
            assert all(0 < x < 1 for x in values("score"))


def timed_jobs(root, target):
    squares = f"{target}:squares"
    slow, fast = tl.connect(root, branch="slow"), tl.connect(root, branch="fast")
    slow.table(f"{target}:jobs").upsert(dict(id=1, payload=8, delay_ms=4000))
    active = slow.run(squares)
    fast.table(f"{target}:jobs").upsert(dict(id=2, payload=9, delay_ms=0))
    survivor = fast.run(squares)
    assert active.cancel()
    try:
        active.wait(timeout=5)
    except tl.ExecutionError as error:
        assert (error.code, error.run) == ("cancelled", active.id)
    else:
        raise AssertionError("cancelled run returned success")
    assert survivor.wait(timeout=5)["state"] == "succeeded"
    assert fast.sql(f'SELECT value FROM "{squares}"').all() == [{"value": 81}]
    late = slow.run(squares)
    try:
        late.wait()
    except tl.ExecutionError:
        assert late.status()["state"] == "failed"
    else:
        raise AssertionError("worker exceeded configured timeout")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="+", choices=[*PORTS, *SCENARIOS])
    args = parser.parse_args()
    failed = False
    for name in args.names:
        with project() as root:
            print("Running", name, flush=True)
            try:
                (port if name in PORTS else reference)(root, name)
            except Exception:
                failed = True
                traceback.print_exc()
    raise SystemExit(failed)


if __name__ == "__main__":
    main()
