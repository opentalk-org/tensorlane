"""Pipeline 3: High-Concurrency Async Ingestion, Intermittent Failures, Retries, Timeouts & Multi-Consumer Integrity.

Tests:
- Phase A: concurrency=16 async 1->1 op with retries=3, timeout=0.35s:
  transient exceptions, timeout-then-succeed, permanent exception, permanent timeout.
  Downstream concurrency=8 async 1->N op with retries=2:
  must skip failed upstream rows, retry transient mid-stream failure without leaking partial yields,
  fail permanent mid-stream failure without leaking partial yields.
  Feeds stored view (with index), unstored view, and multi-writer table.
- Phase B: Recovery rerun after clearing faults:
  0 recomputes for previously succeeded rows (100% cache hit),
  previously failed rows retry and succeed (failures never cached!).
- Phase C: Sliced refresh={op: view} on 1->1 and 1->N, plus keep=[op] after code change + new rows.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import traceback
from pathlib import Path

import fieldgraph as fg

STATE_DIR = ""


def _next_attempt(tag: str, row_id: str) -> int:
    p = Path(STATE_DIR) / f"att_{tag}_{row_id}.cnt"
    with open(p, "a") as f:
        f.write("1\n")
    return len(p.read_text().splitlines())


def _get_attempts(state_dir: str, tag: str) -> dict[str, int]:
    out: dict[str, int] = {}
    prefix = f"att_{tag}_"
    for p in Path(state_dir).glob(f"{prefix}*.cnt"):
        key = p.stem[len(prefix) :]
        out[key] = len(p.read_text().splitlines())
    return out


def _clear_attempts(state_dir: str) -> None:
    for p in Path(state_dir).glob("att_*.cnt"):
        p.unlink()


def _read_config() -> dict:
    return json.loads((Path(STATE_DIR) / "config.json").read_text())


def assert_unique_ids(p: fg.Project, table_name: str) -> list[dict]:
    rows = p.sql(f'SELECT * FROM "{table_name}" ORDER BY _pos').to_pylist()
    ids = [r["_id"] for r in rows]
    assert len(ids) == len(set(ids)), f"Duplicate _id in {table_name}: {ids}"
    return rows


def run_pipeline3() -> list[tuple[str, str, str]]:
    results: list[tuple[str, str, str]] = []
    t0 = time.monotonic()

    with tempfile.TemporaryDirectory(prefix="fg_p3_") as tmp:
        store_dir = os.path.join(tmp, "store")
        sdir = os.path.join(tmp, "state")
        os.makedirs(sdir, exist_ok=True)
        global STATE_DIR
        STATE_DIR = sdir

        cfg_path = Path(sdir) / "config.json"

        def set_cfg(cfg: dict) -> None:
            cfg_path.write_text(json.dumps(cfg))

        set_cfg({
            "phase": "chaos",
            "version": 1,
            "perm_fail_enrich": ["d25"],
            "perm_timeout_enrich": ["d29"],
            "transient_1_enrich": ["d03", "d11"],
            "transient_2_enrich": ["d07"],
            "timeout_1_enrich": ["d15", "d19"],
            "transient_mid_expand": ["d05"],
            "perm_mid_expand": ["d21"],
        })

        p = fg.project("p3_async_chaos", store=store_dir)

        # ── Ops ───────────────────────────────────────────────────────────────
        async def _enrich_doc(doc_id: str, category: str, text: str) -> dict:
            att = _next_attempt("enrich", doc_id)
            cfg = _read_config()
            if doc_id in cfg.get("perm_fail_enrich", []):
                raise ValueError(f"permanent_bad_payload:{doc_id}:att={att}")
            if doc_id in cfg.get("perm_timeout_enrich", []):
                await asyncio.sleep(1.5)
            if doc_id in cfg.get("transient_1_enrich", []) and att == 1:
                raise RuntimeError(f"transient_503:{doc_id}:att=1")
            if doc_id in cfg.get("transient_2_enrich", []) and att <= 2:
                raise RuntimeError(f"transient_503:{doc_id}:att={att}")
            if doc_id in cfg.get("timeout_1_enrich", []) and att == 1:
                await asyncio.sleep(1.5)
            await asyncio.sleep(0.04)
            ver = cfg.get("version", 1)
            return {
                "doc_id": doc_id,
                "cat": category,
                "score": len(text) * ver,
                "tag": f"v{ver}:{doc_id}",
            }

        enrich_doc = fg.op(_enrich_doc, name="enrich_doc", concurrency=16, retries=3, timeout=0.35)

        async def _expand_findings(doc_id: str, category: str, enriched: dict):
            att = _next_attempt("expand", doc_id)
            cfg = _read_config()
            # Guard against receiving None for a failed upstream cell!
            if enriched is None:
                raise AssertionError(f"BUG: expand_findings received enriched=None for {doc_id}!")
            await asyncio.sleep(0.02)
            if doc_id in cfg.get("perm_mid_expand", []):
                yield {
                    "fid": f"{doc_id}:leaked",
                    "doc_id": doc_id,
                    "category": category,
                    "label": "SHOULD_NOT_EXIST",
                    "score": -1,
                }
                raise RuntimeError(f"perm_mid_stream_fail:{doc_id}:att={att}")
            if doc_id in cfg.get("transient_mid_expand", []) and att == 1:
                yield {
                    "fid": f"{doc_id}:stale_partial",
                    "doc_id": doc_id,
                    "category": category,
                    "label": "STALE_PARTIAL",
                    "score": -1,
                }
                raise RuntimeError(f"transient_mid_stream_fail:{doc_id}:att=1")
            for idx in range(2):
                yield {
                    "fid": f"{doc_id}:f{idx}",
                    "doc_id": doc_id,
                    "category": category,
                    "label": f"{enriched['tag']}:f{idx}",
                    "score": enriched["score"] + idx,
                }

        expand_findings = fg.op(_expand_findings, name="expand_findings", concurrency=8, retries=2, key="fid")

        # ── Phase A: High-Concurrency Chaos Run ──────────────────────────────
        print("\n=== Phase A: Async Chaos (concurrency=16/8, retries, timeouts, partial yields, multi-consumer) ===")
        try:
            initial_rows = [
                {"id": f"d{i:02d}", "category": ["legal", "med", "tech", "fin"][i % 4], "text": f"payload_document_{i:02d}"}
                for i in range(32)
            ]
            docs = p.table("docs", initial_rows, index=["category"])
            docs["enriched"] = enrich_doc(docs.id, docs.category, docs.text)
            findings = p.table(
                "findings",
                expand_findings(docs.id, docs.category, docs.enriched),
                index=["doc_id", "category"],
            )
            hp_findings = p.view(
                "hp_findings",
                """
                SELECT f._id, f.doc_id, f.category, f.label, f.score, d.text
                FROM findings f
                JOIN docs d ON f.doc_id = d._id
                """,
                store=True,
                index=["category"],
            )
            # Multi-writer unified feed: branch A = findings, branch B = healthy docs
            f_branch = p.view(
                "f_branch",
                "SELECT _id, doc_id, category, label AS summary FROM findings",
                store=True,
            )
            d_branch = p.view(
                "d_branch",
                "SELECT _id, _id AS doc_id, category, text AS summary FROM docs WHERE enriched IS NOT NULL",
                store=True,
            )
            feed = p.table("knowledge_feed", f_branch)
            feed = p.table("knowledge_feed", d_branch)

            t_a0 = time.monotonic()
            job_a = p.run(docs, findings, hp_findings, f_branch, d_branch, feed).wait()
            dt_a = time.monotonic() - t_a0
            print(f"  Phase A job status={job_a.status} in {dt_a:.2f}s")

            errs = p.sql("SELECT op, _id, attempts, error_type, message FROM fg.errors ORDER BY op, _id").to_pylist()
            print(f"  Phase A errors ({len(errs)}): {errs}")
            assert job_a.status == "partial", f"Expected status='partial', got {job_a.status}"

            # Check exact error set
            err_keys = {(e["op"], e["_id"]): e["attempts"] for e in errs}
            expected_errs = {
                ("enrich_doc", "d25"): 3,
                ("enrich_doc", "d29"): 3,
                ("expand_findings", "d21"): 2,
            }
            assert err_keys == expected_errs, f"Error mismatch: got {err_keys}, expected {expected_errs}"

            # Verify expand_findings NEVER ran on permanently failed upstream rows d25, d29!
            exp_att = _get_attempts(sdir, "expand")
            assert "d25" not in exp_att and "d29" not in exp_att, (
                f"expand_findings ran on failed upstream rows! exp_att={exp_att}"
            )
            # Verify retry attempt counts for transient failures & timeouts!
            enr_att = _get_attempts(sdir, "enrich")
            assert enr_att["d03"] == 2 and enr_att["d11"] == 2, f"Transient-1 attempts wrong: {enr_att}"
            assert enr_att["d07"] == 3, f"Transient-2 attempts wrong: {enr_att['d07']}"
            assert enr_att["d15"] == 2 and enr_att["d19"] == 2, f"Timeout-1 attempts wrong: {enr_att}"
            assert exp_att["d05"] == 2, f"Transient mid-stream expand attempts wrong: {exp_att['d05']}"

            # Verify ZERO leaked partial children and exact row counts!
            f_rows = assert_unique_ids(p, "findings")
            f_ids = {r["_id"] for r in f_rows}
            assert "d05:stale_partial" not in f_ids, "LEAKED stale partial child from retried 1->N attempt (d05:stale_partial)!"
            assert "d21:leaked" not in f_ids, "LEAKED partial child from failed 1->N attempt (d21:leaked)!"
            assert not any(r["doc_id"] in ("d25", "d29", "d21") for r in f_rows), "Found findings for failed parents!"

            # 32 docs - 2 failed enrich (d25, d29) - 1 failed expand (d21) = 29 parents * 2 = 58 findings
            assert len(f_rows) == 58, f"Expected 58 findings, got {len(f_rows)}"
            hp_rows = assert_unique_ids(p, "hp_findings")
            assert len(hp_rows) == 58, f"Expected 58 hp_findings, got {len(hp_rows)}"
            feed_rows = assert_unique_ids(p, "knowledge_feed")
            # 58 findings + 30 healthy docs (enriched IS NOT NULL) = 88 feed rows
            assert len(feed_rows) == 58 + 30, f"Expected 88 feed rows, got {len(feed_rows)}"

            # Also define unstored view over findings now and verify
            finding_counts = p.view(
                "finding_counts",
                "SELECT category AS _id, category, COUNT(*) AS cnt FROM findings GROUP BY category",
                store=False,
            )
            fc_sum = sum(r["cnt"] for r in p.sql("SELECT * FROM finding_counts").to_pylist())
            assert fc_sum == 58, f"Unstored view finding_counts sum={fc_sum} != 58"

            print(f"Phase A PASSED ({dt_a:.2f}s): partial status, exact 3 errors, 0 leaked partial yields, 58 findings, 88 feed rows")
            results.append(("Phase A", "PASS", f"partial in {dt_a:.2f}s, 58 findings, 88 feed rows, 0 leaks"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase A", "FAIL", f"{type(exc).__name__}: {exc}"))
            return results

        # ── Phase B: Recovery Rerun (Cache Hits on Succeeded, Retry ONLY Failed!) ──
        print("\n=== Phase B: Recovery Rerun (100% cache hits on succeeded, retry ONLY failed rows) ===")
        try:
            _clear_attempts(sdir)
            set_cfg({"phase": "recover", "version": 1})

            t_b0 = time.monotonic()
            job_b = p.run(docs, findings, hp_findings, f_branch, d_branch, feed).wait()
            dt_b = time.monotonic() - t_b0
            assert job_b.status == "succeeded", (
                f"Phase B recovery failed: {job_b.status}, errs={p.sql('SELECT * FROM fg.errors WHERE job = $1', [job_b.id]).to_pylist()}"
            )

            enr_b = _get_attempts(sdir, "enrich")
            exp_b = _get_attempts(sdir, "expand")
            print(f"  Phase B recomputed: enrich={enr_b}, expand={exp_b} in {dt_b:.2f}s")
            assert enr_b == {"d25": 1, "d29": 1}, f"Expected ONLY d25,d29 to run in enrich_doc, got {enr_b}"
            f_rows = assert_unique_ids(p, "findings")
            hp_rows = assert_unique_ids(p, "hp_findings")
            feed_rows = assert_unique_ids(p, "knowledge_feed")
            print(f"  Phase B counts: findings={len(f_rows)} (expected 64), hp_findings={len(hp_rows)}, feed={len(feed_rows)}")
            assert exp_b == {"d21": 1, "d25": 1, "d29": 1}, (
                f"Expected ONLY d21,d25,d29 to run in expand_findings, got {exp_b} (findings={len(f_rows)}/64)"
            )
            assert len(f_rows) == 64, f"Expected 64 findings, got {len(f_rows)}"
            assert len(hp_rows) == 64, f"Expected 64 hp_findings, got {len(hp_rows)}"
            assert len(feed_rows) == 64 + 32, f"Expected 96 feed rows, got {len(feed_rows)}"
            fc_sum = sum(r["cnt"] for r in p.sql("SELECT * FROM finding_counts").to_pylist())
            assert fc_sum == 64

            print(f"Phase B PASSED ({dt_b:.2f}s): 100% cache hits on succeeded rows, failed rows recovered, 64 findings, 96 feed rows")
            results.append(("Phase B", "PASS", f"recovered in {dt_b:.2f}s, only failed rows ran"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase B", "FAIL", f"{type(exc).__name__}: {exc}"))

        # ── Phase C: Sliced refresh={op: view} on 1->1 and 1->N + keep=[op] ──
        print("\n=== Phase C: Sliced refresh={op: view} (1->1 and 1->N) + keep=[op] ===")
        try:
            slice_view = p.view(
                "refresh_slice",
                "SELECT _id FROM docs WHERE _id IN ('d00', 'd01', 'd02', 'd03', 'd04')",
                store=False,
            )
            base_findings = len(p.sql("SELECT _id FROM findings").to_pylist())
            # 1. Sliced refresh on 1->1 enrich_doc with bumped config version=2!
            _clear_attempts(sdir)
            set_cfg({"phase": "slice11", "version": 2})
            job_c1 = p.run(
                docs, findings, hp_findings, f_branch, d_branch, feed,
                refresh={enrich_doc: slice_view},
            ).wait()
            assert job_c1.status == "succeeded", (
                f"Phase C1 sliced refresh 1->1 failed: {job_c1.status}, errs={p.sql('SELECT * FROM fg.errors WHERE job = $1', [job_c1.id]).to_pylist()}"
            )

            enr_c1 = _get_attempts(sdir, "enrich")
            exp_c1 = _get_attempts(sdir, "expand")
            print(f"  Phase C1 (slice refresh 1->1) ran: enrich={enr_c1}, expand={exp_c1}")
            expected_slice = {f"d{i:02d}": 1 for i in range(5)}
            assert enr_c1 == expected_slice, f"Sliced 1->1 refresh ran wrong rows: {enr_c1}"
            assert exp_c1 == expected_slice, f"Downstream 1->N ran wrong rows after 1->1 slice refresh: {exp_c1}"

            # Verify d00..d04 now have v2 labels and d05..d31 still have v1 labels!
            f_rows = assert_unique_ids(p, "findings")
            assert len(f_rows) == base_findings, f"findings count changed: {len(f_rows)} != {base_findings}"
            for r in f_rows:
                if r["doc_id"] in expected_slice:
                    assert r["label"].startswith("v2:"), f"Refreshed doc {r['doc_id']} still has old label: {r['label']}"
                else:
                    assert r["label"].startswith("v1:"), f"Unrefreshed doc {r['doc_id']} changed label: {r['label']}"

            c_bugs: list[str] = []
            # 2. Sliced refresh directly on 1->N expand_findings!
            _clear_attempts(sdir)
            job_c2 = p.run(
                findings, hp_findings, f_branch, feed,
                refresh={expand_findings: slice_view},
            ).wait()
            assert job_c2.status == "succeeded", (
                f"Phase C2 sliced refresh 1->N failed: {job_c2.status}, errs={p.sql('SELECT * FROM fg.errors WHERE job = $1', [job_c2.id]).to_pylist()}"
            )
            exp_c2 = _get_attempts(sdir, "expand")
            print(f"  Phase C2 (slice refresh 1->N) ran: {len(exp_c2)} parents (expected 5)")
            if exp_c2 != expected_slice:
                c_bugs.append(f"Sliced 1->N refresh ran {len(exp_c2)} parents instead of 5")
            assert len(assert_unique_ids(p, "findings")) == base_findings

            # 3. Code change + append 2 new docs + keep=[enrich_doc_v2]!
            _clear_attempts(sdir)
            set_cfg({"phase": "keep", "version": 3})

            async def _enrich_doc_v2(doc_id: str, category: str, text: str) -> dict:
                _next_attempt("enrich_v2", doc_id)
                await asyncio.sleep(0.02)
                return {
                    "doc_id": doc_id,
                    "cat": category,
                    "score": len(text) * 100,
                    "tag": f"v3_newcode:{doc_id}",
                }

            enrich_doc_v2 = fg.op(_enrich_doc_v2, name="enrich_doc", concurrency=16, retries=3, timeout=0.5)
            docs["enriched"] = enrich_doc_v2(docs.id, docs.category, docs.text)
            docs.append([
                {"id": "d32", "category": "tech", "text": "brand_new_doc_32"},
                {"id": "d33", "category": "fin", "text": "brand_new_doc_33"},
            ])
            job_c3 = p.run(
                docs, findings, hp_findings, f_branch, d_branch, feed,
                keep=[enrich_doc_v2],
            ).wait()
            assert job_c3.status == "succeeded", (
                f"Phase C3 keep failed: {job_c3.status}, errs={p.sql('SELECT * FROM fg.errors WHERE job = $1', [job_c3.id]).to_pylist()}"
            )
            enr_v2 = _get_attempts(sdir, "enrich_v2")
            print(f"  Phase C3 (keep=[enrich_doc_v2]) ran: enrich_v2={enr_v2}")
            assert enr_v2 == {"d32": 1, "d33": 1}, f"keep=[op] unexpectedly ran old rows: {enr_v2}"
            d_map = {r["_id"]: r["enriched"] for r in assert_unique_ids(p, "docs")}
            assert d_map["d32"]["tag"] == "v3_newcode:d32"
            assert d_map["d33"]["tag"] == "v3_newcode:d33"
            assert d_map["d10"]["tag"] == "v1:d10", f"keep=[op] overwrote kept d10: {d_map['d10']}"
            assert d_map["d00"]["tag"] == "v2:d00", f"keep=[op] overwrote kept d00: {d_map['d00']}"
            f_c3 = assert_unique_ids(p, "findings")
            kf_c3 = assert_unique_ids(p, "knowledge_feed")
            print(f"  Phase C3 counts: findings={len(f_c3)} (base+4={base_findings + 4}, full=68), feed={len(kf_c3)}")
            assert len(f_c3) == base_findings + 4, f"findings={len(f_c3)} != {base_findings + 4}"
            assert len(kf_c3) == base_findings + 4 + 34, f"feed={len(kf_c3)} != {base_findings + 4 + 34}"

            if c_bugs:
                print(f"Phase C3 keep=[op] PASSED, but Phase C2 failed: {c_bugs}")
                results.append(("Phase C", "FAIL", "; ".join(c_bugs)))
            else:
                print("Phase C PASSED: sliced refresh (1->1 and 1->N) and keep=[op] verified with exact counts & 0 duplicates")
                results.append(("Phase C", "PASS", "slice refresh 1->1 & 1->N + keep=[op], 68 findings, 102 feed rows"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase C", "FAIL", f"{type(exc).__name__}: {exc}"))

    elapsed = time.monotonic() - t0
    print(f"\n=== Pipeline 3 Summary ({elapsed:.2f}s) ===")
    for phase, status, detail in results:
        print(f"  [{status}] {phase}: {detail}")
    return results


if __name__ == "__main__":
    res = run_pipeline3()
    if any(s != "PASS" for _, s, _ in res):
        raise SystemExit(1)
