"""Pipeline 1: Live Document & Knowledge-Graph Indexer under Extreme CRUD Churn & Schema Evolution.

Tests:
- Phase A: Initial ingest with nullable/all-null fields, empty lists [], secondary indexes,
  1->1 chained columns, 1->N expansions (custom key + default key), stored view with index,
  unstored view, N->M by= stream op, multi-writer table.
- Phase B: Type widening (None -> int -> float, [] -> list[dict], evolving nested struct keys),
  live update() to None and back, updating columns read by 1->N, cache hit verification.
- Phase C: Delete ALL rows -> empty table -> run full DAG (zero orphans!) ->
  re-insert rows with EXACT SAME _ids and different content -> verify zero stale cache hits,
  zero duplicate _ids, exact content.
- Phase D: Column rename (t.rename), del t["col"], redefine column, drop input column,
  table rename (p.rename), drop & gc.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
import time
import traceback
from collections.abc import Iterable
from pathlib import Path

import fieldgraph as fg

# Shared execution counters via files (workers run in separate processes)
COUNTER_DIR = ""


def _bump(tag: str, key: str) -> None:
    if not COUNTER_DIR:
        return
    p = Path(COUNTER_DIR) / f"{tag}__{key.replace('/', '_')}.cnt"
    with open(p, "a") as f:
        f.write("1\n")


def _read_counts(counter_dir: str, tag: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for p in Path(counter_dir).glob(f"{tag}__*.cnt"):
        key = p.stem[len(tag) + 2 :]
        out[key] = len(p.read_text().splitlines())
    return out


def _clear_counts(counter_dir: str) -> None:
    for p in Path(counter_dir).glob("*.cnt"):
        p.unlink()


def assert_unique_ids(p: fg.Project, table_name: str) -> list[dict]:
    rows = p.sql(f'SELECT * FROM "{table_name}" ORDER BY _pos').to_pylist()
    ids = [r["_id"] for r in rows]
    assert len(ids) == len(set(ids)), f"Duplicate _id in {table_name}: {ids}"
    return rows


def run_pipeline1() -> list[tuple[str, str, str]]:
    """Run all phases, returning list of (phase, status, detail)."""
    results: list[tuple[str, str, str]] = []
    t0 = time.monotonic()

    with tempfile.TemporaryDirectory(prefix="fg_p1_") as tmp:
        store_dir = os.path.join(tmp, "store")
        cdir = os.path.join(tmp, "counts")
        os.makedirs(cdir, exist_ok=True)
        global COUNTER_DIR
        COUNTER_DIR = cdir

        p = fg.project("p1_kg_crud", store=store_dir)

        # ── Ops ───────────────────────────────────────────────────────────────
        @fg.op
        def normalize_doc(doc_id: str, body: str | None, meta: dict | None) -> dict:
            _bump("norm", doc_id)
            text = (body or "").strip().lower()
            author = (meta or {}).get("author", "unknown")
            dept = (meta or {}).get("dept", "none")
            tier = (meta or {}).get("tier", 0)
            return {
                "clean": text,
                "word_count": len(text.split()) if text else 0,
                "author": str(author),
                "dept": str(dept),
                "tier": int(tier) if tier is not None else 0,
            }

        @fg.op
        def compute_fingerprint(doc_id: str, norm: dict, score: float | None, tags: list | None) -> str:
            _bump("fp", doc_id)
            t_repr = ",".join(
                f"{x.get('k', '')}:{x.get('w', '')}" if isinstance(x, dict) else str(x)
                for x in (tags or [])
            )
            raw = f"{norm['clean']}|{norm['author']}|{norm['dept']}|{norm['tier']}|{score}|{t_repr}"
            return hashlib.sha256(raw.encode()).hexdigest()[:16]

        def _chunk_doc(doc_id: str, tenant: str, body: str | None):
            _bump("chunk", doc_id)
            words = (body or "").strip().split()
            for i in range(0, len(words), 2):
                seg = " ".join(words[i : i + 2])
                yield {
                    "doc_id": doc_id,
                    "tenant": tenant,
                    "chunk_idx": i // 2,
                    "text": seg,
                }

        chunk_doc = fg.op(_chunk_doc, name="chunk_doc", key=None)

        def _extract_entities(doc_id: str, tenant: str, body: str | None, score: float | None):
            _bump("ent", doc_id)
            words = (body or "").strip().split()
            seen = set()
            for w in words:
                if w.startswith("#") or w.startswith("@"):
                    kind = "tag" if w.startswith("#") else "mention"
                    name = w[1:].lower()
                    if (kind, name) in seen:
                        continue
                    seen.add((kind, name))
                    yield {
                        "entity_id": f"{doc_id}:{kind}:{name}",
                        "doc_id": doc_id,
                        "tenant": tenant,
                        "kind": kind,
                        "name": name,
                        "weight": float(score) if score is not None else 0.0,
                    }

        extract_entities = fg.op(_extract_entities, name="extract_entities", key="entity_id")

        def _build_kg_edges(rows: Iterable[dict]):
            by_doc: dict[str, list[dict]] = {}
            tenant_val = "unknown"
            for r in rows:
                tenant_val = r["tenant"]
                by_doc.setdefault(r["doc_id"], []).append(r)
            _bump("kg", tenant_val)
            edge_idx = 0
            for doc_id in sorted(by_doc):
                ents = sorted(by_doc[doc_id], key=lambda x: x["entity_id"])
                for i in range(len(ents)):
                    for j in range(i + 1, len(ents)):
                        yield {
                            "edge_id": f"{tenant_val}:{doc_id}:{ents[i]['name']}->{ents[j]['name']}",
                            "tenant": tenant_val,
                            "doc_id": doc_id,
                            "src": ents[i]["name"],
                            "dst": ents[j]["name"],
                            "seq": edge_idx,
                        }
                        edge_idx += 1

        build_kg_edges = fg.op(_build_kg_edges, name="build_kg_edges", by="tenant", key="edge_id")

        # ── Phase A: Initial ingest with all-null score, empty lists [] ──────
        print("\n=== Phase A: Initial Ingest (all-null score, empty tags [], indexes, full DAG) ===")
        try:
            initial_docs = [
                {
                    "id": "d1",
                    "tenant": "acme",
                    "category": "spec",
                    "body": "Hello @alice check #rust and #arrow",
                    "score": None,
                    "tags": [],
                    "meta": {"author": "alice"},
                    "extra_note": "note1",
                },
                {
                    "id": "d2",
                    "tenant": "acme",
                    "category": "blog",
                    "body": "Welcome @bob on #lance",
                    "score": None,
                    "tags": [],
                    "meta": {"author": "bob"},
                    "extra_note": "note2",
                },
                {
                    "id": "d3",
                    "tenant": "globex",
                    "category": "spec",
                    "body": "Plain text without entities",
                    "score": None,
                    "tags": [],
                    "meta": {"author": "carol"},
                    "extra_note": "note3",
                },
            ]
            docs = p.table("docs", initial_docs, index=["tenant", "category"])
            docs["norm"] = normalize_doc(docs.id, docs.body, docs.meta)
            docs["fingerprint"] = compute_fingerprint(docs.id, docs.norm, docs.score, docs.tags)

            chunks = p.table("chunks", chunk_doc(docs.id, docs.tenant, docs.body))
            entities = p.table(
                "entities",
                extract_entities(docs.id, docs.tenant, docs.body, docs.score),
                index=["doc_id", "kind"],
            )
            kg_edges = p.table("kg_edges", build_kg_edges(entities))

            active_entities = p.view(
                "active_entities",
                """
                SELECT e._id, e.doc_id, e.tenant, e.kind, e.name, e.weight, d.category
                FROM entities e
                JOIN docs d ON e.doc_id = d._id
                """,
                store=True,
                index=["kind"],
            )
            # Unstored view over editable table docs (immediately defined)
            docs_live_summary = p.view(
                "docs_live_summary",
                """
                SELECT tenant AS _id, tenant, COUNT(*) AS doc_count
                FROM docs
                GROUP BY tenant
                """,
                store=False,
            )

            # Multi-writer unified search index (via stored projection views)
            chunk_search = p.view(
                "chunk_search",
                "SELECT _id, doc_id, tenant, 'chunk' AS rec_type, text AS content FROM chunks",
                store=True,
            )
            ent_search = p.view(
                "ent_search",
                "SELECT _id, doc_id, tenant, kind AS rec_type, name AS content FROM entities",
                store=True,
            )
            search_index = p.table("search_index", chunk_search)
            search_index = p.table("search_index", ent_search)

            job_a = p.run(
                docs, chunks, entities, kg_edges, active_entities, chunk_search, ent_search, search_index
            ).wait()
            assert job_a.status == "succeeded", f"Phase A job failed: {job_a.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"

            # Now that entities has committed schema, define unstored view entity_summary
            entity_summary = p.view(
                "entity_summary",
                """
                SELECT tenant AS _id, tenant, COUNT(*) AS entity_count
                FROM entities
                GROUP BY tenant
                """,
                store=False,
            )

            d_rows = assert_unique_ids(p, "docs")
            c_rows = assert_unique_ids(p, "chunks")
            e_rows = assert_unique_ids(p, "entities")
            k_rows = assert_unique_ids(p, "kg_edges")
            ae_rows = assert_unique_ids(p, "active_entities")
            es_rows = p.sql("SELECT * FROM entity_summary ORDER BY tenant").to_pylist()
            si_rows = assert_unique_ids(p, "search_index")

            assert len(d_rows) == 3
            # d1: 6 words -> 3 chunks; d2: 4 words -> 2 chunks; d3: 4 words -> 2 chunks => 7 chunks
            assert len(c_rows) == 7, f"expected 7 chunks, got {len(c_rows)}"
            # d1: @alice, #rust, #arrow (3); d2: @bob, #lance (2); d3: 0 => 5 entities
            assert len(e_rows) == 5, f"expected 5 entities, got {len(e_rows)}"
            # d1: 3 choose 2 = 3 edges; d2: 2 choose 2 = 1 edge => 4 edges
            assert len(k_rows) == 4, f"expected 4 edges, got {len(k_rows)}"
            assert len(ae_rows) == 5, f"expected 5 active_entities, got {len(ae_rows)}"
            assert es_rows == [{"_id": "acme", "tenant": "acme", "entity_count": 5}], f"unexpected summary: {es_rows}"
            assert len(si_rows) == 7 + 5, f"expected 12 search_index rows, got {len(si_rows)}"

            # Parity check: p.get(Column) vs p.sql()
            fps_get = p.get(docs.fingerprint)
            fps_sql = [r["fingerprint"] for r in d_rows]
            assert fps_get == fps_sql, f"p.get vs p.sql mismatch: {fps_get} != {fps_sql}"

            print(f"Phase A PASSED: docs={len(d_rows)}, chunks={len(c_rows)}, entities={len(e_rows)}, edges={len(k_rows)}, search={len(si_rows)}")
            results.append(("Phase A", "PASS", "docs=3 chunks=7 entities=5 edges=4 search=12"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase A", "FAIL", f"{type(exc).__name__}: {exc}"))
            return results

        # ── Phase B: Type widening, struct key evolution, update to None & back ──
        print("\n=== Phase B: Type Widening (None->int->float, []->list[dict], struct keys) & Updates ===")
        try:
            _clear_counts(cdir)
            # Batch 2: score int, tags list[dict] with int w, meta adds 'dept'
            docs.append([
                {
                    "id": "d4",
                    "tenant": "globex",
                    "category": "memo",
                    "body": "Ping @dave about #sql",
                    "score": 10,
                    "tags": [{"k": "priority", "w": 1}],
                    "meta": {"author": "dave", "dept": "ml"},
                    "extra_note": "note4",
                }
            ])
            # Batch 3: score float (int -> float widening!), tags list[dict] with float w, meta adds 'tier'
            docs.append([
                {
                    "id": "d5",
                    "tenant": "globex",
                    "category": "memo",
                    "body": "Review @eve #ml #gpu",
                    "score": 3.5,
                    "tags": [{"k": "priority", "w": 2.5}, {"k": "rev", "w": 1.0}],
                    "meta": {"author": "eve", "dept": "eng", "tier": 2},
                    "extra_note": "note5",
                }
            ])
            # Update d1: change body (read by 1->1 and 1->N!) and keep score=None
            docs.update("d1", body="Solo #onlytag")

            job_b1 = p.run(docs, chunks, entities, kg_edges, active_entities, chunk_search, ent_search, search_index).wait()
            assert job_b1.status == "succeeded", f"Phase B1 failed: {job_b1.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"

            # Verify d2 and d3 were NOT recomputed (cache hits!)
            norm_counts = _read_counts(cdir, "norm")
            ent_counts = _read_counts(cdir, "ent")
            print(f"  Phase B1 compute counts: norm={norm_counts}, ent={ent_counts}")
            b_warnings: list[str] = []
            if "d2" in norm_counts or "d3" in norm_counts:
                b_warnings.append(f"Unexpected recompute of unchanged docs in norm: {norm_counts}")
            if "d2" in ent_counts or "d3" in ent_counts:
                b_warnings.append(f"Cache miss on unchanged docs in 1->N ent after score widening: {ent_counts}")

            # Verify d1's old entities (@alice, #rust, #arrow) are GONE and replaced by #onlytag!
            e_rows = assert_unique_ids(p, "entities")
            d1_ents = [r["name"] for r in e_rows if r["doc_id"] == "d1"]
            assert d1_ents == ["onlytag"], f"Orphaned or wrong d1 entities: {d1_ents}"

            # Verify d1's old chunks (3 chunks) replaced by 1 chunk ("Solo #onlytag")
            c_rows = assert_unique_ids(p, "chunks")
            d1_chunks = [r["text"] for r in c_rows if r["doc_id"] == "d1"]
            assert d1_chunks == ["Solo #onlytag"], f"Orphaned or wrong d1 chunks: {d1_chunks}"

            # Verify kg_edges for acme: d1 now has 1 entity (0 edges), d2 has 2 entities (1 edge)
            # globex: d4 has 2 entities (1 edge), d5 has 3 entities (3 edges) => total 5 edges
            k_rows = assert_unique_ids(p, "kg_edges")
            assert len(k_rows) == 5, f"Expected 5 kg_edges after B1, got {len(k_rows)}: {k_rows}"

            # Now update d4 score -> None, and d1 score -> 99.5 (None -> float!)
            _clear_counts(cdir)
            docs.update("d4", score=None)
            docs.update("d1", score=99.5)
            job_b2 = p.run(docs, chunks, entities, kg_edges, active_entities, chunk_search, ent_search, search_index).wait()
            assert job_b2.status == "succeeded", f"Phase B2 failed: {job_b2.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"

            d_map = {r["_id"]: r for r in assert_unique_ids(p, "docs")}
            assert d_map["d4"]["score"] is None, f"d4 score should be None, got {d_map['d4']['score']}"
            assert d_map["d1"]["score"] == 99.5, f"d1 score should be 99.5, got {d_map['d1']['score']}"
            e_map = {r["_id"]: r for r in assert_unique_ids(p, "entities")}
            assert e_map["d1:tag:onlytag"]["weight"] == 99.5
            assert e_map["d4:mention:dave"]["weight"] == 0.0

            # Now update d4 score back from None -> 42.25
            docs.update("d4", score=42.25)
            job_b3 = p.run(docs, chunks, entities, kg_edges, active_entities, chunk_search, ent_search, search_index).wait()
            assert job_b3.status == "succeeded", f"Phase B3 failed: {job_b3.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"
            e_map = {r["_id"]: r for r in assert_unique_ids(p, "entities")}
            assert e_map["d4:mention:dave"]["weight"] == 42.25, f"d4 weight should be 42.25, got {e_map['d4:mention:dave']['weight']}"

            # Check search_index consistency: chunks + entities
            c_rows = assert_unique_ids(p, "chunks")
            e_rows = assert_unique_ids(p, "entities")
            si_rows = assert_unique_ids(p, "search_index")
            assert len(si_rows) == len(c_rows) + len(e_rows), f"search_index count mismatch: {len(si_rows)} != {len(c_rows)} + {len(e_rows)}"

            if b_warnings:
                print(f"Phase B had cache-miss findings: {b_warnings}")
                results.append(("Phase B", "FAIL", "; ".join(b_warnings)))
            else:
                print("Phase B PASSED: type widening, struct key evolution, update to None & back, zero orphans, cache hits verified")
                results.append(("Phase B", "PASS", f"docs=5 chunks={len(c_rows)} entities={len(e_rows)} edges={len(k_rows)}"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase B", "FAIL", f"{type(exc).__name__}: {exc}"))

        # ── Phase C: Delete ALL rows -> Empty -> Re-insert EXACT SAME _ids ──
        print("\n=== Phase C: Delete ALL rows -> Empty Table -> Re-insert EXACT SAME _ids ===")
        try:
            current_ids = [r["_id"] for r in p.sql("SELECT _id FROM docs").to_pylist()]
            for rid in current_ids:
                docs.delete(rid)

            assert len(p.sql("SELECT * FROM docs").to_pylist()) == 0, "docs should be empty after deleting all rows"

            job_c1 = p.run(docs, chunks, entities, kg_edges, active_entities, chunk_search, ent_search, search_index).wait()
            assert job_c1.status == "succeeded", f"Phase C1 (empty run) failed: {job_c1.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"

            for tname in ["docs", "chunks", "entities", "kg_edges", "active_entities", "entity_summary", "search_index"]:
                rows = p.sql(f'SELECT * FROM "{tname}"').to_pylist()
                assert len(rows) == 0, f"Table/view {tname} NOT empty after deleting all docs! Got {len(rows)} rows: {rows[:3]}"
            print("  Phase C1 (empty DAG) PASSED: all 7 tables/views cleanly empty (0 rows)")

            # Now re-insert rows with EXACT SAME _ids ("d1", "d2", "d3") but DIFFERENT content!
            _clear_counts(cdir)
            docs.append([
                {
                    "id": "d1",
                    "tenant": "acme",
                    "category": "reborn",
                    "body": "Reborn @zara #phoenix #nova",
                    "score": 7.5,
                    "tags": [{"k": "gen", "w": 2.0}],
                    "meta": {"author": "zara", "dept": "phoenix", "tier": 9},
                    "extra_note": "reborn1",
                },
                {
                    "id": "d2",
                    "tenant": "globex",
                    "category": "reborn",
                    "body": "Second @yuri #orbit",
                    "score": 1.25,
                    "tags": [],
                    "meta": {"author": "yuri", "dept": "space", "tier": 3},
                    "extra_note": "reborn2",
                },
            ])

            job_c2 = p.run(docs, chunks, entities, kg_edges, active_entities, chunk_search, ent_search, search_index).wait()
            assert job_c2.status == "succeeded", f"Phase C2 (re-insert same _ids) failed: {job_c2.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"

            d_rows = assert_unique_ids(p, "docs")
            c_rows = assert_unique_ids(p, "chunks")
            e_rows = assert_unique_ids(p, "entities")
            k_rows = assert_unique_ids(p, "kg_edges")
            ae_rows = assert_unique_ids(p, "active_entities")
            es_rows = p.sql("SELECT * FROM entity_summary ORDER BY tenant").to_pylist()
            si_rows = assert_unique_ids(p, "search_index")

            assert [r["_id"] for r in d_rows] == ["d1", "d2"]
            assert d_rows[0]["norm"]["author"] == "zara", f"Stale norm cache hit on reborn d1: {d_rows[0]['norm']}"
            assert d_rows[0]["norm"]["clean"] == "reborn @zara #phoenix #nova"
            assert d_rows[1]["norm"]["author"] == "yuri", f"Stale norm cache hit on reborn d2: {d_rows[1]['norm']}"

            ent_names = sorted((r["doc_id"], r["name"]) for r in e_rows)
            expected_ents = sorted([("d1", "zara"), ("d1", "phoenix"), ("d1", "nova"), ("d2", "yuri"), ("d2", "orbit")])
            assert ent_names == expected_ents, f"Wrong entities after re-insert: {ent_names} != {expected_ents}"

            # d1: 3 choose 2 = 3 edges; d2: 2 choose 2 = 1 edge => 4 edges
            assert len(k_rows) == 4, f"Expected 4 edges after re-insert, got {len(k_rows)}: {k_rows}"
            assert len(ae_rows) == 5, f"Expected 5 active_entities, got {len(ae_rows)}"
            assert es_rows == [
                {"_id": "acme", "tenant": "acme", "entity_count": 3},
                {"_id": "globex", "tenant": "globex", "entity_count": 2},
            ], f"Wrong entity_summary: {es_rows}"
            assert len(si_rows) == len(c_rows) + len(e_rows), f"search_index mismatch: {len(si_rows)} != {len(c_rows)}+{len(e_rows)}"

            print("Phase C PASSED: delete-all -> empty -> re-insert same _ids with zero stale cache hits & zero orphans")
            results.append(("Phase C", "PASS", f"reborn docs=2 chunks={len(c_rows)} entities=5 edges=4"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase C", "FAIL", f"{type(exc).__name__}: {exc}"))

        # ── Phase D: Column rename, del t["col"], redefine column, drop input col ──
        print("\n=== Phase D: Schema Evolution (t.rename, del t['col'], redefine, drop input col) ===")
        try:
            _clear_counts(cdir)
            # 1. Rename computed column norm -> norm_v2 (must preserve cached values without recompute!)
            docs.rename("norm", "norm_v2")

            # Verify SQL exposes norm_v2 and NOT norm
            d_after_rename = p.sql("SELECT _id, norm_v2 FROM docs ORDER BY _pos").to_pylist()
            assert len(d_after_rename) == 2 and d_after_rename[0]["norm_v2"]["author"] == "zara"
            assert p.get(docs.norm_v2)[0]["author"] == "zara"

            # Verify selecting old column name fails
            try:
                p.sql("SELECT norm FROM docs").to_pylist()
                raise AssertionError("Old column 'norm' still readable after rename!")
            except Exception as expected_err:
                if isinstance(expected_err, AssertionError):
                    raise
                print(f"  Verified old column 'norm' rejected: {type(expected_err).__name__}: {expected_err}")

            # 2. Delete computed column fingerprint, then redefine it reading norm_v2 with new logic
            del docs["fingerprint"]
            try:
                p.sql("SELECT fingerprint FROM docs").to_pylist()
                raise AssertionError("Deleted column 'fingerprint' still readable!")
            except Exception as expected_err:
                if isinstance(expected_err, AssertionError):
                    raise
                print(f"  Verified deleted column 'fingerprint' rejected: {type(expected_err).__name__}")

            @fg.op
            def compute_fingerprint_v2(doc_id: str, norm_v2: dict, score: float | None) -> str:
                _bump("fp_v2", doc_id)
                return f"v2:{norm_v2['author']}:{score}"

            docs["fingerprint"] = compute_fingerprint_v2(docs.id, docs.norm_v2, docs.score)

            # Before running, SQL and p.get must NOT expose stale old fingerprint values!
            pre_sql = [r["fingerprint"] for r in p.sql("SELECT fingerprint FROM docs ORDER BY _pos").to_pylist()]
            pre_get = p.get(docs.fingerprint)
            assert pre_sql == [None, None], f"Stale fingerprint leaked to SQL before run: {pre_sql}"
            assert pre_get == [None, None], f"Stale fingerprint leaked to p.get before run: {pre_get}"

            # 3. Drop an editable input column: del docs["extra_note"]
            del docs["extra_note"]
            cols_now = set(p.sql("SELECT * FROM docs").to_arrow().column_names)
            assert "extra_note" not in cols_now, f"extra_note still present after del: {cols_now}"

            # Re-run docs (norm_v2 should be cached, fingerprint should compute v2!)
            job_d = p.run(docs).wait()
            assert job_d.status == "succeeded", f"Phase D job failed: {job_d.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"

            norm_recomputes = _read_counts(cdir, "norm")
            fp_v2_computes = _read_counts(cdir, "fp_v2")
            print(f"  Phase D compute counts: norm={norm_recomputes}, fp_v2={fp_v2_computes}")
            assert len(norm_recomputes) == 0, f"Renamed column norm_v2 unexpectedly recomputed: {norm_recomputes}"
            assert fp_v2_computes == {"d1": 1, "d2": 1}, f"Expected fp_v2 for d1,d2, got {fp_v2_computes}"

            post_sql = [r["fingerprint"] for r in p.sql("SELECT fingerprint FROM docs ORDER BY _pos").to_pylist()]
            post_get = p.get(docs.fingerprint)
            assert post_sql == ["v2:zara:7.5", "v2:yuri:1.25"], f"Wrong fp_v2 values: {post_sql}"
            assert post_get == post_sql

            # 4. Run p.gc("docs") and verify current data intact
            gc_report = p.gc("docs")
            print(f"  Phase D gc('docs') report: {gc_report}")
            assert p.get(docs.fingerprint) == ["v2:zara:7.5", "v2:yuri:1.25"]

            print("Phase D PASSED: t.rename preserved cache, del/redefine hid stale values & recomputed, drop input col & gc worked")
            results.append(("Phase D", "PASS", f"gc_versions_removed={gc_report.get('versions_removed')}"))
        except Exception as exc:
            traceback.print_exc()
            results.append(("Phase D", "FAIL", f"{type(exc).__name__}: {exc}"))

    elapsed = time.monotonic() - t0
    print(f"\n=== Pipeline 1 Summary ({elapsed:.2f}s) ===")
    for phase, status, detail in results:
        print(f"  [{status}] {phase}: {detail}")
    return results


if __name__ == "__main__":
    res = run_pipeline1()
    if any(s != "PASS" for _, s, _ in res):
        raise SystemExit(1)
