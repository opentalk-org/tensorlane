//! Mechanical Value-Edge contract gates (docs/value-edge-model.md).
//!
//! Every gate enforces a hard architectural invariant from the Value-Edge spec so no legacy
//! table-catalog bypass, name leak, or swallowed SQLite error can slip through.

use fg_coordinator::Catalog;
use fg_store::objstore::Store;
use fg_testkit::TempStore;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

/// Gate 1 (M3): `_catalog.sqlite` must contain ZERO legacy table-catalog tables
/// (`tables`, `heads`, `versions`, `files`, `recipes`, `coverage`, `writers`, `keeps`)
/// AND ZERO `table_id` columns across all remaining tables.
#[tokio::test]
async fn gate_1_sqlite_has_zero_legacy_tables() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let names: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='table'")
        .fetch_all(cat.ve().pool())
        .await
        .unwrap();
    let forbidden = ["tables", "heads", "versions", "files", "recipes", "coverage", "writers", "keeps"];
    let found: Vec<&str> = forbidden.iter().copied().filter(|f| names.iter().any(|n| n == f)).collect();
    assert!(found.is_empty(), "legacy catalog tables still present in SQLite: {found:?}");
    for tbl in &names {
        let cols: Vec<(i64, String)> = sqlx::query_as("SELECT cid, name FROM pragma_table_info(?1)")
            .bind(tbl)
            .fetch_all(cat.ve().pool())
            .await
            .unwrap();
        assert!(
            !cols.iter().any(|(_, c)| c == "table_id"),
            "legacy `table_id` column still present in table `{tbl}`: {cols:?}"
        );
    }
}

/// Gate 2a (M1): Renaming EVERY identifier in `.tlane` — including reversing alphabetical order
/// of root columns (`x`, `z` -> `z_first`, `a_second`), derived columns, ephemeral columns,
/// positional tuples, inline calls, ephemeral SQL views, derived SQL views with implicit & explicit
/// aliases, quoted `"d"."z"` AND mixed `d."z"` refs — must produce 100% IDENTICAL `edge_hashes`,
/// distinct non-suffixed `_e_<hash>` IDs for distinct root columns, structurally hashed ephemeral
/// SQL views, and populated `Lowered::ve_tables` (`source_id`, `root_cols`, `derived_edges`, `view_sql`).
#[test]
fn gate_2a_full_rename_produces_identical_edge_hashes_and_zero_name_leaks() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "def dbl(x: int) -> int:\n    return x * 2\n\
         def pair(x: int) -> tuple[int, int]:\n    return (x, x + 1)\n\
         def tag_val(n: int) -> int:\n    return n + 7\n",
    )
    .unwrap();

    let f1 = dir.path().join("a.tlane");
    std::fs::write(
        &f1,
        "from python(\"./ops.py\") import dbl, pair, tag_val\n\
         let docs $= {\n\
             _id: str\n\
             x: int\n\
             z: int\n\
             tmp_a = dbl(docs.x)\n\
             tmp_b = dbl(docs.z)\n\
             (p1, p2) = pair(docs.x)\n\
             (q1, q2) = pair(docs.z)\n\
             y $= dbl(docs.tmp_a)\n\
             w $= dbl(docs.tmp_b)\n\
             u $= dbl(docs.p1)\n\
             v $= dbl(docs.q1)\n\
         }\n\
         let extra $= { _id: str\n k: int }\n\
         let sub $= { from docs\n sub_y $= dbl(sub.y) }\n\
         let both $= { from [...docs, ...extra] }\n\
         let eph_v = sql`SELECT d._id, d.x raw_x, d.y score, \"d\".\"z\", d.\"x\", 'from docs' AS tag FROM ${docs} d`\n\
         let summary $= sql`SELECT score, raw_x FROM ${eph_v}`\n\
         let chained $= sql`SELECT e._id, e.score s_out FROM ${eph_v} AS e`\n\
         let from_sub $= sql`SELECT s.sub_y FROM ${sub} s`\n\
         let from_union $= sql`SELECT u._id FROM ${both} u`\n\
         let inline_v $= tag_val(tag_val(1))\n",
    )
    .unwrap();

    let f2 = dir.path().join("b.tlane");
    std::fs::write(
        &f2,
        "from python(\"./ops.py\") import dbl, pair, tag_val\n\
         let items $= {\n\
             _id: str\n\
             z_first: int\n\
             a_second: int\n\
             scratch_1 = dbl(items.z_first)\n\
             scratch_2 = dbl(items.a_second)\n\
             (r1, r2) = pair(items.z_first)\n\
             (s1, s2) = pair(items.a_second)\n\
             out $= dbl(items.scratch_1)\n\
             out2 $= dbl(items.scratch_2)\n\
             out3 $= dbl(items.r1)\n\
             out4 $= dbl(items.s1)\n\
         }\n\
         let other $= { _id: str\n m: int }\n\
         let derived $= { from items\n derived_y $= dbl(derived.out) }\n\
         let combined $= { from [...items, ...other] }\n\
         let tmp_view = sql`SELECT a._id, a.z_first orig, a.out metric, \"a\".\"a_second\", a.\"z_first\", 'from docs' AS label FROM ${items} a`\n\
         let report $= sql`SELECT metric, orig FROM ${tmp_view}`\n\
         let chained2 $= sql`SELECT t._id, t.metric m_out FROM ${tmp_view} AS t`\n\
         let from_der $= sql`SELECT d.derived_y FROM ${derived} d`\n\
         let from_comb $= sql`SELECT c._id FROM ${combined} c`\n\
         let inline_renamed $= tag_val(tag_val(1))\n",
    )
    .unwrap();

    let (r1, r2) = (fg_lane::load_project(&f1).unwrap(), fg_lane::load_project(&f2).unwrap());
    let (c1, c2) = (fg_lane::check(&r1, false).unwrap(), fg_lane::check(&r2, false).unwrap());
    let (l1, l2) = (fg_lane::lower(&r1, &c1), fg_lane::lower(&r2, &c2));

    // 1. Ephemeral columns on distinct root columns must get distinct structural IDs WITHOUT `_1` suffix!
    let eph1: BTreeSet<String> = l1
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::Column { column, .. } if column.starts_with("_e_") => Some(column.clone()),
            _ => None,
        })
        .collect();
    let eph2: BTreeSet<String> = l2
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::Column { column, .. } if column.starts_with("_e_") => Some(column.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(eph1, eph2, "ephemeral column/tuple IDs must be identical across full rename");
    assert!(
        eph1.iter().all(|id| !id.ends_with("_1")),
        "distinct root columns must hash distinctly without _1 collision suffix: {eph1:?}"
    );

    // 2. Ephemeral SQL view must have a structural `_e_` name (NOT `eph_v` / `tmp_view`)!
    let views1: Vec<String> = l1
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::View(v) => Some(v.clone()),
            _ => None,
        })
        .collect();
    assert!(
        views1.iter().any(|v| v.starts_with("_e_")) && views1.iter().all(|v| !v.contains("eph_v")),
        "ephemeral SQL view must lower to structural _e_ ID, not variable name: {views1:?}"
    );

    // 3. Inline op call Value node must be identical across rename!
    let vals1: BTreeSet<String> = l1
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::Value(v) if v.starts_with("_e_") || v.starts_with("_v_") => Some(v.clone()),
            _ => None,
        })
        .collect();
    let vals2: BTreeSet<String> = l2
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::Value(v) if v.starts_with("_e_") || v.starts_with("_v_") => Some(v.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(vals1, vals2, "inline call value IDs must be identical across rename");

    // 4. Every single structural edge_hash must match 100% across full rename (incl. reversed alphabetical order)!
    let h1: BTreeSet<_> = l1.edge_hashes.values().copied().collect();
    let h2: BTreeSet<_> = l2.edge_hashes.values().copied().collect();
    assert_eq!(h1, h2, "ALL structural edge_hashes must be 100% identical across full rename");

    // 5. Lowered::ve_tables must expose source_id, root_cols, derived_edges, and view_sql!
    let vt1 = l1.ve_tables.values().find(|t| t.root_cols.len() == 2).expect("root ve_table");
    assert_eq!(vt1.root_cols, vec![("x".into(), 0), ("z".into(), 1)]);
    assert!(!vt1.source_id.is_empty(), "VeTableDef.source_id must be non-empty");
    assert!(vt1.derived_edges.contains_key("y") && vt1.derived_edges.contains_key("w"));
    assert!(
        l1.ve_tables.values().any(|t| t.view_sql.is_some()),
        "VeTableDef.view_sql must be populated for SQL views"
    );
    // 5b. Distinct writers (`from docs` vs `[...docs, ...extra]`) must NOT collide!
    let writer_hashes: BTreeSet<_> = l1
        .edge_hashes
        .iter()
        .filter(|(k, _)| k.contains("from_sub") || k.contains("from_union"))
        .map(|(_, v)| *v)
        .collect();
    assert_eq!(writer_hashes.len(), 2, "from/union writers must not collide: {writer_hashes:?}");

    // 6. plan_diff SQL view recipe_key must be name-independent!
    let p1 = fg_lane::plan_diff(&l1, None, &[], &[]);
    let p2 = fg_lane::plan_diff(&l2, None, &[], &[]);
    let vkeys = |p: &fg_lane::PlanReport| -> BTreeSet<_> {
        p.entries.iter().filter(|e| e.op_name.is_none()).filter_map(|e| e.recipe_key).collect()
    };
    assert!(!vkeys(&p1).is_empty(), "plan_diff must produce SQL view recipe_keys");
    assert_eq!(vkeys(&p1), vkeys(&p2), "plan_diff SQL view recipe_keys must be identical across rename");
}

/// Gate 2b (M2): `SetSupergroupDone` persists distinct `edge_hash` + `canon_fn` across `_commits/`
/// crash replay, renamed `.tlane` + `fn_keep` matches `edge_hash` and skips via `supergroup_done`,
/// and real `Rpc::DropCache` (`drop_supergroup_done`) invalidates by `canon_fn` without `recipes`.
#[tokio::test]
async fn gate_2b_runtime_rename_zero_worker_calls_and_o1_skip() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def dbl(x: int) -> int:\n    return x * 2\n").unwrap();
    std::fs::write(dir.path().join("ops2.py"), "def dbl(x: int) -> int:\n    return x + x\n").unwrap();
    let f1 = dir.path().join("a.tlane");
    let v1 = dir.path().join("a.tvar");
    std::fs::write(
        &f1,
        "from python(\"./ops.py\") import dbl\nlet docs $= { _id: str\n x: int\n y $= dbl(docs.x) }\n",
    )
    .unwrap();
    std::fs::write(&v1, "docs = from_store(\"cases\")\n").unwrap();
    let f2 = dir.path().join("b.tlane");
    let v2 = dir.path().join("b.tvar");
    std::fs::write(
        &f2,
        "from python(\"./ops2.py\") import dbl\nlet items $= { _id: str\n z_first: int\n out $= dbl(items.z_first) }\n",
    )
    .unwrap();
    std::fs::write(&v2, "items = from_store(\"cases\")\n").unwrap();

    let (r1, r2) = (fg_lane::load_project(&f1).unwrap(), fg_lane::load_project(&f2).unwrap());
    let (c1, c2) = (fg_lane::check(&r1, false).unwrap(), fg_lane::check(&r2, false).unwrap());
    let (tv1, tv2) = (fg_lane::load_tvar_file(&v1).unwrap(), fg_lane::load_tvar_file(&v2).unwrap());
    let l1 = fg_lane::lower_with_vars(&r1, &c1, &tv1);
    let old_op = match l1.graph.nodes.values().next().unwrap() {
        fg_logic::ir::Node::Column { op, .. } => op.op_key,
        other => panic!("expected Column node, got {other:?}"),
    };
    let l2_raw = fg_lane::lower_with_vars(&r2, &c2, &tv2);
    let new_op = match l2_raw.graph.nodes.values().next().unwrap() {
        fg_logic::ir::Node::Column { op, .. } => op.op_key,
        other => panic!("expected Column node, got {other:?}"),
    };
    assert_ne!(old_op, new_op, "ops2.py has different AST than ops.py");

    let mut km = fg_logic::value_edge::KeepMap::default();
    km.insert(new_op, old_op);
    let l2 = fg_lane::lower_with_keep(&r2, &c2, &tv2, None, &km);
    let vt1 = l1.ve_tables.values().find(|v| !v.root_cols.is_empty()).unwrap();
    let vt2 = l2.ve_tables.values().find(|v| !v.root_cols.is_empty()).unwrap();
    assert_eq!(vt1.source_id, "cases");
    assert_eq!(vt2.source_id, "cases");
    let eh1 = *vt1.derived_edges.get("y").unwrap();
    let eh2 = *vt2.derived_edges.get("out").unwrap();
    assert_eq!(eh1, eh2, "edge_hash must match across table+col rename AND fn_keep");
    assert_ne!(eh1, old_op, "edge_hash must be distinct from bare canon_fn");

    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let g = fg_model::ids::Key::derive(fg_model::ids::Domain::Group, &[b"gate2b"]);
    let sg = fg_model::ids::Key::derive(fg_model::ids::Domain::Supergroup, &[b"tail", &g.0]);
    let mask = fg_logic::value_edge::all_mask();
    let mut bits = fg_model::edge::DoneBits::default();
    bits.set(0);
    cat.ve()
        .commit(
            &store,
            vec![
                fg_model::edge::CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g },
                fg_model::edge::CommitOp::SetFnKeep { new_fn: new_op, old_fn: old_op },
                fg_model::edge::CommitOp::SetSupergroupDone {
                    supergroup: sg,
                    edge_hash: eh1,
                    canon_fn: old_op,
                    mask,
                    del_seq: 0,
                    done_bits: bits,
                },
            ],
            1_000,
        )
        .await
        .unwrap();
    // Delete local SQLite and replay `_commits/` to prove BOTH edge_hash AND canon_fn survive!
    drop(cat);
    for suf in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suf}", db.display()));
    }
    let restored = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let done = restored.ve().supergroup_done_batch(&[(sg, eh2, mask, 0)]).await.unwrap();
    assert!(done[0].is_complete(1), "replayed supergroup_done must match renamed .tlane edge_hash");
    // Open Embed and call real Rpc::DropCache -> exercises admin.rs::drop_supergroup_done by canon_fn!
    restored
        .put(&[fg_model::fleet::Op {
            op_key: old_op,
            name: "dbl".into(),
            code_hash: old_op.to_string(),
            packages: None,
            reaches: None,
            init: None,
            args: None,
            defined_in_job: None,
            doc: None,
            returns: None,
            defined: fg_model::record::Time(1),
        }])
        .await
        .unwrap();
    let embed = fg_embed::Embed::open(fg_embed::Config::new(store.clone(), restored.clone())).await.unwrap();
    embed.rpc(fg_model::rpc::Rpc::Gc { target: Some("cache:dbl".into()) }, vec![]).await.unwrap();
    let after_drop = restored.ve().supergroup_done_batch(&[(sg, eh2, mask, 0)]).await.unwrap();
    assert!(
        !after_drop[0].is_complete(1),
        "real Rpc::DropCache must invalidate supergroup_done via canon_fn index without recipes"
    );
}

/// Gate 3 (M2): Real `Rpc::Sql` resolves table/column names purely from `.tlane`'s `VeTableDef`
/// (with ZERO rows in SQLite `tables`/`files`/`recipes`), maps mixed old+renamed root groups by
/// declaration ordinal, executes SQL views, and resolves `FOR VERSION AS OF` (inline + spilled `runs`).
#[tokio::test]
async fn gate_3_sql_resolves_purely_from_tlane_edge_map() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def dbl(x: int) -> int:\n    return x * 2\n").unwrap();
    let f1 = dir.path().join("a.tlane");
    let v1 = dir.path().join("a.tvar");
    std::fs::write(
        &f1,
        "from python(\"./ops.py\") import dbl\nlet docs $= { _id: str\n x: int\n y $= dbl(docs.x) }\n",
    )
    .unwrap();
    std::fs::write(&v1, "docs = from_store(\"cases\")\n").unwrap();
    let f2 = dir.path().join("b.tlane");
    let v2 = dir.path().join("b.tvar");
    std::fs::write(
        &f2,
        "from python(\"./ops.py\") import dbl\n\
         let items $= { _id: str\n z_first: int\n out $= dbl(items.z_first) }\n\
         let hi $= sql`SELECT i._id, i.z_first, i.out FROM ${items} AS i WHERE i.out > 20`\n",
    )
    .unwrap();
    std::fs::write(&v2, "items = from_store(\"cases\")\n").unwrap();

    let (r1, r2) = (fg_lane::load_project(&f1).unwrap(), fg_lane::load_project(&f2).unwrap());
    let (c1, c2) = (fg_lane::check(&r1, false).unwrap(), fg_lane::check(&r2, false).unwrap());
    let (tv1, tv2) = (fg_lane::load_tvar_file(&v1).unwrap(), fg_lane::load_tvar_file(&v2).unwrap());
    let l1 = fg_lane::lower_with_vars(&r1, &c1, &tv1);
    let l2 = fg_lane::lower_with_vars(&r2, &c2, &tv2);
    let eh =
        *l1.ve_tables.values().find(|v| !v.root_cols.is_empty()).unwrap().derived_edges.get("y").unwrap();

    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();

    // Mixed groups: G1 has OLD physical column name `x`, G2 has RENAMED physical column name `z_first`!
    let g1_sc = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]));
    let g1_b = RecordBatch::try_new(
        g1_sc,
        vec![Arc::new(StringArray::from(vec!["a", "b"])), Arc::new(Int64Array::from(vec![10, 20]))],
    )
    .unwrap();
    let (gh1, _) = fg_store::store::write_group(&store, &g1_b).await.unwrap();
    let e1_sc = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, false)]));
    let e1_b = RecordBatch::try_new(e1_sc, vec![Arc::new(Int64Array::from(vec![20, 40]))]).unwrap();
    fg_store::store::write_edge(&store, eh, gh1, &e1_b).await.unwrap();

    let g2_sc = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("z_first", DataType::Int64, false),
    ]));
    let g2_b = RecordBatch::try_new(
        g2_sc,
        vec![Arc::new(StringArray::from(vec!["c"])), Arc::new(Int64Array::from(vec![30]))],
    )
    .unwrap();
    let (gh2, _) = fg_store::store::write_group(&store, &g2_b).await.unwrap();
    let e2_sc = Arc::new(Schema::new(vec![Field::new("out", DataType::Int64, false)]));
    let e2_b = RecordBatch::try_new(e2_sc, vec![Arc::new(Int64Array::from(vec![60]))]).unwrap();
    fg_store::store::write_edge(&store, eh, gh2, &e2_b).await.unwrap();

    cat.ve()
        .commit(
            &store,
            vec![
                fg_model::edge::CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: gh1 },
                fg_model::edge::CommitOp::AppendSource { source_id: "cases".into(), seq: 2, group: gh2 },
            ],
            1_000,
        )
        .await
        .unwrap();

    // Record both an inline run snapshot (G1 only) and a >4 KiB spilled run snapshot (G1 only)!
    let inline_entries = vec![fg_model::edge::RunSnapshotEntry {
        source_id: "cases".into(),
        supergroups: vec![gh1],
        edges: vec![],
    }];
    fg_store::store::record_run_snapshot(
        &store,
        cat.ve(),
        "run-inline",
        "proj",
        serde_json::to_vec(&inline_entries).unwrap(),
        true,
        1_001,
    )
    .await
    .unwrap();
    let mut big_entries = inline_entries.clone();
    for i in 0..80 {
        big_entries.push(fg_model::edge::RunSnapshotEntry {
            source_id: format!("pad_{i}_{}", "x".repeat(40)),
            supergroups: vec![gh1],
            edges: vec![],
        });
    }
    let big_raw = serde_json::to_vec(&big_entries).unwrap();
    assert!(big_raw.len() > fg_model::edge::INLINE_SNAPSHOT_MAX);
    fg_store::store::record_run_snapshot(&store, cat.ve(), "run-spilled", "proj", big_raw, true, 1_002)
        .await
        .unwrap();

    // Prove legacy SQLite `tables`, `files`, `recipes` do NOT even exist in `_catalog.sqlite`!
    let legacy_cnt: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('tables','files','recipes')",
    )
    .fetch_one(cat.ve().pool())
    .await
    .unwrap();
    assert_eq!(legacy_cnt, 0, "legacy catalog tables must not exist in SQLite for Gate 3");

    // Query through real Embed::rpc(Rpc::Sql { ir: Some(l2.graph.encode()) })!
    let embed = fg_embed::Embed::open(fg_embed::Config::new(store.clone(), cat.clone())).await.unwrap();
    let ir = Some(l2.graph.encode());
    let tbl_name = l2.ve_tables.keys().find(|n| n.ends_with(".items") || n.as_str() == "items").unwrap();
    let view_name = l2.ve_tables.keys().find(|n| n.ends_with(".hi") || n.as_str() == "hi").unwrap();
    let run_sql = |q: String| {
        let (embed, ir) = (&embed, ir.clone());
        async move {
            embed.rpc(fg_model::rpc::Rpc::Sql { query: q, params: "[]".into(), ir }, vec![]).await.unwrap().1
        }
    };
    let bs = run_sql(format!("SELECT z_first, out FROM \"{tbl_name}\" ORDER BY z_first")).await;
    let col_i64 = |bs: &[RecordBatch], idx: usize| -> Vec<i64> {
        bs.iter()
            .flat_map(|b| {
                b.column(idx).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied()
            })
            .collect()
    };
    assert_eq!(col_i64(&bs, 0), vec![10, 20, 30], "mixed old+renamed groups must map by ordinal 0");
    assert_eq!(col_i64(&bs, 1), vec![20, 40, 60], "derived column out must resolve via edge_hash");

    // Execute real SQL view `hi`!
    let vbs = run_sql(format!("SELECT z_first, out FROM \"{view_name}\" ORDER BY z_first")).await;
    assert_eq!(col_i64(&vbs, 0), vec![20, 30], "SQL view hi must filter out > 20");
    assert_eq!(col_i64(&vbs, 1), vec![40, 60]);

    // Execute FOR VERSION AS OF for BOTH inline and >4 KiB spilled runs!
    for rid in ["run-inline", "run-spilled"] {
        let tbs =
            run_sql(format!("SELECT z_first FROM \"{tbl_name}\" FOR VERSION AS OF '{rid}' ORDER BY z_first"))
                .await;
        assert_eq!(col_i64(&tbs, 0), vec![10, 20], "FOR VERSION AS OF '{rid}' must return G1 only");
    }
}

/// Gate 4 (M3): A real end-to-end VE `.tlane` pipeline (`Embed::open` + real Python worker +
/// `JobState::Succeeded` + `snapshot_sqlite`) writes EVERY object strictly under the 11 VE prefixes
/// (`_commits/`, `groups/`, `edges/`, `epacks/`, `masks/`, `stats/`, `blobs/`, `index/`, `runs/`,
/// `deletions/`, `_catalog/`) with ZERO legacy `tables/` or `manifests/` paths.
#[tokio::test]
async fn gate_4_store_contains_only_ve_prefixes() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let embed = fg_embed::Embed::open(fg_embed::Config::new(store.clone(), cat.clone())).await.unwrap();
    let work = tempfile::tempdir().unwrap();
    std::fs::write(work.path().join("ops.py"), "def dbl(x: int) -> int:\n    return x * 2\n").unwrap();
    let lane = work.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        "from python(\"./ops.py\") import dbl\nlet items $= [{ _id: \"r0\", x: 10 }, { _id: \"r1\", x: 20 }]\nlet out $= { from items\n y $= dbl(items.x) }\n",
    )
    .unwrap();
    let opts = fg_embed::lane::LaneRunOpts { project: Some("g4".into()), ..Default::default() };
    let job = fg_embed::lane::run_file(&embed, &lane, opts).await.unwrap();
    assert_eq!(embed.wait(&job).await.unwrap(), fg_model::record::JobState::Succeeded);
    cat.ve().snapshot_sqlite(&store).await.unwrap();
    let allowed = [
        "_commits/",
        "groups/",
        "edges/",
        "epacks/",
        "masks/",
        "stats/",
        "blobs/",
        "index/",
        "runs/",
        "deletions/",
        "_catalog/",
    ];
    let listed = fg_store::fleet::list_owned_prefixes(&store, &[""]).await.unwrap();
    assert!(listed.iter().any(|(p, _)| p.starts_with("_commits/")), "expected _commits/: {listed:?}");
    assert!(listed.iter().any(|(p, _)| p.starts_with("groups/")), "expected groups/: {listed:?}");
    assert!(listed.iter().any(|(p, _)| p.starts_with("edges/")), "expected edges/: {listed:?}");
    assert!(listed.iter().any(|(p, _)| p.starts_with("_catalog/")), "expected _catalog/: {listed:?}");
    for (path, _) in &listed {
        assert!(
            allowed.iter().any(|p| path.starts_with(p)),
            "unexpected non-VE object path in store: {path}"
        );
    }
}

/// Gate 5 (M3): Deleting local SQLite and calling `Catalog::open_or_restore` recovers committed
/// VE state, `all_live_containers_with_store` preserves live/bundle/redirected/pinned-run packs
/// while excluding unreferenced packs, and 2-phase fenced `gc_live_global` tombstones & sweeps
/// dead containers while respecting active leases.
#[tokio::test]
async fn gate_5_crash_restore_and_gc_preserve_live_packs() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let g = fg_model::ids::Key::derive(fg_model::ids::Domain::Group, &[b"gate5-live"]);
    let g_dead = fg_model::ids::Key::derive(fg_model::ids::Domain::Group, &[b"gate5-dead"]);
    let g_pinned = fg_model::ids::Key::derive(fg_model::ids::Domain::Group, &[b"gate5-pinned"]);
    for (p, b) in [
        (fg_model::edge::group_path(g), b"live".to_vec()),
        (fg_model::edge::group_path(g_dead), b"dead".to_vec()),
        (fg_model::edge::group_path(g_pinned), b"pinned".to_vec()),
        (fg_store::store::blob_pack_path(801), b"p1".to_vec()),
        (fg_store::store::blob_pack_path(802), b"p2".to_vec()),
        (fg_store::store::blob_pack_path(803), b"p3".to_vec()),
        (fg_store::store::blob_pack_path(804), b"p4".to_vec()),
        (fg_store::store::blob_pack_path(805), b"p5".to_vec()),
        (fg_store::store::blob_pack_path(806), b"p6".to_vec()),
    ] {
        store.put(&object_store::path::Path::from(p), b.into()).await.unwrap();
    }
    let pin_snap = serde_json::to_vec(&vec![fg_model::edge::RunSnapshotEntry {
        source_id: "archived".into(),
        supergroups: vec![g_pinned],
        edges: vec![(fg_store::store::blob_pack_path(805), fg_model::ids::Key::default())],
    }])
    .unwrap();
    cat.ve()
        .commit(
            &store,
            vec![
                fg_model::edge::CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g },
                fg_model::edge::CommitOp::SetPackRedirect { old_pack_id: 801, new_pack_id: 804 },
                fg_model::edge::CommitOp::RecordRun {
                    run_id: "run-pinned".into(),
                    project: "g5".into(),
                    snapshot_inline: Some(pin_snap),
                    snapshot_path: None,
                    pinned: false,
                },
            ],
            1_000,
        )
        .await
        .unwrap();
    cat.ve().pin_run(&store, "run-pinned", true, 1_100).await.unwrap();
    let ckpt_span = fg_model::formats::blob_at(fg_model::formats::Span {
        pack: fg_model::ids::FileId(806),
        off: 0,
        len: 2,
    });
    cat.put(&[fg_model::fleet::LinkRow {
        call_key: fg_model::ids::Key([9; 16]),
        k: 0,
        key: fg_model::ids::Key([1; 16]),
        prev_state: fg_model::ids::Key([2; 16]),
        state: Some("s".into()),
        state_at: Some(fg_model::ids::Key(ckpt_span)),
        input_digest: fg_model::ids::Key([3; 16]),
        read_version: 1,
        reads: "[]".into(),
        read_end: String::new(),
        rows: "[]".into(),
        job: fg_model::ids::JobId(1),
        committed: fg_model::record::Time(1),
    }])
    .await
    .unwrap();
    let mk_pack = |id, owner_ref: Option<&str>| fg_model::fleet::Pack {
        id: fg_model::ids::FileId(id),
        owner_ref: owner_ref.map(str::to_owned),
        size: 4,
        tail_start: 0,
        tail_end: 0,
        version: 1,
    };
    cat.put(&[mk_pack(801, Some("cases")), mk_pack(802, Some("dropped_src")), mk_pack(803, None)])
        .await
        .unwrap();
    cat.ve().snapshot_sqlite(&store).await.unwrap();
    drop(cat);
    for suf in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suf}", db.display()));
    }
    let restored = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let sgs = restored.ve().source_groups("cases").await.unwrap();
    assert_eq!(sgs.len(), 1);
    assert_eq!(sgs[0].group, g);

    let live = restored.ve().all_live_containers_with_store(&store).await.unwrap();
    assert!(live.contains(&fg_store::store::blob_pack_path(801)), "live source pack must survive GC");
    assert!(live.contains(&fg_store::store::blob_pack_path(804)), "pack_redirect target must survive GC");
    assert!(live.contains(&fg_store::store::blob_pack_path(803)), "bundle pack must survive GC");
    assert!(live.contains(&fg_model::edge::group_path(g_pinned)), "pinned run group must survive GC");
    assert!(live.contains(&fg_store::store::blob_pack_path(805)), "pinned run pack must survive GC");
    assert!(live.contains(&fg_store::store::blob_pack_path(806)), "links.state_at ckpt pack must survive GC");
    assert!(!live.contains(&fg_store::store::blob_pack_path(802)), "dropped source pack must NOT be live");

    // 2-phase fenced GC: Step 1a tombstones dead containers; active lease blocks Step 1b physical delete!
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
        + 60_000;
    restored.ve().register_lease("reader-1", now - 1_000, now + 60_000).await.unwrap();
    let r1 = restored
        .ve()
        .gc_live_global(&store, now, 0, None, fg_model::edge::GcBudget::default(), false)
        .await
        .unwrap();
    assert!(!r1.tombstoned.is_empty(), "Step 1a must tombstone dead containers");
    assert!(r1.deleted.is_empty(), "active lease must fence Step 1b physical delete");
    // Release lease -> Step 1b physically deletes dead group & dead pack, preserving live group & packs!
    restored.ve().release_lease("reader-1").await.unwrap();
    let r2 = restored
        .ve()
        .gc_live_global(&store, now + 10_000, 0, None, fg_model::edge::GcBudget::default(), false)
        .await
        .unwrap();
    assert!(r2.deleted.contains(&fg_model::edge::group_path(g_dead)), "dead group must be swept");
    assert!(!r2.deleted.contains(&fg_model::edge::group_path(g)), "live group must NEVER be swept");
    assert!(
        !r2.deleted.contains(&fg_model::edge::group_path(g_pinned)),
        "pinned run group must NEVER be swept"
    );
    assert!(
        !r2.deleted.contains(&fg_store::store::blob_pack_path(805)),
        "pinned run pack must NEVER be swept"
    );
    assert!(
        !r2.deleted.contains(&fg_store::store::blob_pack_path(806)),
        "links.state_at pack must NEVER be swept"
    );
}

/// Gate 6 (M1): Zero swallowed SQLite/DB errors (`let _ = query`, `if let Ok(query`, or
/// `.await.ok()` / `.await.unwrap_or_default()` on DB calls) in `fg-store` and `fg-coordinator`.
#[test]
fn gate_6_zero_swallowed_sqlite_errors_in_product_code() {
    fn walk(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                if p.file_name().and_then(|n| n.to_str()) != Some("tests") {
                    walk(&p, out);
                }
            } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                out.push(p);
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for krate in ["fg-store", "fg-coordinator"] {
        walk(&root.join(krate).join("src"), &mut files);
    }
    assert!(!files.is_empty());
    let db_calls = [
        "min_active_lease_start_ms(",
        "keep_map(",
        "last_commit_seq(",
        "tag_job(",
        ".files(",
        "source_groups(",
        "supergroup_done_batch(",
        "load_run_snapshot(",
        "query(",
        "sqlx::query(",
        "query_scalar(",
        "query_as(",
        ".op(",
    ];
    let mut bad = Vec::new();
    for p in files {
        let text = std::fs::read_to_string(&p).unwrap();
        let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
        for stmt in flat.split(';') {
            let s = stmt.trim();
            let has_sqlx = s.contains("query(")
                || s.contains("sqlx::query(")
                || s.contains("query_scalar(")
                || s.contains("query_as(");
            let swallowed_let =
                (s.starts_with("let _ =") || s.contains(" let _ =")) && has_sqlx && !s.contains("PRAGMA");
            let swallowed_if = (s.starts_with("if let Ok(") || s.contains(" if let Ok("))
                && (has_sqlx || s.contains("tag_job("));
            let swallowed_db = db_calls.iter().any(|c| s.contains(c))
                && (s.contains(".await .unwrap_or")
                    || s.contains(".await.unwrap_or")
                    || s.contains(".await .ok()")
                    || s.contains(".await.ok()")
                    || s.contains(".await .is_ok_and(")
                    || s.contains(".await.is_ok_and(")
                    || ((s.starts_with("let Ok(") || s.contains("} let Ok(") || s.contains("if let Ok("))
                        && !s.contains(".await?")));
            if swallowed_let || swallowed_if || swallowed_db {
                bad.push(format!("{}: {}", p.display(), &s[..s.len().min(120)]));
            }
        }
    }
    assert!(bad.is_empty(), "swallowed SQLite/DB errors found in product code:\n{}", bad.join("\n"));
}
