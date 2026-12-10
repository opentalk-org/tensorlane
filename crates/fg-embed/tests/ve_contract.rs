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
#[ignore = "M3: legacy catalog tables deleted in M3"]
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

/// Gate 2b (M2): Running a renamed `.tlane` against the same store must do 0 worker calls
/// and skip via O(1) `supergroup_done`.
#[tokio::test]
#[ignore = "M2: runtime O(1) supergroup_done skip on rename"]
async fn gate_2b_runtime_rename_zero_worker_calls_and_o1_skip() {
    todo!("Implemented and enabled in Milestone 2");
}

/// Gate 3 (M2): SQL resolves table/column names purely from `.tlane`'s `VeTableDef` edge map
/// without reading SQLite `tables`/`files`/`recipes`.
#[tokio::test]
#[ignore = "M2: SQL resolves from .tlane VeTableDef"]
async fn gate_3_sql_resolves_purely_from_tlane_edge_map() {
    todo!("Implemented and enabled in Milestone 2");
}

/// Gate 4 (M1): Every object written to the store (commits, groups, edges, blobs, snapshots)
/// lives strictly under VE prefixes (`_commits/`, `groups/`, `edges/`, `epacks/`, `masks/`,
/// `stats/`, `blobs/`, `index/`, `runs/`, `deletions/`, `_catalog/`) — zero legacy paths.
#[tokio::test]
async fn gate_4_store_contains_only_ve_prefixes() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let g = fg_model::ids::Key::derive(fg_model::ids::Domain::Group, &[b"gate4"]);
    let e = fg_model::ids::Key::derive(fg_model::ids::Domain::Edge, &[b"gate4"]);
    store
        .put(&object_store::path::Path::from(fg_model::edge::group_path(g)), b"grp".to_vec().into())
        .await
        .unwrap();
    store
        .put(&object_store::path::Path::from(fg_model::edge::edge_path(e, g)), b"edg".to_vec().into())
        .await
        .unwrap();
    store
        .put(&object_store::path::Path::from(fg_store::store::blob_pack_path(7)), b"pk".to_vec().into())
        .await
        .unwrap();
    cat.ve()
        .commit(
            &store,
            vec![fg_model::edge::CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g }],
            1_000,
        )
        .await
        .unwrap();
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
    assert!(listed.len() >= 5, "expected real VE objects in store, got {listed:?}");
    for (path, _) in &listed {
        assert!(
            allowed.iter().any(|p| path.starts_with(p)),
            "unexpected non-VE object path in store: {path}"
        );
    }
}

/// Gate 5 (M1): Deleting local SQLite and calling `Catalog::open_or_restore` recovers committed
/// VE state, AND `all_live_containers_with_store` preserves live/bundle packs while excluding
/// dropped-table packs.
#[tokio::test]
async fn gate_5_crash_restore_and_gc_preserve_live_packs() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let g = fg_model::ids::Key::derive(fg_model::ids::Domain::Group, &[b"gate5"]);
    cat.ve()
        .commit(
            &store,
            vec![fg_model::edge::CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g }],
            1_000,
        )
        .await
        .unwrap();
    let t_live = cat.create_table("live_t").await.unwrap();
    let t_drop = cat.create_table("drop_t").await.unwrap();
    let mk_pack = |id, table_id| fg_model::fleet::Pack {
        id: fg_model::ids::FileId(id),
        table_id,
        size: 4,
        tail_start: 0,
        tail_end: 0,
        version: 1,
    };
    cat.put(&[mk_pack(801, Some(t_live)), mk_pack(802, Some(t_drop)), mk_pack(803, None)]).await.unwrap();
    let mk_file = |id, table_id| fg_model::record::File {
        id: fg_model::ids::FileId(id),
        table_id,
        version: 1,
        fragment: fg_model::ids::FileId(id),
        column_name: None,
        op_key: None,
        value_type: Some(r#"{"fields":[{"name":"at"}]}"#.into()),
        tail_start: 0,
        tail_end: 0,
        rows: 1,
        size: 16,
        span: String::new(),
        retired: None,
        extra: "[]".into(),
    };
    cat.put(&[mk_file(20, t_live), mk_file(21, t_drop)]).await.unwrap();
    let mut dropped_row = cat.table_row(t_drop).await.unwrap();
    dropped_row.dropped = Some(dropped_row.defined);
    cat.put(&[dropped_row]).await.unwrap();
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
    assert!(live.contains(&fg_store::store::blob_pack_path(801)), "live table pack must survive GC");
    assert!(live.contains(&fg_store::store::blob_pack_path(803)), "bundle pack must survive GC");
    assert!(!live.contains(&fg_store::store::blob_pack_path(802)), "dropped table pack must NOT be live");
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
        "query_scalar(",
        "query_as(",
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
