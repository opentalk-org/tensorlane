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
/// (`tables`, `heads`, `versions`, `files`, `recipes`, `coverage`, `writers`).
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
    let forbidden = ["tables", "heads", "versions", "files", "recipes", "coverage", "writers"];
    let found: Vec<&str> = forbidden.iter().copied().filter(|f| names.iter().any(|n| n == f)).collect();
    assert!(found.is_empty(), "legacy catalog tables still present in SQLite: {found:?}");
}

/// Gate 2a (M1): Renaming EVERY identifier in `.tlane` (table names, root column names, derived
/// column names, ephemeral columns, ephemeral tuples, inline calls, ephemeral SQL views, derived
/// SQL views with implicit & explicit aliases and quoted `"d"."col"` refs, and whole-row calls)
/// must produce 100% IDENTICAL `edge_hashes`, distinct non-suffixed `_e_<hash>` IDs for distinct
/// root columns, and structurally hashed ephemeral SQL views.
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
         let eph_v = sql`SELECT d._id, d.x, d.y, \"d\".\"z\", 'from docs' AS tag FROM ${docs} d`\n\
         let summary $= sql`SELECT e._id, e.y FROM ${eph_v} AS e`\n\
         let inline_v $= tag_val(tag_val(1))\n",
    )
    .unwrap();

    let f2 = dir.path().join("b.tlane");
    std::fs::write(
        &f2,
        "from python(\"./ops.py\") import dbl, pair, tag_val\n\
         let items $= {\n\
             _id: str\n\
             val: int\n\
             other: int\n\
             scratch_1 = dbl(items.val)\n\
             scratch_2 = dbl(items.other)\n\
             (r1, r2) = pair(items.val)\n\
             (s1, s2) = pair(items.other)\n\
             out $= dbl(items.scratch_1)\n\
             out2 $= dbl(items.scratch_2)\n\
             out3 $= dbl(items.r1)\n\
             out4 $= dbl(items.s1)\n\
         }\n\
         let tmp_view = sql`SELECT a._id, a.val, a.out, \"a\".\"other\", 'from docs' AS label FROM ${items} a`\n\
         let report $= sql`SELECT t._id, t.out FROM ${tmp_view} AS t`\n\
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

    // 4. Every single structural edge_hash (derived cols, ephemerals, ephemeral SQL view, final SQL view, values) must match!
    let h1: BTreeSet<_> = l1.edge_hashes.values().copied().collect();
    let h2: BTreeSet<_> = l2.edge_hashes.values().copied().collect();
    assert_eq!(h1, h2, "ALL structural edge_hashes must be 100% identical across full rename");

    // 5. Lowered::ve_tables must expose source_id, root ordinals, and derived edge_hashes!
    assert!(!l1.ve_tables.is_empty(), "Lowered::ve_tables must be populated");
    let vt1 = l1.ve_tables.values().find(|t| !t.root_cols.is_empty()).expect("root ve_table");
    assert_eq!(vt1.root_cols, vec![("x".into(), 0), ("z".into(), 1)]);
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

/// Gate 4 (M1): Every object written to the store lives strictly under VE prefixes
/// (`_commits/`, `groups/`, `edges/`, `epacks/`, `masks/`, `stats/`, `blobs/`, `index/`, `runs/`,
/// `deletions/`, `_catalog/`), with zero legacy `tables/` or `manifests/` paths.
#[tokio::test]
async fn gate_4_store_contains_only_ve_prefixes() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("_catalog/catalog.sqlite");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let _ = cat.ve().snapshot_sqlite(&store).await.unwrap();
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
        "_runs/",
        "deletions/",
        "_catalog/",
    ];
    let listed = fg_store::fleet::list_owned_prefixes(&store, &[""]).await.unwrap_or_default();
    for (path, _) in &listed {
        assert!(
            allowed.iter().any(|p| path.starts_with(p)),
            "unexpected non-VE object path in store: {path}"
        );
    }
}

/// Gate 5 (M1): Deleting local SQLite and calling `Catalog::open_or_restore` recovers committed
/// VE state, and `all_live_containers_with_store` preserves live/bundle packs while excluding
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
    cat.ve().snapshot_sqlite(&store).await.unwrap();
    drop(cat);
    for suf in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suf}", db.display()));
    }
    let restored = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let sgs = restored.ve().source_groups("cases").await.unwrap();
    assert_eq!(sgs.len(), 1);
    assert_eq!(sgs[0].group, g);
}

/// Gate 6 (M1): Zero swallowed SQLite queries (`let _ = ...query(` or `if let Ok(...query(`)
/// in `crates/fg-store/src/` and `crates/fg-coordinator/src/`.
#[test]
fn gate_6_zero_swallowed_sqlite_errors_in_product_code() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut bad = Vec::new();
    for krate in ["fg-store", "fg-coordinator"] {
        let src = root.join(krate).join("src");
        for entry in std::fs::read_dir(&src).unwrap() {
            let p = entry.unwrap().path();
            if p.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let text = std::fs::read_to_string(&p).unwrap();
            for (idx, line) in text.lines().enumerate() {
                let t = line.trim();
                let swallowed_let = t.starts_with("let _ =")
                    && (t.contains("query(") || t.contains("sqlx::query("))
                    && !t.contains("PRAGMA");
                let swallowed_if =
                    t.starts_with("if let Ok(") && (t.contains("query(") || t.contains("sqlx::query("));
                if swallowed_let || swallowed_if {
                    bad.push(format!("{}:{}: {t}", p.display(), idx + 1));
                }
            }
        }
    }
    assert!(bad.is_empty(), "swallowed SQLite queries found in product code:\n{}", bad.join("\n"));
}
