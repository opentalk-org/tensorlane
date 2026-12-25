//! A Workbench SQL read pinned to one commit: the commit's own metadata
//! pages, `ops` included, and the stored tables that the query actually read.
use super::*;
use arrow_array::{Array, StringArray};
use futures::TryStreamExt;

fn statement(text: &str) -> tl_api::Query {
    tl_api::Query { statement: text.into(), parameters: Default::default() }
}

#[tokio::test]
async fn pinned_reads_scan_ops_and_name_the_tables_they_read() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    crate::write_source(&dir, "flow.tlane", FLOW);
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let commit = store.head("main")?.expected.unwrap();
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?
        .with_query_node(crate::query_worker()?);
    let caller = Caller::unlimited("owner", store.store().clone());
    let pinned = tl_api::Inspection {
        commit: commit.clone(),
        live: false,
        block: None,
        position: None,
        trace: false,
        trace_column: None,
    };
    let read = |sql: &str| project.inspect(&caller, "main".into(), statement(sql), Some(pinned.clone()));

    // `ops` is one of the commit's metadata pages, like `nodes` and `tables`.
    // It once failed with "incompatible catalog grant" at a pinned commit.
    for sql in ["SELECT name, hash FROM ops", "SELECT id FROM nodes", "SELECT node FROM tables"] {
        let (snapshot, mut rows) = read(sql).await?;
        assert!(snapshot.tables.is_empty(), "{sql} reads no stored table");
        let batches: Vec<_> = rows.batches().try_collect().await?;
        assert!(batches.iter().map(|b| b.num_rows()).sum::<usize>() > 0, "{sql} returned no rows");
        if sql.contains("ops") {
            let names: Vec<_> = batches
                .iter()
                .flat_map(|b| {
                    let names = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                    (0..names.len())
                        .filter(|&i| names.is_valid(i))
                        .map(|i| names.value(i).to_owned())
                        .collect::<Vec<_>>()
                })
                .collect();
            assert!(names.iter().any(|n| n == "ops.py:identity"), "{names:?}");
        }
    }
    // Permissions are unchanged: project-wide tables need an unpinned query,
    // and a pinned catalog inspection stays standalone.
    for sql in
        ["SELECT id FROM jobs", r#"SELECT o.name FROM ops o JOIN "flow.tlane:result" r ON o.name = r.value"#]
    {
        assert!(read(sql).await.is_err(), "{sql} escaped the inspected commit");
    }

    // The snapshot names every stored table the pinned query read. The
    // Workbench traces `_id` only when exactly one is named.
    for (sql, expected) in [
        (r#"SELECT _id, _pos, value FROM "flow.tlane:result""#, vec!["flow.tlane:result"]),
        (
            r#"SELECT r._id, r._pos FROM "flow.tlane:result" r JOIN "flow.tlane:rows" s ON r.value = s.value"#,
            vec!["flow.tlane:result", "flow.tlane:rows"],
        ),
        (
            r#"WITH "flow.tlane:result" AS (SELECT 'x' AS _id, 0 AS _pos) SELECT * FROM "flow.tlane:result""#,
            vec![],
        ),
    ] {
        let (snapshot, mut rows) = read(sql).await?;
        assert_eq!(snapshot.commit, commit);
        assert_eq!(snapshot.tables.keys().map(String::as_str).collect::<Vec<_>>(), expected, "{sql}");
        while rows.batches().try_next().await?.is_some() {}
    }
    Ok(())
}
