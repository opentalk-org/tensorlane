use super::*;
use arrow_array::cast::AsArray;
use fg_model::{Error, formats::Span, ids::FileId, rpc::TokenKind};
use futures::TryStreamExt;

fn grant(kind: TokenKind, org: &str) -> Grant {
    Grant { id: "t".into(), kind, org: Some(org.into()), hosts: vec![], policy: None }
}

#[tokio::test]
async fn serve_streams_arrow_and_bytes_after_auth() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let (ok, other) = (grant(TokenKind::Client, LOCAL_ORG), grant(TokenKind::Client, "other"));
    let q = "SELECT * FROM unnest(range(0, 100000)) AS t(n)";
    let batches: Vec<RecordBatch> =
        serve_sql((&store, &cat), &ok, q, &Params::None, &[], &[], None).await?.try_collect().await?;
    assert!(batches.len() > 1, "results arrive as several batches");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100_000);
    let denied = serve_sql((&store, &cat), &other, q, &Params::None, &[], &[], None).await.map(drop);
    assert!(matches!(denied, Err(Error::Denied(_))), "another org gets only an error");
    let none: Vec<RecordBatch> =
        serve_sql((&store, &cat), &ok, "SELECT 1 AS x LIMIT 0", &Params::None, &[], &[], None)
            .await?
            .try_collect()
            .await?;
    assert_eq!(none[0].schema().field(0).name(), "x", "an empty result keeps its schema");
    let bytes: Vec<u8> = (0..=255).cycle().take(1 << 20).collect();
    let span = Span { pack: FileId(5), off: 1000, len: 600_000 };
    store.put(&pack_path(span.pack), bytes.clone().into()).await?;
    let read = async |g: Grant, r: Range<u64>| {
        let chunks: Vec<Bytes> = serve_blob(&store, &g, LOCAL_ORG, span, r).await?.try_collect().await?;
        Ok::<_, Error>((chunks.len(), chunks.concat()))
    };
    let (n, got) = read(ok.clone(), 10..600_000).await?;
    assert_eq!((n > 1, &got[..]), (true, &bytes[1010..601_000]), "ranges stream in pieces");
    assert_eq!(read(ok.clone(), 599_990..700_000).await?.1, &bytes[600_990..601_000], "clipped to the blob");
    assert!(matches!(read(other, 0..10).await, Err(Error::Denied(_))));
    let node = grant(TokenKind::Node, LOCAL_ORG);
    assert!(
        serve_sql((&store, &cat), &node, q, &Params::None, &[], &[], None).await.is_err(),
        "nodes serve, they do not query"
    );
    Ok(())
}

#[tokio::test]
async fn fleet_tables_scope_by_token() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let crate::catalog::Pool::Lite(pool) = &cat.pool else { unreachable!() };
    let fleet = "INSERT INTO projects VALUES (1, 'local', 'p1', 's', 1, NULL), (2, 'other', 'p2', 's', 1, NULL);
        INSERT INTO tokens VALUES ('t0', 'node', 'local', '[]', NULL, '', 1, NULL),
          ('t1', 'node', NULL, '[]', NULL, '', 1, NULL), ('t2', 'node', 'other', '[]', NULL, '', 1, NULL);
        INSERT INTO nodes SELECT 'n' || substr(id, 2), 'h', '[]', 1, 0, '1G', '1G', 'v', id, 1, 1, 1 FROM tokens";
    sqlx::raw_sql(fleet).execute(pool).await.unwrap();
    let lease = |node: &str, org: &str| NodeLease {
        node: node.into(),
        org: org.into(),
        project: "p".into(),
        job: fg_model::ids::JobId(1),
        generation: 3,
        sets: vec![LeaseSet { set: "s".into(), lo: 0, hi: 4 }],
    };
    let leases = [lease("n0", LOCAL_ORG), lease("n1", "other")];
    let first = async |g: &Grant, q: &str| -> Result<Vec<String>> {
        let b: Vec<RecordBatch> =
            serve_sql((&store, &cat), g, q, &Params::None, &leases, &[], None).await?.try_collect().await?;
        Ok(b.iter()
            .flat_map(|b| b.column(0).as_string::<i32>().iter().map(|v| v.unwrap().to_owned()))
            .collect())
    };
    let (q, owner) = ("SELECT * FROM fg.projects", Grant { org: None, ..grant(TokenKind::Owner, "") });
    assert_eq!(first(&owner, q).await?, ["p1", "p2"]);
    let nodes = "SELECT concat(id, ':', coalesce(leases[1]['job'], '-'), cardinality(leases)) FROM fg.nodes";
    assert_eq!(first(&owner, nodes).await?, ["n0:job-11", "n1:job-11", "n2:-0"]);
    assert_eq!(first(&grant(TokenKind::Client, LOCAL_ORG), q).await?, ["p1"]);
    let nodes = first(&grant(TokenKind::Client, LOCAL_ORG), nodes).await?;
    assert_eq!(nodes, ["n0:job-11", "n1:-0"], "the org's nodes and fleet-wide ones, with the org's leases");
    Ok(())
}

#[tokio::test]
async fn pending_recipes_override_one_query() -> Result<()> {
    use crate::tables::{Change, commit, write_fragment};
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use fg_model::{formats::CellRun, ids::*};
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let (t, k1, k2) = (cat.create_table("t").await?, Key([1; 16]), Key([2; 16]));
    let (ids, pos): (ArrayRef, ArrayRef) = (
        std::sync::Arc::new(StringArray::from(vec!["a", "b"])),
        std::sync::Arc::new(Pos::to_arrow(&[Pos(vec![0]), Pos(vec![1])])),
    );
    let rows = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    cat.set_recipe(t, "y", k1, &Default::default()).await?;
    let (fragment, column, offsets, keys, failed) =
        (FileId(16), "y".into(), vec![0, 1], vec![k1, k2], vec![]);
    let values = std::sync::Arc::new(Int64Array::from(vec![1, 2]));
    let run = CellRun {
        fragment,
        column,
        op_key: k1,
        recipe: k1,
        offsets,
        keys,
        failed,
        values,
        value_meta: Default::default(),
    };
    let change = |file| [Change { table: t, files: vec![file], deletes: vec![], job: None }];
    commit(&store, &cat, &change(write_fragment(&store, t, FileId(16), &rows).await?)).await?;
    commit(&store, &cat, &change(crate::cellrun_io::write(&store, t, FileId(17), &run).await?)).await?;
    let owner = Grant { org: None, ..grant(TokenKind::Owner, "") };
    let read = async |c: &str, pending: &[(TableId, String, Key)]| -> Result<Vec<String>> {
        let q = format!("SELECT coalesce(CAST({c} AS VARCHAR), '-') FROM t ORDER BY _pos");
        let b: Vec<RecordBatch> = serve_sql((&store, &cat), &owner, &q, &Params::None, &[], pending, None)
            .await?
            .try_collect()
            .await?;
        Ok(b[0].column(0).as_string::<i32>().iter().map(|v| v.unwrap().to_owned()).collect())
    };
    assert_eq!(read("y", &[]).await?, ["1", "2"], "the stored recipe");
    assert_eq!(read("y", &[(t, "y".into(), k2)]).await?, ["-", "-"], "another key's cells are hidden");
    assert_eq!(read("z", &[(t, "z".into(), k1)]).await?, ["-", "-"], "a new column reads null");
    assert_eq!(read("y", &[]).await?, ["1", "2"], "nothing was stored");
    assert!(cat.recipes(t).await?.iter().all(|r| r.column_name == "y" && r.op_key == k1));
    Ok(())
}
