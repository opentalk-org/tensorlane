use super::*;
use arrow_array::cast::AsArray;
use fg_model::{Error, rpc::TokenKind};
use futures::TryStreamExt;

fn grant(kind: TokenKind, org: &str) -> Grant {
    Grant { id: "t".into(), kind, org: Some(org.into()), hosts: vec![], policy: None }
}

#[tokio::test]
async fn serve_streams_sql_after_auth() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let (ok, other) = (grant(TokenKind::Client, LOCAL_ORG), grant(TokenKind::Client, "other"));
    let (q, no) = ("SELECT * FROM unnest(range(0, 100000)) AS t(n)", Pending::default());
    let batches: Vec<RecordBatch> =
        serve_sql((&store, &cat), &ok, q, &Params::None, &[], &no, None).await?.try_collect().await?;
    assert!(batches.len() > 1, "results arrive as several batches");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100_000);
    let denied = serve_sql((&store, &cat), &other, q, &Params::None, &[], &no, None).await.map(drop);
    assert!(matches!(denied, Err(Error::Denied(_))), "another org gets only an error");
    let none: Vec<RecordBatch> =
        serve_sql((&store, &cat), &ok, "SELECT 1 AS x LIMIT 0", &Params::None, &[], &no, None)
            .await?
            .try_collect()
            .await?;
    assert_eq!(none[0].schema().field(0).name(), "x", "an empty result keeps its schema");
    let node = grant(TokenKind::Node, LOCAL_ORG);
    assert!(
        serve_sql((&store, &cat), &node, q, &Params::None, &[], &no, None).await.is_err(),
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
    let (leases, no) = ([lease("n0", LOCAL_ORG), lease("n1", "other")], Pending::default());
    let first = async |g: &Grant, q: &str| -> Result<Vec<String>> {
        let b: Vec<RecordBatch> =
            serve_sql((&store, &cat), g, q, &Params::None, &leases, &no, None).await?.try_collect().await?;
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
    let read = async |c: &str, columns: &[(TableId, String, Key)]| -> Result<Vec<String>> {
        let q = format!("SELECT coalesce(CAST({c} AS VARCHAR), '-') FROM t ORDER BY _pos");
        let pending = Pending { columns: columns.to_vec(), views: vec![] };
        let b: Vec<RecordBatch> = serve_sql((&store, &cat), &owner, &q, &Params::None, &[], &pending, None)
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
    let view = |name: &str, from: &str| (name.to_owned(), format!("SELECT * FROM {from}"), "{}".to_owned());
    let views = Pending { columns: vec![], views: vec![view("w", "gone"), view("v", "t")] };
    let q = "SELECT count(*) FROM v";
    let b: Vec<RecordBatch> =
        serve_sql((&store, &cat), &owner, q, &Params::None, &[], &views, None).await?.try_collect().await?;
    let n = b[0].column(0).as_primitive::<arrow_array::types::Int64Type>().value(0);
    assert_eq!(n, 2, "a pending view plans for one query; one over a missing table refuses none");
    assert!(cat.table_id("v").await?.is_none(), "nothing was defined");
    Ok(())
}

#[tokio::test]
async fn versions_table_pushes_filter_sort_and_limit() -> Result<()> {
    use crate::catalog::{Advance, RoundRecord};
    use fg_model::record::VersionKind;
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c").to_str().unwrap()).await?;
    let t = cat.create_table("t").await?;
    for v in 1..=5 {
        let adv = Advance {
            table: t,
            from: (v > 1).then_some(v - 1),
            to: v,
            lance: Some(v),
            kind: VersionKind::Job,
            rows: 1,
            job: None,
            files: vec![],
            coverage: vec![],
        };
        cat.commit(&RoundRecord { round: v, advances: vec![adv], ..Default::default() }).await?;
    }
    let ctx = crate::sql::context(&store, &cat).await?;
    let df = ctx
        .sql("SELECT version FROM fg.versions WHERE table_name = 't' ORDER BY version DESC LIMIT 2")
        .await
        .unwrap();
    let plan = df.clone().create_physical_plan().await.unwrap();
    let text = lance::deps::datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(text.contains("VersionsExec(table=Some(\"t\"), desc=true, fetch=Some(2))"), "{text}");
    let out = df.collect().await.unwrap();
    let got: Vec<i64> = out
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<arrow_array::types::Int64Type>().values().iter().copied())
        .collect();
    assert_eq!(got, [5, 4]);
    Ok(())
}
