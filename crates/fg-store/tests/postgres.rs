//! The Postgres catalog (`FG_TEST_PG` names a server; each test makes its own database).
use fg_model::Result;
use fg_model::fleet::{Chain, LinkRow, Secret};
use fg_model::ids::{JobId, Key, Pos, TableId};
use fg_model::record::{ChainKind, ChainStatus, Query, Time, VersionKind};
use fg_store::catalog::{Advance, Catalog, RoundRecord};
use fg_store::records::pos_key;
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt};
use sqlx::{Connection, PgConnection};

async fn postgres() -> Option<Catalog> {
    let url = std::env::var("FG_TEST_PG").ok()?;
    let name = format!("fg_{}", std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos());
    let mut admin = PgConnection::connect(&url).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"))).execute(&mut admin).await.unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    Some(Catalog::connect(&format!("{base}/{name}")).await.unwrap())
}

fn advance(table: TableId, from: Option<u64>) -> Advance {
    let (kind, files, coverage, job) = (VersionKind::Edit, vec![], vec![], None);
    let to = from.map_or(1, |v| v + 1);
    Advance { table, from, to, lance: Some(to), kind, rows: 1, job, files, coverage }
}

/// The rows of `b` as text, without its timestamps (each backend stamps its own clock).
fn content(b: arrow_array::RecordBatch) -> String {
    let at = |i: &usize| !matches!(b.column(*i).data_type(), arrow_schema::DataType::Timestamp(..));
    format!("{:?}", b.project(&(0..b.num_columns()).filter(at).collect::<Vec<_>>()).unwrap())
}

async fn exercise(c: &Catalog) -> Result<String> {
    let (t, k1, k2) = (c.create_table("t").await?, Key([1; 16]), Key([2; 16]));
    let (kind, status, job, op_key) = (ChainKind::Source, ChainStatus::Open, JobId(3), k2);
    let chain = Chain { call_key: k1, table_id: t, op_key, block: 0, kind, status, links: 2, job, seed: 7 };
    let link = |k: u64, hi: i64, end: bool| LinkRow {
        call_key: k1,
        k,
        key: Key([k as u8; 16]),
        prev_state: k2,
        state: None,
        input_digest: k2,
        read_version: 1,
        read_end: pos_key(&Pos(vec![0, hi])),
        reads: format!(r#"[{{"producer":0,"lo":null,"hi":[0,{hi}],"end":{end}}}]"#),
        rows: "[]".into(),
        job,
        committed: Time(1),
    };
    let (links, advances) = (vec![link(0, 9, false), link(1, 19, true)], vec![advance(t, None)]);
    c.commit(&RoundRecord { round: 1, advances, chains: vec![chain], links, ..Default::default() }).await?;
    let secret =
        Secret { org: "o".into(), name: "s".into(), sealed: vec![0, 255], version: 1, created: Time(2) };
    c.put(&[secret.clone(), Secret { name: "z".into(), ..secret }]).await?;
    let z = Query { filter: Some("name = ?".into()), binds: vec!["z".into()], ..Default::default() };
    assert_eq!((c.delete::<Secret>(z.clone()).await?, c.delete::<Secret>(z).await?), (1, 0), "secret rm");
    let filter = Some("org = ? AND name <> '?'".into());
    let q = Query { filter, binds: vec!["o".into()], ..Default::default() };
    let at = async |hi| c.link_at(k1, 0, &Pos(vec![0, hi])).await.unwrap().map(|l| l.k);
    let ranks = (c.rank(t, "w1").await?, c.rank(t, "w2").await?, c.rank(t, "w1").await?);
    let reads =
        (c.chains(&[k1, k2]).await?, at(3).await, at(10).await, at(40).await, ranks, c.keeps(k1).await?);
    let names = ["versions", "recipes", "tables", "jobs", "ops", "workers", "edges", "projects", "nodes"];
    let system = try_join_all(names.map(|n| fg_store::system::rows(c, n))).await?;
    let system: Vec<_> = system.into_iter().flatten().map(content).collect();
    Ok(format!("{:?} {reads:?} {:?} {system:?}", c.rows::<Secret>(q).await?, c.head_row(t).await?))
}

#[tokio::test]
async fn both_backends_answer_records_alike() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let lite = exercise(&Catalog::connect(&format!("sqlite://{}/c", dir.path().display())).await?).await?;
    assert!(
        lite.contains("[0, 255]")
            && !lite.contains("\"z\"")
            && lite.contains("Some(0), Some(1), Some(1), (1, 2, 1), []"),
        "{lite}"
    );
    let Some(pg) = postgres().await else { return Ok(()) };
    assert_eq!(exercise(&pg).await?, lite);
    Ok(())
}

#[tokio::test]
async fn postgres_keeps_every_row_of_5000_concurrent_appends() -> Result<()> {
    let Some(c) = postgres().await else { return Ok(()) };
    let tables = try_join_all(["a", "b", "c", "d"].map(|n| c.create_table(n))).await?;
    let append = async |n: usize| -> Result<u64> {
        let t = tables[n % tables.len()];
        for _ in 0..10_000 {
            let advances = vec![advance(t, c.head(t).await?)];
            if c.commit(&RoundRecord { advances, ..Default::default() }).await.is_ok() {
                return Ok(c.reserve("files", 1).await?.start);
            }
        }
        panic!("no commit of table {t:?} in 10,000 tries")
    };
    let mut ids: Vec<u64> =
        futures::stream::iter(0..5000).map(append).buffer_unordered(32).try_collect().await?;
    ids.sort();
    assert_eq!(ids, (1..=5000).collect::<Vec<_>>(), "counters hand out each id once");
    for t in tables {
        assert_eq!((c.versions(t).await?.len(), c.head(t).await?), (1250, Some(1250)), "lost or doubled");
    }
    Ok(())
}
