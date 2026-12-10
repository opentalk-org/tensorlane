use super::*;
use sqlx::{Connection, SqliteConnection, query, query_as, raw_sql};

/// Each `CREATE TABLE` line, column name and `PRIMARY KEY` line, per table.
fn tables(schema: &'static str) -> Vec<Vec<&'static str>> {
    let word = |l: &'static str| match l.trim() {
        l if l.starts_with("CREATE") || l.starts_with("PRIMARY") => l,
        l => l.split(' ').next().unwrap(),
    };
    let blocks = schema.split(");").map(|b| b.lines().map(word).filter(|w| !w.is_empty()));
    blocks.map(Vec::from_iter).filter(|t| !t.is_empty()).collect()
}

#[test]
fn schema_files_declare_the_same_tables() {
    let sqlite = tables(SQLITE_SCHEMA);
    assert_eq!(sqlite, tables(POSTGRES_SCHEMA));
    assert_eq!(sqlite.len(), 18, "17 operational/cluster tables and the links index (zero legacy catalog)");
}

/// Every record decodes from its SQLite table; ids and keys bind and read back in text forms.
#[tokio::test]
async fn catalog_rows_round_trip() {
    let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    raw_sql(SQLITE_SCHEMA).execute(&mut db).await.unwrap();
    let t = Time(5);
    let job = (JobId(3), Some("train".to_owned()), JobState::Partial, Some(t), Some("ab".repeat(32)), true);
    let insert = "INSERT INTO jobs (id, name, status, submitted, finished, bundle, pinned) VALUES (?, ?, ?, ?, ?, ?, ?)";
    let q = query(insert).bind(job.0).bind(&job.1);
    let q = q.bind(job.2).bind(t).bind(job.3);
    let q = q.bind(job.4.clone()).bind(job.5);
    q.execute(&mut db).await.unwrap();
    macro_rules! read {
        ($r:ty, $table:literal) => {{
            let sql = concat!("SELECT * FROM ", $table);
            query_as::<_, $r>(sql).fetch_one(&mut db).await.ok()
        }};
    }
    let j = read!(Job, "jobs").unwrap();
    assert_eq!(
        (j.id, j.name, j.status, j.finished, j.bundle, j.pinned, j.targets),
        (job.0, job.1, job.2, job.3, job.4, job.5, "[]".into())
    );
    raw_sql("UPDATE jobs SET status = 'done'").execute(&mut db).await.unwrap();
    assert_eq!(read!(Job, "jobs"), None);
}
