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
    assert_eq!(sqlite.len(), 25, "24 tables and the links index");
}

/// Every record decodes from its SQLite table; ids and keys bind and read back in text forms.
#[tokio::test]
async fn catalog_rows_round_trip() {
    let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    raw_sql(SQLITE_SCHEMA).execute(&mut db).await.unwrap();
    let (t, one) = (Time(5), TableId(1));
    let job = Job {
        id: JobId(3),
        name: Some("train".into()),
        status: JobState::Partial,
        submitted: t,
        started: None,
        finished: Some(t),
        git_commit: None,
        git_dirty_hash: None,
        bundle: Some(Key([1; 16])),
        client_host: None,
        pinned: true,
    };
    let insert = "INSERT INTO jobs (id, name, status, submitted, finished, bundle, pinned) VALUES (?, ?, ?, ?, ?, ?, ?)";
    let q = query(insert).bind(job.id).bind(&job.name);
    let q = q.bind(job.status).bind(t).bind(job.finished);
    let q = q.bind(job.bundle).bind(job.pinned);
    q.execute(&mut db).await.unwrap();
    let rows = "INSERT INTO tables (id, name, kind, defined) VALUES (1, 't', 'editable', 5);
        INSERT INTO heads (table_id, version) VALUES (1, 4);
        INSERT INTO versions (table_id, version, committed, rows) VALUES (1, 4, 5, 2);
        INSERT INTO recipes (table_id, column_name, op_key, job, defined, args)
        VALUES (1, 'y', '02020202020202020202020202020202', 'job-3', 5, '[\"x\"]');";
    raw_sql(rows).execute(&mut db).await.unwrap();
    macro_rules! read {
        ($r:ty, $table:literal) => {{
            let sql = concat!("SELECT * FROM ", $table);
            query_as::<_, $r>(sql).fetch_one(&mut db).await.ok()
        }};
    }
    let (column_name, op_key, args) = ("y".into(), Key([2; 16]), Args(vec!["x".into()]));
    let want = (
        Some(Table { id: one, name: "t".into(), kind: TableKind::Editable, defined: t }),
        Some(Head { table_id: one, version: 4 }),
        Some(Version { table_id: one, version: 4, job: None, committed: t, rows: 2 }),
        Some(Recipe { table_id: one, column_name, op_key, job: Some(JobId(3)), defined: t, args }),
    );
    let (tables, heads) = (read!(Table, "tables"), read!(Head, "heads"));
    let (versions, recipes) = (read!(Version, "versions"), read!(Recipe, "recipes"));
    assert_eq!((tables, heads, versions, recipes), want);
    assert_eq!(read!(Job, "jobs"), Some(job));
    let bad = "UPDATE jobs SET status = 'done'; UPDATE heads SET version = -1";
    raw_sql(bad).execute(&mut db).await.unwrap();
    assert_eq!((read!(Job, "jobs"), read!(Head, "heads")), (None, None));
    let file = "INSERT INTO files (table_id, id, fragment, version, rows, tail_start, tail_end) VALUES (?, 9, 9, 4, 2, 0, 0)";
    query(file).bind(1).execute(&mut db).await.unwrap();
    assert!(query(file).bind(2).execute(&mut db).await.is_err(), "file ids are global");
}
