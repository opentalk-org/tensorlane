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
    assert_eq!(sqlite.len(), 29, "25 tables, the links index and three `files` indexes");
}

/// Every record decodes from its SQLite table; ids and keys bind and read back in text forms.
#[tokio::test]
async fn catalog_rows_round_trip() {
    let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    raw_sql(SQLITE_SCHEMA).execute(&mut db).await.unwrap();
    let (t, one) = (Time(5), TableId(1));
    let job = (JobId(3), Some("train".to_owned()), JobState::Partial, Some(t), Some("ab".repeat(32)), true);
    let insert = "INSERT INTO jobs (id, name, status, submitted, finished, bundle, pinned) VALUES (?, ?, ?, ?, ?, ?, ?)";
    let q = query(insert).bind(job.0).bind(&job.1);
    let q = q.bind(job.2).bind(t).bind(job.3);
    let q = q.bind(job.4.clone()).bind(job.5);
    q.execute(&mut db).await.unwrap();
    let rows = "INSERT INTO tables (id, name, kind, defined) VALUES (1, 't', 'editable', 5);
        INSERT INTO heads (table_id, version) VALUES (1, 4);
        INSERT INTO versions (table_id, version, committed, rows) VALUES (1, 4, 5, 2);
        INSERT INTO recipes (table_id, column_name, op_key, job, defined, args, recipe)
        VALUES (1, 'y', '02020202020202020202020202020202', 'job-3', 5, '[\"x\"]', '02020202020202020202020202020202');";
    raw_sql(rows).execute(&mut db).await.unwrap();
    macro_rules! read {
        ($r:ty, $table:literal) => {{
            let sql = concat!("SELECT * FROM ", $table);
            query_as::<_, $r>(sql).fetch_one(&mut db).await.ok()
        }};
    }
    let (column_name, op_key, args) = ("y".into(), Key([2; 16]), Args(vec!["x".into()]));
    let (tables, heads) = (read!(Table, "tables").unwrap(), read!(Head, "heads").unwrap());
    let (v, r) = (read!(Version, "versions").unwrap(), read!(Recipe, "recipes").unwrap());
    let table = (tables.id, tables.name, tables.kind, tables.defined, tables.index_cols, tables.disk_cache);
    assert_eq!(table, (one, "t".into(), TableKind::Editable, t, "[]".into(), false));
    assert_eq!((heads.table_id, heads.version, heads.lance), (one, 4, 0));
    assert_eq!(
        (v.version, v.job, v.committed, v.rows, v.lance, v.kind, v.round),
        (4, None, t, 2, 0, VersionKind::Job, None)
    );
    let recipe = (r.table_id, r.column_name, r.op_key, r.job, r.defined, r.args, r.recipe, r.removed);
    assert_eq!(recipe, (one, column_name, op_key, Some(JobId(3)), t, args, op_key, None));
    let j = read!(Job, "jobs").unwrap();
    assert_eq!(
        (j.id, j.name, j.status, j.finished, j.bundle, j.pinned, j.targets),
        (job.0, job.1, job.2, job.3, job.4, job.5, "[]".into())
    );
    let bad = "UPDATE jobs SET status = 'done'; UPDATE heads SET version = -1";
    raw_sql(bad).execute(&mut db).await.unwrap();
    assert_eq!((read!(Job, "jobs"), read!(Head, "heads")), (None, None));
    let file = "INSERT INTO files (table_id, id, fragment, version, rows, tail_start, tail_end) VALUES (?, 9, 9, 4, 2, 0, 0)";
    query(file).bind(1).execute(&mut db).await.unwrap();
    assert!(query(file).bind(2).execute(&mut db).await.is_err(), "file ids are global");
}
