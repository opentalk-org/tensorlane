//! Integration test: migrating a pre-existing 19-column SQLite `jobs` catalog to include
//! nullable `tlane`, `trun`, and `tvar` columns, and querying them via `fg.jobs`.

use fg_coordinator::catalog::Catalog;
use fg_model::ids::JobId;
use fg_model::record::{Job, JobState, Query, Time};
use sqlx::SqlitePool;
use sqlx::sqlite::SqliteConnectOptions;
use std::str::FromStr;

#[tokio::test]
async fn old_sqlite_jobs_table_migrates_and_persists_tlane_trun_tvar() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("legacy_catalog.sqlite");
    let url = format!("sqlite://{}", db.display());

    // Create a legacy 19-column `jobs` table (without tlane, trun, tvar) and insert a legacy row.
    let opts = SqliteConnectOptions::from_str(&url).unwrap().create_if_missing(true);
    let pool = SqlitePool::connect_with(opts).await.unwrap();
    sqlx::raw_sql(
        r#"
        CREATE TABLE jobs (
            id TEXT NOT NULL,
            name TEXT,
            status TEXT NOT NULL,
            submitted INTEGER NOT NULL,
            started INTEGER,
            finished INTEGER,
            git_commit TEXT,
            git_dirty_hash TEXT,
            bundle TEXT,
            client_host TEXT,
            pinned BOOLEAN NOT NULL,
            project_id INTEGER NOT NULL DEFAULT 1,
            ir TEXT,
            targets TEXT NOT NULL DEFAULT '[]',
            inputs TEXT NOT NULL DEFAULT '[]',
            options TEXT NOT NULL DEFAULT '{}',
            workers TEXT NOT NULL DEFAULT '[]',
            error TEXT,
            progress TEXT,
            PRIMARY KEY (id)
        );
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO jobs VALUES (?1, 'legacy', 'succeeded', 100, 101, 102, \
         NULL, NULL, NULL, NULL, 0, 1, NULL, '[]', '[]', '{}', '[]', NULL, NULL)",
    )
    .bind(JobId(1))
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // Opening via Catalog::open must idempotently ALTER TABLE jobs ADD COLUMN {tlane, trun, tvar}.
    let cat = Catalog::open(&db.display().to_string()).await.unwrap();
    let rows =
        cat.rows::<Job>(Query { order: Some("submitted".into()), ..Default::default() }).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name.as_deref(), Some("legacy"));
    assert_eq!(rows[0].tlane, None);
    assert_eq!(rows[0].trun, None);
    assert_eq!(rows[0].tvar, None);

    // Writing a new Job with tlane/trun/tvar must persist and read back identically.
    let new_job = Job {
        id: JobId(2),
        name: Some("modern".into()),
        status: JobState::Succeeded,
        submitted: Time(200),
        started: Some(Time(200)),
        finished: Some(Time(201)),
        project_id: 1,
        targets: "[]".into(),
        inputs: "[]".into(),
        options: "{}".into(),
        workers: "[]".into(),
        tlane: Some("namespace demo\n".into()),
        trun: Some("project(\"p\")\n".into()),
        tvar: Some("x = 1\n".into()),
        ..Job::default()
    };
    cat.put(&[new_job]).await.unwrap();

    let got = cat.job(JobId(2)).await.unwrap().expect("job 2 should exist");
    assert_eq!(got.tlane.as_deref(), Some("namespace demo\n"));
    assert_eq!(got.trun.as_deref(), Some("project(\"p\")\n"));
    assert_eq!(got.tvar.as_deref(), Some("x = 1\n"));
}
