//! Tests for `collect_bounded_batches`, `enforce_batch_budgets`, `TokenGrant`, and `OtlpConfig`.

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::stream;
use std::{
    fs,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tl_core::{Error, Result};
use tl_gateway::{
    Quotas,
    GatewayBackend, OtlpConfig, ProjectGatewayBackend, ProjectSqlFn, ProjectTelemetryFn, TokenGrant,
    collect_bounded_batches, enforce_batch_budgets,
};

fn int_batch(vals: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vals))]).unwrap()
}

#[tokio::test]
async fn collect_bounded_batches_enforces_rows_bytes_and_timeout() {
    // 1. Within budget succeeds.
    let quotas = Quotas {
        max_query_rows: 4,
        max_query_bytes: 1024 * 1024,
        query_timeout_ms: 1000,
        ..Default::default()
    };
    let mut s = stream::iter(vec![Ok(int_batch(vec![1, 2])), Ok(int_batch(vec![3, 4]))]);
    let got =
        collect_bounded_batches(&mut s, &quotas, Instant::now() + Duration::from_secs(1)).await.unwrap();
    assert_eq!(got.len(), 2);
    enforce_batch_budgets(&got, &quotas).unwrap();

    // 2. Exceeding row budget fails loudly.
    let mut over_rows = stream::iter(vec![Ok(int_batch(vec![1, 2, 3])), Ok(int_batch(vec![4, 5]))]);
    let err = collect_bounded_batches(&mut over_rows, &quotas, Instant::now() + Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("row budget exceeded"), "unexpected error: {err}");

    // 3. Exceeding byte budget fails loudly.
    let tiny_bytes = Quotas { max_query_bytes: 1, ..quotas.clone() };
    let mut over_bytes = stream::iter(vec![Ok(int_batch(vec![1, 2]))]);
    let err = collect_bounded_batches(&mut over_bytes, &tiny_bytes, Instant::now() + Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("byte budget exceeded"), "unexpected error: {err}");

    // 4. Exceeding deadline fails with timeout.
    let pending = stream::pending::<Result<RecordBatch>>();
    futures::pin_mut!(pending);
    let err = collect_bounded_batches(&mut pending, &quotas, Instant::now() + Duration::from_millis(30))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timed out"), "unexpected error: {err}");
}

#[test]
fn token_grant_from_app_grant_and_otlp_url_validation() {
    let tables = ["main.tlane:events".to_owned(), "main.tlane:metrics".to_owned()].into();
    let scope = tl_run::Scope { tables: Some(tables), ..(*tl_run::Scope::everything()).clone() };
    let caller = tl_run::Caller { scope: Arc::new(scope), ..tl_run::Caller::unlimited("app", tl_run::StoreId("s".into())) };
    let grant = TokenGrant::of_app(&caller, "demo", "main");
    assert_eq!(grant.principal, "app");
    let allowed = grant.allowed_tables.as_ref().unwrap();
    assert!(allowed.contains("main.tlane:events"));
    assert!(allowed.contains("main.tlane:metrics"));

    assert_eq!(
        OtlpConfig::new("http://127.0.0.1:4318").metrics_url().unwrap(),
        "http://127.0.0.1:4318/v1/metrics"
    );
    assert_eq!(
        OtlpConfig::new("http://127.0.0.1:4318/").metrics_url().unwrap(),
        "http://127.0.0.1:4318/v1/metrics"
    );
    assert_eq!(
        OtlpConfig::new("https://otel.example.com/v1/metrics").metrics_url().unwrap(),
        "https://otel.example.com/v1/metrics"
    );
    assert!(OtlpConfig::new("ftp://invalid").metrics_url().is_err());
    assert!(OtlpConfig::new("").metrics_url().is_err());
}

#[tokio::test]
async fn project_gateway_backend_forwards_pinned_commit_and_honors_revocation() {
    let dir = std::env::temp_dir().join(format!("tl_gw_pinned_test_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let repo = dir.join("repo");
    let store_dir = dir.join("store");
    fs::create_dir_all(&repo).unwrap();
    fs::create_dir_all(&store_dir).unwrap();
    let project = tl_server::open_local_project(&store_dir, &repo).await.unwrap();

    let seen_commits: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_ref = seen_commits.clone();
    let sql_fn: ProjectSqlFn<_> = Arc::new(move |_proj, _caller, _branch, pinned_commit, _query| {
        seen_ref.lock().unwrap().push(pinned_commit);
        Box::pin(async { Err(Error::Runtime("sentinel-stop".into())) })
    });
    let tel_fn: ProjectTelemetryFn<_> =
        Arc::new(|proj, caller| Box::pin(async move { proj.telemetry(&caller.unwrap()) }));

    let backend = ProjectGatewayBackend::new(
        "demo",
        project.store().clone(),
        project,
        sql_fn,
        tel_fn,
    );

    let mut pinned_grant = TokenGrant::full_access("share-user", "demo");
    pinned_grant.pinned_commit = Some("commit-pinned-v1".into());
    backend.register_token("pinned-tok", pinned_grant).unwrap();
    backend.register_token("live-tok", TokenGrant::full_access("owner", "demo")).unwrap();

    assert!(backend.is_valid("pinned-tok"));
    let pinned_session = backend.authorize("pinned-tok", "demo").unwrap();
    assert_eq!(pinned_session.pinned_commit.as_deref(), Some("commit-pinned-v1"));
    let _ = backend.execute_sql(&pinned_session, "SELECT 1").await;

    let live_session = backend.authorize("live-tok", "demo").unwrap();
    assert_eq!(live_session.pinned_commit, None);
    let _ = backend.execute_sql(&live_session, "SELECT 1").await;

    assert_eq!(
        *seen_commits.lock().unwrap(),
        vec![Some("commit-pinned-v1".to_owned()), None],
        "ProjectGatewayBackend must forward session.pinned_commit to sql_fn"
    );

    assert!(backend.revoke_token("pinned-tok").unwrap());
    assert!(!backend.is_valid("pinned-tok"));
    assert!(backend.authorize("pinned-tok", "demo").is_err());

    let _ = fs::remove_dir_all(&dir);
}
