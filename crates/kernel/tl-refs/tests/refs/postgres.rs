//! `PostgresRefs` on the server at `TL_TEST_PG_URL`. Every test works in a schema of its own.
use std::sync::Arc;

use bytes::Bytes;
use sqlx::{Connection, PgConnection};
use tl_core::Error;
use tl_objects::{Objects, Payload};
use tl_refs::{PostgresRefs, PostgresRefsConfig, RefKeys, Refs};

use super::{body, check_kv, check_lifecycle, check_list, check_races, objects};

struct Schema {
    url: String,
    name: String,
    dir: tempfile::TempDir,
}

impl Schema {
    async fn create() -> Option<Self> {
        let Ok(url) = std::env::var("TL_TEST_PG_URL") else {
            eprintln!("skipped: TL_TEST_PG_URL is not set");
            return None;
        };
        let schema = Self {
            url,
            name: format!("tl_{}", uuid::Uuid::new_v4().simple()),
            dir: tempfile::tempdir().unwrap(),
        };
        schema.admin(format!("CREATE SCHEMA {}", schema.name)).await;
        Some(schema)
    }

    async fn admin(&self, statement: String) {
        let mut connection = PgConnection::connect(&self.url).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement)).execute(&mut connection).await.unwrap();
    }

    fn objects(&self) -> Arc<dyn Objects> {
        objects(&self.dir)
    }

    fn config(&self) -> PostgresRefsConfig {
        let join = if self.url.contains('?') { '&' } else { '?' };
        let url = format!("{}{join}options[search_path]={}", self.url, self.name);
        PostgresRefsConfig { url, max_conns: 4 }
    }

    async fn connect(&self) -> PostgresRefs {
        PostgresRefs::connect(&self.config(), self.objects()).await.unwrap()
    }

    async fn drop(self) {
        self.admin(format!("DROP SCHEMA {} CASCADE", self.name)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_refs() {
    let Some(schema) = Schema::create().await else { return };
    // Peers may create the tables at the same time.
    let (a, b, c, d) = tokio::join!(schema.connect(), schema.connect(), schema.connect(), schema.connect());
    check_lifecycle(&a).await;
    check_list(&a).await;
    check_kv(&a).await;
    super::check_explicit_generations!(&a);
    let huge = a.migrate_in("refs/huge", None, body("x"), 1 << 63).await;
    assert!(matches!(huge, Err(Error::Definition(_))));
    assert!(a.migrate_in("refs/huge", None, body("x"), i64::MAX as u64).await.unwrap());
    let last = a.get("refs/huge").await.unwrap();
    assert!(a.cas("refs/huge", last.token.as_ref(), body("y")).await.is_err());
    let handles = [a, b, c, d].map(|refs| Arc::new(refs) as Arc<dyn Refs>);
    check_races(handles.into()).await;
    schema.drop().await;
}

#[tokio::test]
async fn postgres_commits_are_mirrored_and_never_replaced() {
    let Some(schema) = Schema::create().await else { return };
    let (refs, store) = (schema.connect().await, schema.objects());
    let commit = Bytes::from_static(b"commit");
    for _ in 0..2 {
        refs.put_commit("0a", commit.clone()).await.unwrap();
    }
    assert_eq!(store.get("commits/0a.cbor").await.unwrap().unwrap().0, commit);
    assert!(refs.put_commit("0a", Bytes::from_static(b"other")).await.is_err());
    assert!(refs.put_commit("0A", commit.clone()).await.is_err());
    // The table alone notices a difference, and an equal commit restores the lost object.
    let mirrored = ["commits/0a.cbor".to_owned()];
    store.delete_batch(&mirrored).await.unwrap();
    assert!(refs.put_commit("0a", Bytes::from_static(b"other")).await.is_err());
    store.delete_batch(&mirrored).await.unwrap();
    refs.put_commit("0a", commit.clone()).await.unwrap();
    assert_eq!(store.get("commits/0a.cbor").await.unwrap().unwrap().0, commit);
    // A commit from before the cutover exists only as an object, and it alone notices a difference.
    store.put("commits/0b.cbor", Payload::Bytes(Bytes::from_static(b"old"))).await.unwrap();
    assert_eq!(refs.get_commit("0b").await.unwrap(), body("old"));
    assert!(refs.put_commit("0b", Bytes::from_static(b"new")).await.is_err());
    assert_eq!(refs.get_commit("0c").await.unwrap(), None);
    schema.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cutover_loses_no_postgres_write() {
    let Some(schema) = Schema::create().await else { return };
    let refs = Arc::new(schema.connect().await);
    let fence = RefKeys::migrated_to();
    // The row behind the fence is not a ref until someone writes it.
    assert_eq!(refs.get(fence).await.unwrap(), Default::default());
    assert_eq!(refs.list("refs/", None, 9).await.unwrap(), []);
    for round in 0..40 {
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let (refs, key) = (refs.clone(), format!("refs/heads/{writer}"));
                tokio::spawn(async move {
                    loop {
                        let token = refs.get(&key).await.unwrap().token;
                        match refs.cas(&key, token.as_ref(), body("x")).await {
                            Ok(won) => assert!(won),
                            Err(error) => return assert_eq!(error, Error::PlanStale),
                        }
                    }
                })
            })
            .collect();
        // Cut over in the middle of their writes.
        while refs.list("refs/heads/", None, 9).await.unwrap().len() < 4 {
            tokio::task::yield_now().await;
        }
        let open = refs.get(fence).await.unwrap();
        assert!(refs.cas(fence, open.token.as_ref(), body("object")).await.unwrap());
        let copied = refs.list("refs/heads/", None, 9).await.unwrap();
        for writer in writers {
            writer.await.unwrap();
        }
        assert_eq!(refs.list("refs/heads/", None, 9).await.unwrap(), copied, "round {round}");
        let (new, old) = ("refs/heads/new", &copied[0]);
        assert_eq!(refs.cas(new, None, body("x")).await, Err(Error::PlanStale));
        assert_eq!(refs.cas(&old.key, old.state.token.as_ref(), None).await, Err(Error::PlanStale));
        assert_eq!(refs.get(new).await.unwrap(), Default::default());
        // Moving back lifts the fence.
        let fenced = refs.get(fence).await.unwrap();
        assert_eq!(fenced.generation, 2 * round + 1);
        assert!(refs.cas(fence, fenced.token.as_ref(), None).await.unwrap());
    }
    schema.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_existing_database_is_never_set_up() {
    let Some(schema) = Schema::create().await else { return };
    for _ in 0..2 {
        let refs = PostgresRefs::existing(&schema.config(), schema.objects()).await.unwrap();
        assert!(refs.get("refs/a").await.is_err(), "the first look made the tables");
    }
    let made = schema.connect().await;
    assert!(made.cas("refs/a", None, body("x")).await.unwrap());
    let refs = PostgresRefs::existing(&schema.config(), schema.objects()).await.unwrap();
    assert_eq!(refs.get("refs/a").await.unwrap().body, body("x"));
    schema.drop().await;
}
