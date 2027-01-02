//! Refs, commits and unit cache in three Postgres tables. Every operation is one statement, so there is
//! no coordinator and a row's generation is its version. Generation 0 marks a row never written through
//! `Refs`, which reads as absent.
use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tl_core::{Error, Result, invalid, runtime};
use tl_objects::{Objects, check_key, check_prefix};
use tl_types::CasToken;

use crate::{RefListEntry, RefState, Refs, commits};

/// `COLLATE "C"` gives the primary key the byte order that `ObjectRefs` lists in.
const TABLES: [&str; 3] = [
    r#"CREATE TABLE IF NOT EXISTS refs (key TEXT COLLATE "C" PRIMARY KEY, gen BIGINT NOT NULL, updated_ms BIGINT NOT NULL, body BYTEA)"#,
    "CREATE TABLE IF NOT EXISTS commits (hash TEXT PRIMARY KEY, cbor BYTEA NOT NULL)",
    "CREATE TABLE IF NOT EXISTS kv_cache (key TEXT PRIMARY KEY, val BYTEA NOT NULL, updated_ms BIGINT NOT NULL)",
];
/// Concurrent `CREATE TABLE IF NOT EXISTS` can fail, so peers that start together take turns.
const SCHEMA_LOCK: &str = "SELECT pg_advisory_xact_lock(7809911821902049652)";

/// Row that every write locks, so that it must exist before the first cutover.
const FENCE_ROW: &str = "INSERT INTO refs (key, gen, updated_ms, body) VALUES ('refs/_migrated_to', 0, 0, NULL) ON CONFLICT DO NOTHING";

const GET: &str = "SELECT gen, body FROM refs WHERE key = $1 AND gen > 0";
/// Both writes take `(key, body, next generation, whether the fence does not apply[, expected generation])` and
/// return `(fenced, written)`.
///
/// Reading the fence without a lock would let a write whose snapshot predates the cutover commit after
/// the cutover has copied the refs. The shared lock orders the two: setting the fence waits for writes in
/// progress, and a later write sees the row as the cutover left it. The fence itself stays writable.
const CREATE: &str = "WITH fence AS MATERIALIZED (\
        SELECT body IS NOT NULL AND NOT $4 AS up FROM refs WHERE key = 'refs/_migrated_to' AND key <> $1 FOR SHARE), \
    written AS (INSERT INTO refs AS ref (key, gen, updated_ms, body) \
        SELECT $1, $3, (extract(epoch FROM clock_timestamp()) * 1000)::bigint, $2 \
        WHERE NOT EXISTS (SELECT FROM fence WHERE up) \
        ON CONFLICT (key) DO UPDATE SET gen = EXCLUDED.gen, updated_ms = EXCLUDED.updated_ms, \
            body = EXCLUDED.body WHERE ref.gen = 0 RETURNING 1) \
    SELECT EXISTS (SELECT FROM fence WHERE up), EXISTS (SELECT FROM written)";
const UPDATE: &str = "WITH fence AS MATERIALIZED (\
        SELECT body IS NOT NULL AND NOT $4 AS up FROM refs WHERE key = 'refs/_migrated_to' AND key <> $1 FOR SHARE), \
    written AS (UPDATE refs SET gen = $3, \
        updated_ms = (extract(epoch FROM clock_timestamp()) * 1000)::bigint, body = $2 \
        WHERE key = $1 AND gen = $5 AND NOT EXISTS (SELECT FROM fence WHERE up) RETURNING 1) \
    SELECT EXISTS (SELECT FROM fence WHERE up), EXISTS (SELECT FROM written)";
/// Two statements, since a bound that may be null would keep the shared plan from using it.
const LIST: &str = "SELECT key, gen, body, updated_ms FROM refs \
    WHERE key >= $1 AND key > $2 AND body IS NOT NULL ORDER BY key LIMIT $3";
const LIST_BELOW: &str = "SELECT key, gen, body, updated_ms FROM refs \
    WHERE key >= $1 AND key > $2 AND key < $4 AND body IS NOT NULL ORDER BY key LIMIT $3";
const VERSIONS: &str =
    "SELECT key, gen, body, updated_ms FROM refs WHERE key > $1 AND gen > 0 ORDER BY key LIMIT $2";
const KV_GET: &str = "SELECT key, val FROM kv_cache WHERE key = ANY($1)";
const KV_PUT: &str = "INSERT INTO kv_cache (key, val, updated_ms) \
    SELECT key, val, (extract(epoch FROM clock_timestamp()) * 1000)::bigint \
    FROM unnest($1::text[], $2::bytea[]) AS entry (key, val) \
    ON CONFLICT (key) DO UPDATE SET val = EXCLUDED.val, updated_ms = EXCLUDED.updated_ms";
const COMMIT_GET: &str = "SELECT cbor FROM commits WHERE hash = $1";
const COMMIT_PUT: &str = "INSERT INTO commits (hash, cbor) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING";

/// Connection pool settings for the optional 3-table `PostgresRefs` backend.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresRefsConfig {
    /// `postgres://` URL. May carry a password, so `Debug` leaves it out.
    pub url: String,
    pub max_conns: u32,
}

impl std::fmt::Debug for PostgresRefsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("PostgresRefsConfig").field("max_conns", &self.max_conns).finish_non_exhaustive()
    }
}

/// Optional ref store for more than one commit per second on a branch.
pub struct PostgresRefs {
    pool: PgPool,
    objects: Arc<dyn Objects>,
}

fn token(generation: i64) -> CasToken {
    CasToken { etag: format!("pg-{generation}"), provider_gen: None }
}

/// The generation in a token of this backend. Any other token, such as one read before a cutover,
/// matches no row.
fn token_generation(expected: &CasToken) -> Option<i64> {
    let generation = expected.etag.strip_prefix("pg-")?.parse().ok()?;
    (generation > 0 && token(generation) == *expected).then_some(generation)
}

/// The first string after every string that starts with `prefix`, or `None` if there is none.
fn upper_bound(prefix: &str) -> Option<String> {
    let mut bound = prefix.to_owned();
    while let Some(last) = bound.pop() {
        // Surrogates are not characters, so the range skips them.
        if let Some(next) = (last..=char::MAX).nth(1) {
            bound.push(next);
            return Some(bound);
        }
    }
    None
}

fn state(generation: i64, body: Option<Vec<u8>>) -> Result<RefState> {
    let token = Some(token(generation));
    Ok(RefState {
        body: body.map(Bytes::from),
        generation: u64::try_from(generation).map_err(runtime)?,
        token,
    })
}

/// Key, generation, body and time of the last change.
type Row = (String, i64, Option<Vec<u8>>, i64);

fn entry((key, generation, body, updated_ms): Row) -> Result<RefListEntry> {
    let modified_ms = u64::try_from(updated_ms).map_err(runtime)?;
    Ok(RefListEntry { key, state: state(generation, body)?, modified_ms })
}

/// A generation as Postgres stores it.
fn column(key: &str, generation: u64) -> Result<i64> {
    i64::try_from(generation)
        .map_err(|_| invalid(format!("{key}: generation {generation} exceeds the Postgres range")))
}

impl PostgresRefs {
    /// Connect and create missing tables. `objects` keeps a copy of every commit.
    pub async fn connect(config: &PostgresRefsConfig, objects: Arc<dyn Objects>) -> Result<Self> {
        let Self { pool, objects } = Self::existing(config, objects).await?;
        let mut tx = pool.begin().await.map_err(runtime)?;
        for statement in [SCHEMA_LOCK].into_iter().chain(TABLES).chain([FENCE_ROW]) {
            sqlx::query(statement).execute(&mut *tx).await.map_err(runtime)?;
        }
        tx.commit().await.map_err(runtime)?;
        Ok(Self { pool, objects })
    }

    /// Connect to a database that has the tables already. This never makes them.
    pub async fn existing(config: &PostgresRefsConfig, objects: Arc<dyn Objects>) -> Result<Self> {
        if config.max_conns == 0 {
            return Err(invalid("Postgres refs need at least one connection"));
        }
        let options = PgPoolOptions::new().max_connections(config.max_conns);
        let pool = options.connect(&config.url).await.map_err(runtime)?;
        Ok(Self { pool, objects })
    }

    /// `cas` for the migration that fills this backend while its fence stops everybody else. It writes
    /// `generation` itself, and returns `false` unless that exceeds the current one, so generations never
    /// regress.
    pub async fn migrate_in(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
        generation: u64,
    ) -> Result<bool> {
        let generation = column(key, generation)?;
        Ok(self.write(key, expected, value, Some(generation), true).await?.is_some())
    }

    /// Fails with `PlanStale` once a cutover has fenced this backend, unless this is the `migration` itself.
    async fn write(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        body: Option<Bytes>,
        explicit: Option<i64>,
        migration: bool,
    ) -> Result<Option<CasToken>> {
        check_key(key)?;
        let current = match expected {
            Some(token) => match token_generation(token) {
                Some(generation) => generation,
                None => return Ok(None),
            },
            None => 0,
        };
        let next = current.checked_add(1).ok_or_else(|| runtime(format!("{key}: generation overflow")))?;
        let generation = explicit.unwrap_or(next);
        if generation < next {
            return Ok(None);
        }
        let statement = if expected.is_some() { UPDATE } else { CREATE };
        let query = sqlx::query_as::<_, (bool, bool)>(statement).bind(key).bind(body.as_deref());
        let query = query.bind(generation).bind(migration);
        let query = if expected.is_some() { query.bind(current) } else { query };
        let (fenced, written) = query.fetch_one(&self.pool).await.map_err(runtime)?;
        if fenced { Err(Error::PlanStale) } else { Ok(written.then(|| token(generation))) }
    }

    /// Store a content-addressed commit in both the table and `commits/<hash>.cbor`, so the bucket stays
    /// restorable without the database. The conditional object write also makes earlier local payloads
    /// durable before a ref can name this commit. Fails if either holds other bytes under `hash`.
    pub async fn put_commit(&self, hash: &str, cbor: Bytes) -> Result<()> {
        commits::key(hash)?;
        let row = async {
            let insert = sqlx::query(COMMIT_PUT).bind(hash).bind(&cbor[..]).execute(&self.pool);
            if insert.await.map_err(runtime)?.rows_affected() == 1 {
                return Ok(());
            }
            commits::same(hash, self.commit_row(hash).await?.as_deref(), &cbor)
        };
        let object = commits::put(&*self.objects, hash, cbor.clone());
        futures_util::future::try_join(row, object).await.map(drop)
    }

    /// Refs in key order, tombstones too, whose generations a migration has to keep.
    pub async fn versions(&self, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        let query = sqlx::query_as::<_, Row>(VERSIONS).bind(after.unwrap_or_default());
        let query = query.bind(i64::try_from(limit).unwrap_or(i64::MAX));
        query.fetch_all(&self.pool).await.map_err(runtime)?.into_iter().map(entry).collect()
    }

    async fn commit_row(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        sqlx::query_scalar(COMMIT_GET).bind(hash).fetch_optional(&self.pool).await.map_err(runtime)
    }

    /// Read a commit, falling back to the object for history from before a cutover to Postgres.
    pub async fn get_commit(&self, hash: &str) -> Result<Option<Bytes>> {
        commits::key(hash)?;
        match self.commit_row(hash).await? {
            Some(cbor) => Ok(Some(cbor.into())),
            None => commits::get(&*self.objects, hash).await,
        }
    }
}

#[async_trait]
impl Refs for PostgresRefs {
    async fn get(&self, key: &str) -> Result<RefState> {
        check_key(key)?;
        let row = sqlx::query_as::<_, (i64, Option<Vec<u8>>)>(GET).bind(key).fetch_optional(&self.pool);
        match row.await.map_err(runtime)? {
            Some((generation, body)) => state(generation, body),
            None => Ok(RefState::default()),
        }
    }

    async fn swap(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
    ) -> Result<Option<CasToken>> {
        self.write(key, expected, value, None, false).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        check_prefix(prefix)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let upper = upper_bound(prefix);
        let statement = if upper.is_some() { LIST_BELOW } else { LIST };
        let query = sqlx::query_as::<_, Row>(statement)
            .bind(prefix)
            .bind(after.unwrap_or_default())
            .bind(i64::try_from(limit).unwrap_or(i64::MAX));
        let query = if let Some(upper) = upper { query.bind(upper) } else { query };
        query.fetch_all(&self.pool).await.map_err(runtime)?.into_iter().map(entry).collect()
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query_as::<_, (String, Vec<u8>)>(KV_GET).bind(keys).fetch_all(&self.pool);
        let found: BTreeMap<String, Bytes> =
            rows.await.map_err(runtime)?.into_iter().map(|(key, val)| (key, val.into())).collect();
        Ok(keys.iter().map(|key| found.get(*key).cloned()).collect())
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        // One statement may touch a row only once, and a fixed order keeps concurrent batches from
        // deadlocking. The last of several values for a key wins.
        let unique: BTreeMap<&str, &[u8]> = entries.iter().map(|(key, value)| (*key, &value[..])).collect();
        if unique.is_empty() {
            return Ok(());
        }
        let (keys, values): (Vec<&str>, Vec<&[u8]>) = unique.into_iter().unzip();
        sqlx::query(KV_PUT).bind(keys).bind(values).execute(&self.pool).await.map_err(runtime)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declares_exactly_the_documented_tables() {
        let columns: Vec<String> = TABLES
            .iter()
            .map(|ddl| ddl.replace("CREATE TABLE IF NOT EXISTS ", "").replace(r#" COLLATE "C""#, ""))
            .collect();
        assert_eq!(
            columns,
            [
                "refs (key TEXT PRIMARY KEY, gen BIGINT NOT NULL, updated_ms BIGINT NOT NULL, body BYTEA)",
                "commits (hash TEXT PRIMARY KEY, cbor BYTEA NOT NULL)",
                "kv_cache (key TEXT PRIMARY KEY, val BYTEA NOT NULL, updated_ms BIGINT NOT NULL)",
            ]
        );
    }

    #[test]
    fn tokens_carry_the_generation_and_nothing_foreign_parses() {
        assert_eq!(token_generation(&token(42)), Some(42));
        for etag in ["", "42", "pg-", "pg-x", "pg-0", "pg--1", "pg-+4", "pg-042", "blake3-00", "\"abc\""] {
            assert_eq!(token_generation(&CasToken { etag: etag.into(), provider_gen: None }), None, "{etag}");
        }
        let foreign = CasToken { provider_gen: Some("42".into()), ..token(42) };
        assert_eq!(token_generation(&foreign), None);
    }

    #[test]
    fn a_prefix_ends_before_its_upper_bound() {
        assert_eq!(upper_bound("refs/heads/").as_deref(), Some("refs/heads0"));
        assert_eq!(upper_bound("a\u{d7ff}").as_deref(), Some("a\u{e000}"));
        assert_eq!(upper_bound("a\u{10ffff}").as_deref(), Some("b"));
        assert_eq!((upper_bound(""), upper_bound("\u{10ffff}")), (None, None));
    }

    #[tokio::test]
    async fn a_pool_needs_connections() {
        let dir = tempfile::tempdir().unwrap();
        let config =
            tl_objects::LocalObjectsConfig { root: dir.path().join("s"), lock_dir: dir.path().join("l") };
        let objects = Arc::new(tl_objects::LocalObjects::open(config).unwrap());
        let config = PostgresRefsConfig { url: "postgres://localhost/none".into(), max_conns: 0 };
        let refused = PostgresRefs::connect(&config, objects).await.err();
        assert!(matches!(refused, Some(Error::Definition(_))));
    }

    #[test]
    fn debug_output_hides_the_password() {
        let config = PostgresRefsConfig { url: "postgres://u:hunter2@h/db".into(), max_conns: 4 };
        assert!(!format!("{config:?}").contains("hunter2"));
    }
}
