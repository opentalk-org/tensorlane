//! Copy a SQLite catalog into an empty PostgreSQL schema exactly once.
use crate::{CUTOVER, Database, Postgres, PostgresConfig, Relation, Sqlite};
use tl_core::{Result, invalid};

type Cutover = (String, String);

/// Where the payloads of the migrated catalog live. It must not change.
pub struct PayloadLocation<'a> {
    pub namespace: Option<&'a str>,
    pub zone: String,
}

/// The SQLite commit precedes the PostgreSQL copy. Even if the client loses
/// the remote COMMIT response, only that exact copy, named by `id`, can finish
/// this handoff.
pub fn cut_over_to_postgres(
    db: &Sqlite,
    pg: &Postgres,
    cfg: &PostgresConfig,
    payloads: PayloadLocation<'_>,
    id: String,
) -> Result<()> {
    let existing = pg.initialized()?;
    let target = cfg.target();
    let intent = db.transaction(true, |tx| {
        let source: Option<String> = tx.get(Relation::Authority, "payload-location")?;
        let zone: Option<String> = tx.get(Relation::Authority, "payload-zone")?;
        if source.as_deref() != payloads.namespace || zone.is_some_and(|zone| zone != payloads.zone) {
            return Err(invalid("payload location differs from catalog"));
        }
        match tx.get::<Cutover>(Relation::Authority, CUTOVER)? {
            Some(pair) if pair.0 == target => Ok(pair),
            Some(_) => Err(invalid("resume cutover against the original PostgreSQL database")),
            None if existing => Err(invalid("migration requires an empty PostgreSQL schema")),
            None => {
                let intent = (target, id);
                tx.put(Relation::Authority, CUTOVER, &intent)?;
                Ok(intent)
            }
        }
    })?;
    if !existing {
        return pg.initialize(Some(db));
    }
    pg.transaction(false, |tx| {
        if tx.get::<Cutover>(Relation::Authority, CUTOVER)?.as_ref() != Some(&intent) {
            return Err(invalid("unrelated PostgreSQL migration"));
        }
        Ok(())
    })
}
