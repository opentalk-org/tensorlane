//! Cut over under both owner locks. Commit and compare every imported record
//! before publishing the local fence. A missing target never creates a new
//! catalog for an installation already bound to PostgreSQL.
use crate::{Owner, owner::Fence};
use std::{fs, io::Write, path::Path};
use tl_core::{Result, invalid, runtime};
use tl_db::{Backend, CUTOVER, Database, Postgres, PostgresConfig, Relation, Sqlite};
use tl_pack::Scoped;

const READY: &str = "control/cutover-ready";
impl<S: tl_storage::ObjectStore> Owner<S> {
    pub fn postgres(dir: &Path, objects: S, cfg: &PostgresConfig) -> Result<Self> {
        Self::postgres_as(dir, objects, cfg, false)
    }

    /// `retired`: reopen only a retired catalog, to resume its purge.
    pub fn postgres_as(dir: &Path, objects: S, cfg: &PostgresConfig, retired: bool) -> Result<Self> {
        if objects.namespace().is_none() {
            return Err(invalid("PostgreSQL requires a shared payload location"));
        }
        let marker = dir.join("postgres");
        let pg = Postgres::connect(cfg)?;
        let local = marker.try_exists().map_err(runtime)?;
        if local || cfg.store.is_some() {
            let expected = if local {
                fs::read_to_string(&marker).map_err(runtime)?
            } else {
                if cfg.migrate {
                    return Err(invalid("cannot migrate during takeover"));
                }
                cfg.store.clone().ok_or_else(|| invalid("missing takeover UUID"))?
            };
            let fence: Option<Fence> = pg.transaction(false, |tx| {
                if tx.lookup(Relation::Authority, CUTOVER)?.is_some()
                    && tx.lookup(Relation::Authority, READY)?.is_none()
                {
                    return Err(invalid("finish the PostgreSQL migration before takeover"));
                }
                Fence::load(tx)
            })?;
            if fence.is_none_or(|f| f.id().0 != expected)
                || cfg.store.as_ref().is_some_and(|id| *id != expected)
            {
                return Err(invalid("PostgreSQL store identity mismatch"));
            }
            let store = Self::attach_as(dir, Backend::Postgres(pg), objects, false, retired)?;
            if !local {
                fs::create_dir(dir).map_err(|_| invalid("expected a fresh takeover directory"))?;
                store.mark(dir)?;
            }
            return Ok(store);
        }
        if retired {
            return Err(invalid("no retired PostgreSQL catalog to resume"));
        }
        let sqlite = if cfg.migrate {
            let db = Sqlite::connect(dir, false)?;
            let location = tl_db::PayloadLocation { namespace: objects.namespace(), zone: objects.zone() };
            tl_db::cut_over_to_postgres(&db, &pg, cfg, location, uuid::Uuid::new_v4().to_string())?;
            Some(db)
        } else {
            fs::create_dir(dir).map_err(|_| invalid("existing catalog requires explicit migration"))?;
            pg.initialize(None)?;
            None
        };
        let mut store = Self::attach(dir, Backend::Postgres(pg), objects, sqlite.is_none())?;
        if sqlite.is_some() {
            store.rotate_authority()?;
            store.write(|tx, _| tx.put(Relation::Authority, READY, &true))?;
        }
        store.mark(dir)?;
        if let Some(db) = sqlite {
            db.retire()?;
        }
        Ok(store)
    }

    fn mark(&self, dir: &Path) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(dir).map_err(runtime)?;
        file.write_all(self.store().0.as_bytes()).map_err(runtime)?;
        file.as_file().sync_all().map_err(runtime)?;
        file.persist_noclobber(dir.join("postgres")).map_err(runtime)?;
        fs::File::open(dir).and_then(|d| d.sync_all()).map_err(runtime)?;
        Ok(())
    }
}
