//! Retiring a store for good: the mechanism behind removing a project's
//! data when its payloads live in object storage (docs/storage.md,
//! Retirement). Tested against the local provider, the S3 stub and
//! PostgreSQL.
//!
//! 1. `retire` records the retirement and advances the owner fence in one
//!    transaction. Every other handle, lease and grant is stale from then
//!    on, and `attach` refuses to issue a new owner term for the store, so
//!    nothing can reserve or sign a new upload under its prefix.
//! 2. `purge` aborts pending multipart uploads, then lists and deletes the
//!    `<store UUID>/` prefix page by page with a durable cursor, so a crash
//!    resumes where it stopped. Presigned grants cannot be recalled, so the
//!    prefix counts as empty only after a full pass that starts once every
//!    grant signed before retirement has expired (`GRANT_QUIET_S`).
//! 3. Catalog rows go last, the retirement record and owner fence in the
//!    final transaction. Exported backups live outside the prefix and are
//!    never listed.
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result, invalid};
use tl_db::Relation;
use tl_owner::{Owner, PendingUpload, RETIREMENT};
use tl_pack::Scoped;
use tl_run::StoreId;
use tl_storage::{ObjectDeleter, ObjectStore, Unversioned};

/// Where a catalog stands, read without becoming its owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// No catalog in the directory.
    Absent,
    Live,
    /// Retired with its purge unfinished: open it with `Retired::open*`.
    Retired,
    /// No owner fence: the purge erased the catalog rows (or creation never
    /// committed one), so nothing in it is durable data any more.
    Purged,
}

/// The standing of the catalog in `directory`: SQLite, or PostgreSQL when
/// the directory holds its binding marker and `postgres` is given.
pub fn store_standing(
    directory: &std::path::Path,
    postgres: Option<&tl_db::PostgresConfig>,
) -> Result<Standing> {
    let records = match postgres {
        Some(cfg) if directory.join("postgres").exists() => Some(tl_db::peek_postgres(cfg, |tx| {
            Ok((
                tx.lookup(Relation::Authority, "owner")?.is_some(),
                tx.lookup(Relation::Authority, RETIREMENT)?.is_some(),
            ))
        })?),
        _ => tl_db::peek(directory, |tx| {
            Ok((
                tx.raw(Relation::Authority, "owner")?.is_some(),
                tx.raw(Relation::Authority, RETIREMENT)?.is_some(),
            ))
        })?,
    };
    Ok(match records {
        None => Standing::Absent,
        Some((_, true)) => Standing::Retired,
        Some((false, false)) => Standing::Purged,
        Some((true, false)) => Standing::Live,
    })
}
/// Presigned transfers are signed for 900 s (tl-storage), plus clock skew.
pub const GRANT_QUIET_S: u64 = 900 + 60;
/// Objects listed and deleted per step; providers list at most 1,000.
const PAGE: usize = 1000;
/// Every catalog relation, emptied in this order; Authority goes last.
const RELATIONS: [Relation; 20] = [
    Relation::Upload,
    Relation::Lease,
    Relation::Revision,
    Relation::Evicted,
    Relation::Retired,
    Relation::Pack,
    Relation::Lost,
    Relation::Link,
    Relation::Pin,
    Relation::Run,
    Relation::Group,
    Relation::Proof,
    Relation::Commit,
    Relation::Table,
    Relation::Location,
    Relation::Page,
    Relation::Branch,
    Relation::ValueScope,
    Relation::ValueSegment,
    Relation::Authority,
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreRetirement {
    pub store: StoreId,
    /// Seconds since the epoch.
    pub at: u64,
    /// The last key deleted in the current listing pass.
    pub cursor: Option<String>,
    /// The current pass started at the beginning of the prefix after every
    /// pre-retirement grant expired: when it ends, the prefix is empty.
    pub last_pass: bool,
    pub objects: u64,
    pub bytes: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PurgeStep {
    /// Pending uploads aborted and forgotten.
    Uploads(usize),
    /// Objects deleted under the prefix.
    Objects(usize),
    /// The prefix is empty so far; grants may still be live until then.
    WaitUntil(u64),
    /// Every grant has expired: the prefix is listed once more from its start.
    LastPass,
    /// Catalog rows deleted.
    Rows(usize),
    /// Nothing of the store remains.
    Done,
}

/// A retired store. It issues no lease, grant or reservation; it can only
/// be purged.
pub struct Retired<S>(Owner<S>);

impl<S: ObjectStore> Retired<S> {
    /// Retire a store, consuming its handle: only its purge remains
    /// callable, and every other handle, lease and grant is stale at once.
    /// Refuses while a backup export pins its payloads, unless
    /// `drop_backups`, since such an export needs the original bucket.
    pub fn begin(mut owner: Owner<S>, now: u64, drop_backups: bool) -> Result<Self> {
        let record = StoreRetirement {
            store: owner.store().clone(),
            at: now,
            cursor: None,
            last_pass: false,
            objects: 0,
            bytes: 0,
        };
        owner.advance_fence(|tx| {
            if !drop_backups && !tx.page(Relation::Authority, "backup/", "")?.is_empty() {
                return Err(invalid(
                    "a backup export relies on this store's payloads; force to remove anyway",
                ));
            }
            tx.put(Relation::Authority, RETIREMENT, &record)
        })?;
        Ok(Self(owner))
    }

    /// Reopen a retired SQLite catalog to resume its purge after a crash.
    pub fn open(directory: impl AsRef<std::path::Path>, objects: S) -> Result<Self> {
        let path = directory.as_ref();
        Owner::open_retired(path, objects).map(Self)
    }

    /// Reopen a retired PostgreSQL catalog (see `Owner::postgres`).
    pub fn open_postgres(dir: &std::path::Path, objects: S, cfg: &tl_db::PostgresConfig) -> Result<Self> {
        Owner::postgres_as(dir, objects, cfg, true).map(Self)
    }

    pub fn record(&self) -> Result<StoreRetirement> {
        self.0
            .read(|tx, _| tx.get(Relation::Authority, RETIREMENT))?
            .ok_or_else(|| invalid("this store is not retired"))
    }

    /// The only way to obtain deletion by key in a bucket: scoped to the
    /// prefix named by the durable retirement record, never by a caller.
    pub fn purger(&self) -> Result<Unversioned> {
        let prefix = format!("{}/", self.record()?.store.0);
        Unversioned::scoped(self.0.payloads().objects().r2()?.clone(), prefix)
    }

    /// One bounded, durable step of the purge. Call until `Done`; after a
    /// crash, reopen with `open` and call again.
    pub async fn purge(&self, deleter: &mut impl ObjectDeleter, now: u64) -> Result<PurgeStep> {
        let mut record = self.record()?;
        let aborted = self.abort_uploads().await?;
        if aborted > 0 {
            return Ok(PurgeStep::Uploads(aborted));
        }
        let prefix = format!("{}/", record.store.0);
        let page = self.0.payloads().objects().list(&prefix, record.cursor.as_deref(), PAGE).await?;
        if let Some(last) = page.last() {
            if page.iter().any(|object| !object.key.starts_with(&prefix)) {
                return Err(Error::PlanStale);
            }
            record.bytes = record.bytes.saturating_add(deleter.delete(&page).await?);
            record.objects = record.objects.saturating_add(page.len() as u64);
            record.cursor = Some(last.key.clone());
            self.0.write(|tx, _| tx.put(Relation::Authority, RETIREMENT, &record))?;
            return Ok(PurgeStep::Objects(page.len()));
        }
        let quiet = record.at.saturating_add(GRANT_QUIET_S);
        if now < quiet {
            return Ok(PurgeStep::WaitUntil(quiet));
        }
        if !record.last_pass {
            // List the whole prefix once more: a late upload may sort
            // before the cursor.
            (record.cursor, record.last_pass) = (None, true);
            self.0.write(|tx, _| tx.put(Relation::Authority, RETIREMENT, &record))?;
            return Ok(PurgeStep::LastPass);
        }
        Ok(self.purge_rows()?.map_or(PurgeStep::Done, PurgeStep::Rows))
    }

    /// Abort and forget one page of pending uploads of any owner term.
    async fn abort_uploads(&self) -> Result<usize> {
        let pending = self.0.read(|tx, _| {
            let keys = tx.page(Relation::Upload, "", "")?;
            keys.into_iter()
                .map(|key| {
                    Ok((key.clone(), tx.get::<PendingUpload>(Relation::Upload, &key)?.and_then(|u| u.2)))
                })
                .collect::<Result<Vec<_>>>()
        })?;
        for (key, id) in &pending {
            if let Some(id) = id {
                let object = key.strip_prefix("uncertain/").unwrap_or(key);
                self.0.payloads().objects().r2()?.abort_upload(object, id).await?;
            }
        }
        self.0.write(|tx, _| pending.iter().try_for_each(|(key, _)| tx.remove(Relation::Upload, key)))?;
        Ok(pending.len())
    }

    /// Delete one page of catalog rows, relation by relation. The owner
    /// fence and the retirement record go together, last: then None.
    fn purge_rows(&self) -> Result<Option<usize>> {
        self.0.write(|tx, _| {
            for relation in RELATIONS {
                let keys = tx.page(relation, "", "")?;
                let doomed: Vec<_> = (keys.iter())
                    .filter(|k| {
                        relation != Relation::Authority || !matches!(k.as_str(), "owner" | RETIREMENT)
                    })
                    .collect();
                if !doomed.is_empty() {
                    doomed.iter().try_for_each(|key| tx.remove(relation, key))?;
                    return Ok(Some(doomed.len()));
                }
            }
            ["owner", RETIREMENT].into_iter().try_for_each(|key| tx.remove(Relation::Authority, key))?;
            Ok(None)
        })
    }
}

#[cfg(test)]
#[path = "tests/retirement.rs"]
mod tests;
