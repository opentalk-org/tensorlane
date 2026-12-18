//! Backend contract. A write serializes conflicting updates through commit.
//! Reads see a single snapshot. An error rolls back the entire closure.
mod heads;
mod sqlite;
pub(crate) use heads::HeadWatch;
use serde::{Serialize, de::DeserializeOwned};
pub(super) use sqlite::Sqlite as Backend;
use tl_core::{Error, Result, invalid};

#[derive(Default, Debug, Clone, Copy)]
pub struct DatabaseStats {
    pub transactions: u64,
    pub writes: u64,
    pub queries: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub pages_read: u64,
    pub pages_written: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Relation {
    Revision,
    Lease,
    Evicted,
    Retired,
    Pack,
    Lost,
    Link,
    Pin,
    Run,
    Group,
    Proof,
    Commit,
    Table,
    Upload,
    Location,
    Page,
    Authority,
    Branch,
}

pub(crate) trait Database: Send + Sync {
    fn transaction<T>(&self, write: bool, work: impl FnOnce(&dyn Transaction) -> Result<T>) -> Result<T>;
    fn stats(&self) -> DatabaseStats;
}

pub(crate) const LOCATION_BATCH: usize = 128;
pub(crate) const LOCATION_BYTES: usize = 64 * 1024;

pub(crate) trait Transaction {
    /// Local snapshot fence for paged branch reads. Valid within this owner term.
    fn branch_version(&self) -> u64;
    /// Register in this snapshot. Only a committed change to this branch or
    /// the owner fence invalidates the receiver.
    fn watch_head(&self, branch: &str) -> HeadWatch;
    /// Record immutable reverse edges together. All children must be live.
    fn attach(&self, parent: &str, children: &[&str]) -> Result<()>;
    /// Stream matching locations and optionally mark unresolved losses by ordinal.
    fn resolve_locations(
        &self,
        ids: &[&str],
        lost: Option<&mut [bool]>,
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()>;
    /// Insert new records. A conflict aborts the transaction.
    fn insert_locations(&self, rows: &[(&str, Vec<u8>)]) -> Result<()>;
    fn lookup(&self, relation: Relation, key: &str) -> Result<Option<Vec<u8>>>;
    /// Return false when an immutable record already occupies this key.
    fn save(&self, relation: Relation, key: &str, value: &[u8]) -> Result<bool>;
    fn page(&self, relation: Relation, prefix: &str, after: &str) -> Result<Vec<String>>;
    fn erase(&self, relation: Relation, key: &str) -> Result<bool>;
    fn remove(&self, relation: Relation, key: &str) -> Result<()> {
        self.erase(relation, key).map(|_| ())
    }
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| invalid("catalog encoding failed"))
}
pub(crate) fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    serde_json::from_slice(data).map_err(|_| Error::Runtime("corrupt catalog record".into()))
}
impl dyn Transaction + '_ {
    pub fn locations(&self, ids: &[&str], visit: &mut dyn FnMut(usize, &[u8]) -> Result<()>) -> Result<()> {
        self.resolve_locations(ids, None, visit)
    }
    pub fn get<T: DeserializeOwned>(&self, relation: Relation, key: &str) -> Result<Option<T>> {
        self.lookup(relation, key)?.as_deref().map(decode).transpose()
    }
    pub fn put(&self, relation: Relation, key: &str, value: &impl Serialize) -> Result<()> {
        self.save(relation, key, &encode(value)?)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn conforms(db: &impl Database) {
        let read = |tx: &dyn Transaction| tx.get::<u64>(Relation::Branch, "a");
        db.transaction(true, |tx| tx.put(Relation::Branch, "a", &1)).unwrap();
        let fail = db.transaction(true, |tx| {
            tx.put(Relation::Branch, "a", &2)?;
            assert_eq!(read(tx)?, Some(2));
            Err::<(), _>(Error::PlanStale)
        });
        assert_eq!(fail, Err(Error::PlanStale));
        assert_eq!(db.transaction(false, read).unwrap(), Some(1));
        assert!(db.transaction(false, |tx| tx.put(Relation::Branch, "a", &3)).is_err());
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    db.transaction(true, |tx| {
                        let value = read(tx)?.unwrap();
                        tx.put(Relation::Branch, "a", &(value + 1))
                    })
                    .unwrap()
                });
            }
        });
        assert_eq!(db.transaction(false, read).unwrap(), Some(9));
        db.transaction(true, |tx| {
            tx.save(Relation::Page, "same", b"first")?;
            tx.save(Relation::Page, "same", b"second")?;
            tx.put(Relation::Lost, "gone", &1u64)?;
            tx.attach("one", &["live", "live", "other"])?;
            tx.attach("two", &["live"])
        })
        .unwrap();
        assert!(db.transaction(true, |tx| tx.attach("three", &["live", "gone"])).is_err());
        db.transaction(false, |tx| {
            assert_eq!(tx.lookup(Relation::Page, "same")?.as_deref(), Some(&b"first"[..]));
            assert_eq!(tx.page(Relation::Link, "live:", "")?, ["live:one", "live:two"]);
            assert_eq!(tx.page(Relation::Link, "live:", "live:one")?, ["live:two"]);
            assert!(tx.remove(Relation::Link, "live:one").is_err());
            assert!(tx.attach("three", &["live"]).is_err());
            Ok(())
        })
        .unwrap();
    }
    #[test]
    fn sqlite_adapter() {
        let dir = tempfile::tempdir().unwrap();
        let db = Backend::connect(dir.path(), true).unwrap();
        conforms(&db);
        assert!(Backend::connect(dir.path(), false).is_err());
        drop(db);
        let reopened = Backend::connect(dir.path(), false).unwrap();
        assert_eq!(reopened.transaction(false, |tx| tx.get::<u64>(Relation::Branch, "a")).unwrap(), Some(9));
    }
}
