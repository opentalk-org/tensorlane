//! One catalog transaction: typed reads and writes of relation records.
use crate::{HeadWatch, Relation};
use serde::{Serialize, de::DeserializeOwned};
use tl_core::{Error, Result, invalid};

pub(crate) fn location_size(rows: &[(&str, Vec<u8>)]) -> Result<usize> {
    if rows.is_empty()
        || rows.len() > LOCATION_BATCH
        || rows.iter().any(|(id, body)| id.len() != 64 || body.len() > 1024 * 1024)
    {
        return Err(invalid("invalid location batch"));
    }
    let size = rows.iter().map(|(_, body)| body.len()).sum::<usize>();
    if rows.len() > 1 && size > LOCATION_BYTES {
        return Err(invalid("location batch exceeds size limit"));
    }
    Ok(size)
}

pub const LOCATION_BATCH: usize = 128;
pub const LOCATION_BYTES: usize = 64 * 1024;

/// One page of what a withdrawal can reclaim.
#[derive(Debug, Default, PartialEq)]
pub struct Exclusive {
    /// Payloads that nothing else holds.
    pub payloads: Vec<String>,
    /// The last inspected descriptor, if more can follow it.
    pub resume: Option<String>,
    /// Other tables that share the inspected columns.
    pub sharing: Vec<String>,
}

impl Exclusive {
    pub(crate) fn from_rows(rows: Vec<(String, i32)>) -> Result<Self> {
        let mut page = Self::default();
        for (id, kind) in rows {
            match kind {
                0 => page.payloads.push(id),
                1 => page.resume = Some(id),
                2 => page.sharing.push(id),
                _ => return Err(Error::PlanStale),
            }
        }
        Ok(page)
    }
}

pub trait Transaction {
    /// Owner-local revision for paged reads of mutable catalog records.
    fn revision(&self) -> u64;
    /// Local snapshot fence for paged branch reads. Valid within this owner term.
    fn branch_version(&self) -> u64;
    /// Register in this snapshot. Only a committed change to this branch or
    /// the owner fence invalidates the receiver.
    fn watch_head(&self, branch: &str) -> HeadWatch;
    /// Record immutable reverse edges together. All children must be live.
    fn attach(&self, parent: &str, children: &[&str]) -> Result<()>;
    /// Direct children of the authorized column IDs, bounded by the transfer frame.
    fn blob_links(&self, columns: &[&str]) -> Result<Vec<String>>;
    /// Walk indexed reverse edges only during explicit retirement. Finds what
    /// only the tables in `unused` hold of `columns`, and of the descriptors
    /// in them that follow `after`.
    fn exclusive_columns(
        &self,
        columns: &tl_core::Set<tl_run::ArtifactId>,
        unused: &[&str],
        after: Option<&str>,
    ) -> Result<Exclusive>;
    /// Up to `limit` pairs of one of `names` and a certificate that names it,
    /// as an output or as the base of an undo. Reads every certificate.
    fn certificates(&self, names: &[&str], limit: usize) -> Result<Vec<(String, String)>>;
    fn protected(&self, port: &str, branch: Option<&str>) -> Result<bool>;
    /// Every (kind, name) that keeps `port` from automatic collection under
    /// `policy` (JSON): pins, tags, branch heads, failed runs, recent history,
    /// or one `uncertain` row when the closure exceeds its bound.
    fn holders(&self, port: &str, policy: &str) -> Result<Vec<(String, String)>>;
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
    /// Skip the whole failed-run namespace when enumerating data branches.
    fn data_branches(&self, after: &str) -> Result<Vec<String>>;
    fn erase(&self, relation: Relation, key: &str) -> Result<bool>;
    fn remove(&self, relation: Relation, key: &str) -> Result<()> {
        self.erase(relation, key).map(|_| ())
    }
}

pub fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| invalid("catalog encoding failed"))
}
pub fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    // Name the record type and the field, never the record's bytes, which
    // may hold user data. A missing field means the record predates the
    // current format: stores are not migrated, so it cannot be read.
    serde_json::from_slice(data).map_err(|e| {
        let kind = std::any::type_name::<T>().rsplit("::").next().unwrap_or("record");
        let text = e.to_string();
        match text.strip_prefix("missing field ").and_then(|rest| rest.split(' ').next()) {
            Some(field) => Error::Runtime(format!(
                "{kind} catalog record was written by an older Tensorlane format (no {field}); \
                 recreate the store and rerun"
            )),
            None => Error::Runtime(format!(
                "corrupt catalog record ({kind}, line {} column {})",
                e.line(),
                e.column()
            )),
        }
    })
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
