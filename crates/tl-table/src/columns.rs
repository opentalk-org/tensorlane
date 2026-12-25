//! Coalesce identical column writes by logical artifact. A failed or
//! cancelled writer releases its claims. Only the catalog proves success.
use crate::tables::Tables;
use arrow_array::ArrayRef;
use std::sync::Arc;
use tl_core::{Error, Map, Result};
use tl_db::Relation;
use tl_owner::Uploads;
use tl_pack::MIB;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
use tokio::sync::Notify;

struct Claim<'a> {
    uploads: &'a Uploads,
    columns: Map<ArtifactId, usize>,
    done: Arc<Notify>,
}

impl Claim<'_> {
    // Wake waiters at each durable installation. The same writer may
    // block indefinitely on its next pack, which a sibling may not need.
    fn release(&mut self, pack: &[(ArtifactId, bytes::Bytes)]) {
        let mut active = self.uploads.lock().unwrap_or_else(|e| e.into_inner());
        for (id, _) in pack {
            self.columns.remove(id);
            active.remove(id);
        }
        drop(active);
        self.done.notify_waiters();
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.columns.is_empty() {
            return;
        }
        let mut active = self.uploads.lock().unwrap_or_else(|e| e.into_inner());
        for id in self.columns.keys() {
            active.remove(id);
        }
        drop(active);
        self.done.notify_waiters();
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    pub async fn persist_columns(self, cols: &[ArrayRef]) -> Result<Vec<ArtifactId>> {
        let ids = cols.iter().map(tl_columns::column_id).collect::<Result<Vec<_>>>()?;
        loop {
            let mut waiting = None;
            let mut claim = {
                // Register all distinct IDs before the next writer checks its
                // locations. Neither this lock nor a transaction spans I/O.
                let mut active = self.owner.payloads().uploads().lock().map_err(|_| Error::PlanStale)?;
                let columns = self.owner.read(|tx, _| {
                    let mut missing = Map::new();
                    for (i, id) in ids.iter().enumerate() {
                        if let Some(done) = active.get(id) {
                            waiting.get_or_insert_with(|| done.clone().notified_owned());
                        } else if tx.lookup(Relation::Location, &id.0)?.is_none() {
                            missing.insert(id.clone(), i);
                        }
                    }
                    Ok(missing)
                })?;
                let done = Arc::new(Notify::new());
                for id in columns.keys() {
                    active.insert(id.clone(), done.clone());
                }
                Claim { uploads: self.owner.payloads().uploads(), columns, done }
            };
            // Publish every independent column before waiting for a peer.
            // Overlapping packs can never hold a claim while waiting on one.
            self.put_columns(cols, &ids, &mut claim).await?;
            drop(claim);
            let Some(released) = waiting else { break };
            released.await;
        }
        for (arr, column) in cols.iter().zip(&ids) {
            let mut blobs = tl_columns::visible_blobs(arr).peekable();
            if blobs.peek().is_some() {
                self.owner.attach_blobs(column, blobs)?;
            }
        }
        Ok(ids)
    }

    async fn put_columns(self, cols: &[ArrayRef], ids: &[ArtifactId], claim: &mut Claim<'_>) -> Result<()> {
        let mut pack = Vec::new();
        let mut size = 0;
        for (i, id) in ids.iter().enumerate() {
            if claim.columns.get(id) == Some(&i) {
                let bytes = tl_columns::encode_column(cols[i].clone()).await?;
                if size + bytes.len() > 64 * MIB || pack.len() == 2048 {
                    self.owner.upload("tables", &pack, false).await?;
                    claim.release(&pack);
                    pack.clear();
                    size = 0;
                }
                size += bytes.len();
                pack.push((id.clone(), bytes))
            }
        }
        // The value index's L0 rides in this result pack: no extra PUT.
        let carried = if pack.is_empty() { Vec::new() } else { self.owner.carry_values(&mut pack)? };
        self.owner.upload("tables", &pack, false).await?;
        // The index is disposable (docs/storage.md): failing to register it
        // only costs reuse, never the results this pack carries.
        if self.owner.register_values(carried).is_err() {
            self.owner.values().discard();
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/columns.rs"]
mod tests;
#[cfg(test)]
#[path = "tests/values.rs"]
mod values;
