//! An embedded node pulls metadata lazily. For a joined node the same
//! cursor freezes authorized rows in the bounded query assignment.
use crate::{
    commits::Commit,
    reads::{
        ReadSnapshot,
        query::{QueryAccess, SignedReads},
    },
    system,
};
use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use futures::stream::{self, BoxStream};
use std::io::Seek;
use tl_core::{Error, Result, Set, invalid, runtime};
use tl_db::Relation;
use tl_owner::{Frontier, Owner};

#[derive(Default)]
struct Cursor {
    after: String,
    frontier: Option<Frontier>,
    read_pins: bool,
    context: system::Context,
}

impl Cursor {
    fn next<S>(
        &mut self,
        store: &Owner<S>,
        snapshot: &ReadSnapshot,
        name: &str,
    ) -> Result<Option<RecordBatch>> {
        store.read(|tx, f| {
            snapshot.check(f)?;
            if tx.revision() != snapshot.revision {
                return Err(Error::PlanStale);
            }
            let (table, scope) = match name.strip_prefix("errors/") {
                Some(branch) => ("errors", Some((branch, &snapshot.base.destination))),
                None => (name, None),
            };
            let source = system::relation(table).ok_or(Error::PlanStale)?;
            if let Some(batch) = self.context.detail(tx)? {
                return Ok(Some(batch));
            }
            // Build once against the same revision as the job pages. Release
            // the transaction after each pin page before continuing the scan.
            if table == "jobs" && !self.read_pins {
                let keys = tx.page(Relation::Pin, "", &self.after)?;
                if let Some(last) = keys.last() {
                    for key in &keys {
                        let pin: tl_owner::PinEntry = tx.get(Relation::Pin, key)?.ok_or(Error::PlanStale)?;
                        self.context.pins.insert(pin.commit);
                        if self.context.pins.len() > 65536 {
                            return Err(invalid("jobs query exceeds pinned commit budget"));
                        }
                    }
                    self.after.clone_from(last);
                    return system::batch(tx, f, table, &[], scope, &mut self.context).map(Some);
                }
                self.after.clear();
                self.read_pins = true;
            }
            let keys = if source == Relation::Page {
                let Some(id) = &snapshot.base.destination else { return Ok(None) };
                let next = match &mut self.frontier {
                    Some(next) => next,
                    None => self.frontier.insert(Frontier::new(Commit::load(tx, id)?.nodes)),
                };
                next.values(tx, 16)?
            } else {
                let prefix = if source == Relation::Authority { "owner" } else { "" };
                let mut keys = tx.page(source, prefix, &self.after)?;
                keys.truncate(16);
                if let Some(last) = keys.last() {
                    self.after.clone_from(last);
                }
                keys
            };
            if keys.is_empty() {
                return Ok(None);
            }
            system::batch(tx, f, table, &keys, scope, &mut self.context).map(Some)
        })
    }
}

impl<S> QueryAccess<S> {
    /// Freeze one authorized capacity sample for all scans in this query.
    pub fn describe_workers(&mut self, workers: tl_core::Map<String, tl_run::NodeCapacity>) -> Result<()> {
        if !self.roots.contains("catalog/workers") {
            return Err(Error::PlanStale);
        }
        self.workers = workers.into();
        Ok(())
    }

    fn cursor(&self) -> Cursor {
        let context = system::Context {
            operations: self.operations.clone(),
            workers: self.workers.clone(),
            ..Default::default()
        };
        Cursor { context, ..Default::default() }
    }
}

impl<S: tl_storage::ObjectStore + Clone + 'static> QueryAccess<S> {
    pub(super) fn metadata(
        &self,
        name: String,
        projection: Vec<usize>,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let cursor = self.cursor();
        let state = (self.store.clone(), self._snapshot.clone(), name, projection, cursor);
        Box::pin(stream::try_unfold(state, |(store, snapshot, name, projection, mut cursor)| async move {
            tokio::task::spawn_blocking(move || {
                let Some(page) = cursor.next(&store, &snapshot, &name)? else { return Ok(None) };
                let batch = page.project(&projection).map_err(runtime)?;
                Ok(Some((batch, (store, snapshot, name, projection, cursor))))
            })
            .await
            .map_err(runtime)?
        }))
    }
}

impl<S> QueryAccess<S> {
    /// The query never reads `_id`: its grants leave sparse identities out.
    pub fn omit_identities(&mut self) {
        self.identities = false;
    }
}

impl<S: tl_storage::ObjectStore + Clone + 'static> SignedReads for QueryAccess<S> {
    fn signed(&self) -> Result<tl_table::IssuedGrants> {
        let (tables, metadata): (Set<_>, Set<_>) =
            self.roots.iter().cloned().partition(|root| !root.starts_with("catalog/"));
        // Media authorization covers the descriptors granted up front, so a
        // media query is never paged.
        let mut grants = if self.media.is_some() {
            tl_table::IssuedGrants::queried(
                &self.store,
                &tables,
                self.inspection.clone(),
                self.window.clone(),
                self.identities,
            )?
        } else {
            tl_table::IssuedGrants::interactive(
                &self.store,
                &tables,
                self.inspection.clone(),
                self.window.clone(),
                self.identities,
                self._snapshot.clone(),
            )?
        };
        if let Some(media) = &self.media {
            media.authorize(self, grants.approved.clone())?;
        }
        if metadata.is_empty() {
            return Ok(grants);
        }
        // A private, anonymous IPC file freezes exactly the authorized
        // metadata. No application values enter the coordinator.
        let file = tempfile::tempfile().map_err(runtime)?;
        let mut offset = 0;
        for root in metadata {
            let name = root.strip_prefix("catalog/").ok_or(Error::PlanStale)?;
            let mut cursor = self.cursor();
            let start = offset;
            let mut writer = None;
            while let Some(batch) = cursor.next(&self.store, &self._snapshot, name)? {
                if batch.num_rows() == 0 {
                    continue;
                }
                let output = match &mut writer {
                    Some(output) => output,
                    None => writer.insert(
                        StreamWriter::try_new(file.try_clone().map_err(runtime)?, batch.schema_ref())
                            .map_err(runtime)?,
                    ),
                };
                output.write(&batch).map_err(runtime)?;
                if output.get_mut().stream_position().map_err(runtime)? > tl_pack::QueryGrants::CATALOG_BYTES
                {
                    return Err(invalid("query exceeds joined catalog budget"));
                }
            }
            if let Some(mut writer) = writer {
                writer.finish().map_err(runtime)?;
                offset = writer.get_mut().stream_position().map_err(runtime)?;
            }
            grants.reads.metadata.insert(root, (start, offset));
        }
        if offset > 0 {
            grants.reads.attach_catalog(file)?;
        }
        Ok(grants)
    }
}
