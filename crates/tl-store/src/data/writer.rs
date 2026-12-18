mod buffer;
mod iteration;
pub(super) use iteration::Loop;
mod bundle;
mod offsets;
use super::{Table, edits::ChangedPage, packs::Alignment, patch::Delta};
use crate::{
    ArtifactWriter, Head, Store,
    db::{Relation, Transaction, encode},
    history,
    owner::Fence,
    pages,
};
use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use buffer::Buffer;
pub(super) use bundle::{Bundle, Written};
use futures::{Stream, TryStreamExt};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{LineageId, Schema};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
use tl_work::{Destination, PortReceipt};

/// A capability for one dense, one-result-per-parent unit. Issuing the
/// next generation invalidates late frames and receipts for this unit.
pub struct DenseWriter<'a, S> {
    store: &'a Store<S>,
    write: WriteUnit,
}

pub(super) enum Layout {
    Dense(u64),
    Aligned(TableRoot),
    Expansion(TableRoot),
    Filtered(TableRoot),
    Live { parent: tokio::sync::watch::Receiver<Option<TableRoot>>, filtered: bool, transient: bool },
    Patch(Box<super::patch::Patch>),
    Literal(TableRoot, Arc<Vec<Vec<String>>>),
    New,
    Transient(Option<TableRoot>),
}

// This owner has exclusive use of the catalog. Invalidate open readers
// when the durable generation changes, without querying SQLite per frame.
// The index has one entry per live writer and is empty on owner restart.
pub(crate) type Writers = Arc<Mutex<tl_core::Map<Hash, Arc<AtomicBool>>>>;

pub(super) struct WriteUnit {
    writers: Writers,
    pub(super) authorized: Arc<AtomicBool>,
    run: String,
    key: Hash,
    generation: u64,
    pub(super) schema: Schema,
    output: Destination,
    pub(super) layout: Layout,
}

impl Drop for WriteUnit {
    fn drop(&mut self) {
        self.authorized.store(false, Ordering::Release);
        if let Ok(mut writers) = self.writers.lock()
            && writers.get(&self.key).is_some_and(|flag| Arc::ptr_eq(flag, &self.authorized))
        {
            writers.remove(&self.key);
        }
    }
}

impl<S> Store<S> {
    pub(super) fn reserve_write(
        &self,
        head: Option<&Head>,
        run: &str,
        output: Destination,
        schema: Schema,
        layout: Layout,
    ) -> Result<WriteUnit> {
        if output.output.node.0.is_empty() || schema.is_empty() || output.unit.key().is_empty() {
            return Err(invalid("invalid write grant"));
        }
        let key = digest("write-unit", [encode(&(run, &output.output, &output.unit))?]);
        let authorized = Arc::new(AtomicBool::new(true));
        self.write(|tx, f| {
            let active = history::active(tx, f, run)?;
            if head.is_some_and(|expected| *expected != active.head) {
                return Err(Error::PlanStale);
            }
            let current: Option<(u64, Option<Map<String, PortReceipt>>)> = tx.get(Relation::Lease, &key)?;
            let next = match current {
                Some((_, Some(_))) => return Err(invalid("unit already committed")),
                Some((g, None)) => g.checked_add(1).ok_or(Error::PlanStale)?,
                None => 1,
            };
            // A multi-unit selection keeps one outstanding result across
            // all assignments, including the gap between accepted units.
            let continuation = matches!(&layout, Layout::Patch(p) if p.continuation);
            active.issued(tx, next == 1 && !continuation)?;
            tx.put(Relation::Lease, &key, &(next, None::<Map<String, PortReceipt>>))?;
            // Fence the previous generation before releasing the transaction.
            // A failed commit may revoke a writer but can never reopen it.
            let mut writers = self.writers.lock().map_err(|_| Error::PlanStale)?;
            if let Some(old) = writers.insert(key.clone(), authorized.clone()) {
                old.store(false, Ordering::Release);
            }
            Ok(WriteUnit {
                writers: self.writers.clone(),
                authorized,
                run: run.into(),
                key,
                generation: next,
                schema,
                output,
                layout,
            })
        })
    }
}

impl<S: ObjectStore> Store<S> {
    pub fn dense_writer(
        &self,
        run: &str,
        destination: &Destination,
        schema: Schema,
        rows: u64,
    ) -> Result<DenseWriter<'_, S>> {
        let output = Destination { output: destination.output.clone(), unit: destination.unit.clone() };
        let write = self.reserve_write(None, run, output, schema, Layout::Dense(rows))?;
        Ok(DenseWriter { store: self, write })
    }
}

impl<S: ObjectStore> ArtifactWriter for DenseWriter<'_, S> {
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        let (receipt, _, _) = self.write.persist(self.store, destination, batches, || Ok(())).await?;
        Ok(receipt)
    }
}

impl WriteUnit {
    fn filtered_patch(&self) -> bool {
        matches!(&self.layout, Layout::Patch(patch) if patch.filter.is_some())
    }

    pub(super) fn gather<S>(
        &self,
        store: &Store<S>,
        input: &TableRoot,
        shared: bool,
    ) -> Result<Option<super::gather::Gather>> {
        if shared {
            return Ok(None);
        }
        Ok(match &self.layout {
            Layout::Patch(patch) => Some(match &patch.refresh {
                Some(pages) => super::gather::Gather::Selected(pages.clone()),
                None => super::gather::Gather::Block { index: patch.block, rows: patch.rows(store)? },
            }),
            Layout::Aligned(driver) | Layout::Transient(Some(driver)) | Layout::Expansion(driver)
                if driver.domain != input.domain =>
            {
                Some(super::gather::Gather::Ancestor { driver: driver.clone() })
            }
            _ => None,
        })
    }

    pub(super) fn transient(&self) -> bool {
        matches!(self.layout, Layout::Transient(_) | Layout::Live { transient: true, .. })
    }

    pub(super) fn is_literal(&self) -> bool {
        matches!(self.layout, Layout::Literal(..))
    }

    pub(super) fn literal(&self) -> Result<impl Iterator<Item = Result<RecordBatch>> + '_> {
        let Layout::Literal(_, rows) = &self.layout else {
            return Err(invalid("literal materialization requires a source grant"));
        };
        Ok(super::literal::pages(&self.schema, rows))
    }

    fn active(&self, tx: &dyn Transaction, f: &Fence) -> Result<history::Run> {
        let active = history::active(tx, f, &self.run)?;
        let (generation, receipt): (u64, Option<Map<String, PortReceipt>>) =
            tx.get(Relation::Lease, &self.key)?.ok_or(Error::PlanStale)?;
        if generation != self.generation || receipt.is_some() {
            return Err(Error::PlanStale);
        }
        Ok(active)
    }

    pub(super) fn live<S>(&self, store: &Store<S>) -> Result<()> {
        store.read(|tx, f| self.active(tx, f).map(drop))
    }

    pub(super) async fn persist<S: ObjectStore>(
        &self,
        store: &Store<S>,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
        current: impl Fn() -> Result<()> + Sync,
    ) -> Result<(PortReceipt, TableRoot, Option<tl_catalog::Changes>)> {
        if !self.authorized.load(Ordering::Acquire)
            || self.output.output != destination.output
            || self.output.unit != destination.unit
        {
            return Err(Error::PlanStale);
        }
        let (namespace, expected) = match &self.layout {
            Layout::Dense(rows) => {
                let key = encode(&(&destination.output, &destination.unit))?;
                (LineageId(digest("dense-result", [key])), Some(*rows))
            }
            Layout::Aligned(root) | Layout::Transient(Some(root)) | Layout::Literal(root, _) => {
                (destination.output.node, Some(root.rows))
            }
            Layout::Patch(patch) => (destination.output.node, Some(patch.change.rows)),
            Layout::Live { .. }
            | Layout::Filtered(_)
            | Layout::Expansion(_)
            | Layout::New
            | Layout::Transient(None) => (destination.output.node, None),
        };
        let mut buffer = Buffer::open(self, store, &namespace, &self.schema)?;
        let mut frames = std::pin::pin!(batches);
        let mut seen = false;
        while let Some(frame) = frames.try_next().await? {
            current()?;
            if !self.authorized.load(Ordering::Acquire) {
                return Err(Error::PlanStale);
            }
            seen = true;
            buffer.push(self, store, frame, expected).await?;
        }
        if !self.filtered_patch() && expected.is_some_and(|n| buffer.total != n)
            || !seen && !matches!(self.layout, Layout::Dense(0) | Layout::Literal(..))
        {
            return Err(invalid("incomplete dense result"));
        }
        current()?;
        let (table, changed) = buffer.finish(self, store).await?;
        store.write(|tx, f| {
            current()?;
            let active = self.active(tx, f)?;
            let result = self.record(tx, f, table, changed, None)?;
            if matches!(self.layout, Layout::Dense(_)) {
                // A direct writer has no separate owner acceptance event.
                active.written(tx)?;
            }
            let ports = Map::from([(self.output.output.port.clone().unwrap_or_default(), &result.0)]);
            tx.put(Relation::Lease, &self.key, &(self.generation, Some(ports)))?;
            Ok(result)
        })
    }

    fn record(
        &self,
        tx: &dyn Transaction,
        f: &Fence,
        mut table: Table,
        changed: Delta,
        ranges: Option<Hash>,
    ) -> Result<(PortReceipt, TableRoot, Option<tl_catalog::Changes>)> {
        let live;
        let aligned = match &self.layout {
            Layout::Live { parent, filtered: false, .. } => {
                live = parent.borrow();
                Some(live.as_ref().ok_or(Error::PlanStale)?)
            }
            Layout::Aligned(root) | Layout::Transient(Some(root)) => Some(root),
            Layout::Patch(p) if !p.append && p.filter.is_none() => Some(&p.prior),
            _ => None,
        };
        let total = match &self.layout {
            Layout::Patch(patch) => match &changed {
                Delta::Filtered { emitted, .. } => *emitted,
                Delta::Projected(_) => patch.change.rows,
            },
            _ => table.root.rows,
        };
        let root = if let Layout::Literal(root, _) = &self.layout {
            if table.root.blocks != root.blocks {
                return Err(invalid("incomplete literal table"));
            }
            table.root = root.clone();
            table.save_root(tx)?
        } else {
            table.save(tx, aligned)?
        };
        let (offsets, changes) = match &self.layout {
            Layout::Patch(patch) => (
                pages::save(tx, &("positions", &patch.change))?,
                patch.changes(tx, &self.output.output.node, &root, f.epoch, changed)?,
            ),
            _ => (
                match ranges {
                    Some(key) => key,
                    None => pages::save(tx, &("dense", total))?,
                },
                None,
            ),
        };
        let blobs = PortReceipt::needs_blob_root(&table.schema, total).then_some(table.blocks.0);
        let receipt = PortReceipt { rows: total, artifact: ArtifactId(root.content.clone()), offsets, blobs };

        Ok((receipt, root, changes))
    }

    async fn flush<S: ObjectStore>(
        &self,
        store: &Store<S>,
        table: &mut Table,
        parts: &mut Vec<RecordBatch>,
        filter: Option<&mut super::filter::Filter>,
        alignment: Option<&mut Alignment>,
        page: Option<&super::positions::Page>,
    ) -> Result<ChangedPage> {
        if parts.is_empty() {
            return Ok(ChangedPage::default());
        }
        if alignment.is_none() {
            self.live(store)?;
        }
        let batch = if parts.len() == 1 {
            parts.pop().unwrap()
        } else {
            concat_batches(&parts[0].schema(), parts.iter()).map_err(|e| Error::Schema(e.to_string()))?
        };
        parts.clear();
        // Validate the original frames once before concatenation. Concat
        // adopts the first schema, which would mask a later wrong field name.
        if let Layout::Patch(patch) = &self.layout {
            if let Some((block, rows)) = page {
                return store.merge_output(table, *block, rows, &batch).await;
            }
            let rows = patch.rows(store)?;
            if !patch.append {
                return store.merge_output(table, patch.block, &rows, &batch).await;
            }
            store.pack(table, &batch, false).await
        } else if let Some(filter) = filter {
            store.pack_filter(table, batch, filter).await
        } else if let Some(alignment) = alignment {
            alignment.push(store, table, batch).await
        } else {
            store.pack(table, &batch, self.transient()).await
        }?;
        Ok(ChangedPage::default())
    }
}
