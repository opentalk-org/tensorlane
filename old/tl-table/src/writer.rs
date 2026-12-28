mod buffer;
pub(crate) mod dense;
pub(crate) use dense::Written;
pub(crate) mod bundle;
mod keys;
pub(crate) mod live;
mod offsets;
pub(crate) mod ranges;
#[cfg(test)]
#[path = "writer/tests/readers.rs"]
mod readers;
mod routes;
mod spread;
use crate::{
    changes::ChangedPage,
    packs::Alignment,
    patch::TableDelta,
    table::Table,
    tables::{Tables, tables},
};
use arrow_array::RecordBatch;
use buffer::Buffer;
pub(super) use buffer::take_joined;
pub(crate) use bundle::Replacement;
use futures::{Stream, TryStreamExt};
pub(crate) use ranges::Ranges;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_db::{Relation, Transaction, encode};
use tl_graph::{LineageId, PortId, Schema};
use tl_owner::{Fence, Head, Owner, Writers};
use tl_pack::ArtifactWriter;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
use tl_work::{Coverage, Destination, PortReceipt};

pub enum Layout {
    Dense(u64),
    Aligned(TableRoot),
    Expansion {
        driver: Parent,
        transient: bool,
    },
    Filtered {
        parent: TableRoot,
        transient: bool,
    },
    Live {
        parent: tokio::sync::watch::Receiver<Option<TableRoot>>,
        /// A table with the blocks the open parent will have.
        cuts: Option<TableRoot>,
        filtered: bool,
        transient: bool,
    },
    Patch(Box<crate::patch::Patch>),
    Literal {
        root: TableRoot,
        rows: Arc<Vec<Vec<String>>>,
        transient: bool,
    },
    New,
    Spread(Vec<Parent>, std::sync::OnceLock<Option<TableRoot>>), // The writers and their rows, if sealed.
    Transient(Option<TableRoot>),
}

pub enum Parent {
    Closed(TableRoot),
    Selected(TableRoot, Box<Replacement>),
    Stream(tokio::sync::watch::Receiver<Option<TableRoot>>),
}

impl Layout {
    pub fn aligned(parent: &TableRoot, transient: bool) -> Self {
        if transient { Self::Transient(Some(parent.clone())) } else { Self::Aligned(parent.clone()) }
    }

    pub fn transient(&self) -> bool {
        matches!(
            self,
            Layout::Transient(_)
                | Layout::Literal { transient: true, .. }
                | Layout::Live { transient: true, .. }
                | Layout::Filtered { transient: true, .. }
                | Layout::Expansion { transient: true, .. }
        )
    }
}

pub struct WriteUnit {
    writers: Writers,
    pub authorized: Arc<AtomicBool>,
    /// Shared with live consumers, which retain rows only over a durable parent.
    pub effective_transient: Arc<AtomicBool>,
    pub auto_pricing: Option<tl_run::CostPricing>,
    pub run: String,
    key: Hash,
    generation: u64,
    pub schema: Schema,
    pub output: Destination,
    pub layout: Layout,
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

impl<S> Tables<'_, S> {
    pub fn reserve_write(
        self,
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
        self.owner.write(|tx, f| {
            let active = tl_owner::active_run(tx, f, run)?;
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
            let continuation = matches!(&layout, Layout::Patch(p) if p.continuation)
                || matches!(&layout, Layout::Expansion{driver:Parent::Selected(_,r),..} if r.selected.continuation);
            active.issued(tx, next == 1 && !continuation)?;
            tx.put(Relation::Lease, &key, &(next, None::<Map<String, PortReceipt>>))?;
            // Fence the previous generation before releasing the transaction.
            // A failed commit may revoke a writer but can never reopen it.
            let mut writers = self.owner.payloads().writers().lock().map_err(|_| Error::PlanStale)?;
            if let Some(old) = writers.insert(key.clone(), authorized.clone()) {
                old.store(false, Ordering::Release);
            }
            let effective_transient = Arc::new(AtomicBool::new(layout.transient()));
            Ok(WriteUnit {
                writers: self.owner.payloads().writers().clone(),
                authorized,
                effective_transient,
                auto_pricing: None,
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

impl WriteUnit {
    pub fn is_transient(&self) -> bool {
        self.effective_transient.load(Ordering::Acquire)
    }
    pub fn mark_transient(&self) {
        self.effective_transient.store(true, Ordering::Release);
    }
    fn filtered_patch(&self) -> bool {
        matches!(&self.layout, Layout::Patch(patch) if patch.filter.is_some())
    }

    pub fn is_literal(&self) -> bool {
        matches!(self.layout, Layout::Literal { .. })
    }

    pub fn literal(&self) -> Result<impl Iterator<Item = Result<RecordBatch>> + '_> {
        let Layout::Literal { rows, .. } = &self.layout else {
            return Err(invalid("literal materialization requires a source grant"));
        };
        Ok(tl_columns::literal_pages(&self.schema, rows))
    }

    pub fn active(&self, tx: &dyn Transaction, f: &Fence) -> Result<tl_owner::Run> {
        let active = tl_owner::active_run(tx, f, &self.run)?;
        let (generation, receipt): (u64, Option<Map<String, PortReceipt>>) =
            tx.get(Relation::Lease, &self.key)?.ok_or(Error::PlanStale)?;
        if generation != self.generation || receipt.is_some() {
            return Err(Error::PlanStale);
        }
        Ok(active)
    }

    pub fn live<S>(&self, store: &Owner<S>) -> Result<()> {
        store.read(|tx, f| self.active(tx, f).map(drop))
    }

    pub async fn persist<S: ObjectStore>(
        &self,
        store: &Owner<S>,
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
            Layout::Aligned(root) | Layout::Transient(Some(root)) | Layout::Literal { root, .. } => {
                (destination.output.node, Some(root.rows))
            }
            Layout::Patch(patch) => (destination.output.node, Some(patch.change.rows)),
            Layout::Live { .. }
            | Layout::Filtered { .. }
            | Layout::Expansion { .. }
            | Layout::New
            | Layout::Spread(..)
            | Layout::Transient(None) => (destination.output.node, None),
        };
        let mut buffer = Buffer::open(self, store, &namespace, &self.schema, "")?;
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
            || !seen && !matches!(self.layout, Layout::Dense(0) | Layout::Literal { .. })
        {
            return Err(invalid("incomplete dense result"));
        }
        current()?;
        let (table, changed) = buffer.finish(self, store).await?;
        // Boxed: a rarely taken re-cut must not widen every writer's future.
        let table = Box::pin(self.bind_spread(store, table)).await?;
        // Rows recorded after the last result pack, or for outputs that never
        // upload, need their own object. The index is disposable (docs:
        // losing it costs time only), so a failed flush never fails the job.
        if store.flush_values().await.is_err() {
            store.values().discard();
        }
        store.write(|tx, f| {
            current()?;
            self.finish(tx, f, table, changed)
        })
    }

    pub fn finish(
        &self,
        tx: &dyn Transaction,
        f: &Fence,
        table: Table,
        changed: TableDelta,
    ) -> Result<(PortReceipt, TableRoot, Option<tl_catalog::Changes>)> {
        let active = self.active(tx, f)?;
        let result = self.record(tx, f, table, changed, None, None)?;
        if matches!(self.layout, Layout::Dense(_)) {
            // A direct writer has no separate owner acceptance event.
            active.written(tx)?;
        }
        let ports = Map::from([(self.output.output.port.clone().unwrap_or_default(), &result.0)]);
        tx.put(Relation::Lease, &self.key, &(self.generation, Some(ports)))?;
        Ok(result)
    }

    fn record(
        &self,
        tx: &dyn Transaction,
        f: &Fence,
        mut table: Table,
        changed: TableDelta,
        ranges: Option<Hash>,
        paired: Option<&Hash>,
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
        // A singleton refresh closes one entire scope even if its sole
        // output was preserved or restored without running user code.
        let subset = match &self.layout {
            Layout::Patch(p) if self.output.unit != tl_work::UnitKey::Global => Some(p),
            _ => None,
        };
        let total = match subset {
            Some(patch) => match &changed {
                TableDelta::Filtered { emitted, .. } => *emitted,
                TableDelta::Projected(_) => patch.change.rows,
            },
            _ => table.root.rows,
        };
        let root = if let Layout::Literal { root, .. } = &self.layout {
            if table.root.blocks != root.blocks {
                return Err(invalid("incomplete literal table"));
            }
            table.root = root.clone();
            table.save_root(tx)?
        } else if let Some(domain) = paired {
            table.identify(Some(domain))?;
            table.save_root(tx)?
        } else {
            table.save(tx, aligned)?
        };
        let (offsets, changes) = match subset {
            Some(patch) => (
                tl_owner::save_page(tx, &("positions", &patch.change))?,
                patch.changes(tx, &self.output.output.node, &root, f.epoch(), changed)?,
            ),
            _ => (
                match ranges {
                    Some(key) => key,
                    None => tl_owner::save_page(tx, &("dense", total))?,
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
        store: &Owner<S>,
        table: &mut Table,
        parts: &mut Vec<RecordBatch>,
        target: Target<'_>,
        page: Option<&crate::positions::PositionPage>,
    ) -> Result<ChangedPage> {
        if parts.is_empty() {
            return Ok(ChangedPage::default());
        }
        if !matches!(target, Target::Alignment(_)) {
            self.live(store)?;
        }
        let batch = take_joined(parts)?;
        // Validate the original frames once before concatenation. Concat
        // adopts the first schema, which would mask a later wrong field name.
        if let Layout::Patch(patch) = &self.layout {
            if let Some((block, rows)) = page {
                return tables(store).merge_output(table, *block, rows, &batch).await;
            }
            let rows = patch.rows(store)?;
            if !patch.append {
                return tables(store).merge_output(table, patch.block, &rows, &batch).await;
            }
            tables(store).pack(table, &batch, false).await
        } else {
            match target {
                Target::Filter(filter) => {
                    tables(store).pack_filter(table, batch, filter, self.is_transient()).await
                }
                Target::Alignment(alignment) => {
                    alignment.push(store, table, batch, self.is_transient()).await
                }
                // Keep the tail open: consecutive blocks share one object.
                Target::Plain(open) => {
                    tables(store).pack_open(open, table, &batch, self.is_transient()).await
                }
            }
        }?;
        Ok(ChangedPage::default())
    }
}

/// How a buffered page reaches storage outside patch layouts: filtered, aligned to an input,
/// or appended to the write unit's open pack. A buffer has exactly one of them.
pub(super) enum Target<'a> {
    Filter(&'a mut crate::filter::Filter),
    Alignment(&'a mut Alignment),
    Plain(&'a mut crate::packs::Pack),
}
